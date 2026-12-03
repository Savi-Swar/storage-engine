//! Leveled compaction: pick by score, merge with a k-way heap, drop shadowed
//! versions and bottom-level tombstones, install the result atomically.

use crate::db::DbInner;
use crate::error::{corrupt, Result};
use crate::iterator::{InternalIterator, MergeIterator, TableSource};
use crate::key::{decode_trailer, user_key, Kind};
use crate::sstable::TableBuilder;
use crate::version::{table_path, Bounds, FileMeta, LiveFile, Version, VersionEdit};
use std::sync::atomic::Ordering as AO;
use std::sync::Arc;

pub(crate) struct Compaction {
    pub level: usize,
    /// Normally `level + 1`; equal to `level` for an in-place rewrite of
    /// bottom-level files that still hold another shard's keys.
    pub out_level: usize,
    pub inputs: Vec<Arc<LiveFile>>,
    pub parents: Vec<Arc<LiveFile>>,
    pub version: Arc<Version>,
}

/// Does `f` hold keys outside `b` (left behind by a split)?
fn straddles(f: &LiveFile, b: &Bounds) -> bool {
    f.meta.smallest_user() < b.start.as_slice()
        || (!b.end.is_empty() && f.meta.largest_user() >= b.end.as_slice())
}

impl DbInner {
    pub(crate) fn max_bytes_for_level(&self, level: usize) -> u64 {
        let mut b = self.opts.level_base_size;
        for _ in 1..level {
            b = b.saturating_mul(self.opts.level_size_multiplier);
        }
        b
    }

    /// Highest (level, score). Score >= 1.0 means compaction is due.
    fn best_level(&self, v: &Version) -> (usize, f64) {
        let mut best = (0usize, 0.0f64);
        for level in 0..v.levels.len() - 1 {
            let score = if level == 0 {
                v.levels[0].len() as f64 / self.opts.l0_compaction_trigger as f64
            } else {
                v.level_bytes(level) as f64 / self.max_bytes_for_level(level) as f64
            };
            if score > best.1 {
                best = (level, score);
            }
        }
        best
    }

    pub(crate) fn needs_compaction(&self) -> bool {
        // Size scores, plus the post-split rewrites `pick_compaction` adds;
        // the two must agree or `compact_all` waits forever.
        self.pick_compaction().is_some()
    }

    pub(crate) fn pick_compaction(&self) -> Option<Compaction> {
        let v = self.versions.current();
        let (level, score) = self.best_level(&v);
        if score < 1.0 {
            // Nothing is due by size. After a split, files that still hold
            // the other shard's keys are rewritten anyway, lowest level
            // first, so the shared blocks are released.
            let bounds = self.versions.bounds();
            if bounds == Bounds::unbounded() {
                return None;
            }
            for (li, files) in v.levels.iter().enumerate() {
                let inputs: Vec<Arc<LiveFile>> = if li == 0 {
                    if files.iter().any(|f| straddles(f, &bounds)) {
                        files.clone()
                    } else {
                        Vec::new()
                    }
                } else {
                    files
                        .iter()
                        .filter(|f| straddles(f, &bounds))
                        .take(1)
                        .cloned()
                        .collect()
                };
                if inputs.is_empty() {
                    continue;
                }
                let out_level = (li + 1).min(v.levels.len() - 1);
                let parents = if out_level == li {
                    Vec::new()
                } else {
                    let lo = inputs.iter().map(|f| f.meta.smallest_user()).min().unwrap();
                    let hi = inputs.iter().map(|f| f.meta.largest_user()).max().unwrap();
                    v.overlapping(out_level, Some(lo), Some(hi))
                };
                return Some(Compaction {
                    level: li,
                    out_level,
                    inputs,
                    parents,
                    version: v.clone(),
                });
            }
            return None;
        }
        let inputs: Vec<Arc<LiveFile>> = if level == 0 {
            v.levels[0].clone()
        } else {
            // Round-robin through the level by key so every file gets its turn.
            let ptr = self.versions.compact_pointer(level);
            let files = &v.levels[level];
            let f = files
                .iter()
                .find(|f| ptr.is_empty() || f.meta.largest_user() > ptr.as_slice())
                .or_else(|| files.first())?;
            vec![f.clone()]
        };
        if inputs.is_empty() {
            return None;
        }
        let lo = inputs.iter().map(|f| f.meta.smallest_user()).min().unwrap();
        let hi = inputs.iter().map(|f| f.meta.largest_user()).max().unwrap();
        let parents = v.overlapping(level + 1, Some(lo), Some(hi));
        Some(Compaction {
            level,
            out_level: level + 1,
            inputs,
            parents,
            version: v.clone(),
        })
    }

    /// Run one compaction if one is due. Returns whether work was done.
    pub(crate) fn compact_once(&self) -> Result<bool> {
        let Some(c) = self.pick_compaction() else {
            return Ok(false);
        };
        let out_level = c.out_level;
        if c.level > 0 && out_level > c.level {
            let hi = c
                .inputs
                .iter()
                .map(|f| f.meta.largest_user())
                .max()
                .unwrap();
            self.versions.set_compact_pointer(c.level, hi);
        }

        // Trivial move: nothing to merge with, so just re-point the file.
        let bounds = self.versions.bounds();
        if c.level > 0
            && out_level > c.level
            && c.inputs.len() == 1
            && c.parents.is_empty()
            && !straddles(&c.inputs[0], &bounds)
        {
            let f = &c.inputs[0];
            let mut edit = VersionEdit::default();
            edit.deleted.push((c.level, f.meta.number));
            edit.added.push((out_level, f.meta.clone()));
            self.versions.log_and_apply(edit)?;
            self.stats.trivial_moves.fetch_add(1, AO::Relaxed);
            return Ok(true);
        }

        let mut children: Vec<Box<dyn InternalIterator>> = Vec::new();
        let mut read_bytes = 0u64;
        for f in c.inputs.iter().chain(c.parents.iter()) {
            read_bytes += f.meta.size;
            children.push(Box::new(self.opener.open_table(f.meta.number)?.iter()));
        }
        let mut merge = MergeIterator::new(children);
        merge.seek_to_first()?;

        let mut outputs: Vec<FileMeta> = Vec::new();
        let mut builder: Option<(u64, TableBuilder)> = None;
        let mut last_ukey: Vec<u8> = Vec::new();
        let mut have_last = false;
        // Sequence of the newest version of `last_ukey` emitted so far;
        // `None` until one is.
        let mut last_seq_for_key: Option<u64> = None;
        let smallest_snapshot = self.smallest_snapshot();
        while merge.valid() {
            let ikey = merge.key();
            let uk = user_key(ikey);
            if !bounds.contains(uk)
                && !self
                    .opts
                    .bounds_exempt_prefix
                    .as_deref()
                    .is_some_and(|p| uk.starts_with(p))
            {
                // Left behind by a split: this key belongs to another shard
                // that shares the input file through a hard link.
                merge.next()?;
                continue;
            }
            let Some((seq, kind)) = decode_trailer(ikey) else {
                return corrupt("bad key trailer during compaction");
            };
            if !(have_last && uk == last_ukey.as_slice()) {
                have_last = true;
                last_ukey.clear();
                last_ukey.extend_from_slice(uk);
                last_seq_for_key = None;
            }
            if last_seq_for_key.is_some_and(|s| s <= smallest_snapshot) {
                // A newer version of this key, visible to every live
                // snapshot, already shadows this one.
                merge.next()?;
                continue;
            }
            last_seq_for_key = Some(seq);
            if kind == Kind::Delete
                && seq <= smallest_snapshot
                && !c.version.key_may_exist_below(out_level, uk)
            {
                // Nothing older below us for this tombstone to shadow, and
                // no snapshot can still need it.
                merge.next()?;
                continue;
            }
            if builder.is_none() {
                let n = self.versions.new_file_number();
                let b = TableBuilder::create(
                    &table_path(&self.dir, n),
                    self.opts.block_size,
                    self.opts.bloom_bits_per_key,
                    self.opts.compression,
                )?;
                builder = Some((n, b));
            }
            let (n, b) = builder.as_mut().unwrap();
            b.add(ikey, merge.value())?;
            if b.estimated_size() >= self.opts.target_file_size {
                let (n, b) = (*n, builder.take().unwrap().1);
                outputs.push(finish_output(n, b)?);
            }
            merge.next()?;
        }
        if let Some((n, b)) = builder.take() {
            outputs.push(finish_output(n, b)?);
        }

        let write_bytes: u64 = outputs.iter().map(|m| m.size).sum();
        let mut edit = VersionEdit::default();
        for f in &c.inputs {
            edit.deleted.push((c.level, f.meta.number));
        }
        for f in &c.parents {
            edit.deleted.push((out_level, f.meta.number));
        }
        for m in outputs {
            edit.added.push((out_level, m));
        }
        self.versions.log_and_apply(edit)?;
        self.stats
            .compaction_read_bytes
            .fetch_add(read_bytes, AO::Relaxed);
        self.stats
            .compaction_write_bytes
            .fetch_add(write_bytes, AO::Relaxed);
        self.stats.compactions.fetch_add(1, AO::Relaxed);
        Ok(true)
    }
}

fn finish_output(number: u64, b: TableBuilder) -> Result<FileMeta> {
    let props = b.finish()?;
    Ok(FileMeta {
        number,
        size: props.file_size,
        smallest: props.smallest,
        largest: props.largest,
        num_entries: props.num_entries,
    })
}
