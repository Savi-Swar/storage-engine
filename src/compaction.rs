//! Leveled compaction: pick by score, merge with a k-way heap, drop shadowed
//! versions and bottom-level tombstones, install the result atomically.

use crate::db::{CompactionPick, DbInner};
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

/// A compaction in flight: the files it reads and the user-key range it
/// writes into `out_level`.
pub(crate) struct Running {
    id: u64,
    files: Vec<u64>,
    out_level: usize,
    lo: Vec<u8>,
    hi: Vec<u8>,
}

impl Compaction {
    fn files(&self) -> impl Iterator<Item = &Arc<LiveFile>> {
        self.inputs.iter().chain(self.parents.iter())
    }

    fn range(&self) -> (&[u8], &[u8]) {
        let lo = self.files().map(|f| f.meta.smallest_user()).min().unwrap();
        let hi = self.files().map(|f| f.meta.largest_user()).max().unwrap();
        (lo, hi)
    }

    /// May this run alongside `running`? Not if it reads a file one of
    /// them reads, or writes an overlapping key range into the same level
    /// (two outputs in one level must not overlap).
    fn disjoint_from(&self, running: &[Running]) -> bool {
        let (lo, hi) = self.range();
        running.iter().all(|r| {
            !self.files().any(|f| r.files.contains(&f.meta.number))
                && !(r.out_level == self.out_level
                    && r.lo.as_slice() <= hi
                    && lo <= r.hi.as_slice())
        })
    }
}

/// Removes a compaction from the in-flight list when it ends, however it
/// ends.
struct RunningGuard<'a> {
    inner: &'a DbInner,
    id: u64,
}

impl Drop for RunningGuard<'_> {
    fn drop(&mut self) {
        self.inner.compacting.lock().retain(|r| r.id != self.id);
    }
}

static NEXT_RUN_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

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

    pub(crate) fn needs_compaction(&self) -> bool {
        // Size scores, plus the post-split rewrites `pick_compaction` adds;
        // the two must agree or `compact_all` waits forever.
        self.pick_compaction().is_some()
    }

    /// Next compaction to run that does not collide with one in flight.
    pub(crate) fn pick_compaction(&self) -> Option<Compaction> {
        let running = self.compacting.lock();
        self.pick_with(&running)
    }

    fn pick_with(&self, running: &[Running]) -> Option<Compaction> {
        let v = self.versions.current();
        let ok = |c: Compaction| c.disjoint_from(running).then_some(c);
        // Levels due by size, highest score first.
        let mut due: Vec<(usize, f64)> = (0..v.levels.len() - 1)
            .map(|l| (l, self.level_score(&v, l)))
            .filter(|(_, s)| *s >= 1.0)
            .collect();
        due.sort_by(|a, b| b.1.total_cmp(&a.1));
        for (level, _) in due {
            if level == 0 {
                if let Some(c) = ok(self.compaction_for(&v, 0, v.levels[0].clone())) {
                    return Some(c);
                }
                continue;
            }
            for f in self.candidates(&v, level) {
                if let Some(c) = ok(self.compaction_for(&v, level, vec![f])) {
                    return Some(c);
                }
            }
        }
        // Nothing is due by size. After a split, files that still hold the
        // other shard's keys are rewritten anyway, lowest level first, so
        // the shared blocks are released.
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
            return ok(Compaction {
                level: li,
                out_level,
                inputs,
                parents,
                version: v.clone(),
            });
        }
        None
    }

    fn level_score(&self, v: &Version, level: usize) -> f64 {
        if level == 0 {
            v.levels[0].len() as f64 / self.opts.l0_compaction_trigger as f64
        } else {
            v.level_bytes(level) as f64 / self.max_bytes_for_level(level) as f64
        }
    }

    /// Files of `level` (>= 1) in the order the pick policy prefers them.
    fn candidates(&self, v: &Version, level: usize) -> Vec<Arc<LiveFile>> {
        let files = &v.levels[level];
        match self.opts.compaction_pick {
            CompactionPick::RoundRobin => {
                // Start after the compact pointer, wrap around.
                let ptr = self.versions.compact_pointer(level);
                let at = files
                    .iter()
                    .position(|f| ptr.is_empty() || f.meta.largest_user() > ptr.as_slice())
                    .unwrap_or(0);
                files[at..].iter().chain(&files[..at]).cloned().collect()
            }
            CompactionPick::MinOverlap => {
                let mut scored: Vec<(f64, Arc<LiveFile>)> = files
                    .iter()
                    .map(|f| {
                        let over: u64 = v
                            .overlapping(
                                level + 1,
                                Some(f.meta.smallest_user()),
                                Some(f.meta.largest_user()),
                            )
                            .iter()
                            .map(|p| p.meta.size)
                            .sum();
                        (over as f64 / f.meta.size.max(1) as f64, f.clone())
                    })
                    .collect();
                scored.sort_by(|a, b| a.0.total_cmp(&b.0));
                scored.into_iter().map(|(_, f)| f).collect()
            }
        }
    }

    fn compaction_for(
        &self,
        v: &Arc<Version>,
        level: usize,
        inputs: Vec<Arc<LiveFile>>,
    ) -> Compaction {
        let lo = inputs.iter().map(|f| f.meta.smallest_user()).min().unwrap();
        let hi = inputs.iter().map(|f| f.meta.largest_user()).max().unwrap();
        let parents = v.overlapping(level + 1, Some(lo), Some(hi));
        Compaction {
            level,
            out_level: level + 1,
            inputs,
            parents,
            version: v.clone(),
        }
    }

    /// Can `inputs` move down a level unchanged (the caller has checked
    /// that no file of the next level overlaps them)? Each must hold only
    /// this shard's keys. Several files (an L0 compaction) also need key
    /// ranges that do not overlap one another: then no key has versions in
    /// two of them, newer files shadow nothing, and the files keep the
    /// next level's rule that its files do not overlap.
    fn movable(&self, inputs: &[Arc<LiveFile>]) -> bool {
        let bounds = self.versions.bounds();
        if inputs.iter().any(|f| straddles(f, &bounds)) {
            return false;
        }
        let mut by_start: Vec<&Arc<LiveFile>> = inputs.iter().collect();
        by_start.sort_by(|a, b| a.meta.smallest_user().cmp(b.meta.smallest_user()));
        by_start
            .windows(2)
            .all(|w| w[0].meta.largest_user() < w[1].meta.smallest_user())
    }

    /// Run one compaction if one is due. Returns whether work was done.
    pub(crate) fn compact_once(&self) -> Result<bool> {
        // Pick and register under one lock so concurrent threads never
        // choose overlapping work.
        let (c, _guard) = {
            let mut running = self.compacting.lock();
            let Some(c) = self.pick_with(&running) else {
                return Ok(false);
            };
            let (lo, hi) = c.range();
            let id = NEXT_RUN_ID.fetch_add(1, AO::Relaxed);
            running.push(Running {
                id,
                files: c.files().map(|f| f.meta.number).collect(),
                out_level: c.out_level,
                lo: lo.to_vec(),
                hi: hi.to_vec(),
            });
            (c, RunningGuard { inner: self, id })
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

        // Trivial move: nothing to merge with, so just re-point the files.
        if out_level > c.level && c.parents.is_empty() && self.movable(&c.inputs) {
            let mut edit = VersionEdit::default();
            for f in &c.inputs {
                edit.deleted.push((c.level, f.meta.number));
                edit.added.push((out_level, f.meta.clone()));
            }
            self.versions.log_and_apply(edit)?;
            self.stats
                .trivial_moves
                .fetch_add(c.inputs.len() as u64, AO::Relaxed);
            return Ok(true);
        }

        let bounds = self.versions.bounds();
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
        // User key of the last entry added to the current output. An output
        // that reached its target size is closed only at the next user key:
        // versions of one key (kept for snapshots) must not straddle two
        // files of a level, or compacting one of them alone could move a
        // newer version below an older one.
        let mut out_last_uk: Vec<u8> = Vec::new();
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
            if builder
                .as_ref()
                .is_some_and(|(_, b)| b.estimated_size() >= self.opts.target_file_size)
                && out_last_uk.as_slice() != uk
            {
                let (n, b) = builder.take().unwrap();
                outputs.push(finish_output(n, b)?);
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
            let (_, b) = builder.as_mut().unwrap();
            b.add(ikey, merge.value())?;
            out_last_uk.clear();
            out_last_uk.extend_from_slice(uk);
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
        self.raise_drop_floor(smallest_snapshot);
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
