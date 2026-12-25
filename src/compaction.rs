//! Leveled compaction: pick by score, merge with a k-way heap, drop shadowed
//! versions and bottom-level tombstones, install the result atomically.

use crate::db::{CompactionPick, DbInner};
use crate::error::{corrupt, Result};
use crate::iterator::{InternalIterator, MergeIterator, TableSource};
use crate::key::{decode_trailer, user_key, Kind};
use crate::sstable::TableBuilder;
use crate::version::{table_path, Bounds, FileMeta, LiveFile, PlainTracker, Version, VersionEdit};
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
    /// The level its inputs come from, and their bytes (L0: file count),
    /// for the pick trace.
    level: usize,
    input_size: u64,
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

/// Does `f` hold keys outside `b` (left behind by a split)? Keys under the
/// exempt prefix do not count: they are this shard's own wherever they
/// sort, compaction keeps them, and a file would hold them outside `b`
/// however often it was rewritten.
fn straddles(f: &LiveFile, b: &Bounds) -> bool {
    meta_straddles(&f.meta, b)
}

fn meta_straddles(m: &FileMeta, b: &Bounds) -> bool {
    let Some((lo, hi)) = m.plain_range() else {
        return false;
    };
    lo < b.start.as_slice() || (!b.end.is_empty() && hi >= b.end.as_slice())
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
            .map(|l| (l, self.level_score(&v, l, running)))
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

    /// Append `c` to the pick trace if it is on. `running` is the list
    /// before `c` joins it.
    fn record_pick(&self, c: &Compaction, running: &[Running]) {
        let mut g = self.stats.pick_trace.lock();
        let Some((t0, picks)) = g.as_mut() else {
            return;
        };
        let v = &c.version;
        let (level_size, level_target) = if c.level == 0 {
            (
                v.levels[0].len() as u64,
                self.opts.l0_compaction_trigger as u64,
            )
        } else {
            (v.level_bytes(c.level), self.max_bytes_for_level(c.level))
        };
        picks.push(crate::db::PickRecord {
            t_ms: crate::rt::elapsed(*t0).as_millis() as u64,
            level: c.level,
            out_level: c.out_level,
            trivial: c.out_level > c.level && c.parents.is_empty() && self.movable(&c.inputs),
            inputs: c.inputs.len(),
            input_bytes: c.inputs.iter().map(|f| f.meta.size).sum(),
            parent_bytes: c.parents.iter().map(|f| f.meta.size).sum(),
            level_size,
            level_target,
            level_in_flight: running
                .iter()
                .filter(|r| r.level == c.level)
                .map(|r| r.input_size)
                .sum(),
            running: running.len(),
            score: self.level_score(v, c.level, running),
            best_overlap_ratio: if c.level == 0 {
                0.0
            } else {
                v.levels[c.level]
                    .iter()
                    .map(|f| {
                        let over: u64 = v
                            .overlapping(
                                c.level + 1,
                                Some(f.meta.smallest_user()),
                                Some(f.meta.largest_user()),
                            )
                            .iter()
                            .map(|p| p.meta.size)
                            .sum();
                        over as f64 / f.meta.size.max(1) as f64
                    })
                    .fold(f64::INFINITY, f64::min)
            },
        });
    }

    /// A level's size over its target (L0: files over the trigger). With
    /// `score_less_in_flight`, less what compactions in flight are taking
    /// out of it (`Running::input_size`: bytes, or L0 files).
    fn level_score(&self, v: &Version, level: usize, running: &[Running]) -> f64 {
        let in_flight: u64 = if self.opts.score_less_in_flight {
            running
                .iter()
                .filter(|r| r.level == level)
                .map(|r| r.input_size)
                .sum()
        } else {
            0
        };
        if level == 0 {
            let files = (v.levels[0].len() as u64).saturating_sub(in_flight);
            files as f64 / self.opts.l0_compaction_trigger as f64
        } else {
            let bytes = v.level_bytes(level).saturating_sub(in_flight);
            bytes as f64 / self.max_bytes_for_level(level) as f64
        }
    }

    /// Files of `level` (>= 1) in the order the pick policy prefers them.
    fn candidates(&self, v: &Version, level: usize) -> Vec<Arc<LiveFile>> {
        let files = &v.levels[level];
        match self.opts.compaction_pick {
            CompactionPick::RoundRobin => {
                // Start after the compact pointer, wrap around. A file
                // with nothing under it in the next level moves down
                // without a rewrite, so those go first (in the same
                // order); a trivial move does not advance the pointer
                // (`compact_picked`), so the files that need a merge keep
                // their turns.
                let ptr = self.versions.compact_pointer(level);
                let at = files
                    .iter()
                    .position(|f| ptr.is_empty() || f.meta.largest_user() > ptr.as_slice())
                    .unwrap_or(0);
                let (free, rest): (Vec<_>, Vec<_>) = files[at..]
                    .iter()
                    .chain(&files[..at])
                    .cloned()
                    .partition(|f| self.moves_free(v, level, f));
                free.into_iter().chain(rest).collect()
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

    /// Would `f`, picked alone from `level`, be a trivial move: nothing
    /// in the next level overlaps it and it may move unchanged?
    fn moves_free(&self, v: &Version, level: usize, f: &Arc<LiveFile>) -> bool {
        v.overlapping(
            level + 1,
            Some(f.meta.smallest_user()),
            Some(f.meta.largest_user()),
        )
        .is_empty()
            && self.movable(std::slice::from_ref(f))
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
        self.compact_picked(|running| self.pick_with(running))
    }

    /// Compact every L0 file into L1 now, due or not, unless L0 is empty or
    /// a compaction in flight overlaps it. Returns whether it ran.
    pub(crate) fn compact_l0_now(&self) -> Result<bool> {
        self.compact_picked(|running| {
            let v = self.versions.current();
            if v.levels[0].is_empty() {
                return None;
            }
            let c = self.compaction_for(&v, 0, v.levels[0].clone());
            c.disjoint_from(running).then_some(c)
        })
    }

    /// Run the compaction `pick` chooses, given the ones in flight.
    fn compact_picked(&self, pick: impl FnOnce(&[Running]) -> Option<Compaction>) -> Result<bool> {
        // Pick and register under one lock so concurrent threads never
        // choose overlapping work.
        let (c, _guard) = {
            let mut running = self.compacting.lock();
            let Some(c) = pick(&running) else {
                return Ok(false);
            };
            let (lo, hi) = c.range();
            let id = NEXT_RUN_ID.fetch_add(1, AO::Relaxed);
            let input_size = if c.level == 0 {
                c.inputs.len() as u64
            } else {
                c.inputs.iter().map(|f| f.meta.size).sum()
            };
            self.record_pick(&c, &running);
            running.push(Running {
                id,
                level: c.level,
                input_size,
                files: c.files().map(|f| f.meta.number).collect(),
                out_level: c.out_level,
                lo: lo.to_vec(),
                hi: hi.to_vec(),
            });
            (c, RunningGuard { inner: self, id })
        };
        let out_level = c.out_level;
        let trivial = out_level > c.level && c.parents.is_empty() && self.movable(&c.inputs);
        // A trivial move leaves the pointer where it is: round-robin takes
        // free moves out of turn, and the next merge is still the file
        // after the pointer.
        if c.level > 0 && out_level > c.level && !trivial {
            let hi = c
                .inputs
                .iter()
                .map(|f| f.meta.largest_user())
                .max()
                .unwrap();
            self.versions.set_compact_pointer(c.level, hi);
        }

        // Trivial move: nothing to merge with, so just re-point the files.
        if trivial {
            let mut edit = VersionEdit::default();
            for f in &c.inputs {
                edit.deleted.push((c.level, f.meta.number));
                edit.added.push((out_level, f.meta.clone()));
            }
            self.versions.log_and_apply(edit)?;
            self.stats
                .trivial_moves
                .fetch_add(c.inputs.len() as u64, AO::Relaxed);
            let moved: u64 = c.inputs.iter().map(|f| f.meta.size).sum();
            self.level_counters(out_level)
                .moved_bytes
                .fetch_add(moved, AO::Relaxed);
            return Ok(true);
        }

        let bounds = self.versions.bounds();
        let mut children: Vec<Box<dyn InternalIterator>> = Vec::new();
        let mut read_bytes = 0u64;
        let read_input: u64 = c.inputs.iter().map(|f| f.meta.size).sum();
        for f in c.inputs.iter().chain(c.parents.iter()) {
            read_bytes += f.meta.size;
            children.push(Box::new(self.opener.open_table(f.meta.number)?.iter()));
        }
        let mut merge = MergeIterator::new(children);
        merge.seek_to_first()?;

        let mut outputs: Vec<FileMeta> = Vec::new();
        let mut builder: Option<(u64, TableBuilder, PlainTracker)> = None;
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
        let mut gp = if self.opts.align_compaction_outputs && out_level + 1 < c.version.levels.len()
        {
            let (lo, hi) = c.range();
            let files = c
                .version
                .overlapping(out_level + 1, Some(lo), Some(hi))
                .iter()
                .map(|f| {
                    (
                        f.meta.smallest_user().to_vec(),
                        f.meta.largest_user().to_vec(),
                        f.meta.size,
                    )
                })
                .collect();
            Some(GrandparentCut::new(files, self.opts.target_file_size))
        } else {
            None
        };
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
            let new_uk = out_last_uk.as_slice() != uk;
            let cur_size = builder.as_ref().map(|(_, b, _)| b.estimated_size());
            // The grandparent position moves with every new user key, open
            // output or not; it can cut only at a new user key.
            let gp_cut = match gp.as_mut() {
                Some(g) if new_uk || cur_size.is_none() => g.should_cut(uk, cur_size),
                _ => false,
            };
            if cur_size.is_some_and(|s| s >= self.opts.target_file_size || gp_cut) && new_uk {
                let (n, b, plain) = builder.take().unwrap();
                outputs.push(finish_output(n, b, plain)?);
                if let Some(g) = gp.as_mut() {
                    g.start_output();
                }
            }
            if builder.is_none() {
                let n = self.versions.new_file_number();
                let b = TableBuilder::create(
                    &table_path(&self.dir, n),
                    self.opts.block_size,
                    self.opts.bloom_bits_per_key,
                    self.opts.compression,
                )?;
                let plain = PlainTracker::new(self.opts.bounds_exempt_prefix.as_deref());
                builder = Some((n, b, plain));
            }
            let (_, b, plain) = builder.as_mut().unwrap();
            plain.add(uk);
            b.add(ikey, merge.value())?;
            out_last_uk.clear();
            out_last_uk.extend_from_slice(uk);
            merge.next()?;
        }
        if let Some((n, b, plain)) = builder.take() {
            outputs.push(finish_output(n, b, plain)?);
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
        let lc = self.level_counters(out_level);
        lc.compactions.fetch_add(1, AO::Relaxed);
        lc.read_input_bytes.fetch_add(read_input, AO::Relaxed);
        lc.read_parent_bytes
            .fetch_add(read_bytes - read_input, AO::Relaxed);
        lc.write_bytes.fetch_add(write_bytes, AO::Relaxed);
        Ok(true)
    }

    fn level_counters(&self, out_level: usize) -> &crate::db::LevelCounters {
        let n = self.stats.by_level.len();
        &self.stats.by_level[out_level.min(n - 1)]
    }
}

/// Where a compaction's output stands against the grandparent level (the
/// level below its output level), for `Options::align_compaction_outputs`.
/// A port of RocksDB 8.10's `CompactionOutputs::ShouldStopBefore` and
/// `UpdateGrandparentBoundaryInfo` (db/compaction/compaction_outputs.cc),
/// at user-key granularity.
struct GrandparentCut {
    /// The grandparents the compaction's range overlaps, in key order:
    /// (smallest user key, largest user key, bytes).
    files: Vec<(Vec<u8>, Vec<u8>, u64)>,
    target: u64,
    /// The first grandparent whose range ends at or after the last key.
    idx: usize,
    /// The last key lies before `files[idx]` (or past the last file).
    in_gap: bool,
    /// Grandparent bytes the open output overlaps.
    overlapped: u64,
    /// Grandparent boundaries the open output has crossed.
    switched: u64,
    seen_key: bool,
}

impl GrandparentCut {
    fn new(files: Vec<(Vec<u8>, Vec<u8>, u64)>, target: u64) -> Self {
        GrandparentCut {
            files,
            target,
            idx: 0,
            in_gap: true,
            overlapped: 0,
            switched: 0,
            seen_key: false,
        }
    }

    /// Advance to `uk`; returns the boundaries crossed.
    fn advance(&mut self, uk: &[u8]) -> u64 {
        let mut crossed = 0;
        while self.idx < self.files.len() {
            let (smallest, largest, size) = &self.files[self.idx];
            if self.in_gap {
                if uk < smallest.as_slice() {
                    break;
                }
                if self.seen_key {
                    self.overlapped += size;
                    self.switched += 1;
                    crossed += 1;
                }
                self.in_gap = false;
            } else {
                if uk <= largest.as_slice() {
                    break;
                }
                if self.seen_key {
                    self.switched += 1;
                    crossed += 1;
                }
                self.in_gap = true;
                self.idx += 1;
            }
        }
        if !self.seen_key {
            // The first key: its own grandparent file, if it is in one,
            // is the open output's whole overlap so far.
            self.seen_key = true;
            self.overlapped = self.current_size();
        }
        crossed
    }

    fn current_size(&self) -> u64 {
        if self.in_gap {
            0
        } else {
            self.files[self.idx].2
        }
    }

    /// Advance to `uk` and say whether the open output (of `cur` bytes, if
    /// one is open) should close before it.
    fn should_cut(&mut self, uk: &[u8], cur: Option<u64>) -> bool {
        let before = self.overlapped;
        let crossed = self.advance(uk);
        let Some(cur) = cur else {
            return false;
        };
        if crossed == 0 {
            return false;
        }
        // RocksDB's default max_compaction_bytes: 25 target files.
        if self.overlapped + cur > self.target.saturating_mul(25) {
            return true;
        }
        let skippable = if self.in_gap { 2 } else { 3 };
        if crossed >= skippable && self.overlapped - before > self.target / 8 {
            return true;
        }
        let pct = 50 + (self.switched * 5).min(40);
        cur >= self.target.div_ceil(100) * pct
    }

    /// An output was closed before the current key: the next one starts
    /// with the grandparent file that key is in.
    fn start_output(&mut self) {
        self.switched = 0;
        self.overlapped = self.current_size();
    }
}

fn finish_output(number: u64, b: TableBuilder, plain: PlainTracker) -> Result<FileMeta> {
    let props = b.finish()?;
    Ok(FileMeta {
        number,
        size: props.file_size,
        smallest: props.smallest,
        largest: props.largest,
        num_entries: props.num_entries,
        plain: plain.finish(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::key::make_internal_key;
    use crate::version::PlainKeys;

    fn meta(lo: &[u8], hi: &[u8], plain: PlainKeys) -> FileMeta {
        FileMeta {
            number: 1,
            size: 1,
            smallest: make_internal_key(lo, 1, Kind::Put),
            largest: make_internal_key(hi, 1, Kind::Put),
            num_entries: 2,
            plain,
        }
    }

    fn bounds(start: &[u8], end: &[u8]) -> Bounds {
        Bounds {
            start: start.to_vec(),
            end: end.to_vec(),
        }
    }

    fn range(lo: &[u8], hi: &[u8]) -> PlainKeys {
        PlainKeys::Range(lo.to_vec(), hi.to_vec())
    }

    /// Grandparents of 100 bytes each covering "b".."c", "e".."f",
    /// "h".."i", with a target output of 100 bytes.
    fn gp() -> GrandparentCut {
        let f = |a: &str, b: &str| (a.as_bytes().to_vec(), b.as_bytes().to_vec(), 100);
        GrandparentCut::new(vec![f("b", "c"), f("e", "f"), f("h", "i")], 100)
    }

    #[test]
    fn grandparent_cut_waits_for_half_the_target_and_a_boundary() {
        let mut g = gp();
        // First key inside the first grandparent: no output open yet.
        assert!(!g.should_cut(b"b", None));
        assert_eq!(g.overlapped, 100);
        // Still inside it: no boundary crossed, whatever the size.
        assert!(!g.should_cut(b"c", Some(99)));
        // Past its end (one boundary) at 40% of the target: too small.
        assert!(!g.should_cut(b"d", Some(40)));
        // Into the next grandparent (another boundary): the threshold is
        // now 50% + 2 * 5% = 60%, and 60 bytes reaches it.
        assert!(g.should_cut(b"e", Some(60)));
        g.start_output();
        assert_eq!(g.switched, 0);
        assert_eq!(
            g.overlapped, 100,
            "the new output starts inside \"e\"..\"f\""
        );
    }

    #[test]
    fn grandparent_cut_skips_a_whole_grandparent_worth_an_eighth_of_the_target() {
        let mut g = gp();
        assert!(!g.should_cut(b"a", None));
        assert_eq!(g.overlapped, 0, "\"a\" is before every grandparent");
        // From "a" to "d" crosses into and out of "b".."c" (2 boundaries,
        // ending in a gap) and adds 100 bytes > 100 / 8: cut, though the
        // output holds only 1 byte.
        assert!(g.should_cut(b"d", Some(1)));
    }

    #[test]
    fn grandparent_cut_closes_past_25_targets_of_overlap() {
        // A grandparent of 2,450 bytes, then one of 10, target 100: the cap
        // is 25 targets, 2,500 bytes of overlap plus the open output.
        let mk = || {
            let f = |a: &str, b: &str, n| (a.as_bytes().to_vec(), b.as_bytes().to_vec(), n);
            GrandparentCut::new(vec![f("b", "c", 2450), f("e", "f", 10)], 100)
        };
        // 2,460 overlapped + 50 open > 2,500: cut, though 50 bytes is under
        // the 60% size threshold after two boundaries.
        let mut g = mk();
        assert!(!g.should_cut(b"b", None));
        assert!(g.should_cut(b"e", Some(50)));
        // 2,460 + 30 = 2,490: not past the cap, and under 60%.
        let mut g = mk();
        assert!(!g.should_cut(b"b", None));
        assert!(!g.should_cut(b"e", Some(30)));
    }

    #[test]
    fn grandparent_cut_threshold_stops_rising_at_90_percent() {
        // Six one-byte grandparents, target 100: crossing them adds 5% per
        // boundary to the 50% threshold, up to 90%, and never enough bytes
        // for the 1/8 rule or the 25-target cap.
        let mk = || {
            let f = |a: &str| (a.as_bytes().to_vec(), a.as_bytes().to_vec(), 1);
            let mut g =
                GrandparentCut::new(vec![f("b"), f("d"), f("f"), f("h"), f("j"), f("l")], 100);
            assert!(!g.should_cut(b"a", None));
            for k in [b"c", b"e", b"g", b"i", b"k"] {
                assert!(!g.should_cut(k, Some(1)));
            }
            g
        };
        // 12 boundaries crossed: uncapped that is 110%; capped, 90%.
        let mut g = mk();
        assert!(g.should_cut(b"m", Some(90)));
        assert_eq!(g.switched, 12);
        let mut g = mk();
        assert!(!g.should_cut(b"m", Some(89)));
    }

    #[test]
    fn grandparent_cut_is_off_without_grandparents() {
        let mut g = GrandparentCut::new(Vec::new(), 100);
        assert!(!g.should_cut(b"a", None));
        assert!(!g.should_cut(b"z", Some(99)));
    }

    #[test]
    fn a_file_straddles_by_its_plain_keys_not_its_reserved_ones() {
        let b = bounds(b"k", b"p");
        // Reserved keys below the range, plain keys inside it.
        assert!(!meta_straddles(
            &meta(b"\x00\x00a", b"n", range(b"k", b"n")),
            &b
        ));
        // Only reserved keys.
        assert!(!meta_straddles(
            &meta(b"\x00\x00a", b"\x00\x00z", PlainKeys::None),
            &b
        ));
        // A plain key below the start, at the end, past the end.
        assert!(meta_straddles(
            &meta(b"\x00\x00a", b"n", range(b"j", b"n")),
            &b
        ));
        assert!(meta_straddles(
            &meta(b"\x00\x00a", b"p", range(b"k", b"p")),
            &b
        ));
        assert!(meta_straddles(&meta(b"l", b"q", range(b"l", b"q")), &b));
        // The last key before the end is inside.
        assert!(!meta_straddles(&meta(b"k", b"o", range(b"k", b"o")), &b));
    }

    #[test]
    fn a_file_with_no_record_straddles_by_its_whole_range() {
        let b = bounds(b"k", b"p");
        assert!(meta_straddles(
            &meta(b"\x00\x00a", b"n", PlainKeys::Unknown),
            &b
        ));
        assert!(meta_straddles(&meta(b"k", b"p", PlainKeys::Unknown), &b));
        assert!(!meta_straddles(&meta(b"k", b"o", PlainKeys::Unknown), &b));
        // No end: nothing is past it.
        assert!(!meta_straddles(
            &meta(b"k", b"zzz", PlainKeys::Unknown),
            &bounds(b"k", b"")
        ));
    }
}
