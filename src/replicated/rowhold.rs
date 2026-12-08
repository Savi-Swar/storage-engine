//! Row holds: who is waiting to overwrite a contended row.
//!
//! Under snapshot isolation two transactions that overwrite the same row
//! cannot both commit if they overlap: the second to prewrite finds the
//! first's lock, or its commit above its own start timestamp, and starts
//! again. When every transaction of a kind overwrites one row (a counter,
//! a running total), those retries repeat all of the loser's work.
//!
//! A hold lets such transactions queue instead. A client asks the row's
//! shard leader for the row *before* it takes its start timestamp, and gives
//! it back after it commits or rolls back. Holders of a row then run one
//! after another: each starts after the previous one committed, so it reads
//! that commit and its prewrite finds nothing newer.
//!
//! Holds are advice, not isolation. They live in the leader's memory, are
//! never logged, vanish when leadership moves, and run out after a time. A
//! transaction that does not ask, or whose hold was lost, is still checked
//! by prewrite like any other: the worst a missing hold does is bring the
//! retry back. That is why nothing here needs the log.
//!
//! This table is pure state: time is a tick count the caller passes in, and
//! `W` is whatever the caller needs to answer a waiter (the server uses the
//! request's replier). Waiters are served in arrival order per row: a
//! request waits behind any earlier one still waiting for one of its rows,
//! so a stream of requests for one row cannot starve a request for two.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

struct Held {
    owner: u64,
    /// The hold is over at this tick.
    expires: u64,
}

struct Waiter<W> {
    owner: u64,
    keys: Vec<Vec<u8>>,
    /// Ticks a hold lasts once granted.
    ttl: u64,
    /// Give up waiting at this tick.
    deadline: u64,
    who: W,
}

pub struct RowHolds<W> {
    held: BTreeMap<Vec<u8>, Held>,
    waiting: VecDeque<Waiter<W>>,
}

impl<W> Default for RowHolds<W> {
    fn default() -> Self {
        RowHolds {
            held: BTreeMap::new(),
            waiting: VecDeque::new(),
        }
    }
}

/// What a step of the table decided for some waiters.
pub struct Settled<W> {
    /// These now hold every row they asked for.
    pub granted: Vec<W>,
    /// These waited until their deadline and hold nothing.
    pub timed_out: Vec<W>,
}

impl<W> RowHolds<W> {
    /// `owner` asks for all of `keys`, each hold lasting `ttl` ticks from
    /// the grant, waiting until tick `deadline` at most. Returns `who` in
    /// `granted` if it holds them now; otherwise it waits, and a later
    /// `release` or `tick` settles it. Asking again for rows the owner
    /// already holds renews them.
    pub fn acquire(
        &mut self,
        owner: u64,
        keys: Vec<Vec<u8>>,
        ttl: u64,
        deadline: u64,
        now: u64,
        who: W,
    ) -> Settled<W> {
        self.waiting.push_back(Waiter {
            owner,
            keys,
            ttl,
            deadline,
            who,
        });
        self.settle(now)
    }

    /// `owner` gives back `keys` (those it holds; others are left alone).
    pub fn release(&mut self, owner: u64, keys: &[Vec<u8>], now: u64) -> Settled<W> {
        for k in keys {
            if self.held.get(k).is_some_and(|h| h.owner == owner) {
                self.held.remove(k);
            }
        }
        self.settle(now)
    }

    /// Time passed: holds past their end are over, and waiters past their
    /// deadline give up.
    pub fn tick(&mut self, now: u64) -> Settled<W> {
        if self.waiting.is_empty() {
            // Nobody to grant to; expired holds are treated as free when
            // someone asks. Drop them now so the table does not grow.
            self.held.retain(|_, h| h.expires > now);
            return Settled {
                granted: Vec::new(),
                timed_out: Vec::new(),
            };
        }
        self.settle(now)
    }

    /// Forget everything (leadership moved). Returns every waiter.
    pub fn clear(&mut self) -> Vec<W> {
        self.held.clear();
        self.waiting.drain(..).map(|w| w.who).collect()
    }

    pub fn holds(&self) -> usize {
        self.held.len()
    }

    pub fn waiters(&self) -> usize {
        self.waiting.len()
    }

    fn settle(&mut self, now: u64) -> Settled<W> {
        self.held.retain(|_, h| h.expires > now);
        let mut out = Settled {
            granted: Vec::new(),
            timed_out: Vec::new(),
        };
        // Rows an earlier waiter is still waiting for: later waiters queue
        // behind it even if the row is free for them alone.
        let mut wanted: BTreeSet<Vec<u8>> = BTreeSet::new();
        let mut still = VecDeque::with_capacity(self.waiting.len());
        for w in self.waiting.drain(..) {
            // A request for rows its owner already holds is that owner's
            // request again (a client resends after a lost answer): renew,
            // whoever is waiting. Queued behind a waiter it would wait for
            // the one that waits for it.
            let owned = w
                .keys
                .iter()
                .all(|k| self.held.get(k).is_some_and(|h| h.owner == w.owner));
            let free = owned
                || w.keys.iter().all(|k| {
                    !wanted.contains(k) && self.held.get(k).is_none_or(|h| h.owner == w.owner)
                });
            if free {
                for k in &w.keys {
                    self.held.insert(
                        k.clone(),
                        Held {
                            owner: w.owner,
                            expires: now.saturating_add(w.ttl),
                        },
                    );
                }
                out.granted.push(w.who);
            } else if w.deadline <= now {
                out.timed_out.push(w.who);
            } else {
                wanted.extend(w.keys.iter().cloned());
                still.push_back(w);
            }
        }
        self.waiting = still;
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn k(s: &str) -> Vec<u8> {
        s.as_bytes().to_vec()
    }

    fn ask(t: &mut RowHolds<u32>, owner: u64, keys: &[&str], now: u64, who: u32) -> Settled<u32> {
        t.acquire(
            owner,
            keys.iter().map(|s| k(s)).collect(),
            100,
            now + 50,
            now,
            who,
        )
    }

    #[test]
    fn a_free_row_is_granted_at_once_and_a_held_one_waits_for_its_release() {
        let mut t = RowHolds::default();
        assert_eq!(ask(&mut t, 1, &["a"], 0, 10).granted, vec![10]);
        let s = ask(&mut t, 2, &["a"], 1, 20);
        assert!(s.granted.is_empty() && s.timed_out.is_empty());
        assert_eq!(t.waiters(), 1);
        // Another owner's release of the row changes nothing.
        assert!(t.release(3, &[k("a")], 2).granted.is_empty());
        assert_eq!(t.release(1, &[k("a")], 3).granted, vec![20]);
        assert_eq!((t.holds(), t.waiters()), (1, 0));
        // Owner 2 holds it now: owner 1 has to wait in turn.
        assert!(ask(&mut t, 1, &["a"], 4, 11).granted.is_empty());
    }

    #[test]
    fn several_rows_are_granted_together_or_not_at_all() {
        let mut t = RowHolds::default();
        assert_eq!(ask(&mut t, 1, &["b"], 0, 10).granted, vec![10]);
        assert!(ask(&mut t, 2, &["a", "b"], 1, 20).granted.is_empty());
        // "a" was free, but owner 2 does not hold it while it waits for "b":
        // nothing is held half.
        assert_eq!(t.holds(), 1);
        assert_eq!(t.release(1, &[k("b")], 2).granted, vec![20]);
        assert_eq!(t.holds(), 2);
    }

    #[test]
    fn waiters_of_a_row_are_served_in_arrival_order() {
        let mut t = RowHolds::default();
        ask(&mut t, 1, &["a"], 0, 10);
        ask(&mut t, 2, &["a"], 1, 20);
        ask(&mut t, 3, &["a"], 2, 30);
        assert_eq!(t.release(1, &[k("a")], 3).granted, vec![20]);
        assert_eq!(t.release(2, &[k("a")], 4).granted, vec![30]);
    }

    #[test]
    fn a_later_request_does_not_pass_an_earlier_one_waiting_for_the_same_row() {
        let mut t = RowHolds::default();
        ask(&mut t, 1, &["a"], 0, 10);
        // Owner 2 waits for "a" and "b"; "b" is free.
        ask(&mut t, 2, &["a", "b"], 1, 20);
        // Owner 3 wants only "b". It is free, but owner 2 asked first.
        assert!(ask(&mut t, 3, &["b"], 2, 30).granted.is_empty());
        // A row nobody earlier wants is not held up.
        assert_eq!(ask(&mut t, 4, &["c"], 2, 40).granted, vec![40]);
        assert_eq!(t.release(1, &[k("a")], 3).granted, vec![20]);
        assert_eq!(t.release(2, &[k("a"), k("b")], 4).granted, vec![30]);
    }

    #[test]
    fn a_hold_runs_out_and_the_next_waiter_gets_the_row() {
        let mut t = RowHolds::default();
        // ttl 100: held through tick 99.
        ask(&mut t, 1, &["a"], 0, 10);
        t.acquire(2, vec![k("a")], 100, 500, 1, 20);
        assert!(t.tick(99).granted.is_empty());
        assert_eq!(t.tick(100).granted, vec![20]);
        // The first owner's late release must not take the row from owner 2.
        t.release(1, &[k("a")], 101);
        assert!(ask(&mut t, 3, &["a"], 102, 30).granted.is_empty());
    }

    #[test]
    fn an_expired_hold_is_free_to_the_next_request_without_a_tick() {
        let mut t = RowHolds::default();
        ask(&mut t, 1, &["a"], 0, 10);
        assert_eq!(ask(&mut t, 2, &["a"], 100, 20).granted, vec![20]);
    }

    #[test]
    fn a_waiter_gives_up_at_its_deadline_and_stops_holding_others_back() {
        let mut t = RowHolds::default();
        ask(&mut t, 1, &["a"], 0, 10);
        // Waits until tick 51 at most.
        ask(&mut t, 2, &["a", "b"], 1, 20);
        assert!(ask(&mut t, 3, &["b"], 2, 30).granted.is_empty());
        let s = t.tick(50);
        assert!(s.granted.is_empty() && s.timed_out.is_empty());
        let s = t.tick(51);
        assert_eq!(s.timed_out, vec![20]);
        // Owner 3 was only behind owner 2.
        assert_eq!(s.granted, vec![30]);
    }

    #[test]
    fn asking_again_renews_the_owners_own_holds() {
        let mut t = RowHolds::default();
        ask(&mut t, 1, &["a"], 0, 10);
        // Renewed at tick 90 for 100 more.
        assert_eq!(ask(&mut t, 1, &["a"], 90, 11).granted, vec![11]);
        t.acquire(2, vec![k("a")], 100, 500, 91, 20);
        assert!(t.tick(189).granted.is_empty());
        assert_eq!(t.tick(190).granted, vec![20]);
    }

    #[test]
    fn the_holders_own_request_again_is_granted_though_someone_waits() {
        let mut t = RowHolds::default();
        ask(&mut t, 1, &["a"], 0, 10);
        assert!(ask(&mut t, 2, &["a"], 1, 20).granted.is_empty());
        // Owner 1's request arrives a second time (its first answer was
        // lost). Owner 2 waits for owner 1, so queued behind owner 2 it
        // would never be granted and its holder would never be told.
        let s = ask(&mut t, 1, &["a"], 2, 11);
        assert_eq!(s.granted, vec![11]);
        assert_eq!((t.holds(), t.waiters()), (1, 1));
        // Owner 2 is still next.
        assert_eq!(t.release(1, &[k("a")], 3).granted, vec![20]);
        // Rows the owner holds only in part are not a renewal: "b" is
        // wanted by nobody, but "a" is owner 2's now.
        assert!(ask(&mut t, 1, &["a", "b"], 4, 12).granted.is_empty());
    }

    #[test]
    fn clear_returns_every_waiter_and_frees_every_row() {
        let mut t = RowHolds::default();
        ask(&mut t, 1, &["a"], 0, 10);
        ask(&mut t, 2, &["a"], 1, 20);
        ask(&mut t, 3, &["a"], 1, 30);
        assert_eq!(t.clear(), vec![20, 30]);
        assert_eq!((t.holds(), t.waiters()), (0, 0));
        assert_eq!(ask(&mut t, 4, &["a"], 2, 40).granted, vec![40]);
    }

    #[test]
    fn idle_ticks_drop_expired_holds() {
        let mut t = RowHolds::default();
        ask(&mut t, 1, &["a"], 0, 10);
        t.tick(99);
        assert_eq!(t.holds(), 1);
        t.tick(100);
        assert_eq!(t.holds(), 0);
    }
}
