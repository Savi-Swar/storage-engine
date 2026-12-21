# Addendum to the prediction (Dec 21), before any A/B run

`prediction.md` is unchanged since it was pushed (b23d7d1). This addendum
records what writing the tests found before the bench ran, and the change
it led to. The outcome scores `prediction.md` as written.

## Found in the in-process tests (Mac, `tests/admission.rs`)

- **Applying is what a write burst costs the loop.** A leader given
  100,000 pipelined 256-byte puts on one connection (test cluster: 5 ms
  tick, no fsync) ran 0.2% to 0.5% of its ticks with neither admission
  bound (2 runs), and the burst took 50 to 57 s. With both bounds in
  place it still ran only 2% to 8% (3 runs). A `sample` profile put about
  75% of each replica loop's time in applying committed entries: each is
  its own engine write (one WAL `write` call), and nothing bounds how
  many one pass applies.
- **The status measure in the prediction does not separate.** With no
  bounds, only 1,100 to 1,400 puts were answered `Ok` while the status
  request waited, under the predicted 2 x 4,096. Proposing a queued write
  is cheap; its answer comes at apply. The queue depth a status request
  can wait behind is what the bound sets, so the test asserts that (at
  most 4,097: the bound plus the status request).

## A third bound, not in the prediction

`process_ready` applies committed entries until the next tick is due,
past a floor of 1 entry, and leaves the rest committed for the next
Ready (the `hold_apply` failpoint already defers all of them the same
way). A pass starts no further Raft round once the tick is due, and runs
again at once, without waiting for an event, while entries are left.
Still no change under `src/raft`.

With all three: 74% to 80% of the ticks on a Mac (3 runs). Floors of 16
and 4 gave 43% to 47% and 66% to 73%.

## What this changes for the A/B

The A/B runs as `prediction.md` describes. Two of its guesses look wrong
now, from the in-process runs; they are scored as written:

- **Prediction 1** (main's leader probes time out at 2 s): in-process, a
  status request waited about 0.7 s behind a 100,000-put burst with no
  bounds. I now expect fewer than half of main's probes to time out.
- **Prediction 6** (main's flood 2 to 40 s): in-process, main's
  per-entry apply rate was about 2,000 a second, so 200,000 puts may take
  over 100 s with fsync on.

Added, for the A/B:

10. **Branch: no put answered `Overloaded` is ever applied, and every put
    answered `Ok` reads back, in every round** (a requirement).
11. **Main and branch both keep their leader in every round** under
    production settings (150 ms election timeout, check-quorum on). Main's
    leader runs few ticks, but its appends keep the followers' timers
    reset, and check-quorum counts its own ticks, so a starved leader
    steps down later, not sooner. If main loses its leader, that is the
    cost the apply bound removes.
