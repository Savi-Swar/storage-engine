# Where a random fill's memory goes (Jan 1, 2027)

`examples/memgrowth.rs` on an Apple M-series laptop with other work running (one-minute
load 3.6 to 6.9 at the starts), at main 899762a. Not a speed measurement. File
names: platform, records, and either `max_open_files` (100 B values) or the
value size. `fd256` ran with `ulimit -n 256` and stopped with "Too many open
files"; its tail repeats because the sampler outlived the writers.

`dead_open` and `dead_disk` are files already deleted that the process still
holds open, and their bytes in MiB. `large` is live heap in allocations of
16 KiB or more, which is mostly each open table's index and filter.

`mac-24M-pair-*` ran the same fill with both builds in turn (base, head, head,
base), on battery: base is 899762a, head has the fix. Load times were 61 and
72 s for base and 63 and 67 s for head. Base peaked at 793 and 846 MiB with up
to 347 deleted tables open, head at 500 and 512 MiB with none. An earlier run
of the fix took 176 s with the test suite running beside it; it is not kept
here, and these four were run to see whether the fix was the cause.
