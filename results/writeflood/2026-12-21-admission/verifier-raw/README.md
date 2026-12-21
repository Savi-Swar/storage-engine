# The verifier's raw results for PR 166

Written by the verifier session's runner (`batch-4f329ff.py.txt`, a Python
script kept as text) on offload, at PR 166's head 4f329ff. Copied here
unchanged so the figures cited in `../outcome.md`, the README and
`docs/flakes.md` outlive the offload artifacts.

- `batch-n9-50886042278.json`: main c9e5494 against the head, the
  `tests/slow_disk.rs` read flood paired on one runner (AMD EPYC 9V45),
  quiet, under 8 and under 24 busy loops.
- `batch-n5-50884543789.json`: the head under 24 busy loops on an AMD EPYC
  9V74: the burst test's tick share (lowest 0.142), the read flood, the read
  index test and leader_status.
- `batch-n4-50883582149.json`: the head under 8 busy loops (AMD EPYC 7763).
