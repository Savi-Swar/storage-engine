Prediction for batched reads in TPC-C, written 2026-12-08T13:30Z before any run with them
(the only data seen: the committed Linux reports of run 47623697354, fsync off, where reads are
114.65 of 146.60 ms per New-Order commit at 32 terminals and 73% of all client time over the mix).

1. Linux runner, fsync off, 32 terminals (tpcc-ab, before = main):
   - transactions/s: 1.8x to 3.0x of before.
   - New-Order: read requests per commit from 31.7 to under 4; read ms per commit from about 115 to under 15.
   - New-Order conflict retries per commit: down from 0.34 to under 0.25, because a shorter
     transaction holds its snapshot for less time. (Less sure of this one.)
   - Stock-Level: from about 410 ms to under 40 ms per commit.
2. Laptop, fsync on, 32 terminals: 1.1x to 1.6x. Guess: the four log rounds per New-Order
   (two timestamps, prewrite, commit), each with F_FULLFSYNC on three replicas, dominate there,
   not reads. If reads are over half of New-Order's time there too, this is wrong and the gain is larger.
3. Laptop, fsync off, 32 terminals: 1.5x to 3.0x.
4. With 1 terminal (Linux, fsync off): about 1.4x (New-Order 13.4 ms, of which reads 4.7 ms; Stock-Level 55 ms, nearly all reads).
