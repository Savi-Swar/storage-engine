"""How a Zipfian 0.99 read load over 1,000,000 scrambled keys spreads over
16, 64 and 256 block-cache shards (prediction.md's table).

Each key lands in a random block (4 keys a block), each block in a random
shard, as FNV-scrambled keys and a hashed shard index do. For 20 seeds,
prints the hottest and the median shard's share of the accesses, the sum
of squared shares (the long-wait rate under the model that a shard's long
waits grow with the square of its share) and, under the same model, the
hottest shard's share of the long waits.
"""

import random
import statistics

N, THETA, PER_BLOCK, SEEDS = 1_000_000, 0.99, 4, 20


def main():
    w = [i**-THETA for i in range(1, N + 1)]
    z = sum(w)
    w = [x / z for x in w]
    res = {}
    for seed in range(SEEDS):
        rng = random.Random(seed)
        blocks = [0.0] * (N // PER_BLOCK)
        for x in w:
            blocks[rng.randrange(len(blocks))] += x
        for shards in (16, 64, 256):
            share = [0.0] * shards
            for b in blocks:
                share[rng.randrange(shards)] += b
            res.setdefault(shards, []).append(
                (max(share), statistics.median(share), sum(x * x for x in share))
            )
    base = statistics.median(c for *_, c in res[16])
    for shards, r in res.items():
        hot = [a for a, _, _ in r]
        sq = statistics.median(c for *_, c in r)
        print(
            f"shards={shards} hottest={statistics.median(hot):.3f}"
            f" ({min(hot):.3f} to {max(hot):.3f})"
            f" median={statistics.median(b for _, b, _ in r):.4f}"
            f" sumsq={sq:.5f} vs16={sq / base:.3f} uniform_vs16={16 / shards:.4f}"
            f" hottest_share_of_long_waits={statistics.median(a * a / c for a, _, c in r):.2f}"
            f" ({min(a * a / c for a, _, c in r):.2f} to {max(a * a / c for a, _, c in r):.2f})"
        )


if __name__ == "__main__":
    main()
