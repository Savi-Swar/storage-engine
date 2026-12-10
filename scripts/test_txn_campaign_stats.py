"""Tests for scripts/txn_campaign_stats.py."""

import json
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import txn_campaign_stats


class TxnCampaignStats(unittest.TestCase):
    def write(self, arts, name, fname, body):
        d = os.path.join(arts, name)
        os.makedirs(d, exist_ok=True)
        with open(os.path.join(d, fname), "w") as f:
            json.dump(body, f)

    def test_chunks_are_totalled_and_the_median_rate_taken(self):
        with tempfile.TemporaryDirectory() as arts:
            for job, chunk, committed, conflicts in [
                (0, 0, 100, 50),
                (0, 1, 200, 40),
                (1, 0, 100, 10),
            ]:
                self.write(
                    arts,
                    f"campaign-txn-skew-job{job}-chunk{chunk}",
                    "1796400000.json",
                    {
                        "stats": {
                            "txn_committed": committed,
                            "txn_conflicts": conflicts,
                            "txn_audits": 7,
                        }
                    },
                )
            # The chunk record beside a report, and a job's state artifact,
            # are not reports.
            self.write(
                arts, "campaign-txn-skew-job0-chunk0", "chunk.json", {"stats": {}}
            )
            self.write(arts, "campaign-txn-skew-job0-state", "x.json", {"stats": {}})
            got = txn_campaign_stats.stats(arts, "9")
        self.assertEqual(got["run_id"], "9")
        self.assertEqual(got["chunks"], 3)
        self.assertEqual(
            (got["committed"], got["conflicts"], got["audits"]), (400, 100, 21)
        )
        # Rates 0.5, 0.2 and 0.1: the median, not the pooled 0.25.
        self.assertEqual(got["conflicts_per_commit_median"], 0.2)
        self.assertEqual(
            [(r["job"], r["chunk"]) for r in got["per_chunk"]], [(0, 0), (0, 1), (1, 0)]
        )


if __name__ == "__main__":
    unittest.main()
