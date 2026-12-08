"""The committed learner-nemesis reports say which servers produced them.

Each file under results/evidence/jepsen-learner/run-*/ is named
<fixed|broken>-cq-<on|off>-s<seed>.json; its params must agree: a broken
run was built with the negative-controls feature and ran with
RKV_BREAK=learner-read-quorum, a fixed one with neither, and check_quorum
matches cq-on/off. The negative control under results/evidence/jepsen/
must have run the break with check-quorum off.
"""

import glob
import json
import os
import re
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


class LearnerEvidence(unittest.TestCase):
    def test_every_report_records_the_build_and_check_quorum_its_name_claims(self):
        paths = glob.glob(
            os.path.join(ROOT, "results/evidence/jepsen-learner/run-*/*.json")
        )
        self.assertTrue(paths)
        for p in paths:
            m = re.fullmatch(
                r"(fixed|broken)-cq-(on|off)-s(\d+)\.json", os.path.basename(p)
            )
            self.assertTrue(m, p)
            with open(p) as f:
                params = json.load(f)["params"]
            broken = m.group(1) == "broken"
            self.assertEqual(params["check_quorum"], m.group(2) == "on", p)
            self.assertEqual(params["negative_controls_build"], broken, p)
            self.assertEqual(
                params["rkv_break"], "learner-read-quorum" if broken else None, p
            )
            self.assertEqual(params["seed"], int(m.group(3)), p)
            self.assertEqual(params["nemesis"], ["learner"], p)

    def test_the_negative_control_ran_the_break_with_check_quorum_off(self):
        p = os.path.join(
            ROOT, "results/evidence/jepsen/negative-learner-read-quorum.json"
        )
        with open(p) as f:
            d = json.load(f)
        self.assertEqual(d["params"]["rkv_break"], "learner-read-quorum")
        self.assertTrue(d["params"]["negative_controls_build"])
        self.assertFalse(d["params"]["check_quorum"])
        self.assertIs(d["linearizable"], False)


if __name__ == "__main__":
    unittest.main()
