"""Tests for scripts/check_rt_seams.py."""

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import check_rt_seams


class RtSeams(unittest.TestCase):
    def test_each_direct_call_is_flagged(self):
        src = "\n".join(
            [
                "let t = Instant::now();",
                "let w = std::time::SystemTime::now();",
                "std::thread::sleep(d);",
                "std::thread::spawn(f);",
                "std::thread::Builder::new()",
                "let id = rand::random();",
                "let x = rx.recv_timeout(d);",
                "let m: HashMap<u64, u64> = HashMap::new();",
                "let s: HashSet<u64> = HashSet::new();",
                "while let Ok(ev) = rx.recv() {",
                "let _ = handle.join();",
                "cv: Condvar,",
                "if lock.try_lock().is_err() {",
                "stats.read += t0.elapsed();",
            ]
        )
        errors = check_rt_seams.check_text("f.rs", src)
        self.assertEqual([e.split(":")[1] for e in errors], [str(n) for n in range(1, 15)])

    def test_seams_markers_comments_and_tests_pass(self):
        src = "\n".join(
            [
                "let t = super::rt::now();",
                "super::rt::sleep(d);",
                "let x = super::rt::recv_timeout(&rx, d);",
                "let _ = rt::join(h);",
                "stats.read += rt::elapsed(t0);",
                "let p = dir.join(\"LOCK\");",
                "let m = self.writer.try_lock_for(d);",
                "let t = Instant::now(); // rt-ok: TCP only",
                "// rt-ok: TCP only",
                "let x = rx.recv_timeout(d);",
                "// Instant::now() in a comment is fine",
                "#[cfg(test)]",
                "mod tests { fn t() { std::thread::sleep(d); } }",
            ]
        )
        self.assertEqual(check_rt_seams.check_text("f.rs", src), [])

    def test_a_test_only_item_does_not_hide_the_code_after_it(self):
        src = "\n".join(
            [
                "#[cfg(test)]",
                "pauses: RacePauses,",
                "let t = Instant::now();",
                "#[cfg(test)]",
                "mod tests {",
                "    let u = Instant::now();",
                "}",
            ]
        )
        errors = check_rt_seams.check_text("f.rs", src)
        self.assertEqual([e.split(":")[1] for e in errors], ["3"])

    def test_a_marker_two_lines_up_does_not_count(self):
        src = "// rt-ok: TCP only\nlet a = 1;\nlet t = Instant::now();"
        self.assertEqual(len(check_rt_seams.check_text("f.rs", src)), 1)


if __name__ == "__main__":
    unittest.main()
