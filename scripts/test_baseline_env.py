"""No agent variable reaches an external baseline (scripts/baseline_env.py).

Run: python3 -I -m unittest discover -s scripts -p 'test_baseline_env.py'
"""
import ast
import os
import sys
import unittest
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import baseline_env  # noqa: E402
import duckdb_ticks  # noqa: E402

# Commands that start an external baseline. A script here that names one in
# a subprocess call must build the call's environment with clean_env().
BASELINE_COMMANDS = ("duckdb",)
AGENT_ENV = {"CLAUDECODE": "1", "CLAUDE_CODE_ENTRYPOINT": "x", "AI_AGENT": "claude",
             "DUCKDB_AGENT_MODE": "1", "CURSOR_AGENT": "1"}


class Done:
    returncode = 0
    stdout = "v0\n"
    stderr = ""


class CleanEnv(unittest.TestCase):
    def test_agent_variables_are_removed_and_the_rest_kept(self):
        env = dict(AGENT_ENV, PATH="/bin", HOME="/h", CLAUDE_EFFORT="high", MY_CLAUDE="kept")
        out = baseline_env.clean_env(env)
        self.assertEqual(out, {"PATH": "/bin", "HOME": "/h", "MY_CLAUDE": "kept"})

    def test_it_reads_this_process_by_default_and_does_not_change_it(self):
        with mock.patch.dict(os.environ, AGENT_ENV):
            out = baseline_env.clean_env()
            self.assertEqual(os.environ["CLAUDECODE"], "1")
        self.assertFalse([k for k in out if baseline_env.is_agent_var(k)])
        self.assertIn("PATH", out)


class DuckdbCalls(unittest.TestCase):
    def calls_under_an_agent(self, fn):
        seen = []

        def run(cmd, **kw):
            seen.append((cmd, kw.get("env")))
            return Done()

        with mock.patch.dict(os.environ, AGENT_ENV), mock.patch.object(duckdb_ticks.subprocess, "run", run):
            fn()
        return seen

    def check(self, seen, n):
        duck = [(c, e) for c, e in seen if c[0] == "duckdb"]
        self.assertEqual(len(duck), n, seen)
        for cmd, env in duck:
            self.assertIsNotNone(env, f"{cmd} inherits the caller's environment")
            self.assertEqual([k for k in env if baseline_env.is_agent_var(k)], [], cmd)
            self.assertIn("PATH", env)
            self.assertIn("-no-agent", cmd)

    def test_a_query_gets_no_agent_variable(self):
        self.check(self.calls_under_an_agent(lambda: duckdb_ticks.duck("x.duckdb", "select 1;")), 1)

    def test_the_version_call_gets_no_agent_variable(self):
        self.check(self.calls_under_an_agent(duckdb_ticks.machine), 1)


class EveryScript(unittest.TestCase):
    def test_a_script_that_starts_a_baseline_cleans_its_environment(self):
        """Each subprocess call in scripts/ whose command names a baseline
        passes env=, and the module uses clean_env."""
        found = 0
        for name in sorted(os.listdir(HERE)):
            if not name.endswith(".py") or name.startswith("test_"):
                continue
            src = open(os.path.join(HERE, name)).read()
            tree = ast.parse(src)
            for node in ast.walk(tree):
                if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                        and isinstance(node.func.value, ast.Name) and node.func.value.id == "subprocess"):
                    continue
                words = {c.value for c in ast.walk(node) if isinstance(c, ast.Constant) and isinstance(c.value, str)}
                if not words & set(BASELINE_COMMANDS):
                    continue
                found += 1
                env = [k for k in node.keywords if k.arg == "env"]
                self.assertTrue(env, f"{name}:{node.lineno}: a baseline started without env=")
                self.assertIn("clean_env", ast.unparse(env[0].value), f"{name}:{node.lineno}")
        self.assertGreaterEqual(found, 1, "the scan no longer finds duckdb_ticks.py's call")

    def test_the_helper_through_sh_is_covered_too(self):
        # duckdb_ticks.sh() takes the command as arguments, so the scan above
        # cannot see "duckdb" in its subprocess call: pin that it cleans.
        src = open(os.path.join(HERE, "duckdb_ticks.py")).read()
        fn = [n for n in ast.walk(ast.parse(src)) if isinstance(n, ast.FunctionDef) and n.name == "sh"][0]
        self.assertIn("env=clean_env()", ast.unparse(fn))


if __name__ == "__main__":
    unittest.main()
