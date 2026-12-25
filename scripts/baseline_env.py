"""The environment an external baseline (DuckDB's shell today) is run in.

A baseline is timed as a person would run it, so nothing of the agent
session that starts the harness may reach it: DuckDB's shell reads agent
variables to choose its output mode. `clean_env()` is the caller's
environment without them, and every harness that starts an external
baseline passes it (`scripts/test_baseline_env.py` checks that).
"""
import os

# Removed by exact name, and every name that starts with a prefix below.
AGENT_VARS = ("AI_AGENT", "DUCKDB_AGENT_MODE", "CURSOR_AGENT", "CODEX_SANDBOX")
AGENT_PREFIXES = ("CLAUDE",)


def is_agent_var(name):
    return name in AGENT_VARS or name.startswith(AGENT_PREFIXES)


def clean_env(env=None):
    """A copy of `env` (default: this process's) without agent variables."""
    src = os.environ if env is None else env
    return {k: v for k, v in src.items() if not is_agent_var(k)}
