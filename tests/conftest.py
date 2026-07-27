"""
conftest.py — shared pytest fixtures for QueueCTL black-box tests.

All tests shell out to `python -m queuectl ...` just like the grader will.
We never call Python functions directly.
"""

import json
import os
import subprocess
import sys
import tempfile
import time

import pytest


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def run(args, db_path, input_data=None, timeout=15):
    """
    Run `python -m queuectl <args>` with QUEUECTL_DB pointing at db_path.
    Returns (returncode, stdout_str, stderr_str).
    """
    env = os.environ.copy()
    env["QUEUECTL_DB"] = db_path

    result = subprocess.run(
        [sys.executable, "-m", "queuectl"] + args,
        capture_output=True,
        text=True,
        timeout=timeout,
        input=input_data,
        env=env,
        cwd=os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    )
    return result.returncode, result.stdout, result.stderr


def enqueue(db_path, job_id, command, **extra):
    """Helper: enqueue a job and return (returncode, stdout, stderr)."""
    payload = {"id": job_id, "command": command, **extra}
    return run(["enqueue", json.dumps(payload)], db_path)


def list_jobs(db_path, state=None):
    """Helper: run `list` and return parsed JSON list."""
    args = ["list", "--json"]
    if state:
        args += ["--state", state]
    rc, out, err = run(args, db_path)
    assert rc == 0, f"list failed:\n  stdout={out!r}\n  stderr={err!r}"
    return json.loads(out)


def get_status(db_path):
    """Helper: run `status --json` and return parsed dict."""
    rc, out, err = run(["status", "--json"], db_path)
    assert rc == 0, f"status failed:\n  stdout={out!r}\n  stderr={err!r}"
    return json.loads(out)


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture
def db(tmp_path):
    """
    Yields a path to a fresh, empty QueueCTL SQLite database.
    The path is passed via QUEUECTL_DB env var in every `run()` call.
    """
    db_path = str(tmp_path / "test_queuectl.db")
    # Touch the DB by running `status` (which initialises schema). 
    # It's okay if this fails — the schema init will happen on first real command.
    yield db_path
