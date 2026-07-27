"""
test_scenarios.py — 5 black-box scenario tests for QueueCTL.

These tests shell out to `python -m queuectl` exactly as the grader will.
They are written FIRST (Phase 0), before the implementation, so they fail
initially and become the build target.

Run with:  make test   OR   pytest tests/ -v
"""

import json
import os
import subprocess
import sys
import time

import pytest

from tests.conftest import run, enqueue, list_jobs, get_status


# ===========================================================================
# Scenario 1 — Basic enqueue → worker executes → job completes
# ===========================================================================

class TestScenario1BasicExecution:
    """
    Enqueue a job whose command succeeds (exit 0).
    Start a worker, wait for it to finish, then verify the job is 'completed'.
    """

    def test_enqueue_and_complete(self, db, tmp_path):
        # 1. Enqueue a job that writes a sentinel file
        sentinel = str(tmp_path / "done.txt")
        cmd = f"touch {sentinel}"
        rc, out, err = enqueue(db, "job-001", cmd)
        assert rc == 0, f"enqueue failed: {err}"

        # 2. Verify it appears in list with state=pending
        jobs = list_jobs(db, state="pending")
        assert any(j["id"] == "job-001" for j in jobs), \
            f"job-001 not found in pending: {jobs}"

        # 3. Start a worker (non-blocking, runs for up to 10s then exits)
        env = os.environ.copy()
        env["QUEUECTL_DB"] = db
        worker = subprocess.Popen(
            [sys.executable, "-m", "queuectl", "worker", "start"],
            env=env,
            cwd=os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
        )

        # 4. Wait for job to complete (max 15s)
        deadline = time.time() + 15
        completed = False
        while time.time() < deadline:
            time.sleep(0.5)
            jobs = list_jobs(db, state="completed")
            if any(j["id"] == "job-001" for j in jobs):
                completed = True
                break

        worker.terminate()
        worker.wait(timeout=5)

        assert completed, "job-001 never reached 'completed' state"
        assert os.path.exists(sentinel), "sentinel file was never created"


# ===========================================================================
# Scenario 2 — Retry logic and dead-letter queue
# ===========================================================================

class TestScenario2RetryAndDLQ:
    """
    Enqueue a job whose command always fails (exit 1).
    Default max_retries=3, so it should eventually become 'dead'.
    Then dlq retry resets it to pending.
    """

    def test_failing_job_goes_dead_then_dlq_retry(self, db):
        # Enqueue a job that always fails, with fast backoff (backoff_base=1)
        rc, _, err = run(["config", "set", "backoff-base", "1"], db)
        assert rc == 0, f"config set failed: {err}"

        rc, _, err = enqueue(db, "job-fail", "exit 1", max_retries=3)
        assert rc == 0, f"enqueue failed: {err}"

        # Start worker
        env = os.environ.copy()
        env["QUEUECTL_DB"] = db
        worker = subprocess.Popen(
            [sys.executable, "-m", "queuectl", "worker", "start"],
            env=env,
            cwd=os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
        )

        # Wait for it to go dead (max 60s with backoff_base=1 and 3 retries)
        deadline = time.time() + 60
        dead = False
        while time.time() < deadline:
            time.sleep(1)
            jobs = list_jobs(db, state="dead")
            if any(j["id"] == "job-fail" for j in jobs):
                dead = True
                break

        worker.terminate()
        worker.wait(timeout=5)

        assert dead, "job-fail never reached 'dead' state"

        # DLQ list should show it
        rc, out, err = run(["dlq", "list", "--json"], db)
        assert rc == 0
        dlq_jobs = json.loads(out)
        assert any(j["id"] == "job-fail" for j in dlq_jobs)

        # DLQ retry should reset it to pending with attempts=0
        rc, _, err = run(["dlq", "retry", "job-fail"], db)
        assert rc == 0, f"dlq retry failed: {err}"

        jobs = list_jobs(db, state="pending")
        retried = next((j for j in jobs if j["id"] == "job-fail"), None)
        assert retried is not None, "job-fail not back in pending after dlq retry"
        assert retried["attempts"] == 0, \
            f"attempts should be 0 after dlq retry, got {retried['attempts']}"
