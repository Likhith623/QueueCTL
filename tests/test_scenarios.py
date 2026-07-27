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


# ===========================================================================
# Scenario 3 — No double execution under concurrent workers (stress test)
# ===========================================================================

class TestScenario3NoDuplicates:
    """
    Enqueue 20 jobs. Run 3 workers concurrently.
    Verify each job is executed exactly once (no duplicates).
    This tests the BEGIN IMMEDIATE atomic claim.
    """

    def test_no_duplicate_executions(self, db, tmp_path):
        # Each job appends its ID to a shared log file (one line per execution)
        log_file = str(tmp_path / "executions.log")
        n_jobs = 20

        for i in range(n_jobs):
            cmd = f"echo job-{i:03d} >> {log_file}"
            rc, _, err = enqueue(db, f"job-{i:03d}", cmd)
            assert rc == 0, f"enqueue {i} failed: {err}"

        # Start 3 workers
        env = os.environ.copy()
        env["QUEUECTL_DB"] = db
        cwd = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        workers = [
            subprocess.Popen(
                [sys.executable, "-m", "queuectl", "worker", "start"],
                env=env, cwd=cwd,
            )
            for _ in range(3)
        ]

        # Wait until all jobs complete (max 60s)
        deadline = time.time() + 60
        while time.time() < deadline:
            time.sleep(1)
            completed = list_jobs(db, state="completed")
            if len(completed) == n_jobs:
                break

        for w in workers:
            w.terminate()
            w.wait(timeout=5)

        # Verify exactly n_jobs completed
        completed = list_jobs(db, state="completed")
        assert len(completed) == n_jobs, \
            f"Expected {n_jobs} completed, got {len(completed)}"

        # Verify no duplicates in the execution log
        if os.path.exists(log_file):
            with open(log_file) as f:
                lines = [l.strip() for l in f if l.strip()]
            assert len(lines) == len(set(lines)), \
                f"Duplicate executions found: {[l for l in lines if lines.count(l) > 1]}"


# ===========================================================================
# Scenario 4 — Crash recovery (orphan job picked up by another worker)
# ===========================================================================

class TestScenario4CrashRecovery:
    """
    Start a worker, give it a long-running job, then kill -9 the worker.
    A second worker should pick up the orphaned job within ~20s.
    """

    def test_orphan_recovered_within_20s(self, db, tmp_path):
        sentinel = str(tmp_path / "recovered.txt")
        # First run: long job that the worker will be killed mid-way
        rc, _, err = enqueue(db, "job-orphan", "sleep 30")
        assert rc == 0

        env = os.environ.copy()
        env["QUEUECTL_DB"] = db
        cwd = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

        # Start first worker
        w1 = subprocess.Popen(
            [sys.executable, "-m", "queuectl", "worker", "start"],
            env=env, cwd=cwd,
        )

        # Wait until job is claimed (processing)
        deadline = time.time() + 10
        while time.time() < deadline:
            time.sleep(0.5)
            processing = list_jobs(db, state="processing")
            if any(j["id"] == "job-orphan" for j in processing):
                break
        else:
            w1.terminate()
            pytest.fail("job-orphan never reached 'processing' state")

        # Kill the worker (simulate crash)
        import signal
        os.kill(w1.pid, signal.SIGKILL)
        w1.wait()
        kill_time = time.time()

        # Start a second worker
        w2 = subprocess.Popen(
            [sys.executable, "-m", "queuectl", "worker", "start"],
            env=env, cwd=cwd,
        )

        # Wait for orphan to be re-claimed (max 25s to give some slack)
        deadline = time.time() + 25
        recovered = False
        while time.time() < deadline:
            time.sleep(0.5)
            processing = list_jobs(db, state="processing")
            if any(j["id"] == "job-orphan" for j in processing):
                elapsed = time.time() - kill_time
                assert elapsed <= 22, \
                    f"Orphan recovered too slowly: {elapsed:.1f}s (want <=22s)"
                recovered = True
                break

        w2.terminate()
        w2.wait(timeout=5)

        assert recovered, "job-orphan was never re-claimed after worker crash"


# ===========================================================================
# Scenario 5 — list --json output is pure JSON (nothing else on stdout)
# ===========================================================================

class TestScenario5PureJsonOutput:
    """
    list --json must output ONLY valid JSON on stdout.
    Any extra text (debug prints, log lines) is a disqualifier.
    """

    def test_list_json_is_pure_json(self, db):
        rc, _, _ = enqueue(db, "job-pure", "echo hello")
        assert rc == 0

        rc, out, err = run(["list", "--json"], db)
        assert rc == 0, f"list failed: {err}"

        # Must be parseable as JSON — no leading/trailing garbage
        try:
            data = json.loads(out)
        except json.JSONDecodeError as e:
            pytest.fail(f"stdout is not valid JSON: {e}\nstdout was: {out!r}")

        assert isinstance(data, list), f"Expected a JSON list, got {type(data)}"

    def test_list_json_state_filter_is_pure_json(self, db):
        rc, _, _ = enqueue(db, "job-filter", "echo world")
        assert rc == 0

        rc, out, err = run(["list", "--json", "--state", "pending"], db)
        assert rc == 0
        try:
            data = json.loads(out)
        except json.JSONDecodeError as e:
            pytest.fail(f"stdout not valid JSON: {e}\nstdout was: {out!r}")
        assert isinstance(data, list)
        assert all(j["state"] == "pending" for j in data), \
            f"Non-pending jobs in filtered output: {data}"

    def test_errors_go_to_stderr_not_stdout(self, db):
        """Invalid JSON payload must error to stderr, not stdout."""
        rc, out, err = run(["enqueue", "not-valid-json"], db)
        assert rc != 0, "enqueue with bad JSON should return non-zero"
        # stdout must be empty or at most an empty string
        assert out.strip() == "", \
            f"Error output leaked to stdout: {out!r}"
        assert err.strip() != "", "Error message should appear on stderr"
