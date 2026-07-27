"""
worker.py — Worker process execution engine for QueueCTL.

Design decisions:
  - Workers are real OS processes (multiprocessing.Process), NOT threads.
    A threading.Lock() only protects within one process; separate processes
    each have their own memory, so cross-process safety requires the
    BEGIN IMMEDIATE SQLite transaction in db.claim_job().
  - Graceful shutdown: SIGINT/SIGTERM sets a flag; the loop checks it AFTER
    the current subprocess finishes -- never killed mid-job.
  - Heartbeat: a background thread updates last_heartbeat every 5 seconds.
  - Orphan scan: every poll loop iteration, the worker resets stale jobs from
    crashed peers back to 'pending', so any live worker can recover them.
  - `worker stop`: reads the workers table, sends SIGTERM. Uses os.kill(pid, 0)
    to check liveness; cleans up stale rows for crashed workers.
"""

import multiprocessing
import os
import signal
import subprocess
import sys
import threading
import time
import uuid

from queuectl import db as _db

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

POLL_INTERVAL = 1.5       # seconds between claim attempts
HEARTBEAT_INTERVAL = 5    # seconds between heartbeat updates
STALE_THRESHOLD = 15      # seconds before a worker is considered dead


# ---------------------------------------------------------------------------
# Heartbeat thread
# ---------------------------------------------------------------------------

class HeartbeatThread(threading.Thread):
    """
    Daemon thread that updates last_heartbeat every HEARTBEAT_INTERVAL seconds.
    Stops when stop_event is set.
    """

    def __init__(self, worker_id, db_path, stop_event):
        super().__init__(daemon=True)
        self.worker_id = worker_id
        self.db_path = db_path
        self.stop_event = stop_event

    def run(self):
        while not self.stop_event.is_set():
            try:
                conn = _db.get_connection(self.db_path)
                _db.update_heartbeat(conn, self.worker_id)
                conn.close()
            except Exception:
                pass  # don't crash the heartbeat thread on transient errors
            self.stop_event.wait(HEARTBEAT_INTERVAL)


# ---------------------------------------------------------------------------
# Single worker process loop
# ---------------------------------------------------------------------------

def worker_loop(db_path):
    """
    Main loop for a single worker process.
    Runs until SIGINT or SIGTERM is received.
    """
    worker_id = str(uuid.uuid4())
    pid = os.getpid()

    # Register in the workers table
    conn = _db.get_connection(db_path)
    _db.register_worker(conn, worker_id, pid)
    conn.close()

    # Start heartbeat thread
    stop_event = threading.Event()
    hb = HeartbeatThread(worker_id, db_path, stop_event)
    hb.start()

    # Set up signal handlers
    shutdown_requested = threading.Event()

    def _handle_signal(signum, frame):
        shutdown_requested.set()

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    try:
        while not shutdown_requested.is_set():
            conn = _db.get_connection(db_path)

            # Orphan scan — reset stale jobs from crashed peers
            try:
                orphaned = _db.reset_orphaned_jobs(conn, stale_seconds=STALE_THRESHOLD)
                if orphaned:
                    print(f"[worker {pid}] recovered orphaned jobs: {orphaned}", file=sys.stderr)
            except Exception as e:
                print(f"[worker {pid}] orphan scan error: {e}", file=sys.stderr)

            # Claim a job
            try:
                job = _db.claim_job(conn, worker_id)
            except Exception as e:
                print(f"[worker {pid}] claim error: {e}", file=sys.stderr)
                conn.close()
                time.sleep(POLL_INTERVAL)
                continue

            conn.close()

            if job is None:
                time.sleep(POLL_INTERVAL)
                continue

            # Execute the job
            job_id = job["id"]
            command = job["command"]
            print(f"[worker {pid}] running job {job_id}: {command}", file=sys.stderr)

            try:
                result = subprocess.run(
                    command,
                    shell=True,
                    capture_output=True,
                    text=True,
                )
                exit_code = result.returncode
            except Exception as e:
                print(f"[worker {pid}] subprocess error for {job_id}: {e}", file=sys.stderr)
                exit_code = 1

            conn = _db.get_connection(db_path)
            if exit_code == 0:
                _db.mark_completed(conn, job_id)
                print(f"[worker {pid}] job {job_id} completed", file=sys.stderr)
            else:
                backoff_base = float(_db.get_config(conn, "backoff-base"))
                new_state = _db.mark_failed_or_dead(conn, job_id, backoff_base=backoff_base)
                print(f"[worker {pid}] job {job_id} -> {new_state}", file=sys.stderr)
            conn.close()

    finally:
        # Clean up: stop heartbeat thread and deregister
        stop_event.set()
        try:
            conn = _db.get_connection(db_path)
            _db.deregister_worker(conn, worker_id)
            conn.close()
        except Exception:
            pass
        print(f"[worker {pid}] shut down cleanly", file=sys.stderr)


# ---------------------------------------------------------------------------
# Handle `worker start` and `worker stop` CLI commands
# ---------------------------------------------------------------------------

def handle_worker_command(args):
    if args.worker_cmd == "start":
        _start_workers(args.count)
    elif args.worker_cmd == "stop":
        _stop_workers()


def _start_workers(count):
    """
    Spawn `count` real OS worker processes.
    If count == 1, run in the current process (simpler signal handling).
    If count > 1, spawn child processes and wait for all of them.
    """
    db_path = _db.get_db_path()

    if count == 1:
        worker_loop(db_path)
        return

    processes = []
    for _ in range(count):
        p = multiprocessing.Process(target=worker_loop, args=(db_path,), daemon=False)
        p.start()
        processes.append(p)

    def _forward_signal(signum, frame):
        for p in processes:
            if p.is_alive():
                os.kill(p.pid, signum)

    signal.signal(signal.SIGTERM, _forward_signal)
    signal.signal(signal.SIGINT, _forward_signal)

    for p in processes:
        p.join()


def _stop_workers():
    """
    Read the workers table, check each PID for liveness, send SIGTERM to live
    ones, and clean up stale rows for already-dead workers.

    Why DB-backed workers table (not PID files on disk)?
      - The DB is already the single source of truth.
      - PID files have race conditions: if a process crashes before deleting its
        file, the stale file lingers. The DB row is cleaned up by the orphan scan.
      - A Unix control socket would need a listener thread per worker (more
        moving parts, harder to debug).
    """
    conn = _db.get_connection()
    workers = _db.get_all_workers(conn)
    conn.close()

    if not workers:
        print("no running workers found")
        return

    for w in workers:
        pid = w["pid"]
        worker_id = w["worker_id"]

        try:
            os.kill(pid, 0)  # 0 = check liveness without sending a signal
        except ProcessLookupError:
            # Process is already dead -- clean up stale row
            print(f"cleaning up stale worker row for pid {pid} (already dead)")
            conn = _db.get_connection()
            _db.deregister_worker(conn, worker_id)
            conn.close()
            continue
        except PermissionError:
            print(f"warning: cannot signal pid {pid} (permission denied)", file=sys.stderr)
            continue

        os.kill(pid, signal.SIGTERM)
        print(f"sent SIGTERM to worker {worker_id} (pid {pid})")
