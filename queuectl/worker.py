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
# Placeholder — worker loop and start/stop commands come in the next commit
# ---------------------------------------------------------------------------

def handle_worker_command(args):
    raise NotImplementedError("worker loop coming in next commit")
