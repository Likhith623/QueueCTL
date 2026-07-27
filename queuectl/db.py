"""
db.py — SQLite connection manager, schema, and all database queries for QueueCTL.

Key design decisions (see DECISIONS.md for full explanations):
  - WAL journal mode: lets multiple workers read concurrently while one writes.
  - busy_timeout=5000ms: SQLite retries instead of immediately raising
    "database is locked" under the multi-process stress test.
  - BEGIN IMMEDIATE atomic claim: takes a write lock before the SELECT runs,
    so no second process can start its own claim until this one commits.
    This is what makes atomicity hold across separate OS processes, not just
    across threads in a single process.
"""

import os
import sqlite3
import uuid
from datetime import datetime, timezone


# ---------------------------------------------------------------------------
# Connection factory
# ---------------------------------------------------------------------------

def get_db_path():
    """Return the database path from the environment variable or a default."""
    return os.environ.get("QUEUECTL_DB", "queuectl.db")


def get_connection(db_path=None):
    """
    Open a SQLite connection with WAL mode and busy_timeout set.
    These pragmas must be applied on EVERY new connection.
    """
    if db_path is None:
        db_path = get_db_path()

    conn = sqlite3.connect(db_path, isolation_level=None)  # autocommit; we manage transactions manually
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=5000")
    conn.execute("PRAGMA foreign_keys=ON")
    return conn


# ---------------------------------------------------------------------------
# Schema initialisation
# ---------------------------------------------------------------------------

CREATE_JOBS = """
CREATE TABLE IF NOT EXISTS jobs (
    id          TEXT PRIMARY KEY,
    command     TEXT NOT NULL,
    state       TEXT NOT NULL DEFAULT 'pending',
    attempts    INTEGER NOT NULL DEFAULT 0,
    max_retries INTEGER NOT NULL DEFAULT 3,
    locked_by   TEXT,
    next_retry_at TEXT,
    created_at  TEXT NOT NULL,
    updated_at  TEXT NOT NULL
);
"""

CREATE_WORKERS = """
CREATE TABLE IF NOT EXISTS workers (
    worker_id      TEXT PRIMARY KEY,
    pid            INTEGER NOT NULL,
    last_heartbeat TEXT NOT NULL,
    started_at     TEXT NOT NULL
);
"""

CREATE_CONFIG = """
CREATE TABLE IF NOT EXISTS config (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
"""

DEFAULT_CONFIG = {
    "max-retries": "3",
    "backoff-base": "2",
}


def init_db(db_path=None):
    """Create all tables and seed default config values if not present."""
    conn = get_connection(db_path)
    with conn:
        conn.execute(CREATE_JOBS)
        conn.execute(CREATE_WORKERS)
        conn.execute(CREATE_CONFIG)
        for key, value in DEFAULT_CONFIG.items():
            conn.execute(
                "INSERT OR IGNORE INTO config (key, value) VALUES (?, ?)",
                (key, value),
            )
    return conn


# ---------------------------------------------------------------------------
# Timestamp helpers
# ---------------------------------------------------------------------------

def now_iso():
    """Return current UTC time as an ISO 8601 string."""
    return datetime.now(timezone.utc).isoformat()


# ---------------------------------------------------------------------------
# Job CRUD
# ---------------------------------------------------------------------------

def insert_job(conn, job_id, command, max_retries=None):
    """Insert a new job with state='pending'. Returns the job row."""
    if max_retries is None:
        max_retries = int(get_config(conn, "max-retries"))
    now = now_iso()
    conn.execute(
        """
        INSERT INTO jobs (id, command, state, attempts, max_retries,
                          locked_by, next_retry_at, created_at, updated_at)
        VALUES (?, ?, 'pending', 0, ?, NULL, NULL, ?, ?)
        """,
        (job_id, command, max_retries, now, now),
    )
    return get_job(conn, job_id)


def get_job(conn, job_id):
    """Return a single job row dict or None."""
    row = conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
    return dict(row) if row else None


def get_jobs_by_state(conn, state=None):
    """Return list of job dicts, optionally filtered by state."""
    if state:
        rows = conn.execute(
            "SELECT * FROM jobs WHERE state = ? ORDER BY created_at", (state,)
        ).fetchall()
    else:
        rows = conn.execute(
            "SELECT * FROM jobs ORDER BY created_at"
        ).fetchall()
    return [dict(r) for r in rows]


def count_by_state(conn):
    """Return a dict of {state: count} for all states."""
    rows = conn.execute(
        "SELECT state, COUNT(*) as cnt FROM jobs GROUP BY state"
    ).fetchall()
    return {r["state"]: r["cnt"] for r in rows}


def count_active_workers(conn):
    """Return number of rows in the workers table."""
    row = conn.execute("SELECT COUNT(*) as cnt FROM workers").fetchone()
    return row["cnt"]


# ---------------------------------------------------------------------------
# Config (placed here so insert_job can call get_config)
# ---------------------------------------------------------------------------

def get_config(conn, key):
    """Return the string value for a config key, or the default if not set."""
    row = conn.execute("SELECT value FROM config WHERE key=?", (key,)).fetchone()
    if row:
        return row["value"]
    return DEFAULT_CONFIG.get(key)


def set_config(conn, key, value):
    """Upsert a config key-value pair."""
    conn.execute(
        "INSERT OR REPLACE INTO config (key, value) VALUES (?, ?)",
        (key, str(value)),
    )


def get_all_config(conn):
    """Return all config key-value pairs as a dict."""
    rows = conn.execute("SELECT key, value FROM config").fetchall()
    return {r["key"]: r["value"] for r in rows}


# ---------------------------------------------------------------------------
# Atomic claim — the heart of the system
# ---------------------------------------------------------------------------

def claim_job(conn, worker_id):
    """
    Atomically claim the next available job for a given worker.

    Uses BEGIN IMMEDIATE to take a write lock before the SELECT runs.
    This ensures no two processes can claim the same job, even if they
    execute this code concurrently — a Python threading.Lock() would NOT
    protect against a second `queuectl worker start` in another terminal,
    since that is a separate OS process with its own memory.

    Returns the claimed job as a dict, or None if no job is available.
    """
    now = now_iso()
    conn.execute("BEGIN IMMEDIATE")
    try:
        row = conn.execute(
            """
            UPDATE jobs
            SET state = 'processing',
                locked_by = ?,
                updated_at = ?
            WHERE id = (
                SELECT id FROM jobs
                WHERE state = 'pending'
                   OR (state = 'failed' AND next_retry_at <= ?)
                ORDER BY created_at
                LIMIT 1
            )
            RETURNING *
            """,
            (worker_id, now, now),
        ).fetchone()
        conn.execute("COMMIT")
        return dict(row) if row else None
    except Exception:
        conn.execute("ROLLBACK")
        raise


# ---------------------------------------------------------------------------
# Job state transitions
# ---------------------------------------------------------------------------

def mark_completed(conn, job_id):
    """Mark a job as completed."""
    conn.execute(
        "UPDATE jobs SET state='completed', locked_by=NULL, updated_at=? WHERE id=?",
        (now_iso(), job_id),
    )


def mark_failed_or_dead(conn, job_id, backoff_base=None):
    """
    After a failed execution:
      - Increment attempts.
      - If attempts < max_retries: state='failed', set next_retry_at.
      - If attempts >= max_retries: state='dead'.
    Returns the new state.
    """
    if backoff_base is None:
        backoff_base = float(get_config(conn, "backoff-base"))

    now = now_iso()
    job = get_job(conn, job_id)
    new_attempts = job["attempts"] + 1

    if new_attempts < job["max_retries"]:
        # Exponential backoff: backoff_base ** new_attempts seconds
        delay_seconds = backoff_base ** new_attempts
        from datetime import timedelta
        next_retry = (
            datetime.now(timezone.utc) + timedelta(seconds=delay_seconds)
        ).isoformat()
        conn.execute(
            """
            UPDATE jobs
            SET state='failed', attempts=?, next_retry_at=?, locked_by=NULL, updated_at=?
            WHERE id=?
            """,
            (new_attempts, next_retry, now, job_id),
        )
        return "failed"
    else:
        conn.execute(
            """
            UPDATE jobs
            SET state='dead', attempts=?, next_retry_at=NULL, locked_by=NULL, updated_at=?
            WHERE id=?
            """,
            (new_attempts, now, job_id),
        )
        return "dead"


def dlq_retry_job(conn, job_id):
    """
    Reset a dead job back to pending with attempts=0.
    Justification: a dead job re-entering the queue should get a full fresh
    set of retries; otherwise dlq retry is useless if the first retry fails.
    """
    now = now_iso()
    result = conn.execute(
        """
        UPDATE jobs
        SET state='pending', attempts=0, next_retry_at=NULL,
            locked_by=NULL, updated_at=?
        WHERE id=? AND state='dead'
        RETURNING id
        """,
        (now, job_id),
    ).fetchone()
    return result is not None


# ---------------------------------------------------------------------------
# Worker registry
# ---------------------------------------------------------------------------

def register_worker(conn, worker_id, pid):
    """Insert a worker row when a worker starts up."""
    now = now_iso()
    conn.execute(
        """
        INSERT OR REPLACE INTO workers (worker_id, pid, last_heartbeat, started_at)
        VALUES (?, ?, ?, ?)
        """,
        (worker_id, pid, now, now),
    )


def update_heartbeat(conn, worker_id):
    """Update the heartbeat timestamp for a running worker."""
    conn.execute(
        "UPDATE workers SET last_heartbeat=? WHERE worker_id=?",
        (now_iso(), worker_id),
    )


def deregister_worker(conn, worker_id):
    """Remove a worker row when the worker shuts down cleanly."""
    conn.execute("DELETE FROM workers WHERE worker_id=?", (worker_id,))


def get_all_workers(conn):
    """Return all worker rows as dicts."""
    rows = conn.execute("SELECT * FROM workers").fetchall()
    return [dict(r) for r in rows]


# ---------------------------------------------------------------------------
# Orphan recovery
# ---------------------------------------------------------------------------

def reset_orphaned_jobs(conn, stale_seconds=15):
    """
    Find jobs that are 'processing' but whose worker's last heartbeat is
    older than stale_seconds, and reset them to 'pending'.

    Worst-case math (from DECISIONS.md Q2):
      heartbeat interval = 5s
      stale threshold    = 15s  (3x the heartbeat interval)
      scan interval      = 1.5s
      worst-case total   ~= 15 + 1.5 + 1.5 = ~18-20s  (well inside 60s requirement)
    """
    now = now_iso()
    result = conn.execute(
        """
        UPDATE jobs
        SET state='pending', locked_by=NULL, updated_at=?
        WHERE state='processing'
          AND locked_by IN (
              SELECT worker_id FROM workers
              WHERE (julianday(?) - julianday(last_heartbeat)) * 86400 > ?
          )
        RETURNING id
        """,
        (now, now, stale_seconds),
    ).fetchall()
    return [r["id"] for r in result]
