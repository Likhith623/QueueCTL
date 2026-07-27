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
