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
