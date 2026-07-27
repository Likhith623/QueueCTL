# DECISIONS.md — QueueCTL design decisions

---

## Q1 — How does the system prevent two workers from claiming the same job?

**Short answer:** `BEGIN IMMEDIATE` takes a write lock on the entire database file before the SELECT runs. No second process can start its own claim transaction until the first one commits or rolls back.

**Full explanation:**

The claim query is:

```sql
BEGIN IMMEDIATE;

UPDATE jobs
SET state = 'processing',
    locked_by = :worker_id,
    updated_at = :now
WHERE id = (
    SELECT id FROM jobs
    WHERE state = 'pending'
       OR (state = 'failed' AND next_retry_at <= :now)
    ORDER BY created_at
    LIMIT 1
)
RETURNING *;

COMMIT;
```

`BEGIN IMMEDIATE` is the key. In SQLite's locking protocol, an IMMEDIATE transaction immediately acquires a *reserved lock* (upgraded to *exclusive* at commit), which blocks any other writer from starting. This means:

- Worker A starts `BEGIN IMMEDIATE` → acquires reserved lock → runs SELECT → UPDATE → COMMIT.
- Worker B starts `BEGIN IMMEDIATE` at the same time → blocked on the reserved lock → waits (up to `busy_timeout=5000ms`) → then runs *after* Worker A's COMMIT, at which point the job's state is already `'processing'` and the `WHERE state='pending'` clause excludes it.

A `threading.Lock()` would **not** work here. Python threads share one process's memory. A worker started in a second terminal is a **separate OS process** with its own memory space — a thread lock in process A has no effect on process B. `BEGIN IMMEDIATE` works at the OS file-lock level, which is enforced by SQLite across all processes on the same machine.

**Supporting pragmas set on every connection:**
- `PRAGMA journal_mode=WAL` — Write-Ahead Logging lets multiple workers read concurrently while one is writing, avoiding unnecessary read-lock contention.
- `PRAGMA busy_timeout=5000` — instead of immediately raising `database is locked`, SQLite retries for up to 5 seconds. This is what makes the multi-worker stress test (scenario 3) reliable under load.

---

## Q2 — Walk through what happens when a worker crashes mid-job

**State machine walk:**

1. Worker A claims job → job state: `processing`, `locked_by = worker_A`.
2. Worker A's heartbeat thread updates `last_heartbeat` every **5 seconds**.
3. Worker A crashes (e.g. `kill -9`) → heartbeat thread dies with it → `last_heartbeat` stops updating.
4. Worker B (still alive) runs its orphan scan every **~1.5 seconds**. It queries:

```sql
UPDATE jobs
SET state='pending', locked_by=NULL, updated_at=?
WHERE state='processing'
  AND locked_by IN (
      SELECT worker_id FROM workers
      WHERE (julianday(?) - julianday(last_heartbeat)) * 86400 > 15
  )
```

5. Once `last_heartbeat` is more than **15 seconds** old, the job is reset to `pending`.
6. Worker B claims it on its next poll and executes it.

**Worst-case time arithmetic:**

| Event | Time elapsed |
|-------|-------------|
| Crash happens right after a heartbeat write | 0s |
| Heartbeat goes stale (must wait full threshold) | +15s |
| Worker B's orphan scan detects it | +1.5s (one scan interval) |
| Worker B's next claim poll picks it up | +1.5s (one poll interval) |
| **Total worst case** | **≈ 18–20s** |

This is comfortably within the 60-second requirement. The threshold of 15s is deliberately 3× the heartbeat interval of 5s to avoid false positives from one slow tick (e.g. a busy system delaying a heartbeat by a second or two).

---

## Q3 — Should `dlq retry` reset `attempts` to 0?

**Yes. Rationale:**

When `dlq retry <id>` is called, `attempts` is reset to 0 and `state` is set back to `pending`.

If we did **not** reset `attempts`, the retried job would immediately re-enter the queue with `attempts == max_retries`, meaning the *first* failure of this retry attempt would push it straight back to `dead`. `dlq retry` would be functionally useless — it would give the job exactly one more chance and then immediately kill it again.

Resetting to 0 gives the job a full fresh set of `max_retries` retries. This is the semantically correct behavior: a human operator has decided to re-queue a dead job and presumably wants it to have a real chance.

`next_retry_at` is also cleared to NULL so the job is immediately claimable.

---

## Q4 — Why use a DB-backed `workers` table for `worker stop`, not PID files or a socket?

**Rejected: PID files on disk**
A process writes its PID to a file on startup and deletes it on clean exit. Problem: if the process crashes before deleting the file, the stale file lingers forever. Every `worker stop` invocation would need to detect and clean up stale files, adding complexity. The cleanup logic is also a race condition — two `worker stop` calls could both see the file, both try to delete it, one fails. The database already handles this atomically.

**Rejected: Unix control socket**
Each worker would need a listener thread waiting for messages on a socket. This is extra infrastructure (socket lifecycle, bind/accept, message parsing) that adds moving parts and failure modes (socket file left behind on crash). Our DB is already the single source of truth for worker state.

**Chosen: DB-backed `workers` table**
- The DB already exists and is the single source of truth.
- Worker rows are cleaned up by the orphan scan — no stale artifacts.
- `worker stop` reads the table, checks each PID's liveness with `os.kill(pid, 0)` (which succeeds if the process exists, raises `ProcessLookupError` if it doesn't), sends `SIGTERM` to live ones, and deletes stale rows for dead ones.
- No extra infrastructure, no race conditions on cleanup.

---

## Q5 — How would you add priority queuing without breaking atomicity?

**The claim query survives unchanged** — only one line changes:

```sql
-- current
ORDER BY created_at

-- with priority
ORDER BY priority DESC, created_at
```

This is safe because the atomicity guarantee comes from `BEGIN IMMEDIATE`, which is independent of the ORDER BY clause. The write-lock-before-SELECT logic is unaffected.

**What would need to change:**
- Add a `priority INTEGER NOT NULL DEFAULT 0` column to the `jobs` table.
- Add `"priority"` as an optional field in the `enqueue` JSON payload.
- Update the `dlq retry` command to preserve or reset priority (design choice).

**Open design question — flagged, not dodged:**
When `dlq retry` re-enqueues a dead job, does it jump the queue based on its original priority? A high-priority job that failed and was retried might now jump ahead of lower-priority jobs that were enqueued more recently. Whether this is correct depends on the application's semantics. One option: `dlq retry` always resets priority to 0 so retried jobs don't unfairly jump the queue. Another option: preserve original priority so the retry inherits the same urgency. This needs an explicit policy decision.

The `next_retry_at` backoff filter logic is **unaffected** by priority — a failed high-priority job still waits its backoff delay before being claimable.

---

## Config scope note

`backoff-base` is read fresh from the `config` table at retry-calculation time, so changing it affects the backoff delay of already-enqueued failed jobs on their next retry.

`max_retries` is **snapshotted per-job at enqueue time** (stored in the `jobs.max_retries` column). Changing `config set max-retries` does not retroactively change the ceiling for existing jobs — only new jobs enqueued after the config change will use the new value.
