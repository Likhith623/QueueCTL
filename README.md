# QueueCTL

A CLI-based distributed job queue backed by SQLite. Workers are real OS processes that atomically claim jobs, execute shell commands, handle retries with exponential backoff, heartbeat to detect crashes, and automatically recover orphaned jobs.

---

## Setup

```bash
git clone https://github.com/Likhith623/QueueCTL.git
cd QueueCTL
make install   # creates .venv and installs pytest
```

**Requirements:** Python 3.9+, SQLite 3.35+ (for `UPDATE...RETURNING`). Check with:

```bash
python3 -c "import sqlite3; print(sqlite3.sqlite_version)"
```

---

## Usage

All commands use `python -m queuectl`. You can point at a specific database file with the `QUEUECTL_DB` environment variable (default: `queuectl.db` in the current directory).

```bash
export QUEUECTL_DB=myqueue.db
```

### Enqueue a job

```bash
python -m queuectl enqueue '{"id": "job-1", "command": "echo hello world"}'
python -m queuectl enqueue '{"id": "job-2", "command": "sleep 5", "max_retries": 5}'
```

Payload fields:
- `id` (required): unique job identifier
- `command` (required): shell command to execute
- `max_retries` (optional): overrides the global `max-retries` config

### List jobs

```bash
python -m queuectl list                      # human-readable, all jobs
python -m queuectl list --state pending      # filter by state
python -m queuectl list --json               # pure JSON array on stdout
python -m queuectl list --json --state completed
```

Valid states: `pending`, `processing`, `completed`, `failed`, `dead`

### Status

```bash
python -m queuectl status       # counts by state + active workers
python -m queuectl status --json
```

### Configuration

```bash
python -m queuectl config set max-retries 5
python -m queuectl config set backoff-base 3
python -m queuectl config get max-retries
python -m queuectl config list
```

Config keys:
- `max-retries`: how many times a failing job is retried before going to dead (default: 3)
- `backoff-base`: base for exponential backoff in seconds (default: 2, so delays are 2^1=2s, 2^2=4s, ...)

**Config scope:** `backoff-base` changes affect already-enqueued failed jobs on their next retry, because `backoff_base` is read fresh from the config table at retry time. However, `max_retries` is **snapshotted per-job at enqueue time**, so changing it later does not retroactively change an existing job's ceiling.

### Start workers

```bash
python -m queuectl worker start           # one worker in the foreground
python -m queuectl worker start --count 3 # three worker OS processes
```

### Stop workers

```bash
python -m queuectl worker stop   # sends SIGTERM to all registered workers
```

### Dead-letter queue

```bash
python -m queuectl dlq list           # list dead jobs
python -m queuectl dlq list --json
python -m queuectl dlq retry job-1    # reset job-1 to pending with attempts=0
```

---

## Architecture

```
┌─────────────────────────────────────────────┐
│                  SQLite DB                  │
│                                             │
│  ┌──────────┐  ┌─────────┐  ┌──────────┐   │
│  │  jobs    │  │ workers │  │  config  │   │
│  │          │  │         │  │          │   │
│  │ id       │  │worker_id│  │ key      │   │
│  │ command  │  │ pid     │  │ value    │   │
│  │ state    │  │heartbeat│  └──────────┘   │
│  │ attempts │  │started_at│                 │
│  │max_retries│ └─────────┘                 │
│  │locked_by │                              │
│  │next_retry│                              │
│  └──────────┘                              │
└─────────────────────────────────────────────┘
         ▲                    ▲
         │ BEGIN IMMEDIATE    │ heartbeat every 5s
         │ atomic claim       │ orphan scan every 1.5s
         │                    │
┌──────────────┐    ┌──────────────┐
│  Worker (PID)│    │  Worker (PID)│   ...N workers
│              │    │              │
│ poll loop    │    │ poll loop    │
│ subprocess   │    │ subprocess   │
│ heartbeat    │    │ heartbeat    │
└──────────────┘    └──────────────┘
```

### Key design choices

**Atomic claim via `BEGIN IMMEDIATE`**
Each worker runs an `UPDATE ... WHERE id = (SELECT ... LIMIT 1)` inside `BEGIN IMMEDIATE`. This takes a write lock before the SELECT, so no two OS processes can claim the same job. A `threading.Lock()` would not work — it only protects within one process's memory.

**WAL mode + busy_timeout**
`PRAGMA journal_mode=WAL` lets multiple workers read concurrently while one writes. `PRAGMA busy_timeout=5000` makes SQLite retry for up to 5 seconds instead of immediately raising `database is locked`.

**Crash recovery**
Each worker has a background heartbeat thread (every 5s). Any live worker scans for jobs in `processing` state whose worker's `last_heartbeat` is older than 15s (3× the heartbeat interval), and resets them to `pending`. Worst-case recovery time: ~19–20s (see DECISIONS.md Q2).

**Real OS processes**
`worker start --count N` spawns N `multiprocessing.Process` instances, not threads. This ensures each worker has its own memory and the cross-process atomicity guarantee of `BEGIN IMMEDIATE` is actually exercised.

---

## Testing

```bash
make test           # runs all 5 black-box scenario tests
```

Tests always shell out to `python -m queuectl` — they never call Python functions directly. This is exactly how the grader runs them.

### What the tests cover

| Test | Scenario |
|------|----------|
| `test_enqueue_and_complete` | Basic enqueue → worker executes → job completed |
| `test_failing_job_goes_dead_then_dlq_retry` | Retry logic, dead state, dlq retry resets attempts |
| `test_no_duplicate_executions` | 20 jobs, 3 concurrent workers, zero duplicate executions |
| `test_orphan_recovered_within_20s` | kill -9 worker, job re-claimed by another worker in ≤22s |
| `test_list_json_is_pure_json` | `list --json` stdout is pure JSON, errors go to stderr |

### Manual stress test

```bash
# terminal 1
for i in $(seq 1 200); do
  python -m queuectl enqueue "{\"id\": \"job-$i\", \"command\": \"echo $i >> /tmp/executions.log\"}"
done

# terminals 2, 3, 4
python -m queuectl worker start

# after all complete, check for duplicates
sort /tmp/executions.log | uniq -d
```

### Manual crash recovery test

```bash
# terminal 1: start worker and enqueue a long job
python -m queuectl worker start &
python -m queuectl enqueue '{"id": "long", "command": "sleep 60"}'

# wait until it's processing, then kill -9
kill -9 <worker_pid>

# terminal 2: start a second worker and time recovery
time python -m queuectl worker start &
# watch: python -m queuectl list --state processing
```

Recovery should happen within ~20s.