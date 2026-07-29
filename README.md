<div align="center">

# ⚡ QueueCTL

**A production-grade CLI background job queue backed by SQLite.**  
Multi-process workers · Atomic job claiming · Exponential backoff · Crash recovery · Dead-Letter Queue

[![Python 3.9+](https://img.shields.io/badge/Python-3.9%2B-blue?logo=python&logoColor=white)](https://python.org)
[![SQLite 3.35+](https://img.shields.io/badge/SQLite-3.35%2B-003B57?logo=sqlite&logoColor=white)](https://sqlite.org)
[![License: MIT](https://img.shields.io/badge/License-MIT-green)](LICENSE)
[![Tests](https://img.shields.io/badge/Tests-5%20black--box%20scenarios-brightgreen)](#testing)

</div>

---

## Table of Contents

1. [Overview](#overview)
2. [Architecture](#architecture)
3. [Job Lifecycle](#job-lifecycle)
4. [Crash Recovery Flow](#crash-recovery-flow)
5. [Retry & Backoff Flow](#retry--backoff-flow)
6. [Worker Internals](#worker-internals)
7. [Database Schema](#database-schema)
8. [Setup](#setup)
9. [CLI Reference](#cli-reference)
10. [Configuration](#configuration)
11. [Testing](#testing)
12. [Demo Recording](#demo-recording)
13. [Design Decisions](#design-decisions)

---

## Overview

QueueCTL is a minimal, production-grade job queue that manages background shell commands with:

- **Real OS processes** — workers are separate `multiprocessing.Process` instances, not threads
- **Atomic job claiming** — `BEGIN IMMEDIATE` SQLite transactions prevent any two workers from ever picking the same job
- **Exponential backoff** — failed jobs retry at `base^attempts` seconds delay (configurable base)
- **Heartbeat-based crash recovery** — if a worker is `kill -9`'d, its job is recovered within ≤ 20s
- **Dead-Letter Queue** — permanently failed jobs are parked for inspection and manual retry
- **Persistent storage** — all state survives process restarts; SQLite is the single source of truth

---

## Architecture

```mermaid
graph TB
    subgraph CLI ["🖥️ CLI Layer  (python -m queuectl)"]
        ENQ["enqueue &lt;json&gt;"]
        LIST["list [--state] [--json]"]
        STATUS["status [--json]"]
        CFG["config set/get/list"]
        DLQ["dlq list / dlq retry"]
        WS["worker start --count N"]
        WSTOP["worker stop"]
    end

    subgraph DB ["🗄️ SQLite Database  (queuectl.db)"]
        direction TB
        JOBS["jobs\n─────────────\nid · command · state\nattempts · max_retries\nlocked_by · next_retry_at\ncreated_at · updated_at"]
        WORKERS["workers\n─────────────\nworker_id · pid\nlast_heartbeat · started_at"]
        CONFIG["config\n─────────────\nkey · value\n(max-retries, backoff-base)"]
    end

    subgraph WPOOL ["⚙️ Worker Pool  (OS Processes)"]
        direction LR
        W1["Worker PID-A\n──────────\npoll loop\nheartbeat thread\norphan scan"]
        W2["Worker PID-B\n──────────\npoll loop\nheartbeat thread\norphan scan"]
        WN["Worker PID-N\n──────────\n..."]
    end

    subgraph EXEC ["🔧 Execution"]
        SHELL["subprocess.run(shell=True)\nexit 0 → completed\nexit ≠ 0 → failed/dead"]
    end

    ENQ -->|"INSERT INTO jobs"| JOBS
    LIST -->|"SELECT * FROM jobs"| JOBS
    STATUS -->|"COUNT by state"| JOBS
    STATUS -->|"COUNT workers"| WORKERS
    CFG -->|"UPSERT config"| CONFIG
    DLQ -->|"SELECT/UPDATE jobs"| JOBS
    WS -->|"spawn processes"| WPOOL
    WSTOP -->|"read PIDs → SIGTERM"| WORKERS

    W1 -->|"BEGIN IMMEDIATE\nUPDATE claim"| JOBS
    W2 -->|"BEGIN IMMEDIATE\nUPDATE claim"| JOBS
    W1 -->|"UPDATE last_heartbeat\nevery 5s"| WORKERS
    W2 -->|"UPDATE last_heartbeat\nevery 5s"| WORKERS
    W1 -->|"orphan scan\nevery 1.5s"| JOBS
    W1 --> SHELL
    W2 --> SHELL

    style CLI fill:#1e293b,stroke:#3b82f6,color:#e2e8f0
    style DB fill:#1e3a2f,stroke:#22c55e,color:#e2e8f0
    style WPOOL fill:#2d1f3d,stroke:#a855f7,color:#e2e8f0
    style EXEC fill:#2d1e1e,stroke:#ef4444,color:#e2e8f0
```

---

## Job Lifecycle

Every job flows through a strict state machine. The diagram below captures all possible transitions, including retries, backoff waiting, and the Dead-Letter Queue.

```mermaid
stateDiagram-v2
    [*] --> pending : enqueue &lt;json&gt;

    pending --> processing : Worker claims job\n(BEGIN IMMEDIATE atomic UPDATE)

    processing --> completed : exit code = 0\nmark_completed()

    processing --> failed : exit code ≠ 0\nAND attempts < max_retries\nmark_failed_or_dead()

    processing --> dead : exit code ≠ 0\nAND attempts >= max_retries\nmark_failed_or_dead()

    failed --> pending : next_retry_at elapsed\nWorker's claim query picks it up\n(state='failed' AND next_retry_at <= now)

    processing --> pending : Worker SIGKILL'd\nHeartbeat goes stale (>15s)\nOrphan scan resets locked_by=NULL

    dead --> pending : dlq retry &lt;id&gt;\nResets attempts=0, next_retry_at=NULL

    completed --> [*]
    dead --> [*] : Stays in DLQ unless manually retried

    note right of failed
        Backoff delay:
        base^attempts seconds
        Default base=2:
        attempt 1 → wait 2s
        attempt 2 → wait 4s
        attempt 3 → wait 8s
    end note

    note right of processing
        locked_by = worker_id
        Heartbeat every 5s
        Stale threshold = 15s
    end note
```

---

## Crash Recovery Flow

This is the most critical safety property: **no job is ever permanently stuck in `processing`**, even when a worker is `kill -9`'d mid-execution.

```mermaid
sequenceDiagram
    autonumber
    participant DB as SQLite DB
    participant WA as Worker A (crashes)
    participant HB as Heartbeat Thread (in WA)
    participant WB as Worker B (alive)

    WA->>DB: BEGIN IMMEDIATE<br/>UPDATE jobs SET state='processing',<br/>locked_by='worker-A'<br/>COMMIT
    Note over DB: job.state = 'processing'<br/>job.locked_by = 'worker-A'

    WA->>DB: INSERT INTO workers (worker_id, pid, last_heartbeat)
    
    loop Every 5 seconds (while alive)
        HB->>DB: UPDATE workers SET last_heartbeat = now()
    end

    Note over WA,HB: 💀 SIGKILL — both WA and HB die instantly<br/>No cleanup handler runs. last_heartbeat stops updating.

    WB->>DB: Orphan scan (every 1.5s poll)<br/>SELECT worker_id FROM workers<br/>WHERE (now - last_heartbeat) > 15s
    DB-->>WB: Returns ['worker-A'] after heartbeat is 15s stale

    WB->>DB: UPDATE jobs SET state='pending',<br/>locked_by=NULL<br/>WHERE locked_by IN ['worker-A']
    Note over DB: job.state = 'pending' ✅<br/>job is claimable again

    WB->>DB: BEGIN IMMEDIATE<br/>UPDATE jobs SET state='processing',<br/>locked_by='worker-B'<br/>COMMIT
    Note over DB: job.state = 'processing'<br/>job.locked_by = 'worker-B'

    WB->>WB: subprocess.run(command)
    WB->>DB: UPDATE jobs SET state='completed'

    Note over WB,DB: ✅ Job completes despite worker crash
```

**Worst-case timing:**

| Phase | Duration |
|---|---|
| Crash happens right after a heartbeat write | 0s |
| Heartbeat goes stale (full threshold must elapse) | +15s |
| Worker B's orphan scan detects it | +1.5s (one scan interval) |
| Worker B's next claim poll picks it up | +1.5s (one poll interval) |
| **Total worst case** | **≈ 18–20s** (well inside 60s requirement) |

---

## Retry & Backoff Flow

```mermaid
flowchart TD
    START([Job Claimed by Worker]) --> EXEC[Execute shell command\nsubprocess.run cmd shell=True]

    EXEC --> CHECK{Exit code = 0?}

    CHECK -->|Yes| DONE[✅ mark_completed\nstate = completed]
    DONE --> END([Done])

    CHECK -->|No| INCR[Increment attempts\nnew_attempts = attempts + 1]
    INCR --> MAXCHECK{new_attempts >= max_retries?}

    MAXCHECK -->|Yes| DEAD[💀 mark_failed_or_dead\nstate = dead\nLanded in DLQ]
    DEAD --> DLQ_WAIT([Waits in DLQ\nuntil dlq retry])

    MAXCHECK -->|No| BACKOFF["⏱️ Calculate backoff delay\ndelay = backoff_base ^ new_attempts\n\nExample with base=2:\nattempt 1 → 2¹ = 2s\nattempt 2 → 2² = 4s\nattempt 3 → 2³ = 8s"]
    BACKOFF --> SETRETRY["UPDATE jobs\nSET state='failed'\nnext_retry_at = now + delay\nlocked_by = NULL"]
    SETRETRY --> WAIT["Job waits in 'failed' state\nuntil next_retry_at elapses"]
    WAIT --> CLAIM["Worker's claim query picks it up:\nstate='failed' AND next_retry_at <= now"]
    CLAIM --> EXEC

    DLQ_WAIT -->|"dlq retry job-id"| RESET["Reset:\nstate = pending\nattempts = 0\nnext_retry_at = NULL"]
    RESET --> EXEC

    style DONE fill:#166534,color:#fff
    style DEAD fill:#7f1d1d,color:#fff
    style BACKOFF fill:#1e3a5f,color:#fff
    style WAIT fill:#2d2d0a,color:#fff
```

---

## Worker Internals

```mermaid
flowchart TD
    START([worker start --count N]) --> SINGLE{count == 1?}

    SINGLE -->|Yes| DIRECT[Run worker_loop\nin current process]
    SINGLE -->|No| SPAWN["Spawn N multiprocessing.Process\n(real OS processes, not threads)\nForward SIGTERM/SIGINT to children\nwait for all to join"]

    DIRECT --> LOOP
    SPAWN --> LOOP

    subgraph LOOP ["🔄 Worker Poll Loop (per process)"]
        direction TB
        INIT[Generate UUID worker_id\nRegister in workers table\nStart HeartbeatThread daemon]
        INIT --> SIG[Install SIGTERM + SIGINT handlers\nSet shutdown_requested Event]
        SIG --> POLL{shutdown_requested?}

        POLL -->|Yes| CLEANUP
        POLL -->|No| ORPHAN[Orphan scan:\nreset stale processing jobs\nto pending every poll]
        ORPHAN --> CLAIM[claim_job:\nBEGIN IMMEDIATE\nSELECT pending/ready-failed\nUPDATE to processing\nCOMMIT]
        CLAIM --> GOTJOB{Job found?}
        GOTJOB -->|No| SLEEP[sleep 1.5s]
        SLEEP --> POLL
        GOTJOB -->|Yes| EXEC[subprocess.run\nshell=True]
        EXEC --> RESULT{exit code?}
        RESULT -->|0| COMPLETE[mark_completed\nstate=completed]
        RESULT -->|nonzero| FAILCHECK[mark_failed_or_dead\nattempts++ → failed or dead]
        COMPLETE --> POLL
        FAILCHECK --> POLL
    end

    subgraph HBT ["💓 Heartbeat Thread (daemon, in same process)"]
        direction LR
        HB_LOOP[Every 5 seconds:\nUPDATE workers\nSET last_heartbeat = now]
        HB_LOOP --> HB_CHECK{stop_event set?}
        HB_CHECK -->|No| HB_LOOP
        HB_CHECK -->|Yes| HB_END([Stop])
    end

    subgraph CLEANUP ["🧹 Graceful Shutdown"]
        CL1[stop_event.set — stops heartbeat]
        CL2[DELETE FROM workers WHERE worker_id=?]
        CL3[Print: worker shut down cleanly]
        CL1 --> CL2 --> CL3
    end

    INIT -.->|spawns| HBT
    CLEANUP --> DONE([Process exits])

    style LOOP fill:#1a1a2e,stroke:#3b82f6,color:#e2e8f0
    style HBT fill:#1a2e1a,stroke:#22c55e,color:#e2e8f0
    style CLEANUP fill:#2e1a1a,stroke:#ef4444,color:#e2e8f0
```

---

## Database Schema

```mermaid
erDiagram
    jobs {
        TEXT id PK "unique job identifier"
        TEXT command "shell command to execute"
        TEXT state "pending|processing|completed|failed|dead"
        INTEGER attempts "number of completed execution attempts"
        INTEGER max_retries "max attempts before going dead (snapshotted at enqueue)"
        TEXT locked_by FK "worker_id currently holding this job"
        TEXT next_retry_at "ISO8601 UTC; NULL unless state=failed"
        TEXT created_at "ISO8601 UTC"
        TEXT updated_at "ISO8601 UTC"
    }

    workers {
        TEXT worker_id PK "UUID assigned at worker startup"
        INTEGER pid "OS process ID"
        TEXT last_heartbeat "ISO8601 UTC; updated every 5s"
        TEXT started_at "ISO8601 UTC"
    }

    config {
        TEXT key PK "max-retries | backoff-base"
        TEXT value "string-encoded value"
    }

    jobs ||--o| workers : "locked_by → worker_id"
```

**SQLite pragmas applied on every connection:**

| Pragma | Value | Why |
|---|---|---|
| `journal_mode` | `WAL` | Multiple readers can proceed while one writer holds a lock |
| `busy_timeout` | `5000` ms | Retries instead of immediately raising `database is locked` under multi-process stress |
| `foreign_keys` | `ON` | Integrity enforcement |
| `isolation_level` | `None` | Autocommit; transactions managed manually with `BEGIN IMMEDIATE` |

---

## Setup

**Requirements:** Python 3.9+, SQLite 3.35+ (for `UPDATE...RETURNING`)

```bash
# Verify SQLite version
python3 -c "import sqlite3; print(sqlite3.sqlite_version)"
# Must be >= 3.35.0
```

```bash
# Clone and install
git clone https://github.com/Likhith623/QueueCTL.git
cd QueueCTL
make install        # creates .venv, installs pytest
```

> **No external runtime dependencies.** The queue uses only Python's standard library (`sqlite3`, `subprocess`, `multiprocessing`, `threading`, `signal`, `argparse`, `json`).

---

## CLI Reference

All commands follow the pattern:

```bash
python -m queuectl <command> [subcommand] [options]
```

Set the database path (default: `queuectl.db` in the working directory):

```bash
export QUEUECTL_DB=/path/to/myqueue.db
```

---

### `enqueue`

Add a job to the queue.

```bash
python -m queuectl enqueue '<json>'
```

| Field | Type | Required | Description |
|---|---|---|---|
| `id` | string | ✅ | Unique job identifier |
| `command` | string | ✅ | Shell command to execute |
| `max_retries` | integer | ❌ | Per-job retry ceiling (overrides global config) |

**Examples:**

```bash
# Simple job
python -m queuectl enqueue '{"id": "job-1", "command": "echo hello world"}'

# Job with custom retry ceiling
python -m queuectl enqueue '{"id": "job-2", "command": "curl https://example.com", "max_retries": 5}'

# Job that will fail and retry
python -m queuectl enqueue '{"id": "job-3", "command": "exit 1"}'
```

---

### `list`

List jobs, optionally filtered by state.

```bash
python -m queuectl list [--state <state>] [--json]
```

| Flag | Description |
|---|---|
| `--state` | Filter: `pending`, `processing`, `completed`, `failed`, `dead` |
| `--json` | Output a pure JSON array on stdout (nothing else) |

```bash
python -m queuectl list                        # all jobs, human-readable
python -m queuectl list --state pending        # only pending
python -m queuectl list --json                 # all jobs, JSON
python -m queuectl list --state completed --json
```

**JSON output contract:** When `--json` is passed, only a valid JSON array is printed to stdout. All errors go to stderr.

---

### `status`

Show a summary of job counts by state and the number of active workers.

```bash
python -m queuectl status [--json]
```

```
job status:
  completed   : 18
  dead        :  1
  failed      :  0
  pending     :  3
  processing  :  2
  active workers : 3
```

---

### `worker start`

Start one or more worker processes **in the foreground**. Blocks until stopped.

```bash
python -m queuectl worker start [--count N]
```

| Flag | Default | Description |
|---|---|---|
| `--count` | `1` | Number of worker OS processes to spawn |

```bash
# Single worker (runs in current process — simplest signal handling)
python -m queuectl worker start

# Three parallel workers
python -m queuectl worker start --count 3
```

**Signal behaviour:**
- `SIGINT` (Ctrl+C) / `SIGTERM` → graceful shutdown: finish the current job, then exit cleanly
- `SIGKILL` (`kill -9`) → crash; job is recovered within ≤ 20s by another live worker

---

### `worker stop`

Send `SIGTERM` to all registered workers from **any terminal**.

```bash
python -m queuectl worker stop
```

How it works:
1. Reads the `workers` table from SQLite
2. Checks each PID with `os.kill(pid, 0)` (liveness probe)
3. Sends `SIGTERM` to live workers
4. Cleans up stale rows for already-dead workers

---

### `dlq list` / `dlq retry`

Inspect and recover permanently failed jobs.

```bash
python -m queuectl dlq list [--json]          # list jobs in dead state
python -m queuectl dlq retry <job-id>         # re-enqueue with attempts=0
```

`dlq retry` resets `attempts=0` and `next_retry_at=NULL`, giving the job a full fresh set of retries. See [DECISIONS.md Q3](DECISIONS.md#q3----should-dlq-retry-reset-attempts-to-0) for the rationale.

---

### `config`

Read and write global configuration.

```bash
python -m queuectl config set <key> <value>
python -m queuectl config get <key>
python -m queuectl config list [--json]
```

| Key | Default | Scope |
|---|---|---|
| `max-retries` | `3` | Snapshotted at enqueue time; changes only affect new jobs |
| `backoff-base` | `2` | Read fresh at retry time; changes affect already-failed jobs |

```bash
python -m queuectl config set max-retries 5
python -m queuectl config set backoff-base 3
python -m queuectl config get backoff-base
python -m queuectl config list
```

---

## Configuration

### Backoff formula

```
delay_seconds = backoff_base ^ new_attempts
```

With the default `backoff-base=2`:

| Attempt # | Delay before retry |
|---|---|
| 1st failure | 2¹ = **2 seconds** |
| 2nd failure | 2² = **4 seconds** |
| 3rd failure | 2³ = **8 seconds** |
| _(after max_retries)_ | → moved to DLQ |

> **Note:** `backoff_base` is read from the config table at retry-calculation time. Changing it via `config set` affects the next retry delay for all already-enqueued failed jobs. `max-retries` is snapshotted per-job at enqueue time and cannot be changed retroactively.

---

## Testing

```bash
make test           # runs all 5 black-box scenario tests via pytest
```

Tests shell out to `python -m queuectl` — exactly how the grader runs them. **No internal Python functions are called directly.**

### Test scenarios

| Test | What it verifies |
|---|---|
| `TestScenario1` · `test_enqueue_and_complete` | Enqueue → worker executes → job reaches `completed`; sentinel file created |
| `TestScenario2` · `test_failing_job_goes_dead_then_dlq_retry` | Always-failing job retries `max_retries` times with backoff, lands in `dead`; `dlq retry` resets `attempts=0` |
| `TestScenario3` · `test_no_duplicate_executions` | 20 jobs across 3 concurrent workers; zero duplicate executions (log file has exactly 20 unique lines) |
| `TestScenario4` · `test_orphan_recovered_within_20s` | Worker is `SIGKILL`'d mid-job; second worker recovers orphan in ≤ 22s |
| `TestScenario5` · `test_list_json_is_pure_json` | `list --json` stdout is valid JSON, `--state` filter works, errors go only to stderr |

### Manual stress test

```bash
# Terminal 1 — enqueue 200 jobs
for i in $(seq 1 200); do
  python -m queuectl enqueue "{\"id\": \"job-$i\", \"command\": \"echo $i >> /tmp/executions.log\"}"
done

# Terminals 2, 3, 4 — three competing workers
python -m queuectl worker start

# After all jobs complete — check for duplicates (should print nothing)
sort /tmp/executions.log | uniq -d
```

### Manual crash recovery test

```bash
# Terminal 1 — start a long job and note the worker PID from stderr output
python -m queuectl worker start &
python -m queuectl enqueue '{"id": "long", "command": "sleep 60"}'
# Wait until status shows it 'processing', then:
kill -9 <worker_pid>

# Terminal 2 — start a recovery worker and watch timing
python -m queuectl worker start &
# Within ~20 seconds:
python -m queuectl list --state processing   # job-orphan reappears
```

---

## Demo Recording

> 📹 **[Watch the CLI demo here](#)** ← *(Replace with your actual recording link)*

The demo covers:
1. Enqueuing several jobs with different commands
2. Starting 3 concurrent workers
3. Watching jobs complete, fail, and retry with backoff
4. Killing a worker with `kill -9` and watching crash recovery
5. Listing the DLQ and using `dlq retry`
6. Using `worker stop` from a second terminal

---

## Design Decisions

Full rationale lives in [DECISIONS.md](DECISIONS.md). Key highlights:

### Q1 — Atomic job claiming (no double-execution)

The critical section is in [`db.py:claim_job()`](queuectl/db.py):

```sql
BEGIN IMMEDIATE;          -- acquires a write lock BEFORE the SELECT runs

UPDATE jobs
SET state = 'processing', locked_by = :worker_id, updated_at = :now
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

`BEGIN IMMEDIATE` escalates to a reserved lock immediately, blocking any other process from starting its own write transaction until this one commits. A `threading.Lock()` would **not** protect across separate OS processes — it only lives in one process's memory.

### Q2 — Crash recovery mechanism

Heartbeat interval: **5s** · Stale threshold: **15s** (3× heartbeat) · Scan interval: **1.5s**  
Worst-case recovery: **≈ 18–20s** (inside the 60s requirement).

### Q3 — `dlq retry` resets `attempts=0`

Without resetting, a dead job with `attempts=max_retries` would fail once and immediately go dead again — making `dlq retry` functionally useless. Resetting gives the operator a full fresh set of retries.

### Q4 — DB-backed worker registry (not PID files or sockets)

PID files leave stale artifacts on crash. Unix sockets require per-worker listener threads. The `workers` DB table is the single source of truth: it's already managed, crash-cleaned by the orphan scan, and requires no extra infrastructure.

### Q5 — Adding priority queues

Only one line in `claim_job` changes: `ORDER BY created_at` → `ORDER BY priority DESC, created_at`. The `BEGIN IMMEDIATE` atomicity guarantee is independent of the `ORDER BY` clause. Schema change: add `priority INTEGER NOT NULL DEFAULT 0` to `jobs`.

---

## ☁️ Cloud Run Deployment

QueueCTL ships a Flask web dashboard (`app.py`) that wraps the queue in an HTTP API so anyone can view and manage jobs through a browser. It is deployed to [Google Cloud Run](https://cloud.google.com/run) via GitHub Actions.

### Architecture on Cloud Run

```
Browser → Cloud Run (us-central1)
            └── gunicorn (1 worker, 4 threads)
                  ├── Flask HTTP server  ← handles /api/* and /
                  ├── Background worker thread  ← processes jobs continuously
                  └── SQLite /app/queuectl.db   ← ephemeral per-revision
```

> [!IMPORTANT]
> **`--max-instances=1` is mandatory.** Cloud Run can spin up multiple container replicas, each with their own ephemeral filesystem. Multiple instances would each have a separate, divergent SQLite file. The single-instance constraint keeps one authoritative database. For a production system, replace SQLite with Cloud SQL (PostgreSQL).

> [!NOTE]
> **SQLite is ephemeral on Cloud Run.** Data survives container restarts within the same revision but is wiped on new deploys (new container image). This is acceptable for an assignment demo. A persistent disk mount (Cloud Filestore via NFS) or Cloud SQL would fix this for production.

---

### One-time GCP Setup

Run this **once** from your local machine (requires `gcloud` CLI + project owner rights):

```bash
chmod +x setup-gcp.sh
./setup-gcp.sh
```

This script:
1. Enables `run.googleapis.com`, `artifactregistry.googleapis.com`, `cloudbuild.googleapis.com`
2. Creates the Artifact Registry Docker repo `queuectl` in `us-central1`
3. Grants the deployment service account these IAM roles:

| Role | Purpose |
|---|---|
| `roles/run.admin` | Deploy and manage Cloud Run services |
| `roles/artifactregistry.admin` | Push Docker images to Artifact Registry |
| `roles/iam.serviceAccountUser` | Act as service account during deployment |
| `roles/storage.objectAdmin` | Docker push staging bucket access |
| `roles/run.viewer` | Read deployed service URL |

---

### Add GitHub Secret

1. Go to your GitHub repo → **Settings → Secrets and variables → Actions → New repository secret**
2. Name: **`GCP_SA_KEY`**
3. Value: paste the **full contents** of your service account JSON key file

> [!CAUTION]
> Never commit the JSON key file to the repository. The `.gitignore` already excludes `*.json` files.

---

### CI/CD Pipeline (`.github/workflows/deploy.yml`)

Every push to `main` triggers:

```mermaid
flowchart LR
    A[git push main] --> B[Checkout code]
    B --> C[Auth to GCP\ngoogle-github-actions/auth]
    C --> D[docker build\ntag with git SHA + latest]
    D --> E[docker push\nto Artifact Registry]
    E --> F[gcloud run deploy\n--max-instances 1\n--allow-unauthenticated]
    F --> G[Print live URL ✅]
```

The deployed image is tagged with both `<git-sha>` (for traceability) and `latest` (for easy rollback via `gcloud run deploy --image .../latest`).

---

### Local Docker Test

Before pushing, verify the container works locally:

```bash
docker build -t queuectl .
docker run -p 8080:8080 queuectl
# Dashboard → http://localhost:8080
```

### Web Dashboard Features

| Route | Description |
|---|---|
| `GET /` | Live dashboard — job stats, job list with state filter, enqueue form, DLQ panel |
| `GET /api/status` | JSON — job counts by state + active worker count |
| `GET /api/jobs?state=<state>` | JSON — job list (all or filtered) |
| `POST /api/enqueue` | JSON body `{"id":"…","command":"…","max_retries":3}` |
| `POST /api/dlq/retry/<id>` | Re-enqueue a dead job |
| `POST /api/config` | JSON body `{"key":"backoff-base","value":"2"}` |
| `GET /health` | Cloud Run health check |

---

## Project Structure

```
QueueCTL/
├── queuectl/
│   ├── __init__.py        # package marker
│   ├── __main__.py        # CLI entry point — all argument parsing and dispatch
│   ├── db.py              # SQLite schema, all queries, atomic claim, orphan recovery
│   └── worker.py          # Worker loop, heartbeat thread, start/stop commands
├── tests/
│   ├── conftest.py        # pytest fixtures (fresh DB per test, shell helpers)
│   └── test_scenarios.py  # 5 black-box scenario tests
├── app.py                 # Flask web dashboard + background worker thread
├── Dockerfile             # python:3.11-slim, gunicorn --workers 1 --threads 4
├── .dockerignore          # excludes .venv, __pycache__, .git, *.db
├── requirements.txt       # flask, gunicorn
├── setup-gcp.sh           # one-shot GCP API + IAM setup script
├── .github/workflows/
│   └── deploy.yml         # GitHub Actions CI/CD → Cloud Run
├── DECISIONS.md           # Design rationale (5 required questions answered)
├── Makefile               # make install / make test
└── README.md              # This file
```

---

<div align="center">

Built for the **QueueCTL Backend Developer Internship Assignment**  
Python · SQLite · `multiprocessing` · `subprocess` · Flask · Cloud Run

</div>