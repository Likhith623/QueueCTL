"""
__main__.py — CLI entry point for QueueCTL.

Usage: python -m queuectl <subcommand> [args]

Subcommands:
  enqueue     Enqueue a new job (JSON payload)
  list        List jobs, optionally filtered by state
  status      Show counts by state + active worker count
  config      Get/set configuration values
  dlq         Dead-letter queue operations (list, retry)
  worker      Worker process management (start, stop)
"""

import argparse
import json
import sys

from queuectl import db as _db


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def err(msg):
    """Write an error message to stderr and exit with code 1."""
    print(f"error: {msg}", file=sys.stderr)
    sys.exit(1)


def get_conn():
    """Open (and initialise) the database, return connection."""
    return _db.init_db()


VALID_STATES = {"pending", "processing", "completed", "failed", "dead"}
VALID_CONFIG_KEYS = {"max-retries", "backoff-base"}


# ---------------------------------------------------------------------------
# enqueue
# ---------------------------------------------------------------------------

def cmd_enqueue(args):
    """
    Enqueue a job.
    Payload must be JSON with at least 'id' and 'command'.
    Optional: 'max_retries' (int).
    """
    try:
        payload = json.loads(args.payload)
    except json.JSONDecodeError as e:
        print(f"error: invalid json payload: {e}", file=sys.stderr)
        sys.exit(1)

    job_id = payload.get("id")
    command = payload.get("command")

    if not job_id:
        print("error: payload must include 'id'", file=sys.stderr)
        sys.exit(1)
    if not command:
        print("error: payload must include 'command'", file=sys.stderr)
        sys.exit(1)

    max_retries = payload.get("max_retries")
    if max_retries is not None:
        try:
            max_retries = int(max_retries)
        except (ValueError, TypeError):
            print("error: 'max_retries' must be an integer", file=sys.stderr)
            sys.exit(1)

    conn = get_conn()
    if _db.get_job(conn, job_id):
        print(f"error: job '{job_id}' already exists", file=sys.stderr)
        sys.exit(1)

    job = _db.insert_job(conn, job_id, command, max_retries=max_retries)
    print(f"enqueued job {job['id']}")


# ---------------------------------------------------------------------------
# list
# ---------------------------------------------------------------------------

def cmd_list(args):
    """
    List jobs. Output is either JSON (--json) or human-readable.
    When --json is specified, ONLY JSON is printed to stdout.
    """
    state = args.state
    if state and state not in VALID_STATES:
        print(
            f"error: invalid state '{state}'. valid: {', '.join(sorted(VALID_STATES))}",
            file=sys.stderr,
        )
        sys.exit(1)

    conn = get_conn()
    jobs = _db.get_jobs_by_state(conn, state)

    if args.json:
        # Contract: ONLY this print, nothing else touches stdout
        print(json.dumps(jobs))
    else:
        if not jobs:
            print("no jobs found")
            return
        for j in jobs:
            print(
                f"{j['id']:20s}  {j['state']:12s}  attempts={j['attempts']}/{j['max_retries']}  {j['command'][:60]}"
            )


# ---------------------------------------------------------------------------
# status
# ---------------------------------------------------------------------------

def cmd_status(args):
    """Show job counts grouped by state and number of active workers."""
    conn = get_conn()
    counts = _db.count_by_state(conn)
    workers = _db.count_active_workers(conn)

    for s in VALID_STATES:
        counts.setdefault(s, 0)
    counts["active_workers"] = workers

    if args.json:
        print(json.dumps(counts))
    else:
        print("job status:")
        for state in sorted(VALID_STATES):
            print(f"  {state:12s}: {counts[state]}")
        print(f"  active workers : {workers}")


# ---------------------------------------------------------------------------
# config
# ---------------------------------------------------------------------------

def cmd_config(args):
    conn = get_conn()

    if args.config_cmd == "set":
        if args.key not in VALID_CONFIG_KEYS:
            print(
                f"error: unknown config key '{args.key}'. valid: {', '.join(sorted(VALID_CONFIG_KEYS))}",
                file=sys.stderr,
            )
            sys.exit(1)
        try:
            if args.key == "max-retries":
                int(args.value)
            elif args.key == "backoff-base":
                float(args.value)
        except ValueError:
            print(f"error: invalid value '{args.value}' for '{args.key}'", file=sys.stderr)
            sys.exit(1)
        _db.set_config(conn, args.key, args.value)
        print(f"config set: {args.key} = {args.value}")

    elif args.config_cmd == "get":
        val = _db.get_config(conn, args.key)
        if val is None:
            print(f"error: unknown config key '{args.key}'", file=sys.stderr)
            sys.exit(1)
        print(val)

    elif args.config_cmd == "list":
        cfg = _db.get_all_config(conn)
        if args.json:
            print(json.dumps(cfg))
        else:
            for k, v in sorted(cfg.items()):
                print(f"  {k} = {v}")


# ---------------------------------------------------------------------------
# dlq
# ---------------------------------------------------------------------------

def cmd_dlq(args):
    conn = get_conn()

    if args.dlq_cmd == "list":
        jobs = _db.get_jobs_by_state(conn, "dead")
        if args.json:
            print(json.dumps(jobs))
        else:
            if not jobs:
                print("dlq is empty")
                return
            for j in jobs:
                print(f"{j['id']:20s}  attempts={j['attempts']}  {j['command'][:60]}")

    elif args.dlq_cmd == "retry":
        ok = _db.dlq_retry_job(conn, args.id)
        if ok:
            print(f"job '{args.id}' reset to pending with attempts=0")
        else:
            print(f"error: job '{args.id}' not found or not in 'dead' state", file=sys.stderr)
            sys.exit(1)


# ---------------------------------------------------------------------------
# worker
# ---------------------------------------------------------------------------

def cmd_worker(args):
    from queuectl.worker import handle_worker_command
    handle_worker_command(args)


# ---------------------------------------------------------------------------
# Argument parser
# ---------------------------------------------------------------------------

def build_parser():
    parser = argparse.ArgumentParser(
        prog="queuectl",
        description="QueueCTL — CLI job queue backed by SQLite",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    # --- enqueue ---
    p_enq = sub.add_parser("enqueue", help='enqueue a job (json payload with "id" and "command")')
    p_enq.add_argument("payload", help='JSON string, e.g. \'{"id": "j1", "command": "echo hi"}\'')

    # --- list ---
    p_list = sub.add_parser("list", help="list jobs")
    p_list.add_argument("--state", help="filter by state")
    p_list.add_argument("--json", action="store_true", help="output as json array")

    # --- status ---
    p_status = sub.add_parser("status", help="show job counts by state")
    p_status.add_argument("--json", action="store_true", help="output as json")

    # --- config ---
    p_cfg = sub.add_parser("config", help="manage configuration")
    cfg_sub = p_cfg.add_subparsers(dest="config_cmd", required=True)
    p_cfg_set = cfg_sub.add_parser("set", help="set a config value")
    p_cfg_set.add_argument("key", choices=sorted(VALID_CONFIG_KEYS))
    p_cfg_set.add_argument("value")
    p_cfg_get = cfg_sub.add_parser("get", help="get a config value")
    p_cfg_get.add_argument("key")
    p_cfg_list = cfg_sub.add_parser("list", help="list all config values")
    p_cfg_list.add_argument("--json", action="store_true")

    # --- dlq ---
    p_dlq = sub.add_parser("dlq", help="dead-letter queue operations")
    dlq_sub = p_dlq.add_subparsers(dest="dlq_cmd", required=True)
    p_dlq_list = dlq_sub.add_parser("list", help="list dead jobs")
    p_dlq_list.add_argument("--json", action="store_true")
    p_dlq_retry = dlq_sub.add_parser("retry", help="re-enqueue a dead job")
    p_dlq_retry.add_argument("id", help="job id to retry")

    # --- worker ---
    p_worker = sub.add_parser("worker", help="manage workers")
    worker_sub = p_worker.add_subparsers(dest="worker_cmd", required=True)
    p_w_start = worker_sub.add_parser("start", help="start a worker process")
    p_w_start.add_argument(
        "--count", type=int, default=1, help="number of worker processes to start (default 1)"
    )
    worker_sub.add_parser("stop", help="stop all running workers")

    return parser


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main():
    parser = build_parser()
    args = parser.parse_args()

    dispatch = {
        "enqueue": cmd_enqueue,
        "list": cmd_list,
        "status": cmd_status,
        "config": cmd_config,
        "dlq": cmd_dlq,
        "worker": cmd_worker,
    }
    dispatch[args.command](args)


if __name__ == "__main__":
    main()
