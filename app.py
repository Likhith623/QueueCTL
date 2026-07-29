"""
app.py — Flask web dashboard for QueueCTL.

This module wraps the queuectl DB layer in an HTTP API and serves a
rich web dashboard. A background daemon thread runs the job processing
loop so jobs are executed without any separate CLI worker process.

Signal-handler note: Python only allows signal.signal() on the main
thread. Since the worker runs in a daemon thread here, we use a
threading.Event for shutdown instead of signal handlers.
"""

import json
import os
import subprocess
import sys
import threading
import time
import uuid

from flask import Flask, jsonify, render_template_string, request

from queuectl import db as _db
from queuectl.worker import HeartbeatThread, POLL_INTERVAL, STALE_THRESHOLD

# ---------------------------------------------------------------------------
# Flask app
# ---------------------------------------------------------------------------

app = Flask(__name__)

# One global stop event lets the /shutdown route (or process exit) stop
# the background worker cleanly.
_worker_stop_event = threading.Event()
_worker_started = False
_worker_lock = threading.Lock()


# ---------------------------------------------------------------------------
# Background worker loop (thread-safe, no signal handlers)
# ---------------------------------------------------------------------------

def _background_worker_loop(db_path: str, stop_event: threading.Event):
    """
    Simplified worker loop for running inside a daemon thread.
    Identical logic to worker.worker_loop but uses stop_event instead
    of POSIX signal handlers (which are only legal on the main thread).
    """
    worker_id = str(uuid.uuid4())
    pid = os.getpid()

    conn = _db.get_connection(db_path)
    _db.register_worker(conn, worker_id, pid)
    conn.close()

    hb_stop = threading.Event()
    hb = HeartbeatThread(worker_id, db_path, hb_stop)
    hb.start()

    print(f"[bg-worker] started — worker_id={worker_id} pid={pid}", flush=True)

    try:
        while not stop_event.is_set():
            conn = _db.get_connection(db_path)

            # Orphan recovery: reset stale jobs from dead workers
            try:
                orphaned = _db.reset_orphaned_jobs(conn, stale_seconds=STALE_THRESHOLD)
                if orphaned:
                    print(f"[bg-worker] recovered orphans: {orphaned}", flush=True)
            except Exception as exc:
                print(f"[bg-worker] orphan scan error: {exc}", flush=True)

            # Atomic job claim
            try:
                job = _db.claim_job(conn, worker_id)
            except Exception as exc:
                print(f"[bg-worker] claim error: {exc}", flush=True)
                conn.close()
                stop_event.wait(POLL_INTERVAL)
                continue

            conn.close()

            if job is None:
                stop_event.wait(POLL_INTERVAL)
                continue

            job_id = job["id"]
            command = job["command"]
            print(f"[bg-worker] running job {job_id}: {command}", flush=True)

            try:
                result = subprocess.run(
                    command,
                    shell=True,
                    capture_output=True,
                    text=True,
                )
                exit_code = result.returncode
            except Exception as exc:
                print(f"[bg-worker] subprocess error for {job_id}: {exc}", flush=True)
                exit_code = 1

            conn = _db.get_connection(db_path)
            if exit_code == 0:
                _db.mark_completed(conn, job_id)
                print(f"[bg-worker] job {job_id} → completed", flush=True)
            else:
                backoff_base = float(_db.get_config(conn, "backoff-base"))
                new_state = _db.mark_failed_or_dead(conn, job_id, backoff_base=backoff_base)
                print(f"[bg-worker] job {job_id} → {new_state}", flush=True)
            conn.close()

    finally:
        hb_stop.set()
        try:
            conn = _db.get_connection(db_path)
            _db.deregister_worker(conn, worker_id)
            conn.close()
        except Exception:
            pass
        print("[bg-worker] shut down cleanly", flush=True)


def _ensure_worker_started():
    """Start the background worker thread once on first use."""
    global _worker_started
    with _worker_lock:
        if not _worker_started:
            db_path = _db.get_db_path()
            _db.init_db(db_path)  # ensure schema exists
            t = threading.Thread(
                target=_background_worker_loop,
                args=(db_path, _worker_stop_event),
                daemon=True,
                name="queuectl-bg-worker",
            )
            t.start()
            _worker_started = True


# ---------------------------------------------------------------------------
# Dashboard HTML (single-page, inline template)
# ---------------------------------------------------------------------------

DASHBOARD_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>QueueCTL — Dashboard</title>
  <link rel="preconnect" href="https://fonts.googleapis.com" />
  <link href="https://fonts.googleapis.com/css2?family=Inter:wght@300;400;500;600;700;800&family=JetBrains+Mono:wght@400;500&display=swap" rel="stylesheet" />
  <style>
    :root {
      --bg:        #0a0f1e;
      --surface:   #0f172a;
      --card:      #141e33;
      --border:    #1e2d4a;
      --accent:    #3b82f6;
      --accent2:   #6366f1;
      --green:     #22c55e;
      --yellow:    #eab308;
      --red:       #ef4444;
      --orange:    #f97316;
      --purple:    #a855f7;
      --text:      #e2e8f0;
      --muted:     #64748b;
      --radius:    12px;
    }

    *, *::before, *::after { box-sizing: border-box; margin: 0; padding: 0; }

    body {
      background: var(--bg);
      color: var(--text);
      font-family: 'Inter', sans-serif;
      min-height: 100vh;
      overflow-x: hidden;
    }

    /* ── Header ── */
    header {
      background: linear-gradient(135deg, #0f172a 0%, #1e1b4b 100%);
      border-bottom: 1px solid var(--border);
      padding: 1.25rem 2rem;
      display: flex;
      align-items: center;
      justify-content: space-between;
      position: sticky;
      top: 0;
      z-index: 100;
      backdrop-filter: blur(12px);
    }
    .logo {
      display: flex;
      align-items: center;
      gap: 0.75rem;
    }
    .logo-icon {
      width: 38px; height: 38px;
      background: linear-gradient(135deg, var(--accent), var(--accent2));
      border-radius: 10px;
      display: flex; align-items: center; justify-content: center;
      font-size: 1.2rem;
    }
    .logo-text { font-size: 1.3rem; font-weight: 800; letter-spacing: -0.5px; }
    .logo-sub { font-size: 0.7rem; color: var(--muted); font-weight: 400; }

    .status-pill {
      display: flex; align-items: center; gap: 0.4rem;
      background: rgba(34,197,94,0.12);
      border: 1px solid rgba(34,197,94,0.3);
      padding: 0.35rem 0.85rem;
      border-radius: 100px;
      font-size: 0.78rem;
      color: var(--green);
      font-weight: 500;
    }
    .pulse-dot {
      width: 7px; height: 7px;
      border-radius: 50%;
      background: var(--green);
      animation: pulse 1.5s infinite;
    }
    @keyframes pulse {
      0%, 100% { opacity: 1; transform: scale(1); }
      50% { opacity: 0.5; transform: scale(0.8); }
    }

    /* ── Layout ── */
    main { max-width: 1280px; margin: 0 auto; padding: 2rem; }

    .section-title {
      font-size: 0.7rem;
      font-weight: 600;
      text-transform: uppercase;
      letter-spacing: 1.5px;
      color: var(--muted);
      margin-bottom: 1rem;
    }

    /* ── Stat cards ── */
    .stats-grid {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(160px, 1fr));
      gap: 1rem;
      margin-bottom: 2rem;
    }
    .stat-card {
      background: var(--card);
      border: 1px solid var(--border);
      border-radius: var(--radius);
      padding: 1.25rem 1.5rem;
      position: relative;
      overflow: hidden;
      transition: transform 0.15s, border-color 0.15s;
      cursor: default;
    }
    .stat-card:hover { transform: translateY(-2px); border-color: var(--accent); }
    .stat-card::before {
      content: '';
      position: absolute;
      top: 0; left: 0; right: 0;
      height: 3px;
      background: var(--card-accent, var(--accent));
    }
    .stat-label { font-size: 0.72rem; color: var(--muted); text-transform: uppercase; letter-spacing: 1px; margin-bottom: 0.5rem; }
    .stat-value { font-size: 2.2rem; font-weight: 800; line-height: 1; }
    .stat-card.pending  { --card-accent: var(--accent); }
    .stat-card.processing { --card-accent: var(--yellow); }
    .stat-card.completed  { --card-accent: var(--green); }
    .stat-card.failed     { --card-accent: var(--orange); }
    .stat-card.dead       { --card-accent: var(--red); }
    .stat-card.workers    { --card-accent: var(--purple); }

    /* ── Two-column layout ── */
    .two-col { display: grid; grid-template-columns: 1fr 360px; gap: 1.5rem; margin-bottom: 2rem; }
    @media (max-width: 900px) { .two-col { grid-template-columns: 1fr; } }

    /* ── Card container ── */
    .card {
      background: var(--card);
      border: 1px solid var(--border);
      border-radius: var(--radius);
      overflow: hidden;
    }
    .card-header {
      padding: 1rem 1.5rem;
      border-bottom: 1px solid var(--border);
      display: flex; align-items: center; justify-content: space-between;
    }
    .card-title { font-size: 0.9rem; font-weight: 600; }
    .card-body { padding: 1.5rem; }

    /* ── Filter tabs ── */
    .filter-tabs {
      display: flex; gap: 0.4rem;
      flex-wrap: wrap;
    }
    .filter-tab {
      padding: 0.3rem 0.85rem;
      border-radius: 100px;
      font-size: 0.75rem;
      font-weight: 500;
      cursor: pointer;
      border: 1px solid var(--border);
      background: transparent;
      color: var(--muted);
      transition: all 0.15s;
    }
    .filter-tab:hover, .filter-tab.active {
      background: var(--accent);
      border-color: var(--accent);
      color: #fff;
    }

    /* ── Jobs table ── */
    .jobs-table { width: 100%; border-collapse: collapse; font-size: 0.82rem; }
    .jobs-table th {
      text-align: left;
      padding: 0.65rem 1rem;
      color: var(--muted);
      font-weight: 500;
      font-size: 0.7rem;
      text-transform: uppercase;
      letter-spacing: 0.8px;
      border-bottom: 1px solid var(--border);
    }
    .jobs-table td {
      padding: 0.75rem 1rem;
      border-bottom: 1px solid rgba(30,45,74,0.5);
      font-family: 'JetBrains Mono', monospace;
      font-size: 0.78rem;
    }
    .jobs-table tr:last-child td { border-bottom: none; }
    .jobs-table tr:hover td { background: rgba(59,130,246,0.04); }

    .badge {
      padding: 0.2rem 0.6rem;
      border-radius: 100px;
      font-size: 0.68rem;
      font-weight: 600;
      font-family: 'Inter', sans-serif;
      text-transform: uppercase;
      letter-spacing: 0.5px;
    }
    .badge-pending    { background: rgba(59,130,246,0.15);  color: #60a5fa; }
    .badge-processing { background: rgba(234,179,8,0.15);   color: #fbbf24; }
    .badge-completed  { background: rgba(34,197,94,0.15);   color: #4ade80; }
    .badge-failed     { background: rgba(249,115,22,0.15);  color: #fb923c; }
    .badge-dead       { background: rgba(239,68,68,0.15);   color: #f87171; }

    .empty-state {
      text-align: center;
      padding: 2.5rem;
      color: var(--muted);
      font-size: 0.85rem;
    }

    /* ── Forms ── */
    .form-group { margin-bottom: 1rem; }
    label { display: block; font-size: 0.75rem; font-weight: 500; color: var(--muted); margin-bottom: 0.4rem; text-transform: uppercase; letter-spacing: 0.8px; }
    input, select, textarea {
      width: 100%;
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 0.6rem 0.9rem;
      color: var(--text);
      font-size: 0.85rem;
      font-family: 'JetBrains Mono', monospace;
      outline: none;
      transition: border-color 0.15s;
    }
    input:focus, select:focus, textarea:focus { border-color: var(--accent); }
    textarea { resize: vertical; min-height: 60px; }

    .btn {
      display: inline-flex; align-items: center; gap: 0.4rem;
      padding: 0.6rem 1.2rem;
      border-radius: 8px;
      font-size: 0.85rem;
      font-weight: 600;
      cursor: pointer;
      border: none;
      transition: all 0.15s;
      width: 100%;
      justify-content: center;
    }
    .btn-primary {
      background: linear-gradient(135deg, var(--accent), var(--accent2));
      color: #fff;
    }
    .btn-primary:hover { opacity: 0.9; transform: translateY(-1px); }
    .btn-danger {
      background: rgba(239,68,68,0.15);
      color: var(--red);
      border: 1px solid rgba(239,68,68,0.3);
    }
    .btn-danger:hover { background: rgba(239,68,68,0.25); }
    .btn-sm { padding: 0.3rem 0.7rem; font-size: 0.72rem; width: auto; }

    /* ── DLQ ── */
    .dlq-item {
      display: flex; align-items: center; justify-content: space-between;
      padding: 0.75rem;
      background: rgba(239,68,68,0.05);
      border: 1px solid rgba(239,68,68,0.15);
      border-radius: 8px;
      margin-bottom: 0.5rem;
      font-family: 'JetBrains Mono', monospace;
      font-size: 0.78rem;
      gap: 0.5rem;
    }
    .dlq-item-info { flex: 1; min-width: 0; }
    .dlq-id { font-weight: 600; color: var(--red); white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
    .dlq-cmd { color: var(--muted); font-size: 0.7rem; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }

    /* ── Toast ── */
    #toast {
      position: fixed; bottom: 1.5rem; right: 1.5rem;
      background: var(--card);
      border: 1px solid var(--border);
      border-radius: var(--radius);
      padding: 0.8rem 1.2rem;
      font-size: 0.82rem;
      box-shadow: 0 8px 32px rgba(0,0,0,0.4);
      transform: translateY(100px);
      opacity: 0;
      transition: all 0.25s;
      z-index: 9999;
      max-width: 320px;
    }
    #toast.show { transform: translateY(0); opacity: 1; }
    #toast.success { border-left: 3px solid var(--green); }
    #toast.error   { border-left: 3px solid var(--red); }

    /* ── Refresh indicator ── */
    .refresh-bar {
      height: 2px;
      background: linear-gradient(90deg, var(--accent), var(--accent2));
      width: 0%;
      transition: width linear;
      position: fixed;
      top: 0; left: 0;
      z-index: 9998;
    }
  </style>
</head>
<body>

<div class="refresh-bar" id="refreshBar"></div>

<header>
  <div class="logo">
    <div class="logo-icon">⚡</div>
    <div>
      <div class="logo-text">QueueCTL</div>
      <div class="logo-sub">Background Job Queue</div>
    </div>
  </div>
  <div class="status-pill">
    <div class="pulse-dot"></div>
    <span>Worker running</span>
  </div>
</header>

<main>

  <!-- Stats -->
  <div class="section-title">Live Overview</div>
  <div class="stats-grid" id="statsGrid">
    <div class="stat-card pending">  <div class="stat-label">Pending</div>    <div class="stat-value" id="st-pending">—</div>    </div>
    <div class="stat-card processing"><div class="stat-label">Processing</div> <div class="stat-value" id="st-processing">—</div> </div>
    <div class="stat-card completed"> <div class="stat-label">Completed</div>  <div class="stat-value" id="st-completed">—</div>  </div>
    <div class="stat-card failed">    <div class="stat-label">Failed</div>     <div class="stat-value" id="st-failed">—</div>     </div>
    <div class="stat-card dead">      <div class="stat-label">Dead (DLQ)</div><div class="stat-value" id="st-dead">—</div>       </div>
    <div class="stat-card workers">   <div class="stat-label">Workers</div>   <div class="stat-value" id="st-workers">—</div>    </div>
  </div>

  <div class="two-col">

    <!-- Job list -->
    <div class="card">
      <div class="card-header">
        <span class="card-title">Jobs</span>
        <div class="filter-tabs" id="filterTabs">
          <button class="filter-tab active" data-state="">All</button>
          <button class="filter-tab" data-state="pending">Pending</button>
          <button class="filter-tab" data-state="processing">Processing</button>
          <button class="filter-tab" data-state="completed">Completed</button>
          <button class="filter-tab" data-state="failed">Failed</button>
          <button class="filter-tab" data-state="dead">Dead</button>
        </div>
      </div>
      <div style="overflow-x:auto;">
        <table class="jobs-table">
          <thead>
            <tr>
              <th>ID</th>
              <th>State</th>
              <th>Attempts</th>
              <th>Command</th>
            </tr>
          </thead>
          <tbody id="jobsBody">
            <tr><td colspan="4" class="empty-state">Loading…</td></tr>
          </tbody>
        </table>
      </div>
    </div>

    <!-- Right column -->
    <div style="display:flex;flex-direction:column;gap:1.5rem;">

      <!-- Enqueue form -->
      <div class="card">
        <div class="card-header">
          <span class="card-title">Enqueue Job</span>
        </div>
        <div class="card-body">
          <form id="enqueueForm">
            <div class="form-group">
              <label>Job ID</label>
              <input type="text" id="jobId" placeholder="my-job-001" required />
            </div>
            <div class="form-group">
              <label>Shell Command</label>
              <textarea id="jobCmd" placeholder="echo 'Hello World'" required></textarea>
            </div>
            <div class="form-group">
              <label>Max Retries (optional)</label>
              <input type="number" id="jobRetries" placeholder="3 (default)" min="0" />
            </div>
            <button class="btn btn-primary" type="submit">⚡ Enqueue Job</button>
          </form>
        </div>
      </div>

      <!-- DLQ -->
      <div class="card">
        <div class="card-header">
          <span class="card-title">Dead-Letter Queue</span>
        </div>
        <div class="card-body" id="dlqBody">
          <div class="empty-state">DLQ is empty</div>
        </div>
      </div>

    </div>
  </div>

</main>

<!-- Toast -->
<div id="toast"></div>

<script>
  let currentState = '';
  const REFRESH_MS = 4000;
  let refreshTimer = null;
  let barTimer = null;

  function toast(msg, type='success') {
    const el = document.getElementById('toast');
    el.textContent = msg;
    el.className = 'show ' + type;
    clearTimeout(window._toastTimer);
    window._toastTimer = setTimeout(() => el.className = '', 3000);
  }

  async function apiFetch(url, opts={}) {
    const r = await fetch(url, { headers: { 'Content-Type': 'application/json' }, ...opts });
    return r.json();
  }

  function badge(state) {
    return `<span class="badge badge-${state}">${state}</span>`;
  }

  function truncate(s, n=48) { return s.length > n ? s.slice(0,n)+'…' : s; }

  async function refreshStats() {
    const d = await apiFetch('/api/status');
    ['pending','processing','completed','failed','dead'].forEach(s =>
      document.getElementById('st-'+s).textContent = d[s] ?? 0
    );
    document.getElementById('st-workers').textContent = d.active_workers ?? 0;
  }

  async function refreshJobs() {
    const url = currentState ? `/api/jobs?state=${currentState}` : '/api/jobs';
    const jobs = await apiFetch(url);
    const tbody = document.getElementById('jobsBody');
    if (!jobs.length) {
      tbody.innerHTML = '<tr><td colspan="4" class="empty-state">No jobs found</td></tr>';
      return;
    }
    tbody.innerHTML = jobs.map(j => `
      <tr>
        <td>${j.id}</td>
        <td>${badge(j.state)}</td>
        <td>${j.attempts}/${j.max_retries}</td>
        <td>${truncate(j.command)}</td>
      </tr>
    `).join('');
  }

  async function refreshDLQ() {
    const jobs = await apiFetch('/api/jobs?state=dead');
    const body = document.getElementById('dlqBody');
    if (!jobs.length) {
      body.innerHTML = '<div class="empty-state">DLQ is empty ✓</div>';
      return;
    }
    body.innerHTML = jobs.map(j => `
      <div class="dlq-item">
        <div class="dlq-item-info">
          <div class="dlq-id">${j.id}</div>
          <div class="dlq-cmd">${truncate(j.command, 38)}</div>
        </div>
        <button class="btn btn-danger btn-sm" onclick="retryDLQ('${j.id}')">↩ Retry</button>
      </div>
    `).join('');
  }

  async function refreshAll() {
    await Promise.all([refreshStats(), refreshJobs(), refreshDLQ()]);
  }

  function startRefreshBar() {
    const bar = document.getElementById('refreshBar');
    bar.style.transition = 'none';
    bar.style.width = '0%';
    requestAnimationFrame(() => {
      bar.style.transition = `width ${REFRESH_MS}ms linear`;
      bar.style.width = '100%';
    });
  }

  function scheduleRefresh() {
    clearTimeout(refreshTimer);
    refreshTimer = setTimeout(async () => {
      await refreshAll();
      startRefreshBar();
      scheduleRefresh();
    }, REFRESH_MS);
  }

  // Filter tabs
  document.getElementById('filterTabs').addEventListener('click', e => {
    const tab = e.target.closest('.filter-tab');
    if (!tab) return;
    document.querySelectorAll('.filter-tab').forEach(t => t.classList.remove('active'));
    tab.classList.add('active');
    currentState = tab.dataset.state;
    refreshJobs();
  });

  // Enqueue form
  document.getElementById('enqueueForm').addEventListener('submit', async e => {
    e.preventDefault();
    const id  = document.getElementById('jobId').value.trim();
    const cmd = document.getElementById('jobCmd').value.trim();
    const ret = document.getElementById('jobRetries').value;
    const payload = { id, command: cmd };
    if (ret) payload.max_retries = parseInt(ret);
    const res = await apiFetch('/api/enqueue', { method: 'POST', body: JSON.stringify(payload) });
    if (res.error) { toast('Error: ' + res.error, 'error'); return; }
    toast(`Job "${id}" enqueued!`);
    document.getElementById('enqueueForm').reset();
    await refreshAll();
  });

  async function retryDLQ(id) {
    const res = await apiFetch(`/api/dlq/retry/${id}`, { method: 'POST' });
    if (res.error) { toast('Error: ' + res.error, 'error'); return; }
    toast(`Job "${id}" re-queued!`);
    await refreshAll();
  }

  // Boot
  refreshAll().then(() => { startRefreshBar(); scheduleRefresh(); });
</script>

</body>
</html>
"""


# ---------------------------------------------------------------------------
# Before first request — init DB + start worker
# ---------------------------------------------------------------------------

@app.before_request
def before_request():
    _ensure_worker_started()


# ---------------------------------------------------------------------------
# API routes
# ---------------------------------------------------------------------------

@app.get("/api/status")
def api_status():
    conn = _db.init_db()
    counts = _db.count_by_state(conn)
    workers = _db.count_active_workers(conn)
    for s in ("pending", "processing", "completed", "failed", "dead"):
        counts.setdefault(s, 0)
    counts["active_workers"] = workers
    return jsonify(counts)


@app.get("/api/jobs")
def api_jobs():
    state = request.args.get("state") or None
    conn = _db.init_db()
    jobs = _db.get_jobs_by_state(conn, state)
    return jsonify(jobs)


@app.post("/api/enqueue")
def api_enqueue():
    data = request.get_json(silent=True) or {}
    job_id = data.get("id", "").strip()
    command = data.get("command", "").strip()
    max_retries = data.get("max_retries")

    if not job_id:
        return jsonify({"error": "field 'id' is required"}), 400
    if not command:
        return jsonify({"error": "field 'command' is required"}), 400

    conn = _db.init_db()
    if _db.get_job(conn, job_id):
        return jsonify({"error": f"job '{job_id}' already exists"}), 409

    job = _db.insert_job(conn, job_id, command, max_retries=max_retries)
    return jsonify(job), 201


@app.post("/api/dlq/retry/<job_id>")
def api_dlq_retry(job_id):
    conn = _db.init_db()
    ok = _db.dlq_retry_job(conn, job_id)
    if not ok:
        return jsonify({"error": f"job '{job_id}' not found or not dead"}), 404
    return jsonify({"ok": True, "job_id": job_id})


@app.post("/api/config")
def api_config():
    data = request.get_json(silent=True) or {}
    key = data.get("key", "")
    value = data.get("value", "")
    if key not in ("max-retries", "backoff-base"):
        return jsonify({"error": f"unknown config key '{key}'"}), 400
    conn = _db.init_db()
    _db.set_config(conn, key, str(value))
    return jsonify({"ok": True, "key": key, "value": value})


# ---------------------------------------------------------------------------
# Dashboard
# ---------------------------------------------------------------------------

@app.get("/")
def index():
    return render_template_string(DASHBOARD_HTML)


@app.get("/health")
def health():
    """Cloud Run health check endpoint."""
    return jsonify({"status": "ok"})


# ---------------------------------------------------------------------------
# Entry point (local dev only — Cloud Run uses gunicorn)
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 8080))
    app.run(host="0.0.0.0", port=port, debug=False)
