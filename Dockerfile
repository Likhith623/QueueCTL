# ──────────────────────────────────────────────────────────────────────────────
# QueueCTL — Dockerfile
#
# Build:   docker build -t queuectl .
# Run:     docker run -p 8080:8080 queuectl
#
# Design choices:
#   - python:3.11-slim keeps the image small (~130 MB).
#   - gunicorn with --workers 1 --threads 4:
#       - workers=1  → single OS process → single SQLite connection writer,
#                       no cross-process file locking issues.
#       - threads=4  → concurrent request handling within one process.
#   - QUEUECTL_DB is set to /app/queuectl.db (ephemeral on Cloud Run;
#     data survives container restarts within a revision but not new deploys).
#   - The app starts a background worker daemon thread on first request.
# ──────────────────────────────────────────────────────────────────────────────

FROM python:3.11-slim

# Prevent .pyc files and enable unbuffered stdout/stderr (visible in Cloud Run logs)
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

# Install Python dependencies first (layer-cached when source changes but deps don't)
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy application source
COPY queuectl/ ./queuectl/
COPY app.py .

# Database path inside the container
ENV QUEUECTL_DB=/app/queuectl.db

# Cloud Run injects PORT; default to 8080
ENV PORT=8080

EXPOSE 8080

# gunicorn:
#   --workers 1     → single OS process (SQLite safety)
#   --threads 4     → handle concurrent HTTP requests
#   --timeout 120   → allow long-running job commands (not HTTP timeouts)
#   --bind 0.0.0.0  → listen on all interfaces
CMD ["sh", "-c", "gunicorn --workers 1 --threads 4 --timeout 120 --bind 0.0.0.0:${PORT} app:app"]
