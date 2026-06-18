#!/usr/bin/env bash
# Supervises the scanner: auto-restarts it if it ever exits.
#
# Run via `make daemon` (which wraps this in `caffeinate` to stop the Mac from
# sleeping). To change scanner behavior, edit .env or the code, then re-run
# `make daemon` — it stops cleanly and restarts with your changes.
set -u

# Always operate from the project root (this script lives in scripts/).
cd "$(dirname "$0")/.." || exit 1
PY=".venv/bin/python"
mkdir -p logs

echo "$(date '+%F %T') supervisor: started (pid $$)" >> logs/supervisor.log
while true; do
    echo "$(date '+%F %T') supervisor: launching scanner" >> logs/supervisor.log
    "$PY" main.py >> logs/scanner.log 2>&1
    code=$?
    echo "$(date '+%F %T') supervisor: scanner exited (code $code) — restarting in 3s" >> logs/supervisor.log
    sleep 3
done
