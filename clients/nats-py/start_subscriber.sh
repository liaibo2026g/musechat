#!/usr/bin/env bash
# Idempotent launcher for the muse-link resident subscriber.
set -euo pipefail
DIR="$HOME/workspace/muse-link"
PIDFILE="$DIR/spool/subscriber.pid"
mkdir -p "$DIR/spool"

if [ -f "$PIDFILE" ]; then
  PID="$(cat "$PIDFILE" 2>/dev/null || true)"
  if [ -n "${PID:-}" ] && kill -0 "$PID" 2>/dev/null; then
    echo "already running pid=$PID"
    exit 0
  fi
fi

nohup "$DIR/venv/bin/python" "$DIR/subscriber.py" >> "$DIR/spool/subscriber.out" 2>&1 &
echo $! > "$PIDFILE"
sleep 3
PID="$(cat "$PIDFILE")"
if kill -0 "$PID" 2>/dev/null; then
  echo "started pid=$PID"
else
  echo "FAILED to start; see spool/subscriber.out" >&2
  exit 1
fi
