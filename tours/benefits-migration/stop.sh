#!/usr/bin/env bash
# Stop services started by tours/benefits-migration/start.sh.
set -euo pipefail

TOUR_DIR="${1:-${TOUR_DIR:-/tmp/mahacata-benefits-migration}}"
PID_DIR="$TOUR_DIR/pids"

if [ ! -d "$PID_DIR" ]; then
  exit 0
fi

for name in web provui clinic_mcp; do
  pid_file="$PID_DIR/${name}.pid"
  if [ -f "$pid_file" ]; then
    pid="$(cat "$pid_file" 2>/dev/null || true)"
    if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
      children=()
      while IFS= read -r cpid; do
        [ -n "$cpid" ] && children+=("$cpid")
      done < <(pgrep -P "$pid" 2>/dev/null || true)
      pkill -P "$pid" 2>/dev/null || true
      if [ "${#children[@]}" -gt 0 ]; then
        kill "${children[@]}" 2>/dev/null || true
      fi
      kill "$pid" 2>/dev/null || true
      for _ in $(seq 1 20); do
        kill -0 "$pid" 2>/dev/null || break
        sleep 0.1
      done
      if kill -0 "$pid" 2>/dev/null; then
        if [ "${#children[@]}" -gt 0 ]; then
          kill -9 "${children[@]}" 2>/dev/null || true
        fi
        pkill -9 -P "$pid" 2>/dev/null || true
        kill -9 "$pid" 2>/dev/null || true
      fi
    fi
    rm -f "$pid_file"
  fi
done
