#!/usr/bin/env bash
# Start the local clinic MCP server, provui control plane (with NodeBlobCache),
# and stateless Benefits Navigator UX for the v1 -> v2 migration tour.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
TOUR_DIR="${1:-${TOUR_DIR:-/tmp/mahacata-benefits-migration}}"
PROVUI_PORT="${PROVUI_PORT:-8765}"
WEB_PORT="${WEB_PORT:-8010}"
CLINIC_PORT="${CLINIC_PORT:-8020}"
CLINIC_TOKEN="${BENEFITS_CLINIC_TOKEN:-benefits-clinic-host-secret-42}"

for req_bin in uv curl; do
  if ! command -v "$req_bin" >/dev/null 2>&1; then
    echo "ERROR: required command '$req_bin' not found in PATH" >&2
    exit 1
  fi
done

check_port_free() {
  local name="$1"
  local port="$2"
  if ! uv run --project "$ROOT" python -c \
    "import socket, sys; s = socket.socket(); rc = s.connect_ex(('127.0.0.1', int(sys.argv[1]))); s.close(); sys.exit(1 if rc == 0 else 0)" \
    "$port"; then
    echo "ERROR: port $port ($name) is already in use on 127.0.0.1" >&2
    exit 1
  fi
}

check_port_free "clinic-mcp" "$CLINIC_PORT"
check_port_free "provui" "$PROVUI_PORT"
check_port_free "benefits-ux" "$WEB_PORT"

mkdir -p "$TOUR_DIR/pids" "$TOUR_DIR/logs"

START_OK=0
cleanup_on_error() {
  if [ "$START_OK" -eq 0 ]; then
    bash "$ROOT/tours/benefits-migration/stop.sh" "$TOUR_DIR" >/dev/null 2>&1 || true
  fi
}
trap cleanup_on_error EXIT

echo "==> Bootstrapping staging workspace (v1 + v2 + NodeBlobCache + provider-lookup MCP) in $TOUR_DIR"
uv run --project "$ROOT" python -m benefits_navigator.bootstrap \
  --dir "$TOUR_DIR" \
  --clinic-mcp-url "http://127.0.0.1:${CLINIC_PORT}/mcp"

echo "==> Starting synthetic clinic directory MCP server on http://127.0.0.1:${CLINIC_PORT}/mcp"
BENEFITS_CLINIC_TOKEN="$CLINIC_TOKEN" \
  uv run --project "$ROOT" python -m benefits_navigator.clinic_mcp \
  --host 127.0.0.1 --port "$CLINIC_PORT" \
  >"$TOUR_DIR/logs/clinic_mcp.log" 2>&1 &
echo $! >"$TOUR_DIR/pids/clinic_mcp.pid"

echo "==> Starting MahaCata provui Control Plane on http://127.0.0.1:${PROVUI_PORT} (with --node-cache & --allow-loopback-mcp)"
FRONTEND_ARGS=()
if [ -f "$ROOT/packages/provui/frontend/dist/index.html" ]; then
  FRONTEND_ARGS=(--frontend-dist "$ROOT/packages/provui/frontend/dist")
fi
BENEFITS_CLINIC_TOKEN="$CLINIC_TOKEN" \
PROVUI_SESSION_SECRET="${PROVUI_SESSION_SECRET:-benefits-migration-tour-secret-0123456789}" \
  uv run --project "$ROOT" provu serve \
  --host 127.0.0.1 --port "$PROVUI_PORT" \
  --catalog "$TOUR_DIR/provcat.yaml" \
  --catalog-writable \
  --node-cache "$TOUR_DIR/node-cache" \
  --evidence-db "$TOUR_DIR/evidence.db" \
  --executions-db "$TOUR_DIR/executions.db" \
  --runs-root "$TOUR_DIR/runs" \
  --users "$TOUR_DIR/users.yaml" \
  --allow-loopback-mcp \
  "${FRONTEND_ARGS[@]}" \
  >"$TOUR_DIR/logs/provui.log" 2>&1 &
echo $! >"$TOUR_DIR/pids/provui.pid"

echo "==> Starting stateless Benefits Navigator UX on http://127.0.0.1:${WEB_PORT} (provclient only)"
PROVUI_URL="http://127.0.0.1:${PROVUI_PORT}" \
  uv run --project "$ROOT" uvicorn benefits_navigator.web.app:app \
  --host 127.0.0.1 --port "$WEB_PORT" \
  >"$TOUR_DIR/logs/web.log" 2>&1 &
echo $! >"$TOUR_DIR/pids/web.pid"

wait_ready() {
  local name="$1"
  local url="$2"
  local pid_file="$3"
  local pid=""
  pid="$(cat "$pid_file" 2>/dev/null || true)"
  for _ in $(seq 1 60); do
    if [ -n "$pid" ] && ! kill -0 "$pid" 2>/dev/null; then
      echo "ERROR: $name exited before becoming ready (see $TOUR_DIR/logs/)" >&2
      return 1
    fi
    if curl -fsS "$url" >/dev/null 2>&1; then
      echo "    $name ready at $url"
      return 0
    fi
    sleep 0.25
  done
  echo "ERROR: $name failed to become ready at $url" >&2
  return 1
}

wait_ready "clinic-mcp" "http://127.0.0.1:${CLINIC_PORT}/health" "$TOUR_DIR/pids/clinic_mcp.pid"
wait_ready "provui" "http://127.0.0.1:${PROVUI_PORT}/healthz" "$TOUR_DIR/pids/provui.pid"
wait_ready "benefits-ux" "http://127.0.0.1:${WEB_PORT}/health" "$TOUR_DIR/pids/web.pid"
START_OK=1
