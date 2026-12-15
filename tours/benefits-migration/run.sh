#!/usr/bin/env bash
# End-to-end runnable tour migrating Benefits Navigator from v1 to v2 across
# the stateless UX (:8010), port-free CLI (--mode api), direct on-machine CLI
# (--mode direct), and MahaCata provui Control Plane (:8765).
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
TOUR_DIR="${TOUR_DIR:-$(mktemp -d /tmp/mahacata-benefits-migration-XXXXXX)}"
KEEP_RUNNING="${KEEP_RUNNING:-0}"
PROVUI_PORT="${PROVUI_PORT:-8765}"
WEB_PORT="${WEB_PORT:-8010}"
CLINIC_PORT="${CLINIC_PORT:-8020}"
CLINIC_TOKEN="${BENEFITS_CLINIC_TOKEN:-benefits-clinic-host-secret-42}"

cleanup() {
  if [ "$KEEP_RUNNING" != "1" ]; then
    bash "$ROOT/tours/benefits-migration/stop.sh" "$TOUR_DIR" || true
  fi
}
trap cleanup EXIT

export TOUR_DIR PROVUI_PORT WEB_PORT CLINIC_PORT BENEFITS_CLINIC_TOKEN="$CLINIC_TOKEN"

bash "$ROOT/tours/benefits-migration/start.sh" "$TOUR_DIR"

echo ""
echo "=== Step 1: Run Benefits Navigator v1 via stateless UX (:${WEB_PORT}) ==="
uv run --project "$ROOT" python "$ROOT/tours/benefits-migration/tour_steps.py" ux-v1 "$TOUR_DIR" \
  --web-url "http://127.0.0.1:${WEB_PORT}"

echo ""
echo "=== Step 2: Run Benefits Navigator v2 via stateless UX (:${WEB_PORT}) ==="
uv run --project "$ROOT" python "$ROOT/tours/benefits-migration/tour_steps.py" ux-v2 "$TOUR_DIR" \
  --web-url "http://127.0.0.1:${WEB_PORT}"

echo ""
echo "=== Step 3: Compare v1 vs v2 evidence, role='paged', observed MCP, reverse lineage & rerun ==="
uv run --project "$ROOT" python "$ROOT/tours/benefits-migration/tour_steps.py" compare "$TOUR_DIR"

echo ""
echo "=== Step 4: Port-free CLI via control-plane API (--mode api, surface=cli) ==="
uv run --project "$ROOT" python -m benefits_navigator.cli \
  --mode api \
  --arch v2 \
  --provui-url "http://127.0.0.1:${PROVUI_PORT}" \
  --member M001 \
  --provider P001 \
  --question "Is physical therapy covered in-network and what clinics are nearby?"

echo ""
echo "=== Step 5: Standalone on-machine CLI (--mode direct, no provui server needed) ==="
uv run --project "$ROOT" python -m benefits_navigator.cli \
  --mode direct \
  --arch v2 \
  --workspace "$TOUR_DIR" \
  --member M004 \
  --provider P001 \
  --question "Does Platinum EPO require prior authorization for physical therapy?"

echo ""
echo "Tour completed cleanly in $TOUR_DIR"
