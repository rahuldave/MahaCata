#!/usr/bin/env bash
# Run the sandbox, Broker Gateway MCP, and provcat-ro demand-paging tour.
# Run from the top folder of the repository:
#   bash tours/sandbox-mcp/run.sh            # offline bwrap, MCP, and provcat-ro steps
#   bash tours/sandbox-mcp/run.sh --docker   # also run the hardened Docker worker step
set -euo pipefail
cd "$(dirname "$0")/../.."

RUN_DOCKER=0
if [ "$#" -eq 0 ]; then
  :
elif [ "$#" -eq 1 ] && [ "$1" = "--docker" ]; then
  RUN_DOCKER=1
else
  echo "run.sh: unknown arguments '$*' (expected no args or --docker)" >&2
  exit 1
fi

trap 'if [ -n "${_SANDBOX_MCP_TOUR_SAVED:-}" ]; then source tours/sandbox-mcp/stop.sh; fi' EXIT
source tours/sandbox-mcp/start.sh > /dev/null

show() { echo "\$ $*"; eval "$@" 2>&1; echo; }
step() { echo "==== $*"; echo; }

step "Step 1: Bootstrap Benefits Navigator and inspect code+pkg://"
show 'uv run python tours/sandbox-mcp/tour_steps.py bootstrap "$TOUR_DIR"'

step "Step 2: Run the Benefits Navigator worker in Linux bwrap"
show 'uv run python tours/sandbox-mcp/tour_steps.py run-bwrap "$TOUR_DIR"'

if [ "$RUN_DOCKER" -eq 1 ]; then
  step "Step 3: Run the same worker in hardened Docker"
  show 'uv run python tours/sandbox-mcp/tour_steps.py run-docker "$TOUR_DIR"'
fi

step "Step 4: Call a brokered MCP service via BrokerGateway and mcp-call"
show 'uv run python tours/sandbox-mcp/tour_steps.py broker-mcp "$TOUR_DIR"'

step "Step 5: Demand-page plans through provcat-ro into /paged/<digest>"
show 'uv run python tours/sandbox-mcp/tour_steps.py provcat-ro "$TOUR_DIR"'

step "Step 6: Verify reverse lineage and rerun or sweep isolation"
show 'uv run python tours/sandbox-mcp/tour_steps.py lineage "$TOUR_DIR"'
