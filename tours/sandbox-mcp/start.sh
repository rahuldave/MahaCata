# Start the sandbox, Broker Gateway MCP, and provcat-ro tour in this shell.
# Run from the top folder of the repository:
#   source tours/sandbox-mcp/start.sh
# tours/sandbox-mcp/stop.sh deletes the scratch folder and restores variables.

_tour_start() {
  local dir="${TOUR_DIR:-/tmp/sandbox-mcp-tour}"
  while [ "$dir" != "/" ] && [ "${dir%/}" != "$dir" ]; do
    dir="${dir%/}"
  done
  case "$dir" in
    /*) ;;
    *) dir="$PWD/$dir" ;;
  esac
  if [ -n "${_SANDBOX_MCP_TOUR_SAVED:-}" ]; then
    echo "start.sh: a tour already runs in this shell; run 'source tours/sandbox-mcp/stop.sh' first" >&2
    return 1
  fi
  if { [ -e "$dir" ] || [ -L "$dir" ]; } && { [ -L "$dir" ] || [ ! -f "$dir/.sandbox-mcp-tour" ]; }; then
    echo "start.sh: $dir exists and is not a tour folder; set TOUR_DIR to a new folder" >&2
    return 1
  fi
  if [ -f "$dir/.sandbox-mcp-tour" ]; then
    echo "start.sh: a tour is already in $dir; run 'source tours/sandbox-mcp/stop.sh' first" >&2
    return 1
  fi

  local extra_vars
  extra_vars="$(env | grep -Eo '^(PROVCAT|PROVRUN|OTEL|LOGFIRE|MLFLOW)_[A-Za-z0-9_]*=' | tr -d = | grep -Ev '^(PROVCAT_CONFIG|PROVCAT_CACHE|PROVRUN_RUNS|TOUR_DIR)$' || true)"

  local saved="" name
  while IFS= read -r name; do
    [ -n "$name" ] || continue
    if printenv "$name" > /dev/null 2>&1; then
      saved="$saved$(printf 'export %s=%q;' "$name" "$(printenv "$name")")"
    elif eval "[ -n \"\${$name+x}\" ]"; then
      saved="$saved$(printf 'unset %s; %s=%q;' "$name" "$name" "$(eval "printf '%s' \"\$$name\"")")"
    else
      saved="${saved}unset $name;"
    fi
  done <<EOF
PROVCAT_CONFIG
PROVCAT_CACHE
PROVRUN_RUNS
TOUR_DIR
$extra_vars
EOF

  _SANDBOX_MCP_TOUR_SAVED="$saved"
  _SANDBOX_MCP_TOUR_DIR="$dir"
  _sandbox_mcp_tour_mine=1

  while IFS= read -r name; do
    [ -n "$name" ] || continue
    unset "$name"
  done <<EOF
$extra_vars
EOF

  mkdir -p "$dir" && touch "$dir/.sandbox-mcp-tour" || return 1
  export TOUR_DIR="$dir"
  export PROVCAT_CONFIG="$TOUR_DIR/ws/provcat.yaml"
  export PROVCAT_CACHE="$TOUR_DIR/ws/cache"
  export PROVRUN_RUNS="$TOUR_DIR/ws/runs"
  echo "Tour ready in $TOUR_DIR"
}

_sandbox_mcp_tour_src=""
if [ -n "${BASH_VERSION:-}" ]; then
  _sandbox_mcp_tour_src="${BASH_SOURCE[0]}"
elif [ -n "${ZSH_VERSION:-}" ]; then
  eval '_sandbox_mcp_tour_src="${(%):-%x}"'
fi
_sandbox_mcp_tour_here="$(cd "$(dirname "${_sandbox_mcp_tour_src:-tours/sandbox-mcp/start.sh}")" && pwd)"
unset _sandbox_mcp_tour_src

_sandbox_mcp_tour_mine=0
_tour_rc=0
_tour_start || _tour_rc=$?
unset -f _tour_start
if [ "$_tour_rc" -ne 0 ] && [ "$_sandbox_mcp_tour_mine" -eq 1 ]; then
  source "$_sandbox_mcp_tour_here/stop.sh" > /dev/null 2>&1 || true
fi
unset _sandbox_mcp_tour_mine _sandbox_mcp_tour_here
eval "unset _tour_rc; return $_tour_rc 2> /dev/null || exit $_tour_rc"
