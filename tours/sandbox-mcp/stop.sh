# Stop the tour started by tours/sandbox-mcp/start.sh: delete the scratch
# folder and restore the shell variables it changed.
#   source tours/sandbox-mcp/stop.sh

_tour_stop() {
  local dir="${_SANDBOX_MCP_TOUR_DIR:-${TOUR_DIR:-/tmp/sandbox-mcp-tour}}"
  while [ "$dir" != "/" ] && [ "${dir%/}" != "$dir" ]; do
    dir="${dir%/}"
  done
  if [ -L "$dir" ] || [ ! -f "$dir/.sandbox-mcp-tour" ]; then
    echo "stop.sh: no tour in $dir" >&2
  else
    chmod -R u+w "$dir" 2>/dev/null || true
    rm -rf "$dir"
  fi
  unset _SANDBOX_MCP_TOUR_DIR
  if [ -n "${_SANDBOX_MCP_TOUR_SAVED:-}" ]; then
    eval "$_SANDBOX_MCP_TOUR_SAVED"
    unset _SANDBOX_MCP_TOUR_SAVED
  fi
}
_tour_stop
unset -f _tour_stop
