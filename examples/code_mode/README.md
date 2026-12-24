# Code Mode and RLM examples

These two runnable examples show `PydanticAIBackend` running `tool_mode="code"` inside a zero-credential `bwrap` or `sandbox-exec` sandbox with host `BrokerGateway` governance.

Both scripts read `profile.yaml`, which sets `execution.allow_code_mode: true` along with explicit turn and RLM budget limits.

## 1. Two-SQL-query composition

`sql_composition.py` runs a read-only SQL MCP server with 600 order rows. The sandbox Python script pulls all 600 rows inside sandbox RAM via `provrun_tools.mcp.call()`, filters them to the top 5 `us-east` customers, chains a second SQL query for those 5 IDs, and prints a 6-line summary.

```bash
uv run python examples/code_mode/sql_composition.py
```

## 2. RLM map-reduce over `/input`

`rlm_map_reduce.py` stages a multi-section document into `/input/documents.txt`. The sandbox script slices the document and calls `provrun_tools.llm.query_batch()` against host `BrokerGateway`'s `/llm/complete` route.

```bash
uv run python examples/code_mode/rlm_map_reduce.py
```

## 3. Inspect verified runs in `provui`

Pass `--workspace DIR` to both scripts to write `provcat.yaml`, `users.yaml`, `evidence.db`, and committed `run://` bundles into one directory.

```bash
uv run python examples/code_mode/sql_composition.py --workspace /tmp/mahacata-code-mode-ws
uv run python examples/code_mode/rlm_map_reduce.py --workspace /tmp/mahacata-code-mode-ws
PROVUI_SESSION_SECRET="dev-session-secret-change-me" uv run provu serve \
  --catalog /tmp/mahacata-code-mode-ws/provcat.yaml \
  --evidence-db /tmp/mahacata-code-mode-ws/evidence.db \
  --runs-root /tmp/mahacata-code-mode-ws/runs \
  --users /tmp/mahacata-code-mode-ws/users.yaml \
  --port 8765
```

Sign in as `operator` (`demo-ops-pass-123`) and open either run in `provui`. Tab 1 (**Overview**) shows the verified `runtime_inventory.json` summary, and Tab 2 (**Timeline & Payloads**) shows **Code Execution Turns** linked by `code_turn_id` to their `observed` SQL and `/llm/complete` calls.
