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
