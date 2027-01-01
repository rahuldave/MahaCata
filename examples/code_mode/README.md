# Code Mode and RLM examples

These three runnable examples show `PydanticAIBackend` running `tool_mode="code"` inside a zero-credential `bwrap` or `sandbox-exec` sandbox with host `BrokerGateway` governance.

`sql_composition.py` and `rlm_map_reduce.py` read `profile.yaml`, which sets `execution.allow_code_mode: true` along with explicit turn and RLM budget limits. `sql_hitl_approval.py` reads `profile_hitl.yaml`, which adds `human_in_loop` with `forbid_self_approval: true` and an approval rule for `export_payouts`.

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

## 3. HITL clarification and policy approval

`sql_hitl_approval.py` runs a local SQLite MCP server for payouts under `profile_hitl.yaml`. The server exposes `query_flagged` to read flagged rows and `export_payouts` to write ledger updates, with server policy `read_only: false` and `delivery_semantics: unsafe_to_retry`. Inside one sandboxed Code Mode script, the worker pauses first on a `provrun_tools.human.ask()` clarification form that shows the flagged payouts table (`ui_doc` and `ApprovalResponse`). It then pauses on the `approve-payout-export` policy approval gate in host `BrokerGateway` before it runs `export_payouts` once. Every attempt seals and verifies its own committed `run://` bundle.

```bash
uv run python examples/code_mode/sql_hitl_approval.py
```

Pass `--pause-only` with `--workspace DIR` to stop at the first active wait and resolve it in `provui /waits` or `provr waits answer`:

```bash
uv run python examples/code_mode/sql_hitl_approval.py --workspace /tmp/mahacata-code-mode-hitl --pause-only
```

## 4. Inspect verified runs in `provui`

Pass `--workspace DIR` to any script to write `provcat.yaml`, `users.yaml`, `evidence.db`, and committed `run://` bundles into one directory. Run `sql_hitl_approval.py` first on a shared workspace so it creates `executions.db` and writes both `operator` and `reviewer` into `users.yaml`. The other two scripts write only `operator` when they create a new `users.yaml`.

```bash
uv run python examples/code_mode/sql_hitl_approval.py --workspace /tmp/mahacata-code-mode-ws
uv run python examples/code_mode/sql_composition.py --workspace /tmp/mahacata-code-mode-ws
uv run python examples/code_mode/rlm_map_reduce.py --workspace /tmp/mahacata-code-mode-ws
PROVUI_SESSION_SECRET="dev-session-secret-change-me" uv run provu serve \
  --catalog /tmp/mahacata-code-mode-ws/provcat.yaml \
  --evidence-db /tmp/mahacata-code-mode-ws/evidence.db \
  --executions-db /tmp/mahacata-code-mode-ws/executions.db \
  --runs-root /tmp/mahacata-code-mode-ws/runs \
  --users /tmp/mahacata-code-mode-ws/users.yaml \
  --port 8765
```

Sign in as `operator` (`demo-ops-pass-123`) or `reviewer` (`demo-review-pass-123`, for `sql_hitl_approval.py` waits) and open a run in `provui`. Tab 1 (**Overview**) shows the verified `runtime_inventory.json` summary, and Tab 2 (**Timeline & Payloads**) shows **Code Execution Turns** linked by `code_turn_id` to their `observed` SQL and `/llm/complete` calls. **Approvals & Forms** (`/waits`) lists active and resolved waits.
