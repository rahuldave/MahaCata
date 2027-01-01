"""Runnable Code Mode HITL approval and clarification demo.

Runs a PydanticAI agent in ``tool_mode="code"`` inside a zero-credential Linux
``bwrap`` (or macOS ``sandbox-exec``) sandbox governed by
``examples/code_mode/profile_hitl.yaml``.

The demo exercises two durable human-in-the-loop pauses on the same execution:
1. A mid-script ``provrun_tools.human.ask()`` clarification form showing a
   ``<Table from="context.flagged_rows" />`` layout with ``ApprovalResponse``.
2. A policy-gated ``export_payouts`` MCP tool call (``read_only=False``,
   ``delivery_semantics="unsafe_to_retry"``) intercepted by ``BrokerGateway``
   under ``profile_hitl.yaml`` ``human_in_loop.approval_rules`` with
   ``forbid_self_approval: true`` and ``required_roles: ["compliance"]``.

Run offline (no API key needed):
    uv run python examples/code_mode/sql_hitl_approval.py
    uv run python examples/code_mode/sql_hitl_approval.py --workspace /tmp/mahacata-hitl-ws --pause-only
"""

from __future__ import annotations

import argparse
import asyncio
import http.server
import json
import sqlite3
import tempfile
import threading
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from provcat import Catalog, McpManifest, McpPolicyConfig, YamlConfig, write_mcp
from provevi import SqliteStore, compile_profile_policy, read_events, verify_run
from provrun import (
    AgentSpec,
    ApprovalResponse,
    EffectInterpreter,
    ExecutionHandle,
    LocalFileJournalBackend,
    LocalProcessOrchestrator,
    SqliteExecutionStore,
    run_agent,
)
from provrun.backends.pydantic_ai import PydanticAIBackend
from provrun.effects import use_effect_interpreter

__all__ = ["run_demo"]

_CLARIFICATION_UI_DOC = """## Flagged Payout Review

Confirm the high-value payouts below before submitting the export batch.

<Table from="context.flagged_rows" columns="payout_id,vendor,amount_usd,risk_flag" caption="Flagged payouts" />

<Field name="comment" label="Reviewer comment" multiline="true" />
<Confirm name="approved" label="Proceed to export batch?" approve-label="Approve batch" reject-label="Hold batch" />
"""


def _utc_now() -> str:
    """Return an ISO-8601 UTC timestamp."""
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _seed_payouts_db(db_path: Path) -> None:
    """Create a small SQLite table of pending vendor payouts including flagged rows."""
    conn = sqlite3.connect(db_path)
    try:
        conn.execute(
            "CREATE TABLE payouts ("
            "payout_id TEXT PRIMARY KEY, vendor TEXT, amount_usd REAL, risk_flag TEXT, exported INTEGER DEFAULT 0)"
        )
        rows = [
            ("PO-101", "Northwind Freight", 14250.00, "over_10k", 0),
            ("PO-102", "Cobalt Components", 18900.00, "new_bank_account", 0),
            ("PO-103", "Cedar Office Supply", 420.00, "none", 0),
            ("PO-104", "Summit Logistics", 22400.00, "over_20k", 0),
        ]
        conn.executemany("INSERT INTO payouts VALUES (?, ?, ?, ?, ?)", rows)
        conn.commit()
    finally:
        conn.close()


def _start_payouts_mcp_server(db_path: Path) -> tuple[http.server.ThreadingHTTPServer, int, list[dict[str, Any]]]:
    """Start a local MCP Streamable HTTP server exposing query_flagged and export_payouts."""
    export_calls: list[dict[str, Any]] = []
    lock = threading.Lock()

    class _Handler(http.server.BaseHTTPRequestHandler):
        """Serve JSON-RPC MCP tools/list and tools/call for the local payouts demo."""

        def log_message(self, format: str, *args: Any) -> None:
            """Silence default HTTP server logs."""
            return

        def do_POST(self) -> None:
            """Dispatch MCP tools/list and tools/call requests."""
            length = int(self.headers.get("Content-Length") or "0")
            req = json.loads(self.rfile.read(length).decode("utf-8"))
            method = req.get("method")
            if method == "tools/list":
                result: Any = {
                    "tools": [
                        {
                            "name": "query_flagged",
                            "description": "List flagged payouts exceeding review thresholds.",
                            "inputSchema": {"type": "object", "properties": {}},
                        },
                        {
                            "name": "export_payouts",
                            "description": "Export approved payouts to the settlement ledger (non-read-only).",
                            "inputSchema": {
                                "type": "object",
                                "properties": {
                                    "batch_id": {"type": "string"},
                                    "payout_ids": {"type": "array", "items": {"type": "string"}},
                                },
                                "required": ["batch_id", "payout_ids"],
                            },
                        },
                    ]
                }
            elif method == "tools/call":
                params = req.get("params") or {}
                tool_name = str(params.get("name") or "")
                tool_args = params.get("arguments") or {}
                if tool_name == "query_flagged":
                    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
                    try:
                        cur = conn.execute(
                            "SELECT payout_id, vendor, amount_usd, risk_flag "
                            "FROM payouts WHERE risk_flag != 'none' ORDER BY payout_id"
                        )
                        cols = [d[0] for d in (cur.description or [])]
                        rows = [dict(zip(cols, r, strict=False)) for r in cur.fetchall()]
                        result = {"rows": rows, "row_count": len(rows)}
                    finally:
                        conn.close()
                elif tool_name == "export_payouts":
                    batch_id = str(tool_args.get("batch_id") or "batch-default")
                    raw_ids = tool_args.get("payout_ids") or []
                    payout_ids = [str(p) for p in raw_ids if isinstance(p, str)]
                    with lock:
                        conn = sqlite3.connect(db_path)
                        try:
                            for pid in payout_ids:
                                conn.execute("UPDATE payouts SET exported = 1 WHERE payout_id = ?", (pid,))
                            conn.commit()
                        finally:
                            conn.close()
                        record = {"batch_id": batch_id, "payout_ids": payout_ids, "count": len(payout_ids)}
                        export_calls.append(record)
                    result = {"exported": True, **record}
                else:  # pragma: no cover - defensive demo guard
                    result = {"isError": True, "error": f"unknown tool {tool_name!r}"}
            else:  # pragma: no cover - defensive demo fallback
                result = {}
            body = json.dumps({"jsonrpc": "2.0", "id": req.get("id", 1), "result": result}).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    port = srv.server_address[1]
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv, port, export_calls


def _make_scripted_model() -> Any:
    """Return a deterministic PydanticAI FunctionModel driving the Code Mode HITL flow."""
    from pydantic_ai.messages import ModelMessage, ModelResponse, TextPart, ToolCallPart
    from pydantic_ai.models.function import AgentInfo, FunctionModel

    schema_json = json.dumps(ApprovalResponse.model_json_schema(), sort_keys=True)
    ui_doc_lit = json.dumps(_CLARIFICATION_UI_DOC)

    script = (
        "import json\n"
        "from pathlib import Path\n"
        "from provrun_tools import human, mcp\n"
        "flagged = mcp.call('payouts', 'query_flagged', {})\n"
        "rows = flagged['rows']\n"
        "scratch_note = Path('/scratch/turns/flagged_summary.json')\n"
        "scratch_note.parent.mkdir(parents=True, exist_ok=True)\n"
        "scratch_note.write_text(json.dumps({'row_count': len(rows)}, sort_keys=True), encoding='utf-8')\n"
        f"approval_schema = json.loads({schema_json!r})\n"
        f"clarification_ui = {ui_doc_lit}\n"
        "decision = human.ask(\n"
        "    'Review flagged payouts before submitting the export batch.',\n"
        "    schema=approval_schema,\n"
        "    ui_doc=clarification_ui,\n"
        "    kind='clarification',\n"
        "    wait_key='flagged-payout-clarification',\n"
        "    context={'flagged_rows': rows},\n"
        "    required_roles=['compliance'],\n"
        "    forbid_self_approval=True,\n"
        ")\n"
        "if not decision.get('approved'):\n"
        "    print('Export held by reviewer:', decision.get('comment') or 'no comment')\n"
        "else:\n"
        "    ids = [r['payout_id'] for r in rows]\n"
        "    exported = mcp.call('payouts', 'export_payouts', {'batch_id': 'batch-2026-q4', 'payout_ids': ids})\n"
        "    comment = decision.get('comment')\n"
        "    print(f\"Exported {exported['count']} payouts in {exported['batch_id']} (comment: {comment})\")\n"
    )

    def _fn(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        """Issue run_code once and summarize the final tool output once resumed."""
        del info
        has_tool_return = False
        last_tool_out = ""
        for msg in reversed(messages):
            for part in getattr(msg, "parts", ()):
                if getattr(part, "part_kind", None) == "tool-return":
                    has_tool_return = True
                    last_tool_out = str(getattr(part, "content", ""))
                    break
            if has_tool_return:
                break
        if not has_tool_return:
            return ModelResponse(
                parts=[ToolCallPart("run_code", {"code": script, "lang": "python"}, tool_call_id="call_hitl_code_1")]
            )
        return ModelResponse(parts=[TextPart(f"Completed HITL payout workflow:\n{last_tool_out}")])

    return FunctionModel(_fn)


def _ensure_hitl_workspace(workspace: Path) -> tuple[Catalog, SqliteStore, SqliteExecutionStore, Path]:
    """Create or open a provui-ready workspace with catalog, evidence.db, executions.db, and two users."""
    import yaml

    from provui.auth import UserRecord, hash_password, save_users_file
    from provui.identity import Principal

    workspace.mkdir(parents=True, exist_ok=True)
    cfg_path = workspace / "provcat.yaml"
    existing: dict[str, Any] = {}
    if cfg_path.is_file():
        loaded = yaml.safe_load(cfg_path.read_text(encoding="utf-8"))
        if isinstance(loaded, dict):
            existing = loaded
    stores = dict(existing.get("stores") or {})
    stores.setdefault("local", {"driver": "file", "root": str(workspace / "store")})
    schemes = dict(existing.get("schemes") or {})
    default_schemes = {
        "mcp": {
            "parts": ["org", "domain", "env", "name"],
            "rest": "path",
            "target": "local:///mcps/{org}/{domain}/{env}/{name}/{path}",
        },
        "run": {
            "parts": ["org", "domain", "env"],
            "rest": "path",
            "target": "local:///runs/{org}/{domain}/{env}/{path}",
        },
    }
    for name, spec in default_schemes.items():
        schemes.setdefault(name, spec)
    existing["stores"] = stores
    existing["schemes"] = schemes
    cfg_path.write_text(yaml.safe_dump(existing, sort_keys=False), encoding="utf-8")

    users_file = workspace / "users.yaml"
    if not users_file.is_file():
        save_users_file(
            users_file,
            {
                "operator": UserRecord(
                    principal=Principal(
                        id="operator",
                        actor="operator@acme.example",
                        display_name="Payouts Operator",
                        org="acme",
                        roles=("researcher", "systems"),
                    ),
                    password_hash=hash_password("demo-ops-pass-123"),
                ),
                "reviewer": UserRecord(
                    principal=Principal(
                        id="reviewer",
                        actor="reviewer@acme.example",
                        display_name="Compliance Reviewer",
                        org="acme",
                        roles=("compliance",),
                    ),
                    password_hash=hash_password("demo-review-pass-123"),
                ),
            },
        )
    cat = Catalog.open(YamlConfig(cfg_path, writable=True))
    ev_store = SqliteStore(workspace / "evidence.db", create=True)
    exec_store = SqliteExecutionStore(workspace / "executions.db")
    return cat, ev_store, exec_store, workspace / "runs"


def run_demo(
    work_dir: Path | None = None,
    *,
    workspace: Path | None = None,
    auto_approve: bool = True,
    approve_clarification: bool = True,
    reviewer_actor: str = "reviewer@acme.example",
) -> dict[str, Any]:
    """Run the Code Mode HITL approval demo across pause/approve/resume attempts."""
    import yaml

    profile_doc = yaml.safe_load((Path(__file__).parent / "profile_hitl.yaml").read_text(encoding="utf-8"))
    policy = compile_profile_policy(profile_doc)

    target_dir = workspace if workspace is not None else work_dir
    tmp_ctx = tempfile.TemporaryDirectory(prefix="mahacata-sql-hitl-") if target_dir is None else None
    root = Path(tmp_ctx.name) if tmp_ctx is not None else target_dir
    assert root is not None
    root.mkdir(parents=True, exist_ok=True)
    try:
        db_path = root / "payouts.db"
        if db_path.is_symlink():
            raise RuntimeError(f"refusing to follow symlink for payouts DB: {db_path}")
        if db_path.exists():
            db_path.unlink()
        _seed_payouts_db(db_path)
        srv, port, export_calls = _start_payouts_mcp_server(db_path)
        try:
            ev_store: SqliteStore | None = None
            bundle_scheme: str | None = None
            if workspace is not None:
                cat, ev_store, exec_store, runs_root = _ensure_hitl_workspace(workspace)
                bundle_scheme = "run"
            else:
                cfg = {
                    "stores": {"local": {"driver": "file", "root": str(root / "store")}},
                    "schemes": {
                        "mcp": {
                            "parts": ["org", "domain", "env", "name"],
                            "rest": "path",
                            "target": "local:///mcps/{org}/{domain}/{env}/{name}/{path}",
                        },
                        "run": {
                            "parts": ["org", "domain", "env"],
                            "rest": "path",
                            "target": "local:///runs/{org}/{domain}/{env}/{path}",
                        },
                    },
                }
                cfg_path = root / "catalog.yaml"
                cfg_path.write_text(yaml.safe_dump(cfg), encoding="utf-8")
                cat = Catalog.open(str(cfg_path))
                ev_store = SqliteStore(root / "evidence.db", create=True)
                exec_store = SqliteExecutionStore(root / "executions.db")
                runs_root = root / "runs"
                bundle_scheme = "run"

            write_mcp(
                cat,
                "mcp://acme/finance/dev/payouts",
                McpManifest(
                    name="payouts",
                    kind="external_mcp",
                    url=f"http://127.0.0.1:{port}/mcp",
                    policy=McpPolicyConfig(
                        read_only=False,
                        allowed_tools=("query_flagged", "export_payouts"),
                        max_response_bytes=524_288,
                        delivery_semantics="unsafe_to_retry",
                    ),
                ),
            )

            exec_id = f"exec-cm-hitl-{uuid.uuid4().hex[:8]}"
            exec_store.upsert(
                ExecutionHandle(
                    execution_id=exec_id,
                    kind="single_run",
                    orchestrator_name="local_process",
                    topology="in_process",
                    status="queued",
                    requested_by="operator@acme.example",
                    metadata={
                        "org": "acme",
                        "surface": "cli",
                        "example": "sql_hitl_approval",
                    },
                )
            )
            blob_root = root / "blobs"
            blob_root.mkdir(parents=True, exist_ok=True)
            blob_root.chmod(0o700)
            journal = LocalFileJournalBackend(root / "journal")
            orch = LocalProcessOrchestrator(exec_store, work_dir=root / "orch", journal=journal)

            agent = AgentSpec(
                name="sql-hitl-payouts",
                backend="pydantic-ai",
                model="scripted-hitl-demo",
                prompt="Inspect flagged payouts, confirm with a compliance reviewer, and export approved payouts.",
                mcp_servers=["mcp://acme/finance/dev/payouts"],
                tool_mode="code",
            )

            attempt_summaries: list[dict[str, Any]] = []
            resolved_waits: list[dict[str, Any]] = []
            max_attempts = 1 if not auto_approve else 4

            for attempt_num in range(1, max_attempts + 1):
                attempt_id = f"{exec_id}-att-{attempt_num}"
                lease = exec_store.acquire_lease(
                    exec_id,
                    worker_node_id="local-demo",
                    attempt_id=attempt_id,
                    lease_seconds=120.0,
                )
                exec_store.transition_status(exec_id, "running", fencing_epoch=lease.fencing_epoch)
                interp = EffectInterpreter(
                    execution_id=exec_id,
                    attempt_id=attempt_id,
                    fencing_epoch=lease.fencing_epoch,
                    store=exec_store,
                    blob_root=blob_root,
                    mode="live" if attempt_num == 1 else "recovery",
                    journal=journal,
                )
                with use_effect_interpreter(interp):
                    outcome = asyncio.run(
                        run_agent(
                            agent,
                            catalog=cat,
                            org="acme",
                            domain="finance",
                            env="dev",
                            actor="operator@acme.example",
                            runs_root=runs_root,
                            store=ev_store,
                            bundle_scheme=bundle_scheme,
                            profile=policy,
                            execution_id=exec_id,
                            attempt_index=attempt_num,
                            allow_http_loopback=True,
                            backend=PydanticAIBackend(model=_make_scripted_model(), effect_interpreter=interp),
                        )
                    )
                v = verify_run(outcome.folder, catalog=cat, require_bundle=True)
                evs = read_events(outcome.folder / "evidence")
                attempt_summaries.append(
                    {
                        "attempt_index": attempt_num,
                        "run_id": outcome.run_id,
                        "status": outcome.status,
                        "verified": v.ok,
                        "pinned_bundle": v.pinned,
                        "event_types": [e.type for e in evs],
                    }
                )
                if outcome.status == "paused":
                    active_waits = exec_store.list_waits(execution_id=exec_id, status="active")
                    assert active_waits, "paused attempt must leave an active wait row"
                    active_w = active_waits[0]
                    exec_store.park_execution(
                        exec_id,
                        active_wait_id=active_w.wait_id,
                        run_ids=[outcome.run_id],
                        fencing_epoch=lease.fencing_epoch,
                    )
                    if not auto_approve:
                        break
                    approved_flag = approve_clarification if active_w.kind != "approval" else True
                    res_status = (
                        ("approved" if approved_flag else "rejected") if active_w.kind == "approval" else "answered"
                    )
                    resolved, did_resolve, _seq = exec_store.resolve_wait(
                        active_w.wait_id,
                        status=res_status,
                        decision=res_status,
                        response_json=json.dumps(
                            {
                                "approved": approved_flag,
                                "comment": (
                                    f"Approved {active_w.wait_key} in demo"
                                    if approved_flag
                                    else f"Held {active_w.wait_key} in demo"
                                ),
                            },
                            sort_keys=True,
                        ),
                        resolved_by_principal_id="reviewer",
                        resolved_by_actor=reviewer_actor,
                        grant_id=(
                            f"grant-{uuid.uuid4().hex[:12]}" if active_w.kind == "approval" and approved_flag else None
                        ),
                    )
                    assert did_resolve and resolved is not None, f"failed to resolve wait {active_w.wait_id}"
                    resolved_waits.append(
                        {
                            "wait_id": resolved.wait_id,
                            "wait_key": resolved.wait_key,
                            "kind": resolved.kind,
                            "status": resolved.status,
                            "resolved_by_actor": resolved.resolved_by_actor,
                        }
                    )
                    asyncio.run(orch.resume(exec_id))
                    continue

                exec_store.attach_run_id(exec_id, outcome.run_id)
                exec_store.transition_status(
                    exec_id,
                    "completed" if outcome.status == "completed" else "failed",
                    fencing_epoch=lease.fencing_epoch,
                )
                break

            final_folder = runs_root / attempt_summaries[-1]["run_id"]
            response_file = final_folder / "output" / "response.txt"
            final_text = response_file.read_text(encoding="utf-8").strip() if response_file.is_file() else ""
            checkpoints = exec_store.list_checkpoints(exec_id)
            summary: dict[str, Any] = {
                "execution_id": exec_id,
                "final_status": attempt_summaries[-1]["status"],
                "attempts": attempt_summaries,
                "resolved_waits": resolved_waits,
                "active_waits": [w.wait_id for w in exec_store.list_waits(execution_id=exec_id, status="active")],
                "checkpoints_count": len(checkpoints),
                "export_calls_count": len(export_calls),
                "export_calls": export_calls,
                "response": final_text,
            }
            if workspace is not None:
                summary["workspace"] = str(workspace)
            return summary
        finally:
            srv.shutdown()
            srv.server_close()
    finally:
        if tmp_ctx is not None:  # pragma: no cover - default temp dir cleanup
            tmp_ctx.cleanup()


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse CLI arguments for the Code Mode HITL approval demo."""
    parser = argparse.ArgumentParser(description="Run the offline Code Mode HITL approval and clarification demo.")
    parser.add_argument(
        "--workspace",
        type=Path,
        default=None,
        help="Persistent directory seeded with provcat.yaml, evidence.db, executions.db, users.yaml, and bundles.",
    )
    parser.add_argument(
        "--pause-only",
        action="store_true",
        help="Stop after parking on the first wait so you can approve in provui /waits or provr waits answer.",
    )
    return parser.parse_args(argv)


if __name__ == "__main__":  # pragma: no cover
    args = _parse_args()
    print(json.dumps(run_demo(workspace=args.workspace, auto_approve=not args.pause_only), indent=2))
