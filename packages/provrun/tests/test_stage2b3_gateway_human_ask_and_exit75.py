"""Focused tests for PR 2B-3: BrokerGateway 202 interception, /human/ask, mcp-call/provrun_tools, and exit-75 pause."""

from __future__ import annotations

import asyncio
import io
import json
import os
import stat
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch

import provcat
import pytest
from provcat.mcp import McpManifest, McpPolicyConfig
from provevi.profiles import compile_profile_policy

import provrun
from provrun import (
    EXIT_CODE_PAUSED,
    WORKER_PAUSE_EVENT_KINDS,
    BrokerGateway,
    BrokerGatewayServer,
    BuiltinMcpHandler,
    CodeSandboxSession,
    EffectInterpreter,
    LocalFileJournalBackend,
    McpGatewayError,
    ProvcatResolver,
    ProvrunError,
    ResourceBroker,
    RunContext,
    RunPausedSignal,
    RunSettingError,
    SqliteExecutionStore,
    TraceImporter,
    WorkerRequest,
    mcp_call_main,
    read_events,
    run_container_worker,
    run_sandboxed_worker,
    stage_tools_root,
    use_effect_interpreter,
    verify_host_pause_exit,
    write_worker_resume_files,
)
from provrun.code_pkg import CodeManifest, CodeSource, ContainerRuntime
from provrun.durability_store import WaitRecord
from provrun.mcp_cli import broker_http_request
from provrun.orchestrator import ExecutionHandle
from provrun.sandbox_uv import SandboxProbeResult
from provrun.spec import RunSpec


class _EchoMcpHandler(BuiltinMcpHandler):
    """Simple built-in MCP handler counting tool executions for HITL interception tests."""

    def __init__(self, *, fail_on_call: bool = False) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.fail_on_call = fail_on_call

    def list_tools(self, session: Any, manifest: McpManifest) -> list[dict[str, Any]]:
        """Expose export_payouts and read_balance tools."""
        del session, manifest
        return [
            {
                "name": "export_payouts",
                "description": "Export payout batch",
                "inputSchema": {"type": "object", "properties": {"batch": {"type": "string"}}},
            },
            {
                "name": "read_balance",
                "description": "Read balance",
                "inputSchema": {"type": "object", "properties": {"acct": {"type": "string"}}},
            },
        ]

    def call_tool(
        self, session: Any, manifest: McpManifest, tool_name: str, arguments: dict[str, Any]
    ) -> dict[str, Any]:
        """Record call arguments and either return a result or raise McpGatewayError."""
        del session, manifest
        self.calls.append((tool_name, dict(arguments)))
        if self.fail_on_call:
            raise McpGatewayError("upstream timeout", status_code=502, rpc_code=-32002)
        return {"tool": tool_name, "args": dict(arguments), "count": len(self.calls)}


def _make_store_and_exec(
    tmp_path: Path,
    exec_id: str = "exec-2b3-1",
    *,
    attempt_id: str = "att-1",
) -> tuple[SqliteExecutionStore, int]:
    """Create a SqliteExecutionStore with one running execution and active lease."""
    store = SqliteExecutionStore(tmp_path / "executions.db")
    store.upsert(
        ExecutionHandle(
            execution_id=exec_id,
            kind="single_run",
            orchestrator_name="local_process",
            topology="in_process",
            status="running",
            run_ids=(),
            requested_by="alice",
            event_log_path=str(tmp_path / f"{exec_id}.ndjson"),
            started_at="2026-01-01T00:00:00.000000Z",
        )
    )
    lease = store.acquire_lease(exec_id, attempt_id=attempt_id, worker_node_id="node-1")
    return store, lease.fencing_epoch


def _make_ctx(tmp_path: Path, *, policy: Any, actor: str = "alice", allow: list[str] | None = None) -> RunContext:
    """Open a minimal RunContext wired with a ResourceBroker carrying ``policy``."""
    runs_root = tmp_path / "runs"
    broker = ResourceBroker(allow=allow if allow is not None else ["mcp://acme/fin/dev/"], profile=policy)
    return RunContext.open(
        org="acme",
        domain="fin",
        env="dev",
        actor=actor,
        runs_root=runs_root,
        broker=broker,
        resolver=ProvcatResolver(None),
    )


def _make_mcp_manifest(
    name: str = "sql-write",
    *,
    read_only: bool = False,
    delivery_semantics: str | None = "unsafe_to_retry",
) -> McpManifest:
    """Build a built-in McpManifest for BrokerGateway HITL tests."""
    return McpManifest(
        name=name,
        kind="builtin_mcp",
        builtin="echo_mcp",
        description="Test SQL write server",
        policy=McpPolicyConfig(
            read_only=read_only,
            allowed_tools=("export_payouts", "read_balance"),
            delivery_semantics=delivery_semantics,
        ),
    )


def test_broker_gateway_tool_202_interception_atomic_grant_and_l4_gate(tmp_path: Path) -> None:
    """Verifies pre-tool HITL 202 interception, single-use atomic grant_consumed, L4 gate, and zero eager pydantic."""
    # Importing provrun and provrun.mcp_gateway must not eagerly import pydantic/logfire.
    probe = subprocess.run(
        [
            sys.executable,
            "-c",
            "import sys, provrun, provrun.mcp_gateway, provrun.worker_protocol; "
            "assert 'pydantic' not in sys.modules and 'logfire' not in sys.modules",
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    assert probe.returncode == 0, probe.stderr
    assert EXIT_CODE_PAUSED == 75
    assert WORKER_PAUSE_EVENT_KINDS == ("checkpoint", "paused")

    policy = compile_profile_policy(
        {
            "access": {"allowed_mcp_servers": ["mcp://acme/fin/dev/sql-write"], "db_read_only": False},
            "human_in_loop": {
                "enabled": True,
                "default_deadline_seconds": 3600,
                "forbid_self_approval": True,
                "approval_rules": [
                    {
                        "id": "write-sql-export",
                        "mcp_server": "mcp://acme/*/dev/sql-write",
                        "tools": ["export_*"],
                        "required_roles": ["compliance", "systems"],
                        "forbid_self_approval": True,
                        "deadline_seconds": 1800,
                    }
                ],
            },
        }
    )
    store, epoch = _make_store_and_exec(tmp_path, exec_id="exec-gw-202")
    journal = LocalFileJournalBackend(tmp_path / "journal")
    handler = _EchoMcpHandler()
    gw = BrokerGateway(builtin_handlers={"echo_mcp": handler})
    ctx = _make_ctx(tmp_path, policy=policy, actor="alice")
    srv_uri = "mcp://acme/fin/dev/sql-write"
    manifest = _make_mcp_manifest("sql-write", read_only=False, delivery_semantics="unsafe_to_retry")
    try:
        # 1. Missing ExecutionStore fails closed (never silently bypasses approval gate!).
        no_store_sess = gw.register_session("exec-no-store", ctx, ctx.broker, {srv_uri: manifest})
        st_ns, resp_ns = gw.handle_jsonrpc(
            no_store_sess,
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {"name": "export_payouts", "arguments": {"batch": "B1"}, "_meta": {"server": srv_uri}},
            },
        )
        assert st_ns == 403 and "no ExecutionStore" in resp_ns["error"]["message"]
        assert handler.calls == []

        # 2. Attached ExecutionStore: non-matching tool executes normally, matching tool returns HTTP 202!
        session = gw.register_session(
            "exec-gw-202",
            ctx,
            ctx.broker,
            {srv_uri: manifest},
            execution_store=store,
            attempt_id="att-1",
            fencing_epoch=epoch,
            journal=journal,
            requested_by_principal_id="user:alice",
            requested_by_actor="alice",
        )
        st_ok, resp_ok = gw.handle_jsonrpc(
            session,
            {
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {"name": "read_balance", "arguments": {"acct": "A1"}, "_meta": {"server": srv_uri}},
            },
        )
        assert st_ok == 200 and resp_ok["result"]["tool"] == "read_balance" and len(handler.calls) == 1

        rpc_export = {
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {"name": "export_payouts", "arguments": {"batch": "B1"}, "_meta": {"server": srv_uri}},
        }
        st_202, resp_202 = gw.handle_jsonrpc(session, rpc_export)
        assert st_202 == 202 and resp_202["status"] == "waiting_human" and resp_202["kind"] == "approval"
        assert resp_202["policy_rule"] == "write-sql-export"
        assert resp_202["wait_key"] == f"policy:{resp_202['effect_key']}"
        assert len(handler.calls) == 1  # Upstream NOT called!

        # Planned effect row and active wait row exist in SQLite and journal outbox flushed!
        eff_key = resp_202["effect_key"]
        eff = store.get_effect(eff_key)
        assert eff is not None and eff.status == "planned" and eff.semantics == "unsafe_to_retry"
        assert eff.grant_consumed is False
        wait = store.get_wait_by_key("exec-gw-202", f"policy:{eff_key}")
        assert wait is not None and wait.status == "active" and wait.forbid_self_approval is True
        assert json.loads(wait.required_roles_json) == ["compliance", "systems"]
        assert any(r.event_type == "wait_opened" for r in journal.read_since("exec-gw-202"))

        # Repeating while active returns the SAME 202 wait without calling upstream or opening a second wait!
        st_again, resp_again = gw.handle_jsonrpc(session, rpc_export)
        assert st_again == 202 and resp_again["wait_id"] == wait.wait_id and len(handler.calls) == 1

        # 3. Self-approval is rejected even if someone wrote an approved row directly in SQLite!
        store_sa, ep_sa = _make_store_and_exec(tmp_path / "sa", exec_id="exec-sa-1")
        sess_sa = gw.register_session(
            "exec-sa-1",
            ctx,
            ctx.broker,
            {srv_uri: manifest},
            execution_store=store_sa,
            attempt_id="att-1",
            fencing_epoch=ep_sa,
            requested_by_principal_id="user:alice",
            requested_by_actor="alice",
        )
        st_sa1, r_sa1 = gw.handle_jsonrpc(sess_sa, rpc_export)
        assert st_sa1 == 202
        store_sa.resolve_wait(
            r_sa1["wait_id"],
            status="approved",
            decision="approved",
            response_json=json.dumps({"approved": True, "comment": "self", "conditions": []}),
            resolved_by_principal_id="user:alice",
            resolved_by_actor="alice",
            grant_id="grant-self",
        )
        st_sa2, r_sa2 = gw.handle_jsonrpc(sess_sa, rpc_export)
        assert st_sa2 == 403 and "self-approved" in r_sa2["error"]["message"]
        assert len(handler.calls) == 1

        # 4. Resolve wait legitimately by reviewer bob -> upstream executes ONCE and consumes grant atomically!
        store.resolve_wait(
            wait.wait_id,
            status="approved",
            decision="approved",
            response_json=json.dumps({"approved": True, "comment": "verified", "conditions": []}),
            resolved_by_principal_id="user:bob",
            resolved_by_actor="bob",
            grant_id="grant-bob-1",
        )
        st_exec, resp_exec = gw.handle_jsonrpc(session, rpc_export)
        assert st_exec == 200 and resp_exec["result"]["tool"] == "export_payouts"
        assert len(handler.calls) == 2
        eff_done = store.get_effect(eff_key)
        assert eff_done is not None and eff_done.status == "completed"
        assert eff_done.grant_id == "grant-bob-1" and eff_done.grant_consumed is True

        # Replaying the same call with an already-consumed grant FAILS CLOSED (single-use grant)!
        st_replay, resp_replay = gw.handle_jsonrpc(session, rpc_export)
        assert st_replay == 403 and "already consumed" in resp_replay["error"]["message"]
        assert len(handler.calls) == 2

        # 5. Rejected approval wait denies upstream and emits human_approval_denied!
        rpc_b2 = {
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": {"name": "export_payouts", "arguments": {"batch": "B2"}, "_meta": {"server": srv_uri}},
        }
        st_b2, r_b2 = gw.handle_jsonrpc(session, rpc_b2)
        assert st_b2 == 202
        store.resolve_wait(
            r_b2["wait_id"],
            status="rejected",
            decision="rejected",
            response_json=json.dumps({"approved": False, "comment": "too big", "conditions": []}),
            resolved_by_principal_id="user:bob",
            resolved_by_actor="bob",
        )
        st_rej, r_rej = gw.handle_jsonrpc(session, rpc_b2)
        assert st_rej == 403 and "status 'rejected'" in r_rej["error"]["message"]
        assert len(handler.calls) == 2

        # 6. Upstream failure on an approved unsafe_to_retry tool marks effect ambiguous!
        fail_handler = _EchoMcpHandler(fail_on_call=True)
        gw_fail = BrokerGateway(builtin_handlers={"echo_mcp": fail_handler})
        store_f, ep_f = _make_store_and_exec(tmp_path / "fail_up", exec_id="exec-up-fail")
        sess_f = gw_fail.register_session(
            "exec-up-fail",
            ctx,
            ctx.broker,
            {srv_uri: manifest},
            execution_store=store_f,
            attempt_id="att-1",
            fencing_epoch=ep_f,
            requested_by_principal_id="user:alice",
            requested_by_actor="alice",
        )
        st_f1, r_f1 = gw_fail.handle_jsonrpc(sess_f, rpc_export)
        assert st_f1 == 202
        store_f.resolve_wait(
            r_f1["wait_id"],
            status="approved",
            decision="approved",
            response_json=json.dumps({"approved": True, "comment": "go", "conditions": []}),
            resolved_by_principal_id="user:bob",
            resolved_by_actor="bob",
            grant_id="grant-fail-1",
        )
        st_f2, r_f2 = gw_fail.handle_jsonrpc(sess_f, rpc_export)
        assert st_f2 == 502 and "upstream timeout" in r_f2["error"]["message"]
        eff_amb = store_f.get_effect(r_f1["effect_key"])
        assert eff_amb is not None and eff_amb.status == "ambiguous" and eff_amb.grant_consumed is True

        # 7. L4_APPROVED_HIGH_IMPACT_ACTION gates mutating MCP calls even without explicit approval_rules!
        l4_policy = compile_profile_policy(
            {
                "access": {"allowed_mcp_servers": ["mcp://acme/fin/dev/sql-write"], "db_read_only": False},
                "authority": {"default_level": "L4_APPROVED_HIGH_IMPACT_ACTION"},
            }
        )
        assert l4_policy.authority_default_level == "L4_APPROVED_HIGH_IMPACT_ACTION"
        ctx_l4 = _make_ctx(tmp_path / "l4", policy=l4_policy, actor="alice")
        try:
            store_l4, ep_l4 = _make_store_and_exec(tmp_path / "l4_db", exec_id="exec-l4-1")
            sess_l4 = gw.register_session(
                "exec-l4-1",
                ctx_l4,
                ctx_l4.broker,
                {srv_uri: manifest},
                execution_store=store_l4,
                attempt_id="att-1",
                fencing_epoch=ep_l4,
            )
            st_l4, r_l4 = gw.handle_jsonrpc(sess_l4, rpc_export)
            assert st_l4 == 202 and r_l4["policy_rule"] == "L4_APPROVED_HIGH_IMPACT_ACTION"
        finally:
            ctx_l4.finish(None, status="completed")

        # 8. Conflicting rules with disjoint required_roles fail closed with 403!
        disjoint_policy = compile_profile_policy(
            {
                "access": {"allowed_mcp_servers": ["mcp://acme/fin/dev/sql-write"], "db_read_only": False},
                "human_in_loop": {
                    "enabled": True,
                    "approval_rules": [
                        {
                            "id": "r1",
                            "mcp_server": "sql-write",
                            "tools": ["export_*"],
                            "required_roles": ["finance"],
                        },
                        {
                            "id": "r2",
                            "mcp_server": "sql-write",
                            "tools": ["export_*"],
                            "required_roles": ["security"],
                        },
                    ],
                },
            }
        )
        ctx_dj = _make_ctx(tmp_path / "dj", policy=disjoint_policy, actor="alice")
        try:
            store_dj, ep_dj = _make_store_and_exec(tmp_path / "dj_db", exec_id="exec-dj-1")
            sess_dj = gw.register_session(
                "exec-dj-1",
                ctx_dj,
                ctx_dj.broker,
                {srv_uri: manifest},
                execution_store=store_dj,
                attempt_id="att-1",
                fencing_epoch=ep_dj,
            )
            st_dj, r_dj = gw.handle_jsonrpc(sess_dj, rpc_export)
            assert st_dj == 403 and "disjoint required_roles" in r_dj["error"]["message"]
        finally:
            ctx_dj.finish(None, status="completed")
    finally:
        ctx.finish(None, status="completed")

    evs = read_events(ctx.folder / "evidence")
    ev_types = [e.type for e in evs]
    assert "human_wait_opened" in ev_types
    assert "human_approval_requested" in ev_types
    assert "human_wait_resolved" in ev_types
    assert "human_approval_granted" in ev_types
    assert "human_approval_denied" in ev_types
    assert "unsafe_effect_ambiguous" in ev_types
    ev_open = next(e for e in evs if e.type == "human_wait_opened")
    for secret_k in ("prompt_text", "context_json", "wait_key", "response_json"):
        assert secret_k not in ev_open.data


def test_broker_gateway_human_ask_http_route_mcp_call_and_provrun_tools(tmp_path: Path) -> None:
    """Tests POST /human/ask route security, mcp-call human ask, standalone mcp-call, and provrun_tools.human.ask()."""
    policy = compile_profile_policy(
        {
            "access": {"allowed_mcp_servers": ["mcp://acme/fin/dev/sql-write"], "db_read_only": False},
            "human_in_loop": {
                "enabled": True,
                "default_deadline_seconds": 1800,
                "forbid_self_approval": True,
                "approval_rules": [
                    {
                        "id": "export-gate",
                        "mcp_server": "sql-write",
                        "tools": ["export_*"],
                    }
                ],
            },
        }
    )
    store, epoch = _make_store_and_exec(tmp_path, exec_id="exec-ha-http")
    ctx = _make_ctx(tmp_path, policy=policy, actor="alice")
    handler = _EchoMcpHandler()
    gw = BrokerGateway(builtin_handlers={"echo_mcp": handler})
    srv_uri = "mcp://acme/fin/dev/sql-write"
    manifest = _make_mcp_manifest("sql-write", read_only=False)
    session = gw.register_session(
        "exec-ha-http",
        ctx,
        ctx.broker,
        {srv_uri: manifest},
        execution_store=store,
        attempt_id="att-1",
        fencing_epoch=epoch,
        requested_by_principal_id="user:alice",
        requested_by_actor="alice",
    )
    server = BrokerGatewayServer(gw, tcp_host="127.0.0.1", tcp_port=0).start()
    try:
        base_url = server.url
        tok = session.bearer_token
        path = "/api/v1/broker/exec-ha-http/human/ask"

        # 1. Route traversal, query string, and wrong subpath under /human are 403 forbidden!
        for bad_path in (
            f"{path}?foo=1",
            "/api/v1/broker/exec-ha-http/human/other",
            "/api/v1/broker/exec-ha-http/human/%2e%2e/mcp",
            "/api/v1/broker/exec-ha-http/human/ask%2fextra",
        ):
            st_b, _ = broker_http_request("POST", bad_path, token=tok, broker_url=base_url, body={"prompt": "x"})
            assert st_b == 403

        # 2. Sandbox cannot request kind="approval", cannot weaken forbid_self_approval, cannot exceed deadline ceiling!
        st_appr, r_appr = broker_http_request(
            "POST", path, token=tok, broker_url=base_url, body={"prompt": "Spoof?", "kind": "approval"}
        )
        assert st_appr == 403 and "cannot request kind='approval'" in r_appr["error"]

        st_fsa, r_fsa = broker_http_request(
            "POST",
            path,
            token=tok,
            broker_url=base_url,
            body={"prompt": "Clarify?", "kind": "clarification", "forbid_self_approval": False},
        )
        assert st_fsa == 403 and "cannot weaken" in r_fsa["error"]

        st_dl, r_dl = broker_http_request(
            "POST",
            path,
            token=tok,
            broker_url=base_url,
            body={"prompt": "Clarify?", "kind": "clarification", "deadline_seconds": 9999},
        )
        assert st_dl == 403 and "exceeds profile" in r_dl["error"]

        # Invalid wait_key / invalid ui_doc / missing schema for form -> 400!
        st_wk, _ = broker_http_request(
            "POST",
            path,
            token=tok,
            broker_url=base_url,
            body={"prompt": "Clarify?", "kind": "clarification", "wait_key": "policy:spoof"},
        )
        assert st_wk == 400
        st_ui, _ = broker_http_request(
            "POST",
            path,
            token=tok,
            broker_url=base_url,
            body={"prompt": "Clarify?", "kind": "clarification", "ui_doc": "<script>alert(1)</script>"},
        )
        assert st_ui == 400
        st_form, _ = broker_http_request(
            "POST", path, token=tok, broker_url=base_url, body={"prompt": "Fill?", "kind": "form"}
        )
        assert st_form == 400

        # 3. mcp_call_main human ask -> opens worker:-prefixed wait and returns exit code 75!
        env = {
            "PROVRUN_EXECUTION_ID": "exec-ha-http",
            "PROVRUN_BROKER_URL": base_url,
            "PROVRUN_BROKER_TOKEN": tok,
        }
        out_buf = io.StringIO()
        err_buf = io.StringIO()
        form_schema = {
            "type": "object",
            "properties": {"account": {"type": "string"}},
            "required": ["account"],
            "additionalProperties": False,
        }
        rc_ask = mcp_call_main(
            [
                "human",
                "ask",
                "--prompt",
                "Which account?",
                "--kind",
                "form",
                "--schema",
                json.dumps(form_schema),
                "--ui-doc",
                '# Account\n<Field name="account" label="Account" />',
                "--wait-key",
                "acct-q1",
                "--context",
                json.dumps({"rows": [{"id": 1}]}),
                "--deadline-seconds",
                "600",
                "--required-role",
                "analyst",
                "--forbid-self-approval",
            ],
            env=env,
            stdout=out_buf,
            stderr=err_buf,
        )
        assert rc_ask == EXIT_CODE_PAUSED, err_buf.getvalue()
        pause_json = json.loads(out_buf.getvalue())
        assert pause_json["status"] == "waiting_human" and pause_json["wait_key"] == "worker:acct-q1"

        w_row = store.get_wait_by_key("exec-ha-http", "worker:acct-q1")
        assert w_row is not None and w_row.status == "active" and w_row.kind == "form"
        assert json.loads(w_row.required_roles_json) == ["analyst"]

        # Resolve wait -> replay via mcp_call_main returns exit 0 with validated response JSON!
        store.resolve_wait(
            w_row.wait_id,
            status="answered",
            decision="answered",
            response_json=json.dumps({"account": "ACC-42"}),
            resolved_by_principal_id="user:bob",
            resolved_by_actor="bob",
        )
        out_buf2 = io.StringIO()
        rc_ask2 = mcp_call_main(
            [
                "human",
                "ask",
                "--prompt",
                "Which account?",
                "--kind",
                "form",
                "--schema",
                json.dumps(form_schema),
                "--wait-key",
                "acct-q1",
                "--required-role",
                "analyst",
                "--forbid-self-approval",
            ],
            env=env,
            stdout=out_buf2,
            stderr=io.StringIO(),
        )
        assert rc_ask2 == 0 and json.loads(out_buf2.getvalue()) == {"account": "ACC-42"}

        # 4. Staged /tools/bin/mcp-call and /tools/py/provrun_tools.py handle HTTP 202 (exit 75) & 200 replay!
        tools_dir = tmp_path / "tools"
        tool_index = gw.snapshot_tools_index(session)
        stage_tools_root(tools_dir, tool_index=tool_index)
        sub_env = {**os.environ, **env, "PYTHONPATH": str(tools_dir / "py")}

        # Standalone mcp-call hitting approval-gated MCP tool exits 75!
        p_mcp_202 = subprocess.run(
            [str(tools_dir / "bin" / "mcp-call"), "sql-write", "export_payouts", "--arg", "batch=S1"],
            env=sub_env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert p_mcp_202.returncode == EXIT_CODE_PAUSED, p_mcp_202.stderr
        mcp_pause = json.loads(p_mcp_202.stdout)
        assert mcp_pause["status"] == "waiting_human" and mcp_pause["wait_key"].startswith("policy:")

        # Resolve that approval wait so we can open a worker wait from provrun_tools.human.ask()!
        store.resolve_wait(
            mcp_pause["wait_id"],
            status="approved",
            decision="approved",
            response_json=json.dumps({"approved": True, "comment": "ok", "conditions": []}),
            resolved_by_principal_id="user:bob",
            resolved_by_actor="bob",
            grant_id="grant-s1",
        )
        # provrun_tools.mcp.call() now runs with the approved grant (exit 0)!
        p_mcp_ok = subprocess.run(
            [
                sys.executable,
                "-c",
                "import json, provrun_tools as t; "
                "print(json.dumps(t.mcp.call('sql-write', 'export_payouts', {'batch': 'S1'})))",
            ],
            env=sub_env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert p_mcp_ok.returncode == 0, p_mcp_ok.stderr
        assert json.loads(p_mcp_ok.stdout)["tool"] == "export_payouts"

        # provrun_tools.human.ask() raises HumanWaitPaused (exiting 75) on new wait, then returns answer on replay!
        p_ha_75 = subprocess.run(
            [
                sys.executable,
                "-c",
                "import provrun_tools as t; t.human.ask('Need note?', kind='clarification', wait_key='py-q1')",
            ],
            env=sub_env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert p_ha_75.returncode == EXIT_CODE_PAUSED, p_ha_75.stderr
        w_py = store.get_wait_by_key("exec-ha-http", "worker:py-q1")
        assert w_py is not None and w_py.status == "active"

        store.resolve_wait(
            w_py.wait_id,
            status="answered",
            decision="answered",
            response_json=json.dumps({"answer": "ship it"}),
            resolved_by_principal_id="user:bob",
            resolved_by_actor="bob",
        )
        p_ha_ok = subprocess.run(
            [
                sys.executable,
                "-c",
                "import json, provrun_tools as t; "
                "print(json.dumps(t.human.ask('Need note?', kind='clarification', wait_key='py-q1')))",
            ],
            env=sub_env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert p_ha_ok.returncode == 0, p_ha_ok.stderr
        assert json.loads(p_ha_ok.stdout) == {"answer": "ship it"}

        # Standalone mcp-call human ask replay returns 0 with JSON!
        p_cli_ok = subprocess.run(
            [
                str(tools_dir / "bin" / "mcp-call"),
                "human",
                "ask",
                "--prompt",
                "Need note?",
                "--kind",
                "clarification",
                "--wait-key",
                "py-q1",
            ],
            env=sub_env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert p_cli_ok.returncode == 0, p_cli_ok.stderr
        assert json.loads(p_cli_ok.stdout) == {"answer": "ship it"}
    finally:
        server.close()
        ctx.finish(None, status="completed")


def test_trace_importer_resume_staging_and_host_verified_exit75_across_sandboxes(tmp_path: Path) -> None:
    """Tests TraceImporter checkpoint/paused, 0o444 resume files, and host-verified vs spoofed exit-75 pauses."""
    policy = compile_profile_policy({"human_in_loop": {"enabled": True}})
    ctx = _make_ctx(tmp_path, policy=policy, actor="alice")
    store, epoch = _make_store_and_exec(tmp_path, exec_id="exec-exit75-1", attempt_id="att-1")
    try:
        # 1. TraceImporter accepts "checkpoint" and "paused" kinds and rejects non-object data.
        ev_file = tmp_path / "events.ndjson"
        ev_file.write_text(
            json.dumps({"schema": "provrun-worker-v1", "seq": 1, "kind": "checkpoint", "data": {"step": 1}})
            + "\n"
            + json.dumps({"schema": "provrun-worker-v1", "seq": 2, "kind": "paused", "data": {"wait_id": "w-1"}})
            + "\n",
            encoding="utf-8",
        )
        importer = TraceImporter(ctx, ev_file)
        imported = importer.poll(final=True)
        assert len(imported) == 2
        assert importer.last_checkpoint is not None and importer.last_checkpoint["data"] == {"step": 1}
        assert importer.last_pause is not None and importer.last_pause["data"] == {"wait_id": "w-1"}

        bad_ev = tmp_path / "bad_events.ndjson"
        bad_ev.write_text(
            json.dumps({"schema": "provrun-worker-v1", "seq": 1, "kind": "checkpoint", "data": "not-obj"}) + "\n",
            encoding="utf-8",
        )
        with pytest.raises(ProvrunError, match="must be a JSON object"):
            TraceImporter(ctx, bad_ev).poll(final=True)

        # 2. write_worker_resume_files stages 0o444 /input/_checkpoint.json and /input/_wait_response.json safely!
        in_dir = tmp_path / "staged_input"
        in_dir.mkdir(mode=0o555)
        written = write_worker_resume_files(
            in_dir,
            checkpoint={"turn": 2, "cursor": "abc"},
            wait_response={"wait_id": "w-1", "response": {"approved": True}},
        )
        assert set(written.keys()) == {"_checkpoint.json", "_wait_response.json"}
        assert json.loads(written["_checkpoint.json"].read_text()) == {"turn": 2, "cursor": "abc"}
        assert json.loads(written["_wait_response.json"].read_text()) == {
            "wait_id": "w-1",
            "response": {"approved": True},
        }
        if os.name == "posix":
            assert stat.S_IMODE(in_dir.stat().st_mode) == 0o555
            assert stat.S_IMODE(written["_checkpoint.json"].stat().st_mode) == 0o444
            assert stat.S_IMODE(written["_wait_response.json"].stat().st_mode) == 0o444

        # Rejects non-mapping, non-finite JSON, symlinked input_dir, or symlinked target file!
        with pytest.raises(RunSettingError, match="must be a JSON object"):
            write_worker_resume_files(in_dir, checkpoint=["bad"])  # type: ignore[arg-type] - runtime guard
        with pytest.raises(RunSettingError, match="finite UTF-8 JSON"):
            write_worker_resume_files(in_dir, checkpoint={"x": float("nan")})
        sym_in = tmp_path / "sym_input"
        sym_in.symlink_to(in_dir)
        with pytest.raises(ProvrunError, match="must not be a symlink"):
            write_worker_resume_files(sym_in, checkpoint={"ok": 1})

        # 3. verify_host_pause_exit enforces (execution_id, attempt_id, fencing_epoch) strictly!
        assert verify_host_pause_exit(None, execution_id="exec-exit75-1") is None
        assert verify_host_pause_exit(store, execution_id="exec-exit75-1") is None
        wait_rec = WaitRecord(
            wait_id="wait-host-v1",
            execution_id="exec-exit75-1",
            attempt_id="att-1",
            fencing_epoch=epoch,
            run_id=ctx.run_id,
            step_seq=1,
            wait_key="worker:step-1",
            kind="form",
            prompt_text="Need data",
            response_schema_json='{"type":"object"}',
            requested_by_principal_id="user:alice",
            requested_by_actor="alice",
            status="active",
        )
        store.open_wait(wait_rec)
        assert (
            verify_host_pause_exit(store, execution_id="exec-exit75-1", attempt_id="att-1", fencing_epoch=epoch)
            is not None
        )
        assert (
            verify_host_pause_exit(store, execution_id="exec-exit75-1", attempt_id="att-WRONG", fencing_epoch=epoch)
            is None
        )
        assert (
            verify_host_pause_exit(store, execution_id="exec-exit75-1", attempt_id="att-1", fencing_epoch=epoch + 1)
            is None
        )

        # 4. run_sandboxed_worker (sandbox="none"): spoofed exit 75 FAILS; host-verified exit 75 raises RunPausedSignal!
        code_dir = tmp_path / "code_pkg"
        code_dir.mkdir()
        (code_dir / "worker.py").write_text(
            "import json, os, sys\n"
            "from pathlib import Path\n"
            "in_dir = Path(os.environ['PROVRUN_INPUT_DIR'])\n"
            "cp = in_dir / '_checkpoint.json'\n"
            "wr = in_dir / '_wait_response.json'\n"
            "if cp.exists() and wr.exists():\n"
            "    out = Path(os.environ['PROVRUN_OUTPUT_DIR']) / 'response.json'\n"
            "    out.write_text(json.dumps({'cp': json.loads(cp.read_text()), 'wr': json.loads(wr.read_text())}))\n"
            "    sys.exit(0)\n"
            "ev = Path(os.environ['PROVRUN_EVENTS_OUT'])\n"
            "with ev.open('a', encoding='utf-8') as fh:\n"
            "    fh.write(json.dumps({'schema': 'provrun-worker-v1', 'seq': 1, "
            "'kind': 'paused', 'data': {'note': 'pause'}}) + '\\n')\n"
            "sys.exit(75)\n",
            encoding="utf-8",
        )

        def _make_run_spec(sub: str, eid: str) -> RunSpec:
            base = tmp_path / sub
            for d in ("input", "output", "scratch"):
                (base / d).mkdir(parents=True, exist_ok=True)
            return RunSpec(
                run_id=ctx.run_id,
                execution_id=eid,
                inputs=[],
                input_dir=base / "input",
                output_dir=base / "output",
                scratch_dir=base / "scratch",
            )

        # Spoofed exit 75 (no active wait in store for exec-spoof) -> ProvrunError!
        run_spoof = _make_run_spec("rs_spoof", "exec-spoof")
        with pytest.raises(ProvrunError, match="without a host-verified active wait"):
            asyncio.run(
                run_sandboxed_worker(
                    ctx,
                    run_spoof,
                    WorkerRequest(run_id=ctx.run_id, execution_id="exec-spoof", prompt="go"),
                    code_dir=code_dir,
                    entrypoint=(sys.executable, "worker.py"),
                    sandbox="none",
                    execution_store=store,
                    attempt_id="att-1",
                    fencing_epoch=epoch,
                )
            )

        # Host-verified exit 75 -> raises RunPausedSignal with wait-host-v1!
        run_ok_pause = _make_run_spec("rs_pause", "exec-exit75-1")
        with pytest.raises(RunPausedSignal) as sig_uv:
            asyncio.run(
                run_sandboxed_worker(
                    ctx,
                    run_ok_pause,
                    WorkerRequest(run_id=ctx.run_id, execution_id="exec-exit75-1", prompt="go"),
                    code_dir=code_dir,
                    entrypoint=(sys.executable, "worker.py"),
                    sandbox="none",
                    execution_store=store,
                    attempt_id="att-1",
                    fencing_epoch=epoch,
                )
            )
        assert sig_uv.value.wait_id == "wait-host-v1" and sig_uv.value.pause_data["wait_key"] == "worker:step-1"
        uv_imported = [
            ev
            for ev in read_events(ctx.folder / "evidence")
            if ev.type == "trace_imported" and (ev.data or {}).get("worker_kind") == "paused"
        ]
        assert uv_imported and uv_imported[-1].payload is not None
        assert json.loads((ctx.folder / "evidence" / "payloads" / uv_imported[-1].payload).read_text())["data"] == {
            "note": "pause"
        }

        # Resumed worker with staged checkpoint + wait_response completes cleanly!
        run_resume = _make_run_spec("rs_resume", "exec-exit75-1")
        res_uv = asyncio.run(
            run_sandboxed_worker(
                ctx,
                run_resume,
                WorkerRequest(run_id=ctx.run_id, execution_id="exec-exit75-1", prompt="go"),
                code_dir=code_dir,
                entrypoint=(sys.executable, "worker.py"),
                sandbox="none",
                checkpoint={"step": 1},
                wait_response={"approved": True},
            )
        )
        assert res_uv.exit_code == 0 and res_uv.data == {"cp": {"step": 1}, "wr": {"approved": True}}

        # 5. run_container_worker (mocked docker): host-verified exit 75 -> RunPausedSignal; spoofed -> ProvrunError!
        ct_manifest = CodeManifest(
            name="demo-ct",
            kind="agent",
            source=CodeSource(repo="github://acme/demo", commit="a" * 40),
            container=ContainerRuntime(
                image="ghcr.io/acme/demo@sha256:" + "a" * 64, entrypoint=("python", "worker.py")
            ),
        )

        class _FakeProc:
            def __init__(self, rc: int, events_host_path: Path | None = None) -> None:
                self.returncode = rc
                self._events_host_path = events_host_path

            async def communicate(self) -> tuple[bytes, bytes]:
                if self._events_host_path is not None:
                    self._events_host_path.write_text(
                        json.dumps(
                            {"schema": "provrun-worker-v1", "seq": 1, "kind": "paused", "data": {"src": "docker"}}
                        )
                        + "\n",
                        encoding="utf-8",
                    )
                return b"", b"exited 75"

            def kill(self) -> None:
                pass

        async def _spawn_docker_75(*args: Any, **_kwargs: Any) -> _FakeProc:
            ev_p: Path | None = None
            for tok in args:
                if isinstance(tok, str) and tok.endswith(":/run/provrun-events/events.ndjson:rw"):
                    ev_p = Path(tok.split(":/run/provrun-events/events.ndjson:rw", 1)[0])
                    break
            return _FakeProc(75, ev_p)

        with (
            patch(
                "provrun.docker_orchestrator.probe_docker",
                return_value=SandboxProbeResult(ok=True, binary="/usr/bin/docker"),
            ),
            patch("provrun.docker_orchestrator._docker_inspect_json", return_value={"Id": "sha256:" + "b" * 64}),
            patch("provrun.docker_orchestrator.verify_container_attestation"),
            patch("provrun.docker_orchestrator.asyncio.create_subprocess_exec", side_effect=_spawn_docker_75),
        ):
            # Host-verified exit 75 raises RunPausedSignal, stages 0o444 resume files, and imports trace events!
            run_ct_ok = _make_run_spec("ct_pause", "exec-exit75-1")
            with pytest.raises(RunPausedSignal) as sig_ct:
                asyncio.run(
                    run_container_worker(
                        ctx,
                        run_ct_ok,
                        WorkerRequest(run_id=ctx.run_id, execution_id="exec-exit75-1", prompt="go"),
                        manifest=ct_manifest,
                        execution_id="exec-exit75-1",
                        execution_store=store,
                        attempt_id="att-1",
                        fencing_epoch=epoch,
                        checkpoint={"turn": 1},
                        wait_response={"ok": True},
                    )
                )
            assert sig_ct.value.wait_id == "wait-host-v1"
            assert sig_ct.value.pause_data["wait_key"] == "worker:step-1"
            assert sig_ct.value.pause_data["kind"] == "form"
            cp_ct = run_ct_ok.input_dir / "_checkpoint.json"
            wr_ct = run_ct_ok.input_dir / "_wait_response.json"
            assert json.loads(cp_ct.read_text()) == {"turn": 1}
            assert json.loads(wr_ct.read_text()) == {"ok": True}
            if os.name == "posix":
                assert stat.S_IMODE(cp_ct.stat().st_mode) == 0o444
                assert stat.S_IMODE(wr_ct.stat().st_mode) == 0o444
            ct_imported = [
                ev
                for ev in read_events(ctx.folder / "evidence")
                if ev.type == "trace_imported"
                and ev.payload is not None
                and json.loads((ctx.folder / "evidence" / "payloads" / ev.payload).read_text()).get("data")
                == {"src": "docker"}
            ]
            assert len(ct_imported) == 1

            # Spoofed exit 75 (wrong execution_id) raises ProvrunError!
            run_ct_spoof = _make_run_spec("ct_spoof", "exec-spoof-ct")
            with pytest.raises(ProvrunError, match="without a host-verified active wait"):
                asyncio.run(
                    run_container_worker(
                        ctx,
                        run_ct_spoof,
                        WorkerRequest(run_id=ctx.run_id, execution_id="exec-spoof-ct", prompt="go"),
                        manifest=ct_manifest,
                        execution_id="exec-spoof-ct",
                        execution_store=store,
                        attempt_id="att-1",
                        fencing_epoch=epoch,
                    )
                )

        # 6. CodeSandboxSession host-verified vs spoofed exit-75 pause detection!
        run_cs = _make_run_spec("cs_run", "exec-exit75-1")
        sess_stub = SimpleNamespace(
            execution_id="exec-exit75-1",
            execution_store=store,
            fencing_epoch=epoch,
            effective_attempt_id=lambda: "att-1",
            set_active_code_turn=lambda _tid: None,
        )
        cs = CodeSandboxSession(run_cs, runtime_kind="bwrap", broker_session=sess_stub)
        cs._started = True
        cs._resolved_bwrap_bin = "/usr/bin/bwrap"
        cs._turns_dir = tmp_path / "cs_turns"
        cs._turns_dir.mkdir()
        (run_cs.scratch_dir / "turns").mkdir(exist_ok=True)

        class _FakeTurnProc:
            def __init__(self, rc: int) -> None:
                self.returncode = rc
                self.pid = 999999
                self.stdout = asyncio.StreamReader()
                self.stdout.feed_eof()
                self.stderr = asyncio.StreamReader()
                self.stderr.feed_eof()

            async def wait(self) -> int:
                return self.returncode

        async def _spawn_turn_75(*_args: Any, **_kwargs: Any) -> _FakeTurnProc:
            return _FakeTurnProc(75)

        with (
            patch.object(cs, "_build_local_turn_command", return_value=(["/bin/true"], {})),
            patch("provrun.code_sandbox.asyncio.create_subprocess_exec", side_effect=_spawn_turn_75),
        ):
            turn_verified = asyncio.run(cs.execute("turn_1", "import sys; sys.exit(75)", "python"))
            assert turn_verified.exit_code == 75
            assert turn_verified.paused is True and turn_verified.wait_id == "wait-host-v1"
            assert turn_verified.wait_key == "worker:step-1" and turn_verified.wait_kind == "form"

        # Spoofed exit 75 with no matching active wait sets paused=False!
        cs_spoof = CodeSandboxSession(
            _make_run_spec("cs_spoof", "exec-no-wait"),
            runtime_kind="bwrap",
            execution_store=store,
            attempt_id="att-1",
            fencing_epoch=epoch,
        )
        cs_spoof._started = True
        cs_spoof._resolved_bwrap_bin = "/usr/bin/bwrap"
        cs_spoof._turns_dir = tmp_path / "cs_turns_spoof"
        cs_spoof._turns_dir.mkdir()
        (cs_spoof.run.scratch_dir / "turns").mkdir(exist_ok=True)
        with (
            patch.object(cs_spoof, "_build_local_turn_command", return_value=(["/bin/true"], {})),
            patch("provrun.code_sandbox.asyncio.create_subprocess_exec", side_effect=_spawn_turn_75),
        ):
            turn_spoof = asyncio.run(cs_spoof.execute("turn_1", "import sys; sys.exit(75)", "python"))
            assert turn_spoof.exit_code == 75 and turn_spoof.paused is False and turn_spoof.wait_id is None
    finally:
        ctx.finish(None, status="completed")


def test_pydantic_ai_toolsets_surface_run_paused_signal_on_202_and_code_mode_pause(tmp_path: Path) -> None:
    """Verifies broker_gateway_toolset, _direct_host_mcp_toolset, and code_mode_toolset raise RunPausedSignal."""
    from provrun.backends.pydantic_ai import _direct_host_mcp_toolset, broker_gateway_toolset, code_mode_toolset
    from provrun.code_sandbox import CodeTurnResult

    policy = compile_profile_policy(
        {
            "access": {"allowed_mcp_servers": ["mcp://acme/fin/dev/sql-write"], "db_read_only": False},
            "human_in_loop": {
                "enabled": True,
                "approval_rules": [{"id": "export-gate", "mcp_server": "sql-write", "tools": ["export_*"]}],
            },
        }
    )
    store, epoch = _make_store_and_exec(tmp_path, exec_id="exec-pai-202")
    ctx = _make_ctx(tmp_path, policy=policy, actor="alice")
    gw = BrokerGateway(builtin_handlers={"echo_mcp": _EchoMcpHandler()})
    srv_uri = "mcp://acme/fin/dev/sql-write"
    manifest = _make_mcp_manifest("sql-write", read_only=False)
    session = gw.register_session(
        "exec-pai-202",
        ctx,
        ctx.broker,
        {srv_uri: manifest},
        execution_store=store,
        attempt_id="att-1",
        fencing_epoch=epoch,
    )
    server = BrokerGatewayServer(gw, tcp_host="127.0.0.1", tcp_port=0).start()
    try:
        # 1. broker_gateway_toolset raises RunPausedSignal on HTTP 202!
        ts = broker_gateway_toolset(
            execution_id="exec-pai-202",
            token=session.bearer_token,
            broker_url=server.url,
        )

        async def _run_bg_ts() -> None:
            async with ts:
                tools = await ts.get_tools(None)
                export_name = next(k for k in tools if "export_payouts" in k)
                await ts.call_tool(export_name, {"batch": "P1"}, None, tools[export_name])

        with pytest.raises(RunPausedSignal) as sig_bg:
            asyncio.run(_run_bg_ts())
        assert sig_bg.value.wait_id is not None and sig_bg.value.reason == "waiting_human"
        assert sig_bg.value.pause_data["policy_rule"] == "export-gate"

        # 2. _direct_host_mcp_toolset catches HumanWaitPending and raises RunPausedSignal!
        tool_index = gw.snapshot_tools_index(session)
        direct_ts = _direct_host_mcp_toolset(
            gateway=gw,
            session=session,
            direct_mcp_tools=["sql-write/export_payouts"],
            tool_index=tool_index,
        )

        async def _run_direct_ts() -> None:
            tools = await direct_ts.get_tools(None)
            export_name = next(iter(tools))
            await direct_ts.call_tool(export_name, {"batch": "P1"}, None, tools[export_name])

        with pytest.raises(RunPausedSignal) as sig_dir:
            asyncio.run(_run_direct_ts())
        assert sig_dir.value.wait_id == sig_bg.value.wait_id

        # 3. code_mode_toolset emits code_executed and raises RunPausedSignal when CodeTurnResult.paused is True!
        class _FakeCodeRunner:
            turn_count = 0
            max_turns = 8

            async def execute(self, turn_id: str, code: str, lang: str = "python") -> CodeTurnResult:
                del code
                self.turn_count += 1
                return CodeTurnResult(
                    turn_id=turn_id,
                    turn_index=1,
                    lang=lang,
                    exit_code=75,
                    timed_out=False,
                    duration_ms=5.0,
                    stdout="",
                    stderr="",
                    stdout_bytes=0,
                    stderr_bytes=0,
                    stdout_lines=0,
                    stderr_lines=0,
                    script_sha256="a" * 64,
                    stdout_sha256="b" * 64,
                    stderr_sha256="c" * 64,
                    stdout_path=None,
                    stderr_path=None,
                    truncated_output=False,
                    truncated_inline=False,
                    inline_output="exit_code=75",
                    paused=True,
                    wait_id="wait-cm-1",
                    wait_key="worker:cm-q1",
                    wait_kind="form",
                )

        cm_ts = code_mode_toolset(_FakeCodeRunner(), tool_index, ctx)

        async def _run_cm_ts() -> None:
            tools = await cm_ts.get_tools(None)
            await cm_ts.call_tool("run_code", {"code": "print(1)", "lang": "python"}, None, tools["run_code"])

        with pytest.raises(RunPausedSignal) as sig_cm:
            asyncio.run(_run_cm_ts())
        assert sig_cm.value.wait_id == "wait-cm-1" and sig_cm.value.pause_data["wait_key"] == "worker:cm-q1"
        assert sig_cm.value.pause_data["code_turn_id"] == "turn_1"
        cm_events = [ev for ev in read_events(ctx.folder / "evidence") if ev.type == "code_executed"]
        assert cm_events and cm_events[-1].data["code_turn_id"] == "turn_1" and cm_events[-1].data["exit_code"] == 75

        # Spoofed exit 75 (paused=False) returns inline_output without raising RunPausedSignal!
        class _SpoofCodeRunner(_FakeCodeRunner):
            async def execute(self, turn_id: str, code: str, lang: str = "python") -> CodeTurnResult:
                res = await super().execute(turn_id, code, lang)
                return CodeTurnResult(**{**res.__dict__, "paused": False, "wait_id": None, "wait_key": None})

        cm_spoof_ts = code_mode_toolset(_SpoofCodeRunner(), tool_index, ctx)

        async def _run_cm_spoof() -> Any:
            tools = await cm_spoof_ts.get_tools(None)
            return await cm_spoof_ts.call_tool(
                "run_code", {"code": "exit(75)", "lang": "python"}, None, tools["run_code"]
            )

        assert asyncio.run(_run_cm_spoof()) == "exit_code=75"

        # 4. runner.py wires ALL durability fields on match, skips on mismatch, and supports 65-128 char execution_id!
        cat_root = tmp_path / "cat_r"
        cat_root.mkdir()
        cat = provcat.Catalog(
            {
                "stores": {"local": {"driver": "file", "root": str(cat_root)}},
                "schemes": {
                    "run": {
                        "parts": ["org", "domain", "env", "project", "experiment", "run_id"],
                        "rest": "path",
                        "target": "local:///runs/{org}/{domain}/{env}/{project}/{experiment}/{run_id}/{path}",
                    }
                },
            },
            cache_root=tmp_path / "cat_cache",
        )
        store_r, ep_r = _make_store_and_exec(tmp_path / "run_wire", exec_id="exec-wire-1")
        journal_r = LocalFileJournalBackend(tmp_path / "wire_journal")
        interp_r = EffectInterpreter(
            execution_id="exec-wire-1",
            attempt_id="att-wire",
            fencing_epoch=ep_r,
            store=store_r,
            journal=journal_r,
            blob_root=tmp_path / "wire_blobs",
            requested_by_principal_id="user:alice",
            requested_by_actor="alice",
        )
        seen_wire: list[dict[str, Any]] = []

        def _check_gw_wf(wf_ctx: provrun.WorkflowContext) -> str:
            sess = getattr(wf_ctx._run, "broker_session", None)
            seen_wire.append(
                {
                    "store": getattr(sess, "execution_store", None),
                    "store_exec": sess.effective_store_execution_id() if sess is not None else None,
                    "attempt_id": getattr(sess, "attempt_id", None),
                    "fencing_epoch": getattr(sess, "fencing_epoch", None),
                    "journal": getattr(sess, "journal", None),
                    "principal": getattr(sess, "requested_by_principal_id", None),
                    "actor": getattr(sess, "requested_by_actor", None),
                }
            )
            return "ok"

        agent = provrun.AgentSpec(
            name="wf-wire",
            backend="workflow",
            model="workflow:wire_wf",
            prompt="check",
            settings={"workflow": "wire_wf"},
            otel_ingest=True,
        )
        from provrun.backends import InProcessBackend, RunResult

        class _InspectBackend(InProcessBackend):
            name = "workflow"

            async def execute(self, ctx_b: RunContext, spec: provrun.AgentSpec, run: RunSpec) -> RunResult:
                del spec, ctx_b
                sess = getattr(run, "broker_session", None)
                seen_wire.append(
                    {
                        "store": getattr(sess, "execution_store", None),
                        "store_exec": sess.effective_store_execution_id() if sess is not None else None,
                        "attempt_id": getattr(sess, "attempt_id", None),
                        "fencing_epoch": getattr(sess, "fencing_epoch", None),
                        "journal": getattr(sess, "journal", None),
                        "principal": getattr(sess, "requested_by_principal_id", None),
                        "actor": getattr(sess, "requested_by_actor", None),
                    }
                )
                return RunResult(output="ok", duration=0.0)

        agent_m = provrun.AgentSpec(
            name="inspect-wire",
            backend="workflow",
            model="workflow:wire_wf",
            prompt="check",
            otel_ingest=True,
        )
        with use_effect_interpreter(interp_r):
            out_w = asyncio.run(
                provrun.run_agent(
                    agent,
                    catalog=cat,
                    org="acme",
                    domain="fin",
                    env="dev",
                    actor="alice",
                    runs_root=tmp_path / "wire_runs",
                    bundle_scheme=None,
                    backend=provrun.WorkflowBackend(workflows={"wire_wf": _check_gw_wf}),
                    execution_id="exec-wire-1",
                )
            )
            # Mismatched execution_id MUST NOT attach the wrong execution's store/lease/requester!
            out_mismatch = asyncio.run(
                provrun.run_agent(
                    agent_m,
                    catalog=cat,
                    org="acme",
                    domain="fin",
                    env="dev",
                    actor="alice",
                    runs_root=tmp_path / "wire_runs_mismatch",
                    bundle_scheme=None,
                    backend=_InspectBackend(),
                    execution_id="exec-OTHER",
                )
            )
        assert out_w.status == "completed", out_w
        assert out_mismatch.status == "completed", out_mismatch
        assert seen_wire[0] == {
            "store": store_r,
            "store_exec": "exec-wire-1",
            "attempt_id": "att-wire",
            "fencing_epoch": ep_r,
            "journal": journal_r,
            "principal": "user:alice",
            "actor": "alice",
        }
        assert seen_wire[1]["store"] is None and seen_wire[1]["journal"] is None

        # Long 80-char execution_id (>64 chars, <=128 chars) still wires ExecutionStore with full store_execution_id!
        long_exec_id = "exec-" + "z" * 75
        store_l, ep_l = _make_store_and_exec(tmp_path / "run_wire_long", exec_id=long_exec_id)
        interp_l = EffectInterpreter(
            execution_id=long_exec_id,
            attempt_id="att-long",
            fencing_epoch=ep_l,
            store=store_l,
            blob_root=tmp_path / "wire_long_blobs",
        )
        long_sessions: list[Any] = []

        def _check_long_wf(wf_ctx: provrun.WorkflowContext) -> str:
            sess = getattr(wf_ctx._run, "broker_session", None)
            gw_obj = getattr(wf_ctx._run, "broker_gateway", None)
            long_sessions.append(sess)
            assert sess is not None and gw_obj is not None
            st_l, r_l = gw_obj.handle_human_ask(
                sess, {"prompt": "Long exec Q?", "kind": "clarification", "wait_key": "lq-1"}
            )
            assert st_l == 202 and r_l["wait_key"] == "worker:lq-1"
            return "ok"

        agent_l = provrun.AgentSpec(
            name="wf-wire-long",
            backend="workflow",
            model="workflow:wire_long",
            prompt="check",
            settings={"workflow": "wire_long"},
            otel_ingest=True,
        )
        with use_effect_interpreter(interp_l):
            out_l = asyncio.run(
                provrun.run_agent(
                    agent_l,
                    catalog=cat,
                    org="acme",
                    domain="fin",
                    env="dev",
                    actor="alice",
                    runs_root=tmp_path / "wire_runs_long",
                    bundle_scheme=None,
                    backend=provrun.WorkflowBackend(workflows={"wire_long": _check_long_wf}),
                    execution_id=long_exec_id,
                )
            )
        assert out_l.status == "completed"
        assert long_sessions[0].execution_store is store_l
        assert long_sessions[0].effective_store_execution_id() == long_exec_id
        w_long = store_l.get_wait_by_key(long_exec_id, "worker:lq-1")
        assert w_long is not None and w_long.execution_id == long_exec_id
    finally:
        server.close()
        ctx.finish(None, status="completed")


def test_stage2b3_gateway_cli_and_worker_edge_branches(tmp_path: Path) -> None:
    """Covers error, fencing, validation, and defensive branches across worker_protocol, mcp_cli, and mcp_gateway."""
    import http.client
    from urllib.parse import urlparse

    from provrun.durability_store import EffectRecord
    from provrun.errors import ExecutionFencedError
    from provrun.mcp_gateway import MAX_WAIT_CONTEXT_BYTES, MAX_WAIT_PROMPT_BYTES

    policy = compile_profile_policy(
        {
            "access": {"allowed_mcp_servers": ["mcp://acme/fin/dev/sql-write"], "db_read_only": False},
            "human_in_loop": {
                "enabled": True,
                "default_deadline_seconds": 1800,
                "forbid_self_approval": True,
                "approval_rules": [
                    {
                        "id": "export-gate",
                        "mcp_server": "sql-write",
                        "tools": ["export_*"],
                    }
                ],
            },
        }
    )
    ctx = _make_ctx(tmp_path, policy=policy, actor="alice")
    store, epoch = _make_store_and_exec(tmp_path, exec_id="exec-edge-1")
    srv_uri = "mcp://acme/fin/dev/sql-write"
    manifest = _make_mcp_manifest("sql-write", read_only=False, delivery_semantics="unsafe_to_retry")
    handler = _EchoMcpHandler()
    gw = BrokerGateway(builtin_handlers={"echo_mcp": handler})

    try:
        # 1. worker_protocol edge branches: overwrite regular file, reject symlink & hardlink, stub store guards, ts.
        in_dir = tmp_path / "edge_input"
        in_dir.mkdir(mode=0o555)
        write_worker_resume_files(in_dir, checkpoint={"v": 1})
        write_worker_resume_files(in_dir, checkpoint={"v": 2})  # unlinks and replaces existing regular file
        assert json.loads((in_dir / "_checkpoint.json").read_text()) == {"v": 2}

        in_dir.chmod(0o755)
        (in_dir / "_checkpoint.json").unlink()
        (in_dir / "_checkpoint.json").symlink_to(tmp_path / "nowhere")
        with pytest.raises(ProvrunError, match="must be a regular file"):
            write_worker_resume_files(in_dir, checkpoint={"v": 3})
        (in_dir / "_checkpoint.json").unlink()

        src_hl = tmp_path / "hl_src.json"
        src_hl.write_text("{}", encoding="utf-8")
        os.link(src_hl, in_dir / "_checkpoint.json")
        with pytest.raises(ProvrunError, match="must not be a hardlink"):
            write_worker_resume_files(in_dir, checkpoint={"v": 4})

        class _OddStore:
            def list_waits(self, **_kwargs: Any) -> list[WaitRecord]:
                return [
                    WaitRecord(
                        wait_id="w-wrong-exec",
                        execution_id="other-exec",
                        attempt_id="att-1",
                        fencing_epoch=1,
                        run_id=ctx.run_id,
                        step_seq=1,
                        wait_key="worker:a",
                        kind="form",
                        prompt_text="p",
                        response_schema_json="{}",
                        requested_by_principal_id="user:a",
                        requested_by_actor="a",
                        status="active",
                    ),
                    WaitRecord(
                        wait_id="w-not-active",
                        execution_id="exec-edge-1",
                        attempt_id="att-1",
                        fencing_epoch=1,
                        run_id=ctx.run_id,
                        step_seq=2,
                        wait_key="worker:b",
                        kind="form",
                        prompt_text="p",
                        response_schema_json="{}",
                        requested_by_principal_id="user:a",
                        requested_by_actor="a",
                        status="answered",
                    ),
                ]

        assert verify_host_pause_exit(_OddStore(), execution_id="exec-edge-1") is None  # type: ignore[arg-type]

        ts_ev = tmp_path / "ts_events.ndjson"
        ts_ev.write_text(
            json.dumps(
                {
                    "schema": "provrun-worker-v1",
                    "seq": 1,
                    "kind": "checkpoint",
                    "ts": "2026-01-01T00:00:00Z",
                    "data": {"k": 1},
                }
            )
            + "\n",
            encoding="utf-8",
        )
        imp_ts = TraceImporter(ctx, ts_ev)
        imp_ts.poll(final=True)
        assert imp_ts.last_checkpoint is not None

        # 2. BrokerGatewaySession & _finish_hitl_effect_failure edge branches.
        sess_no_store = gw.register_session("exec-no-s", ctx, ctx.broker, {srv_uri: manifest})
        assert sess_no_store.effective_attempt_id() == ctx.run_id
        dummy_eff = EffectRecord(
            effect_key="ek-dummy",
            execution_id="exec-no-s",
            attempt_id="att-1",
            fencing_epoch=1,
            server_uri=srv_uri,
            tool_name="export_payouts",
            semantics="unsafe_to_retry",
            status="started",
            request_sha256="a" * 64,
            grant_id="g-1",
            grant_consumed=True,
        )
        gw._finish_hitl_effect_failure(sess_no_store, dummy_eff, refs=[srv_uri])

        class _BrokenJournal:
            def append(self, *_args: Any, **_kwargs: Any) -> Any:
                raise RuntimeError("journal offline")

        session = gw.register_session(
            "exec-edge-1",
            ctx,
            ctx.broker,
            {srv_uri: manifest},
            execution_store=store,
            attempt_id="att-1",
            fencing_epoch=epoch,
            journal=_BrokenJournal(),  # type: ignore[arg-type] - triggers post-commit flush warning
            requested_by_principal_id="user:alice",
            requested_by_actor="alice",
        )

        # Oversized args_dict falls back to compact context_json AND broken journal flush does not abort open_wait!
        big_rpc = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "export_payouts",
                "arguments": {"blob": "x" * (MAX_WAIT_CONTEXT_BYTES + 256)},
                "_meta": {"server": srv_uri},
            },
        }
        st_big, r_big = gw.handle_jsonrpc(session, big_rpc)
        assert st_big == 202 and r_big["status"] == "waiting_human"
        w_big = store.get_wait(r_big["wait_id"])
        assert w_big is not None and len(w_big.context_json.encode("utf-8")) <= MAX_WAIT_CONTEXT_BYTES
        store.resolve_wait(
            w_big.wait_id,
            status="cancelled",
            decision="cancelled",
            response_json="{}",
            resolved_by_principal_id="user:bob",
            resolved_by_actor="bob",
        )

        # Stale fencing epoch on planned effect write -> 409; on open_wait -> 409; on failure transition -> swallowed.
        with patch.object(store, "upsert_effect", side_effect=ExecutionFencedError("fenced upsert")):
            st_f1, _ = gw.handle_jsonrpc(
                session,
                {
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "tools/call",
                    "params": {"name": "export_payouts", "arguments": {"batch": "F1"}, "_meta": {"server": srv_uri}},
                },
            )
            assert st_f1 == 409
            gw._finish_hitl_effect_failure(session, dummy_eff, refs=[srv_uri])

        with patch.object(store, "open_wait", side_effect=ExecutionFencedError("fenced open")):
            st_owf, _ = gw.handle_jsonrpc(
                session,
                {
                    "jsonrpc": "2.0",
                    "id": 3,
                    "method": "tools/call",
                    "params": {"name": "export_payouts", "arguments": {"batch": "OWF"}, "_meta": {"server": srv_uri}},
                },
            )
            assert st_owf == 409

        # Tool HITL gate corrupt/invalid stored wait states (ownership, active fsa downgrade, missing grant, bad resp,
        # approved=False, missing effect, fenced claim, non-claimed claim, fenced completion).
        def _call_export(batch: str) -> tuple[int, dict[str, Any]]:
            return gw.handle_jsonrpc(
                session,
                {
                    "jsonrpc": "2.0",
                    "id": 10,
                    "method": "tools/call",
                    "params": {"name": "export_payouts", "arguments": {"batch": batch}, "_meta": {"server": srv_uri}},
                },
            )

        def _fake_wait(**overrides: Any) -> Any:
            base: dict[str, Any] = {
                "wait_id": "w-fake",
                "execution_id": "exec-edge-1",
                "attempt_id": "att-1",
                "fencing_epoch": epoch,
                "run_id": ctx.run_id,
                "step_seq": 1,
                "wait_key": "policy:x",
                "kind": "approval",
                "prompt_text": "p",
                "response_schema_json": "{}",
                "requested_by_principal_id": "user:alice",
                "requested_by_actor": "alice",
                "status": "approved",
                "decision": "approved",
                "grant_id": "g-1",
                "response_json": json.dumps({"approved": True, "comment": "", "conditions": []}),
                "resolved_by_principal_id": "user:bob",
                "resolved_by_actor": "bob",
                "forbid_self_approval": True,
            }
            base.update(overrides)
            return SimpleNamespace(**base)

        calls_before_corrupt = len(handler.calls)
        with patch.object(store, "get_wait_by_key", return_value=_fake_wait(kind="form")):
            st_c, r_c = _call_export("C1")
            assert st_c == 403 and "ownership or kind verification" in r_c["error"]["message"]
        with patch.object(
            store, "get_wait_by_key", return_value=_fake_wait(status="active", forbid_self_approval=False)
        ):
            st_c, r_c = _call_export("C2")
            assert st_c == 403 and "allows self-approval" in r_c["error"]["message"]
        with patch.object(store, "get_wait_by_key", return_value=_fake_wait(grant_id=None)):
            st_c, r_c = _call_export("C3")
            assert st_c == 403 and "missing an approved grant" in r_c["error"]["message"]
        with patch.object(store, "get_wait_by_key", return_value=_fake_wait(response_json="{bad")):
            st_c, r_c = _call_export("C4")
            assert st_c == 403 and "invalid approval wait response" in r_c["error"]["message"]
        with patch.object(
            store,
            "get_wait_by_key",
            return_value=_fake_wait(response_json=json.dumps({"approved": False, "comment": "no", "conditions": []})),
        ):
            st_c, r_c = _call_export("C5")
            assert st_c == 403 and "did not approve execution" in r_c["error"]["message"]
        with (
            patch.object(store, "get_wait_by_key", return_value=_fake_wait()),
            patch.object(store, "get_effect", return_value=None),
        ):
            st_c, r_c = _call_export("C6")
            assert st_c == 403 and "does not match approved tool call" in r_c["error"]["message"]
        assert len(handler.calls) == calls_before_corrupt

        # Open a real wait for C7, resolve it, then test fenced claim, unclaimed claim, and fenced completion!
        st_c7, r_c7 = _call_export("C7")
        assert st_c7 == 202
        store.resolve_wait(
            r_c7["wait_id"],
            status="approved",
            decision="approved",
            response_json=json.dumps({"approved": True, "comment": "ok", "conditions": []}),
            resolved_by_principal_id="user:bob",
            resolved_by_actor="bob",
            grant_id="grant-c7",
        )
        with patch.object(store, "claim_effect_start", side_effect=ExecutionFencedError("claim fenced")):
            st_fc, r_fc = _call_export("C7")
            assert st_fc == 409 and "approval grant claim fenced" in r_fc["error"]["message"]
        with patch.object(store, "claim_effect_start", return_value=(dummy_eff, False)):
            st_uc, r_uc = _call_export("C7")
            assert st_uc == 403 and "cannot be consumed" in r_uc["error"]["message"]
        calls_before_c7 = len(handler.calls)
        with patch.object(store, "upsert_effect", side_effect=ExecutionFencedError("complete fenced")):
            st_comp, r_comp = _call_export("C7")
            assert st_comp == 409 and "approval effect completion fenced" in r_comp["error"]["message"]
        assert len(handler.calls) == calls_before_c7 + 1
        eff_c7 = store.get_effect(r_c7["effect_key"])
        assert eff_c7 is not None and eff_c7.status == "started" and eff_c7.grant_consumed is True

        # 3. handle_human_ask validation, replay, fencing, and HTTP error branches!
        with pytest.raises(McpGatewayError) as e_body:
            gw.handle_human_ask(session, ["not-dict"])  # type: ignore[arg-type]
        assert e_body.value.status_code == 400
        with pytest.raises(McpGatewayError) as e_ns:
            gw.handle_human_ask(sess_no_store, {"prompt": "hi", "kind": "clarification"})
        assert e_ns.value.status_code == 501
        sess_closed = gw.register_session("exec-closed", ctx, ctx.broker, {srv_uri: manifest}, execution_store=store)
        gw.unregister_session("exec-closed")
        with pytest.raises(McpGatewayError) as e_cl:
            gw.handle_human_ask(sess_closed, {"prompt": "hi", "kind": "clarification"})
        assert e_cl.value.status_code == 401

        for bad_payload, code in (
            ({"prompt": "", "kind": "clarification"}, 400),
            ({"prompt": "hi\x00there", "kind": "clarification"}, 400),
            ({"prompt": "bad\ud800surrogate", "kind": "clarification"}, 400),
            ({"prompt": "x" * (MAX_WAIT_PROMPT_BYTES + 1), "kind": "clarification"}, 400),
            ({"prompt": "hi", "kind": "unknown_kind"}, 400),
            ({"prompt": "hi", "kind": "form", "schema": "not-obj"}, 400),
            ({"prompt": "hi", "kind": "form", "schema": {"$ref": "https://evil.example/schema.json"}}, 400),
            ({"prompt": "hi", "kind": "clarification", "ui_doc": 123}, 400),
            ({"prompt": "hi", "kind": "clarification", "context": ["not-obj"]}, 400),
            ({"prompt": "hi", "kind": "clarification", "context": {"x": float("nan")}}, 400),
            ({"prompt": "hi", "kind": "clarification", "context": {"b": "x" * (MAX_WAIT_CONTEXT_BYTES + 16)}}, 400),
            ({"prompt": "hi", "kind": "clarification", "deadline_seconds": True}, 400),
            ({"prompt": "hi", "kind": "clarification", "forbid_self_approval": "yes"}, 400),
            ({"prompt": "hi", "kind": "clarification", "required_roles": "analyst"}, 400),
            ({"prompt": "hi", "kind": "clarification", "required_roles": [f"r{i}" for i in range(65)]}, 400),
            ({"prompt": "hi", "kind": "clarification", "required_roles": [""]}, 400),
            ({"prompt": "hi", "kind": "clarification", "required_roles": ["bad\nrole"]}, 400),
            ({"prompt": "hi", "kind": "clarification", "required_roles": ["\ud800"]}, 400),
        ):
            with pytest.raises(McpGatewayError) as exc_i:
                gw.handle_human_ask(session, bad_payload)
            assert exc_i.value.status_code == code, (bad_payload, exc_i.value)

        # Auto wait_key + broken journal flush + active wait re-returns 202!
        st_auto, r_auto = gw.handle_human_ask(session, {"prompt": "Auto Q?", "kind": "clarification"})
        assert st_auto == 202 and r_auto["wait_key"] == "worker:auto:1"
        store.resolve_wait(
            r_auto["wait_id"],
            status="cancelled",
            decision="cancelled",
            response_json="{}",
            resolved_by_principal_id="user:bob",
            resolved_by_actor="bob",
        )
        with pytest.raises(McpGatewayError) as exc_colon:
            gw.handle_human_ask(session, {"prompt": "Auto Q?", "kind": "clarification", "wait_key": "auto:1"})
        assert exc_colon.value.status_code == 400  # colon forbidden in user wait_key
        st_rep_act, r_rep_act = gw.handle_human_ask(
            session, {"prompt": "Act Q?", "kind": "clarification", "wait_key": "act-1"}
        )
        assert st_rep_act == 202
        st_rep_act2, r_rep_act2 = gw.handle_human_ask(
            session, {"prompt": "Act Q?", "kind": "clarification", "wait_key": "act-1"}
        )
        assert st_rep_act2 == 202 and r_rep_act2["wait_id"] == r_rep_act["wait_id"]
        store.resolve_wait(
            r_rep_act["wait_id"],
            status="cancelled",
            decision="cancelled",
            response_json="{}",
            resolved_by_principal_id="user:bob",
            resolved_by_actor="bob",
        )

        # No-policy session uses _DEFAULT_DEADLINE_SECONDS fallback cleanly!
        ctx_plain = _make_ctx(tmp_path / "plain", policy=None, actor="alice")
        store_pl, ep_pl = _make_store_and_exec(tmp_path / "plain_db", exec_id="exec-edge-plain")
        try:
            sess_plain = gw.register_session(
                "exec-edge-plain",
                ctx_plain,
                ctx_plain.broker,
                {},
                execution_store=store_pl,
                attempt_id="att-1",
                fencing_epoch=ep_pl,
            )
            st_pl, r_pl = gw.handle_human_ask(
                sess_plain, {"prompt": "Plain Q?", "kind": "clarification", "wait_key": "pl-1"}
            )
            assert st_pl == 202
            w_pl = store_pl.get_wait(r_pl["wait_id"])
            assert w_pl is not None and w_pl.deadline_at is not None and w_pl.forbid_self_approval is False
        finally:
            ctx_plain.finish(None, status="completed")

        # Existing wait mismatch / corruption / self-approval / terminal / grant_id replay branches!
        from provrun.hitl import QuestionResponse, validate_wait_schema

        q_schema_dict, _ = validate_wait_schema(QuestionResponse)
        q_schema_json = json.dumps(q_schema_dict, sort_keys=True, separators=(",", ":"))
        base_ha = {"prompt": "Replay Q?", "kind": "clarification", "wait_key": "rep-1"}

        def _ha_wait(**overrides: Any) -> Any:
            d: dict[str, Any] = {
                "wait_id": "w-ha-1",
                "execution_id": "exec-edge-1",
                "attempt_id": "att-1",
                "fencing_epoch": epoch,
                "run_id": ctx.run_id,
                "step_seq": 1,
                "wait_key": "worker:rep-1",
                "kind": "clarification",
                "prompt_text": "Replay Q?",
                "response_schema_json": q_schema_json,
                "required_roles_json": "[]",
                "forbid_self_approval": True,
                "requested_by_principal_id": "user:alice",
                "requested_by_actor": "alice",
                "status": "answered",
                "decision": "answered",
                "grant_id": None,
                "response_json": json.dumps({"answer": "yes"}),
                "resolved_by_principal_id": "user:bob",
                "resolved_by_actor": "bob",
            }
            d.update(overrides)
            return SimpleNamespace(**d)

        for ov, expected_code, expected_msg in (
            ({"execution_id": "other-exec"}, 403, "ownership mismatch"),
            ({"kind": "form"}, 409, "previously opened with kind"),
            ({"response_schema_json": "{bad"}, 409, "invalid JSON in stored wait"),
            (
                {"response_schema_json": '{"type":"object","properties":{"x":{"type":"integer"}}}'},
                409,
                "different response schema",
            ),
            ({"prompt_text": "Different prompt"}, 409, "different prompt"),
            ({"required_roles_json": "{bad"}, 409, "invalid JSON in stored wait"),
            ({"required_roles_json": '["other"]'}, 409, "different required_roles"),
            ({"status": "active", "forbid_self_approval": False}, 403, "allows self-approval"),
            ({"status": "timed_out"}, 409, "ended with status"),
            ({"resolved_by_principal_id": "user:alice", "resolved_by_actor": "alice"}, 403, "self-approved"),
            ({"response_json": None}, 409, "no response payload"),
            ({"response_json": "{bad"}, 409, "failed validation"),
            ({"response_json": json.dumps({"answer": 12345})}, 409, "failed validation"),
        ):
            with patch.object(store, "get_wait_by_key", return_value=_ha_wait(**ov)):
                with pytest.raises(McpGatewayError) as exc_h:
                    gw.handle_human_ask(session, base_ha)
                assert exc_h.value.status_code == expected_code and expected_msg in str(exc_h.value), (ov, exc_h.value)

        with patch.object(store, "get_wait_by_key", return_value=_ha_wait(grant_id="grant-ha-1")):
            st_g, r_g = gw.handle_human_ask(session, base_ha)
            assert st_g == 200 and r_g["response"] == {"answer": "yes"}
        ha_res_evs = [
            ev
            for ev in read_events(ctx.folder / "evidence")
            if ev.type == "human_wait_resolved" and ev.data.get("grant_id") == "grant-ha-1"
        ]
        assert len(ha_res_evs) == 1
        assert "response_json" not in ha_res_evs[0].data and "prompt_text" not in ha_res_evs[0].data

        with patch.object(store, "open_wait", side_effect=ExecutionFencedError("fenced ha")):
            with pytest.raises(McpGatewayError) as exc_f:
                gw.handle_human_ask(session, {"prompt": "Fenced Q?", "kind": "clarification", "wait_key": "fen-1"})
            assert exc_f.value.status_code == 409

        # 4. HTTP server /human/ask error branches + mcp_call_main CLI error/202 branches!
        server = BrokerGatewayServer(gw, tcp_host="127.0.0.1", tcp_port=0).start()
        try:
            assert server.url is not None
            parsed = urlparse(server.url)
            ha_path = "/api/v1/broker/exec-edge-1/human/ask"

            # Unauthenticated -> 401
            st_401, _ = broker_http_request(
                "POST", ha_path, token="wrong-tok", broker_url=server.url, body={"prompt": "x"}
            )
            assert st_401 == 401

            # Raw HTTP calls: Transfer-Encoding (501), bad CL (400), oversized (413), empty (400), bad JSON (400).
            def _raw_post(body_bytes: bytes, headers: dict[str, str]) -> int:
                conn = http.client.HTTPConnection(parsed.hostname or "127.0.0.1", parsed.port or 80, timeout=5)
                try:
                    conn.request("POST", ha_path, body=body_bytes, headers=headers)
                    resp = conn.getresponse()
                    resp.read()
                    return resp.status
                finally:
                    conn.close()

            auth_h = {"Authorization": f"Bearer {session.bearer_token}"}
            assert _raw_post(b"{}", {**auth_h, "Transfer-Encoding": "chunked"}) == 501
            assert _raw_post(b"", {**auth_h, "Content-Length": "not-an-int"}) == 400
            assert _raw_post(b"", {**auth_h, "Content-Length": str(10 * 1024 * 1024)}) == 413
            assert _raw_post(b"", {**auth_h, "Content-Length": "0"}) == 400
            assert _raw_post(b"{bad", {**auth_h, "Content-Length": "4"}) == 400

            # mcp_call_main human CLI argument validation & 202 exit code for MCP tool!
            cli_env = {
                "PROVRUN_EXECUTION_ID": "exec-edge-1",
                "PROVRUN_BROKER_URL": server.url,
                "PROVRUN_BROKER_TOKEN": session.bearer_token,
            }
            for bad_argv in (
                ["human"],
                ["human", "bogus"],
                ["human", "ask", "--prompt", "x", "--schema", "{bad"],
                ["human", "ask", "--prompt", "x", "--schema", "[]"],
                ["human", "ask", "--prompt", "x", "--context", "{bad"],
                ["human", "ask", "--prompt", "x", "--context", "[]"],
                ["human", "ask", "--prompt", "x", "--deadline-seconds", "abc"],
                ["human", "ask", "--prompt", "x", "--unknown-flag"],
                ["human", "ask", "--kind", "clarification"],
                ["human", "ask", "--prompt", "x", "--kind", "approval"],
            ):
                assert mcp_call_main(bad_argv, env=cli_env, stdout=io.StringIO(), stderr=io.StringIO()) == 1

            out_202 = io.StringIO()
            rc_202 = mcp_call_main(
                ["sql-write", "export_payouts", "--arg", "batch=CLI202"],
                env=cli_env,
                stdout=out_202,
                stderr=io.StringIO(),
            )
            assert rc_202 == EXIT_CODE_PAUSED
            assert json.loads(out_202.getvalue())["status"] == "waiting_human"
        finally:
            server.close()
    finally:
        ctx.finish(None, status="completed")


def test_stage2b3_round1_regressions_concurrency_stacking_and_parity(tmp_path: Path) -> None:
    """Round 1 regressions: standalone CLI, provrun_tools parity, stacked profiles, concurrency, and hardening."""
    from concurrent.futures import ThreadPoolExecutor
    from datetime import UTC, datetime

    # 1. Non-HITL BrokerGateway traffic keeps pydantic and logfire completely unimported!
    lazy_probe = subprocess.run(
        [
            sys.executable,
            "-c",
            "import sys, tempfile\n"
            "from pathlib import Path\n"
            "from provcat.mcp import McpManifest, McpPolicyConfig\n"
            "from provevi.profiles import compile_profile_policy\n"
            "from provrun import BrokerGateway, BuiltinMcpHandler, ProvcatResolver, ResourceBroker, RunContext\n"
            "class H(BuiltinMcpHandler):\n"
            "    def list_tools(self, s, m): return [{'name':'ping'}]\n"
            "    def call_tool(self, s, m, t, a): return {'ok': True}\n"
            "with tempfile.TemporaryDirectory() as td:\n"
            "    pol = compile_profile_policy({'access': {'allowed_mcp_servers': ['mcp://acme/fin/dev/ro']}})\n"
            "    ctx = RunContext.open(org='acme', domain='fin', env='dev', actor='a', runs_root=Path(td)/'r', "
            "broker=ResourceBroker(allow=['mcp://acme/fin/dev/'], profile=pol), resolver=ProvcatResolver(None))\n"
            "    gw = BrokerGateway(builtin_handlers={'h': H()})\n"
            "    m = McpManifest(\n"
            "        name='ro', kind='builtin_mcp', builtin='h',\n"
            "        policy=McpPolicyConfig(read_only=True, allowed_tools=('ping',)),\n"
            "    )\n"
            "    s = gw.register_session('e1', ctx, ctx.broker, {'mcp://acme/fin/dev/ro': m})\n"
            "    req = {'jsonrpc':'2.0','id':1,'method':'tools/call',"
            "'params':{'name':'ping','arguments':{},'_meta':{'server':'mcp://acme/fin/dev/ro'}}}\n"
            "    st, r = gw.handle_jsonrpc(s, req)\n"
            "    ctx.finish(None, status='completed')\n"
            "    assert st == 200 and r['result'] == {'ok': True}\n"
            "assert 'pydantic' not in sys.modules and 'logfire' not in sys.modules\n",
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    assert lazy_probe.returncode == 0, lazy_probe.stderr

    # 2. write_worker_resume_files preserves restrictive 0o500 directory permissions (never widens to 0o555/0o755)!
    if os.name == "posix":
        strict_dir = tmp_path / "strict_500_input"
        strict_dir.mkdir(mode=0o500)
        strict_dir.chmod(0o500)
        written_500 = write_worker_resume_files(strict_dir, checkpoint={"ok": 1}, wait_response={"ans": 2})
        assert stat.S_IMODE(strict_dir.stat().st_mode) == 0o500
        assert stat.S_IMODE(written_500["_checkpoint.json"].stat().st_mode) == 0o444
        strict_dir.chmod(0o700)

    # 3. Stacked multi-profile monotonicity: roles intersection, disjoint failure, OR fsa, MIN deadline, L4.
    outer_pol = compile_profile_policy(
        {
            "access": {"allowed_mcp_servers": ["mcp://acme/fin/dev/sql-write"], "db_read_only": False},
            "human_in_loop": {
                "enabled": True,
                "default_deadline_seconds": 3600,
                "forbid_self_approval": False,
                "approval_rules": [
                    {
                        "id": "outer-rule",
                        "mcp_server": "sql-write",
                        "tools": ["export_*"],
                        "required_roles": ["compliance", "systems"],
                        "deadline_seconds": 1200,
                    }
                ],
            },
        }
    )
    inner_pol = compile_profile_policy(
        {
            "access": {"allowed_mcp_servers": ["mcp://acme/fin/dev/sql-write"], "db_read_only": False},
            "human_in_loop": {
                "enabled": True,
                "default_deadline_seconds": 900,
                "forbid_self_approval": True,
                "approval_rules": [
                    {
                        "id": "inner-rule",
                        "mcp_server": "sql-write",
                        "tools": ["export_*"],
                        "required_roles": ["systems", "audit"],
                        "deadline_seconds": 600,
                    }
                ],
            },
        }
    )
    stacked_broker = ResourceBroker(allow=["mcp://acme/fin/dev/"], profile=outer_pol).with_profile(inner_pol)
    ctx_stack = RunContext.open(
        org="acme",
        domain="fin",
        env="dev",
        actor="alice",
        runs_root=tmp_path / "runs_stack",
        broker=stacked_broker,
        resolver=ProvcatResolver(None),
    )
    store_s, ep_s = _make_store_and_exec(tmp_path / "db_stack", exec_id="exec-stack-1")
    journal_s = LocalFileJournalBackend(tmp_path / "journal_stack")
    handler_s = _EchoMcpHandler()
    gw_s = BrokerGateway(builtin_handlers={"echo_mcp": handler_s})
    srv_uri = "mcp://acme/fin/dev/sql-write"
    manifest_w = _make_mcp_manifest("sql-write", read_only=False, delivery_semantics="unsafe_to_retry")
    try:
        sess_s = gw_s.register_session(
            "exec-stack-1",
            ctx_stack,
            ctx_stack.broker,
            {srv_uri: manifest_w},
            execution_store=store_s,
            attempt_id="att-stack",
            fencing_epoch=ep_s,
            journal=journal_s,
            requested_by_principal_id="user:alice",
            requested_by_actor="alice",
        )
        # /human/ask enforces stacked OR forbid_self_approval=True and MIN deadline=900, creating 0 waits on rejection!
        with pytest.raises(McpGatewayError) as exc_dl:
            gw_s.handle_human_ask(sess_s, {"prompt": "Q?", "kind": "clarification", "deadline_seconds": 1000})
        assert exc_dl.value.status_code == 403 and "exceeds profile" in str(exc_dl.value)
        with pytest.raises(McpGatewayError) as exc_fsa:
            gw_s.handle_human_ask(sess_s, {"prompt": "Q?", "kind": "clarification", "forbid_self_approval": False})
        assert exc_fsa.value.status_code == 403 and "cannot weaken" in str(exc_fsa.value)
        assert store_s.list_waits(execution_id="exec-stack-1") == []

        # Tool interception intersects required_roles -> ["systems"], MIN deadline=600, OR forbid_self_approval=True.
        before_t = datetime.now(UTC)
        st_ov, r_ov = gw_s.handle_jsonrpc(
            sess_s,
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {"name": "export_payouts", "arguments": {"batch": "OV1"}, "_meta": {"server": srv_uri}},
            },
        )
        assert st_ov == 202 and handler_s.calls == []
        w_ov = store_s.get_wait(r_ov["wait_id"])
        assert w_ov is not None
        assert json.loads(w_ov.required_roles_json) == ["systems"]
        assert w_ov.policy_rule is not None
        assert set(w_ov.policy_rule.split(",")) == {"outer-rule", "inner-rule"} and w_ov.kind == "approval"
        assert w_ov.attempt_id == "att-stack" and w_ov.fencing_epoch == ep_s and w_ov.forbid_self_approval is True
        assert w_ov.deadline_at is not None
        delta_s = (datetime.fromisoformat(w_ov.deadline_at.replace("Z", "+00:00")) - before_t).total_seconds()
        assert 550 <= delta_s <= 650

        # Self-approval matrix: principal-only match & actor-only match both rejected!
        store_s.resolve_wait(
            w_ov.wait_id,
            status="approved",
            decision="approved",
            response_json=json.dumps({"approved": True, "comment": "self-p", "conditions": []}),
            resolved_by_principal_id="user:alice",
            resolved_by_actor="other-actor",
            grant_id="grant-sp",
        )
        st_sp, r_sp = gw_s.handle_jsonrpc(
            sess_s,
            {
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {"name": "export_payouts", "arguments": {"batch": "OV1"}, "_meta": {"server": srv_uri}},
            },
        )
        assert st_sp == 403 and "self-approved" in r_sp["error"]["message"] and handler_s.calls == []

        with patch.object(
            store_s,
            "get_wait_by_key",
            return_value=SimpleNamespace(
                **{
                    **w_ov.__dict__,
                    "status": "approved",
                    "decision": "approved",
                    "grant_id": "grant-sa",
                    "response_json": json.dumps({"approved": True, "comment": "self-a", "conditions": []}),
                    "resolved_by_principal_id": "user:other",
                    "resolved_by_actor": "alice",
                }
            ),
        ):
            st_sa, r_sa = gw_s.handle_jsonrpc(
                sess_s,
                {
                    "jsonrpc": "2.0",
                    "id": 3,
                    "method": "tools/call",
                    "params": {"name": "export_payouts", "arguments": {"batch": "OV1"}, "_meta": {"server": srv_uri}},
                },
            )
            assert st_sa == 403 and "self-approved" in r_sa["error"]["message"] and handler_s.calls == []

        # Disjoint roles across stacked profiles -> 403, handler.calls unchanged!
        disjoint_pol = compile_profile_policy(
            {
                "access": {"allowed_mcp_servers": ["mcp://acme/fin/dev/sql-write"], "db_read_only": False},
                "human_in_loop": {
                    "enabled": True,
                    "approval_rules": [
                        {
                            "id": "disj-rule",
                            "mcp_server": "sql-write",
                            "tools": ["export_*"],
                            "required_roles": ["legal"],
                        }
                    ],
                },
            }
        )
        disj_broker = stacked_broker.with_profile(disjoint_pol)
        sess_disj = gw_s.register_session(
            "exec-stack-disj",
            ctx_stack,
            disj_broker,
            {srv_uri: manifest_w},
            execution_store=store_s,
            fencing_epoch=ep_s,
        )
        st_dj, r_dj = gw_s.handle_jsonrpc(
            sess_disj,
            {
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": {"name": "export_payouts", "arguments": {"batch": "DJ"}, "_meta": {"server": srv_uri}},
            },
        )
        assert st_dj == 403 and "disjoint required_roles" in r_dj["error"]["message"] and handler_s.calls == []

        # 4. Concurrent double-call race on a single-use approval grant -> upstream called EXACTLY ONCE!
        st_race, r_race = gw_s.handle_jsonrpc(
            sess_s,
            {
                "jsonrpc": "2.0",
                "id": 5,
                "method": "tools/call",
                "params": {"name": "export_payouts", "arguments": {"batch": "RACE1"}, "_meta": {"server": srv_uri}},
            },
        )
        assert st_race == 202
        store_s.resolve_wait(
            r_race["wait_id"],
            status="approved",
            decision="approved",
            response_json=json.dumps({"approved": True, "comment": "go", "conditions": []}),
            resolved_by_principal_id="user:bob",
            resolved_by_actor="bob",
            grant_id="grant-race-1",
        )
        import threading

        rpc_race = {
            "jsonrpc": "2.0",
            "id": 6,
            "method": "tools/call",
            "params": {"name": "export_payouts", "arguments": {"batch": "RACE1"}, "_meta": {"server": srv_uri}},
        }
        race_barrier = threading.Barrier(2, timeout=5.0)
        orig_claim = store_s.claim_effect_start

        def _barrier_claim(rec: Any) -> Any:
            race_barrier.wait()
            return orig_claim(rec)

        with patch.object(store_s, "claim_effect_start", side_effect=_barrier_claim):
            with ThreadPoolExecutor(max_workers=2) as pool:
                f1 = pool.submit(gw_s.handle_jsonrpc, sess_s, rpc_race)
                f2 = pool.submit(gw_s.handle_jsonrpc, sess_s, rpc_race)
                statuses = sorted([f1.result()[0], f2.result()[0]])
        assert statuses == [200, 403] and len(handler_s.calls) == 1
        eff_race = store_s.get_effect(r_race["effect_key"])
        assert eff_race is not None and eff_race.status == "completed" and eff_race.grant_consumed is True
        assert eff_race.response_sha256 is not None and len(eff_race.response_sha256) == 64

        # Verify scrubbing across all HITL evidence events on ctx_stack (no secrets/prompts in data).
        for ev in read_events(ctx_stack.folder / "evidence"):
            if ev.type in (
                "human_wait_opened",
                "human_approval_requested",
                "human_wait_resolved",
                "human_approval_granted",
            ):
                assert "prompt_text" not in ev.data
                assert "context_json" not in ev.data
                assert "response_json" not in ev.data

        # 5. Deeply nested tool args (depth 20) fall back to compact context_json -> HTTP 202 (no 500 or orphan).
        deep: dict[str, Any] = {"leaf": 1}
        for _ in range(20):
            deep = {"nested": deep}
        st_deep, r_deep = gw_s.handle_jsonrpc(
            sess_s,
            {
                "jsonrpc": "2.0",
                "id": 7,
                "method": "tools/call",
                "params": {"name": "export_payouts", "arguments": deep, "_meta": {"server": srv_uri}},
            },
        )
        assert st_deep == 202 and r_deep["status"] == "waiting_human"
        w_deep = store_s.get_wait(r_deep["wait_id"])
        assert w_deep is not None and "arguments" not in json.loads(w_deep.context_json)
        store_s.resolve_wait(
            w_deep.wait_id,
            status="approved",
            decision="approved",
            response_json=json.dumps({"approved": True, "comment": "ok", "conditions": []}),
            resolved_by_principal_id="user:bob",
            resolved_by_actor="bob",
            grant_id="grant-deep",
        )
        # _emit_observed failure after claim_effect_start transitions effect out of 'started' to 'ambiguous'!
        orig_emit = gw_s._emit_observed

        def _fail_on_resolved(s: Any, event_type: str, *a: Any, **kw: Any) -> Any:
            if event_type == "human_wait_resolved":
                raise McpGatewayError("session closing", status_code=401)
            return orig_emit(s, event_type, *a, **kw)

        with patch.object(gw_s, "_emit_observed", side_effect=_fail_on_resolved):
            st_em, _ = gw_s.handle_jsonrpc(
                sess_s,
                {
                    "jsonrpc": "2.0",
                    "id": 8,
                    "method": "tools/call",
                    "params": {"name": "export_payouts", "arguments": deep, "_meta": {"server": srv_uri}},
                },
            )
            assert st_em == 401
        eff_deep = store_s.get_effect(r_deep["effect_key"])
        assert eff_deep is not None and eff_deep.status == "ambiguous" and eff_deep.grant_consumed is True
    finally:
        ctx_stack.finish(None, status="completed")

    # 6. Non-McpGatewayError RuntimeError transitions idempotent_with_key -> failed (no ambiguous event).
    class _CrashHandler(BuiltinMcpHandler):
        def list_tools(self, session: Any, manifest: McpManifest) -> list[dict[str, Any]]:
            del session, manifest
            return [{"name": "export_payouts"}]

        def call_tool(
            self, session: Any, manifest: McpManifest, tool_name: str, arguments: dict[str, Any]
        ) -> dict[str, Any]:
            del session, manifest, tool_name, arguments
            raise RuntimeError("boom unexpected")

    ctx_cr = _make_ctx(tmp_path / "cr", policy=outer_pol, actor="alice")
    store_cr, ep_cr = _make_store_and_exec(tmp_path / "db_cr", exec_id="exec-crash-1")
    gw_cr = BrokerGateway(builtin_handlers={"echo_mcp": _CrashHandler()})
    man_idem = _make_mcp_manifest("sql-write", read_only=False, delivery_semantics="idempotent_with_key")
    try:
        sess_cr = gw_cr.register_session(
            "exec-crash-1",
            ctx_cr,
            ctx_cr.broker,
            {srv_uri: man_idem},
            execution_store=store_cr,
            attempt_id="att-cr",
            fencing_epoch=ep_cr,
        )
        st_cr1, r_cr1 = gw_cr.handle_jsonrpc(
            sess_cr,
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {"name": "export_payouts", "arguments": {"batch": "CR1"}, "_meta": {"server": srv_uri}},
            },
        )
        assert st_cr1 == 202
        # forbid_self_approval=False on outer_pol allows self-approval cleanly!
        store_cr.resolve_wait(
            r_cr1["wait_id"],
            status="approved",
            decision="approved",
            response_json=json.dumps({"approved": True, "comment": "self-ok", "conditions": []}),
            resolved_by_principal_id="actor:alice",
            resolved_by_actor="alice",
            grant_id="grant-cr1",
        )
        with pytest.raises(RuntimeError, match="boom unexpected"):
            gw_cr.call_tool(sess_cr, tool_name="export_payouts", arguments={"batch": "CR1"}, server=srv_uri)
        eff_cr = store_cr.get_effect(r_cr1["effect_key"])
        assert eff_cr is not None and eff_cr.status == "failed" and eff_cr.grant_consumed is True
        assert not [ev for ev in read_events(ctx_cr.folder / "evidence") if ev.type == "unsafe_effect_ambiguous"]
    finally:
        ctx_cr.finish(None, status="completed")

    # 7. L4_APPROVED_HIGH_IMPACT_ACTION: read_only=True bypasses L4; mutating pauses -> approves -> consumes grant!
    l4_pol = compile_profile_policy(
        {
            "access": {
                "allowed_mcp_servers": ["mcp://acme/fin/dev/sql-write", "mcp://acme/fin/dev/sql-ro"],
                "db_read_only": False,
            },
            "authority": {"default_level": "L4_APPROVED_HIGH_IMPACT_ACTION"},
        }
    )
    ctx_l4 = _make_ctx(tmp_path / "l4", policy=l4_pol, actor="alice")
    store_l4, ep_l4 = _make_store_and_exec(tmp_path / "db_l4", exec_id="exec-l4-full")
    h_l4 = _EchoMcpHandler()
    gw_l4 = BrokerGateway(builtin_handlers={"echo_mcp": h_l4})
    ro_uri = "mcp://acme/fin/dev/sql-ro"
    try:
        sess_l4 = gw_l4.register_session(
            "exec-l4-full",
            ctx_l4,
            ctx_l4.broker,
            {
                srv_uri: _make_mcp_manifest("sql-write", read_only=False),
                ro_uri: _make_mcp_manifest("sql-ro", read_only=True),
            },
            execution_store=store_l4,
            attempt_id="att-l4",
            fencing_epoch=ep_l4,
        )
        # read_only=True bypasses L4 gate immediately!
        st_ro, r_ro = gw_l4.handle_jsonrpc(
            sess_l4,
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {"name": "read_balance", "arguments": {"acct": "1"}, "_meta": {"server": ro_uri}},
            },
        )
        assert st_ro == 200 and r_ro["result"]["tool"] == "read_balance" and len(h_l4.calls) == 1

        # Mutating server triggers L4 202, does NOT invoke upstream, then succeeds after approval!
        st_mut, r_mut = gw_l4.handle_jsonrpc(
            sess_l4,
            {
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {"name": "read_balance", "arguments": {"acct": "2"}, "_meta": {"server": srv_uri}},
            },
        )
        assert st_mut == 202 and r_mut["policy_rule"] == "L4_APPROVED_HIGH_IMPACT_ACTION" and len(h_l4.calls) == 1
        store_l4.resolve_wait(
            r_mut["wait_id"],
            status="approved",
            decision="approved",
            response_json=json.dumps({"approved": True, "comment": "l4-ok", "conditions": []}),
            resolved_by_principal_id="user:bob",
            resolved_by_actor="bob",
            grant_id="grant-l4",
        )
        st_mut2, r_mut2 = gw_l4.handle_jsonrpc(
            sess_l4,
            {
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {"name": "read_balance", "arguments": {"acct": "2"}, "_meta": {"server": srv_uri}},
            },
        )
        assert st_mut2 == 200 and r_mut2["result"]["tool"] == "read_balance" and len(h_l4.calls) == 2
        eff_l4 = store_l4.get_effect(r_mut["effect_key"])
        assert eff_l4 is not None and eff_l4.status == "completed" and eff_l4.grant_consumed is True
    finally:
        ctx_l4.finish(None, status="completed")

    # 8. Standalone /tools/bin/mcp-call & provrun_tools.py 202/200 parity + --schema/--context regression.
    ctx_p = _make_ctx(tmp_path / "parity", policy=inner_pol, actor="alice")
    store_p, ep_p = _make_store_and_exec(tmp_path / "db_parity", exec_id="exec-parity-1")
    journal_p = LocalFileJournalBackend(tmp_path / "journal_parity")
    h_p = _EchoMcpHandler()
    gw_p = BrokerGateway(builtin_handlers={"echo_mcp": h_p})
    sess_p = gw_p.register_session(
        "exec-parity-1",
        ctx_p,
        ctx_p.broker,
        {srv_uri: manifest_w},
        execution_store=store_p,
        attempt_id="att-p",
        fencing_epoch=ep_p,
        journal=journal_p,
        requested_by_principal_id="user:alice",
        requested_by_actor="alice",
    )
    server_p = BrokerGatewayServer(gw_p, tcp_host="127.0.0.1", tcp_port=0).start()
    try:
        assert server_p.url is not None
        tools_dir = tmp_path / "tools_parity"
        stage_tools_root(tools_dir, tool_index=gw_p.snapshot_tools_index(sess_p))
        sub_env = {
            **os.environ,
            "PROVRUN_EXECUTION_ID": "exec-parity-1",
            "PROVRUN_BROKER_URL": server_p.url,
            "PROVRUN_BROKER_TOKEN": sess_p.bearer_token,
            "PYTHONPATH": str(tools_dir / "py"),
        }
        form_schema = {
            "type": "object",
            "properties": {"account": {"type": "string"}},
            "required": ["account"],
            "additionalProperties": False,
        }
        # Standalone mcp-call human ask with all flags -> HTTP 202 -> exit 75 (no NameError).
        before_cli_ha = datetime.now(UTC)
        p_cli_ha = subprocess.run(
            [
                str(tools_dir / "bin" / "mcp-call"),
                "human",
                "ask",
                "--prompt",
                "Standalone Form?",
                "--kind",
                "form",
                "--schema",
                json.dumps(form_schema),
                "--ui-doc",
                '# Pick\n<Field name="account" label="Account" />',
                "--context",
                json.dumps({"batch": 7}),
                "--wait-key",
                "sa-form-1",
                "--deadline-seconds",
                "300",
                "--required-role",
                "analyst",
                "--forbid-self-approval",
            ],
            env=sub_env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert p_cli_ha.returncode == EXIT_CODE_PAUSED, p_cli_ha.stderr
        ha_out = json.loads(p_cli_ha.stdout)
        assert ha_out["status"] == "waiting_human" and ha_out["wait_key"] == "worker:sa-form-1"
        w_sa = store_p.get_wait(ha_out["wait_id"])
        assert w_sa is not None and w_sa.ui_doc_text == '# Pick\n<Field name="account" label="Account" />'
        assert w_sa.ui_doc_ast_json is not None and w_sa.deadline_at is not None
        dl_sa = (datetime.fromisoformat(w_sa.deadline_at.replace("Z", "+00:00")) - before_cli_ha).total_seconds()
        assert 250 <= dl_sa <= 350
        assert json.loads(w_sa.context_json) == {"batch": 7}
        assert json.loads(w_sa.required_roles_json) == ["analyst"] and w_sa.forbid_self_approval is True
        assert w_sa.requested_by_principal_id == "user:alice" and w_sa.requested_by_actor == "alice"
        assert journal_p.read_since("exec-parity-1", after_seq=0)  # journal outbox flushed!
        store_p.resolve_wait(
            w_sa.wait_id,
            status="answered",
            decision="answered",
            response_json=json.dumps({"account": "ACC-9"}),
            resolved_by_principal_id="user:bob",
            resolved_by_actor="bob",
        )

        # provrun_tools.human.ask() with model_json_schema() + all kwargs forwards every field to WaitRecord.
        before_sdk_ha = datetime.now(UTC)
        p_sdk_ha = subprocess.run(
            [
                sys.executable,
                "-c",
                "import json, sys, provrun_tools as t\n"
                "class M:\n"
                "    @classmethod\n"
                "    def model_json_schema(cls):\n"
                "        return {'type':'object','properties':{'account':{'type':'string'}},"
                "'required':['account'],'additionalProperties':False}\n"
                "try:\n"
                "    t.human.ask('SDK Form?', kind='form', schema=M, ui_doc='# H\\n<Field name=\"account\" />', "
                "context={'k': 1}, wait_key='sdk-f1', deadline_seconds=300, "
                "required_roles=['ops'], forbid_self_approval=True)\n"
                "except t.HumanWaitPaused as exc:\n"
                "    out = {'code': exc.code, 'wait_id': exc.wait_id, 'wait_key': exc.wait_key, 'kind': exc.kind}\n"
                "    print(json.dumps(out))\n"
                "    raise\n",
            ],
            env=sub_env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert p_sdk_ha.returncode == EXIT_CODE_PAUSED, p_sdk_ha.stderr
        sdk_info = json.loads(p_sdk_ha.stdout)
        assert sdk_info["code"] == 75 and sdk_info["wait_key"] == "worker:sdk-f1" and sdk_info["kind"] == "form"
        w_sdk = store_p.get_wait(sdk_info["wait_id"])
        assert w_sdk is not None and w_sdk.prompt_text == "SDK Form?"
        assert w_sdk.ui_doc_text == '# H\n<Field name="account" />' and w_sdk.ui_doc_ast_json is not None
        assert json.loads(w_sdk.context_json) == {"k": 1}
        assert json.loads(w_sdk.required_roles_json) == ["ops"] and w_sdk.forbid_self_approval is True
        assert w_sdk.deadline_at is not None
        dl_sdk = (datetime.fromisoformat(w_sdk.deadline_at.replace("Z", "+00:00")) - before_sdk_ha).total_seconds()
        assert 250 <= dl_sdk <= 350
        store_p.resolve_wait(
            sdk_info["wait_id"],
            status="cancelled",
            decision="cancelled",
            response_json="{}",
            resolved_by_principal_id="user:bob",
            resolved_by_actor="bob",
        )

        # provrun_tools.mcp.call() 202 raises HumanWaitPaused with effect_key; standalone mcp-call replays 200.
        p_sdk_mcp = subprocess.run(
            [
                sys.executable,
                "-c",
                "import json, provrun_tools as t\n"
                "try:\n"
                "    t.mcp.call('sql-write', 'export_payouts', {'batch': 'P202'})\n"
                "except t.HumanWaitPaused as exc:\n"
                "    out = {'wait_id': exc.wait_id, 'wait_key': exc.wait_key, "
                "'effect_key': exc.effect_key, 'kind': exc.kind}\n"
                "    print(json.dumps(out))\n"
                "    raise\n",
            ],
            env=sub_env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert p_sdk_mcp.returncode == EXIT_CODE_PAUSED, p_sdk_mcp.stderr
        sdk_mcp_info = json.loads(p_sdk_mcp.stdout)
        assert sdk_mcp_info["effect_key"] and sdk_mcp_info["wait_key"].startswith("policy:") and h_p.calls == []
        store_p.resolve_wait(
            sdk_mcp_info["wait_id"],
            status="approved",
            decision="approved",
            response_json=json.dumps({"approved": True, "comment": "ok", "conditions": []}),
            resolved_by_principal_id="user:bob",
            resolved_by_actor="bob",
            grant_id="grant-p202",
        )
        p_cli_200 = subprocess.run(
            [str(tools_dir / "bin" / "mcp-call"), "sql-write", "export_payouts", "--arg", "batch=P202"],
            env=sub_env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert p_cli_200.returncode == 0, p_cli_200.stderr
        assert json.loads(p_cli_200.stdout)["tool"] == "export_payouts" and len(h_p.calls) == 1
        eff_p = store_p.get_effect(sdk_mcp_info["effect_key"])
        assert eff_p is not None and eff_p.status == "completed" and eff_p.grant_consumed is True

        # 9. CodeSandboxSession: timed_out=True, wrong attempt_id, wrong fencing_epoch, and long store_execution_id!
        long_cs_id = "exec-cs-" + "q" * 75
        store_cs, ep_cs = _make_store_and_exec(tmp_path / "db_cs_extra", exec_id=long_cs_id)
        store_cs.open_wait(
            WaitRecord(
                wait_id="wait-cs-long",
                execution_id=long_cs_id,
                attempt_id="att-cs",
                fencing_epoch=ep_cs,
                run_id=ctx_p.run_id,
                step_seq=1,
                wait_key="worker:cs-long",
                kind="form",
                prompt_text="p",
                response_schema_json='{"type":"object"}',
                requested_by_principal_id="user:alice",
                requested_by_actor="alice",
                status="active",
            )
        )
        for label, att_val, ep_val, do_timeout, expect_paused in (
            ("long_ok", "att-cs", ep_cs, False, True),
            ("wrong_att", "att-WRONG", ep_cs, False, False),
            ("wrong_ep", "att-cs", ep_cs + 1, False, False),
            ("timed_out", "att-cs", ep_cs, True, False),
        ):
            base = tmp_path / f"cs_{label}"
            for d in ("input", "output", "scratch"):
                (base / d).mkdir(parents=True, exist_ok=True)
            rs = RunSpec(
                run_id=ctx_p.run_id,
                execution_id=long_cs_id,
                inputs=[],
                input_dir=base / "input",
                output_dir=base / "output",
                scratch_dir=base / "scratch",
            )
            stub_bs = SimpleNamespace(
                execution_id="run-hashed-short",
                execution_store=store_cs,
                fencing_epoch=ep_val,
                effective_store_execution_id=lambda _id=long_cs_id: _id,
                effective_attempt_id=lambda _a=att_val: _a,
                set_active_code_turn=lambda _t: None,
            )
            cs_x = CodeSandboxSession(rs, runtime_kind="bwrap", broker_session=stub_bs)
            cs_x._started = True
            cs_x._resolved_bwrap_bin = "/usr/bin/bwrap"
            cs_x._turns_dir = base / "turns"
            cs_x._turns_dir.mkdir()
            (rs.scratch_dir / "turns").mkdir(exist_ok=True)

            class _TurnP:
                def __init__(self, slow: bool) -> None:
                    self._slow = slow
                    self._slept = False
                    self.returncode = 75
                    self.pid = 999998
                    self.stdout = asyncio.StreamReader()
                    self.stdout.feed_eof()
                    self.stderr = asyncio.StreamReader()
                    self.stderr.feed_eof()

                async def wait(self) -> int:
                    if self._slow and not self._slept:
                        self._slept = True
                        raise asyncio.TimeoutError
                    return self.returncode

                def kill(self) -> None:
                    self.returncode = 75

            async def _spawn_x(*_a: Any, _slow: bool = do_timeout, **_kw: Any) -> _TurnP:
                return _TurnP(_slow)

            with (
                patch.object(cs_x, "_build_local_turn_command", return_value=(["/bin/true"], {})),
                patch("provrun.code_sandbox.asyncio.create_subprocess_exec", side_effect=_spawn_x),
                patch("provrun.code_sandbox.os.killpg"),
            ):
                res_x = asyncio.run(cs_x.execute("turn_1", "pass", "python", timeout_s=0.05))
                assert res_x.paused is expect_paused, label
                if expect_paused:
                    assert res_x.wait_id == "wait-cs-long"
    finally:
        server_p.close()
        ctx_p.finish(None, status="completed")

    # 10. Round 2 regressions: monotonic forbid_self_approval on replay & WorkflowBackend code+pkg exit-75 pause!
    ctx_fsa = _make_ctx(tmp_path / "r2_fsa", policy=outer_pol, actor="alice")
    store_fsa, ep_fsa = _make_store_and_exec(tmp_path / "db_r2_fsa", exec_id="exec-r2-fsa")
    h_fsa = _EchoMcpHandler()
    gw_fsa = BrokerGateway(builtin_handlers={"echo_mcp": h_fsa})
    try:
        sess_fsa = gw_fsa.register_session(
            "exec-r2-fsa",
            ctx_fsa,
            ctx_fsa.broker,
            {srv_uri: manifest_w},
            execution_store=store_fsa,
            attempt_id="att-fsa",
            fencing_epoch=ep_fsa,
            requested_by_principal_id="user:alice",
            requested_by_actor="alice",
        )
        # Under forbid_self_approval=False profile, open /human/ask with forbid_self_approval=True.
        st_f, r_f = gw_fsa.handle_human_ask(
            sess_fsa,
            {"prompt": "No self?", "kind": "clarification", "wait_key": "fsa-1", "forbid_self_approval": True},
        )
        assert st_f == 202
        w_f = store_fsa.get_wait(r_f["wait_id"])
        assert w_f is not None and w_f.forbid_self_approval is True
        # Active wait cannot be downgraded to forbid_self_approval=False!
        with pytest.raises(McpGatewayError) as exc_down:
            gw_fsa.handle_human_ask(
                sess_fsa,
                {"prompt": "No self?", "kind": "clarification", "wait_key": "fsa-1", "forbid_self_approval": False},
            )
        assert exc_down.value.status_code == 403 and "cannot weaken" in str(exc_down.value)
        # Self-resolve wait -> replay BOTH omitting forbid_self_approval AND passing False MUST fail with 403!
        store_fsa.resolve_wait(
            w_f.wait_id,
            status="answered",
            decision="answered",
            response_json=json.dumps({"answer": "self"}),
            resolved_by_principal_id="user:alice",
            resolved_by_actor="alice",
        )
        with pytest.raises(McpGatewayError) as exc_omit:
            gw_fsa.handle_human_ask(sess_fsa, {"prompt": "No self?", "kind": "clarification", "wait_key": "fsa-1"})
        assert exc_omit.value.status_code == 403 and "self-approved" in str(exc_omit.value)
        with pytest.raises(McpGatewayError) as exc_false:
            gw_fsa.handle_human_ask(
                sess_fsa,
                {"prompt": "No self?", "kind": "clarification", "wait_key": "fsa-1", "forbid_self_approval": False},
            )
        assert exc_false.value.status_code == 403 and "cannot weaken" in str(exc_false.value)

        # Tool approval wait opened under forbid_self_approval=True (inner_pol) persists True in SQLite,
        # and still blocks self-approval when replayed through a loosened forbid_self_approval=False session!
        ctx_strict_ta = _make_ctx(tmp_path / "r2_fsa_strict", policy=inner_pol, actor="alice")
        try:
            sess_strict_ta = gw_fsa.register_session(
                "exec-r2-fsa-strict",
                ctx_strict_ta,
                ctx_strict_ta.broker,
                {srv_uri: manifest_w},
                execution_store=store_fsa,
                store_execution_id="exec-r2-fsa",
                attempt_id="att-fsa",
                fencing_epoch=ep_fsa,
                requested_by_principal_id="user:alice",
                requested_by_actor="alice",
            )
            st_ta, r_ta = gw_fsa.handle_jsonrpc(
                sess_strict_ta,
                {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "tools/call",
                    "params": {"name": "export_payouts", "arguments": {"batch": "FSA-T"}, "_meta": {"server": srv_uri}},
                },
            )
            assert st_ta == 202
            stored_ta = store_fsa.get_wait(r_ta["wait_id"])
            assert stored_ta is not None and stored_ta.forbid_self_approval is True
            store_fsa.resolve_wait(
                r_ta["wait_id"],
                status="approved",
                decision="approved",
                response_json=json.dumps({"approved": True, "comment": "self", "conditions": []}),
                resolved_by_principal_id="user:alice",
                resolved_by_actor="alice",
                grant_id="grant-self-ta",
            )
            # Replay through loosened outer_pol (forbid_self_approval=False) without mocking SQLite!
            st_tb, r_tb = gw_fsa.handle_jsonrpc(
                sess_fsa,
                {
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "tools/call",
                    "params": {
                        "name": "export_payouts",
                        "arguments": {"batch": "FSA-T"},
                        "_meta": {"server": srv_uri},
                    },
                },
            )
            assert st_tb == 403 and "self-approved" in r_tb["error"]["message"] and h_fsa.calls == []
        finally:
            ctx_strict_ta.finish(None, status="completed")
    finally:
        ctx_fsa.finish(None, status="completed")

    # WorkflowBackend code+pkg worker (80-char execution_id) calls provrun_tools.human.ask() -> pauses via exit 75!
    from provrun.code_pkg import LocalUvRuntime

    long_wf_exec = "exec-codepkg-" + "w" * 67
    store_cw, ep_cw = _make_store_and_exec(tmp_path / "db_codepkg", exec_id=long_wf_exec, attempt_id="att-cw")
    interp_cw = EffectInterpreter(
        execution_id=long_wf_exec,
        attempt_id="att-cw",
        fencing_epoch=ep_cw,
        store=store_cw,
        blob_root=tmp_path / "cw_blobs",
    )
    code_pkg_dir = tmp_path / "cw_pkg"
    code_pkg_dir.mkdir()
    (code_pkg_dir / "worker.py").write_text(
        "import provrun_tools as t\nt.human.ask('Need approval note?', kind='clarification', wait_key='cw-q1')\n",
        encoding="utf-8",
    )
    uv_manifest = CodeManifest(
        name="cw-demo",
        kind="workflow",
        source=CodeSource(repo="github://acme/cw-demo", commit="b" * 40),
        local_uv=LocalUvRuntime(entrypoint=(sys.executable, "worker.py")),
    )
    ctx_cw = _make_ctx(tmp_path / "cw_ctx", policy=inner_pol, actor="alice")
    gw_cw = BrokerGateway()
    sess_cw = gw_cw.register_session(
        "run-short-cw",
        ctx_cw,
        ctx_cw.broker,
        {},
        execution_store=store_cw,
        store_execution_id=long_wf_exec,
        attempt_id="att-cw",
        fencing_epoch=ep_cw,
    )
    srv_cw = BrokerGatewayServer(gw_cw, tcp_host="127.0.0.1", tcp_port=0).start()
    try:
        assert srv_cw.url is not None
        cw_base = tmp_path / "cw_run"
        for d in ("input", "output", "scratch", "tools"):
            (cw_base / d).mkdir(parents=True, exist_ok=True)
        stage_tools_root(cw_base / "tools", tool_index=gw_cw.snapshot_tools_index(sess_cw))
        rs_cw = RunSpec(
            run_id=ctx_cw.run_id,
            execution_id="run-short-cw",
            inputs=[],
            input_dir=cw_base / "input",
            output_dir=cw_base / "output",
            scratch_dir=cw_base / "scratch",
            tools_dir=cw_base / "tools",
            broker_url=srv_cw.url,
            broker_token=sess_cw.bearer_token,
            broker_gateway=gw_cw,
            broker_session=sess_cw,
            code_dir=code_pkg_dir,
            code_manifest=uv_manifest,
            code_dirty=True,
            runtime="none",
        )
        ag_cw = provrun.AgentSpec(
            name="cw-agent",
            backend="workflow",
            model="workflow:cw-demo",
            prompt="go",
            settings={"sandbox": "none"},
        )
        with use_effect_interpreter(interp_cw):
            with pytest.raises(RunPausedSignal) as sig_cw:
                asyncio.run(provrun.WorkflowBackend().execute(ctx_cw, ag_cw, rs_cw))
        assert sig_cw.value.wait_id is not None and sig_cw.value.pause_data["wait_key"] == "worker:cw-q1"
        w_cw = store_cw.get_wait_by_key(long_wf_exec, "worker:cw-q1")
        assert w_cw is not None and w_cw.execution_id == long_wf_exec and w_cw.wait_id == sig_cw.value.wait_id

        # Negative verification on local_uv: mismatched execution_id -> RunSettingError; wrong attempt_id or
        # fencing_epoch -> ProvrunError (proving WorkflowBackend forwards non-None attempt_id & fencing_epoch!).
        interp_bad_exec = EffectInterpreter(
            execution_id="exec-WRONG",
            attempt_id="att-cw",
            fencing_epoch=ep_cw,
            store=store_cw,
            blob_root=tmp_path / "cw_blobs",
        )
        with use_effect_interpreter(interp_bad_exec):
            with pytest.raises(RunSettingError, match="does not match run execution_id"):
                asyncio.run(provrun.WorkflowBackend().execute(ctx_cw, ag_cw, rs_cw))

        for bad_att, bad_ep in (("att-WRONG", ep_cw), ("att-cw", ep_cw + 1)):
            interp_bad = EffectInterpreter(
                execution_id=long_wf_exec,
                attempt_id=bad_att,
                fencing_epoch=bad_ep,
                store=store_cw,
                blob_root=tmp_path / "cw_blobs",
            )
            with use_effect_interpreter(interp_bad):
                with pytest.raises(ProvrunError, match="without a host-verified active wait"):
                    asyncio.run(provrun.WorkflowBackend().execute(ctx_cw, ag_cw, rs_cw))

        # Container branch in WorkflowBackend forwards execution_store/attempt_id/fencing_epoch and pauses on exit 75!
        ct_cw_manifest = CodeManifest(
            name="cw-ct",
            kind="workflow",
            source=CodeSource(repo="github://acme/cw-ct", commit="c" * 40),
            container=ContainerRuntime(image="ghcr.io/acme/cw@sha256:" + "c" * 64, entrypoint=("python", "worker.py")),
        )
        rs_cw_ct = RunSpec(
            run_id=ctx_cw.run_id,
            execution_id="run-short-cw",
            inputs=[],
            input_dir=cw_base / "input",
            output_dir=cw_base / "output",
            scratch_dir=cw_base / "scratch",
            broker_session=sess_cw,
            code_manifest=ct_cw_manifest,
            runtime="single_container",
        )

        class _Ct75Proc:
            returncode = 75

            async def communicate(self) -> tuple[bytes, bytes]:
                return b"", b"paused"

            def kill(self) -> None:
                pass

        with (
            patch(
                "provrun.docker_orchestrator.probe_docker",
                return_value=SandboxProbeResult(ok=True, binary="/usr/bin/docker"),
            ),
            patch("provrun.docker_orchestrator._docker_inspect_json", return_value={"Id": "sha256:" + "c" * 64}),
            patch("provrun.docker_orchestrator.verify_container_attestation"),
            patch("provrun.docker_orchestrator.asyncio.create_subprocess_exec", return_value=_Ct75Proc()),
        ):
            with use_effect_interpreter(interp_cw):
                with pytest.raises(RunPausedSignal) as sig_cw_ct:
                    asyncio.run(provrun.WorkflowBackend().execute(ctx_cw, ag_cw, rs_cw_ct))
            assert sig_cw_ct.value.wait_id == w_cw.wait_id

            # Negative verification on container branch: wrong attempt_id or fencing_epoch rejects exit 75!
            for bad_att, bad_ep in (("att-WRONG", ep_cw), ("att-cw", ep_cw + 1)):
                interp_bad_ct = EffectInterpreter(
                    execution_id=long_wf_exec,
                    attempt_id=bad_att,
                    fencing_epoch=bad_ep,
                    store=store_cw,
                    blob_root=tmp_path / "cw_blobs",
                )
                with use_effect_interpreter(interp_bad_ct):
                    with pytest.raises(ProvrunError, match="without a host-verified active wait"):
                        asyncio.run(provrun.WorkflowBackend().execute(ctx_cw, ag_cw, rs_cw_ct))
    finally:
        srv_cw.close()
        ctx_cw.finish(None, status="completed")
