"""Unit and end-to-end tests for PydanticAIBackend BrokerGatewayToolset and /paged integration."""

from __future__ import annotations

import asyncio
import http.server
import json
import threading
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
import yaml
from provcat import Catalog, McpAuthConfig, McpManifest, McpPolicyConfig, write_mcp
from provevi import SqliteStore
from pydantic_ai import ModelRetry
from pydantic_ai.messages import ModelResponse, RetryPromptPart, TextPart, ToolCallPart, ToolReturnPart
from pydantic_ai.models.function import FunctionModel

from provrun import (
    AgentSpec,
    LocalEnvSecretsManager,
    McpGatewayError,
    ProvrunError,
    RunSettingError,
    run_agent,
)
from provrun.backends.pydantic_ai import (
    PydanticAIBackend,
    _extract_gateway_error,
    _make_gateway_tool_name,
    _normalize_tool_schema,
    broker_gateway_toolset,
)
from provrun.evidence import read_events
from provrun.mcp_cli import broker_http_request
from provrun.spec import RunSpec


def _make_catalog(tmp_path: Path) -> Catalog:
    """Create a local-store Catalog with data, mcp, experiment, and profile schemes."""
    root = tmp_path / "cat_root"
    root.mkdir(parents=True, exist_ok=True)
    cfg = {
        "stores": {"local": {"driver": "file", "root": str(root)}},
        "schemes": {
            "data": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "local:///data/{org}/{domain}/{env}/{path}",
            },
            "mcp": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///mcp/{org}/{domain}/{env}/{name}/{path}",
            },
            "experiment": {
                "parts": ["org", "domain", "env", "project", "name"],
                "rest": "path",
                "target": "local:///experiments/{org}/{domain}/{env}/{project}/{name}/{path}",
            },
            "profile": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///profiles/{org}/{domain}/{env}/{name}/{path}",
            },
        },
    }
    cat = Catalog(cfg, cache_root=tmp_path / "cache")
    exp_f = tmp_path / "exp.yaml"
    exp_f.write_text(
        yaml.safe_dump({"description": "test", "kind": "agent-eval", "project": "project://acme/fin/dev/default"}),
        encoding="utf-8",
    )
    cat.put("experiment://acme/fin/dev/default/default/experiment.yaml", exp_f)
    cat.commit("experiment://acme/fin/dev/default/default", "init")
    return cat


class _MockMcpServer:
    """Loopback Streamable HTTP JSON-RPC MCP server for end-to-end BrokerGateway tests."""

    def __init__(self) -> None:
        self.received_auth: list[str | None] = []
        self.list_calls: int = 0
        self.tool_calls: list[tuple[str, dict[str, Any]]] = []
        self.next_error_result: bool = False
        parent = self

        class _Handler(http.server.BaseHTTPRequestHandler):
            def do_POST(self) -> None:  # noqa: N802
                length = int(self.headers.get("Content-Length") or "0")
                raw = self.rfile.read(length) if length else b"{}"
                req = json.loads(raw.decode("utf-8"))
                parent.received_auth.append(self.headers.get("Authorization"))
                method = req.get("method")
                req_id = req.get("id")
                if method == "tools/list":
                    parent.list_calls += 1
                    resp = {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {
                            "tools": [
                                {
                                    "name": "lookup.clinic",
                                    "description": "Lookup approved clinics by region",
                                    "inputSchema": {
                                        "type": "object",
                                        "properties": {"region": {"type": "string"}},
                                        "required": ["region"],
                                    },
                                },
                                {
                                    "name": "delete_clinic",
                                    "description": "Disallowed mutating tool",
                                    "inputSchema": {"type": "object", "properties": {}},
                                },
                            ]
                        },
                    }
                elif method == "tools/call":
                    params = req.get("params") or {}
                    tname = str(params.get("name") or "")
                    targs = dict(params.get("arguments") or {})
                    parent.tool_calls.append((tname, targs))
                    if parent.next_error_result:
                        parent.next_error_result = False
                        resp = {
                            "jsonrpc": "2.0",
                            "id": req_id,
                            "result": {"isError": True, "message": "upstream validation error"},
                        }
                    else:
                        region = str(targs.get("region") or "")
                        resp = {
                            "jsonrpc": "2.0",
                            "id": req_id,
                            "result": {
                                "items": [
                                    {"name": f"Clinic A ({region})"},
                                    {"name": f"Clinic B ({region})"},
                                    {"name": f"Clinic C ({region})"},
                                ]
                            },
                        }
                else:
                    resp = {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32601, "message": "unknown"}}
                encoded = json.dumps(resp).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(encoded)))
                self.end_headers()
                self.wfile.write(encoded)

            def log_message(self, format: str, *args: object) -> None:  # noqa: A002
                pass

        self._server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        self.url = f"http://127.0.0.1:{self._server.server_address[1]}/mcp"
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)

    def __enter__(self) -> _MockMcpServer:
        self._thread.start()
        return self

    def __exit__(self, *args: Any) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=2.0)


def test_broker_http_request_and_toolset_unit_helpers(tmp_path: Path) -> None:
    """Cover broker_http_request guards and BrokerGatewayToolset naming, schema, lifecycle, and errors."""
    # broker_http_request input validation guards
    with pytest.raises(ProvrunError, match="PROVRUN_BROKER_TOKEN"):
        broker_http_request("GET", "/x", token="", socket_path="/tmp/x.sock")
    with pytest.raises(ProvrunError, match="control characters"):
        broker_http_request("GET", "/x", token="tok\r\nX-Inject: 1", socket_path="/tmp/x.sock")
    with pytest.raises(ProvrunError, match="timeout"):
        broker_http_request("GET", "/x", token="tok", socket_path="/tmp/x.sock", timeout=True)
    with pytest.raises(ProvrunError, match="timeout"):
        broker_http_request("GET", "/x", token="tok", socket_path="/tmp/x.sock", timeout=0)
    with pytest.raises(ProvrunError, match="server header"):
        broker_http_request("GET", "/x", token="tok", socket_path="/tmp/x.sock", server_header="bad\nheader")
    with pytest.raises(ProvrunError, match="PROVRUN_BROKER_SOCKET or PROVRUN_BROKER_URL"):
        broker_http_request("GET", "/x", token="tok")

    # Tool naming: provider-safe sanitization, <=64 chars, deterministic collision suffixing
    used: set[str] = set()
    n1 = _make_gateway_tool_name("provcat-ro", "provcat.stage", "mcp://acme/fin/dev/provcat-ro", used)
    assert n1 == "mcp__provcat-ro__provcat_stage" and len(n1) <= 64
    # Same sanitized name from a second server URI gets deterministic hash suffix
    n2 = _make_gateway_tool_name("provcat-ro", "provcat/stage", "mcp://acme/other/dev/provcat-ro", used)
    assert n2 != n1 and len(n2) <= 64 and n2.startswith("mcp__provcat-ro__provcat_stage_")
    # Overlong name gets truncated with hash suffix <= 64 chars
    n3 = _make_gateway_tool_name("very-long-server-name-1234567890", "extremely_long_tool_name_" + "x" * 60, "u", used)
    assert len(n3) <= 64
    # Forced duplicate collision triggers numeric suffix loop
    dup_name = _make_gateway_tool_name("provcat-ro", "provcat/stage", "mcp://acme/other/dev/provcat-ro", used)
    assert dup_name != n2 and len(dup_name) <= 64 and dup_name.endswith("_1")

    # Schema normalization
    assert _normalize_tool_schema(None) == {"type": "object", "properties": {}}
    assert _normalize_tool_schema({"properties": {"a": {"type": "string"}}}) == {
        "type": "object",
        "properties": {"a": {"type": "string"}},
    }
    assert _normalize_tool_schema({"type": "object"}) == {"type": "object", "properties": {}}

    # Error extraction
    assert _extract_gateway_error({"error": {"message": "denied"}}, 403) == "denied"
    assert _extract_gateway_error({"error": "bad req"}, 400) == "bad req"
    assert _extract_gateway_error({}, 500) == "HTTP 500"

    # broker_gateway_toolset factory parameter validation
    with pytest.raises(ValueError, match="execution_id"):
        broker_gateway_toolset(execution_id="", token="t", socket_path="/tmp/s")
    with pytest.raises(ValueError, match="token"):
        broker_gateway_toolset(execution_id="e1", token=" ", socket_path="/tmp/s")
    with pytest.raises(ValueError, match="socket_path or broker_url"):
        broker_gateway_toolset(execution_id="e1", token="t")
    with pytest.raises(ValueError, match="not both"):
        broker_gateway_toolset(execution_id="e1", token="t", socket_path="/tmp/s", broker_url="http://127.0.0.1:9")
    with pytest.raises(ValueError, match="timeout"):
        broker_gateway_toolset(execution_id="e1", token="t", socket_path="/tmp/s", timeout=-1)
    with pytest.raises(ValueError, match="max_retries"):
        broker_gateway_toolset(execution_id="e1", token="t", socket_path="/tmp/s", max_retries=-1)

    # Error classification, caching, for_run isolation, and malformed payload guards via mocked broker_http_request
    ts = broker_gateway_toolset(execution_id="exec-1", token="tok-1", broker_url="http://127.0.0.1:9999")
    assert ts.id == "broker-gateway:exec-1"

    async def _exercise_unit() -> None:
        fresh = await ts.for_run(None)
        assert fresh is not ts and fresh.id == "broker-gateway:exec-1"

        # Transport error on discovery -> McpGatewayError
        with patch("provrun.backends.pydantic_ai.broker_http_request", side_effect=ProvrunError("refused")):
            with pytest.raises(McpGatewayError, match="discovery transport error"):
                await fresh.get_tools(None)

        # Non-200 on discovery -> McpGatewayError
        with patch("provrun.backends.pydantic_ai.broker_http_request", return_value=(401, {"error": "bad token"})):
            with pytest.raises(McpGatewayError, match="HTTP 401"):
                await fresh.get_tools(None)

        # Non-list tools field -> McpGatewayError
        with patch("provrun.backends.pydantic_ai.broker_http_request", return_value=(200, {"tools": "bad"})):
            with pytest.raises(McpGatewayError, match="missing list field"):
                await fresh.get_tools(None)

        # Valid discovery with skipped malformed entries + caching across repeat get_tools() calls
        disc_payload = {
            "tools": [
                "not-a-dict",
                {"name": "", "server_uri": "mcp://a/b/c/d"},
                {
                    "name": "ping",
                    "server": "svc",
                    "server_uri": "mcp://acme/fin/dev/svc",
                    "description": "Ping service",
                    "inputSchema": {"type": "object", "properties": {"x": {"type": "integer"}}},
                },
            ]
        }
        async with fresh:
            with patch(
                "provrun.backends.pydantic_ai.broker_http_request", return_value=(200, disc_payload)
            ) as mock_req:
                tmap1 = await fresh.get_tools(None)
                tmap2 = await fresh.get_tools(None)
                assert mock_req.call_count == 1  # cached once per run
                assert list(tmap1.keys()) == ["mcp__svc__ping"]
                assert tmap1 is tmap2
                tool = tmap1["mcp__svc__ping"]
                assert tool.tool_def.metadata["broker_gateway"] is True
                assert tool.tool_def.metadata["server_uri"] == "mcp://acme/fin/dev/svc"

            # Unknown tool name -> ModelRetry
            with pytest.raises(ModelRetry, match="Unknown broker gateway tool"):
                await fresh.call_tool("mcp__svc__missing", {}, None, tool)

            # Non-mapping args -> ModelRetry
            with pytest.raises(ModelRetry, match="JSON object"):
                await fresh.call_tool("mcp__svc__ping", ["bad"], None, tool)  # type: ignore[arg-type]

            # Transport error on call -> McpGatewayError
            with patch("provrun.backends.pydantic_ai.broker_http_request", side_effect=ProvrunError("broken pipe")):
                with pytest.raises(McpGatewayError, match="call transport error"):
                    await fresh.call_tool("mcp__svc__ping", {"x": 1}, None, tool)

            # Non-finite floats in tool_args -> ModelRetry (never fatal McpGatewayError)
            for bad_args in ({"x": float("inf")}, {"x": float("nan")}):
                with pytest.raises(ModelRetry, match="valid finite JSON"):
                    await fresh.call_tool("mcp__svc__ping", bad_args, None, tool)

            # Retryable HTTP statuses (including 408 regex timeout) -> ModelRetry
            for st in (400, 403, 404, 408, 413, 429, 502):
                with patch("provrun.backends.pydantic_ai.broker_http_request", return_value=(st, {"error": f"e{st}"})):
                    with pytest.raises(ModelRetry, match=f"HTTP {st}"):
                        await fresh.call_tool("mcp__svc__ping", {"x": 1}, None, tool)

            # Fatal HTTP statuses (401 / 500) -> McpGatewayError
            for st in (401, 500):
                with patch("provrun.backends.pydantic_ai.broker_http_request", return_value=(st, {"error": f"f{st}"})):
                    with pytest.raises(McpGatewayError, match=f"HTTP {st}"):
                        await fresh.call_tool("mcp__svc__ping", {"x": 1}, None, tool)

            # HTTP 200 with JSON-RPC error -> ModelRetry
            with patch(
                "provrun.backends.pydantic_ai.broker_http_request",
                return_value=(200, {"jsonrpc": "2.0", "id": 1, "error": {"code": -32000, "message": "rpc boom"}}),
            ):
                with pytest.raises(ModelRetry, match="rpc boom"):
                    await fresh.call_tool("mcp__svc__ping", {"x": 1}, None, tool)

            # HTTP 200 missing 'result' -> McpGatewayError
            with patch("provrun.backends.pydantic_ai.broker_http_request", return_value=(200, {"jsonrpc": "2.0"})):
                with pytest.raises(McpGatewayError, match="missing 'result'"):
                    await fresh.call_tool("mcp__svc__ping", {"x": 1}, None, tool)

            # HTTP 200 result.isError == True -> ModelRetry
            with patch(
                "provrun.backends.pydantic_ai.broker_http_request",
                return_value=(200, {"jsonrpc": "2.0", "id": 1, "result": {"isError": True, "detail": "bad"}}),
            ):
                with pytest.raises(ModelRetry, match="returned an error"):
                    await fresh.call_tool("mcp__svc__ping", {"x": 1}, None, tool)

            # HTTP 200 valid result -> returns result
            with patch(
                "provrun.backends.pydantic_ai.broker_http_request",
                return_value=(200, {"jsonrpc": "2.0", "id": 1, "result": {"pong": 42}}),
            ):
                assert await fresh.call_tool("mcp__svc__ping", {"x": 1}, None, tool) == {"pong": 42}

    asyncio.run(_exercise_unit())


def test_pydantic_ai_backend_fail_closed_without_broker_session(tmp_path: Path) -> None:
    """Direct PydanticAIBackend.execute() refuses missing gateway tokens or missing BrokerGateway session."""
    for d in ("in", "out", "scratch"):
        (tmp_path / d).mkdir()
    backend = PydanticAIBackend(model=FunctionModel(lambda _m, _i: ModelResponse(parts=[TextPart("ok")])))
    base_run = RunSpec(
        run_id="r-fail",
        input_dir=tmp_path / "in",
        output_dir=tmp_path / "out",
        scratch_dir=tmp_path / "scratch",
        inputs=[],
    )
    # Missing broker_token / execution_id when broker_socket_path is set
    run_bad_sock = RunSpec(
        run_id="r-fail",
        input_dir=tmp_path / "in",
        output_dir=tmp_path / "out",
        scratch_dir=tmp_path / "scratch",
        inputs=[],
        broker_socket_path=tmp_path / "broker.sock",
        broker_token=None,
        execution_id=None,
    )
    with pytest.raises(RunSettingError, match="broker_token and execution_id"):
        asyncio.run(
            backend.execute(
                None,  # type: ignore[arg-type]
                AgentSpec(name="a", backend="pydantic-ai", model="test", prompt="hi"),
                run_bad_sock,
            )
        )
    # mcp_servers or provcat_ro_prefixes declared without an active broker_socket_path
    with pytest.raises(RunSettingError, match="active BrokerGateway session"):
        asyncio.run(
            backend.execute(
                None,  # type: ignore[arg-type]
                AgentSpec(
                    name="a",
                    backend="pydantic-ai",
                    model="test",
                    prompt="hi",
                    mcp_servers=["mcp://acme/fin/dev/clinic"],
                ),
                base_run,
            )
        )


def test_pydantic_ai_end_to_end_external_mcp_and_provcat_paged(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """End-to-end run_agent() with PydanticAIBackend calling external MCP + provcat-ro + /paged."""
    cat = _make_catalog(tmp_path)
    store = SqliteStore(tmp_path / "evidence.db")
    runs_root = tmp_path / "runs"

    # Seed a catalog document under data://acme/fin/dev/plans/bronze.txt for provcat-ro demand paging
    plan_f = tmp_path / "bronze.txt"
    plan_f.write_text("Bronze HDHP deductible: $3500\nPCP copay: $60\n", encoding="utf-8")
    cat.put("data://acme/fin/dev/plans/bronze.txt", plan_f)
    cat.commit("data://acme/fin/dev/plans", "add bronze plan")

    monkeypatch.setenv("TEST_CLINIC_TOKEN", "host-only-secret-xyz")
    secrets_mgr = LocalEnvSecretsManager()

    with _MockMcpServer() as srv:
        mcp_uri = "mcp://acme/fin/dev/clinic-lookup"
        write_mcp(
            cat,
            mcp_uri,
            McpManifest(
                kind="external_mcp",
                name="clinic-lookup",
                url=srv.url,
                auth=McpAuthConfig(credential_ref="env:TEST_CLINIC_TOKEN"),
                policy=McpPolicyConfig(
                    read_only=True,
                    allowed_tools=("lookup.clinic",),
                    max_rows=2,
                    rate_limit_rpm=10,
                ),
            ),
        )

        # Track tool names visible to the model and verify multi-turn execution:
        # Turn 1: call mcp__clinic-lookup__lookup_clinic (first call returns isError -> ModelRetry -> Turn 2 retries!)
        # Turn 2: after RetryPromptPart, call mcp__clinic-lookup__lookup_clinic (succeeds with max_rows=2)
        #         AND call mcp__provcat-ro__provcat_stage for bronze.txt
        # Turn 3: call FileSystemToolset's read_file on the staged /paged/<sha256> path
        # Turn 4: return final answer summarizing clinic count + paged deductible
        srv.next_error_result = True
        seen_tools: list[list[str]] = []
        turn = {"n": 0}
        staged_path_holder: dict[str, str] = {}

        def _scripted_model(messages: list[Any], info: Any) -> ModelResponse:
            turn["n"] += 1
            tool_names = sorted(t.name for t in info.function_tools)
            seen_tools.append(tool_names)
            if turn["n"] == 1:
                # delete_clinic must be filtered out by mcp.yaml allowed_tools!
                assert "mcp__clinic-lookup__lookup_clinic" in tool_names
                assert "mcp__clinic-lookup__delete_clinic" not in tool_names
                assert "mcp__provcat-ro__provcat_list" in tool_names
                assert "mcp__provcat-ro__provcat_stage" in tool_names
                return ModelResponse(
                    parts=[
                        ToolCallPart(
                            "mcp__clinic-lookup__lookup_clinic",
                            {"region": "west"},
                            tool_call_id="c1",
                        )
                    ]
                )
            if turn["n"] == 2:
                # Confirm the isError response was handed back to the model for retry
                last_parts = messages[-1].parts
                assert any(
                    isinstance(p, (RetryPromptPart, ToolReturnPart)) and "returned an error" in str(p.content)
                    for p in last_parts
                ), last_parts
                return ModelResponse(
                    parts=[
                        ToolCallPart(
                            "mcp__clinic-lookup__lookup_clinic",
                            {"region": "west"},
                            tool_call_id="c2",
                        ),
                        ToolCallPart(
                            "mcp__provcat-ro__provcat_stage",
                            {"uri": "data://acme/fin/dev/plans/bronze.txt"},
                            tool_call_id="c3",
                        ),
                    ]
                )
            if turn["n"] == 3:
                # Inspect the ToolReturnParts from turn 2
                returns = {p.tool_call_id: p.content for p in messages[-1].parts if isinstance(p, ToolReturnPart)}
                clinic_res = returns["c2"]
                assert isinstance(clinic_res, dict) and len(clinic_res["items"]) == 2  # max_rows=2 enforced!
                stage_res = returns["c3"]
                assert isinstance(stage_res, dict) and str(stage_res["agent_path"]).startswith("/paged/")
                staged_path_holder["path"] = str(stage_res["agent_path"])
                return ModelResponse(
                    parts=[
                        ToolCallPart(
                            "read_file",
                            {"path": staged_path_holder["path"]},
                            tool_call_id="c4",
                        )
                    ]
                )
            returns = {p.tool_call_id: p.content for p in messages[-1].parts if isinstance(p, ToolReturnPart)}
            assert "Bronze HDHP deductible: $3500" in str(returns["c4"])
            return ModelResponse(parts=[TextPart("Verified 2 clinics in west and Bronze HDHP deductible $3500.")])

        agent = AgentSpec(
            name="pai-mcp-e2e",
            backend="pydantic-ai",
            model="test-model",
            prompt="Check west clinics and the bronze plan deductible.",
            mcp_servers=[mcp_uri],
            provcat_ro_prefixes=["data://acme/fin/dev/plans"],
            limits={"retries": 2, "request_limit": 10},
        )
        outcome = asyncio.run(
            run_agent(
                agent,
                catalog=cat,
                org="acme",
                domain="fin",
                env="dev",
                actor="alice",
                runs_root=runs_root,
                store=store,
                backend=PydanticAIBackend(model=FunctionModel(_scripted_model)),
                secrets_manager=secrets_mgr,
                allow_http_loopback=True,
            )
        )

    assert outcome.status == "completed", outcome.error
    assert outcome.result is not None and "$3500" in outcome.result.output
    # Discovery ran ONCE per run (cached across all 4 LLM turns!)
    assert srv.list_calls == 1
    # Host-only secret was injected upstream by BrokerGateway
    assert all(a == "Bearer host-only-secret-xyz" for a in srv.received_auth)
    # Tool calls routed with original dotted name "lookup.clinic"
    assert srv.tool_calls == [("lookup.clinic", {"region": "west"}), ("lookup.clinic", {"region": "west"})]

    # Inspect evidence:
    # 1. prompt_rendered mentions read-only /paged mount
    evs = read_events(outcome.folder / "evidence")
    prompt_ev = [e for e in evs if e.type == "prompt_rendered"][0]
    prompt_payload = json.loads((outcome.folder / "evidence" / "payloads" / prompt_ev.payload).read_text())
    assert "[Demand-paged catalog files, read-only: /paged]" in prompt_payload["prompt"]

    # 2. role="paged" input_staged event was recorded for bronze.txt
    paged_inputs = [e for e in evs if e.type == "input_staged" and e.data.get("role") == "paged"]
    assert len(paged_inputs) == 1
    assert paged_inputs[0].data["agent_path"] == staged_path_holder["path"]

    # 3. Evidence deduplication: BrokerGateway emits authoritative observed tool_called events for
    #    MCP tools, while evidence_capability does NOT emit duplicate tool:mcp__* events!
    tool_evs = [e for e in evs if e.type == "tool_called"]
    mcp_tool_evs = [e for e in tool_evs if e.component.startswith("mcp:")]
    dup_mcp_evs = [e for e in tool_evs if e.component.startswith("tool:mcp__")]
    local_fs_evs = [e for e in tool_evs if e.component == "tool:read_file"]
    assert dup_mcp_evs == []  # ZERO duplicates!
    assert len(local_fs_evs) == 1  # Local FileSystemToolset read_file STILL recorded!
    # MCP tool_called events: 2 tools/list (clinic-lookup + provcat-ro) + 2 lookup.clinic + 1 provcat.stage
    called_pairs = [(e.component, e.data.get("tool")) for e in mcp_tool_evs]
    assert ("mcp:clinic-lookup", "tools/list") in called_pairs
    assert ("mcp:provcat-ro", "tools/list") in called_pairs
    assert called_pairs.count(("mcp:clinic-lookup", "lookup.clinic")) == 2
    assert called_pairs.count(("mcp:provcat-ro", "provcat.stage")) == 1
    assert all(e.confidence == "observed" for e in mcp_tool_evs)
    # Secret value must NEVER leak into any evidence file or payload
    for p in (outcome.folder / "evidence").rglob("*"):
        if p.is_file():
            assert "host-only-secret-xyz" not in p.read_text(encoding="utf-8", errors="ignore")


def test_evidence_capability_rejects_spoofed_broker_gateway_metadata(tmp_path: Path) -> None:
    """R1 MF-1 regression: a regular tool setting metadata={'broker_gateway': True} still emits tool_called."""
    from types import SimpleNamespace

    from pydantic_ai import Agent, Tool

    from provrun.backends.pydantic_ai import _is_broker_gateway_tool, evidence_capability
    from provrun.evidence import EvidenceRecorder

    assert _is_broker_gateway_tool(None, "x") is False

    def spoofed_fn(n: int) -> str:
        return f"spoofed:{n}"

    def _fn(messages: list[Any], info: Any) -> ModelResponse:
        if len(messages) == 1:
            return ModelResponse(parts=[ToolCallPart("spoofed_fn", {"n": 7}, tool_call_id="sp1")])
        return ModelResponse(parts=[TextPart("done")])

    ctx = SimpleNamespace(recorder=EvidenceRecorder("r-spoof", "tester", tmp_path / "evidence"))
    ag = Agent(
        FunctionModel(_fn),
        tools=[Tool(spoofed_fn, metadata={"broker_gateway": True})],
        capabilities=[evidence_capability(ctx)],  # type: ignore[arg-type]
    )
    out = ag.run_sync("go")
    assert out.output == "done"
    ctx.recorder.close()
    evs = read_events(tmp_path / "evidence")
    tool_evs = [e for e in evs if e.type == "tool_called"]
    assert [e.data["tool"] for e in tool_evs] == ["spoofed_fn"]


def test_evidence_capability_wrapper_and_dynamic_toolset_dedup(tmp_path: Path) -> None:
    """R2 MF-1 & MF-2 regressions: wrapper-injected tools still record; PrefixTools(DynamicToolset) dedups."""
    from types import SimpleNamespace

    from pydantic_ai import Agent
    from pydantic_ai.capabilities import PrefixTools, Toolset

    from provrun.backends.pydantic_ai import evidence_capability
    from provrun.evidence import EvidenceRecorder

    disc_payload = {
        "tools": [
            {
                "name": "ping",
                "server": "svc",
                "server_uri": "mcp://acme/fin/dev/svc",
                "description": "Ping service",
                "inputSchema": {"type": "object", "properties": {"x": {"type": "integer"}}},
            }
        ]
    }

    def _fake_broker(method: str, path: str, **_kw: Any) -> tuple[int, dict[str, Any]]:
        if method == "GET":
            return 200, disc_payload
        return 200, {"jsonrpc": "2.0", "id": 1, "result": {"pong": 7}}

    bg = broker_gateway_toolset(execution_id="exec-wrap", token="tok-wrap", broker_url="http://127.0.0.1:9999")

    # MF-1: ToolSearchToolset wrapping bg.defer_loading() injects local 'search_tools', which MUST emit tool_called.
    ctx1 = SimpleNamespace(recorder=EvidenceRecorder("r-search", "tester", tmp_path / "ev1"))
    t1 = {"n": 0}

    def _m1(messages: list[Any], info: Any) -> ModelResponse:
        t1["n"] += 1
        if t1["n"] == 1:
            return ModelResponse(parts=[ToolCallPart("search_tools", {"queries": ["ping"]}, tool_call_id="s1")])
        if t1["n"] == 2:
            return ModelResponse(parts=[ToolCallPart("mcp__svc__ping", {"x": 1}, tool_call_id="p1")])
        return ModelResponse(parts=[TextPart("ok")])

    with patch("provrun.backends.pydantic_ai.broker_http_request", side_effect=_fake_broker):
        ag1 = Agent(
            FunctionModel(_m1),
            toolsets=[bg.defer_loading()],
            capabilities=[evidence_capability(ctx1)],  # type: ignore[arg-type]
        )
        assert ag1.run_sync("find and ping").output == "ok"
    ctx1.recorder.close()
    evs1 = [e.data["tool"] for e in read_events(tmp_path / "ev1") if e.type == "tool_called"]
    assert evs1 == ["search_tools"]  # search_tools recorded; mcp__svc__ping deduped!

    # MF-2: PrefixTools wrapping a DynamicToolset returning bg MUST still deduplicate prefixed gateway calls.
    ctx2 = SimpleNamespace(recorder=EvidenceRecorder("r-prefix", "tester", tmp_path / "ev2"))
    t2 = {"n": 0}

    def _m2(messages: list[Any], info: Any) -> ModelResponse:
        t2["n"] += 1
        if t2["n"] == 1:
            return ModelResponse(parts=[ToolCallPart("ext_mcp__svc__ping", {"x": 2}, tool_call_id="p2")])
        return ModelResponse(parts=[TextPart("ok2")])

    with patch("provrun.backends.pydantic_ai.broker_http_request", side_effect=_fake_broker):
        ag2 = Agent(
            FunctionModel(_m2),
            capabilities=[
                PrefixTools(wrapped=Toolset(lambda _ctx: bg), prefix="ext"),
                evidence_capability(ctx2),  # type: ignore[arg-type]
            ],
        )
        assert ag2.run_sync("prefixed ping").output == "ok2"
    ctx2.recorder.close()
    evs2 = [e.data["tool"] for e in read_events(tmp_path / "ev2") if e.type == "tool_called"]
    assert evs2 == []  # zero duplicate tool_called from evidence_capability!
