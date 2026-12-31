"""Unit and regression tests for PR 6 provrun (and shared profiles/fs) Bucket 2 cleanup."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import io
import json
import os
import signal
import urllib.error
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch

import pytest
import yaml

from provcat import Catalog, NodeBlobCache, UriError, YamlConfig, parse as parse_uri
from provevi import (
    AppManifest,
    FileStore,
    ProjectManifest,
    ProveviError,
    SqliteStore,
    compile_profile_policy,
    convert_wrapped_profile,
    read_events,
    read_profile_chain,
    resolve_profile,
    write_app,
    write_project,
)
from provevi.telemetry import TelemetryPolicy
from provrun import (
    AgentSpec,
    CodeManifest,
    CodeSource,
    ContainerRuntime,
    DagRunExecutor,
    ExecutionHandle,
    ExecutionPlan,
    LocalBindStager,
    LocalDockerOrchestrator,
    LocalEncryptedSecretsManager,
    LocalEnvSecretsManager,
    LocalProcessOrchestrator,
    LocalUvRuntime,
    ModelResolver,
    Outputter,
    ProvcatResolver,
    RubricJudge,
    RunContext,
    RunFile,
    RunFileError,
    RunSettingError,
    RunSettings,
    RuntimeConfig,
    SecretError,
    SecretLease,
    SqliteExecutionStore,
    StubBroker,
    SweepSpec,
    WorkflowBackend,
    WorkflowContext,
    WorkflowResult,
    build_bwrap_command,
    build_sandbox_exec_command,
    parse_code_manifest,
    read_code_pkg,
    run_agent,
    run_sweep_sync,
    write_code_pkg,
)
from provrun.access import RunScope, check_mcp_uri
from provrun.backends.litellm import _is_utf8_text, _leased_api_key
from provrun.backends.pydantic_ai import (
    _PROVIDER_ENV_KWARGS,
    PydanticAIBackend,
    _normalize_tool_schema,
    broker_gateway_toolset,
)
from provrun.tools import ToolRegistry
from provrun.cli import _dry_run_preflight, main as provr_main
from provrun.errors import ProvrunError
from provrun.mcp_cli import broker_http_request
from provrun.mcp_gateway import BrokerGateway, BrokerGatewayServer, McpGatewayError, _cap_value
from provrun.models import _check_credential_ref, parse_model_manifest, write_agent
from provrun.orchestrator import build_worker_env
from provrun.orchestrator_worker import run_worker_payload
from provrun.provcat_mcp import ProvcatReadOnlyMcp, default_provcat_ro_manifest
from provrun.runner import preflight_isolated_sweep
from provrun.sandbox_uv import _python_prefix_binds, _touch_events_nofollow
from provrun.secrets import AzureKeyVaultSecretsManager, _check_env_key
from provrun.spec import RunSpec, build_rerun_spec
from provrun.staging_transport import InputCheckError, RemoteStagingTransport, StagingFileRef
from provrun.sweep import format_sweep_dag_mermaid, lint_sweep_spec
from provrun.telemetry import load_policy
from provrun.worker_protocol import WORKER_PROTOCOL, TraceImporter


@contextlib.contextmanager
def _open_ctx(
    cat: Catalog,
    broker: StubBroker,
    runs_root: Path,
    run_id: str,
) -> Any:
    """Open and cleanly close a RunContext for unit tests."""
    ctx = RunContext.open(
        runs_root=runs_root,
        run_id=run_id,
        org="acme",
        domain="risk",
        env="dev",
        actor="tester",
        catalog=cat,
        broker=broker,
        resolver=ProvcatResolver(cat),
    )
    try:
        yield ctx
    finally:
        ctx.recorder.close()


def _make_local_catalog(tmp_path: Path) -> tuple[Catalog, Path]:
    """Create a local versioned-capable file catalog with standard MahaCata schemes."""
    root = tmp_path / "cat_store"
    root.mkdir(parents=True, exist_ok=True)
    cfg = {
        "stores": {"loc": {"driver": "file", "root": str(root), "versioned": True}},
        "schemes": {
            "data": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "loc:///data/{org}/{domain}/{env}/{path}",
            },
            "profile": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "loc:///profiles/{org}/{domain}/{env}/{name}/{path}",
            },
            "project": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "loc:///projects/{org}/{domain}/{env}/{name}/{path}",
            },
            "app": {
                "parts": ["org", "domain", "env", "project", "name"],
                "rest": "path",
                "target": "loc:///apps/{org}/{domain}/{env}/{project}/{name}/{path}",
            },
            "experiment": {
                "parts": ["org", "domain", "env", "project", "name"],
                "rest": "path",
                "target": "loc:///experiments/{org}/{domain}/{env}/{project}/{name}/{path}",
            },
            "model": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "loc:///models/{org}/{domain}/{env}/{name}/{path}",
            },
            "agent": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "loc:///agents/{org}/{domain}/{env}/{name}/{path}",
            },
            "prompt": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "loc:///prompts/{org}/{domain}/{env}/{path}",
            },
            "skill": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "loc:///skills/{org}/{domain}/{env}/{name}/{path}",
            },
            "mcp": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "loc:///mcps/{org}/{domain}/{env}/{name}/{path}",
            },
            "code+pkg": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "loc:///code/{org}/{domain}/{env}/{name}/{path}",
            },
            "run": {
                "parts": ["org", "domain", "env", "project", "experiment"],
                "rest": "path",
                "target": "loc:///runs/{org}/{domain}/{env}/{project}/{experiment}/{path}",
            },
        },
        "cache": {"root": str(tmp_path / "cat_cache")},
    }
    cfg_path = tmp_path / "provcat.yaml"
    cfg_path.write_text(yaml.safe_dump(cfg), encoding="utf-8")
    cat = Catalog.open(YamlConfig(cfg_path, writable=True))
    cat.put(
        "experiment://acme/risk/dev/default/default/experiment.yaml",
        yaml.safe_dump(
            {
                "kind": "agent-eval",
                "description": "default experiment",
                "project": "project://acme/risk/dev/default",
            }
        ).encode("utf-8"),
    )
    cat.commit("experiment://acme/risk/dev/default/default", "seed default exp")
    return cat, cfg_path


def test_group_a_mcp_provcat_ro_gateway_and_cli(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Cover Group A: provcat_mcp grep/stage fixes, _cap_value flat dict depth, mcp_cli Path('') & dual args."""
    cat, _ = _make_local_catalog(tmp_path)
    cat.put("data://acme/risk/dev/docs/a.txt", b"hello needle\n")
    cat.put("data://acme/risk/dev/docs/b.txt", b"")

    # mcp_cli.broker_http_request rejects Path("") and passing both socket_path + broker_url.
    with pytest.raises(ProvrunError, match="cannot be empty"):
        broker_http_request("GET", "/x", token="tok", socket_path=Path(""))
    with pytest.raises(ProvrunError, match="not both"):
        broker_http_request("GET", "/x", token="tok", socket_path="/tmp/a.sock", broker_url="http://127.0.0.1:9999")

    # _cap_value does not burn extra depth on flat content dicts.
    flat_payload = {"content": [{"type": "text", "text": json.dumps({"rows": [1, 2, 3]})}]}
    capped, changed = _cap_value(flat_payload, max_rows=2, depth=0)
    assert changed is True
    assert json.loads(capped["content"][0]["text"])["rows"] == [1, 2]
    # Nested dict inside content still recurses.
    nested_payload = {"content": [{"type": "custom", "extra": {"rows": [1, 2, 3]}}]}
    capped2, changed2 = _cap_value(nested_payload, max_rows=1, depth=0)
    assert changed2 is True
    assert capped2["content"][0]["extra"]["rows"] == [1]

    # provcat_mcp: regex worker preserves locale env, fixed_string counts after open, pre-auth before input_staged.
    paged_dir = tmp_path / "paged"
    paged_dir.mkdir()
    handler = ProvcatReadOnlyMcp(
        cat, paged_dirs={"exec-grp-a": paged_dir}, allowed_uri_prefixes=("data://acme/risk/dev/docs/",)
    )
    captured_env: dict[str, str] = {}
    orig_sub_run = __import__("subprocess").run

    def _spy_run(cmd: Any, **kw: Any) -> Any:
        captured_env.update(kw.get("env") or {})
        return orig_sub_run(cmd, **kw)

    monkeypatch.setenv("LANG", "C.UTF-8")
    monkeypatch.setattr("provrun.provcat_mcp.subprocess.run", _spy_run)

    run_folder = tmp_path / "run_a"
    broker = StubBroker(
        allow=["data://acme/risk/dev/docs", "data://acme/risk/dev/docs/", "mcp://acme/risk/dev/provcat-ro"],
        physical_schemes=cat.stores.keys(),
    )
    with _open_ctx(cat, broker, run_folder, "run-20261216T000001Z-aaaaaaaa") as ctx:
        ro_manifest = default_provcat_ro_manifest()
        gw = BrokerGateway(builtin_handlers={"provcat-ro": handler})
        sess = gw.register_session(
            "exec-grp-a",
            ctx=ctx,
            broker=broker,
            servers={"mcp://acme/risk/dev/provcat-ro": ro_manifest},
        )
        res_regex = handler.call_tool(
            sess,
            ro_manifest,
            "provcat.grep",
            {"uri_prefix": "data://acme/risk/dev/docs", "pattern": "needle", "fixed_string": False},
        )
        assert res_regex["match_count"] == 1
        assert captured_env.get("LANG") == "C.UTF-8"

        # fixed_string opens files before incrementing files_scanned (a.txt matches, b.txt empty).
        res_fixed = handler.call_tool(
            sess,
            ro_manifest,
            "provcat.grep",
            {"uri_prefix": "data://acme/risk/dev/docs", "pattern": "needle", "fixed_string": True},
        )
        assert res_fixed["files_scanned"] == 2
        assert res_fixed["match_count"] == 1

        # Pre-authorize all matched children before emitting input_staged: if second fails, no input_staged emitted.
        cat.put("data://acme/risk/dev/docs/c.txt", b"needle two\n")
        events_before = len(list(read_events(ctx.folder / "evidence")))
        calls = {"n": 0}
        orig_req = sess.request_access

        def _deny_second(uri: str, mode: str, *, purpose: str = "") -> Any:
            if purpose == "provcat_ro:provcat.grep_match":
                calls["n"] += 1
                if calls["n"] == 2:
                    raise McpGatewayError("denied second child", status_code=403)
            return orig_req(uri, mode, purpose=purpose)

        monkeypatch.setattr(sess, "request_access", _deny_second)
        with pytest.raises(McpGatewayError, match="denied second child"):
            handler.call_tool(
                sess,
                ro_manifest,
                "provcat.grep",
                {"uri_prefix": "data://acme/risk/dev/docs", "pattern": "needle", "fixed_string": True},
            )
        new_staged = [
            ev for ev in list(read_events(ctx.folder / "evidence"))[events_before:] if ev.type == "input_staged"
        ]
        assert new_staged == []

        # _do_stage cleanup on McpGatewayError after placed_dest=False uses tmp_dest safely.
        monkeypatch.setattr(sess, "request_access", orig_req)
        monkeypatch.setattr("provrun.provcat_mcp.project_readonly", lambda _s, _d: "0" * 64)
        with pytest.raises(McpGatewayError, match="digest"):
            handler.call_tool(sess, ro_manifest, "provcat.stage", {"uri": "data://acme/risk/dev/docs/a.txt"})


def test_group_b_backends_pydantic_ai_workflow_and_litellm(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Cover Group B: PydanticAI broker_url/retries/prompt/stream+tools, WorkflowBackend, LiteLLM."""
    from pydantic_ai.models.test import TestModel

    from provrun.tools import Tool

    # _normalize_tool_schema handles properties: None.
    assert _normalize_tool_schema({"type": "object", "properties": None}) == {"type": "object", "properties": {}}
    # GoogleProvider GOOGLE_API_KEY precedence.
    assert _PROVIDER_ENV_KWARGS["google"][0] == ("api_key", ("GOOGLE_API_KEY", "GEMINI_API_KEY"))
    # broker_gateway_toolset rejects Path("").
    with pytest.raises(ValueError, match="cannot be empty"):
        broker_gateway_toolset(execution_id="e1", token="tok", socket_path=Path(""))

    # PydanticAIBackend with broker_url, AgentRetries dict, /context/packs, /workspace, stream+tools.
    cat, _ = _make_local_catalog(tmp_path)
    cat.put("data://acme/risk/dev/docs/a.txt", b"alpha\n")
    paged_dir = tmp_path / "paged"
    paged_dir.mkdir()
    handler = ProvcatReadOnlyMcp(
        cat, paged_dirs={"exec-pai-url": paged_dir}, allowed_uri_prefixes=("data://acme/risk/dev/docs/",)
    )
    broker = StubBroker(
        allow=["data://acme/risk/dev/docs", "data://acme/risk/dev/docs/", "mcp://acme/risk/dev/provcat-ro"],
        physical_schemes=cat.stores.keys(),
    )

    async def echo_tool(ctx: Any, msg: str) -> str:
        """Echo msg back."""
        return f"echo:{msg}"

    reg = ToolRegistry()
    reg.add(Tool("echo_tool", echo_tool))

    async def _run_pai() -> None:
        run_dir = tmp_path / "pai_run"
        with _open_ctx(cat, broker, run_dir, "run-20261216T000002Z-bbbbbbbb") as ctx:
            gw = BrokerGateway(builtin_handlers={"provcat-ro": handler})
            sess = gw.register_session(
                "exec-pai-url",
                ctx=ctx,
                broker=broker,
                servers={"mcp://acme/risk/dev/provcat-ro": default_provcat_ro_manifest()},
            )
            srv = BrokerGatewayServer(gw)
            srv.start()
            try:
                in_dir = run_dir / "input"
                out_dir = run_dir / "output"
                scr_dir = run_dir / "scratch"
                packs_dir = run_dir / "context_packs"
                ws_dir = run_dir / "workspace"
                for d in (in_dir, out_dir, scr_dir, packs_dir, ws_dir):
                    d.mkdir(parents=True, exist_ok=True)
                pol = compile_profile_policy({"execution": {"max_request_limit": 5}})
                run_spec = RunSpec(
                    run_id=ctx.run_id,
                    input_dir=in_dir,
                    output_dir=out_dir,
                    scratch_dir=scr_dir,
                    inputs=[],
                    paged_dir=paged_dir,
                    context_packs_dir=packs_dir,
                    workspace_dir=ws_dir,
                    profile=pol,
                    broker_url=srv.url,
                    broker_token=sess.bearer_token,
                    execution_id=sess.execution_id,
                )
                agent_spec = AgentSpec(
                    name="pai-stream",
                    backend="pydantic-ai",
                    model="test",
                    prompt="say hello",
                    tools=["echo_tool"],
                    stream=True,
                    limits={"retries": {"tools": 1}},
                )
                backend = PydanticAIBackend(model=TestModel(call_tools=["echo_tool"]), registry=reg)
                res = await backend.execute(ctx, agent_spec, run_spec)
                assert res.output
                evs = list(read_events(ctx.folder / "evidence"))
                pr_ev = next(e for e in evs if e.type == "prompt_rendered")
                payload = json.loads((ctx.folder / "evidence" / "payloads" / pr_ev.payload).read_text(encoding="utf-8"))
                assert "/context/packs" in payload["prompt"]
                assert "/workspace" in payload["prompt"]
                assert any(e.type == "tool_called" and e.data.get("tool") == "echo_tool" for e in evs)
            finally:
                srv.close()

    asyncio.run(_run_pai())

    # WorkflowBackend: path helpers, async callable object, agent.tools allowlist, atomic write, schema cleanup.
    class _AsyncCallableWorkflow:
        async def __call__(self, wf_ctx: WorkflowContext) -> WorkflowResult:
            assert wf_ctx.paged_path("p.txt").name == "p.txt"
            assert wf_ctx.skill_path("s.md").name == "s.md"
            assert wf_ctx.context_pack_path("c.md").name == "c.md"
            assert wf_ctx.workspace_path("w.txt").name == "w.txt"
            wf_ctx.step("allowed_step", {"x": 1}, lambda: "ok")
            return WorkflowResult(text="done", data={"ok": True})

    async def _run_wf() -> None:
        wf_dir = tmp_path / "wf_run"
        with _open_ctx(cat, broker, wf_dir, "run-20261216T000003Z-cccccccc") as ctx:
            for sub in ("input", "output", "scratch", "paged", "skills", "context_packs", "workspace"):
                (wf_dir / sub).mkdir(parents=True, exist_ok=True)
            rs_full = RunSpec(
                run_id=ctx.run_id,
                input_dir=wf_dir / "input",
                output_dir=wf_dir / "output",
                scratch_dir=wf_dir / "scratch",
                inputs=[],
                paged_dir=wf_dir / "paged",
                skills_dir=wf_dir / "skills",
                context_packs_dir=wf_dir / "context_packs",
                workspace_dir=wf_dir / "workspace",
            )
            wb = WorkflowBackend(workflows={"async_obj": _AsyncCallableWorkflow()})
            ag = AgentSpec(
                name="wf1", backend="workflow", model="workflow:async_obj", prompt="go", tools=["allowed_step"]
            )
            res = await wb.execute(ctx, ag, rs_full)
            assert res.output == "done"
            assert json.loads((wf_dir / "output" / "response.json").read_text(encoding="utf-8")) == {"ok": True}

            # Missing optional dirs raise ValueError cleanly.
            rs_bare = RunSpec(
                run_id=ctx.run_id,
                input_dir=wf_dir / "input",
                output_dir=wf_dir / "output",
                scratch_dir=wf_dir / "scratch",
                inputs=[],
            )
            bare_ctx = WorkflowContext(ctx, ag, rs_bare)
            for fn in (bare_ctx.paged_path, bare_ctx.skill_path, bare_ctx.context_pack_path, bare_ctx.workspace_path):
                with pytest.raises(ValueError, match="not configured"):
                    fn("a.txt")

            # Undeclared step in agent.tools raises RunSettingError.
            with pytest.raises(RunSettingError, match="not declared in agent.tools"):
                bare_ctx.step("other_step", {}, lambda: None)

            # Prewritten response.json is unlinked if output_schema validation fails.
            def _bad_schema_wf(wctx: WorkflowContext) -> WorkflowResult:
                wctx.write_output_json("response.json", {"bad": 1})
                return WorkflowResult(text="bad", data={"bad": 1})

            wb_bad = WorkflowBackend(workflows={"bad_wf": _bad_schema_wf})
            ag_bad = AgentSpec(
                name="wf_bad",
                backend="workflow",
                model="workflow:bad_wf",
                prompt="go",
                output_schema={"type": "object", "required": ["must_exist"]},
            )
            with pytest.raises(Exception):
                await wb_bad.execute(ctx, ag_bad, rs_bare)
            assert not (wf_dir / "output" / "response.json").exists()

            # Atomic write error cleanup branch in write_output_text.
            with patch("provrun.backends.workflow.os.replace", side_effect=OSError("disk full")):
                with pytest.raises(OSError, match="disk full"):
                    bare_ctx.write_output_text("fail.txt", "abc")

    asyncio.run(_run_wf())

    # LiteLLM: _is_utf8_text streaming past 64 KiB boundary (valid multibyte + invalid bytes past 64 KiB + NUL).
    big_valid = tmp_path / "big_utf8.bin"
    big_valid.write_bytes(b"a" * 65535 + "é".encode("utf-8") + b"z" * 100)
    assert _is_utf8_text(big_valid) is True
    big_bad = tmp_path / "big_bad.bin"
    big_bad.write_bytes(b"a" * 70000 + b"\xff\xfe")
    assert _is_utf8_text(big_bad) is False
    big_nul = tmp_path / "big_nul.bin"
    big_nul.write_bytes(b"a" * 70000 + b"\x00")
    assert _is_utf8_text(big_nul) is False

    # LiteLLM _PROVIDER_KEY_ENV extended providers.
    assert _leased_api_key("azure-foundry/m1", {"AZURE_AI_API_KEY": "k1"}) == "k1"
    assert _leased_api_key("bedrock/m1", {"AWS_BEARER_TOKEN_BEDROCK": "k2"}) == "k2"
    assert _leased_api_key("vertex/m1", {"GOOGLE_API_KEY": "k3"}) == "k3"
    assert _leased_api_key("deepseek/m1", {"DEEPSEEK_API_KEY": "k4"}) == "k4"
    assert _leased_api_key("xai/m1", {"XAI_API_KEY": "k5"}) == "k5"


def test_group_c_profiles_access_models_spec_code_pkg_outputs(tmp_path: Path) -> None:
    """Cover Group C: profiles, access.check_mcp_uri, models, spec, code_pkg, worker_protocol, outputs."""
    cat, _ = _make_local_catalog(tmp_path)

    # profiles: stale field_origins pruned on scalar override; allowed_mcp_servers ?at= normalization.
    parent = {
        "metadata": {"name": "base", "extra": {"a": 1, "b": 2}},
        "access": {"allowed_mcp_servers": ["mcp://acme/risk/dev/srv?at=commit:abc"]},
        "execution": {"max_timeout": 30.0},
    }
    child = {
        "metadata": "flat-override",
        "access": {"allowed_mcp_servers": ["mcp://acme/risk/dev/srv"]},
    }
    res = resolve_profile(child, parent)
    assert "metadata.extra.a" not in res.field_origins
    assert res.field_origins["metadata"] == "overridden"
    assert not any("allowed_mcp_servers" in w for w in res.warnings)

    # Nested mapping replaced by scalar inside section also prunes nested origins.
    res2 = resolve_profile({"metadata": {"extra": "scalar"}}, parent)
    assert "metadata.extra.a" not in res2.field_origins
    assert res2.field_origins["metadata.extra"] == "overridden"

    # math.isfinite in _as_pos_float_opt and check_limits.
    with pytest.raises(ProveviError, match="finite positive number"):
        compile_profile_policy({"execution": {"max_timeout": float("inf")}})
    pol = compile_profile_policy(
        {
            "execution": {"allowed_models": ["openai/gpt-4o-mini"], "max_timeout": 30.0, "max_request_limit": 5},
            "data": {"db": {"read_only": True, "max_rows": 100}},
            "access": {"allowed_mcp_servers": ["mcp://acme/risk/dev/srv?at=commit:abc"]},
        }
    )
    with pytest.raises(ProveviError, match="exceeds profile"):
        pol.check_limits({"timeout": float("nan")})
    with pytest.raises(ProveviError, match="exceeds profile"):
        pol.check_limits({"request_limit": 0})
    # Delimiter equivalence (openai: vs openai/).
    pol.check_model("openai:gpt-4o-mini")
    # check_uri_scheme strips ?at= on allowed_mcp_servers.
    pol.check_uri_scheme("mcp", mcp_server="srv", mcp_uri="mcp://acme/risk/dev/srv?at=commit:def")
    # check_db_access enforces read_only and max_rows.
    pol.check_db_access(read_only=True, rows=50)
    with pytest.raises(ProveviError, match="read_only"):
        pol.check_db_access(read_only=False)
    with pytest.raises(ProveviError, match="max_rows"):
        pol.check_db_access(read_only=True, rows=101)

    # compile_profile_policy strips /profile.yaml from chain pinned_uri.
    cat.put("profile://acme/risk/dev/p1/profile.yaml", yaml.safe_dump({"metadata": {"name": "p1"}}).encode("utf-8"))
    ch = read_profile_chain(cat, "profile://acme/risk/dev/p1")
    pol_ch = compile_profile_policy(ch)
    assert pol_ch.profile_pin is not None and not pol_ch.profile_pin.endswith("/profile.yaml")

    # _unwrap_leaf bool vs int in allowed_values.
    with pytest.raises(ProveviError, match="allowed_values"):
        convert_wrapped_profile({"metadata": {"flag": {"value": True, "allowed_values": [1]}}})
    with pytest.raises(ProveviError, match="allowed_values"):
        convert_wrapped_profile({"metadata": {"flags": {"value": [False], "allowed_values": [0]}}})

    # access.check_mcp_uri exact-case org/env + percent-encoding rejection.
    scope = RunScope("run-1", "acme", "risk", "dev", "alice")
    assert "percent-encoding" in (check_mcp_uri(parse_uri("mcp://acme/risk/dev/s%251"), scope) or "")
    assert "not this run's org" in (check_mcp_uri(parse_uri("mcp://ACME/risk/dev/s1"), scope) or "")
    assert "not this run's env" in (check_mcp_uri(parse_uri("mcp://acme/risk/DEV/s1"), scope) or "")

    # models: _check_credential_ref does not echo raw secret, pinned_model_id non-empty str, case-insensitive observed.
    with pytest.raises(RunSettingError) as exc_info:
        _check_credential_ref("sk-super-secret-value-123", "test")
    assert "sk-super-secret-value-123" not in str(exc_info.value)
    with pytest.raises(RunSettingError, match="pinned_model_id"):
        parse_model_manifest(yaml.safe_dump({"provider": "openai", "pinned_model_id": 12345}), uri="model://a/b/c/m")
    with pytest.raises(RunSettingError, match="reserved"):
        write_agent(cat, "agent://Observed/risk/dev/a1", {"model": "openai/gpt-4o-mini"})

    # ModelResolver.resolve_prompt wraps IsADirectoryError as RunSettingError.
    cat.put("prompt://acme/risk/dev/dir/sub.txt", b"hi")
    with pytest.raises(RunSettingError, match="cannot read prompt"):
        ModelResolver().resolve_prompt(cat, "prompt://acme/risk/dev/dir")

    # spec: skill:// scheme, sorted(unknown, key=repr), build_rerun_spec FileStore root fallback.
    with pytest.raises(ValueError, match="skill://"):
        AgentSpec(name="a", backend="litellm", model="openai/gpt-4o-mini", prompt="p", skills=["data://a/b/c/d"])
    with pytest.raises(ValueError, match="unknown keys"):
        AgentSpec.from_dict({"name": "a", "backend": "litellm", "model": "m", "prompt": "p", 1: "x", "z": "y"})
    with pytest.raises(RunFileError, match="unknown sections"):
        RunFile.from_dict({"agent": {}, 1: "x", "z": "y"})
    with pytest.raises(RunFileError, match="unknown keys"):
        RunSettings.from_dict({"org": "a", "domain": "d", "env": "dev", "actor": "u", 1: "x", "z": "y"})

    fs_runs = tmp_path / "fs_runs"
    broker = StubBroker(allow=[], physical_schemes=cat.stores.keys())
    fs_out = asyncio.run(
        run_agent(
            AgentSpec(
                name="a",
                backend="litellm",
                model="openai/gpt-4o-mini",
                prompt="hi",
                settings={"mock_response": "ok"},
            ),
            catalog=cat,
            runs_root=fs_runs,
            org="acme",
            domain="risk",
            env="dev",
            actor="tester",
        )
    )
    rerun_doc = build_rerun_spec(FileStore(fs_runs), fs_out.run_id)
    assert rerun_doc["agent"]["prompt"] == "hi"

    # code_pkg: uid:gid validation, unknown nested keys, io_schema URI validation, code.yaml directory guard.
    with pytest.raises(RunSettingError, match="uid:gid"):
        ContainerRuntime(image="ghcr.io/a/b:1", entrypoint=("python", "w.py"), user="root")
    base_cm = {
        "api_version": "provrun.code/v1",
        "kind": "workflow",
        "name": "wf1",
        "source": {"repo": "github://o/r", "commit": "a" * 40},
        "runtime": {"local_uv": {"entrypoint": ["python", "w.py"]}},
    }
    with pytest.raises(RunSettingError, match="source has unknown keys"):
        parse_code_manifest({**base_cm, "source": {**base_cm["source"], "bogus": 1}})
    with pytest.raises(RunSettingError, match="runtime has unknown keys"):
        parse_code_manifest({**base_cm, "runtime": {**base_cm["runtime"], "bogus": 1}})
    with pytest.raises(RunSettingError, match="runtime.local_uv has unknown keys"):
        parse_code_manifest({**base_cm, "runtime": {"local_uv": {"entrypoint": ["python", "w.py"], "bogus": 1}}})
    with pytest.raises(RunSettingError, match="runtime.container has unknown keys"):
        parse_code_manifest(
            {
                **base_cm,
                "runtime": {"container": {"image": "ghcr.io/a/b:1", "entrypoint": ["python", "w.py"], "bogus": 1}},
            }
        )
    with pytest.raises(RunSettingError, match="io_schema"):
        parse_code_manifest({**base_cm, "io_schema": {"input": 123}})
    with pytest.raises(RunSettingError, match="io_schema"):
        parse_code_manifest({**base_cm, "io_schema": {"input": "not a uri"}})
    valid_io = parse_code_manifest({**base_cm, "io_schema": {"input": "data://acme/risk/dev/s.json", "opt": None}})
    assert valid_io.io_schema == {"input": "data://acme/risk/dev/s.json"}
    cat.put("code+pkg://acme/risk/dev/isdir/code.yaml/nested.txt", b"x")
    with pytest.raises(RunSettingError, match="not a directory"):
        read_code_pkg(cat, "code+pkg://acme/risk/dev/isdir")

    # worker_protocol: reject negative usage counters.
    with _open_ctx(cat, broker, tmp_path / "wp_run", "run-20261216T000005Z-eeeeeeee") as ctx:
        imp = TraceImporter(ctx, tmp_path / "wp_events.ndjson")
        with pytest.raises(ProvrunError, match="non-negative"):
            imp._ingest_line(
                json.dumps(
                    {"schema": WORKER_PROTOCOL, "seq": 1, "kind": "step_completed", "usage": {"tokens": -1}}
                ).encode("utf-8")
            )

    # outputs.Outputter.collect rejects hardlinked files (st_nlink != 1).
    out_run_dir = tmp_path / "out_hardlink"
    outside = tmp_path / "outside.txt"
    outside.write_text("secret", encoding="utf-8")
    with _open_ctx(cat, broker, out_run_dir, "run-20261216T000006Z-ffffffff") as ctx:
        (ctx.folder / "output").mkdir(parents=True, exist_ok=True)
        os.link(outside, ctx.folder / "output" / "linked.txt")
        rs_hl = RunSpec(
            run_id=ctx.run_id,
            inputs=[],
            input_dir=ctx.folder / "input",
            output_dir=ctx.folder / "output",
            scratch_dir=ctx.folder / "scratch",
        )
        with pytest.raises(ValueError, match="hard links"):
            Outputter().collect(ctx, rs_hl)


def test_group_d_runner_executors_sweep_and_cli(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """Cover Group D: preflight_isolated_sweep, DagRunExecutor, JudgeExecutor, sweep lint/mermaid, CLI."""
    cat, cfg_path = _make_local_catalog(tmp_path)
    store = SqliteStore(tmp_path / "ev.db")
    runs_root = tmp_path / "runs"

    # Seed prompt, profile, project, app, and code package.
    cat.put("prompt://acme/risk/dev/q1.txt", b"Question 1")
    cat.put("prompt://acme/risk/dev/q2.txt", b"Question 2")
    cat.put("prompt://acme/risk/dev/judge.txt", b"Judge prompt text")
    prof_doc = {
        "metadata": {"name": "p1"},
        "sandbox": {"network_mode": "host"},
        "access": {
            "allowed_schemes": ["data", "prompt", "model", "project", "app", "experiment", "profile", "code+pkg"]
        },
    }
    cat.put("profile://acme/risk/dev/p1/profile.yaml", yaml.safe_dump(prof_doc).encode("utf-8"))
    write_project(
        cat,
        "project://acme/risk/dev/proj1",
        ProjectManifest(
            kind="agent",
            description="test project",
            default_experiment="experiment://acme/risk/dev/proj1/exp1",
        ),
    )
    cat.put(
        "experiment://acme/risk/dev/proj1/exp1/experiment.yaml",
        yaml.safe_dump(
            {"kind": "agent-eval", "description": "exp1", "project": "project://acme/risk/dev/proj1"}
        ).encode("utf-8"),
    )
    cat.commit("experiment://acme/risk/dev/proj1/exp1", "seed exp1")
    write_app(
        cat,
        "app://acme/risk/dev/proj1/app1",
        AppManifest(
            name="app1",
            status="active",
            profile_pin="profile://acme/risk/dev/p1",
            default_experiment="experiment://acme/risk/dev/proj1/exp1",
            surfaces=("cli",),
        ),
    )

    # preflight_isolated_sweep: validates questions[1:] prompt://, aggregates network_mode, handles mock_response=None.
    sw_spec = SweepSpec.from_dict(
        {
            "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
            "setups": [
                {
                    "name": "s1",
                    "backend": "litellm",
                    "model": "openai/gpt-4o-mini",
                    "settings": {"mock_response": None, "network_mode": "none"},
                },
                {
                    "name": "s2",
                    "backend": "litellm",
                    "model": "openai/gpt-4o-mini",
                    "settings": {"network_mode": "internal"},
                },
            ],
            "questions": [
                {"id": "q1", "prompt": "prompt://acme/risk/dev/q1.txt", "mock_response": "r1"},
                {"id": "q2", "prompt": "prompt://acme/risk/dev/q2.txt", "mock_response": "r2"},
            ],
        }
    )
    pf = preflight_isolated_sweep(cat, sw_spec, profile_pin="profile://acme/risk/dev/p1")
    assert pf.network_mode == "internal"

    # Bad prompt:// on questions[1] fails preflight_isolated_sweep.
    sw_bad_q2 = SweepSpec.from_dict(
        {
            "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
            "setups": [{"name": "s1", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
            "questions": [
                {"id": "q1", "prompt": "prompt://acme/risk/dev/q1.txt", "mock_response": "r1"},
                {"id": "q2", "prompt": "prompt://acme/risk/dev/missing.txt", "mock_response": "r2"},
            ],
        }
    )
    with pytest.raises(RunSettingError, match="cannot pin prompt"):
        preflight_isolated_sweep(cat, sw_bad_q2)

    # format_sweep_dag_mermaid deduplicates cross-setup edges to same target.
    sw_dup_edges = SweepSpec.from_dict(
        {
            "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
            "setups": [
                {"name": "s1", "backend": "litellm", "model": "openai/gpt-4o-mini"},
                {"name": "s2", "backend": "litellm", "model": "openai/gpt-4o-mini"},
            ],
            "questions": [
                {"id": "q1", "prompt": "p1"},
                {"id": "q2", "prompt": "p2", "depends_on": ["s1:q1", "s2:q1"]},
            ],
        }
    )
    mmd = format_sweep_dag_mermaid(sw_dup_edges)
    assert mmd.count("q1 --> q2") == 1

    # lint_sweep_spec validates code+pkg:// and mcp.yaml via read_mcp.
    cm = CodeManifest(
        kind="workflow",
        name="wf_pkg",
        source=CodeSource(repo="github://o/r", commit="a" * 40),
        local_uv=LocalUvRuntime(entrypoint=("python", "w.py")),
        container=ContainerRuntime(image="ghcr.io/o/img:1", entrypoint=("python", "w.py")),
    )
    write_code_pkg(cat, "code+pkg://acme/risk/dev/wf_pkg", cm)
    sw_lint = {
        "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
        "setups": [
            {"name": "s_ok", "backend": "workflow", "model": "code+pkg://acme/risk/dev/wf_pkg"},
            {
                "name": "s_bad",
                "backend": "workflow",
                "model": "code+pkg://acme/risk/dev/missing_pkg",
                "mcp_servers": ["mcp://acme/risk/dev/missing_mcp"],
            },
        ],
        "questions": [{"id": "q1", "prompt": "p1"}],
    }
    lres = lint_sweep_spec(sw_lint, catalog=cat)
    assert lres.ok is False, lres.issues
    assert any(i.path == "setups[1].model" and i.severity == "error" for i in lres.issues), lres.issues
    assert any(i.path == "setups[1].mcp_servers[0]" and i.severity == "error" for i in lres.issues), lres.issues
    assert not any("setups[0]" in i.path for i in lres.issues), lres.issues

    # DagRunExecutor init guards: session_id, code_pin, image_digest; profile scheme check on project/app.
    with pytest.raises(RunSettingError, match="session_id"):
        DagRunExecutor(sw_spec, session_id="bad id!")
    with pytest.raises(RunSettingError, match="code_pin"):
        DagRunExecutor(sw_spec, code_pin="   ")
    with pytest.raises(RunSettingError, match="image_digest"):
        DagRunExecutor(sw_spec, image_digest="")

    deny_proj_prof = {"metadata": {"name": "no-proj"}, "access": {"denied_schemes": ["project", "app"]}}
    cat.put("profile://acme/risk/dev/noproj/profile.yaml", yaml.safe_dump(deny_proj_prof).encode("utf-8"))
    with pytest.raises(RunSettingError, match="denies URI scheme"):
        run_sweep_sync(
            sw_spec,
            catalog=cat,
            store=store,
            runs_root=runs_root,
            project="project://acme/risk/dev/proj1",
            profile_pin="profile://acme/risk/dev/noproj",
        )

    # DagRunExecutor programmatic TelemetryPolicy serialization + handle failed status precedence.
    pol_obj = TelemetryPolicy.deny_all()
    assert load_policy(pol_obj.to_dict()).digest() == pol_obj.digest()
    with pytest.raises(RunSettingError):
        load_policy({"unknown_key": 1})

    # JudgeExecutor session_id validation and prompt:// resolution on RubricJudge.
    with pytest.raises(RunSettingError, match="session_id"):
        RubricJudge(
            store,
            run_ids=["run-1"],
            metric_name="m",
            judge_spec=AgentSpec(name="j", backend="litellm", model="openai/gpt-4o-mini", prompt="p"),
            session_id="bad id!",
        )

    # Run a sweep cell, then judge it with prompt:// via RubricJudge + provr judge CLI (on_judge_run_id).
    sw_mock = SweepSpec.from_dict(
        {
            "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
            "setups": [{"name": "s1", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
            "questions": [{"id": "q1", "prompt": "hi", "mock_response": "42"}],
        }
    )
    sw_out = run_sweep_sync(sw_mock, catalog=cat, store=store, runs_root=runs_root, skip_existing=False)
    leaf_rid = sw_out.cells[0].run_id
    assert leaf_rid is not None
    rj = RubricJudge(
        store,
        run_ids=[leaf_rid],
        metric_name="acc",
        rubric="check",
        catalog=cat,
        runs_root=runs_root,
        judge_spec=AgentSpec(
            name="j",
            backend="litellm",
            model="openai/gpt-4o-mini",
            prompt="prompt://acme/risk/dev/judge.txt",
            settings={"mock_response": '{"score": 1.0, "rationale": "ok"}'},
        ),
    )
    asmts = asyncio.run(rj.execute())
    assert len(asmts) == 1 and asmts[0]["value"] == 1.0

    # provr judge CLI wires on_judge_run_id and validates --session-id.
    rc_bad_sid = provr_main(
        [
            "judge",
            leaf_rid,
            "--store",
            f"sqlite:///{tmp_path / 'ev.db'}",
            "--metric",
            "acc2",
            "--model",
            "openai/gpt-4o-mini",
            "--mock-response",
            '{"score": 0.9, "rationale": "good"}',
            "--session-id",
            "bad id!",
        ]
    )
    assert rc_bad_sid == 1
    capsys.readouterr()
    rc_judge = provr_main(
        [
            "judge",
            leaf_rid,
            "--config",
            str(cfg_path),
            "--store",
            f"sqlite:///{tmp_path / 'ev.db'}",
            "--runs",
            str(runs_root),
            "--executions-db",
            str(tmp_path / "j_exec.db"),
            "--metric",
            "acc2",
            "--model",
            "openai/gpt-4o-mini",
            "--mock-response",
            '{"score": 0.9, "rationale": "good"}',
        ]
    )
    assert rc_judge == 0
    capsys.readouterr()

    # CLI _dry_run_preflight parses --code-dir/code.yaml and allows app-inherited profile_pin before network_mode.
    local_code = tmp_path / "local_code"
    local_code.mkdir()
    (local_code / "code.yaml").write_text(yaml.safe_dump(cm.to_dict()), encoding="utf-8")
    rf_code = RunFile.from_dict(
        {
            "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
            "agent": {
                "name": "a",
                "backend": "workflow",
                "model": "workflow:wf_pkg",
                "prompt": "go",
                "settings": {"runtime": "docker"},
            },
        }
    )
    dry = _dry_run_preflight(
        rf_code,
        catalog=cat,
        store=None,
        store_uri=None,
        mode=None,
        bundle_scheme=None,
        app=None,
        project=None,
        profile_pin=None,
        code_dir=local_code,
    )
    assert dry["agent"]["code_sha256"]
    assert dry["agent"]["container_image"] == "ghcr.io/o/img:1"

    # CLI --tools-dir on provr run and provr sweep + runtime conflict check + bad --session-id.
    tools_dir = tmp_path / "my_tools"
    tools_dir.mkdir()
    (tools_dir / "tmod.py").write_text("async def ping_t(ctx): return 'pong'\nTOOLS = [ping_t]\n", encoding="utf-8")
    rf_path = tmp_path / "run.yaml"
    rf_path.write_text(
        yaml.safe_dump(
            {
                "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
                "agent": {
                    "name": "a",
                    "backend": "litellm",
                    "model": "openai/gpt-4o-mini",
                    "prompt": "hi",
                    "settings": {"mock_response": "ok", "runtime": "bwrap"},
                },
            }
        ),
        encoding="utf-8",
    )
    assert provr_main(["run", str(rf_path), "--config", str(cfg_path), "--session-id", "bad id!"]) == 1
    assert provr_main(["run", str(rf_path), "--config", str(cfg_path), "--runtime", "none"]) == 1
    capsys.readouterr()

    sw_path = tmp_path / "sweep.yaml"
    sw_path.write_text(
        yaml.safe_dump(
            {
                "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
                "setups": [{"name": "s1", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
                "questions": [{"id": "q1", "prompt": "hi", "mock_response": "ok"}],
            }
        ),
        encoding="utf-8",
    )
    assert provr_main(["sweep", str(sw_path), "--config", str(cfg_path), "--session-id", "bad id!"]) == 1
    assert (
        provr_main(
            [
                "sweep",
                str(sw_path),
                "--config",
                str(cfg_path),
                "--runs",
                str(runs_root),
                "--tools-dir",
                str(tools_dir),
                "--no-skip-existing",
            ]
        )
        == 0
    )
    capsys.readouterr()


def test_group_e_orchestrator_docker_sandbox_secrets_staging_stagers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Cover Group E: orchestrator, worker, docker_orchestrator, sandbox_uv, secrets, staging_transport, stagers, fs."""
    # ExecutionPlan validation (bool max_parallel, non-ProfilePolicy profile).
    rs = RunSettings(org="acme", domain="risk", env="dev", actor="alice")
    with pytest.raises(RunSettingError, match="max_parallel"):
        ExecutionPlan(kind="single_run", run_settings=rs, max_parallel=True)
    with pytest.raises(RunSettingError, match="ProfilePolicy"):
        ExecutionPlan(kind="single_run", run_settings=rs, profile="not-a-policy")  # type: ignore[arg-type]

    # build_worker_env skips lease env keys with = or NUL.
    bad_lease = SecretLease(ref="env:BAD", scheme="env", env_vars={"BAD=KEY": "1", "GOOD_KEY": "2"})
    wenv = build_worker_env(RuntimeConfig(), leases=[bad_lease], base_environ={})
    assert "BAD=KEY" not in wenv and wenv["GOOD_KEY"] == "2"

    # LocalProcessOrchestrator bounded eviction of _tasks/_proc_waiters/_results.
    exec_store = SqliteExecutionStore(tmp_path / "exec.db")
    orch = LocalProcessOrchestrator(exec_store, work_dir=tmp_path / "work")
    orch._max_cached_entries = 1

    async def _exercise_evict() -> None:
        t1 = asyncio.create_task(asyncio.sleep(0))
        t2 = asyncio.create_task(asyncio.sleep(0))
        await asyncio.gather(t1, t2)
        orch._tasks = {"e1": t1, "e2": t2}
        orch._proc_waiters = {"e1": t1, "e2": t2}  # type: ignore[dict-item]
        orch._results = {"e1": 1, "e2": 2}
        orch._evict_finished()
        assert len(orch._tasks) == 1
        assert len(orch._proc_waiters) == 1
        assert len(orch._results) == 1

    asyncio.run(_exercise_evict())

    # LocalDockerOrchestrator bounded eviction & transition_status-before-append_event.
    d_orch = LocalDockerOrchestrator(exec_store, work_dir=tmp_path / "dwork")
    d_orch._max_cached_entries = 1

    async def _exercise_docker_evict() -> None:
        t1 = asyncio.create_task(asyncio.sleep(0))
        t2 = asyncio.create_task(asyncio.sleep(0))
        await asyncio.gather(t1, t2)
        d_orch._tasks = {"d1": t1, "d2": t2}  # type: ignore[dict-item]
        d_orch._results = {"d1": 1, "d2": 2}
        d_orch._evict_finished()
        assert len(d_orch._tasks) == 1 and len(d_orch._results) == 1

    asyncio.run(_exercise_docker_evict())

    # orchestrator_worker SIGTERM handler restores previous handler and invokes container stop on signal.
    payload_p = tmp_path / "bad_worker_payload.json"
    ev_log = tmp_path / "ev.ndjson"
    res_p = tmp_path / "res.json"
    eid_sig = ExecutionPlan(kind="single_run", run_settings=rs).execution_id
    exec_store.upsert(
        ExecutionHandle(
            execution_id=eid_sig,
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
            requested_by="alice",
            event_log_path=str(ev_log),
        )
    )
    payload_p.write_text(
        json.dumps(
            {
                "execution_id": eid_sig,
                "kind": "unknown_kind",
                "executions_db": str(tmp_path / "exec.db"),
                "event_log_path": str(ev_log),
                "result_path": str(res_p),
                "payload": {},
            }
        ),
        encoding="utf-8",
    )
    before_sig = signal.getsignal(signal.SIGTERM)
    assert run_worker_payload(payload_p) == 1
    assert signal.getsignal(signal.SIGTERM) is before_sig

    # sandbox_uv: symlink loop guard, venv_dir symlink check, extra_env key validation, _touch_events_nofollow.
    loop_a = tmp_path / "loop_a"
    loop_b = tmp_path / "loop_b"
    loop_a.symlink_to(loop_b)
    loop_b.symlink_to(loop_a)
    with pytest.raises(ProvrunError, match="symlink loop"):
        _python_prefix_binds(loop_a)

    for sub in ("code", "in", "out", "scr", "ev"):
        (tmp_path / sub).mkdir()
    sym_venv = tmp_path / "sym_venv"
    sym_venv.symlink_to(tmp_path / "code")
    with pytest.raises(ProvrunError, match="venv_dir must not be a symlink"):
        build_bwrap_command(
            entrypoint=("python", "w.py"),
            code_dir=tmp_path / "code",
            input_dir=tmp_path / "in",
            output_dir=tmp_path / "out",
            scratch_dir=tmp_path / "scr",
            events_dir=tmp_path / "ev",
            venv_dir=sym_venv,
        )
    with pytest.raises(ProvrunError, match="invalid extra_env"):
        build_bwrap_command(
            entrypoint=("python", "w.py"),
            code_dir=tmp_path / "code",
            input_dir=tmp_path / "in",
            output_dir=tmp_path / "out",
            scratch_dir=tmp_path / "scr",
            events_dir=tmp_path / "ev",
            extra_env={"BAD=NAME": "1"},
        )
    with pytest.raises(ProvrunError, match="venv_dir must not be a symlink"):
        build_sandbox_exec_command(
            entrypoint=("python", "w.py"),
            code_dir=tmp_path / "code",
            input_dir=tmp_path / "in",
            output_dir=tmp_path / "out",
            scratch_dir=tmp_path / "scr",
            events_dir=tmp_path / "ev",
            venv_dir=sym_venv,
        )
    sym_ev = tmp_path / "sym_events.ndjson"
    sym_ev.symlink_to(tmp_path / "target_ev.ndjson")
    with pytest.raises(ProvrunError, match="cannot open events file safely"):
        _touch_events_nofollow(sym_ev)

    # secrets: _check_env_key, LocalEncryptedSecretsManager O_NOFOLLOW + delete_secret strip + lock-before-exists.
    with pytest.raises(SecretError, match="invalid environment variable"):
        _check_env_key("A=B")
    with pytest.raises(SecretError, match="invalid environment variable"):
        LocalEnvSecretsManager(environ={"A": "1"}).resolve("env:A", target_env="BAD\x00KEY")

    vault_dir = tmp_path / "vault_box"
    vault_dir.mkdir()
    vault = LocalEncryptedSecretsManager(vault_dir / "v.enc", passphrase="pw")
    assert vault.list_keys() == []
    vault.set_secret("mykey", "val1")
    assert vault.delete_secret("  mykey  ") is True
    assert vault.delete_secret("   ") is False
    # Missing parent directory branch on list_keys / resolve.
    missing_vault = LocalEncryptedSecretsManager(tmp_path / "no_such_dir" / "v.enc", passphrase="pw")
    assert missing_vault.list_keys() == []
    with pytest.raises(SecretError, match="was not found"):
        missing_vault.resolve("local-vault:k")

    # AzureKeyVaultSecretsManager validates target_env via _check_env_key.
    az_sm = AzureKeyVaultSecretsManager(
        client_factory=lambda _v: SimpleNamespace(get_secret=lambda _s: SimpleNamespace(value="sec"))
    )
    with pytest.raises(SecretError, match="invalid environment variable"):
        az_sm.resolve("azure-kv:myvault/mysec", target_env="BAD=KEY")

    # staging_transport: invalid port / port 0, HTTPError.close(), cached.stat() OSError fallback.
    nb_cache = NodeBlobCache(tmp_path / "nb")
    transport = RemoteStagingTransport(nb_cache, allow_http_loopback=True)
    with pytest.raises(InputCheckError, match="invalid port"):
        transport._validate_download_url("https://example.com:badport/blob")
    with pytest.raises(InputCheckError, match="1..65535"):
        transport._validate_download_url("https://example.com:0/blob")

    closed_flag = {"closed": False}

    class _SpyHttpError(urllib.error.HTTPError):
        def close(self) -> None:
            closed_flag["closed"] = True
            super().close()

    def _raise_http(*_a: Any, **_k: Any) -> Any:
        raise _SpyHttpError("https://example.com/b", 403, "Forbidden", {}, io.BytesIO(b""))

    with patch("provrun.staging_transport.urllib.request.OpenerDirector.open", side_effect=_raise_http):
        with pytest.raises(InputCheckError, match="HTTP 403"):
            transport._default_fetch("https://example.com/b")
    assert closed_flag["closed"] is True
    closed_flag["closed"] = False
    with patch("provrun.staging_transport.urllib.request.OpenerDirector.open", side_effect=_raise_http):
        with pytest.raises(InputCheckError, match="HTTP 403"):
            transport._stream_fetch_to_file("https://example.com/b", tmp_path / "dl.tmp")
    assert closed_flag["closed"] is True

    # fetch_blob survives OSError on cached.stat() (concurrent unlink) and falls back to fetcher.
    blob_bytes = b"hello-blob"
    import hashlib

    blob_sha = hashlib.sha256(blob_bytes).hexdigest()
    transport_f = RemoteStagingTransport(nb_cache, fetcher=lambda _u: blob_bytes)
    vanished = tmp_path / "vanished_blob"
    orig_get_blob = nb_cache.get_blob
    get_calls = {"n": 0}

    def _vanish_once(sha: str) -> Path | None:
        get_calls["n"] += 1
        if get_calls["n"] == 1:
            return vanished
        return orig_get_blob(sha)

    monkeypatch.setattr(nb_cache, "get_blob", _vanish_once)
    ref = StagingFileRef(rel_path="", sha256=blob_sha, size=len(blob_bytes), presigned_url="https://example.com/b")
    assert transport_f.fetch_blob(ref).read_bytes() == blob_bytes

    # stagers: prepare_paged_dir symlink guard + 0o755 mode, stage_workspace existing/symlink guard.
    cat, _ = _make_local_catalog(tmp_path / "st")
    broker = StubBroker(allow=[], physical_schemes=cat.stores.keys())
    st_folder = tmp_path / "st_run"
    with _open_ctx(cat, broker, st_folder, "run-20261216T000007Z-11111111") as ctx:
        rs_st = RunSpec(
            run_id=ctx.run_id,
            inputs=[],
            input_dir=ctx.folder / "input",
            output_dir=ctx.folder / "output",
            scratch_dir=ctx.folder / "scratch",
        )
        stager = LocalBindStager()
        pdir = stager.prepare_paged_dir(ctx, rs_st)
        assert (pdir.stat().st_mode & 0o777) == 0o755
        pdir.rmdir()
        pdir.symlink_to(tmp_path)
        with pytest.raises(ValueError, match="must not be a symlink"):
            stager.prepare_paged_dir(ctx, rs_st)
        (ctx.folder / "workspace").mkdir()
        with pytest.raises(ValueError, match="already exists"):
            stager.stage_workspace(ctx, rs_st)

    # provcat.fs.sync_readonly rejects symlinked parent directory.
    cat.put("data://acme/risk/dev/x.txt", b"sync-body")
    real_parent = tmp_path / "real_sync_parent"
    real_parent.mkdir()
    sym_parent = tmp_path / "sym_sync_parent"
    sym_parent.symlink_to(real_parent)
    with pytest.raises(UriError, match="symlinks are not allowed"):
        cat.fs(register=False).sync_readonly("data://acme/risk/dev/x.txt", sym_parent / "x.txt")


def test_group_f_pr6_edge_coverage(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Cover remaining edge branches across cli, executors, models, orchestrator, runner, sandbox_uv, secrets, sweep."""
    from provrun.cli import main as provr_main
    from provrun.executors import AgenticJudge, EloJudge, ReferenceJudge
    from provrun.models import _read_manifest_bytes
    from provrun.orchestrator import ExecutionOutcome
    from provrun.orchestrator_worker import run_worker_payload
    from provrun.runner import _resolve_project_and_app, preflight_isolated_sweep
    from provrun.sandbox_uv import _build_unisolated_command
    from provrun.sweep import SweepQuestion, SweepSetup, _find_existing_cell_run

    cat, cat_cfg = _make_local_catalog(tmp_path / "f")
    cat.put("prompt://acme/risk/dev/j.txt", b"judge carefully")
    cat.put("data://acme/risk/dev/ref.txt", b"expected answer")
    cat.put(
        "profile://acme/risk/dev/noapp/profile.yaml",
        yaml.safe_dump({"access": {"allowed_schemes": ["data", "prompt", "profile", "project"]}}).encode("utf-8"),
    )
    cat.put(
        "profile://acme/risk/dev/open/profile.yaml",
        yaml.safe_dump({"metadata": {"name": "open"}}).encode("utf-8"),
    )
    cat.put(
        "code+pkg://acme/risk/dev/pkg1/code.yaml",
        yaml.safe_dump(
            {
                "name": "pkg1",
                "kind": "workflow",
                "source": {"repo": "github://example/pkg1", "commit": "a" * 40},
                "runtime": {
                    "container": {
                        "image": "ghcr.io/example/pkg1:1@sha256:" + "b" * 64,
                        "entrypoint": ["python", "main.py"],
                    }
                },
            }
        ).encode("utf-8"),
    )
    cat.put("code+pkg://acme/risk/dev/pkg1/main.py", b"print('ok')\n")

    # 1. cli.py: --code-dir single_container with --profile-pin, and --tools-dir with pydantic-ai.
    code_dir = tmp_path / "cdir"
    code_dir.mkdir()
    (code_dir / "code.yaml").write_text(
        yaml.safe_dump(
            {
                "name": "cdirpkg",
                "kind": "workflow",
                "source": {"repo": "github://example/cdir", "commit": "c" * 40},
                "runtime": {
                    "container": {
                        "image": "ghcr.io/example/cdir:1@sha256:" + "d" * 64,
                        "entrypoint": ["python", "main.py"],
                    }
                },
            }
        ),
        encoding="utf-8",
    )
    run_yaml = tmp_path / "run_docker.yaml"
    run_yaml.write_text(
        yaml.safe_dump(
            {
                "agent": {"name": "a1", "backend": "workflow", "model": "workflow:fn", "prompt": "go"},
                "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "tester"},
            }
        ),
        encoding="utf-8",
    )
    captured_plans: list[Any] = []

    async def _fake_docker_submit(self: Any, plan: Any, **_kw: Any) -> ExecutionHandle:
        captured_plans.append(plan)
        return ExecutionHandle(
            execution_id=plan.execution_id,
            orchestrator_name=self.name,
            kind=plan.kind,
            status="completed",
            topology="in_process",
        )

    async def _fake_docker_wait(self: Any, handle: ExecutionHandle) -> ExecutionOutcome:
        return ExecutionOutcome(
            handle=handle,
            result=SimpleNamespace(
                run_id="run-docker-1",
                status="completed",
                folder=tmp_path / "runs_cli" / "run-docker-1",
                bundle_uri=None,
                result=SimpleNamespace(output="ok"),
                to_dict=lambda: {"run_id": "run-docker-1", "status": "completed"},
            ),
        )

    monkeypatch.setattr(LocalDockerOrchestrator, "submit", _fake_docker_submit)
    monkeypatch.setattr(LocalDockerOrchestrator, "wait", _fake_docker_wait)
    rc = provr_main(
        [
            "run",
            str(run_yaml),
            "--config",
            str(cat_cfg),
            "--runs",
            str(tmp_path / "runs_cli"),
            "--code-dir",
            str(code_dir),
            "--profile-pin",
            "profile://acme/risk/dev/open",
        ]
    )
    assert rc == 0
    assert (
        captured_plans and captured_plans[0].runtime_config.image is not None and captured_plans[0].profile is not None
    )

    # cli.py --tools-dir with pydantic-ai backend.
    tools_dir = tmp_path / "my_tools_cli"
    tools_dir.mkdir()
    pai_yaml = tmp_path / "run_pai.yaml"
    pai_yaml.write_text(
        yaml.safe_dump(
            {
                "agent": {"name": "pai1", "backend": "pydantic-ai", "model": "openai/gpt-4o-mini", "prompt": "hi"},
                "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "tester"},
            }
        ),
        encoding="utf-8",
    )
    proc_plans: list[Any] = []

    async def _fake_proc_submit(self: Any, plan: Any, **_kw: Any) -> ExecutionHandle:
        proc_plans.append(plan)
        return ExecutionHandle(
            execution_id=plan.execution_id,
            orchestrator_name=self.name,
            kind=plan.kind,
            status="completed",
            topology="in_process",
        )

    async def _fake_proc_wait(self: Any, handle: ExecutionHandle) -> ExecutionOutcome:
        return ExecutionOutcome(
            handle=handle,
            result=SimpleNamespace(
                run_id="run-pai-1",
                status="completed",
                folder=tmp_path / "runs_cli" / "run-pai-1",
                bundle_uri=None,
                result=SimpleNamespace(output="ok"),
                to_dict=lambda: {"run_id": "run-pai-1", "status": "completed"},
            ),
        )

    monkeypatch.setattr(LocalProcessOrchestrator, "submit", _fake_proc_submit)
    monkeypatch.setattr(LocalProcessOrchestrator, "wait", _fake_proc_wait)
    rc_pai = provr_main(
        [
            "run",
            str(pai_yaml),
            "--config",
            str(cat_cfg),
            "--runs",
            str(tmp_path / "runs_cli"),
            "--tools-dir",
            str(tools_dir),
        ]
    )
    assert rc_pai == 0
    assert proc_plans

    # 2. executors.py: DagRunExecutor code_pin/image_digest strip, app scheme, tool_registry, handle status override.
    base_sweep = SweepSpec(
        settings=RunSettings(org="acme", domain="risk", env="dev", actor="tester"),
        setups=[SweepSetup(name="s1", backend="litellm", model="openai/gpt-4o-mini", settings={"mock_response": "ok"})],
        questions=[SweepQuestion(id="q1", prompt="hi")],
    )
    dag_strip = DagRunExecutor(
        base_sweep,
        code_pin="  code+pkg://acme/risk/dev/pkg1  ",
        image_digest="  sha256:" + "a" * 64 + "  ",
    )
    assert dag_strip.code_pin == "code+pkg://acme/risk/dev/pkg1"
    assert dag_strip.image_digest == "sha256:" + "a" * 64

    write_project(cat, "project://acme/risk/dev/p1", ProjectManifest(kind="agent", description="d"))
    dag_app_denied = DagRunExecutor(
        base_sweep,
        catalog=cat,
        runs_root=tmp_path / "dag_denied",
        app="app://acme/risk/dev/p1/a1",
        profile_pin="profile://acme/risk/dev/noapp",
    )
    with pytest.raises(RunSettingError, match="forbids URI scheme 'app'"):
        asyncio.run(dag_app_denied.execute())

    # DagRunExecutor tool_registry forwarding for pydantic-ai setup.
    pai_sweep = SweepSpec(
        settings=RunSettings(org="acme", domain="risk", env="dev", actor="tester"),
        setups=[SweepSetup(name="s1", backend="pydantic-ai", model="openai/gpt-4o-mini")],
        questions=[SweepQuestion(id="q1", prompt="hi")],
    )
    seen_backends: list[Any] = []
    from provrun.executors import SingleRunExecutor

    orig_single_init = SingleRunExecutor.__init__

    def _spy_single_init(self: Any, *a: Any, **kw: Any) -> None:
        seen_backends.append(kw.get("backend"))
        orig_single_init(self, *a, **kw)

    async def _fake_single_exec(self: Any) -> Any:
        return SimpleNamespace(
            run_id="run-fake-pai",
            status="completed",
            folder=tmp_path / "dag_pai_cell",
            bundle=SimpleNamespace(pinned=None),
            error=None,
            result=SimpleNamespace(output="ok"),
        )

    with (
        patch.object(SingleRunExecutor, "__init__", _spy_single_init),
        patch.object(SingleRunExecutor, "execute", _fake_single_exec),
    ):
        dag_reg = DagRunExecutor(
            pai_sweep,
            catalog=cat,
            runs_root=tmp_path / "dag_pai",
            tool_registry=ToolRegistry(),
        )
        asyncio.run(dag_reg.execute())
    assert seen_backends and seen_backends[0] is not None

    # DagRunExecutor reconciles failed handle over dict status="completed".
    class _FailingHandleOrch(LocalProcessOrchestrator):
        async def submit(self, plan: Any, **_kw: Any) -> ExecutionHandle:
            return ExecutionHandle(
                execution_id=plan.execution_id,
                orchestrator_name=self.name,
                kind=plan.kind,
                status="failed",
                topology="in_process",
            )

        async def wait(self, handle: ExecutionHandle) -> ExecutionOutcome:
            return ExecutionOutcome(
                handle=handle,
                result={"run_id": "run-child-fail", "status": "completed", "folder": ""},
            )

    fail_orch = _FailingHandleOrch(SqliteExecutionStore(tmp_path / "exec_fail.db"))
    dag_fail_orch = DagRunExecutor(
        base_sweep,
        catalog=cat,
        runs_root=tmp_path / "dag_fail_orch",
        orchestrator=fail_orch,
    )
    fail_out = asyncio.run(dag_fail_orch.execute())
    assert fail_out.cells[0].status == "failed"

    # ReferenceJudge, AgenticJudge, EloJudge prompt:// resolution.
    evi_store = SqliteStore(tmp_path / "judge_edge.db")
    runs_j = tmp_path / "runs_j"
    cand_a = asyncio.run(
        run_agent(
            AgentSpec(
                name="ca",
                backend="litellm",
                model="openai/gpt-4o-mini",
                prompt="hi",
                settings={"mock_response": "ans a"},
            ),
            catalog=cat,
            runs_root=runs_j,
            store=evi_store,
            org="acme",
            domain="risk",
            env="dev",
            actor="tester",
        )
    )
    cand_b = asyncio.run(
        run_agent(
            AgentSpec(
                name="cb",
                backend="litellm",
                model="openai/gpt-4o-mini",
                prompt="hi",
                settings={"mock_response": "ans b"},
            ),
            catalog=cat,
            runs_root=runs_j,
            store=evi_store,
            org="acme",
            domain="risk",
            env="dev",
            actor="tester",
        )
    )
    ref_spec = AgentSpec(
        name="rj",
        backend="litellm",
        model="openai/gpt-4o-mini",
        prompt="prompt://acme/risk/dev/j.txt",
        settings={"mock_response": '{"score": 0.9, "rationale": "good"}'},
    )
    asyncio.run(
        ReferenceJudge(
            evi_store,
            run_ids=[cand_a.run_id],
            metric_name="m_ref",
            reference_uri="data://acme/risk/dev/ref.txt",
            judge_spec=ref_spec,
            catalog=cat,
            runs_root=runs_j,
            org="acme",
            domain="risk",
            env="dev",
            actor="tester",
        ).execute()
    )
    asyncio.run(
        AgenticJudge(
            evi_store,
            run_ids=[cand_a.run_id],
            metric_name="m_ag",
            rubric="check",
            judge_spec=ref_spec,
            catalog=cat,
            runs_root=runs_j,
            org="acme",
            domain="risk",
            env="dev",
            actor="tester",
        ).execute()
    )
    elo_spec = AgentSpec(
        name="ej",
        backend="litellm",
        model="openai/gpt-4o-mini",
        prompt="prompt://acme/risk/dev/j.txt",
        settings={"mock_response": '{"winner": "a", "rationale": "better"}'},
    )
    asyncio.run(
        EloJudge(
            evi_store,
            run_ids=[cand_a.run_id, cand_b.run_id],
            metric_name="m_elo",
            pairs=[(cand_a.run_id, cand_b.run_id)],
            rubric="prefer",
            judge_spec=elo_spec,
            catalog=cat,
            runs_root=runs_j,
            org="acme",
            domain="risk",
            env="dev",
            actor="tester",
        ).execute()
    )

    # 3. models.py: _read_manifest_bytes catches IsADirectoryError on file URI ending with filename.
    cat.put("model://acme/risk/dev/m1/model.yaml/sub.txt", b"nested")
    with pytest.raises(RunSettingError, match="missing model.yaml|cannot read manifest"):
        _read_manifest_bytes(cat, "model://acme/risk/dev/m1/model.yaml", "model.yaml")
    with pytest.raises(RunSettingError, match="cannot read manifest"):
        _read_manifest_bytes(cat, "model://acme/risk/dev/m_missing/model.yaml", "model.yaml")

    # 4. orchestrator.py: caller cancellation during LocalProcessOrchestrator.cancel re-raises cleanly.
    async def _test_cancel_reraises() -> None:
        es = SqliteExecutionStore(tmp_path / "exec_cancel.db")
        orch = LocalProcessOrchestrator(es)
        eid = "exec-cancel-caller"
        es.upsert(
            ExecutionHandle(
                execution_id=eid,
                orchestrator_name=orch.name,
                kind="single_run",
                status="running",
                topology="in_process",
            )
        )
        blocker = asyncio.Event()

        async def _stubborn() -> None:
            try:
                await blocker.wait()
            except asyncio.CancelledError:
                await asyncio.sleep(5)

        t = asyncio.create_task(_stubborn())
        await asyncio.sleep(0)
        orch._tasks[eid] = t
        cancel_task = asyncio.create_task(orch.cancel(eid))
        await asyncio.sleep(0.02)
        cancel_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await cancel_task
        t.cancel()
        try:
            await t
        except asyncio.CancelledError:
            pass

        # Also cover task raising a non-CancelledError exception during cancel.
        eid2 = "exec-cancel-exc"
        es.upsert(
            ExecutionHandle(
                execution_id=eid2,
                orchestrator_name=orch.name,
                kind="single_run",
                status="running",
                topology="in_process",
            )
        )

        async def _raises_on_cancel() -> None:
            try:
                await blocker.wait()
            except asyncio.CancelledError:
                raise RuntimeError("cleanup boom")

        t2 = asyncio.create_task(_raises_on_cancel())
        await asyncio.sleep(0)
        orch._tasks[eid2] = t2
        res_h = await orch.cancel(eid2)
        assert res_h.status == "cancelled"

    asyncio.run(_test_cancel_reraises())

    # 5. orchestrator_worker.py: SIGTERM handler stops containers and raises SystemExit(143).
    es_w = SqliteExecutionStore(tmp_path / "exec_worker_sig.db")
    sig_eid = "exec-worker-sigterm"
    es_w.upsert(
        ExecutionHandle(
            execution_id=sig_eid,
            orchestrator_name="local_process",
            kind="single_run",
            status="queued",
            topology="in_process",
        )
    )
    req_path = tmp_path / "sig_req.json"
    req_path.write_text(
        json.dumps(
            {
                "execution_id": sig_eid,
                "kind": "single_run",
                "executions_db": str(tmp_path / "exec_worker_sig.db"),
                "event_log_path": str(tmp_path / "sig_events.ndjson"),
                "result_path": str(tmp_path / "sig_res.json"),
                "payload": {},
            }
        ),
        encoding="utf-8",
    )
    import provrun.docker_orchestrator as docker_orch_mod

    stopped_labels: list[str] = []
    monkeypatch.setattr(
        docker_orch_mod,
        "_stop_managed_containers_by_label",
        lambda eid, docker_bin="docker": (stopped_labels.append(eid), (_ for _ in ()).throw(RuntimeError("boom"))),
    )

    def _trigger_sigterm(*_a: Any, **_k: Any) -> Any:
        handler = signal.getsignal(signal.SIGTERM)
        assert callable(handler)
        handler(signal.SIGTERM, None)

    with patch("provrun.orchestrator_worker._open_worker_catalog", side_effect=_trigger_sigterm):
        with pytest.raises(SystemExit) as sys_exc:
            run_worker_payload(req_path)
    assert sys_exc.value.code == 143
    assert stopped_labels == [sig_eid]

    # 6. runner.py: preflight_isolated_sweep heterogeneous runtime/image + _resolve_project_and_app mismatch.
    het_sweep = SweepSpec(
        settings=RunSettings(org="acme", domain="risk", env="dev", actor="tester"),
        setups=[
            SweepSetup(name="s1", backend="litellm", model="openai/gpt-4o-mini", settings={"mock_response": "a"}),
            SweepSetup(
                name="s2",
                backend="workflow",
                model="code+pkg://acme/risk/dev/pkg1",
                settings={"runtime": "single_container"},
            ),
        ],
        questions=[SweepQuestion(id="q1", prompt="hi")],
    )
    pf_het = preflight_isolated_sweep(cat, het_sweep, mode="lenient")
    assert pf_het.runtime == "single_container" and pf_het.image is not None

    with patch(
        "provevi.read_app",
        return_value=SimpleNamespace(uri="app://acme/risk/dev/p1/a1", project_uri="project://acme/risk/dev/p2"),
    ):
        with pytest.raises(RunSettingError, match="belongs to project"):
            _resolve_project_and_app(cat, "project://acme/risk/dev/p1", "app://acme/risk/dev/p1/a1")
        with pytest.raises(RunSettingError, match="belongs to project"):
            _resolve_project_and_app(cat, None, "app://acme/risk/dev/p1/a1")

    # 7. sandbox_uv.py: macos fresh events_dir + invalid extra_env on macos & local_uv.
    sb_code = tmp_path / "sb_code"
    sb_in = tmp_path / "sb_in"
    sb_out = tmp_path / "sb_out"
    sb_scr = tmp_path / "sb_scr"
    sb_ev = tmp_path / "sb_ev_fresh"
    for d in (sb_code, sb_in, sb_out, sb_scr):
        d.mkdir()
    cmd_mac, _ = build_sandbox_exec_command(
        code_dir=sb_code,
        input_dir=sb_in,
        output_dir=sb_out,
        scratch_dir=sb_scr,
        events_dir=sb_ev,
        entrypoint=("python", "w.py"),
    )
    assert cmd_mac[0] == "/usr/bin/sandbox-exec"
    assert (sb_ev / "events.ndjson").exists()
    with pytest.raises(ProvrunError, match="invalid extra_env"):
        build_sandbox_exec_command(
            code_dir=sb_code,
            input_dir=sb_in,
            output_dir=sb_out,
            scratch_dir=sb_scr,
            events_dir=sb_ev,
            entrypoint=("python", "w.py"),
            extra_env={"BAD=KEY": "1"},
        )
    with pytest.raises(ProvrunError, match="invalid extra_env"):
        _build_unisolated_command(
            code_dir=sb_code,
            input_dir=sb_in,
            output_dir=sb_out,
            scratch_dir=sb_scr,
            events_dir=sb_ev,
            skills_dir=None,
            venv_dir=None,
            python_executable=None,
            entrypoint=("python", "w.py"),
            extra_env={"BAD=KEY": "1"},
        )

    # 8. secrets.py: LocalEnvSecretsManager preleased_refs validates dest env key.
    monkeypatch.setenv("PRE_KEY", "secret-val")
    env_sm = LocalEnvSecretsManager(preleased_refs={"local-vault:k1": ("PRE_KEY",)})
    lease = env_sm.resolve("local-vault:k1", target_env="TARGET_KEY")
    assert lease.env_vars == {"TARGET_KEY": "secret-val"}
    with pytest.raises(SecretError, match="invalid environment variable"):
        env_sm.resolve("local-vault:k1", target_env="BAD=TARGET")

    # 9. sweep.py: _find_existing_cell_run resolves code+pkg:// pin (valid + missing).
    pkg_agent = AgentSpec(name="pkga", backend="workflow", model="code+pkg://acme/risk/dev/pkg1", prompt="go")
    assert (
        _find_existing_cell_run(
            evi_store,
            agent_id="pkga",
            spec_hash="h1",
            experiment=None,
            app=None,
            mode="lenient",
            bundle_scheme=None,
            parent_run=None,
            prompt="go",
            expected_inputs=(),
            catalog=cat,
            agent_spec=pkg_agent,
        )
        is None
    )
    bad_pkg_agent = AgentSpec(name="pkgb", backend="workflow", model="code+pkg://acme/risk/dev/missing", prompt="go")
    assert (
        _find_existing_cell_run(
            evi_store,
            agent_id="pkgb",
            spec_hash="h2",
            experiment=None,
            app=None,
            mode="lenient",
            bundle_scheme=None,
            parent_run=None,
            prompt="go",
            expected_inputs=(),
            catalog=cat,
            agent_spec=bad_pkg_agent,
        )
        is None
    )


def test_pr6_r1_must_fix_regressions(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Regression tests for all 5 PR 6 Round 1 MUST-FIX findings."""
    from pydantic_ai.models.test import TestModel

    from provrun.cli import main as provr_main
    from provrun.executors import SingleRunExecutor
    from provrun.orchestrator import ExecutionOutcome
    from provrun.orchestrator_worker import run_worker_payload
    from provrun.sweep import _find_existing_cell_run

    cat, cat_cfg = _make_local_catalog(tmp_path / "r1")
    cat.put("prompt://acme/risk/dev/j.txt", b"Base judge instructions.")
    cat.put("prompt://otherorg/risk/dev/secret.txt", b"Cross-org secret prompt.")
    cat.put("prompt://acme/risk/prod/unpinned.txt", b"Prod prompt.")
    cat.put(
        "profile://acme/risk/dev/noprompt/profile.yaml",
        yaml.safe_dump({"access": {"denied_schemes": ["prompt"]}}).encode("utf-8"),
    )
    img_digest = "sha256:" + "e" * 64
    cat.put(
        "code+pkg://acme/risk/dev/pkg_gap/code.yaml",
        yaml.safe_dump(
            {
                "name": "pkg_gap",
                "kind": "workflow",
                "source": {"repo": "github://example/pkg_gap", "commit": "a" * 40},
                "runtime": {
                    "container": {
                        "image": f"ghcr.io/example/pkg_gap:1@{img_digest}",
                        "entrypoint": ["python", "main.py"],
                    }
                },
            }
        ).encode("utf-8"),
    )
    cat.put("code+pkg://acme/risk/dev/pkg_gap/main.py", b"print('ok')\n")

    # 1. MUST-FIX #1: PydanticAIBackend limits={"request_limit": None} cannot bypass ProfilePolicy.max_request_limit.
    broker = StubBroker(allow=[], physical_schemes=cat.stores.keys())

    async def _check_pai_limits() -> None:
        run_dir = tmp_path / "pai_lim"
        with _open_ctx(cat, broker, run_dir, "run-20261216T010001Z-11111111") as ctx:
            for d in (run_dir / "input", run_dir / "output", run_dir / "scratch"):
                d.mkdir(parents=True, exist_ok=True)
            pol = compile_profile_policy({"execution": {"max_request_limit": 5}})
            rs = RunSpec(
                run_id=ctx.run_id,
                input_dir=run_dir / "input",
                output_dir=run_dir / "output",
                scratch_dir=run_dir / "scratch",
                inputs=[],
                profile=pol,
            )
            seen_limits: list[Any] = []
            from pydantic_ai import Agent as _PAAgent

            orig_iter = _PAAgent.iter

            @contextlib.asynccontextmanager
            async def _spy_iter(self: Any, *a: Any, **kw: Any) -> Any:
                seen_limits.append(kw.get("usage_limits"))
                async with orig_iter(self, *a, **kw) as agent_run:
                    yield agent_run

            ag_none = AgentSpec(
                name="pai-none",
                backend="pydantic-ai",
                model="test",
                prompt="hi",
                limits={"request_limit": None},
            )
            backend = PydanticAIBackend(model=TestModel(call_tools=[]))
            with patch.object(_PAAgent, "iter", _spy_iter):
                await backend.execute(ctx, ag_none, rs)
            assert seen_limits and seen_limits[0].request_limit == 5

            ag_over = AgentSpec(
                name="pai-over",
                backend="pydantic-ai",
                model="test",
                prompt="hi",
                limits={"request_limit": 20},
            )
            with pytest.raises(ProveviError, match="max_request_limit"):
                await backend.execute(ctx, ag_over, rs)

    asyncio.run(_check_pai_limits())

    # 2. MUST-FIX #2: code+pkg:// gap-fill resolves code_pin, runtime, and image_digest automatically.
    evi = SqliteStore(tmp_path / "gap.db")
    cm = read_code_pkg(cat, "code+pkg://acme/risk/dev/pkg_gap", mode="lenient")
    pkg_agent = AgentSpec(name="pkg_gap", backend="workflow", model="code+pkg://acme/risk/dev/pkg_gap", prompt="go")
    rid_pkg = "run-20261216T010002Z-22222222"
    from provevi.sqlite import spec_sha256

    pkg_spec_dict = pkg_agent.to_dict()
    pkg_spec_hash = spec_sha256(pkg_spec_dict)
    ctx_pkg = RunContext.open(
        runs_root=tmp_path / "gap_runs",
        run_id=rid_pkg,
        org="acme",
        domain="risk",
        env="dev",
        actor="tester",
        catalog=cat,
        broker=broker,
        resolver=ProvcatResolver(cat),
        store=evi,
        data={
            "agent": pkg_agent.name,
            "run_kind": "agent",
            "runtime": "single_container",
            "code_pin": cm.pinned_uri,
            "image_digest": img_digest,
            "spec": pkg_spec_dict,
            "prompt_sha256": hashlib.sha256(b"go").hexdigest(),
        },
    )
    ctx_pkg.recorder.emit("run_completed", "Runner", data={"status": "completed"})
    ctx_pkg.recorder.close()
    hit = _find_existing_cell_run(
        evi,
        agent_id=f"acme/risk/dev/{pkg_agent.name}",
        spec_hash=pkg_spec_hash,
        experiment=None,
        app=None,
        mode="lenient",
        bundle_scheme=None,
        parent_run=None,
        prompt="go",
        expected_inputs=(),
        catalog=cat,
        agent_spec=pkg_agent,
    )
    assert hit is not None and hit["run_id"] == rid_pkg

    # Also cover non-code settings["runtime"] matching (with catalog and without catalog) + invalid settings runtime.
    non_code_ag = AgentSpec(
        name="nc",
        backend="litellm",
        model="openai/gpt-4o-mini",
        prompt="hi",
        settings={"runtime": "in_process"},
    )
    assert (
        _find_existing_cell_run(
            evi,
            agent_id="nc",
            spec_hash="v2",
            experiment=None,
            app=None,
            mode="lenient",
            bundle_scheme=None,
            parent_run=None,
            prompt="hi",
            expected_inputs=(),
            catalog=cat,
            agent_spec=non_code_ag,
        )
        is None
    )
    assert (
        _find_existing_cell_run(
            evi,
            agent_id="nc",
            spec_hash="v2",
            experiment=None,
            app=None,
            mode="lenient",
            bundle_scheme=None,
            parent_run=None,
            prompt="hi",
            expected_inputs=(),
            catalog=None,
            agent_spec=non_code_ag,
        )
        is None
    )
    bad_rt_ag = AgentSpec(
        name="nc_bad",
        backend="litellm",
        model="openai/gpt-4o-mini",
        prompt="hi",
        settings={"runtime": "not_a_real_runtime"},
    )
    assert (
        _find_existing_cell_run(
            evi,
            agent_id="nc_bad",
            spec_hash="v3",
            experiment=None,
            app=None,
            mode="lenient",
            bundle_scheme=None,
            parent_run=None,
            prompt="hi",
            expected_inputs=(),
            catalog=cat,
            agent_spec=bad_rt_ag,
        )
        is None
    )
    assert (
        _find_existing_cell_run(
            evi,
            agent_id="nc_bad",
            spec_hash="v3",
            experiment=None,
            app=None,
            mode="lenient",
            bundle_scheme=None,
            parent_run=None,
            prompt="hi",
            expected_inputs=(),
            catalog=None,
            agent_spec=bad_rt_ag,
        )
        is None
    )

    # 3. MUST-FIX #3: --tools-dir forwarded in --isolated provr run / provr sweep and loaded in orchestrator_worker.
    tdir = tmp_path / "iso_tools"
    tdir.mkdir()
    (tdir / "mytool.py").write_text(
        "async def iso_ping(ctx, msg: str) -> str:\n    return f'iso:{msg}'\nTOOLS = [iso_ping]\n",
        encoding="utf-8",
    )
    run_y = tmp_path / "iso_run.yaml"
    run_y.write_text(
        yaml.safe_dump(
            {
                "agent": {"name": "pa_iso", "backend": "pydantic-ai", "model": "openai/gpt-4o-mini", "prompt": "hi"},
                "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "tester"},
            }
        ),
        encoding="utf-8",
    )
    sw_y = tmp_path / "iso_sweep.yaml"
    sw_y.write_text(
        yaml.safe_dump(
            {
                "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "tester"},
                "setups": [{"name": "s1", "backend": "pydantic-ai", "model": "openai/gpt-4o-mini"}],
                "questions": [{"id": "q1", "prompt": "hi"}],
            }
        ),
        encoding="utf-8",
    )
    # Missing --tools-dir fails fast in both provr run and provr sweep.
    assert provr_main(["run", str(run_y), "--config", str(cat_cfg), "--tools-dir", str(tmp_path / "no_dir")]) == 1
    assert provr_main(["sweep", str(sw_y), "--config", str(cat_cfg), "--tools-dir", str(tmp_path / "no_dir")]) == 1

    iso_plans: list[Any] = []

    async def _capture_iso_submit(self: Any, plan: Any, **_kw: Any) -> ExecutionHandle:
        iso_plans.append(plan)
        return ExecutionHandle(
            execution_id=plan.execution_id,
            orchestrator_name=self.name,
            kind=plan.kind,
            status="completed",
            topology="subprocess",
        )

    async def _capture_iso_wait(self: Any, handle: ExecutionHandle) -> ExecutionOutcome:
        return ExecutionOutcome(handle=handle, result={"run_id": "run-iso-1", "status": "completed", "failed": 0})

    with (
        patch.object(LocalProcessOrchestrator, "submit", _capture_iso_submit),
        patch.object(LocalProcessOrchestrator, "wait", _capture_iso_wait),
    ):
        assert (
            provr_main(
                [
                    "run",
                    str(run_y),
                    "--config",
                    str(cat_cfg),
                    "--runs",
                    str(tmp_path / "iso_runs"),
                    "--isolated",
                    "--tools-dir",
                    str(tdir),
                ]
            )
            == 0
        )
        assert (
            provr_main(
                [
                    "sweep",
                    str(sw_y),
                    "--config",
                    str(cat_cfg),
                    "--runs",
                    str(tmp_path / "iso_runs"),
                    "--isolated",
                    "--tools-dir",
                    str(tdir),
                ]
            )
            == 0
        )
    assert iso_plans[0].payload["tools_dir"] == str(tdir.resolve())
    assert iso_plans[1].payload["tools_dir"] == str(tdir.resolve())

    # Verify orchestrator_worker.run_worker_payload loads tools_dir for both single_run and dag_sweep.
    worker_db = tmp_path / "w_tools.db"
    es_t = SqliteExecutionStore(worker_db)
    for w_eid, w_kind, w_payload in (
        (
            "exec-w-single-tools",
            "single_run",
            {
                "run_file": yaml.safe_load(run_y.read_text(encoding="utf-8")),
                "catalog_config": str(cat_cfg),
                "runs_root": str(tmp_path / "iso_runs"),
                "tools_dir": str(tdir),
            },
        ),
        (
            "exec-w-sweep-tools",
            "dag_sweep",
            {
                "sweep_doc": yaml.safe_load(sw_y.read_text(encoding="utf-8")),
                "catalog_config": str(cat_cfg),
                "runs_root": str(tmp_path / "iso_runs"),
                "tools_dir": str(tdir),
            },
        ),
    ):
        es_t.upsert(
            ExecutionHandle(
                execution_id=w_eid,
                orchestrator_name="local_process",
                kind=w_kind,
                status="queued",
                topology="subprocess",
            )
        )
        pfile = tmp_path / f"{w_eid}.json"
        pfile.write_text(
            json.dumps(
                {
                    "execution_id": w_eid,
                    "kind": w_kind,
                    "executions_db": str(worker_db),
                    "event_log_path": str(tmp_path / f"{w_eid}.ndjson"),
                    "result_path": str(tmp_path / f"{w_eid}_res.json"),
                    "payload": w_payload,
                }
            ),
            encoding="utf-8",
        )
        seen_tools: list[set[str]] = []
        if w_kind == "single_run":
            orig_sre = SingleRunExecutor.__init__

            def _spy_sre(self: Any, *a: Any, **kw: Any) -> None:
                b = kw.get("backend")
                reg = getattr(b, "_registry", None) or getattr(b, "registry", None)
                if reg is not None:
                    seen_tools.append(set(reg.tools))
                orig_sre(self, *a, **kw)

            with (
                patch.object(SingleRunExecutor, "__init__", _spy_sre),
                patch.object(
                    SingleRunExecutor,
                    "execute_sync",
                    lambda self: SimpleNamespace(
                        run_id="run-w1", status="completed", error=None, to_dict=lambda: {"run_id": "run-w1"}
                    ),
                ),
            ):
                assert run_worker_payload(pfile) == 0
        else:
            orig_dre = DagRunExecutor.__init__

            def _spy_dre(self: Any, *a: Any, **kw: Any) -> None:
                reg = kw.get("tool_registry")
                if reg is not None:
                    seen_tools.append(set(reg.tools))
                orig_dre(self, *a, **kw)

            with (
                patch.object(DagRunExecutor, "__init__", _spy_dre),
                patch.object(
                    DagRunExecutor,
                    "execute_sync",
                    lambda self: SimpleNamespace(
                        dag_run_id="run-d1",
                        cells=(),
                        failed=0,
                        skipped_dependency=0,
                        to_dict=lambda: {"dag_run_id": "run-d1", "failed": 0},
                    ),
                ),
            ):
                assert run_worker_payload(pfile) == 0
        assert seen_tools and "iso_ping" in seen_tools[0]

    # 4. MUST-FIX #4: JudgeExecutor prompt:// respects org/env, ProfilePolicy, strict mode, and provenance.
    j_store = SqliteStore(tmp_path / "j_gov.db")
    j_runs = tmp_path / "j_gov_runs"
    cand = asyncio.run(
        run_agent(
            AgentSpec(
                name="cand1",
                backend="litellm",
                model="openai/gpt-4o-mini",
                prompt="hi",
                settings={"mock_response": "cand answer"},
            ),
            catalog=cat,
            runs_root=j_runs,
            store=j_store,
            org="acme",
            domain="risk",
            env="dev",
            actor="tester",
            prompt_suffix=" (inline suffix)",
        )
    )
    # 4a. Valid prompt:// records prompt_pinned + prompt_sha256 on judge run_created.
    j_ids: list[str] = []
    valid_jspec = AgentSpec(
        name="rj_valid",
        backend="litellm",
        model="openai/gpt-4o-mini",
        prompt="prompt://acme/risk/dev/j.txt",
        settings={"mock_response": '{"score": 1.0, "rationale": "great"}'},
    )
    asyncio.run(
        RubricJudge(
            j_store,
            run_ids=[cand.run_id],
            metric_name="q_valid",
            rubric="check",
            judge_spec=valid_jspec,
            catalog=cat,
            runs_root=j_runs,
            org="acme",
            domain="risk",
            env="dev",
            actor="tester",
            on_judge_run_id=j_ids.append,
        ).execute()
    )
    assert j_ids
    j_evs = [json.loads(ln) for ln in j_store.read_run(j_ids[0]).lines()]
    rc_ev = next(e for e in j_evs if e["type"] == "run_created")
    assert rc_ev["data"].get("prompt_pinned") and rc_ev["data"].get("prompt_sha256")
    # 4b. Cross-org prompt:// is denied by broker.
    xorg_jspec = AgentSpec(
        name="rj_xorg",
        backend="litellm",
        model="openai/gpt-4o-mini",
        prompt="prompt://otherorg/risk/dev/secret.txt",
        settings={"mock_response": '{"score": 1.0, "rationale": "x"}'},
    )
    with pytest.raises(ProveviError, match="failed"):
        asyncio.run(
            RubricJudge(
                j_store,
                run_ids=[cand.run_id],
                metric_name="q_xorg",
                rubric="check",
                judge_spec=xorg_jspec,
                catalog=cat,
                runs_root=j_runs,
                org="acme",
                domain="risk",
                env="dev",
                actor="tester",
            ).execute()
        )
    # 4c. ProfilePolicy denying prompt scheme blocks judge prompt://.
    with pytest.raises(ProveviError, match="failed"):
        asyncio.run(
            RubricJudge(
                j_store,
                run_ids=[cand.run_id],
                metric_name="q_prof",
                rubric="check",
                judge_spec=valid_jspec,
                catalog=cat,
                runs_root=j_runs,
                org="acme",
                domain="risk",
                env="dev",
                actor="tester",
                profile_pin="profile://acme/risk/dev/noprompt",
            ).execute()
        )
    # 4d. Strict mode (env="prod", mode=None) rejects unpinned prompt:// on unversioned local file store.
    prod_jspec = AgentSpec(
        name="rj_prod",
        backend="litellm",
        model="openai/gpt-4o-mini",
        prompt="prompt://acme/risk/prod/unpinned.txt",
        settings={"mock_response": '{"score": 1.0, "rationale": "x"}'},
    )
    with pytest.raises(RunSettingError, match="pin|strict|cannot"):
        asyncio.run(
            RubricJudge(
                j_store,
                run_ids=[cand.run_id],
                metric_name="q_prod",
                rubric="check",
                judge_spec=prod_jspec,
                catalog=cat,
                runs_root=j_runs,
                org="acme",
                domain="risk",
                env="prod",
                actor="tester",
            ).execute()
        )

    # 5. MUST-FIX #5: LocalDockerOrchestrator.cancel re-raises caller CancelledError instead of swallowing it.
    async def _test_docker_cancel_reraises() -> None:
        es_d = SqliteExecutionStore(tmp_path / "docker_cancel.db")
        d_orch = LocalDockerOrchestrator(es_d)
        eid = "exec-docker-cancel-caller"
        es_d.upsert(
            ExecutionHandle(
                execution_id=eid,
                orchestrator_name=d_orch.name,
                kind="single_run",
                status="running",
                topology="single_container",
            )
        )
        blocker = asyncio.Event()

        async def _stubborn_docker() -> None:
            try:
                await blocker.wait()
            except asyncio.CancelledError:
                await asyncio.sleep(5)

        t = asyncio.create_task(_stubborn_docker())
        await asyncio.sleep(0)
        d_orch._tasks[eid] = t
        monkeypatch.setattr(d_orch, "_stop_containers_by_label", lambda _e: None)
        ct = asyncio.create_task(d_orch.cancel(eid))
        await asyncio.sleep(0.02)
        ct.cancel()
        with pytest.raises(asyncio.CancelledError):
            await ct
        assert eid not in d_orch._cancelling
        t.cancel()
        try:
            await t
        except asyncio.CancelledError:
            pass

    asyncio.run(_test_docker_cancel_reraises())


def test_pr6_r2_must_fix_app_inherited_docker_plan_profile(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Regression for PR 6 R2 MUST-FIX: non-isolated single_container cmd_run inherits app.profile_pin."""
    from provrun.cli import main as provr_main
    from provrun.orchestrator import ExecutionOutcome

    cat, cat_cfg = _make_local_catalog(tmp_path / "r2")
    cat.put(
        "profile://acme/risk/prod/netok/profile.yaml",
        yaml.safe_dump(
            {
                "metadata": {"name": "netok"},
                "sandbox": {"network_mode": "internal"},
                "execution": {"allowed_runtimes": ["single_container"]},
            }
        ).encode("utf-8"),
    )
    prof_commit = cat.commit("profile://acme/risk/prod/netok", "seed netok")
    prof_pin = f"profile://acme/risk/prod/netok?at={prof_commit.selector}"
    write_project(
        cat,
        "project://acme/risk/prod/p1",
        ProjectManifest(kind="agent", description="prod project"),
    )
    write_app(
        cat,
        "app://acme/risk/prod/p1/app1",
        AppManifest(
            name="app1",
            description="prod app",
            status="active",
            profile_pin=prof_pin,
            surfaces=("cli",),
        ),
    )
    cat.put(
        "code+pkg://acme/risk/prod/pkg1/code.yaml",
        yaml.safe_dump(
            {
                "name": "pkg1",
                "kind": "workflow",
                "source": {"repo": "github://example/pkg1", "commit": "a" * 40},
                "runtime": {
                    "container": {
                        "image": "ghcr.io/example/pkg1:1@sha256:" + "b" * 64,
                        "entrypoint": ["python", "main.py"],
                    }
                },
            }
        ).encode("utf-8"),
    )
    cat.put("code+pkg://acme/risk/prod/pkg1/main.py", b"print('ok')\n")
    pkg_commit = cat.commit("code+pkg://acme/risk/prod/pkg1", "seed pkg1")
    pkg_pin = f"code+pkg://acme/risk/prod/pkg1?at={pkg_commit.selector}"

    run_y = tmp_path / "r2_docker_app.yaml"
    run_y.write_text(
        yaml.safe_dump(
            {
                "agent": {
                    "name": "a1",
                    "backend": "workflow",
                    "model": pkg_pin,
                    "prompt": "go",
                    "settings": {"network_mode": "internal", "runtime": "single_container"},
                },
                "run": {"org": "acme", "domain": "risk", "env": "prod", "actor": "tester"},
            }
        ),
        encoding="utf-8",
    )

    captured_plans: list[Any] = []

    async def _fake_submit(self: Any, plan: Any, **_kw: Any) -> ExecutionHandle:
        # Exercise real LocalDockerOrchestrator._validate_plan(plan) against the inherited profile!
        self._validate_plan(plan)
        captured_plans.append(plan)
        return ExecutionHandle(
            execution_id=plan.execution_id,
            orchestrator_name=self.name,
            kind=plan.kind,
            status="completed",
            topology="single_container",
        )

    async def _fake_wait(self: Any, handle: ExecutionHandle) -> ExecutionOutcome:
        return ExecutionOutcome(
            handle=handle,
            result=SimpleNamespace(
                run_id="run-r2-1",
                status="completed",
                folder=tmp_path / "r2_runs" / "run-r2-1",
                bundle_uri=None,
                result=SimpleNamespace(output="ok"),
                to_dict=lambda: {"run_id": "run-r2-1", "status": "completed"},
            ),
        )

    monkeypatch.setattr(LocalDockerOrchestrator, "submit", _fake_submit)
    monkeypatch.setattr(LocalDockerOrchestrator, "wait", _fake_wait)
    rc = provr_main(
        [
            "run",
            str(run_y),
            "--config",
            str(cat_cfg),
            "--runs",
            str(tmp_path / "r2_runs"),
            "--app",
            "app://acme/risk/prod/p1/app1",
            "--surface",
            "cli",
        ]
    )
    assert rc == 0
    assert captured_plans and captured_plans[0].profile is not None
    assert captured_plans[0].profile.network_mode == "internal"
