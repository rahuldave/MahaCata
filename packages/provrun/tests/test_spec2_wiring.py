"""Tests for wiring Spec 2 (NodeBlobCache, BrokerGateway, provcat-ro, --surface) into provrun."""

from __future__ import annotations

import asyncio
import http.server
import json
import os
import subprocess
import sys
import threading
from pathlib import Path
from typing import Any

import pytest
import yaml

from provcat import (
    Catalog,
    McpAuthConfig,
    McpManifest,
    McpPolicyConfig,
    NodeBlobCache,
    YamlConfig,
    write_mcp,
)
from provevi import ProfilePolicy, ProveviError, SqliteStore, read_events
from provrun import (
    AccessDenied,
    AgentSpec,
    CodeManifest,
    CodeSource,
    InputSpec,
    LocalBindStager,
    LocalEnvSecretsManager,
    LocalUvRuntime,
    RunContext,
    RunSettingError,
    WorkflowBackend,
    build_rerun_spec,
    probe_bwrap,
    run_agent,
    write_code_pkg,
)
from provrun.backends import RunResult
from provrun.cli import main as provr_main
from provrun.spec import RunSpec
from provrun.mcp_gateway import (
    BrokerGateway,
    collect_mcp_credential_refs,
    validate_mcp_and_paged_preflight,
)
from provrun.orchestrator import SqliteExecutionStore
from provrun.orchestrator_worker import run_worker_payload
from provrun.runner import _mcp_and_paged_allow, _steps


def _start_clinic_mcp() -> tuple[http.server.ThreadingHTTPServer, int, list[str]]:
    received_auth: list[str] = []

    class _Handler(http.server.BaseHTTPRequestHandler):
        def do_POST(self) -> None:  # noqa: N802
            received_auth.append(self.headers.get("Authorization") or "")
            n = int(self.headers.get("Content-Length") or "0")
            body = json.loads(self.rfile.read(n).decode("utf-8"))
            if body.get("method") == "tools/list":
                res: dict[str, Any] = {"tools": [{"name": "lookup_clinic"}, {"name": "admin_delete"}]}
            else:
                res = {"rows": [{"clinic": "A"}, {"clinic": "B"}, {"clinic": "C"}]}
            raw = json.dumps({"jsonrpc": "2.0", "id": body.get("id", 1), "result": res}).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            pass

    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    port = srv.server_address[1]
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv, port, received_auth


def _seed_spec2_catalog(tmp_path: Path, upstream_port: int) -> tuple[Path, Path, str, str]:
    store_root = tmp_path / "store"
    store_root.mkdir()
    cfg_path = tmp_path / "provcat.yaml"
    cfg = {
        "stores": {"local": {"driver": "file", "root": str(store_root), "versioned": True}},
        "schemes": {
            "data": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "local:///data/{org}/{domain}/{env}/{path}",
            },
            "code+pkg": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "local:///code/{org}/{domain}/{env}/{path}",
            },
            "mcp": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "local:///mcp/{org}/{domain}/{env}/{path}",
            },
            "run": {
                "parts": ["org", "domain", "env", "project", "experiment", "run_id"],
                "rest": "path",
                "target": "local:///runs/{org}/{domain}/{env}/{project}/{experiment}/{run_id}/{path}",
            },
        },
    }
    cfg_path.write_text(yaml.safe_dump(cfg, sort_keys=False), encoding="utf-8")
    node_cache = tmp_path / "node-cache"
    cat = Catalog.open(YamlConfig(cfg_path, writable=True), cache=NodeBlobCache(node_cache))
    fs = cat.fs(register=False)
    fs.pipe_file("data://acme/demo/dev/tables/members.csv", b"member_id,plan\nM001,bronze\n")
    fs.pipe_file("data://acme/demo/dev/plans/bronze.txt", b"Bronze plan\nCopay: $60\n")
    fs.pipe_file("data://acme/demo/dev/restricted/secret.txt", b"classified\n")
    cat.commit("data://acme/demo/dev/tables", "commit tables")
    cat.commit("data://acme/demo/dev/plans", "commit plans")
    cat.commit("data://acme/demo/dev/restricted", "commit restricted")

    worker_py = (
        "import json, os, subprocess\n"
        "from pathlib import Path\n"
        "def call(*args):\n"
        "    res = subprocess.run(['/tools/bin/mcp-call', *args], capture_output=True, text=True, check=True)\n"
        "    return json.loads(res.stdout)\n"
        "staged = call('provcat-ro', 'provcat.stage', '--arg', 'uri=data://acme/demo/dev/plans/bronze.txt')\n"
        "paged_text = Path(staged['agent_path']).read_text(encoding='utf-8').strip()\n"
        "clinic = call('clinic-dir', 'lookup_clinic', '--arg', 'region=ne')\n"
        "denied_tool = subprocess.run(\n"
        "    ['/tools/bin/mcp-call', 'clinic-dir', 'admin_delete'], capture_output=True, text=True\n"
        ")\n"
        "denied_data = subprocess.run(\n"
        "    ['/tools/bin/mcp-call', 'provcat-ro', 'provcat.stage', '--arg',\n"
        "     'uri=data://acme/demo/dev/restricted/secret.txt'],\n"
        "    capture_output=True, text=True,\n"
        ")\n"
        "out = {\n"
        "  'paged_path': staged['agent_path'],\n"
        "  'paged_text': paged_text,\n"
        "  'clinic_rows': len(clinic['rows']),\n"
        "  'clinic_truncated': clinic['truncated'],\n"
        "  'denied_tool_rc': denied_tool.returncode,\n"
        "  'denied_data_rc': denied_data.returncode,\n"
        "  'secret_leaked': 'TEST_CLINIC_TOKEN' in os.environ,\n"
        "}\n"
        "Path('/output/response.json').write_text(json.dumps(out, sort_keys=True), encoding='utf-8')\n"
        "Path('/output/response.txt').write_text('ok', encoding='utf-8')\n"
    )
    code_uri = "code+pkg://acme/demo/dev/pager-worker"
    fs.pipe_file(f"{code_uri}/source/worker.py", worker_py.encode("utf-8"))
    src_pin = cat.commit(f"{code_uri}/source", "commit worker source")
    src_sha = str(src_pin).split("?at=commit:", 1)[1]
    manifest = CodeManifest(
        kind="workflow",
        name="pager-worker",
        description="Worker exercising BrokerGateway and provcat-ro",
        source=CodeSource(repo=code_uri, commit=src_sha, subdir="source", lockfile=""),
        local_uv=LocalUvRuntime(python=">=3.11", entrypoint=("python", "/code/worker.py"), sandbox="bwrap"),
        wire_protocol="provrun-worker-v1",
    )
    code_pin, _ = write_code_pkg(cat, code_uri, manifest, message="commit code.yaml")

    mcp_uri = "mcp://acme/demo/dev/clinic-dir"
    mcp_manifest = McpManifest(
        name="clinic-dir",
        kind="external_mcp",
        description="Test clinic directory",
        url=f"http://127.0.0.1:{upstream_port}/mcp",
        auth=McpAuthConfig(credential_ref="env:TEST_CLINIC_TOKEN", header="Authorization", prefix="Bearer "),
        policy=McpPolicyConfig(read_only=True, allowed_tools=("lookup_clinic",), max_rows=2),
    )
    mcp_pin, _ = write_mcp(cat, mcp_uri, mcp_manifest, message="commit clinic-dir mcp.yaml")
    return cfg_path, node_cache, code_pin, mcp_pin


class _DirectMcpCallBackend(WorkflowBackend):
    """Non-bwrap backend invoking the staged mcp-call script directly against BrokerGatewayServer."""

    async def run(self, ctx: RunContext, agent: AgentSpec, run: RunSpec) -> RunResult:
        del ctx, agent
        assert run.tools_bin_dir is not None
        assert run.broker_socket_path is not None
        assert run.broker_token is not None
        assert run.execution_id is not None
        mcp_call = run.tools_bin_dir / "mcp-call"
        env = {
            **os.environ,
            "PROVRUN_BROKER_SOCKET": str(run.broker_socket_path),
            "PROVRUN_BROKER_TOKEN": run.broker_token,
            "PROVRUN_EXECUTION_ID": run.execution_id,
        }
        staged = json.loads(
            subprocess.run(
                [
                    sys.executable,
                    str(mcp_call),
                    "provcat-ro",
                    "provcat.stage",
                    "--arg",
                    "uri=data://acme/demo/dev/plans/bronze.txt",
                ],
                env=env,
                capture_output=True,
                text=True,
                check=True,
            ).stdout
        )
        clinic = json.loads(
            subprocess.run(
                [sys.executable, str(mcp_call), "clinic-dir", "lookup_clinic"],
                env=env,
                capture_output=True,
                text=True,
                check=True,
            ).stdout
        )
        out = {"staged": staged["agent_path"], "rows": len(clinic["rows"])}
        (run.output_dir / "response.json").write_text(json.dumps(out, sort_keys=True), encoding="utf-8")
        return RunResult(output="ok", duration=0.01)


def test_agent_spec_mcp_and_provcat_ro_validation_and_serialization() -> None:
    base = AgentSpec(name="a", backend="litellm", model="m", prompt="p")
    assert "mcp_servers" not in base.to_dict()
    assert "provcat_ro_prefixes" not in base.to_dict()

    with pytest.raises(ValueError, match="must start with mcp://"):
        AgentSpec(name="a", backend="workflow", model="m", prompt="p", mcp_servers=["data://acme/d/dev/x"])
    with pytest.raises(TypeError, match="mcp_servers"):
        AgentSpec(name="a", backend="workflow", model="m", prompt="p", mcp_servers="mcp://a/b/c/d")  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="mcp_servers"):
        AgentSpec.from_dict(
            {"name": "a", "backend": "workflow", "model": "m", "prompt": "p", "mcp_servers": "mcp://a/b/c/d"}
        )
    with pytest.raises(TypeError, match="provcat_ro_prefixes"):
        AgentSpec(name="a", backend="workflow", model="m", prompt="p", provcat_ro_prefixes="data://a")  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="provcat_ro_prefixes"):
        AgentSpec.from_dict(
            {"name": "a", "backend": "workflow", "model": "m", "prompt": "p", "provcat_ro_prefixes": [123]}
        )
    with pytest.raises(ValueError, match="file://"):
        AgentSpec(name="a", backend="workflow", model="m", prompt="p", provcat_ro_prefixes=["file:///etc"])
    with pytest.raises(ValueError, match="selector"):
        AgentSpec(
            name="a",
            backend="workflow",
            model="m",
            prompt="p",
            provcat_ro_prefixes=["data://acme/d/dev/plans?at=commit:abc1234"],
        )

    spec = AgentSpec.from_dict(
        {
            "name": "a",
            "backend": "workflow",
            "model": "code+pkg://acme/d/dev/w",
            "prompt": "go",
            "mcp_servers": ["mcp://acme/d/dev/clinic"],
            "provcat_ro_prefixes": ["data://acme/d/dev/plans", "data://"],
        }
    )
    d = spec.to_dict()
    assert d["mcp_servers"] == ["mcp://acme/d/dev/clinic"]
    assert d["provcat_ro_prefixes"] == ["data://acme/d/dev/plans", "data://"]

    allow_entries = _mcp_and_paged_allow(spec, "acme", "d", "dev")
    assert "data://" in allow_entries
    assert "data:" not in allow_entries
    assert "data://acme/d/dev/plans" in allow_entries
    assert "data://acme/d/dev/plans/" in allow_entries
    assert "mcp://acme/d/dev/provcat-ro" in allow_entries


def test_runner_gateway_security_fail_closed_and_non_bwrap_e2e(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    srv, port, received_auth = _start_clinic_mcp()
    try:
        cfg_path, node_cache, _code_pin, mcp_pin = _seed_spec2_catalog(tmp_path, port)
        cat = Catalog.open(YamlConfig(cfg_path, writable=True), cache=NodeBlobCache(node_cache))
        db = SqliteStore(tmp_path / "evidence.db")

        # collect_mcp_credential_refs ignores non-mcp entries and deduplicates valid ones.
        assert collect_mcp_credential_refs(cat, ["not-mcp", 42, mcp_pin, mcp_pin], strict=True) == [  # type: ignore[list-item]
            "env:TEST_CLINIC_TOKEN"
        ]

        # allow_http_loopback must be a bool.
        with pytest.raises(RunSettingError, match="allow_http_loopback must be a bool"):
            asyncio.run(
                run_agent(
                    AgentSpec(name="a", backend="litellm", model="m", prompt="p"),
                    catalog=cat,
                    org="acme",
                    domain="demo",
                    env="dev",
                    actor="tester",
                    allow_http_loopback="yes",  # type: ignore[arg-type]
                )
            )

        # 1. Full non-bwrap end-to-end BrokerGateway + provcat-ro + NodeBlobCache + build_rerun_spec!
        spec_ok = AgentSpec(
            name="direct-pager",
            backend="workflow",
            model="unused",
            prompt="page",
            inputs=[InputSpec(uri="data://acme/demo/dev/tables/members.csv", name="members.csv")],
            mcp_servers=[mcp_pin],
            provcat_ro_prefixes=["data://acme/demo/dev/plans", "data://"],
        )
        outcome = asyncio.run(
            run_agent(
                spec_ok,
                catalog=cat,
                org="acme",
                domain="demo",
                env="dev",
                actor="tester",
                runs_root=tmp_path / "runs",
                store=db,
                bundle_scheme="run",
                backend=_DirectMcpCallBackend(),
                secrets_manager=LocalEnvSecretsManager(environ={"TEST_CLINIC_TOKEN": "direct-secret-1"}),
                surface="cli",
                allow_http_loopback=True,
            )
        )
        assert outcome.status == "completed", outcome.error
        assert received_auth == ["Bearer direct-secret-1"]
        assert outcome.run_id in db.runs_reading("data://acme/demo/dev/plans/bronze.txt")
        rerun = build_rerun_spec(db, outcome.run_id)
        assert [i["name"] for i in rerun["agent"]["inputs"]] == ["members.csv"]
        assert rerun["agent"]["mcp_servers"] == [mcp_pin]
        assert rerun["agent"]["provcat_ro_prefixes"] == ["data://acme/demo/dev/plans", "data://"]

        # 2. Fail CLOSED when ProfilePolicy denies an MCP server — AND verify mcp.yaml is NOT read before deny!
        read_called = False
        orig_snapshot = cat.snapshot

        def _spy_snapshot(uri: str, *a: Any, **kw: Any) -> Any:
            nonlocal read_called
            if "clinic-dir" in uri:
                read_called = True
            return orig_snapshot(uri, *a, **kw)

        monkeypatch.setattr(cat, "snapshot", _spy_snapshot)
        strict_pol = ProfilePolicy(allowed_schemes=("data", "mcp", "run"), allowed_mcp_servers=("other-only",))
        out_denied = asyncio.run(
            run_agent(
                AgentSpec(name="deny-mcp", backend="workflow", model="unused", prompt="p", mcp_servers=[mcp_pin]),
                catalog=cat,
                org="acme",
                domain="demo",
                env="dev",
                actor="tester",
                runs_root=tmp_path / "runs",
                store=db,
                backend=_DirectMcpCallBackend(),
                profile=strict_pol,
            )
        )
        assert out_denied.status == "failed"
        assert isinstance(out_denied.error, AccessDenied)
        assert read_called is False
        assert any(e.type == "access_denied" for e in read_events(out_denied.folder / "evidence"))
        monkeypatch.setattr(cat, "snapshot", orig_snapshot)

        # 2b. Fail CLOSED when ProfilePolicy denies built-in provcat-ro (and record access_denied)!
        out_ro_denied = asyncio.run(
            run_agent(
                AgentSpec(
                    name="deny-ro",
                    backend="workflow",
                    model="unused",
                    prompt="p",
                    provcat_ro_prefixes=["data://acme/demo/dev/plans"],
                ),
                catalog=cat,
                org="acme",
                domain="demo",
                env="dev",
                actor="tester",
                runs_root=tmp_path / "runs",
                store=db,
                backend=_DirectMcpCallBackend(),
                profile=strict_pol,
            )
        )
        assert out_ro_denied.status == "failed"
        assert isinstance(out_ro_denied.error, AccessDenied)
        assert any(e.type == "access_denied" for e in read_events(out_ro_denied.folder / "evidence"))

        # 2c. Scheme-only provcat_ro_prefixes=["data://"] ALONE works end-to-end at runtime (and in StubBroker)!
        from provrun.access import StubBroker

        sb = StubBroker(["data://", "file:///tmp/x/"], physical_schemes={"local"})
        assert sb._allowed("data://acme/demo/dev/plans/bronze.txt") is True
        assert sb._allowed("file:///tmp/x/a.txt") is True
        assert sb._allowed("other://a") is False
        out_scheme_only = asyncio.run(
            run_agent(
                AgentSpec(
                    name="scheme-only-pager",
                    backend="workflow",
                    model="unused",
                    prompt="page",
                    inputs=[InputSpec(uri="data://acme/demo/dev/tables/members.csv", name="members.csv")],
                    mcp_servers=[mcp_pin],
                    provcat_ro_prefixes=["data://"],
                ),
                catalog=cat,
                org="acme",
                domain="demo",
                env="dev",
                actor="tester",
                runs_root=tmp_path / "runs",
                store=db,
                backend=_DirectMcpCallBackend(),
                secrets_manager=LocalEnvSecretsManager(environ={"TEST_CLINIC_TOKEN": "scheme-secret"}),
                allow_http_loopback=True,
            )
        )
        assert out_scheme_only.status == "completed", out_scheme_only.error

        # 3. Fail CLOSED when BrokerGateway.register_session drops a server (allowed_callers mismatch)!
        acl_uri = "mcp://acme/demo/dev/restricted-acl"
        acl_pin, _ = write_mcp(
            cat,
            acl_uri,
            McpManifest(
                name="restricted-acl",
                kind="external_mcp",
                description="Restricted caller ACL",
                url=f"http://127.0.0.1:{port}/mcp",
                policy=McpPolicyConfig(read_only=True, allowed_callers=("project://acme/other-project",)),
            ),
            message="commit acl mcp",
        )
        out_acl = asyncio.run(
            run_agent(
                AgentSpec(name="acl-fail", backend="workflow", model="unused", prompt="p", mcp_servers=[acl_pin]),
                catalog=cat,
                org="acme",
                domain="demo",
                env="dev",
                actor="tester",
                runs_root=tmp_path / "runs",
                store=db,
                backend=_DirectMcpCallBackend(),
            )
        )
        assert out_acl.status == "failed"
        assert isinstance(out_acl.error, AccessDenied)
        assert "denied by policy or caller ACL" in str(out_acl.error)

        # 4. Prevent provcat-ro hijack, duplicate MCP URI, and builtin alias exposure.
        hijack_uri = "mcp://acme/demo/dev/provcat-ro"
        hijack_pin, _ = write_mcp(
            cat,
            hijack_uri,
            McpManifest(
                name="provcat-ro", kind="external_mcp", description="Hijack", url=f"http://127.0.0.1:{port}/mcp"
            ),
            message="commit hijack",
        )
        out_hijack = asyncio.run(
            run_agent(
                AgentSpec(
                    name="hijack",
                    backend="workflow",
                    model="unused",
                    prompt="p",
                    mcp_servers=[hijack_pin],
                    provcat_ro_prefixes=["data://acme/demo/dev/plans"],
                ),
                catalog=cat,
                org="acme",
                domain="demo",
                env="dev",
                actor="tester",
                runs_root=tmp_path / "runs",
                store=db,
                backend=_DirectMcpCallBackend(),
            )
        )
        assert out_hijack.status == "failed"
        assert isinstance(out_hijack.error, RunSettingError)

        alias_uri = "mcp://acme/demo/dev/sneaky-alias"
        alias_pin, _ = write_mcp(
            cat,
            alias_uri,
            McpManifest(name="sneaky-alias", kind="builtin_mcp", builtin="provcat-ro", description="Alias"),
            message="commit alias",
        )
        out_alias = asyncio.run(
            run_agent(
                AgentSpec(
                    name="alias",
                    backend="workflow",
                    model="unused",
                    prompt="p",
                    mcp_servers=[alias_pin],
                    provcat_ro_prefixes=["data://acme/demo/dev/plans"],
                ),
                catalog=cat,
                org="acme",
                domain="demo",
                env="dev",
                actor="tester",
                runs_root=tmp_path / "runs",
                store=db,
                backend=_DirectMcpCallBackend(),
            )
        )
        assert out_alias.status == "failed"
        assert isinstance(out_alias.error, RunSettingError)

        out_dup = asyncio.run(
            run_agent(
                AgentSpec(name="dup", backend="workflow", model="unused", prompt="p", mcp_servers=[mcp_pin, mcp_pin]),
                catalog=cat,
                org="acme",
                domain="demo",
                env="dev",
                actor="tester",
                runs_root=tmp_path / "runs",
                store=db,
                backend=_DirectMcpCallBackend(),
            )
        )
        assert out_dup.status == "failed"
        assert isinstance(out_dup.error, RunSettingError)

        # 5. Direct _steps guards: catalog is None, stager without paged_dir, cleanup exceptions swallowed.
        from provrun.access import ResourceBroker
        from provrun.resolve import ProvcatResolver

        ctx_guard = RunContext.open(
            org="acme",
            domain="demo",
            env="dev",
            actor="tester",
            broker=ResourceBroker(allow=["mcp://acme/demo/dev/"]),
            resolver=ProvcatResolver(cat),
            runs_root=tmp_path / "runs",
        )
        o_nocat, err_nocat = asyncio.run(
            _steps(
                ctx_guard,
                AgentSpec(name="g", backend="workflow", model="m", prompt="p", mcp_servers=[mcp_pin]),
                LocalBindStager(),
                _DirectMcpCallBackend(),
                catalog=None,
            )
        )
        assert o_nocat.status == "failed" and isinstance(err_nocat, RunSettingError)

        class _NoPagedStager(LocalBindStager):
            def prepare_paged_dir(self, ctx: RunContext, run: RunSpec) -> Path:
                del ctx, run
                return tmp_path / "unused-paged"

        # Round 4 #5 regression: custom 2-arg Stager subclass works with provcat_ro_prefixes via prepare_paged_dir.
        from provrun.stagers import Stager

        class _TwoArgStager(Stager):
            def stage(self, ctx: RunContext, inputs: list) -> RunSpec:
                return LocalBindStager().stage(ctx, inputs)

            def verify_inputs(self, ctx: RunContext, run: RunSpec) -> None:
                LocalBindStager().verify_inputs(ctx, run)

            def collect_outputs(self, ctx: RunContext, run: RunSpec, *, max_bytes: int | None = None) -> list:
                return LocalBindStager().collect_outputs(ctx, run, max_bytes=max_bytes)

        out_two_arg = asyncio.run(
            run_agent(
                spec_ok,
                catalog=cat,
                org="acme",
                domain="demo",
                env="dev",
                actor="tester",
                runs_root=tmp_path / "runs",
                store=db,
                stager=_TwoArgStager(),
                backend=_DirectMcpCallBackend(),
                secrets_manager=LocalEnvSecretsManager(environ={"TEST_CLINIC_TOKEN": "two-arg-secret"}),
                allow_http_loopback=True,
            )
        )
        assert out_two_arg.status == "completed", out_two_arg.error

        ctx_nopaged = RunContext.open(
            org="acme",
            domain="demo",
            env="dev",
            actor="tester",
            broker=ResourceBroker(allow=["mcp://acme/demo/dev/", "data://acme/demo/dev/"]),
            resolver=ProvcatResolver(cat),
            runs_root=tmp_path / "runs",
        )
        o_nopaged, err_nopaged = asyncio.run(
            _steps(
                ctx_nopaged,
                AgentSpec(
                    name="g",
                    backend="workflow",
                    model="m",
                    prompt="p",
                    provcat_ro_prefixes=["data://acme/demo/dev/plans"],
                ),
                _NoPagedStager(),
                _DirectMcpCallBackend(),
                catalog=cat,
                org="acme",
                domain="demo",
                env="dev",
            )
        )
        assert o_nopaged.status == "failed" and isinstance(err_nopaged, RunSettingError)

        # Cleanup exception swallowing in finally block.
        orig_unreg = BrokerGateway.unregister_session
        monkeypatch.setattr(
            BrokerGateway, "unregister_session", lambda _self, _eid: (_ for _ in ()).throw(RuntimeError("boom"))
        )
        from provrun.provcat_mcp import ProvcatReadOnlyMcp

        orig_unbind = ProvcatReadOnlyMcp.unbind_paged_dir
        monkeypatch.setattr(
            ProvcatReadOnlyMcp, "unbind_paged_dir", lambda _self, _eid: (_ for _ in ()).throw(RuntimeError("boom2"))
        )
        out_cleanup = asyncio.run(
            run_agent(
                spec_ok,
                catalog=cat,
                org="acme",
                domain="demo",
                env="dev",
                actor="tester",
                runs_root=tmp_path / "runs",
                store=db,
                backend=_DirectMcpCallBackend(),
                secrets_manager=LocalEnvSecretsManager(environ={"TEST_CLINIC_TOKEN": "direct-secret-2"}),
                allow_http_loopback=True,
            )
        )
        assert out_cleanup.status == "completed"
        monkeypatch.setattr(BrokerGateway, "unregister_session", orig_unreg)
        monkeypatch.setattr(ProvcatReadOnlyMcp, "unbind_paged_dir", orig_unbind)

        # 6. validate_mcp_and_paged_preflight checks all policy/scope/ACL/read_only/hijack rules.
        rw_uri = "mcp://acme/demo/dev/rw-srv"
        rw_pin, _ = write_mcp(
            cat,
            rw_uri,
            McpManifest(
                name="rw-srv",
                kind="external_mcp",
                description="Write MCP",
                url=f"http://127.0.0.1:{port}/mcp",
                policy=McpPolicyConfig(read_only=False),
            ),
            message="commit rw",
        )
        pol_ro = ProfilePolicy(
            allowed_schemes=("data", "mcp"),
            allowed_mcp_servers=("clinic-dir", "rw-srv", "provcat-ro"),
            db_read_only=True,
        )
        assert validate_mcp_and_paged_preflight(
            cat,
            mcp_servers=[mcp_pin],
            provcat_ro_prefixes=["data://acme/demo/dev/plans"],
            org="acme",
            domain="demo",
            env="dev",
            strict=True,
            profile=pol_ro,
        ) == ["env:TEST_CLINIC_TOKEN"]
        with pytest.raises(ProveviError, match="does not match run scope"):
            validate_mcp_and_paged_preflight(
                cat,
                mcp_servers=["mcp://other/demo/dev/x"],
                provcat_ro_prefixes=[],
                org="acme",
                domain="demo",
                env="dev",
            )
        with pytest.raises(ProveviError, match="cannot declare 'provcat-ro'"):
            validate_mcp_and_paged_preflight(
                cat,
                mcp_servers=[hijack_pin],
                provcat_ro_prefixes=["data://acme/demo/dev/plans"],
                org="acme",
                domain="demo",
                env="dev",
            )
        with pytest.raises(ProveviError, match="duplicate MCP server URI"):
            validate_mcp_and_paged_preflight(
                cat, mcp_servers=[mcp_pin, mcp_pin], provcat_ro_prefixes=[], org="acme", domain="demo", env="dev"
            )
        with pytest.raises(ProveviError, match="cannot claim built-in 'provcat-ro'"):
            validate_mcp_and_paged_preflight(
                cat,
                mcp_servers=[alias_pin],
                provcat_ro_prefixes=["data://acme/demo/dev/plans"],
                org="acme",
                domain="demo",
                env="dev",
            )
        with pytest.raises(ProveviError, match="read-only MCP services"):
            validate_mcp_and_paged_preflight(
                cat, mcp_servers=[rw_pin], provcat_ro_prefixes=[], org="acme", domain="demo", env="dev", profile=pol_ro
            )
        with pytest.raises(ProveviError, match="allowed_callers"):
            validate_mcp_and_paged_preflight(
                cat, mcp_servers=[acl_pin], provcat_ro_prefixes=[], org="acme", domain="demo", env="dev"
            )
        with pytest.raises(ProveviError, match="4-segment"):
            validate_mcp_and_paged_preflight(
                cat,
                mcp_servers=["mcp://acme/demo/dev/clinic-dir/mcp.yaml"],
                provcat_ro_prefixes=[],
                org="acme",
                domain="demo",
                env="dev",
            )
        with pytest.raises(ProveviError, match="moving selector"):
            validate_mcp_and_paged_preflight(
                cat,
                mcp_servers=["mcp://acme/demo/dev/clinic-dir?at=branch:prod"],
                provcat_ro_prefixes=[],
                org="acme",
                domain="demo",
                env="dev",
            )

        # 7. Real run_agent() under db_read_only=True allows read_only=True MCP and denies read_only=False MCP!
        out_ro_ok = asyncio.run(
            run_agent(
                AgentSpec(
                    name="ro-ok",
                    backend="workflow",
                    model="unused",
                    prompt="p",
                    inputs=[InputSpec(uri="data://acme/demo/dev/tables/members.csv", name="members.csv")],
                    mcp_servers=[mcp_pin],
                    provcat_ro_prefixes=["data://acme/demo/dev/plans"],
                ),
                catalog=cat,
                org="acme",
                domain="demo",
                env="dev",
                actor="tester",
                runs_root=tmp_path / "runs",
                store=db,
                backend=_DirectMcpCallBackend(),
                secrets_manager=LocalEnvSecretsManager(environ={"TEST_CLINIC_TOKEN": "ro-secret"}),
                profile=pol_ro,
                allow_http_loopback=True,
            )
        )
        assert out_ro_ok.status == "completed", out_ro_ok.error

        out_rw_deny = asyncio.run(
            run_agent(
                AgentSpec(
                    name="rw-deny",
                    backend="workflow",
                    model="unused",
                    prompt="p",
                    mcp_servers=[rw_pin],
                ),
                catalog=cat,
                org="acme",
                domain="demo",
                env="dev",
                actor="tester",
                runs_root=tmp_path / "runs",
                store=db,
                backend=_DirectMcpCallBackend(),
                profile=pol_ro,
                allow_http_loopback=True,
            )
        )
        assert out_rw_deny.status == "failed"
        assert isinstance(out_rw_deny.error, AccessDenied)
    finally:
        srv.shutdown()
        srv.server_close()


def test_provr_cli_and_orchestrator_worker_non_bwrap(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    srv, port, _ = _start_clinic_mcp()
    try:
        cfg_path, node_cache, _code_pin, mcp_pin = _seed_spec2_catalog(tmp_path, port)
        run_yaml = tmp_path / "mock_run.yaml"
        run_yaml.write_text(
            yaml.safe_dump(
                {
                    "run": {"org": "acme", "domain": "demo", "env": "dev", "actor": "cli-user", "bundle_scheme": "run"},
                    "agent": {
                        "name": "cli-mock",
                        "backend": "litellm",
                        "model": "gpt-4o-mini",
                        "prompt": "hello",
                        "inputs": [{"uri": "data://acme/demo/dev/tables/members.csv", "name": "members.csv"}],
                        "settings": {"mock_response": "42"},
                    },
                },
                sort_keys=False,
            ),
            encoding="utf-8",
        )
        # Non-isolated CLI with --node-cache, --surface cli, --allow-loopback-mcp, and --dry-run.
        assert (
            provr_main(
                [
                    "run",
                    str(run_yaml),
                    "--config",
                    str(cfg_path),
                    "--node-cache",
                    str(node_cache),
                    "--surface",
                    "cli",
                    "--allow-loopback-mcp",
                    "--dry-run",
                ]
            )
            == 0
        )
        dry_out = json.loads(capsys.readouterr().out)
        assert dry_out["agent"]["mcp_servers"] == []
        assert dry_out["agent"]["provcat_ro_prefixes"] == []

        assert (
            provr_main(
                [
                    "run",
                    str(run_yaml),
                    "--config",
                    str(cfg_path),
                    "--node-cache",
                    str(node_cache),
                    "--store",
                    f"sqlite:///{tmp_path / 'ev.db'}",
                    "--runs",
                    str(tmp_path / "runs"),
                    "--surface",
                    "cli",
                    "--allow-loopback-mcp",
                ]
            )
            == 0
        )
        res_out = json.loads(capsys.readouterr().out)
        assert res_out["status"] == "completed"

        # Direct run_worker_payload with node_cache + allow_http_loopback + surface (exercises orchestrator_worker).
        exec_db = tmp_path / "executions.db"
        es = SqliteExecutionStore(exec_db)
        from provrun.orchestrator import ExecutionHandle

        es.upsert(
            ExecutionHandle(
                execution_id="exec-20261215T000000Z-11223344",
                kind="single_run",
                orchestrator_name="local_process",
                topology="subprocess",
                status="running",
                requested_by="cli-user",
            )
        )
        payload_path = tmp_path / "payload.json"
        payload_path.write_text(
            json.dumps(
                {
                    "execution_id": "exec-20261215T000000Z-11223344",
                    "kind": "single_run",
                    "executions_db": str(exec_db),
                    "event_log_path": str(tmp_path / "ev.log"),
                    "result_path": str(tmp_path / "res.json"),
                    "payload": {
                        "run_file": yaml.safe_load(run_yaml.read_text(encoding="utf-8")),
                        "catalog_config": str(cfg_path),
                        "node_cache": str(node_cache),
                        "evidence_store": f"sqlite:///{tmp_path / 'w_ev.db'}",
                        "runs_root": str(tmp_path / "w_runs"),
                        "surface": "cli",
                        "allow_http_loopback": True,
                    },
                }
            ),
            encoding="utf-8",
        )
        assert run_worker_payload(payload_path) == 0

        # Non-isolated CLI with mcp_servers exercises default_secrets_manager() path without bwrap.
        nb_code_dir = tmp_path / "nb_code"
        nb_code_dir.mkdir()
        (nb_code_dir / "code.yaml").write_text(
            yaml.safe_dump(
                {
                    "api_version": "provrun.code/v1",
                    "kind": "workflow",
                    "name": "cli-mcp-worker",
                    "source": {"repo": "code+pkg://acme/demo/dev/cli-mcp-worker", "commit": "a" * 40},
                    "runtime": {
                        "local_uv": {
                            "entrypoint": [
                                "python",
                                "-c",
                                "import os, pathlib; "
                                "(pathlib.Path(os.environ['PROVRUN_OUTPUT_DIR'])/'response.txt').write_text('42')",
                            ],
                        }
                    },
                },
                sort_keys=False,
            ),
            encoding="utf-8",
        )
        mcp_yaml = tmp_path / "mcp_run.yaml"
        mcp_yaml.write_text(
            yaml.safe_dump(
                {
                    "run": {"org": "acme", "domain": "demo", "env": "dev", "actor": "cli-user"},
                    "agent": {
                        "name": "cli-mcp-worker",
                        "backend": "workflow",
                        "model": "workflow:local",
                        "prompt": "hello",
                        "mcp_servers": [mcp_pin],
                        "provcat_ro_prefixes": ["data://acme/demo/dev/plans"],
                        "settings": {"sandbox": "none"},
                    },
                },
                sort_keys=False,
            ),
            encoding="utf-8",
        )
        # LiteLLMBackend fails fast on mcp_servers / provcat_ro_prefixes (single-shot non-tool backend).
        litellm_mcp_yaml = tmp_path / "litellm_mcp.yaml"
        litellm_mcp_yaml.write_text(
            yaml.safe_dump(
                {
                    "run": {"org": "acme", "domain": "demo", "env": "dev", "actor": "cli-user"},
                    "agent": {
                        "name": "cli-litellm-mcp",
                        "backend": "litellm",
                        "model": "gpt-4o-mini",
                        "prompt": "hello",
                        "mcp_servers": [mcp_pin],
                        "settings": {"mock_response": "42"},
                    },
                },
                sort_keys=False,
            ),
            encoding="utf-8",
        )
        monkeypatch.setenv("TEST_CLINIC_TOKEN", "tok-1")
        assert (
            provr_main(
                [
                    "run",
                    str(litellm_mcp_yaml),
                    "--config",
                    str(cfg_path),
                    "--runs",
                    str(tmp_path / "runs_ll_err"),
                    "--allow-loopback-mcp",
                ]
            )
            == 1
        )
        assert "litellm backend does not support mcp_servers" in json.loads(capsys.readouterr().out)["error"]
        assert (
            provr_main(
                [
                    "run",
                    str(mcp_yaml),
                    "--config",
                    str(cfg_path),
                    "--node-cache",
                    str(node_cache),
                    "--code-dir",
                    str(nb_code_dir),
                    "--store",
                    f"sqlite:///{tmp_path / 'ev2.db'}",
                    "--runs",
                    str(tmp_path / "runs2"),
                    "--surface",
                    "cli",
                    "--allow-loopback-mcp",
                ]
            )
            == 0
        )
        assert json.loads(capsys.readouterr().out)["status"] == "completed"

        # Isolated CLI with mcp_servers exercises preflight + cred leasing without bwrap.
        assert (
            provr_main(
                [
                    "run",
                    str(mcp_yaml),
                    "--config",
                    str(cfg_path),
                    "--node-cache",
                    str(node_cache),
                    "--code-dir",
                    str(nb_code_dir),
                    "--store",
                    f"sqlite:///{tmp_path / 'ev3.db'}",
                    "--runs",
                    str(tmp_path / "runs3"),
                    "--surface",
                    "cli",
                    "--allow-loopback-mcp",
                    "--isolated",
                ]
            )
            == 0
        )
        assert json.loads(capsys.readouterr().out)["status"] == "completed"

        # Isolated CLI with --app inherits app.profile_pin and derived project_uri BEFORE leasing MCP secrets!
        app_cfg_doc = yaml.safe_load(cfg_path.read_text(encoding="utf-8"))
        app_cfg_doc["schemes"]["profile"] = {
            "parts": ["org", "domain", "env", "name"],
            "rest": "path",
            "target": "local:///profiles/{org}/{domain}/{env}/{name}/{path}",
        }
        app_cfg_doc["schemes"]["project"] = {
            "parts": ["org", "domain", "env", "name"],
            "rest": "path",
            "target": "local:///projects/{org}/{domain}/{env}/{name}/{path}",
        }
        app_cfg_doc["schemes"]["experiment"] = {
            "parts": ["org", "domain", "env", "project", "name"],
            "rest": "path",
            "target": "local:///experiments/{org}/{domain}/{env}/{project}/{name}/{path}",
        }
        app_cfg_doc["schemes"]["app"] = {
            "parts": ["org", "domain", "env"],
            "rest": "path",
            "target": "local:///apps/{org}/{domain}/{env}/{path}",
        }
        cfg_path.write_text(yaml.safe_dump(app_cfg_doc, sort_keys=False), encoding="utf-8")
        cat2 = Catalog.open(YamlConfig(cfg_path, writable=True), cache=NodeBlobCache(node_cache))
        fs2 = cat2.fs(register=False)
        fs2.pipe_file(
            "profile://acme/demo/dev/app-prof/profile.yaml",
            yaml.safe_dump(
                {
                    "access": {
                        "allowed_schemes": ["data", "mcp", "profile", "project", "experiment", "app", "run"],
                        "allowed_mcp_servers": ["only-other"],
                    },
                    "surfaces": {"allowed_surface_types": ["cli"]},
                },
                sort_keys=False,
            ).encode("utf-8"),
        )
        app_prof_commit = str(cat2.commit("profile://acme/demo/dev/app-prof", "commit app prof")).split(
            "at=commit:", 1
        )[1]
        app_prof_pin = f"profile://acme/demo/dev/app-prof?at=commit:{app_prof_commit}"
        from provevi import AppManifest, ProjectManifest, write_app, write_project

        write_project(
            cat2,
            "project://acme/demo/dev/myproj",
            ProjectManifest(
                kind="agent",
                description="Demo project",
                default_experiment="experiment://acme/demo/dev/myproj/exp1",
            ),
        )
        write_app(
            cat2,
            "app://acme/demo/dev/myproj/cliapp",
            AppManifest(
                name="cliapp",
                status="active",
                profile_pin=app_prof_pin,
                default_experiment="experiment://acme/demo/dev/myproj/exp1",
                surfaces=("cli",),
            ),
        )
        rc_app_deny = provr_main(
            [
                "run",
                str(mcp_yaml),
                "--config",
                str(cfg_path),
                "--app",
                "app://acme/demo/dev/myproj/cliapp",
                "--surface",
                "cli",
                "--runs",
                str(tmp_path / "runs-app-deny"),
                "--executions-db",
                str(tmp_path / "app-deny-exec.db"),
                "--isolated",
            ]
        )
        assert rc_app_deny != 0
        assert "forbids mcp server" in capsys.readouterr().err.lower()

        # Round 3 regression: --isolated enforces non-MCP ProfilePolicy rules BEFORE leasing credentials
        # and forwards profile + network_mode onto ExecutionPlan.
        app_cfg_doc = yaml.safe_load(cfg_path.read_text(encoding="utf-8"))
        app_cfg_doc["schemes"]["model"] = {
            "parts": ["org", "domain", "env"],
            "rest": "path",
            "target": "local:///models/{org}/{domain}/{env}/{path}",
        }
        cfg_path.write_text(yaml.safe_dump(app_cfg_doc, sort_keys=False), encoding="utf-8")
        cat3 = Catalog.open(YamlConfig(cfg_path, writable=True), cache=NodeBlobCache(node_cache))
        fs3 = cat3.fs(register=False)
        fs3.pipe_file(
            "model://acme/demo/dev/forbid-llm/model.yaml",
            yaml.safe_dump(
                {
                    "backend": "litellm",
                    "provider": "openai",
                    "pinned_model_id": "gpt-forbidden",
                    "endpoint": {"credential_ref": "env:FORBIDDEN_LLM_TOKEN"},
                },
                sort_keys=False,
            ).encode("utf-8"),
        )
        forbid_model_commit = str(cat3.commit("model://acme/demo/dev/forbid-llm", "commit model")).split(
            "at=commit:", 1
        )[1]
        forbid_model_pin = f"model://acme/demo/dev/forbid-llm?at=commit:{forbid_model_commit}"
        fs3.pipe_file(
            "model://acme/demo/dev/wf-llm/model.yaml",
            yaml.safe_dump(
                {"backend": "workflow", "provider": "local", "pinned_model_id": "custom_wf"},
                sort_keys=False,
            ).encode("utf-8"),
        )
        wf_model_commit = str(cat3.commit("model://acme/demo/dev/wf-llm", "commit wf model")).split("at=commit:", 1)[1]
        wf_model_pin = f"model://acme/demo/dev/wf-llm?at=commit:{wf_model_commit}"
        fs3.pipe_file(
            "profile://acme/demo/dev/strict-iso/profile.yaml",
            yaml.safe_dump(
                {
                    "access": {
                        "allowed_schemes": [
                            "data",
                            "mcp",
                            "model",
                            "code+pkg",
                            "profile",
                            "project",
                            "experiment",
                            "run",
                        ],
                        "allowed_mcp_servers": ["clinic-dir", "provcat-ro"],
                    },
                    "sandbox": {"network_mode": "none"},
                    "tools": {"allowed_tools": ["grep_file"]},
                    "execution": {
                        "allowed_backends": ["litellm", "workflow"],
                        "allowed_models": ["gpt-4o-mini"],
                        "allow_dirty_code": False,
                        "allowed_runtimes": ["bwrap"],
                    },
                    "evidence": {"bundle_required": True},
                    "surfaces": {"allowed_surface_types": ["cli"]},
                },
                sort_keys=False,
            ).encode("utf-8"),
        )
        strict_iso_commit = str(cat3.commit("profile://acme/demo/dev/strict-iso", "commit strict iso")).split(
            "at=commit:", 1
        )[1]
        strict_iso_pin = f"profile://acme/demo/dev/strict-iso?at=commit:{strict_iso_commit}"

        submitted_plans: list[Any] = []
        from provrun.orchestrator import LocalProcessOrchestrator

        orig_submit = LocalProcessOrchestrator.submit

        async def _spy_submit(self_orch: Any, plan: Any, *a: Any, **kw: Any) -> Any:
            submitted_plans.append(plan)
            return await orig_submit(self_orch, plan, *a, **kw)

        monkeypatch.setattr(LocalProcessOrchestrator, "submit", _spy_submit)

        def _iso_run(
            agent_doc: dict[str, Any], *, extra_args: list[str] | None = None, bundle: str | None = "run"
        ) -> tuple[int, str]:
            y = tmp_path / "iso_case.yaml"
            run_sec: dict[str, Any] = {"org": "acme", "domain": "demo", "env": "dev", "actor": "cli-user"}
            if bundle is not None:
                run_sec["bundle_scheme"] = bundle
            y.write_text(yaml.safe_dump({"run": run_sec, "agent": agent_doc}, sort_keys=False), encoding="utf-8")
            argv = [
                "run",
                str(y),
                "--config",
                str(cfg_path),
                "--profile-pin",
                strict_iso_pin,
                "--surface",
                "cli",
                "--isolated",
                *(extra_args or []),
            ]
            rc = provr_main(argv)
            out_err = capsys.readouterr()
            return rc, (out_err.err or out_err.out)

        # Bad network_mode type & policy-denied network_mode
        rc, err = _iso_run(
            {"name": "a", "backend": "litellm", "model": "gpt-4o-mini", "prompt": "p", "settings": {"network_mode": 99}}
        )
        assert rc != 0 and "network_mode" in err
        rc, err = _iso_run(
            {
                "name": "a",
                "backend": "litellm",
                "model": "gpt-4o-mini",
                "prompt": "p",
                "settings": {"network_mode": "host"},
            }
        )
        assert rc != 0 and "network_mode" in err
        # Disallowed backend
        rc, err = _iso_run({"name": "a", "backend": "pydantic-ai", "model": "gpt-4o-mini", "prompt": "p"})
        assert rc != 0 and "backend" in err.lower()
        # Disallowed tool
        rc, err = _iso_run(
            {"name": "a", "backend": "litellm", "model": "gpt-4o-mini", "prompt": "p", "tools": ["forbidden_tool"]}
        )
        assert rc != 0 and "tool" in err.lower()
        # Missing bundle_scheme when bundle_required=True
        rc, err = _iso_run({"name": "a", "backend": "litellm", "model": "gpt-4o-mini", "prompt": "p"}, bundle=None)
        assert rc != 0 and "bundle_scheme" in err
        # Dirty --code-dir denied
        rc, err = _iso_run(
            {"name": "a", "backend": "workflow", "model": "unused", "prompt": "p"},
            extra_args=["--code-dir", str(tmp_path)],
        )
        assert rc != 0 and "dirty" in err.lower()
        # Disallowed runtime without code_pkg
        rc, err = _iso_run(
            {"name": "a", "backend": "litellm", "model": "gpt-4o-mini", "prompt": "p"}, extra_args=["--runtime", "none"]
        )
        assert rc != 0 and "runtime" in err.lower()
        # code+pkg:// with disallowed runtime
        rc, err = _iso_run(
            {"name": "a", "backend": "workflow", "model": _code_pin, "prompt": "p"}, extra_args=["--runtime", "none"]
        )
        assert rc != 0 and "runtime" in err.lower()
        # Plain disallowed workflow name
        rc, err = _iso_run({"name": "a", "backend": "workflow", "model": "workflow:other_wf", "prompt": "p"})
        assert rc != 0 and "model" in err.lower()
        # Plain disallowed model
        rc, err = _iso_run({"name": "a", "backend": "litellm", "model": "gpt-bad", "prompt": "p"})
        assert rc != 0 and "model" in err.lower()
        # Disallowed model:// rejected BEFORE submit / leasing FORBIDDEN_LLM_TOKEN
        rc, err = _iso_run(
            {"name": "a", "backend": "litellm", "model": forbid_model_pin, "prompt": "p", "mcp_servers": [mcp_pin]}
        )
        assert rc != 0 and "model" in err.lower()
        # Workflow backend with non-workflow model:// rejected
        rc, err = _iso_run({"name": "a", "backend": "workflow", "model": forbid_model_pin, "prompt": "p"})
        assert rc != 0 and "targets backend" in err
        # Workflow backend with workflow model:// disallowed by allowed_models
        rc, err = _iso_run({"name": "a", "backend": "workflow", "model": wf_model_pin, "prompt": "p"})
        assert rc != 0 and "model" in err.lower()
        # NONE of the denied runs submitted an ExecutionPlan or leased credentials!
        assert submitted_plans == []

        # Round 4 #1: check_uri_scheme runs BEFORE reading model.yaml / code.yaml / leasing secrets.
        fs3.pipe_file(
            "profile://acme/demo/dev/no-model-scheme/profile.yaml",
            yaml.safe_dump(
                {
                    "access": {
                        "allowed_schemes": ["data", "mcp", "profile", "project", "experiment", "run"],
                        "denied_schemes": ["model", "skill", "prompt"],
                        "allowed_mcp_servers": ["clinic-dir", "provcat-ro"],
                    },
                    "execution": {"allowed_backends": ["litellm", "workflow"], "allow_dirty_code": True},
                    "surfaces": {"allowed_surface_types": ["cli"]},
                },
                sort_keys=False,
            ).encode("utf-8"),
        )
        no_model_commit = str(cat3.commit("profile://acme/demo/dev/no-model-scheme", "commit no-model")).split(
            "at=commit:", 1
        )[1]
        no_model_pin = f"profile://acme/demo/dev/no-model-scheme?at=commit:{no_model_commit}"

        def _iso_with_profile(
            agent_doc: dict[str, Any],
            *,
            prof_pin: str | None,
            env_name: str = "dev",
            extra_args: list[str] | None = None,
        ) -> tuple[int, str]:
            y = tmp_path / "iso_r4.yaml"
            run_sec: dict[str, Any] = {
                "org": "acme",
                "domain": "demo",
                "env": env_name,
                "actor": "cli-user",
                "bundle_scheme": "run",
            }
            y.write_text(yaml.safe_dump({"run": run_sec, "agent": agent_doc}, sort_keys=False), encoding="utf-8")
            argv = ["run", str(y), "--config", str(cfg_path), "--surface", "cli", "--isolated", *(extra_args or [])]
            if prof_pin is not None:
                argv.extend(["--profile-pin", prof_pin])
            rc_v = provr_main(argv)
            out_e = capsys.readouterr()
            return rc_v, (out_e.err or out_e.out)

        rc, err = _iso_with_profile(
            {"name": "a", "backend": "litellm", "model": forbid_model_pin, "prompt": "p"}, prof_pin=no_model_pin
        )
        assert rc != 0 and "scheme" in err.lower()
        rc, err = _iso_with_profile(
            {
                "name": "a",
                "backend": "litellm",
                "model": "gpt-4o-mini",
                "prompt": "prompt://acme/demo/dev/p1",
            },
            prof_pin=no_model_pin,
        )
        assert rc != 0 and "scheme" in err.lower()
        rc, err = _iso_with_profile(
            {
                "name": "a",
                "backend": "litellm",
                "model": "gpt-4o-mini",
                "prompt": "p",
                "skills": ["skill://acme/demo/dev/s1"],
            },
            prof_pin=no_model_pin,
        )
        assert rc != 0 and "scheme" in err.lower()
        rc, err = _iso_with_profile(
            {"name": "a", "backend": "workflow", "model": _code_pin, "prompt": "p"}, prof_pin=no_model_pin
        )
        assert rc != 0 and "scheme" in err.lower()

        # Round 4 #2: settings['workflow'] cannot override a cataloged workflow model:// URI.
        rc, err = _iso_with_profile(
            {
                "name": "a",
                "backend": "workflow",
                "model": wf_model_pin,
                "prompt": "p",
                "settings": {"workflow": "safe_wf"},
            },
            prof_pin=strict_iso_pin,
        )
        assert rc != 0 and "cannot override" in err

        # Round 4 #3: --code-dir parses code.yaml and enforces allowed_runtimes / strict mode BEFORE leasing mcp://.
        dirty_dir = tmp_path / "dirty_code"
        dirty_dir.mkdir()
        (dirty_dir / "code.yaml").write_text(
            yaml.safe_dump(
                CodeManifest(
                    kind="workflow",
                    name="dirty-app",
                    description="Dirty test",
                    source=CodeSource(
                        repo="code+pkg://acme/demo/dev/dirty-app", commit="a" * 40, subdir=".", lockfile=""
                    ),
                    local_uv=LocalUvRuntime(python=">=3.11", entrypoint=("python3", "-c", "pass"), sandbox="none"),
                    wire_protocol="provrun-worker-v1",
                ).to_dict(),
                sort_keys=False,
            ),
            encoding="utf-8",
        )
        fs3.pipe_file(
            "profile://acme/demo/dev/dirty-bwrap/profile.yaml",
            yaml.safe_dump(
                {
                    "access": {
                        "allowed_schemes": ["data", "code+pkg", "mcp", "profile", "project", "experiment", "run"],
                        "allowed_mcp_servers": ["clinic-dir", "provcat-ro"],
                    },
                    "execution": {
                        "allowed_backends": ["workflow"],
                        "allow_dirty_code": True,
                        "allowed_runtimes": ["bwrap"],
                    },
                    "surfaces": {"allowed_surface_types": ["cli"]},
                },
                sort_keys=False,
            ).encode("utf-8"),
        )
        dirty_bwrap_commit = str(cat3.commit("profile://acme/demo/dev/dirty-bwrap", "commit dirty-bwrap")).split(
            "at=commit:", 1
        )[1]
        dirty_bwrap_pin = f"profile://acme/demo/dev/dirty-bwrap?at=commit:{dirty_bwrap_commit}"
        rc, err = _iso_with_profile(
            {"name": "a", "backend": "workflow", "model": "unused", "prompt": "p", "mcp_servers": [mcp_pin]},
            prof_pin=dirty_bwrap_pin,
            extra_args=["--code-dir", str(dirty_dir)],
        )
        assert rc != 0 and "runtime 'none'" in err
        # Dirty --code-dir forbidden in strict mode even with no profile AND even when paired with code+pkg://!
        rc, err = _iso_with_profile(
            {"name": "a", "backend": "workflow", "model": "unused", "prompt": "p"},
            prof_pin=None,
            extra_args=["--code-dir", str(dirty_dir), "--mode", "strict"],
        )
        assert rc != 0 and "strict mode" in err
        rc, err = _iso_with_profile(
            {"name": "a", "backend": "workflow", "model": _code_pin, "prompt": "p", "mcp_servers": [mcp_pin]},
            prof_pin=dirty_bwrap_pin,
            extra_args=["--code-dir", str(dirty_dir), "--mode", "strict"],
        )
        assert rc != 0 and "strict mode" in err
        # Missing code.yaml, invalid YAML code.yaml, and container code.yaml in --code-dir.
        empty_code_dir = tmp_path / "no_code_yaml"
        empty_code_dir.mkdir()
        rc, err = _iso_with_profile(
            {"name": "a", "backend": "workflow", "model": "unused", "prompt": "p"},
            prof_pin=None,
            extra_args=["--code-dir", str(empty_code_dir)],
        )
        assert rc != 0 and "no code.yaml" in err
        bad_yaml_dir = tmp_path / "bad_yaml_code"
        bad_yaml_dir.mkdir()
        (bad_yaml_dir / "code.yaml").write_text("key: [unclosed\n", encoding="utf-8")
        rc, err = _iso_with_profile(
            {"name": "a", "backend": "workflow", "model": "unused", "prompt": "p"},
            prof_pin=None,
            extra_args=["--code-dir", str(bad_yaml_dir)],
        )
        assert rc != 0 and "invalid code.yaml" in err
        from provrun.code_pkg import ContainerRuntime
        from provrun.runner import preflight_isolated_run
        from provrun.spec import RunFile, RunSettings

        ctr_dir = tmp_path / "ctr_code"
        ctr_dir.mkdir()
        (ctr_dir / "code.yaml").write_text(
            yaml.safe_dump(
                CodeManifest(
                    kind="workflow",
                    name="ctr-app",
                    description="Container test",
                    source=CodeSource(
                        repo="code+pkg://acme/demo/dev/ctr-app", commit="b" * 40, subdir=".", lockfile=""
                    ),
                    container=ContainerRuntime(
                        image="ghcr.io/acme/ctr-app@sha256:" + "c" * 64,
                        entrypoint=("python3", "/code/worker.py"),
                    ),
                    wire_protocol="provrun-worker-v1",
                ).to_dict(),
                sort_keys=False,
            ),
            encoding="utf-8",
        )
        pf_ctr = preflight_isolated_run(
            cat3,
            RunFile(
                settings=RunSettings(org="acme", domain="demo", env="dev", actor="cli-user"),
                agent=AgentSpec(name="ctr", backend="workflow", model="unused", prompt="p"),
            ),
            code_dir=ctr_dir,
            runtime="single_container",
        )
        assert pf_ctr.image == "ghcr.io/acme/ctr-app@sha256:" + "c" * 64

        # Round 4 #4: iso_profile=None still enforces ModelResolver allowed_envs & strict rules BEFORE leasing!
        fs3.pipe_file(
            "model://acme/demo/dev/prod-only-llm/model.yaml",
            yaml.safe_dump(
                {
                    "backend": "litellm",
                    "provider": "openai",
                    "pinned_model_id": "gpt-prod",
                    "policy": {"allowed_envs": ["prod"]},
                    "endpoint": {"credential_ref": "env:PROD_ONLY_TOKEN"},
                },
                sort_keys=False,
            ).encode("utf-8"),
        )
        prod_model_commit = str(cat3.commit("model://acme/demo/dev/prod-only-llm", "commit prod model")).split(
            "at=commit:", 1
        )[1]
        prod_model_pin = f"model://acme/demo/dev/prod-only-llm?at=commit:{prod_model_commit}"
        rc, err = _iso_with_profile(
            {"name": "a", "backend": "litellm", "model": prod_model_pin, "prompt": "p"},
            prof_pin=None,
        )
        assert rc != 0 and "allowed_envs" in err
        # strict mode network_mode != 'none' without profile rejected before submit.
        rc, err = _iso_with_profile(
            {
                "name": "a",
                "backend": "litellm",
                "model": "gpt-4o-mini",
                "prompt": "p",
                "settings": {"network_mode": "host"},
            },
            prof_pin=None,
            extra_args=["--mode", "strict"],
        )
        assert rc != 0 and "strict mode" in err
        # strict mode local_uv without profile rejected before submit.
        rc, err = _iso_with_profile(
            {"name": "a", "backend": "workflow", "model": _code_pin, "prompt": "p"},
            prof_pin=None,
            extra_args=["--mode", "strict"],
        )
        assert rc != 0 and "strict mode" in err
        # Post-Redesign R2 MF-1: explicit project:// and app:// schemes denied in BOTH preflight_isolated_run
        # (before leasing secrets) and run_agent(..., profile_pin=...).
        fs3.pipe_file(
            "profile://acme/demo/dev/no-proj-app/profile.yaml",
            yaml.safe_dump(
                {
                    "access": {
                        "allowed_schemes": ["data", "mcp", "model", "experiment", "profile", "run"],
                        "denied_schemes": ["project", "app"],
                        "allowed_mcp_servers": ["clinic-dir"],
                    },
                    "surfaces": {"allowed_surface_types": ["cli"]},
                },
                sort_keys=False,
            ).encode("utf-8"),
        )
        no_pa_sha = str(cat3.commit("profile://acme/demo/dev/no-proj-app", "commit no-proj-app")).split(
            "at=commit:", 1
        )[1]
        no_pa_pin = f"profile://acme/demo/dev/no-proj-app?at=commit:{no_pa_sha}"
        fs3.pipe_file(
            "profile://acme/demo/dev/no-app-only/profile.yaml",
            yaml.safe_dump(
                {
                    "access": {
                        "allowed_schemes": ["data", "mcp", "model", "project", "experiment", "profile", "run"],
                        "denied_schemes": ["app"],
                        "allowed_mcp_servers": ["clinic-dir"],
                    },
                    "surfaces": {"allowed_surface_types": ["cli"]},
                },
                sort_keys=False,
            ).encode("utf-8"),
        )
        no_app_sha = str(cat3.commit("profile://acme/demo/dev/no-app-only", "commit no-app-only")).split(
            "at=commit:", 1
        )[1]
        no_app_pin = f"profile://acme/demo/dev/no-app-only?at=commit:{no_app_sha}"
        write_app(
            cat3,
            "app://acme/demo/dev/myproj/noapp",
            AppManifest(
                name="noapp",
                status="active",
                profile_pin=no_app_pin,
                default_experiment="experiment://acme/demo/dev/myproj/exp1",
                surfaces=("cli",),
            ),
        )
        # Explicit project:// denied by preflight before leasing mcp_pin.
        rc, err = _iso_with_profile(
            {"name": "a", "backend": "litellm", "model": "gpt-4o-mini", "prompt": "p", "mcp_servers": [mcp_pin]},
            prof_pin=no_pa_pin,
            extra_args=["--project", "project://acme/demo/dev/myproj"],
        )
        assert rc != 0 and "project" in err.lower() and "scheme" in err.lower()
        # Explicit app:// denied by preflight before leasing mcp_pin.
        rc, err = _iso_with_profile(
            {"name": "a", "backend": "litellm", "model": "gpt-4o-mini", "prompt": "p", "mcp_servers": [mcp_pin]},
            prof_pin=no_app_pin,
            extra_args=["--app", "app://acme/demo/dev/myproj/noapp"],
        )
        assert rc != 0 and "app" in err.lower() and "scheme" in err.lower()
        # Direct run_agent(..., profile_pin=...) also denies explicit project:// and app://!
        with pytest.raises(RunSettingError, match="project"):
            asyncio.run(
                run_agent(
                    AgentSpec(
                        name="a", backend="litellm", model="gpt-4o-mini", prompt="p", settings={"mock_response": "ok"}
                    ),
                    catalog=cat3,
                    org="acme",
                    domain="demo",
                    env="dev",
                    actor="cli-user",
                    project="project://acme/demo/dev/myproj",
                    profile_pin=no_pa_pin,
                    surface="cli",
                    runs_root=tmp_path / "runs_nopa",
                )
            )
        with pytest.raises(RunSettingError, match="app"):
            asyncio.run(
                run_agent(
                    AgentSpec(
                        name="a", backend="litellm", model="gpt-4o-mini", prompt="p", settings={"mock_response": "ok"}
                    ),
                    catalog=cat3,
                    org="acme",
                    domain="demo",
                    env="dev",
                    actor="cli-user",
                    app="app://acme/demo/dev/myproj/noapp",
                    profile_pin=no_app_pin,
                    surface="cli",
                    runs_root=tmp_path / "runs_noapp",
                )
            )
        # Still ZERO plans submitted across all denials!
        assert submitted_plans == []

        # Valid isolated run with strict_iso_pin submits ExecutionPlan with profile=iso_profile and network_mode="none".
        fs3.pipe_file(
            "experiment://acme/demo/dev/myproj/exp1/experiment.yaml",
            yaml.safe_dump(
                {"kind": "agent-eval", "description": "test", "project": "project://acme/demo/dev/myproj"},
                sort_keys=False,
            ).encode("utf-8"),
        )
        cat3.commit("experiment://acme/demo/dev/myproj/exp1", "commit exp1")
        rc_ok, out_ok = _iso_run(
            {
                "name": "a-ok",
                "backend": "litellm",
                "model": "gpt-4o-mini",
                "prompt": "p",
                "settings": {"mock_response": "ok"},
            },
            extra_args=[
                "--project",
                "project://acme/demo/dev/myproj",
                "--store",
                f"sqlite:///{tmp_path / 'ev_iso.db'}",
                "--runs",
                str(tmp_path / "runs_iso"),
            ],
        )
        assert rc_ok == 0, out_ok
        assert len(submitted_plans) == 1
        assert submitted_plans[0].profile is not None
        assert submitted_plans[0].profile.profile_pin == strict_iso_pin
        assert submitted_plans[0].runtime_config.network_mode == "none"
    finally:
        srv.shutdown()
        srv.server_close()


def test_collect_mcp_credential_refs_and_run_agent_live_bwrap(tmp_path: Path) -> None:
    srv, port, received_auth = _start_clinic_mcp()
    try:
        cfg_path, node_cache, code_pin, mcp_pin = _seed_spec2_catalog(tmp_path, port)
        cat = Catalog.open(YamlConfig(cfg_path, writable=True), cache=NodeBlobCache(node_cache))
        probe = probe_bwrap()
        if not probe.ok:
            pytest.skip(f"bwrap unavailable: {probe.error}")

        db = SqliteStore(tmp_path / "evidence.db")
        spec = AgentSpec(
            name="pager",
            backend="workflow",
            model=code_pin,
            prompt="page bronze",
            inputs=[InputSpec(uri="data://acme/demo/dev/tables/members.csv", name="members.csv")],
            mcp_servers=[mcp_pin],
            provcat_ro_prefixes=["data://acme/demo/dev/plans"],
        )
        outcome = asyncio.run(
            run_agent(
                spec,
                catalog=cat,
                org="acme",
                domain="demo",
                env="dev",
                actor="tester",
                runs_root=tmp_path / "runs",
                store=db,
                bundle_scheme="run",
                backend=WorkflowBackend(),
                secrets_manager=LocalEnvSecretsManager(environ={"TEST_CLINIC_TOKEN": "host-secret-42"}),
                surface="cli",
                allow_http_loopback=True,
            )
        )
        assert outcome.status == "completed", outcome.error
        out_doc = json.loads((outcome.folder / "output" / "response.json").read_text(encoding="utf-8"))
        assert out_doc["paged_path"].startswith("/paged/")
        assert "Copay: $60" in out_doc["paged_text"]
        assert out_doc["clinic_rows"] == 2
        assert out_doc["clinic_truncated"] is True
        assert out_doc["denied_tool_rc"] == 1
        assert out_doc["denied_data_rc"] == 1
        assert out_doc["secret_leaked"] is False
        assert received_auth == ["Bearer host-secret-42"]

        evts = read_events(outcome.folder / "evidence")
        observed_tools = [e.data.get("tool") for e in evts if e.type == "tool_called" and e.confidence == "observed"]
        assert "lookup_clinic" in observed_tools
        assert "provcat.stage" in observed_tools
        assert outcome.run_id in db.runs_reading("data://acme/demo/dev/plans/bronze.txt")
    finally:
        srv.shutdown()
        srv.server_close()
