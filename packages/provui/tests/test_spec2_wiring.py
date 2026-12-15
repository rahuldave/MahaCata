"""Tests for wiring Spec 2 (NodeBlobCache, BrokerGateway MCP, provcat-ro) into provui."""

from __future__ import annotations

import argparse
import asyncio
import http.server
import json
import threading
import time
from pathlib import Path
from typing import Any

import pytest
import yaml
from fastapi.testclient import TestClient

from provcat import (
    Catalog,
    McpAuthConfig,
    McpManifest,
    McpPolicyConfig,
    NodeBlobCache,
    YamlConfig,
    write_mcp,
)
from provevi import SqliteStore
from provrun import CodeManifest, CodeSource, LocalUvRuntime, probe_bwrap, write_code_pkg
from provrun.orchestrator import ExecutionHandle, SqliteExecutionStore
from provui.app import AppConfig, create_app_from_env
from provui.auth import add_user
from provui.cli import _run_serve, build_parser
from provui.jobs import JobSupervisor
from provui.worker import _execute_judge_job, _execute_run_job, _open_worker_catalog


def _start_stub_mcp() -> tuple[http.server.ThreadingHTTPServer, int, list[str]]:
    seen_auth: list[str] = []

    class _Handler(http.server.BaseHTTPRequestHandler):
        def do_POST(self) -> None:  # noqa: N802
            seen_auth.append(self.headers.get("Authorization") or "")
            n = int(self.headers.get("Content-Length") or "0")
            body = json.loads(self.rfile.read(n).decode("utf-8"))
            res: dict[str, Any] = (
                {"tools": [{"name": "lookup_clinic"}]}
                if body.get("method") == "tools/list"
                else {"rows": [{"clinic": "Metro PT"}, {"clinic": "Harbor PT"}, {"clinic": "Extra PT"}]}
            )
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
    return srv, port, seen_auth


def test_provui_config_cli_supervisor_and_worker_unit_paths(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    users = tmp_path / "users.yaml"
    add_user(
        users,
        user_id="op",
        actor="op@example.com",
        display_name="Op",
        org="acme",
        roles=["researcher", "systems", "compliance"],
        password="secret-password-1",
    )
    cfg = AppConfig.from_env(
        {
            "PROVUI_USERS_FILE": str(users),
            "PROVUI_SESSION_SECRET": "0123456789abcdef0123456789abcdef",
            "PROVUI_NODE_CACHE": str(tmp_path / "nc"),
            "PROVUI_ALLOW_LOOPBACK_MCP": "true",
        }
    )
    assert cfg.node_cache == tmp_path / "nc"
    assert cfg.allow_loopback_mcp is True

    args = build_parser().parse_args(
        [
            "serve",
            "--users",
            str(users),
            "--node-cache",
            str(tmp_path / "nc2"),
            "--allow-loopback-mcp",
        ]
    )
    assert args.node_cache == str(tmp_path / "nc2")
    assert args.allow_loopback_mcp is True

    # Exercise _run_serve env forwarding with a stub uvicorn.run.
    captured: dict[str, Any] = {}
    monkeypatch.setenv("PROVUI_SESSION_SECRET", "0123456789abcdef0123456789abcdef")
    import uvicorn

    monkeypatch.setattr(uvicorn, "run", lambda app, host, port: captured.update(app=app, host=host, port=port))
    assert _run_serve(args) == 0
    assert captured["app"].state.node_cache == tmp_path / "nc2"

    # Exercise JobSupervisor node_cache + allow_loopback_mcp in worker cmds and redact_roots.
    exec_db = tmp_path / "executions.db"
    ev_db = tmp_path / "evidence.db"
    SqliteStore(ev_db, create=True)
    sup = JobSupervisor(
        SqliteExecutionStore(exec_db),
        work_dir=tmp_path / "work",
        catalog_config=str(tmp_path / "provcat.yaml"),
        node_cache=tmp_path / "nc2",
        allow_loopback_mcp=True,
        evidence_db=ev_db,
        runs_root=tmp_path / "runs",
    )
    assert (tmp_path / "nc2").resolve() in sup.redact_roots()
    run_handle = ExecutionHandle(
        execution_id="exec-20261215T000000Z-aaaa1111",
        kind="single_run",
        orchestrator_name="local_process",
        topology="subprocess",
        status="queued",
        requested_by="op",
    )
    run_cmd = sup._build_worker_cmd(run_handle, tmp_path / "e1", tmp_path / "l1", tmp_path / "s1")
    assert "--node-cache" in run_cmd and "--allow-loopback-mcp" in run_cmd
    sweep_dir = tmp_path / "e2"
    sweep_dir.mkdir()
    (sweep_dir / "spec.json").write_text("{}", encoding="utf-8")
    sweep_handle = ExecutionHandle(
        execution_id="exec-20261215T000000Z-bbbb2222",
        kind="dag_sweep",
        orchestrator_name="local_process",
        topology="subprocess",
        status="queued",
        requested_by="op",
    )
    sweep_cmd = sup._build_worker_cmd(sweep_handle, sweep_dir, tmp_path / "l2", tmp_path / "s2")
    assert "--node-cache" in sweep_cmd and "--allow-loopback-mcp" not in sweep_cmd

    # Exercise _open_worker_catalog with node_cache and _execute_judge_job scrubbing node_cache path.
    cat_nc = _open_worker_catalog(None, None, tmp_path / "nc3")
    assert isinstance(cat_nc.cache, NodeBlobCache)

    # Judge job referencing reference mode + node_cache path error redaction.
    store_root = tmp_path / "jstore"
    store_root.mkdir()
    jcfg = tmp_path / "jprovcat.yaml"
    jcfg.write_text(
        yaml.safe_dump(
            {
                "stores": {"local": {"driver": "file", "root": str(store_root), "versioned": True}},
                "schemes": {
                    "data": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "local:///data/{org}/{domain}/{env}/{path}",
                    }
                },
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    jexec = SqliteExecutionStore(tmp_path / "jexec.db")
    jeid = "exec-20261215T000000Z-cccc3333"
    jexec.upsert(
        ExecutionHandle(
            execution_id=jeid,
            kind="judge_pass",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
            requested_by="op",
        )
    )
    jspec = tmp_path / "jspec.json"
    jspec.write_text(
        json.dumps(
            {
                "mode": "reference",
                "metric_name": "ref_m",
                "rubric": "check",
                "run_ids": ["run-20261215T000000Z-deadbeef"],
                "actor": "op@example.com",
                "reference_uri": "data://acme/demo/dev/missing.txt",
            }
        ),
        encoding="utf-8",
    )
    j_nc = tmp_path / "secret-node-cache-dir"
    j_nc.mkdir()

    def _boom_judge(*_a: Any, **_kw: Any) -> Any:
        raise RuntimeError(f"failed inside {j_nc}/blobs")

    import provui.worker as worker_mod

    monkeypatch.setattr(worker_mod, "run_judge_pass", _boom_judge)
    rc = asyncio.run(
        _execute_judge_job(
            argparse.Namespace(
                executions_db=str(tmp_path / "jexec.db"),
                execution_id=jeid,
                spec_file=str(jspec),
                stream_file=str(tmp_path / "jstream.jsonl"),
                runs_root=str(tmp_path / "jruns"),
                evidence_db=str(ev_db),
                catalog_config=str(jcfg),
                catalog_cache=None,
                node_cache=str(j_nc),
            )
        )
    )
    assert rc == 1
    jh = jexec.get(jeid)
    assert jh is not None and jh.error is not None
    assert "secret-node-cache-dir" not in jh.error

    # Exercise _execute_run_job directly in-process with --node-cache and --allow-loopback-mcp.
    reid = "exec-20261215T000000Z-dddd4444"
    jexec.upsert(
        ExecutionHandle(
            execution_id=reid,
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
            requested_by="op",
        )
    )
    rspec = tmp_path / "rspec.json"
    rspec.write_text(
        json.dumps(
            {
                "run_file": {
                    "run": {"org": "acme", "domain": "demo", "env": "dev", "actor": "op@example.com"},
                    "agent": {
                        "name": "direct-run",
                        "backend": "litellm",
                        "model": "gpt-4o-mini",
                        "prompt": "hi",
                        "settings": {"mock_response": "ok"},
                    },
                }
            }
        ),
        encoding="utf-8",
    )
    rc_run = asyncio.run(
        _execute_run_job(
            argparse.Namespace(
                executions_db=str(tmp_path / "jexec.db"),
                execution_id=reid,
                spec_file=str(rspec),
                stream_file=str(tmp_path / "rstream.jsonl"),
                runs_root=str(tmp_path / "jruns"),
                evidence_db=str(ev_db),
                catalog_config=str(jcfg),
                catalog_cache=None,
                node_cache=str(j_nc),
                allow_loopback_mcp=True,
            )
        )
    )
    assert rc_run == 0


def test_provui_api_preflight_non_bwrap_and_live_bwrap(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    srv, port, seen_auth = _start_stub_mcp()
    try:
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
                "profile": {
                    "parts": ["org", "domain", "env", "name"],
                    "rest": "path",
                    "target": "local:///profiles/{org}/{domain}/{env}/{name}/{path}",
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
        fs.pipe_file("data://acme/demo/dev/tables/members.csv", b"member_id\nM001\n")
        fs.pipe_file("data://acme/demo/dev/plans/gold.txt", b"Gold plan $35 copay\n")
        cat.commit("data://acme/demo/dev/tables", "commit tables")
        cat.commit("data://acme/demo/dev/plans", "commit plans")

        # Seed a restrictive profile that forbids clinic-dir to test preflight denial before secret leasing!
        prof_doc = {
            "access": {
                "allowed_schemes": ["data", "code+pkg", "profile", "run", "mcp"],
                "allowed_mcp_servers": ["only-other"],
            },
            "surfaces": {"allowed_surface_types": ["cli"]},
        }
        fs.pipe_file(
            "profile://acme/demo/dev/strict-no-clinic/profile.yaml",
            yaml.safe_dump(prof_doc, sort_keys=False).encode("utf-8"),
        )
        prof_sha = str(cat.commit("profile://acme/demo/dev/strict-no-clinic", "commit profile")).split("at=commit:", 1)[
            1
        ]
        prof_pin = f"profile://acme/demo/dev/strict-no-clinic?at=commit:{prof_sha}"

        # Seed a profile denying code+pkg and malformed code.yaml to prove policy runs before reading code.yaml.
        no_code_prof_doc = {
            "access": {
                "allowed_schemes": ["data", "profile", "run", "mcp"],
                "denied_schemes": ["code+pkg"],
            },
            "surfaces": {"allowed_surface_types": ["cli"]},
        }
        fs.pipe_file(
            "profile://acme/demo/dev/no-code-pkg/profile.yaml",
            yaml.safe_dump(no_code_prof_doc, sort_keys=False).encode("utf-8"),
        )
        no_code_sha = str(cat.commit("profile://acme/demo/dev/no-code-pkg", "commit no-code-pkg")).split(
            "at=commit:", 1
        )[1]
        no_code_prof_pin = f"profile://acme/demo/dev/no-code-pkg?at=commit:{no_code_sha}"
        fs.pipe_file("code+pkg://acme/demo/dev/broken-pkg/code.yaml", b":::not-valid-yaml:::[")
        cat.commit("code+pkg://acme/demo/dev/broken-pkg", "commit broken code.yaml")

        code_uri = "code+pkg://acme/demo/dev/web-pager"
        worker_src = (
            "import json, os, subprocess\n"
            "from pathlib import Path\n"
            "def call(*args):\n"
            "    r = subprocess.run(['/tools/bin/mcp-call', *args], capture_output=True, text=True, check=True)\n"
            "    return json.loads(r.stdout)\n"
            "staged = call('provcat-ro', 'provcat.stage', '--arg', 'uri=data://acme/demo/dev/plans/gold.txt')\n"
            "clinic = call('clinic-dir', 'lookup_clinic')\n"
            "out = {\n"
            "    'paged': staged['agent_path'],\n"
            "    'text': Path(staged['agent_path']).read_text(encoding='utf-8').strip(),\n"
            "    'rows': len(clinic['rows']),\n"
            "    'secret_in_env': 'PROVUI_TEST_MCP_KEY' in os.environ,\n"
            "}\n"
            "Path('/output/response.json').write_text(json.dumps(out, sort_keys=True), encoding='utf-8')\n"
            "Path('/output/response.txt').write_text('ok', encoding='utf-8')\n"
        )
        fs.pipe_file(f"{code_uri}/source/worker.py", worker_src.encode("utf-8"))
        src_pin = cat.commit(f"{code_uri}/source", "commit src")
        code_pin, _ = write_code_pkg(
            cat,
            code_uri,
            CodeManifest(
                kind="workflow",
                name="web-pager",
                description="Web-submitted pager worker",
                source=CodeSource(
                    repo=code_uri,
                    commit=str(src_pin).split("?at=commit:", 1)[1],
                    subdir="source",
                    lockfile="",
                ),
                local_uv=LocalUvRuntime(python=">=3.11", entrypoint=("python", "/code/worker.py"), sandbox="bwrap"),
                wire_protocol="provrun-worker-v1",
            ),
            message="commit code.yaml",
        )
        mcp_uri = "mcp://acme/demo/dev/clinic-dir"
        mcp_pin, _ = write_mcp(
            cat,
            mcp_uri,
            McpManifest(
                name="clinic-dir",
                kind="external_mcp",
                description="Clinic lookup",
                url=f"http://127.0.0.1:{port}/mcp",
                auth=McpAuthConfig(credential_ref="env:PROVUI_TEST_MCP_KEY", header="Authorization", prefix="Bearer "),
                policy=McpPolicyConfig(read_only=True, allowed_tools=("lookup_clinic",), max_rows=2),
            ),
            message="commit mcp.yaml",
        )

        ev_db = tmp_path / "evidence.db"
        SqliteStore(ev_db, create=True)
        users_file = tmp_path / "users.yaml"
        add_user(
            users_file,
            user_id="alice",
            actor="alice@acme.example",
            display_name="Alice",
            org="acme",
            roles=["researcher", "systems", "compliance"],
            password="demo-pass-123",
        )
        monkeypatch.setenv("PROVUI_TEST_MCP_KEY", "provui-host-only-secret")
        app = create_app_from_env(
            {
                "PROVUI_USERS_FILE": str(users_file),
                "PROVUI_SESSION_SECRET": "0123456789abcdef0123456789abcdef",
                "PROVUI_CATALOG_CONFIG": str(cfg_path),
                "PROVUI_NODE_CACHE": str(node_cache),
                "PROVUI_ALLOW_LOOPBACK_MCP": "true",
                "PROVUI_EVIDENCE_DB": str(ev_db),
                "PROVUI_EXECUTIONS_DB": str(tmp_path / "executions.db"),
                "PROVUI_RUNS_ROOT": str(tmp_path / "runs"),
            }
        )
        with TestClient(app) as client:
            tok = client.post("/auth/token", json={"username": "alice", "password": "demo-pass-123"}).json()[
                "access_token"
            ]
            hdr = {"Authorization": f"Bearer {tok}"}

            # 1. Catalog API uses NodeBlobCache when configured.
            cat_resp = client.get("/api/v1/catalog/ls", params={"uri": "data://acme/demo/dev/plans"}, headers=hdr)
            assert cat_resp.status_code == 200

            # 2. mock_response + mcp_servers is rejected with HTTP 400.
            mock_deny = client.post(
                "/api/v1/runs",
                headers=hdr,
                json={
                    "run": {"org": "acme", "domain": "demo", "env": "dev"},
                    "agent": {
                        "name": "bad-mock",
                        "backend": "litellm",
                        "model": "gpt-4o-mini",
                        "prompt": "hi",
                        "mcp_servers": [mcp_pin],
                    },
                    "mock_response": "nope",
                },
            )
            assert mock_deny.status_code == 400

            # 3. ProfilePolicy denies forbidden mcp_servers at dry_run / preflight before leasing secrets!
            prof_deny = client.post(
                "/api/v1/runs",
                headers=hdr,
                json={
                    "run": {"org": "acme", "domain": "demo", "env": "dev", "profile_pin": prof_pin},
                    "agent": {
                        "name": "prof-deny",
                        "backend": "workflow",
                        "model": code_pin,
                        "prompt": "go",
                        "mcp_servers": [mcp_pin],
                        "provcat_ro_prefixes": ["data://acme/demo/dev/plans"],
                    },
                    "surface": "cli",
                    "dry_run": True,
                },
            )
            assert prof_deny.status_code == 400, prof_deny.text
            assert "forbids mcp server" in prof_deny.text.lower()

            # 3b. ProfilePolicy denies code+pkg scheme BEFORE reading malformed code.yaml!
            code_scheme_deny = client.post(
                "/api/v1/runs",
                headers=hdr,
                json={
                    "run": {"org": "acme", "domain": "demo", "env": "dev", "profile_pin": no_code_prof_pin},
                    "agent": {
                        "name": "bad-code-scheme",
                        "backend": "workflow",
                        "model": "code+pkg://acme/demo/dev/broken-pkg",
                        "prompt": "go",
                    },
                    "surface": "cli",
                    "dry_run": True,
                },
            )
            assert code_scheme_deny.status_code == 400, code_scheme_deny.text
            assert "code+pkg" in code_scheme_deny.text.lower() and "scheme" in code_scheme_deny.text.lower()

            # 3c. Synthesized inherited_experiment still checks project scheme when experiment scheme is handled!
            exp_cfg = yaml.safe_load(cfg_path.read_text(encoding="utf-8"))
            exp_cfg["schemes"]["project"] = {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///projects/{org}/{domain}/{env}/{name}/{path}",
            }
            exp_cfg["schemes"]["experiment"] = {
                "parts": ["org", "domain", "env", "project", "name"],
                "rest": "path",
                "target": "local:///experiments/{org}/{domain}/{env}/{project}/{name}/{path}",
            }
            exp_cfg_path = tmp_path / "exp_provcat.yaml"
            exp_cfg_path.write_text(yaml.safe_dump(exp_cfg, sort_keys=False), encoding="utf-8")
            exp_cat = Catalog.open(YamlConfig(exp_cfg_path, writable=True), cache=NodeBlobCache(node_cache))
            exp_fs = exp_cat.fs(register=False)
            exp_fs.pipe_file(
                "profile://acme/demo/dev/no-proj/profile.yaml",
                yaml.safe_dump(
                    {
                        "access": {
                            "allowed_schemes": ["data", "experiment", "profile", "run", "mcp"],
                            "denied_schemes": ["project"],
                            "allowed_mcp_servers": ["clinic-dir"],
                        },
                        "surfaces": {"allowed_surface_types": ["cli"]},
                    },
                    sort_keys=False,
                ).encode("utf-8"),
            )
            no_proj_sha = str(exp_cat.commit("profile://acme/demo/dev/no-proj", "commit no-proj")).split(
                "at=commit:", 1
            )[1]
            no_proj_pin = f"profile://acme/demo/dev/no-proj?at=commit:{no_proj_sha}"
            from provrun.runner import preflight_isolated_run
            from provrun.spec import AgentSpec, RunFile, RunSettings

            with pytest.raises(Exception, match="project"):
                preflight_isolated_run(
                    exp_cat,
                    RunFile(
                        settings=RunSettings(org="acme", domain="demo", env="dev", actor="tester"),
                        agent=AgentSpec(
                            name="no-proj",
                            backend="litellm",
                            model="gpt-4o-mini",
                            prompt="p",
                            mcp_servers=[mcp_pin],
                        ),
                    ),
                    profile_pin=no_proj_pin,
                    surface="cli",
                    resolve_app_metadata=False,
                    inherited_experiment="experiment://acme/demo/dev/default/default",
                )

            # 4. Dry-run with valid mcp_servers + scheme-only "data://" prefix succeeds cleanly without bwrap!
            dry_ok = client.post(
                "/api/v1/runs",
                headers=hdr,
                json={
                    "run": {"org": "acme", "domain": "demo", "env": "dev", "bundle_scheme": "run"},
                    "agent": {
                        "name": "web-pager",
                        "backend": "workflow",
                        "model": code_pin,
                        "prompt": "go",
                        "inputs": ["data://acme/demo/dev/tables/members.csv"],
                        "mcp_servers": [mcp_pin],
                        "provcat_ro_prefixes": ["data://acme/demo/dev/plans", "data://"],
                    },
                    "surface": "cli",
                    "dry_run": True,
                },
            )
            assert dry_ok.status_code == 200, dry_ok.text

            # 4b. Direct _assert_run_file_confined with read_code_manifests=True inspects valid code.yaml source URIs.
            from provui.worker import _assert_run_file_confined

            _assert_run_file_confined(
                cat,
                RunFile(
                    settings=RunSettings(org="acme", domain="demo", env="dev", actor="tester"),
                    agent=AgentSpec(name="web-pager", backend="workflow", model=code_pin, prompt="go"),
                ),
            )

            # 5. Live end-to-end execution inside bwrap when available.
            probe = probe_bwrap()
            if not probe.ok:
                return
            submit = client.post(
                "/api/v1/runs",
                headers=hdr,
                json={
                    "run": {"org": "acme", "domain": "demo", "env": "dev", "bundle_scheme": "run"},
                    "agent": {
                        "name": "web-pager",
                        "backend": "workflow",
                        "model": code_pin,
                        "prompt": "go",
                        "inputs": ["data://acme/demo/dev/tables/members.csv"],
                        "mcp_servers": [mcp_pin],
                        "provcat_ro_prefixes": ["data://acme/demo/dev/plans"],
                    },
                    "surface": "cli",
                },
            )
            assert submit.status_code == 202, submit.text
            eid = submit.json()["execution_id"]
            deadline = time.monotonic() + 30.0
            status_doc: dict[str, Any] = {}
            while time.monotonic() < deadline:
                status_doc = client.get(f"/api/v1/executions/{eid}", headers=hdr).json()["execution"]
                if status_doc["status"] in ("completed", "failed", "cancelled"):
                    break
                time.sleep(0.1)
            assert status_doc["status"] == "completed", status_doc
            run_id = status_doc["run_id"]
            ev_resp = client.get(f"/api/v1/evidence/runs/{run_id}", headers=hdr)
            assert ev_resp.status_code == 200
            ev_doc = ev_resp.json()
            roles_by_path = {inp["agent_path"]: inp.get("role") for inp in ev_doc["inputs"]}
            assert any(p.startswith("/paged/") and r == "paged" for p, r in roles_by_path.items()), roles_by_path
            observed = [
                e["data"].get("tool")
                for e in ev_doc["events"]
                if e["type"] == "tool_called" and e["confidence"] == "observed"
            ]
            assert "lookup_clinic" in observed and "provcat.stage" in observed
            assert seen_auth == ["Bearer provui-host-only-secret"]
    finally:
        srv.shutdown()
        srv.server_close()
