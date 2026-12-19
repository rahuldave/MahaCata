"""PR 7 hardening and cleanup regression tests for provui backend modules."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
import yaml
from fastapi.testclient import TestClient

from provcat import Catalog, YamlConfig
from provevi import Experiment, ProjectManifest, SqliteStore, write_experiment, write_project
from provrun import (
    AgentSpec,
    CodeManifest,
    CodeSource,
    ContainerRuntime,
    ExecutionHandle,
    LocalUvRuntime,
    RunFile,
    RunSettings,
    SqliteExecutionStore,
    run_file_sync,
)
from provui import AppConfig, PasswordFileAuthProvider, create_app
from provui.app import _build_job_supervisor
from provui.auth import UserRecord, hash_password, save_users_file
from provui.broker import ActionRequest, AllowAllBroker, Grant
from provui.errors import ConfigError, ProvuiError
from provui.identity import Principal
from provui.jobs import JobSupervisor, _append_done_if_missing
from provui.noun_api import _compatibility_basis
from provui.web_guard import verify_web_route_coverage
from provui.worker import _artifact_rel_paths, _assert_run_file_confined, _finish_execution

SECRET = "pr7-provui-cleanup-test-secret-0123456789"


def _seed_workspace(tmp_path: Path) -> dict[str, Any]:
    """Create a rooted provcat catalog, SQLite stores, and users file for PR 7 tests."""
    store_root = tmp_path / "store"
    store_root.mkdir()
    cache_root = tmp_path / "cache"
    cache_root.mkdir()
    runs_root = tmp_path / "runs"
    runs_root.mkdir()
    cfg_path = tmp_path / "provcat.yaml"
    cfg_path.write_text(
        yaml.safe_dump(
            {
                "stores": {"local": {"driver": "file", "root": str(store_root), "versioned": True}},
                "schemes": {
                    "data": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "local:///data/{org}/{domain}/{env}/{path}",
                    },
                    "model": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "local:///models/{org}/{domain}/{env}/{path}",
                    },
                    "agent": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "local:///agents/{org}/{domain}/{env}/{path}",
                    },
                    "profile": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "local:///profiles/{org}/{domain}/{env}/{path}",
                    },
                    "project": {
                        "parts": ["org", "domain", "env", "name"],
                        "rest": "path",
                        "target": "local:///projects/{org}/{domain}/{env}/{name}/{path}",
                    },
                    "app": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "local:///apps/{org}/{domain}/{env}/{path}",
                    },
                    "experiment": {
                        "parts": ["org", "domain", "env", "project", "name"],
                        "rest": "path",
                        "target": "local:///experiments/{org}/{domain}/{env}/{project}/{name}/{path}",
                    },
                    "run": {
                        "parts": ["org", "domain", "env", "project", "experiment", "run_id"],
                        "rest": "path",
                        "target": "local:///runs/{org}/{domain}/{env}/{project}/{experiment}/{run_id}/{path}",
                    },
                    "skill": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "local:///skills/{org}/{domain}/{env}/{path}",
                    },
                    "prompt": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "local:///prompts/{org}/{domain}/{env}/{path}",
                    },
                    "mcp": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "local:///mcps/{org}/{domain}/{env}/{path}",
                    },
                },
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    users_file = tmp_path / "users.yaml"
    save_users_file(
        users_file,
        {
            "alice": UserRecord(
                principal=Principal(
                    id="alice",
                    actor="alice@acme.example",
                    display_name="Alice",
                    org="acme",
                    roles=("researcher", "systems", "compliance"),
                ),
                password_hash=hash_password("secret-pass"),
            )
        },
    )
    ev_db = tmp_path / "evidence.db"
    ev_store = SqliteStore(ev_db, create=True)
    exec_db = tmp_path / "executions.db"
    source = YamlConfig(cfg_path, writable=True)
    cat = Catalog.open(source, cache_root=cache_root)
    write_experiment(
        cat,
        "experiment://acme/risk/dev/default/default",
        Experiment(kind="agent-eval", description="default test experiment", project="project://acme/risk/dev/default"),
        message="seed default experiment",
    )
    return {
        "tmp_path": tmp_path,
        "store_root": store_root,
        "cache_root": cache_root,
        "runs_root": runs_root,
        "cfg_path": cfg_path,
        "users_file": users_file,
        "ev_db": ev_db,
        "ev_store": ev_store,
        "exec_db": exec_db,
        "source": source,
        "cat": cat,
    }


def _login(client: TestClient) -> None:
    """Authenticate test client as alice."""
    res = client.post("/auth/login", json={"username": "alice", "password": "secret-pass"})
    assert res.status_code == 200, res.text


class _SelectiveDenyBroker(AllowAllBroker):
    """Broker denying specific (action, resource) pairs."""

    def __init__(self, denied: set[tuple[str, str]]) -> None:
        """Store denied (action, resource) pairs."""
        super().__init__()
        self._denied = denied

    def decide_action(self, request: ActionRequest) -> Grant:
        """Deny matching (action, resource) requests and grant everything else."""
        if (request.action, request.resource) in self._denied:
            return Grant(
                id="deny-pr7",
                uri=request.resource,
                mode=request.action,
                decision="deny",
                reason=f"denied {request.action} on {request.resource}",
                expires_at=None,
                policy="pr7-test",
            )
        return super().decide_action(request)


def test_app_config_orchestrator_and_supervisor_factory(tmp_path: Path) -> None:
    """AppConfig validates PROVUI_ORCHESTRATOR (rejecting unsupported drivers) and supports custom factory."""
    env = {
        "PROVUI_SESSION_SECRET": SECRET,
        "PROVUI_USERS_FILE": str(tmp_path / "users.yaml"),
        "PROVUI_EXECUTIONS_DB": str(tmp_path / "exec.db"),
        "PROVUI_ORCHESTRATOR": "local_process",
    }
    cfg = AppConfig.from_env(env)
    assert cfg.orchestrator == "local_process"
    sup_proc = _build_job_supervisor(cfg)
    assert sup_proc is not None

    # Custom orchestrator_factory hook
    captured: list[str] = []

    def _factory(store: Any, work_dir: Path, secrets_mgr: Any) -> Any:
        """Record factory invocation and return a minimal dummy orchestrator."""
        captured.append(str(work_dir))
        return SimpleNamespace(submit=lambda *a, **k: None)

    sup_custom = _build_job_supervisor(cfg, orchestrator_factory=_factory)
    assert sup_custom is not None and len(captured) == 1

    # Unsupported PROVUI_ORCHESTRATOR (including local_docker which lacks launch_claimed) rejected at env load
    with pytest.raises(ConfigError, match="PROVUI_ORCHESTRATOR"):
        AppConfig.from_env({**env, "PROVUI_ORCHESTRATOR": "local_docker"})
    with pytest.raises(ConfigError, match="PROVUI_ORCHESTRATOR"):
        AppConfig.from_env({**env, "PROVUI_ORCHESTRATOR": "kubernetes"})

    bad_cfg = AppConfig(
        users_file=tmp_path / "users.yaml",
        session_secret=SECRET,
        executions_db=tmp_path / "exec2.db",
        orchestrator="bogus",
    )
    with pytest.raises(ConfigError, match="unsupported orchestrator"):
        _build_job_supervisor(bad_cfg)


def test_web_guard_detects_non_root_fallback(monkeypatch: pytest.MonkeyPatch) -> None:
    """verify_web_route_coverage fails when a non-root SPA prefix falls through to dashboard.read."""
    import provui.web_guard as wg

    monkeypatch.setattr(wg, "DECLARED_SPA_PREFIXES", (*wg.DECLARED_SPA_PREFIXES, "unmapped-pr7-prefix"))
    with pytest.raises(ConfigError, match="dashboard.read"):
        verify_web_route_coverage()


def test_noun_api_compatibility_basis_project_labels() -> None:
    """_compatibility_basis distinguishes project-scoped compatibility alongside legacy app labels."""
    exps_proj_type = [
        {"project": "project://acme/r/d/p1", "app": None, "type": "qa"},
        {"project": "project://acme/r/d/p1", "app": None, "type": "qa"},
    ]
    assert _compatibility_basis(exps_proj_type) == "same_project_and_type"
    exps_proj_only = [
        {"project": "project://acme/r/d/p1", "app": None, "type": "a"},
        {"project": "project://acme/r/d/p1", "app": None, "type": "b"},
    ]
    assert _compatibility_basis(exps_proj_only) == "same_project"
    exps_app_type = [
        {"app": "app://acme/r/d/p1/web", "type": "qa"},
        {"app": "app://acme/r/d/p1/web", "type": "qa"},
    ]
    assert _compatibility_basis(exps_app_type) == "same_app_and_type"
    exps_app_only = [
        {"app": "app://acme/r/d/p1/web", "type": "a"},
        {"app": "app://acme/r/d/p1/web", "type": "b"},
    ]
    assert _compatibility_basis(exps_app_only) == "same_app"


def test_evidence_api_symlink_tampering_returns_403(tmp_path: Path) -> None:
    """Symlinked local output or evidence files return HTTP 403 instead of falling back to pinned_bundle."""
    ws = _seed_workspace(tmp_path)
    out = run_file_sync(
        RunFile(
            settings=RunSettings(org="acme", domain="risk", env="dev", actor="alice@acme.example", bundle_scheme="run"),
            agent=AgentSpec(
                name="sym-agent",
                backend="litellm",
                model="openai/gpt-4o-mini",
                prompt="hi",
                settings={"mock_response": "hello"},
            ),
        ),
        catalog=ws["cat"],
        store=ws["ev_store"],
        runs_root=ws["runs_root"],
    )
    app = create_app(
        auth_provider=PasswordFileAuthProvider(ws["users_file"], SECRET),
        broker=AllowAllBroker(),
        catalog_source=ws["source"],
        catalog_cache=ws["cache_root"],
        evidence_store=ws["ev_store"],
    )
    app.state.runs_root = ws["runs_root"]
    client = TestClient(app)
    _login(client)

    secret_file = tmp_path / "secret.txt"
    secret_file.write_text("TOP SECRET", encoding="utf-8")
    resp_path = out.folder / "output" / "response.txt"
    resp_path.unlink()
    resp_path.symlink_to(secret_file)

    r_out = client.get(f"/api/v1/evidence/runs/{out.run_id}/outputs/response.txt")
    assert r_out.status_code == 403
    assert "symlink" in r_out.json()["detail"].lower()

    events_path = out.folder / "evidence" / "events.jsonl"
    events_path.unlink()
    events_path.symlink_to(secret_file)
    r_rep = client.get(f"/api/v1/evidence/runs/{out.run_id}/replay")
    assert r_rep.status_code == 403
    assert "symlink" in r_rep.json()["detail"].lower()

    # Symlinked output/ dir, evidence/ dir, and top-level run folder all return 403 too.
    import shutil

    from provui.evidence_api import _has_symlinked_local_evidence, _has_symlinked_local_output

    ext_dir = tmp_path / "ext_dir"
    ext_dir.mkdir()
    shutil.rmtree(out.folder / "output")
    (out.folder / "output").symlink_to(ext_dir)
    assert _has_symlinked_local_output(ws["ev_store"], out.run_id, "response.txt", runs_root=ws["runs_root"])
    shutil.rmtree(out.folder / "evidence")
    (out.folder / "evidence").symlink_to(ext_dir)
    assert _has_symlinked_local_evidence(ws["ev_store"], out.run_id, runs_root=ws["runs_root"])
    (out.folder / "output").unlink()
    (out.folder / "evidence").unlink()
    for p in list(out.folder.rglob("*"))[::-1]:
        if p.is_file() or p.is_symlink():
            p.chmod(0o600)
            p.unlink()
        elif p.is_dir():
            p.chmod(0o700)
            p.rmdir()
    out.folder.rmdir()
    out.folder.symlink_to(ext_dir)
    assert _has_symlinked_local_output(ws["ev_store"], out.run_id, "response.txt", runs_root=ws["runs_root"])
    assert _has_symlinked_local_evidence(ws["ev_store"], out.run_id, runs_root=ws["runs_root"])


def test_catalog_api_pr7_hardening(tmp_path: Path) -> None:
    """Cover project oracle fix, legacy app:// rejection on list_project_apps, profile_pin check, and dir guards."""
    ws = _seed_workspace(tmp_path)
    proj_uri = "project://acme/risk/dev/p1"
    write_project(ws["source"], proj_uri, ProjectManifest(kind="agent", description="p1"))
    # Seed a model folder WITHOUT model.yaml, a model.yaml/ directory, and same for agent + bare-root profile
    fs = ws["cat"].fs(register=False)
    fs.pipe_file("model://acme/risk/dev/openai/emptydir/other.txt", b"x")
    fs.pipe_file("model://acme/risk/dev/openai/dirmanifest/model.yaml/nested.txt", b"x")
    fs.pipe_file("agent://acme/risk/dev/emptydir/other.txt", b"x")
    fs.pipe_file("agent://acme/risk/dev/dirmanifest/agent.yaml/nested.txt", b"x")
    fs.pipe_file(
        "profile://acme/risk/dev/rootparent/profile.yaml",
        yaml.safe_dump({"inheritance": {"parent": "profile://"}, "metadata": {"name": "rp"}}).encode("utf-8"),
    )

    broker = _SelectiveDenyBroker(
        {
            ("catalog.read", "project://acme/risk/dev/missing-secret"),
            ("catalog.read", "profile://acme/risk/dev/denied-file/profile.yaml"),
        }
    )
    app = create_app(
        auth_provider=PasswordFileAuthProvider(ws["users_file"], SECRET),
        broker=broker,
        catalog_source=ws["source"],
        catalog_cache=ws["cache_root"],
        evidence_store=ws["ev_store"],
    )
    client = TestClient(app)
    _login(client)

    # 1. Legacy app:// alias on missing denied project returns 403 (no 403-vs-404 oracle)
    r_oracle = client.get("/api/v1/projects/show", params={"uri": "app://acme/risk/dev/missing-secret"})
    assert r_oracle.status_code == 403

    # 2. list_project_apps rejects legacy app:// project_uri
    r_apps = client.get("/api/v1/projects/apps", params={"project_uri": "app://acme/risk/dev/p1"})
    assert r_apps.status_code == 400
    assert "project://" in r_apps.json()["detail"]

    # 3. upsert_project_app requires profile_uri when profile_pin is provided (for authorized pin)
    r_pin_only = client.post(
        "/api/v1/projects/apps",
        json={
            "app_uri": "app://acme/risk/dev/p1/web",
            "name": "Web",
            "profile_pin": "profile://acme/risk/dev/rootparent?at=commit:abc123",
        },
    )
    assert r_pin_only.status_code == 400
    assert "profile_uri" in r_pin_only.json()["detail"]

    # 4. upsert_project_app checks catalog.read on profile.yaml too
    r_prof_file_deny = client.post(
        "/api/v1/projects/apps",
        json={
            "app_uri": "app://acme/risk/dev/p1/web",
            "name": "Web",
            "profile_uri": "profile://acme/risk/dev/denied-file",
        },
    )
    assert r_prof_file_deny.status_code == 403

    # 5. show_model / show_agent_manifest return 404 when folder lacks manifest file or manifest path is a directory
    r_m_dir = client.get("/api/v1/models/show", params={"uri": "model://acme/risk/dev/openai/emptydir"})
    assert r_m_dir.status_code == 404
    r_m_isdir = client.get("/api/v1/models/show", params={"uri": "model://acme/risk/dev/openai/dirmanifest"})
    assert r_m_isdir.status_code == 404
    r_a_dir = client.get("/api/v1/agents/manifests/show", params={"uri": "agent://acme/risk/dev/emptydir"})
    assert r_a_dir.status_code == 404
    r_a_isdir = client.get("/api/v1/agents/manifests/show", params={"uri": "agent://acme/risk/dev/dirmanifest"})
    assert r_a_isdir.status_code == 404

    # 6. list_profiles skips bare scheme-root parent_uri ("profile://") cleanly
    r_profs = client.get("/api/v1/profiles")
    assert r_profs.status_code == 200


def test_jobs_api_and_eval_api_pr7_validation_and_sse_keepalive(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Cover embedded mock_response, judge tools, sweep TypeError/blank skills, and SSE keepalive."""
    import provui.eval_api as eval_mod
    import provui.jobs_api as jobs_api_mod

    ws = _seed_workspace(tmp_path)
    out = run_file_sync(
        RunFile(
            settings=RunSettings(org="acme", domain="risk", env="dev", actor="alice@acme.example"),
            agent=AgentSpec(
                name="a1",
                backend="litellm",
                model="openai/gpt-4o-mini",
                prompt="hi",
                settings={"mock_response": "ok"},
            ),
        ),
        catalog=ws["cat"],
        store=ws["ev_store"],
        runs_root=ws["runs_root"],
    )
    sup = JobSupervisor(
        SqliteExecutionStore(ws["exec_db"]),
        work_dir=tmp_path / "work",
        catalog_config=str(ws["cfg_path"]),
        catalog_cache=ws["cache_root"],
        evidence_db=ws["ev_db"],
        runs_root=ws["runs_root"],
    )
    monkeypatch.setattr(sup, "dispatch", lambda: None)
    app = create_app(
        auth_provider=PasswordFileAuthProvider(ws["users_file"], SECRET),
        broker=AllowAllBroker(),
        catalog_source=ws["source"],
        catalog_cache=ws["cache_root"],
        evidence_store=ws["ev_store"],
        job_supervisor=sup,
    )
    app.state.runs_root = ws["runs_root"]
    client = TestClient(app)
    _login(client)

    # 1. Embedded mock_response with non-litellm backend or tools/mcp/provcat_ro rejected with 400
    r_mock_wf = client.post(
        "/api/v1/runs",
        json={
            "run": {"org": "acme", "domain": "risk", "env": "dev"},
            "agent": {
                "name": "a1",
                "backend": "workflow",
                "model": "workflow:x",
                "prompt": "hi",
                "settings": {"mock_response": "bad"},
            },
            "dry_run": True,
        },
    )
    assert r_mock_wf.status_code == 400
    assert "mock_response" in r_mock_wf.json()["detail"]

    r_mock_tools = client.post(
        "/api/v1/runs",
        json={
            "run": {"org": "acme", "domain": "risk", "env": "dev"},
            "agent": {
                "name": "a1",
                "backend": "litellm",
                "model": "openai/gpt-4o-mini",
                "prompt": "hi",
                "tools": ["calc"],
                "settings": {"mock_response": "bad"},
            },
            "dry_run": True,
        },
    )
    assert r_mock_tools.status_code == 400

    # 2. Sweep rejects blank setup.skills and catches TypeError
    r_blank_sk = client.post(
        "/api/v1/evals/sweeps",
        json={
            "sweep": {
                "run": {"org": "acme", "domain": "risk", "env": "dev"},
                "setups": [{"name": "s1", "backend": "litellm", "model": "openai/gpt-4o-mini", "skills": ["   "]}],
                "questions": [{"id": "q1", "prompt": "hi"}],
            }
        },
    )
    assert r_blank_sk.status_code == 400

    monkeypatch.setattr(
        eval_mod, "SweepSpec", SimpleNamespace(from_dict=lambda *_a, **_k: (_ for _ in ()).throw(TypeError("bad type")))
    )
    r_type = client.post(
        "/api/v1/evals/sweeps",
        json={"sweep": {"run": {"org": "acme", "domain": "risk", "env": "dev"}}},
    )
    assert r_type.status_code == 400
    monkeypatch.undo()

    # Sweep with valid skill URI and transitive confinement ProvuiError in enqueue_sweep -> 403
    ws["cat"].fs(register=False).pipe_file("skill://acme/risk/dev/s1/SKILL.md", b"# Skill\n")
    monkeypatch.setattr(
        eval_mod,
        "_expand_agent_manifest_uris",
        lambda *_a, **_k: (_ for _ in ()).throw(ProvuiError("unrooted transitive agent")),
    )
    r_sw_trans = client.post(
        "/api/v1/evals/sweeps",
        json={
            "sweep": {
                "run": {"org": "acme", "domain": "risk", "env": "dev"},
                "setups": [
                    {
                        "name": "s1",
                        "agent": "agent://acme/risk/dev/a1",
                        "skills": ["skill://acme/risk/dev/s1"],
                    }
                ],
                "questions": [{"id": "q1", "prompt": "hi"}],
            }
        },
    )
    assert r_sw_trans.status_code == 403
    monkeypatch.undo()

    # 3. Judge rejects tools with non-agentic mode, litellm backend, or mock_response
    r_j_non_agentic = client.post(
        "/api/v1/evals/judges",
        json={
            "run_ids": [out.run_id],
            "metric_name": "acc",
            "mode": "llm",
            "rubric": "check",
            "model": "openai/gpt-4o-mini",
            "tools": ["calc"],
        },
    )
    assert r_j_non_agentic.status_code == 400
    r_j_litellm_tools = client.post(
        "/api/v1/evals/judges",
        json={
            "run_ids": [out.run_id],
            "metric_name": "acc",
            "mode": "agentic",
            "rubric": "check",
            "model": "openai/gpt-4o-mini",
            "backend": "litellm",
            "tools": ["calc"],
        },
    )
    assert r_j_litellm_tools.status_code == 400
    r_j_mock_tools = client.post(
        "/api/v1/evals/judges",
        json={
            "run_ids": [out.run_id],
            "metric_name": "acc",
            "mode": "agentic",
            "rubric": "check",
            "model": "openai/gpt-4o-mini",
            "backend": "pydantic-ai",
            "tools": ["calc"],
            "mock_response": '{"score": 1.0, "rationale": "ok"}',
        },
    )
    assert r_j_mock_tools.status_code == 400

    # 4. SSE keepalive emits comment when stream is idle before terminal done
    stream_file = tmp_path / "work" / "keepalive.ndjson"
    stream_file.parent.mkdir(parents=True, exist_ok=True)
    stream_file.write_text("", encoding="utf-8")
    exec_store = SqliteExecutionStore(ws["exec_db"])
    rec = exec_store.upsert(
        ExecutionHandle(
            execution_id="exec-keepalive-1",
            kind="run",
            orchestrator_name="local_process",
            topology="local",
            status="running",
            requested_by="alice@acme.example",
            event_log_path=str(stream_file),
        )
    )
    monkeypatch.setattr(jobs_api_mod, "_SSE_KEEPALIVE_INTERVAL_S", 0.05)

    async def _collect_keepalive() -> list[str]:
        """Collect frames from _tail_execution_sse until keepalive and terminal done arrive."""
        frames: list[str] = []

        async def _finish_soon() -> None:
            """Append a done frame shortly after one keepalive interval."""
            await asyncio.sleep(0.12)
            stream_file.write_text(json.dumps({"n": 1, "type": "done", "status": "completed"}) + "\n", encoding="utf-8")
            exec_store.transition_status(rec.execution_id, "completed", exit_code=0)

        async def _is_disc() -> bool:
            """Return False so the SSE stream continues until terminal done."""
            return False

        fake_req = SimpleNamespace(is_disconnected=_is_disc)
        writer = asyncio.create_task(_finish_soon())
        try:
            async for chunk in jobs_api_mod._tail_execution_sse(
                fake_req,
                sup,
                rec.execution_id,
                after=0,
                level="usage",  # type: ignore[arg-type]
            ):
                frames.append(chunk)
        finally:
            await writer
        return frames

    chunks = asyncio.run(_collect_keepalive())
    assert any(c.startswith(": keepalive") for c in chunks)
    assert any('"type": "done"' in c for c in chunks)


def test_worker_and_jobs_pr7_helpers(tmp_path: Path) -> None:
    """Cover _artifact_rel_paths, cosign confinement, ELOOP handling, allowlist, and cancel/terminate."""
    from provrun import write_code_pkg

    # 1. _artifact_rel_paths strips query/fragment and rejects traversal/control/backslashes
    fake_outcome = SimpleNamespace(
        run_id="r1",
        folder=tmp_path / "run_out",
        artifacts=[
            SimpleNamespace(path=None, uri="run://acme/r/d/p/e/r1/output/report.txt?v=1#top"),
            SimpleNamespace(path=None, uri="run://acme/r/d/p/e/r1/output/a\\b"),
            SimpleNamespace(path=None, uri="run://acme/r/d/p/e/r1/output/../escape"),
            SimpleNamespace(path=None, uri="run://acme/r/d/p/e/r1/output/bad\x00name"),
            SimpleNamespace(path=None, uri="run://acme/r/d/p/e/r1/output/"),
        ],
    )
    assert _artifact_rel_paths(fake_outcome) == ["report.txt"]

    # 2. _assert_run_file_confined skips source.repo confinement for non-mounted_source (cosign) containers
    ws = _seed_workspace(tmp_path)
    cfg = yaml.safe_load(ws["cfg_path"].read_text(encoding="utf-8"))
    cfg["stores"]["unrooted"] = {"driver": "file"}
    cfg["schemes"]["code+pkg"] = {
        "parts": ["org", "domain", "env", "name"],
        "rest": "path",
        "target": "local:///code/{org}/{domain}/{env}/{name}/{path}",
    }
    cfg["schemes"]["code"] = {
        "parts": ["org", "name"],
        "rest": "path",
        "target": "unrooted:///tmp/unconfined/{org}/{name}/{path}",
    }
    ws["cfg_path"].write_text(yaml.safe_dump(cfg, sort_keys=False), encoding="utf-8")
    cat = Catalog.open(YamlConfig(ws["cfg_path"], writable=True), cache_root=ws["cache_root"])
    cosign_manifest = CodeManifest(
        kind="workflow",
        name="signed-wf",
        source=CodeSource(repo="code://acme/not-mounted", commit="a" * 40),
        container=ContainerRuntime(
            image="ghcr.io/acme/wf@sha256:" + "a" * 64,
            entrypoint=("python", "-m", "wf"),
            attestation="cosign",
        ),
    )
    write_code_pkg(cat, "code+pkg://acme/risk/dev/signed-wf", cosign_manifest, message="seed cosign")
    rf_cosign = RunFile(
        settings=RunSettings(org="acme", domain="risk", env="dev", actor="alice@acme.example"),
        agent=AgentSpec(
            name="wf-agent",
            backend="workflow",
            model="workflow:signed-wf",
            prompt="hi",
            settings={"code_pkg": "code+pkg://acme/risk/dev/signed-wf"},
        ),
    )
    _assert_run_file_confined(cat, rf_cosign, runtime="single_container", mode="strict")

    # MF-2 (R1): Dual local_uv + cosign container MUST confine source.repo when local_uv is selected!
    dual_manifest = CodeManifest(
        kind="workflow",
        name="dual-wf",
        source=CodeSource(repo="code://acme/unconfined", commit="c" * 40),
        local_uv=LocalUvRuntime(python=">=3.11", entrypoint=("python", "-m", "wf"), sandbox="bwrap"),
        container=ContainerRuntime(
            image="ghcr.io/acme/wf@sha256:" + "c" * 64,
            entrypoint=("python", "-m", "wf"),
            attestation="cosign",
        ),
    )
    write_code_pkg(cat, "code+pkg://acme/risk/dev/dual-wf", dual_manifest, message="seed dual")
    rf_dual = RunFile(
        settings=RunSettings(org="acme", domain="risk", env="dev", actor="alice@acme.example"),
        agent=AgentSpec(
            name="wf-agent",
            backend="workflow",
            model="workflow:dual-wf",
            prompt="hi",
            settings={"code_pkg": "code+pkg://acme/risk/dev/dual-wf"},
        ),
    )
    # Lenient default or explicit bwrap selects local_uv -> refuses unconfined source.repo
    with pytest.raises(ProvuiError):
        _assert_run_file_confined(cat, rf_dual)
    with pytest.raises(ProvuiError):
        _assert_run_file_confined(cat, rf_dual, runtime="bwrap", mode="strict")
    # Explicit single_container selects cosign container -> skips source.repo confinement
    _assert_run_file_confined(cat, rf_dual, runtime="single_container", mode="strict")
    # Invalid runtime selection falls back conservatively to confining source.repo
    with pytest.raises(ProvuiError):
        _assert_run_file_confined(cat, rf_cosign, runtime="bwrap", mode="strict")

    mounted_manifest = CodeManifest(
        kind="workflow",
        name="mounted-wf",
        source=CodeSource(repo="code://acme/unconfined", commit="b" * 40),
        container=ContainerRuntime(
            image="ghcr.io/acme/wf@sha256:" + "b" * 64,
            entrypoint=("python", "-m", "wf"),
            attestation="mounted_source",
        ),
    )
    write_code_pkg(cat, "code+pkg://acme/risk/dev/mounted-wf", mounted_manifest, message="seed mounted")
    rf_mounted = RunFile(
        settings=RunSettings(org="acme", domain="risk", env="dev", actor="alice@acme.example"),
        agent=AgentSpec(
            name="wf-agent",
            backend="workflow",
            model="workflow:mounted-wf",
            prompt="hi",
            settings={"code_pkg": "code+pkg://acme/risk/dev/mounted-wf"},
        ),
    )
    with pytest.raises(ProvuiError):
        _assert_run_file_confined(cat, rf_mounted)

    # 3. _append_done_if_missing handles symlink loop AND non-symlink OSError (e.g. directory) without raising
    loop_a = tmp_path / "loop_a"
    loop_b = tmp_path / "loop_b"
    loop_a.symlink_to(loop_b)
    loop_b.symlink_to(loop_a)
    _append_done_if_missing(loop_a, status="failed", exit_code=1)
    dir_as_stream = tmp_path / "dir_as_stream"
    dir_as_stream.mkdir()
    _append_done_if_missing(dir_as_stream, status="failed", exit_code=1)

    # 4. _worker_runtime_config excludes storage creds for tour/mlflow_copy and includes lakefs/etcd
    multi_cfg = tmp_path / "multi.yaml"
    multi_cfg.write_text(
        yaml.safe_dump(
            {
                "stores": {
                    "lf": {"driver": "lakefs", "endpoint_url": "http://127.0.0.1:8001"},
                }
            }
        ),
        encoding="utf-8",
    )
    exec_store = SqliteExecutionStore(ws["exec_db"])
    sup_multi = JobSupervisor(
        exec_store,
        work_dir=tmp_path / "sup_multi",
        catalog_config=str(multi_cfg),
        catalog_cache=ws["cache_root"],
        evidence_db=ws["ev_db"],
        runs_root=ws["runs_root"],
    )
    allowed_multi = set(sup_multi._storage_env_allowlist())
    assert "LAKEFS_ACCESS_KEY_ID" in allowed_multi
    tour_handle = SimpleNamespace(kind="tour", metadata={"org": "acme"})
    assert "LAKEFS_ACCESS_KEY_ID" not in sup_multi._worker_runtime_config(tour_handle).env_allowlist  # type: ignore[arg-type]
    mlflow_handle = SimpleNamespace(kind="mlflow_copy", metadata={"org": "acme"})
    assert "LAKEFS_ACCESS_KEY_ID" not in sup_multi._worker_runtime_config(mlflow_handle).env_allowlist  # type: ignore[arg-type]
    sup_etcd = JobSupervisor(
        exec_store,
        work_dir=tmp_path / "sup_etcd",
        catalog_config="etcd://127.0.0.1:2379/provcat",
        catalog_cache=ws["cache_root"],
        evidence_db=ws["ev_db"],
        runs_root=ws["runs_root"],
    )
    assert "PROVCAT_ETCD_USERNAME" in sup_etcd._storage_env_allowlist()

    # 5. _finish_execution commits terminal status via ExecutionReporter then writes done frame
    from provrun import SqliteExecutionReporter

    stream_p = tmp_path / "finish.ndjson"
    rec = exec_store.upsert(
        ExecutionHandle(
            execution_id="exec-finish-1",
            kind="run",
            orchestrator_name="local_process",
            topology="local",
            status="running",
            requested_by="alice",
            event_log_path=str(stream_p),
        )
    )
    _finish_execution(
        SqliteExecutionReporter(exec_store, event_log_path=stream_p),
        rec.execution_id,
        stream_path=stream_p,
        status="completed",
        exit_code=0,
        run_ids=("r-1",),
    )
    lines = [json.loads(ln) for ln in stream_p.read_text(encoding="utf-8").splitlines() if ln.strip()]
    assert lines and lines[-1]["type"] == "done" and lines[-1]["run_id"] == "r-1"
    assert exec_store.get(rec.execution_id).status == "completed"  # type: ignore[union-attr]

    # 6. _terminate_proc handles custom handle & dead pid, and cancel_execution releases queued leases
    terminated: list[bool] = []
    sup_multi._terminate_proc(SimpleNamespace(terminate=lambda: terminated.append(True)))
    assert terminated == [True]
    sup_multi._terminate_proc(SimpleNamespace(terminate=lambda: (_ for _ in ()).throw(RuntimeError("gone"))))
    released: list[str] = []
    sup_multi.orchestrator = SimpleNamespace(release_leases=lambda eid: released.append(eid))  # type: ignore[assignment]
    q_stream = tmp_path / "sup_multi" / "queued.ndjson"
    q_stream.parent.mkdir(parents=True, exist_ok=True)
    q_stream.write_text("", encoding="utf-8")
    q_rec = exec_store.upsert(
        ExecutionHandle(
            execution_id="exec-queued-1",
            kind="run",
            orchestrator_name="local_process",
            topology="local",
            status="queued",
            requested_by="alice",
            event_log_path=str(q_stream),
            metadata={"source": "provui"},
        )
    )
    cancelled = asyncio.run(sup_multi.cancel_execution(q_rec.execution_id))
    assert cancelled.status == "cancelled"
    assert released == [q_rec.execution_id]
    q_lines = [json.loads(ln) for ln in q_stream.read_text(encoding="utf-8").splitlines() if ln.strip()]
    assert q_lines and q_lines[-1]["type"] == "done" and q_lines[-1]["status"] == "cancelled"

    # 7. reconcile_executions enriches completed reconciled done frame with output artifacts
    out_rec = run_file_sync(
        RunFile(
            settings=RunSettings(org="acme", domain="risk", env="dev", actor="alice@acme.example"),
            agent=AgentSpec(
                name="rec-agent",
                backend="litellm",
                model="openai/gpt-4o-mini",
                prompt="hi",
                settings={"mock_response": "reconciled output"},
            ),
        ),
        catalog=ws["cat"],
        store=ws["ev_store"],
        runs_root=ws["runs_root"],
    )
    rec_stream = tmp_path / "sup_multi" / "reconciled.ndjson"
    rec_stream.write_text("", encoding="utf-8")
    rec_handle = exec_store.upsert(
        ExecutionHandle(
            execution_id="exec-reconcile-art",
            kind="run",
            orchestrator_name="local_process",
            topology="local",
            status="completed",
            run_ids=(out_rec.run_id,),
            requested_by="alice",
            event_log_path=str(rec_stream),
            metadata={"source": "provui"},
        )
    )

    async def _fake_reconcile(**_k: Any) -> list[ExecutionHandle]:
        """Return the synthetic reconciled handle asynchronously."""
        return [rec_handle]

    sup_multi.orchestrator = SimpleNamespace(name="local_process", reconcile=_fake_reconcile)  # type: ignore[assignment]
    sup_multi.reconcile()
    r_lines = [json.loads(ln) for ln in rec_stream.read_text(encoding="utf-8").splitlines() if ln.strip()]
    assert r_lines and r_lines[-1]["type"] == "done" and "response.txt" in (r_lines[-1].get("artifacts") or [])

    # 8. MF-3 (R1): demo._rmtree_readonly unlinks a top-level symlink without chmodding external targets
    from provui.demo import _rmtree_readonly

    ext_target = tmp_path / "ext_runs_target"
    ext_target.mkdir()
    ext_file = ext_target / "readonly.txt"
    ext_file.write_text("keep mode", encoding="utf-8")
    ext_file.chmod(0o444)
    link_runs = tmp_path / "runs_symlink"
    link_runs.symlink_to(ext_target)
    _rmtree_readonly(link_runs)
    assert not link_runs.exists() and not link_runs.is_symlink()
    assert ext_target.is_dir()
    assert (ext_file.stat().st_mode & 0o777) == 0o444
    ext_file.chmod(0o600)


def test_worker_tools_dir_loading_for_run_and_sweep(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Cover tools_dir -> ToolRegistry wiring in _execute_run_job and _execute_sweep_job."""
    import argparse

    import provui.worker as worker_mod

    ws = _seed_workspace(tmp_path)
    exec_store = SqliteExecutionStore(ws["exec_db"])
    tools_dir = tmp_path / "custom_tools"
    tools_dir.mkdir()

    # 1. _execute_run_job wires PydanticAIBackend(registry=ToolRegistry([tools_dir]))
    run_stream = tmp_path / "run_tools.ndjson"
    run_spec = tmp_path / "run_tools_spec.json"
    run_spec.write_text(
        json.dumps(
            {
                "run_file": {
                    "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice@acme.example"},
                    "agent": {
                        "name": "tool-agent",
                        "backend": "pydantic-ai",
                        "model": "openai/gpt-4o-mini",
                        "prompt": "hi",
                    },
                },
                "tools_dir": str(tools_dir),
                "dry_run": True,
            }
        ),
        encoding="utf-8",
    )
    run_handle = exec_store.upsert(
        ExecutionHandle(
            execution_id="exec-run-tools-1",
            kind="run",
            orchestrator_name="local_process",
            topology="local",
            status="running",
            requested_by="alice@acme.example",
            event_log_path=str(run_stream),
        )
    )
    seen_backends: list[Any] = []

    class _FakeLive:
        """Minimal async LiveRun stand-in so _execute_run_job tests tools_dir wiring offline."""

        feed = SimpleNamespace(run_id="run-tools-1")

        def cancel(self) -> None:
            """No-op cancel hook."""

        async def follow(self) -> Any:
            """Yield nothing."""
            if False:
                yield {}

        async def result(self) -> Any:
            """Return a completed RunOutcome stub."""
            return SimpleNamespace(
                run_id="run-tools-1",
                status="completed",
                bundle=SimpleNamespace(uri="run://acme/r/d/p/e/run-tools-1", pinned=None),
                error=None,
                artifacts=(),
                folder=tmp_path,
            )

    def _capture_start(rf: Any, **kwargs: Any) -> Any:
        """Capture backend passed to start_run and return a completed stub."""
        seen_backends.append(kwargs.get("backend"))
        return _FakeLive()

    monkeypatch.setattr(worker_mod, "start_run", _capture_start)
    run_args = argparse.Namespace(
        execution_id=run_handle.execution_id,
        executions_db=str(ws["exec_db"]),
        evidence_db=str(ws["ev_db"]),
        runs_root=str(ws["runs_root"]),
        catalog_config=str(ws["cfg_path"]),
        catalog_cache=str(ws["cache_root"]),
        node_cache=None,
        spec_file=str(run_spec),
        stream_file=str(run_stream),
        allow_loopback_mcp=False,
    )
    rc_run = asyncio.run(worker_mod._execute_run_job(run_args))
    assert rc_run == 0
    assert seen_backends and seen_backends[0] is not None

    # 2. _execute_sweep_job wires tool_registry=ToolRegistry([tools_dir])
    sw_stream = tmp_path / "sw_tools.ndjson"
    sw_spec = tmp_path / "sw_tools_spec.json"
    sw_spec.write_text(
        json.dumps(
            {
                "sweep": {
                    "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice@acme.example"},
                    "setups": [{"name": "s1", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
                    "questions": [{"id": "q1", "prompt": "hi", "mock_response": "ok"}],
                },
                "tools_dir": str(tools_dir),
            }
        ),
        encoding="utf-8",
    )
    sw_handle = exec_store.upsert(
        ExecutionHandle(
            execution_id="exec-sw-tools-1",
            kind="sweep",
            orchestrator_name="local_process",
            topology="local",
            status="running",
            requested_by="alice@acme.example",
            event_log_path=str(sw_stream),
        )
    )
    seen_registries: list[Any] = []
    orig_sweep = worker_mod.run_sweep

    async def _capture_sweep(spec: Any, **kwargs: Any) -> Any:
        """Capture tool_registry passed to run_sweep and delegate."""
        seen_registries.append(kwargs.get("tool_registry"))
        return await orig_sweep(spec, **kwargs)

    monkeypatch.setattr(worker_mod, "run_sweep", _capture_sweep)
    sw_args = argparse.Namespace(
        execution_id=sw_handle.execution_id,
        executions_db=str(ws["exec_db"]),
        evidence_db=str(ws["ev_db"]),
        runs_root=str(ws["runs_root"]),
        catalog_config=str(ws["cfg_path"]),
        catalog_cache=str(ws["cache_root"]),
        node_cache=None,
        spec_file=str(sw_spec),
        stream_file=str(sw_stream),
        allow_loopback_mcp=False,
    )
    rc_sw = asyncio.run(worker_mod._execute_sweep_job(sw_args))
    assert rc_sw == 0
    assert seen_registries and seen_registries[0] is not None
