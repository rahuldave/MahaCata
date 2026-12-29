"""Phase A provui worker env isolation, orchestrator delegation, and app:// preflight tests."""

from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path
from typing import Any
from unittest.mock import patch

import yaml
from fastapi.testclient import TestClient

from provcat import Catalog, YamlConfig
from provevi import (
    AppManifest,
    Experiment,
    ProjectManifest,
    SqliteStore,
    write_app,
    write_experiment,
    write_profile,
    write_project,
)
from provrun import (
    ExecutionHandle,
    SqliteExecutionStore,
    LocalEnvSecretsManager,
    LocalProcessOrchestrator,
    write_model,
)
from provui.app import AppConfig, _build_app_from_config
from provui.auth import hash_password
from provui.jobs import JobSupervisor


def _make_users_file(tmp_path: Path) -> Path:
    """Create a minimal scrypt users.yaml with an operator account."""
    p = tmp_path / "users.yaml"
    doc = {
        "users": [
            {
                "id": "alice",
                "password_hash": hash_password("secret-pass-123"),
                "actor": "alice@acme.example",
                "org": "acme",
                "roles": ["researcher", "systems"],
            }
        ]
    }
    p.write_text(yaml.safe_dump(doc, sort_keys=False), encoding="utf-8")
    return p


def _make_catalog_yaml(tmp_path: Path, *, include_s3: bool = False) -> tuple[Path, Catalog]:
    """Create a commit-capable catalog YAML file and open Catalog."""
    root = tmp_path / "store"
    root.mkdir(parents=True, exist_ok=True)
    schemes: dict[str, Any] = {
        "data": {
            "parts": ["org", "domain", "env"],
            "rest": "path",
            "target": "local:///data/{org}/{domain}/{env}/{path}",
        },
        "dataset": {
            "parts": ["org", "domain", "env"],
            "rest": "path",
            "target": "local:///datasets/{org}/{domain}/{env}/{path}",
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
        "prompt": {
            "parts": ["org", "domain", "env"],
            "rest": "path",
            "target": "local:///prompts/{org}/{domain}/{env}/{path}",
        },
        "skill": {
            "parts": ["org", "domain", "env"],
            "rest": "path",
            "target": "local:///skills/{org}/{domain}/{env}/{path}",
        },
        "profile": {
            "parts": ["org", "domain", "env", "name"],
            "rest": "path",
            "target": "local:///profiles/{org}/{domain}/{env}/{name}/{path}",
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
            "parts": ["org", "domain", "env"],
            "rest": "path",
            "target": "local:///runs/{org}/{domain}/{env}/{path}",
        },
        "mcp": {
            "parts": ["org", "domain", "env", "name"],
            "rest": "path",
            "target": "local:///mcp/{org}/{domain}/{env}/{name}/{path}",
        },
    }
    stores: dict[str, Any] = {"local": {"driver": "file", "root": str(root)}}
    if include_s3:
        stores["blob"] = {"driver": "s3", "endpoint_url": "http://127.0.0.1:5055"}
    cfg = {
        "stores": stores,
        "schemes": schemes,
        "cache": {"root": str(tmp_path / "cache")},
    }
    cfg_path = tmp_path / "provcat.yaml"
    cfg_path.write_text(yaml.safe_dump(cfg, sort_keys=False), encoding="utf-8")
    return cfg_path, Catalog.open(YamlConfig(cfg_path, writable=True))


def _login(client: TestClient) -> dict[str, str]:
    """Authenticate alice and return CSRF header dict."""
    r = client.post("/auth/login", json={"username": "alice", "password": "secret-pass-123"})
    assert r.status_code == 200, r.text
    csrf = r.cookies.get("provui_csrf") or ""
    return {"X-CSRF-Token": csrf}


def test_worker_env_isolation_and_storage_allowlist(tmp_path: Path) -> None:
    """JobSupervisor delegates spawn to LocalProcessOrchestrator without leaking ambient LLM or server secrets."""
    local_cfg, _ = _make_catalog_yaml(tmp_path, include_s3=False)
    s3_cfg, _ = _make_catalog_yaml(tmp_path / "s3", include_s3=True)

    exec_store = SqliteExecutionStore(tmp_path / "executions.db")
    sm = LocalEnvSecretsManager({"LEASED_LLM_KEY": "sk-leased-only"})
    orch = LocalProcessOrchestrator(exec_store, work_dir=tmp_path / "orch_work", secrets_manager=sm)

    # Local-only catalog does not forward AWS_* keys; S3 catalog does
    sup_local = JobSupervisor(
        exec_store,
        work_dir=tmp_path / "work_local",
        catalog_config=str(local_cfg),
        evidence_db=tmp_path / "ev.db",
        runs_root=tmp_path / "runs",
        orchestrator=orch,
        worker_env_allowlist=("EXTRA_ALLOWED", "PROVUI_SESSION_SECRET"),
    )
    assert sup_local._storage_env_allowlist() == ()

    sup_s3 = JobSupervisor(
        exec_store,
        work_dir=tmp_path / "work_s3",
        catalog_config=str(s3_cfg),
        evidence_db=tmp_path / "ev.db",
        runs_root=tmp_path / "runs",
        orchestrator=orch,
    )
    assert "AWS_ACCESS_KEY_ID" in sup_s3._storage_env_allowlist()
    assert "AWS_ENDPOINT_URL" in sup_s3._storage_env_allowlist()

    # Non-existent catalog config degrades gracefully to empty storage allowlist
    sup_missing = JobSupervisor(
        exec_store,
        work_dir=tmp_path / "work_missing",
        catalog_config=str(tmp_path / "does-not-exist.yaml"),
        evidence_db=tmp_path / "ev.db",
        runs_root=tmp_path / "runs",
        orchestrator=orch,
    )
    assert sup_missing._storage_env_allowlist() == ()

    # Multi-tenant / admin store blocks with s3 driver also trigger _S3_ENV_KEYS
    mt_cfg = tmp_path / "multitenant.yaml"
    mt_cfg.write_text(
        yaml.safe_dump(
            {
                "admin": {"stores": {"adms3": {"driver": "s3", "endpoint_url": "http://127.0.0.1:5055"}}},
                "tenants": {
                    "acme": {
                        "stores": {"loc": {"driver": "file", "root": str(tmp_path / "mt_store")}},
                    }
                },
            }
        ),
        encoding="utf-8",
    )
    sup_mt = JobSupervisor(
        exec_store,
        work_dir=tmp_path / "work_mt",
        catalog_config=str(mt_cfg),
        evidence_db=tmp_path / "ev.db",
        runs_root=tmp_path / "runs",
        orchestrator=orch,
    )
    # Multi-tenant store isolation: acme tenant has only local file store -> no S3 keys; org=None sees admin s3 (MF-1)
    assert sup_mt._storage_env_allowlist(org="acme") == ()
    assert "AWS_ACCESS_KEY_ID" in sup_mt._storage_env_allowlist()

    # Catalog with ONLY admin.stores (no tenants block) still never leaks admin S3 keys to a known org (R2 MF-5)
    admin_only_cfg = tmp_path / "admin_only.yaml"
    admin_only_cfg.write_text(
        yaml.safe_dump({"admin": {"stores": {"adms3": {"driver": "s3", "endpoint_url": "http://127.0.0.1:5055"}}}}),
        encoding="utf-8",
    )
    sup_admin_only = JobSupervisor(
        exec_store,
        work_dir=tmp_path / "work_admin_only",
        catalog_config=str(admin_only_cfg),
        evidence_db=tmp_path / "ev.db",
        runs_root=tmp_path / "runs",
        orchestrator=orch,
    )
    assert sup_admin_only._storage_env_allowlist(org="acme") == ()
    assert "AWS_ACCESS_KEY_ID" in sup_admin_only._storage_env_allowlist()

    # Atomic enqueue_run writes credential_refs in the single initial upsert (MF-4: no post-insert update_status race)
    upsert_calls: list[dict[str, Any]] = []
    orig_upsert = exec_store.upsert

    def _spy_upsert(h: ExecutionHandle, **kw: Any) -> ExecutionHandle:
        upsert_calls.append(dict(h.metadata))
        return orig_upsert(h, **kw)

    with patch.object(exec_store, "upsert", side_effect=_spy_upsert):
        with patch.object(exec_store, "update_status", side_effect=AssertionError("must not call update_status")):
            sup_local.enqueue_run(
                actor="alice@acme.example",
                run_file_dict={"run": {"org": "acme", "domain": "fin", "env": "dev", "actor": "alice@acme.example"}},
                credential_refs=["env:LEASED_LLM_KEY"],
                external_facing=True,
                dispatch_now=False,
            )
    assert upsert_calls and upsert_calls[-1].get("credential_refs") == ["env:LEASED_LLM_KEY"]

    # enqueue_sweep with external_facing=True persists external_facing in spec.json
    sw_ext_h = sup_local.enqueue_sweep(
        actor="alice@acme.example",
        sweep_dict={"run": {"org": "acme", "domain": "fin", "env": "dev", "actor": "alice@acme.example"}},
        external_facing=True,
        dispatch_now=False,
    )
    assert json.loads((sup_local.work_dir / sw_ext_h.execution_id / "spec.json").read_text())["external_facing"] is True

    # Non-LocalProcessOrchestrator fails spawn cleanly with cannot spawn local workers
    class _StubOrch:
        name = "stub"

    sup_bad_orch = JobSupervisor(
        exec_store,
        work_dir=tmp_path / "work_bad_orch",
        catalog_config=str(local_cfg),
        evidence_db=tmp_path / "ev.db",
        runs_root=tmp_path / "runs",
        orchestrator=_StubOrch(),  # type: ignore[arg-type]
    )
    bad_rec = sup_bad_orch.enqueue_run(
        actor="alice@acme.example",
        run_file_dict={"run": {"org": "acme", "domain": "fin", "env": "dev", "actor": "alice@acme.example"}},
        dispatch_now=True,
    )
    bad_h = exec_store.get(bad_rec.execution_id)
    assert bad_h is not None and bad_h.status == "failed"
    assert "cannot spawn local workers" in str(bad_h.error)

    # _worker_runtime_config combines constructor allowlist + PROVUI_WORKER_ENV_ALLOWLIST + credential_refs
    with patch.dict(os.environ, {"PROVUI_WORKER_ENV_ALLOWLIST": "ENV_ALLOW_1, ENV_ALLOW_2"}, clear=False):
        dummy_h = ExecutionHandle(
            execution_id="exec-20260101T000000Z-11111111",
            kind="single_run",
            orchestrator_name=orch.name,
            topology="subprocess",
            status="queued",
            requested_by="alice@acme.example",
            metadata={"credential_refs": ["env:LEASED_LLM_KEY"]},
        )
        rc = sup_local._worker_runtime_config(dummy_h)
    assert "EXTRA_ALLOWED" in rc.env_allowlist
    assert "ENV_ALLOW_1" in rc.env_allowlist
    assert "ENV_ALLOW_2" in rc.env_allowlist
    assert rc.credential_refs == ("env:LEASED_LLM_KEY",)

    # Subprocess launched via JobSupervisor sees ZERO ambient OPENAI_API_KEY/PROVUI_SESSION_SECRET/PROVUI_USERS_FILE
    # and DOES receive the explicitly leased LEASED_LLM_KEY!
    probe_out = tmp_path / "probe_env.json"
    probe_cmd = [
        sys.executable,
        "-c",
        (
            "import json, os, pathlib; "
            f"pathlib.Path({str(probe_out)!r}).write_text(json.dumps(dict(os.environ)), encoding='utf-8')"
        ),
    ]
    with patch.dict(
        os.environ,
        {
            "OPENAI_API_KEY": "sk-ambient-host-secret",
            "PROVUI_SESSION_SECRET": "server-session-secret",
            "PROVUI_USERS_FILE": "/etc/provui-users.yaml",
            "EXTRA_ALLOWED": "explicitly-allowed-value",
        },
        clear=False,
    ):
        with patch.object(sup_local, "_build_worker_cmd", return_value=probe_cmd):
            rec = sup_local.enqueue_run(
                actor="alice@acme.example",
                run_file_dict={"run": {"org": "acme", "domain": "fin", "env": "dev", "actor": "alice@acme.example"}},
                credential_refs=["env:LEASED_LLM_KEY"],
                dispatch_now=True,
            )
            deadline = time.monotonic() + 10.0
            while time.monotonic() < deadline:
                cur = exec_store.get(rec.execution_id)
                if cur is not None and cur.status in {"completed", "failed", "cancelled"}:
                    break
                time.sleep(0.05)

    captured_env = json.loads(probe_out.read_text(encoding="utf-8"))
    assert "OPENAI_API_KEY" not in captured_env
    assert "PROVUI_SESSION_SECRET" not in captured_env
    assert "PROVUI_USERS_FILE" not in captured_env
    assert captured_env.get("EXTRA_ALLOWED") == "explicitly-allowed-value"
    assert captured_env.get("LEASED_LLM_KEY") == "sk-leased-only"
    assert json.loads(captured_env["PROVRUN_LEASED_REFS"]) == {"env:LEASED_LLM_KEY": ["LEASED_LLM_KEY"]}

    # Verify stored ExecutionHandle metadata never contains the raw secret value
    final_h = exec_store.get(rec.execution_id)
    assert final_h is not None
    assert "sk-leased-only" not in json.dumps(final_h.metadata)


def test_jobs_api_phase_a_app_preflight_surface_and_worker_execution(tmp_path: Path) -> None:
    """POST /api/v1/runs enforces app status, surface, profile_pin, experiment allowlist, and stamps surface."""
    cfg_path, cat = _make_catalog_yaml(tmp_path)
    users_file = _make_users_file(tmp_path)
    ev_db = tmp_path / "evidence.db"
    SqliteStore(ev_db, create=True)
    exec_db = tmp_path / "executions.db"
    runs_dir = tmp_path / "runs"
    runs_dir.mkdir(parents=True, exist_ok=True)

    proj_dev = "project://acme/fin/dev/nav"
    exp_dev = "experiment://acme/fin/dev/nav/default"
    exp_other = "experiment://acme/fin/dev/nav/unlinked"
    write_project(
        cat,
        proj_dev,
        ProjectManifest(
            kind="agent",
            description="Nav",
            owner="alice@acme.example",
            default_experiment=exp_dev,
            experiments=(exp_dev, exp_other),
        ),
    )
    for e_uri in (exp_dev, exp_other):
        write_experiment(cat, e_uri, Experiment(kind="agent-eval", description="exp", project=proj_dev), "seed")

    prof_pin, _ = write_profile(
        cat,
        "profile://acme/fin/dev/nav-prof",
        {"metadata": {"name": "Nav Prof"}, "surfaces": {"allowed_surface_types": ["react_app", "cli"]}},
        message="seed prof",
    )
    other_prof_pin, _ = write_profile(
        cat, "profile://acme/fin/dev/other-prof", {"metadata": {"name": "Other"}}, message="seed"
    )

    model_pin, _ = write_model(
        cat,
        "model://acme/fin/dev/openai/gpt-4o-mini",
        {
            "provider": "openai",
            "pinned_model_id": "gpt-4o-mini-2024-07-18",
            "backend": "litellm",
            "endpoint": {"kind": "direct", "credential_ref": "env:OPENAI_API_KEY"},
        },
        message="seed model",
    )

    active_app = "app://acme/fin/dev/nav/web"
    write_app(
        cat,
        active_app,
        AppManifest(
            name="Nav Web",
            description="Active web app",
            owner="alice@acme.example",
            status="active",
            surfaces=("react_app", "cli", "slack_bot"),
            default_experiment=exp_dev,
            experiments=(exp_dev,),
            profile_uri="profile://acme/fin/dev/nav-prof",
            profile_pin=prof_pin,
        ),
    )

    paused_app = "app://acme/fin/dev/nav/paused"
    write_app(
        cat,
        paused_app,
        AppManifest(
            name="Paused App",
            description="Paused",
            owner="alice@acme.example",
            status="paused",
            default_experiment=exp_dev,
        ),
    )

    # Staging project/exp for draft-outside-dev and strict-unpinned checks
    proj_stg = "project://acme/fin/staging/nav"
    exp_stg = "experiment://acme/fin/staging/nav/default"
    write_project(
        cat,
        proj_stg,
        ProjectManifest(
            kind="agent",
            description="Stg",
            owner="alice@acme.example",
            default_experiment=exp_stg,
            experiments=(exp_stg,),
        ),
    )
    write_experiment(cat, exp_stg, Experiment(kind="agent-eval", description="stg exp", project=proj_stg), "seed")
    draft_stg = "app://acme/fin/staging/nav/draft"
    write_app(
        cat,
        draft_stg,
        AppManifest(
            name="Draft Stg",
            description="Draft",
            owner="alice@acme.example",
            status="draft",
            default_experiment=exp_stg,
        ),
    )
    unpinned_stg = "app://acme/fin/staging/nav/unpinned"
    write_app(
        cat,
        unpinned_stg,
        AppManifest(
            name="Unpinned Stg",
            description="Unpinned",
            owner="alice@acme.example",
            status="active",
            default_experiment=exp_stg,
            profile_uri="profile://acme/fin/dev/nav-prof",
            profile_pin=None,
        ),
    )

    with patch.dict(
        os.environ,
        {
            "PROVUI_SESSION_SECRET": "test-session-secret-0123456789abcdef",
            "PROVUI_USERS_FILE": str(users_file),
            "OPENAI_API_KEY": "sk-host-for-lease",
        },
        clear=False,
    ):
        app = _build_app_from_config(
            AppConfig(
                catalog_config=str(cfg_path),
                evidence_db=ev_db,
                executions_db=exec_db,
                runs_root=runs_dir,
                users_file=users_file,
                session_secret="test-session-secret-0123456789abcdef",
            )
        )
        with TestClient(app) as client:
            headers = _login(client)

            def _payload(
                *,
                env: str = "dev",
                app_uri: str = active_app,
                model: str = "openai/gpt-4o-mini",
                **extra: Any,
            ) -> dict[str, Any]:
                return {
                    "run": {"org": "acme", "domain": "fin", "env": env, "actor": "alice@acme.example"},
                    "agent": {"name": "nav-agent", "backend": "litellm", "model": model, "prompt": "hello"},
                    "app": app_uri,
                    "mock_response": "ok",
                    **extra,
                }

            # 1. Paused app rejected (400)
            r_paused = client.post("/api/v1/runs", json=_payload(app_uri=paused_app), headers=headers)
            assert r_paused.status_code == 400 and "has status 'paused'" in r_paused.text

            # 1b. Mismatched project + app and project_of_app error rejected synchronously (MF-10)
            r_proj_mis = client.post(
                "/api/v1/runs",
                json=_payload(project="project://acme/fin/dev/other-proj", surface="react_app"),
                headers=headers,
            )
            assert r_proj_mis.status_code == 400 and "belongs to project" in r_proj_mis.text
            from provevi import ProveviError

            with patch("provevi.apps.project_of_app", side_effect=ProveviError("bad app uri")):
                r_bad_app = client.post(
                    "/api/v1/runs",
                    json=_payload(project=proj_dev, app_uri=active_app, surface="react_app"),
                    headers=headers,
                )
            assert r_bad_app.status_code == 400 and "bad app uri" in r_bad_app.text

            # 2. Draft app in staging rejected (400)
            r_draft = client.post("/api/v1/runs", json=_payload(env="staging", app_uri=draft_stg), headers=headers)
            assert r_draft.status_code == 400 and "has status 'draft'" in r_draft.text

            # 3. Strict app with profile_uri but no profile_pin rejected (400)
            r_unpin = client.post("/api/v1/runs", json=_payload(env="staging", app_uri=unpinned_stg), headers=headers)
            assert r_unpin.status_code == 400 and "without a committed profile_pin" in r_unpin.text

            # 4. Blank or omitted surface on app with declared surfaces rejected (MF-5)
            r_blank = client.post("/api/v1/runs", json=_payload(surface="   "), headers=headers)
            assert r_blank.status_code == 400 and "non-empty string" in r_blank.text
            r_missing_surf = client.post("/api/v1/runs", json=_payload(), headers=headers)
            assert r_missing_surf.status_code == 400 and "pass an explicit surface" in r_missing_surf.text

            # 5. Surface not registered on app rejected (400)
            r_unreg = client.post("/api/v1/runs", json=_payload(surface="api"), headers=headers)
            assert r_unreg.status_code == 400 and "does not allow surface" in r_unreg.text

            # 6. Surface registered on app ("slack_bot") but forbidden by inherited profile_pin rejected (400)
            r_prof_surf = client.post("/api/v1/runs", json=_payload(surface="slack_bot"), headers=headers)
            assert r_prof_surf.status_code == 400 and "forbids surface" in r_prof_surf.text

            # 7. Mismatched explicit profile_pin rejected (400)
            r_mismatch = client.post(
                "/api/v1/runs", json=_payload(profile_pin=other_prof_pin, surface="react_app"), headers=headers
            )
            assert r_mismatch.status_code == 400 and "does not match app" in r_mismatch.text

            # 8. Unlinked explicit experiment rejected (400)
            r_exp = client.post(
                "/api/v1/runs", json=_payload(experiment=exp_other, surface="react_app"), headers=headers
            )
            assert r_exp.status_code == 400 and "not linked to app" in r_exp.text

            # 8b. POST /api/v1/evals/sweeps enforces app status, surface & model:// credential_refs (MF-2, MF-7)
            r_sw_paused = client.post(
                "/api/v1/evals/sweeps",
                json={
                    "sweep": {
                        "run": {"org": "acme", "domain": "fin", "env": "dev", "actor": "alice@acme.example"},
                        "app": paused_app,
                        "experiment": exp_dev,
                        "setups": [{"name": "s1", "backend": "litellm", "model": model_pin}],
                        "questions": [{"id": "q1", "prompt": "hi", "mock_response": "ok"}],
                    }
                },
                headers=headers,
            )
            assert r_sw_paused.status_code == 400 and "has status 'paused'" in r_sw_paused.text

            r_sw_nosurf = client.post(
                "/api/v1/evals/sweeps",
                json={
                    "sweep": {
                        "run": {"org": "acme", "domain": "fin", "env": "dev", "actor": "alice@acme.example"},
                        "app": active_app,
                        "experiment": exp_dev,
                        "setups": [{"name": "s1", "backend": "litellm", "model": model_pin}],
                        "questions": [{"id": "q1", "prompt": "hi", "mock_response": "ok"}],
                    }
                },
                headers=headers,
            )
            assert r_sw_nosurf.status_code == 400 and "pass an explicit surface" in r_sw_nosurf.text

            # Valid sweep with surface leases model:// credential_refs into ExecutionHandle metadata (MF-2)
            r_sw_ok = client.post(
                "/api/v1/evals/sweeps",
                json={
                    "surface": "react_app",
                    "sweep": {
                        "run": {"org": "acme", "domain": "fin", "env": "dev", "actor": "alice@acme.example"},
                        "app": active_app,
                        "experiment": exp_dev,
                        "setups": [{"name": "s1", "backend": "litellm", "model": model_pin}],
                        "questions": [{"id": "q1", "prompt": "hi", "mock_response": "ok"}],
                    },
                },
                headers=headers,
            )
            assert r_sw_ok.status_code == 202, r_sw_ok.text
            sw_eid = r_sw_ok.json()["execution"]["execution_id"]
            sw_h = SqliteExecutionStore(exec_db).get(sw_eid)
            assert sw_h is not None and sw_h.metadata.get("credential_refs") == ["env:OPENAI_API_KEY"]

            # Sweep overriding setup.model does NOT over-lease agent.yaml model's credential_ref (R2 MF-1)
            from provrun import write_agent

            override_agent_pin, _ = write_agent(
                cat,
                "agent://acme/fin/dev/override-agent",
                {"model": model_pin, "system_prompt": "hi"},
                message="seed override agent",
            )
            r_sw_override = client.post(
                "/api/v1/evals/sweeps",
                json={
                    "surface": "react_app",
                    "sweep": {
                        "run": {"org": "acme", "domain": "fin", "env": "dev", "actor": "alice@acme.example"},
                        "app": active_app,
                        "experiment": exp_dev,
                        "setups": [
                            {
                                "name": "s-override",
                                "agent": override_agent_pin,
                                "backend": "litellm",
                                "model": "openai/gpt-4o-mini",
                            }
                        ],
                        "questions": [{"id": "q1", "prompt": "hi", "mock_response": "ok"}],
                    },
                },
                headers=headers,
            )
            assert r_sw_override.status_code == 202, r_sw_override.text
            sw_ov_h = SqliteExecutionStore(exec_db).get(r_sw_override.json()["execution"]["execution_id"])
            assert sw_ov_h is not None and not sw_ov_h.metadata.get("credential_refs")

            # 8c. Ancestor profile broker check via on_visit (MF-10 / R2 MF-2):
            # inheritance.parent pointing to /profile.yaml still triggers folder-scoped broker deny -> 403
            parent_pin, _ = write_profile(
                cat,
                "profile://acme/fin/dev/secret-parent",
                {"sandbox": {"network_mode": "none"}},
                message="seed secret parent",
            )
            parent_file_pin = parent_pin.replace("?at=", "/profile.yaml?at=")
            child_pin, _ = write_profile(
                cat,
                "profile://acme/fin/dev/child-with-parent",
                {"inheritance": {"parent": parent_file_pin}},
                message="seed child",
            )
            from dataclasses import replace as _dc_replace

            orig_decide = app.state.broker.decide_action

            def _deny_secret_parent(req: Any) -> Any:
                g = orig_decide(req)
                if str(req.resource) == "profile://acme/fin/dev/secret-parent":
                    return _dc_replace(g, decision="deny", reason="parent folder denied")
                return g

            with patch.object(app.state.broker, "decide_action", side_effect=_deny_secret_parent):
                r_parent_deny = client.post(
                    "/api/v1/runs",
                    json={
                        "run": {"org": "acme", "domain": "fin", "env": "dev", "actor": "alice@acme.example"},
                        "agent": {
                            "name": "nav-agent",
                            "backend": "litellm",
                            "model": "openai/gpt-4o-mini",
                            "prompt": "hi",
                        },
                        "profile_pin": child_pin,
                        "dry_run": True,
                    },
                    headers=headers,
                )
            assert r_parent_deny.status_code == 403, r_parent_deny.text

            # Ancestor profile confinement failure in _check_profile_hop returns 403
            from provui.errors import ProvuiError

            def _unconfine_parent(_c: Any, uri: str) -> None:
                if "secret-parent" in uri:
                    raise ProvuiError("parent unconfined")

            with patch("provui.jobs_api._assert_uri_confined", side_effect=_unconfine_parent):
                r_parent_unconf = client.post(
                    "/api/v1/runs",
                    json={
                        "run": {"org": "acme", "domain": "fin", "env": "dev", "actor": "alice@acme.example"},
                        "agent": {
                            "name": "nav-agent",
                            "backend": "litellm",
                            "model": "openai/gpt-4o-mini",
                            "prompt": "hi",
                        },
                        "profile_pin": child_pin,
                        "dry_run": True,
                    },
                    headers=headers,
                )
            assert r_parent_unconf.status_code == 403, r_parent_unconf.text

            # 8d. Malformed AppManifest in catalog fails closed with 400 on /runs and /evals/sweeps (MF-10)
            bad_cfg_doc = yaml.safe_load(cfg_path.read_text(encoding="utf-8"))
            bad_cfg_doc.setdefault("apps", {})["app://acme/fin/dev/nav/corrupt"] = {"status": "bogus_status"}
            cfg_path.write_text(yaml.safe_dump(bad_cfg_doc, sort_keys=False), encoding="utf-8")
            r_corrupt = client.post(
                "/api/v1/runs",
                json=_payload(app_uri="app://acme/fin/dev/nav/corrupt", surface="react_app"),
                headers=headers,
            )
            assert r_corrupt.status_code == 400 and "invalid app manifest" in r_corrupt.text
            r_sw_corrupt = client.post(
                "/api/v1/evals/sweeps",
                json={
                    "sweep": {
                        "run": {"org": "acme", "domain": "fin", "env": "dev", "actor": "alice@acme.example"},
                        "app": "app://acme/fin/dev/nav/corrupt",
                        "setups": [{"name": "s1", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
                        "questions": [{"id": "q1", "prompt": "hi"}],
                    }
                },
                headers=headers,
            )
            assert r_sw_corrupt.status_code == 400 and "invalid app manifest" in r_sw_corrupt.text
            # Restore valid catalog YAML before continuing
            bad_cfg_doc["apps"].pop("app://acme/fin/dev/nav/corrupt", None)
            cfg_path.write_text(yaml.safe_dump(bad_cfg_doc, sort_keys=False), encoding="utf-8")

            # 8e. Additional eval_api sweep & judge error branches (blank surface, app/project mismatch,
            # default_experiment fallback, profile surface deny, missing model://)
            base_sw = {
                "run": {"org": "acme", "domain": "fin", "env": "dev", "actor": "alice@acme.example"},
                "setups": [{"name": "s1", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
                "questions": [{"id": "q1", "prompt": "hi", "mock_response": "ok"}],
            }
            assert (
                client.post(
                    "/api/v1/evals/sweeps", json={"surface": "  ", "sweep": base_sw}, headers=headers
                ).status_code
                == 400
            )
            with patch("provevi.apps.project_of_app", side_effect=ProveviError("bad sweep app")):
                assert (
                    client.post(
                        "/api/v1/evals/sweeps",
                        json={"sweep": {**base_sw, "project": proj_dev, "app": active_app}},
                        headers=headers,
                    ).status_code
                    == 400
                )
            assert (
                client.post(
                    "/api/v1/evals/sweeps",
                    json={"sweep": {**base_sw, "project": "project://acme/fin/dev/other", "app": active_app}},
                    headers=headers,
                ).status_code
                == 400
            )
            canary_sw_app = "app://acme/fin/dev/nav/canary-sw"
            write_app(
                cat,
                canary_sw_app,
                AppManifest(
                    name="Canary SW",
                    description="test",
                    owner="alice@acme.example",
                    status="active",
                    default_experiment=None,
                    canary_experiments=(exp_other,),
                ),
            )
            assert (
                client.post(
                    "/api/v1/evals/sweeps",
                    json={"sweep": {**base_sw, "app": canary_sw_app}},
                    headers=headers,
                ).status_code
                == 400
            )
            assert (
                client.post(
                    "/api/v1/evals/sweeps",
                    json={"surface": "slack_bot", "sweep": {**base_sw, "app": active_app, "experiment": exp_dev}},
                    headers=headers,
                ).status_code
                == 400
            )
            assert (
                client.post(
                    "/api/v1/evals/sweeps",
                    json={
                        "sweep": {
                            **base_sw,
                            "setups": [{"name": "s1", "backend": "litellm", "model": "model://acme/fin/dev/missing"}],
                        }
                    },
                    headers=headers,
                ).status_code
                == 400
            )

            # 9. Valid dry_run echoes inherited profile_pin and surface
            r_dry = client.post("/api/v1/runs", json=_payload(surface="react_app", dry_run=True), headers=headers)
            assert r_dry.status_code == 200, r_dry.text
            dry_body = r_dry.json()
            assert dry_body["profile_pin"] == prof_pin
            assert dry_body["surface"] == "react_app"

            # 10. Real worker run with model:// credential_ref + inherited profile_pin + surface completes end-to-end!
            r_run = client.post("/api/v1/runs", json=_payload(model=model_pin, surface="react_app"), headers=headers)
            assert r_run.status_code == 202, r_run.text
            eid = r_run.json()["execution_id"]

            deadline = time.monotonic() + 20.0
            final_exec: dict[str, Any] = {}
            while time.monotonic() < deadline:
                rj = client.get(f"/api/v1/executions/{eid}")
                assert rj.status_code == 200, rj.text
                final_exec = rj.json()["execution"]
                if final_exec["status"] in {"completed", "failed", "cancelled"}:
                    break
                time.sleep(0.1)
            assert final_exec["status"] == "completed", final_exec
            run_ids = final_exec.get("run_ids") or []
            assert len(run_ids) == 1, final_exec
            run_id = run_ids[0]
            from provrun import read_events

            ev_list = read_events(runs_dir / run_id / "evidence")
            created = next(ev for ev in ev_list if ev.type == "run_created").data
            assert created["surface"] == "react_app"
            assert created["profile_pin"] == prof_pin
            assert "sk-host-for-lease" not in (runs_dir / run_id / "evidence" / "events.jsonl").read_text(
                encoding="utf-8"
            )

            # 10b. POST /api/v1/evals/judges records org scope on ExecutionHandle for tenant storage isolation (R2 MF-5)
            r_judge = client.post(
                "/api/v1/evals/judges",
                json={"run_ids": [run_id], "metric_name": "has_ok", "mode": "contains", "contains": "ok"},
                headers=headers,
            )
            assert r_judge.status_code == 202, r_judge.text
            j_eid = r_judge.json()["execution"]["execution_id"]
            j_h = SqliteExecutionStore(exec_db).get(j_eid)
            assert j_h is not None and j_h.metadata.get("org") == "acme"

            # Missing model:// in LLM judge returns 400 cleanly
            r_j_missing = client.post(
                "/api/v1/evals/judges",
                json={
                    "run_ids": [run_id],
                    "metric_name": "m1",
                    "mode": "llm",
                    "model": "model://acme/fin/dev/missing",
                },
                headers=headers,
            )
            assert r_j_missing.status_code == 400

            # 11. In-process _execute_run_job and _execute_sweep_job checks for surface/external_facing coverage
            import asyncio
            from types import SimpleNamespace
            from provui.worker import _execute_run_job, _execute_sweep_job

            sup = app.state.job_supervisor
            j_deadline = time.monotonic() + 20.0
            j_settled = False
            while time.monotonic() < j_deadline:
                j_cur = SqliteExecutionStore(exec_db).get(j_eid)
                if (
                    j_cur is not None
                    and j_cur.status in {"completed", "failed", "cancelled"}
                    and j_eid not in sup._procs
                ):
                    j_settled = True
                    break
                time.sleep(0.05)
            assert j_settled, f"background judge {j_eid} did not settle before in-process worker test"
            inproc_h = sup.enqueue_run(
                actor="alice@acme.example",
                run_file_dict={
                    "run": {"org": "acme", "domain": "fin", "env": "dev", "actor": "alice@acme.example"},
                    "agent": {
                        "name": "nav-agent",
                        "backend": "litellm",
                        "model": "openai/gpt-4o-mini",
                        "prompt": "hi",
                        "settings": {"mock_response": "ok"},
                    },
                    "app": active_app,
                },
                app_uri=active_app,
                profile_pin=prof_pin,
                surface="react_app",
                external_facing=True,
                dispatch_now=False,
            )
            rc_inproc = asyncio.run(
                _execute_run_job(
                    SimpleNamespace(
                        executions_db=str(exec_db),
                        execution_id=inproc_h.execution_id,
                        spec_file=str(sup.work_dir / inproc_h.execution_id / "spec.json"),
                        stream_file=str(inproc_h.event_log_path),
                        runs_root=str(runs_dir),
                        evidence_db=str(ev_db),
                        catalog_config=str(cfg_path),
                        catalog_cache=None,
                    )
                )
            )
            assert rc_inproc == 0

            sw_inproc_h = sup.enqueue_sweep(
                actor="alice@acme.example",
                sweep_dict={
                    "run": {"org": "acme", "domain": "fin", "env": "dev", "actor": "alice@acme.example"},
                    "app": active_app,
                    "experiment": exp_dev,
                    "setups": [{"name": "s1", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
                    "questions": [{"id": "q1", "prompt": "hi", "mock_response": "ok"}],
                },
                app_uri=active_app,
                profile_pin=prof_pin,
                surface="react_app",
                external_facing=True,
                dispatch_now=False,
            )
            rc_sw_inproc = asyncio.run(
                _execute_sweep_job(
                    SimpleNamespace(
                        executions_db=str(exec_db),
                        execution_id=sw_inproc_h.execution_id,
                        spec_file=str(sup.work_dir / sw_inproc_h.execution_id / "spec.json"),
                        stream_file=str(sw_inproc_h.event_log_path),
                        runs_root=str(runs_dir),
                        evidence_db=str(ev_db),
                        catalog_config=str(cfg_path),
                        catalog_cache=None,
                    )
                )
            )
            assert rc_sw_inproc == 0
