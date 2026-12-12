"""Tests for Phase 5C-2 provui backend APIs, guards, projects/apps/profiles, and extended judges."""

from __future__ import annotations

import json
import time
from pathlib import Path

import boto3
import pytest
import yaml
from fastapi.testclient import TestClient
from moto.server import ThreadedMotoServer

from provcat import Catalog, EmptyConfig, YamlConfig
from provevi import (
    AppManifest,
    EvidenceEvent,
    Experiment,
    ProjectManifest,
    SqliteStore,
    sha256_bytes,
    write_app,
    write_experiment,
    write_project,
)
from provrun import ExecutionHandle, SqliteExecutionStore, RunFile, new_execution_id, run_file_sync
from provrun.access import Grant
from provui.app import create_app
from provui.auth import PasswordFileAuthProvider, add_user
from provui.broker import ActionRequest, AllowAllBroker
from provui.jobs import JobSupervisor
from provui.web_guard import resolve_web_route_requirements, verify_web_route_coverage

SECRET = "phase5c2-test-session-secret-0123456789"


class SelectiveDenyBroker(AllowAllBroker):
    """Test broker that denies configured (action, resource_substring) pairs."""

    name = "selective_deny"

    def __init__(self, denied: list[tuple[str, str]]) -> None:
        super().__init__()
        self._denied = denied

    def decide_action(self, req: ActionRequest) -> Grant:
        for act, needle in self._denied:
            if req.action == act and (needle == "*" or needle in req.resource):
                return Grant(
                    id="grant-deny-5c2",
                    uri=req.resource,
                    mode=req.action,
                    decision="deny",
                    reason=f"denied {req.action} on {req.resource}",
                    expires_at=None,
                    policy="test_policy",
                )
        return super().decide_action(req)


def _login_client(app) -> TestClient:
    """Create a TestClient authenticated as alice@acme."""
    client = TestClient(app)
    resp = client.post("/auth/login", json={"username": "alice", "password": "secret-password"})
    assert resp.status_code == 200, resp.text
    return client


def _wait_execution(client: TestClient, execution_id: str, timeout: float = 15.0) -> dict:
    """Poll GET /api/v1/executions/{execution_id} until terminal status."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        r = client.get(f"/api/v1/executions/{execution_id}")
        assert r.status_code == 200
        execution = r.json()["execution"]
        if execution["status"] in ("completed", "failed", "cancelled"):
            return execution
        time.sleep(0.1)
    raise AssertionError(f"execution {execution_id} did not finish within {timeout}s")


@pytest.fixture
def env5c2(monkeypatch, tmp_path: Path):
    """Build a complete provui test workspace with mocked versioned S3, rooted local stores, and runs."""
    for k, v in {"AWS_ACCESS_KEY_ID": "x", "AWS_SECRET_ACCESS_KEY": "x", "AWS_DEFAULT_REGION": "us-east-1"}.items():
        monkeypatch.setenv(k, v)
    users_file = tmp_path / "users.yaml"
    add_user(
        users_file,
        user_id="alice",
        actor="alice@acme.local",
        password="secret-password",
        display_name="Alice",
        org="acme",
        roles=["researcher"],
    )

    data_root = tmp_path / "store"
    data_root.mkdir(parents=True, exist_ok=True)
    runs_root = tmp_path / "runs"
    runs_root.mkdir(parents=True, exist_ok=True)
    db_path = tmp_path / "evidence.db"
    executions_db = tmp_path / "executions.db"

    server = ThreadedMotoServer(ip_address="127.0.0.1", port=0)
    server.start()
    host, port = server.get_host_and_port()
    endpoint = f"http://{host}:{port}"
    try:
        s3 = boto3.client("s3", endpoint_url=endpoint)
        s3.create_bucket(Bucket="exps5c2")
        s3.put_bucket_versioning(Bucket="exps5c2", VersioningConfiguration={"Status": "Enabled"})

        cfg_path = tmp_path / "provcat.yaml"
        cfg_path.write_text(
            yaml.safe_dump(
                {
                    "stores": {
                        "s3": {"driver": "s3", "endpoint_url": endpoint},
                        "local": {"driver": "file", "root": str(data_root)},
                    },
                    "schemes": {
                        "experiment": {
                            "parts": ["org", "domain", "env", "project", "name"],
                            "rest": "path",
                            "target": "s3://exps5c2/{ref}/{org}/{domain}/{env}/{project}/{name}/{path}",
                            "ref": "main",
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
                        "answer": {
                            "parts": ["org", "domain", "env"],
                            "rest": "path",
                            "target": "local:///answers/{org}/{domain}/{env}/{path}",
                        },
                        "profile": {
                            "parts": ["org", "domain", "env", "name"],
                            "rest": "path",
                            "target": "s3://exps5c2/{ref}/profiles/{org}/{domain}/{env}/{name}/{path}",
                            "ref": "main",
                        },
                        "run": {
                            "parts": ["org", "domain", "env", "project", "experiment", "run_id"],
                            "rest": "path",
                            "target": "local:///runs/{org}/{domain}/{env}/{project}/{experiment}/{run_id}/{path}",
                        },
                    },
                    "cache": {"root": str(tmp_path / "cache")},
                }
            ),
            encoding="utf-8",
        )
        source = YamlConfig(cfg_path, writable=True)
        cat = Catalog.open(source)
        store = SqliteStore(db_path, create=True)

        proj_uri = "project://acme/risk/dev/credit-qa"
        exp_uri = "experiment://acme/risk/dev/credit-qa/baseline"
        write_experiment(
            cat,
            exp_uri,
            Experiment("agent-eval", "Baseline QA", (), ("accuracy",), project=proj_uri, type="qa"),
            "init exp",
        )
        write_project(
            cat,
            proj_uri,
            ProjectManifest(kind="agent", description="Credit QA project", default_experiment=exp_uri),
        )

        # Create two completed runs under the project and experiment.
        run_ids: list[str] = []
        for idx, (agent_name, resp_text) in enumerate(
            [("bot-a", "Revenue reached 42M USD in Q4."), ("bot-b", "Revenue was roughly 40M.")]
        ):
            rf = RunFile.from_dict(
                {
                    "project": proj_uri,
                    "experiment": exp_uri,
                    "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice", "bundle_scheme": "run"},
                    "agent": {
                        "name": agent_name,
                        "backend": "litellm",
                        "model": "openai/gpt-4o-mini",
                        "prompt": "What was Q4 revenue?",
                        "settings": {"mock_response": resp_text},
                    },
                }
            )
            out = run_file_sync(rf, catalog=cat, runs_root=runs_root, store=store)
            assert out.status == "completed"
            run_ids.append(out.run_id)
            store.record_assessment(
                target_kind="run",
                target_id=out.run_id,
                name="accuracy",
                value=1.0 if idx == 0 else 0.0,
                source="human",
                created_by="alice",
            )
            store.record_assessment(
                target_kind="run",
                target_id=out.run_id,
                name="accuracy",
                value=1.0 if idx == 0 else 0.0,
                source="judge",
                created_by="openai/gpt-4o-mini",
                metadata={"judge_mode": "reference"},
            )

        yield {
            "tmp_path": tmp_path,
            "users_file": users_file,
            "cfg_path": cfg_path,
            "source": source,
            "db_path": db_path,
            "executions_db": executions_db,
            "runs_root": runs_root,
            "proj_uri": proj_uri,
            "exp_uri": exp_uri,
            "run_ids": run_ids,
        }
    finally:
        server.stop()


def test_web_guard_projects_apps_and_profiles():
    """Web URL guard maps /projects, /apps (4- and 5-seg), and /profiles deterministically."""
    verify_web_route_coverage()
    assert resolve_web_route_requirements("/projects") == [("run.read", "*")]
    assert resolve_web_route_requirements("/projects/acme/risk/dev/credit") == [
        ("catalog.read", "project://acme/risk/dev/credit")
    ]
    assert resolve_web_route_requirements("/projects/acme/risk/dev/credit/prompts/system") == [
        ("catalog.read", "project://acme/risk/dev/credit"),
        ("catalog.read", "prompt://acme/risk/dev/credit/system"),
    ]
    assert resolve_web_route_requirements("/projects/acme/risk/dev/credit/apps/chat-web") == [
        ("catalog.read", "project://acme/risk/dev/credit"),
        ("catalog.read", "app://acme/risk/dev/credit/chat-web"),
    ]
    assert resolve_web_route_requirements("/projects/acme") == [("catalog.read", "project://acme")]
    assert resolve_web_route_requirements("/apps/acme/risk/dev/credit/chat-web") == [
        ("catalog.read", "project://acme/risk/dev/credit"),
        ("catalog.read", "app://acme/risk/dev/credit/chat-web"),
    ]
    assert resolve_web_route_requirements("/profiles") == [("catalog.read", "*")]
    assert resolve_web_route_requirements("/profiles/acme/risk/dev/strict/profile.yaml") == [
        ("catalog.read", "profile://acme/risk/dev/strict")
    ]


def test_projects_apps_profiles_and_noun_apis(env5c2):
    """Projects config CRUD, config-backed apps CRUD, profiles resolve/write, and project runs APIs."""
    auth = PasswordFileAuthProvider(users_file=env5c2["users_file"], session_secret=SECRET)
    ro_store = SqliteStore(env5c2["db_path"], create=False)
    app = create_app(
        auth_provider=auth,
        catalog_source=env5c2["source"],
        catalog_cache=env5c2["tmp_path"] / "cache",
        evidence_store=ro_store,
    )
    client = _login_client(app)
    proj_uri = env5c2["proj_uri"]

    # List & show projects.
    r = client.get("/api/v1/projects")
    assert r.status_code == 200
    assert any(p["uri"] == proj_uri for p in r.json()["projects"])

    r = client.get("/api/v1/projects/show", params={"uri": proj_uri})
    assert r.status_code == 200
    assert r.json()["project"]["uri"] == proj_uri

    assert client.get("/api/v1/projects/show", params={"uri": "project://acme/risk/dev/nope"}).status_code == 404

    # Create & delete a second project.
    new_proj = "project://acme/risk/dev/temp-proj"
    r = client.post(
        "/api/v1/projects",
        json={"uri": new_proj, "kind": "eval", "description": "Temp project", "owner": "alice"},
    )
    assert r.status_code == 200
    assert r.json()["project"]["uri"] == new_proj
    assert client.delete("/api/v1/projects", params={"uri": new_proj}).status_code == 200
    assert client.delete("/api/v1/projects", params={"uri": new_proj}).status_code == 404

    # Register tour projects.
    r = client.post("/api/v1/projects/tours", json={"org": "acme", "tour_ids": ["tutorial"]})
    assert r.status_code == 200
    assert r.json()["count"] == 1
    assert r.json()["registered"][0]["uri"] == "project://acme/tours/dev/tutorial"

    # Project runs & filtered experiments/runs.
    r = client.get("/api/v1/projects/runs", params={"uri": proj_uri})
    assert r.status_code == 200
    assert len(r.json()["runs"]) == 2
    assert r.json()["runs"][0]["project_uri"] == proj_uri
    assert len(client.get("/api/v1/experiments", params={"project": proj_uri}).json()["experiments"]) == 1
    assert len(client.get("/api/v1/runs", params={"project": proj_uri}).json()["runs"]) == 2

    # Profiles write, list, and resolve inheritance.
    base_prof = "profile://acme/risk/dev/base"
    child_prof = "profile://acme/risk/dev/child"
    r = client.post(
        "/api/v1/profiles",
        json={
            "uri": base_prof,
            "spec": {
                "metadata": {"name": "base", "owner": "risk"},
                "authority": {"max_level": "L1_ANALYZE"},
                "evidence": {"mode": "strict"},
            },
            "message": "seed base profile",
        },
    )
    assert r.status_code == 200
    r = client.post(
        "/api/v1/profiles",
        json={
            "uri": child_prof,
            "spec": {
                "inheritance": {"parent": base_prof, "override_policy": "additive"},
                "metadata": {"name": "child"},
                "surfaces": {"allowed_surface_types": ["web"]},
            },
            "message": "seed child profile",
        },
    )
    assert r.status_code == 200
    assert client.get("/api/v1/profiles").status_code == 200
    res_prof = client.get("/api/v1/profiles/resolve", params={"uri": child_prof})
    assert res_prof.status_code == 200
    prof_doc = res_prof.json()["profile"]
    assert prof_doc["parent_uri"] == base_prof
    assert prof_doc["resolved"]["authority"]["max_level"] == "L1_ANALYZE"

    # Config-backed user-facing Apps CRUD under the project.
    app_uri = "app://acme/risk/dev/credit-qa/chat-web"
    r = client.post(
        "/api/v1/projects/apps",
        json={
            "app_uri": app_uri,
            "project_uri": proj_uri,
            "name": "Credit QA Chat",
            "description": "Web entry UI",
            "profile_uri": child_prof,
            "surfaces": ["web"],
            "entrypoints": ["POST /api/v1/runs"],
            "status": "active",
        },
    )
    assert r.status_code == 200
    assert r.json()["app"]["app_uri"] == app_uri

    r = client.get("/api/v1/projects/apps", params={"project_uri": proj_uri})
    assert r.status_code == 200
    assert len(r.json()["apps"]) == 1
    assert r.json()["apps"][0]["profile_uri"] == child_prof

    assert client.delete("/api/v1/projects/apps", params={"uri": app_uri}).status_code == 200
    assert client.delete("/api/v1/projects/apps", params={"uri": app_uri}).status_code == 404


def test_eval_config_assets_answers_saved_filters_progression_and_judges(env5c2):
    """Config editor, commit-on-save assets, save-answer-from-run, saved filters, progression, and 5C-2 judges."""
    auth = PasswordFileAuthProvider(users_file=env5c2["users_file"], session_secret=SECRET)
    ro_store = SqliteStore(env5c2["db_path"], create=False)
    sup = JobSupervisor(
        SqliteExecutionStore(env5c2["executions_db"]),
        work_dir=env5c2["tmp_path"] / "jobs",
        catalog_config=str(env5c2["cfg_path"]),
        catalog_cache=env5c2["tmp_path"] / "cache",
        evidence_db=env5c2["db_path"],
        runs_root=env5c2["runs_root"],
    )
    app = create_app(
        auth_provider=auth,
        catalog_source=env5c2["source"],
        catalog_cache=env5c2["tmp_path"] / "cache",
        evidence_store=ro_store,
        job_supervisor=sup,
    )
    client = _login_client(app)
    exp_uri = env5c2["exp_uri"]
    run_a, run_b = env5c2["run_ids"]

    try:
        # 1. GET & PUT /api/v1/evals/config.
        r = client.get("/api/v1/evals/config", params={"experiment": exp_uri})
        assert r.status_code == 200
        assert "Baseline QA" in r.json()["experiment_yaml"]

        bad_save = client.put("/api/v1/evals/config", json={"experiment": exp_uri})
        assert bad_save.status_code == 400
        bad_yaml = client.put(
            "/api/v1/evals/config",
            json={"experiment": exp_uri, "experiment_yaml": "kind: invalid-missing-fields"},
        )
        assert bad_yaml.status_code == 400

        valid_exp_yaml = yaml.safe_dump(
            {
                "kind": "agent-eval",
                "description": "Updated baseline QA",
                "inputs": [],
                "metrics": ["accuracy"],
                "project": env5c2["proj_uri"],
                "type": "qa",
            }
        )
        valid_sweep_yaml = yaml.safe_dump(
            {
                "experiment": exp_uri,
                "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
                "setups": [{"name": "s1", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
                "questions": [{"id": "q1", "prompt": "What was Q4 revenue?"}],
            }
        )
        saved_cfg = client.put(
            "/api/v1/evals/config",
            json={
                "experiment": exp_uri,
                "experiment_yaml": valid_exp_yaml,
                "sweep_yaml": valid_sweep_yaml,
                "message": "update baseline and sweep",
            },
        )
        assert saved_cfg.status_code == 200, saved_cfg.text
        assert saved_cfg.json()["lint"]["ok"] is True

        r2 = client.get("/api/v1/evals/config", params={"experiment": exp_uri})
        assert "Updated baseline QA" in r2.json()["experiment_yaml"]
        assert "questions:" in r2.json()["sweep_yaml"]

        # 2. Scoped assets commit-on-save (PUT & GET /api/v1/evals/assets).
        prompt_uri = "prompt://acme/risk/dev/credit-qa/baseline/system/v1.md"
        put_a = client.put(
            "/api/v1/evals/assets",
            json={"uri": prompt_uri, "content": "# System Prompt\nBe exact.", "message": "add system prompt"},
        )
        assert put_a.status_code == 200, put_a.text
        get_a = client.get("/api/v1/evals/assets", params={"uri": prompt_uri})
        assert get_a.status_code == 200
        assert "Be exact." in get_a.json()["content"]
        # Reject bad scheme on scoped assets.
        assert (
            client.put(
                "/api/v1/evals/assets", json={"uri": "dataset://acme/risk/dev/x.txt", "content": "x"}
            ).status_code
            == 400
        )

        # 3. Save Reference Answer from Run (POST /api/v1/evals/answers/from-run).
        ans_uri = "answer://acme/risk/dev/credit-qa/baseline/q1.txt"
        prom = client.post(
            "/api/v1/evals/answers/from-run",
            json={"run_id": run_a, "uri": ans_uri, "message": "gold answer from bot-a"},
        )
        assert prom.status_code == 200, prom.text
        assert prom.json()["run_id"] == run_a
        assert "42M USD" in client.get("/api/v1/evals/assets", params={"uri": ans_uri}).json()["content"]

        # 4. Catalog-backed Saved Filters CRUD.
        sf_create = client.post(
            "/api/v1/evals/saved-filters",
            json={
                "experiment": exp_uri,
                "name": "disagreements",
                "description": "Only human-judge disagreements",
                "filters": {"disagree": "true", "status": "completed"},
            },
        )
        assert sf_create.status_code == 200, sf_create.text
        sf_list = client.get("/api/v1/evals/saved-filters", params={"experiment": exp_uri})
        assert sf_list.status_code == 200
        assert [f["name"] for f in sf_list.json()["saved_filters"]] == ["disagreements"]
        sf_del = client.delete("/api/v1/evals/saved-filters/disagreements", params={"experiment": exp_uri})
        assert sf_del.status_code == 200
        assert client.get("/api/v1/evals/saved-filters", params={"experiment": exp_uri}).json()["saved_filters"] == []

        # 5. Judge Version Progression endpoint.
        prog = client.get("/api/v1/evals/judges/progression", params={"experiment": exp_uri})
        assert prog.status_code == 200
        rows = prog.json()["progression"]
        assert len(rows) >= 1
        assert rows[0]["metric_name"] == "accuracy"
        assert rows[0]["kappa"] == 1.0

        # 6. Extended judge job validation & execution (reference, agentic, elo).
        assert (
            client.post(
                "/api/v1/evals/judges",
                json={"run_ids": [run_a], "metric_name": "ref_bad", "mode": "reference"},
            ).status_code
            == 400
        )
        assert (
            client.post(
                "/api/v1/evals/judges",
                json={"run_ids": [run_a], "metric_name": "elo_bad", "mode": "elo"},
            ).status_code
            == 400
        )

        # Reference judge job (deterministic token F1 against saved answer:// URI).
        ref_enq = client.post(
            "/api/v1/evals/judges",
            json={
                "run_ids": [run_a, run_b],
                "metric_name": "ref_f1",
                "mode": "reference",
                "reference_uri": ans_uri,
            },
        )
        assert ref_enq.status_code == 202, ref_enq.text
        ref_exec = _wait_execution(client, ref_enq.json()["execution"]["execution_id"])
        assert ref_exec["status"] == "completed", ref_exec

        # Elo judge job (deterministic comparator when no model given).
        elo_enq = client.post(
            "/api/v1/evals/judges",
            json={
                "run_ids": [run_a, run_b],
                "metric_name": "elo_auto",
                "mode": "elo",
            },
        )
        assert elo_enq.status_code == 202, elo_enq.text
        elo_exec = _wait_execution(client, elo_enq.json()["execution"]["execution_id"])
        assert elo_exec["status"] == "completed", elo_exec
        assert elo_exec["result"]["count"] == 1

        # Agentic judge job (litellm mock; disable folder bundle staging since litellm takes file inputs only).
        ag_enq = client.post(
            "/api/v1/evals/judges",
            json={
                "run_ids": [run_a],
                "metric_name": "agentic_check",
                "mode": "agentic",
                "model": "openai/gpt-4o-mini",
                "backend": "litellm",
                "stage_candidate_bundle": False,
                "mock_response": json.dumps({"score": 0.9, "rationale": "Checked bundle"}),
            },
        )
        assert ag_enq.status_code == 202, ag_enq.text
        ag_exec = _wait_execution(client, ag_enq.json()["execution"]["execution_id"])
        assert ag_exec["status"] == "completed", ag_exec
    finally:
        sup.shutdown()


def test_phase5c2_broker_enforcement(env5c2):
    """PermissionBroker denials are enforced across projects/apps, assets, answers/from-run, and saved filters."""
    auth = PasswordFileAuthProvider(users_file=env5c2["users_file"], session_secret=SECRET)
    ro_store = SqliteStore(env5c2["db_path"], create=False)
    broker = SelectiveDenyBroker(
        [
            ("catalog.write", "project://acme/risk/dev/credit-qa"),
            ("evidence.bodies", env5c2["run_ids"][0]),
            ("catalog.read", "profile://acme/risk/dev/secret"),
        ]
    )
    app = create_app(
        auth_provider=auth,
        broker=broker,
        catalog_source=env5c2["source"],
        catalog_cache=env5c2["tmp_path"] / "cache",
        evidence_store=ro_store,
    )
    client = _login_client(app)

    # Denied catalog.write on project_uri blocks POST /api/v1/projects/apps.
    assert (
        client.post(
            "/api/v1/projects/apps",
            json={
                "app_uri": "app://acme/risk/dev/credit-qa/web",
                "project_uri": env5c2["proj_uri"],
                "name": "Web",
            },
        ).status_code
        == 403
    )

    # Denied evidence.bodies blocks POST /api/v1/evals/answers/from-run.
    assert (
        client.post(
            "/api/v1/evals/answers/from-run",
            json={"run_id": env5c2["run_ids"][0], "uri": "answer://acme/risk/dev/credit-qa/baseline/q1.txt"},
        ).status_code
        == 403
    )

    # Denied catalog.read on profile blocks GET /api/v1/profiles/resolve.
    assert client.get("/api/v1/profiles/resolve", params={"uri": "profile://acme/risk/dev/secret"}).status_code == 403


def test_phase5c2_adversarial_regressions(env5c2):
    """Regressions for MF-2..MF-6: project auth, parent profile deny, atomic config, scoping."""
    auth = PasswordFileAuthProvider(users_file=env5c2["users_file"], session_secret=SECRET)
    ro_store = SqliteStore(env5c2["db_path"], create=False)
    exp_uri = env5c2["exp_uri"]
    proj_uri = env5c2["proj_uri"]

    # 1. Seed a child profile whose parent is denied by the broker (MF-4).
    cat = Catalog.open(env5c2["source"])
    from provevi import write_profile

    base_prof = "profile://acme/risk/dev/secret-parent"
    child_prof = "profile://acme/risk/dev/public-child"
    write_profile(cat, base_prof, {"metadata": {"name": "secret"}, "authority": {"default_level": "L1_DRAFT"}})
    write_profile(
        cat,
        child_prof,
        {"inheritance": {"parent": base_prof, "override_policy": "additive"}, "metadata": {"name": "child"}},
    )

    # Seed a hidden project + hidden app to verify list filtering (MF-6).
    hidden_proj = "project://acme/risk/dev/hidden-proj"
    write_project(cat, hidden_proj, ProjectManifest(kind="agent", description="Hidden"))
    write_app(
        cat,
        "app://acme/risk/dev/credit-qa/visible-web",
        AppManifest(name="Visible", status="active"),
    )
    write_app(
        cat,
        "app://acme/risk/dev/credit-qa/secret-web",
        AppManifest(name="Secret", status="active"),
    )

    # Least-privilege broker: denies global "*" AND denies secret-parent, hidden-proj, secret-web, and blocked-exp!
    class ScopedOnlyBroker(AllowAllBroker):
        name = "scoped_only"

        def decide_action(self, req: ActionRequest) -> Grant:
            deny_reason: str | None = None
            if req.resource == "*":
                deny_reason = "global wildcard denied"
            elif "secret-parent" in req.resource or "hidden-proj" in req.resource or "secret-web" in req.resource:
                deny_reason = f"denied {req.resource}"
            elif "blocked-exp" in req.resource:
                deny_reason = f"denied {req.resource}"
            if deny_reason is not None:
                return Grant(
                    id="grant-scoped-deny",
                    uri=req.resource,
                    mode=req.action,
                    decision="deny",
                    reason=deny_reason,
                    expires_at=None,
                    policy="scoped_only",
                )
            return super().decide_action(req)

    sup = JobSupervisor(
        SqliteExecutionStore(env5c2["executions_db"]),
        work_dir=env5c2["tmp_path"] / "jobs2",
        catalog_config=str(env5c2["cfg_path"]),
        catalog_cache=env5c2["tmp_path"] / "cache",
        evidence_db=env5c2["db_path"],
        runs_root=env5c2["runs_root"],
    )
    app = create_app(
        auth_provider=auth,
        broker=ScopedOnlyBroker(),
        catalog_source=env5c2["source"],
        catalog_cache=env5c2["tmp_path"] / "cache",
        evidence_store=ro_store,
        job_supervisor=sup,
    )
    client = _login_client(app)

    try:
        # MF-4: resolving child profile whose parent is denied returns 403.
        assert client.get("/api/v1/profiles/resolve", params={"uri": child_prof}).status_code == 403

        # MF-6: list endpoints work for least-privilege principal and filter out denied items.
        r_projs = client.get("/api/v1/projects")
        assert r_projs.status_code == 200
        proj_uris = [p["uri"] for p in r_projs.json()["projects"]]
        assert proj_uri in proj_uris and hidden_proj not in proj_uris

        r_apps = client.get("/api/v1/projects/apps", params={"project_uri": proj_uri})
        assert r_apps.status_code == 200
        app_uris = [a["app_uri"] for a in r_apps.json()["apps"]]
        assert "app://acme/risk/dev/credit-qa/visible-web" in app_uris
        assert "app://acme/risk/dev/credit-qa/secret-web" not in app_uris

        # MF-6: scoped eval routes work without global "*" permission.
        assert client.get("/api/v1/evals/config", params={"experiment": exp_uri}).status_code == 200
        assert (
            client.put(
                "/api/v1/evals/assets",
                json={"uri": "prompt://acme/risk/dev/credit-qa/baseline/p.md", "content": "hello"},
            ).status_code
            == 200
        )
        assert (
            client.get(
                "/api/v1/evals/assets",
                params={"uri": "prompt://acme/risk/dev/credit-qa/baseline/p.md"},
            ).status_code
            == 200
        )
        assert client.get("/api/v1/evals/saved-filters", params={"experiment": exp_uri}).status_code == 200
        assert client.get("/api/v1/evals/judges/progression", params={"experiment": exp_uri}).status_code == 200

        # MF-5: PUT /api/v1/evals/config denies unauthorized sweep URI and does NOT partially write experiment.yaml.
        before_yaml = client.get("/api/v1/evals/config", params={"experiment": exp_uri}).json()["experiment_yaml"]
        bad_exp_yaml = yaml.safe_dump(
            {
                "kind": "agent-eval",
                "description": "SHOULD NOT BE WRITTEN",
                "inputs": [],
                "metrics": ["accuracy"],
                "project": proj_uri,
            }
        )
        unauthorized_sweep = yaml.safe_dump(
            {
                "experiment": "experiment://acme/risk/dev/credit-qa/blocked-exp",
                "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
                "setups": [{"name": "s1", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
                "questions": [{"id": "q1", "prompt": "hi"}],
            }
        )
        r_denied_cfg = client.put(
            "/api/v1/evals/config",
            json={"experiment": exp_uri, "experiment_yaml": bad_exp_yaml, "sweep_yaml": unauthorized_sweep},
        )
        assert r_denied_cfg.status_code == 403
        after_yaml = client.get("/api/v1/evals/config", params={"experiment": exp_uri}).json()["experiment_yaml"]
        assert after_yaml == before_yaml
        assert "SHOULD NOT BE WRITTEN" not in after_yaml

        # MF-2: POST /api/v1/runs preserves project: in dry_run and denies unauthorized project://.
        r_run_ok = client.post(
            "/api/v1/runs",
            json={
                "project": proj_uri,
                "run": {"org": "acme", "domain": "risk", "env": "dev"},
                "agent": {"name": "a", "backend": "litellm", "model": "openai/gpt-4o-mini", "prompt": "hi"},
                "dry_run": True,
            },
        )
        assert r_run_ok.status_code == 200, r_run_ok.text
        assert r_run_ok.json()["run_file"]["project"] == proj_uri

        r_run_deny = client.post(
            "/api/v1/runs",
            json={
                "project": hidden_proj,
                "run": {"org": "acme", "domain": "risk", "env": "dev"},
                "agent": {"name": "a", "backend": "litellm", "model": "openai/gpt-4o-mini", "prompt": "hi"},
                "dry_run": True,
            },
        )
        assert r_run_deny.status_code == 403
    finally:
        sup.shutdown()

    # MF-3: POST /api/v1/evals/sweeps denies unauthorized sweep.project.
    app2 = create_app(
        auth_provider=auth,
        broker=SelectiveDenyBroker([("run.create", hidden_proj)]),
        catalog_source=env5c2["source"],
        catalog_cache=env5c2["tmp_path"] / "cache",
        evidence_store=ro_store,
        job_supervisor=sup,
    )
    client2 = _login_client(app2)
    r_sw_deny = client2.post(
        "/api/v1/evals/sweeps",
        json={
            "sweep": {
                "project": hidden_proj,
                "run": {"org": "acme", "domain": "risk", "env": "dev"},
                "setups": [{"name": "s1", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
                "questions": [{"id": "q1", "prompt": "hi"}],
            }
        },
    )
    assert r_sw_deny.status_code == 403


def test_phase5c2_r2_adversarial_regressions(env5c2, tmp_path: Path):
    """Regressions for R2 MF-1..MF-4: rerun-spec, profile_pin, confinement, exp project/diff."""
    auth = PasswordFileAuthProvider(users_file=env5c2["users_file"], session_secret=SECRET)
    ro_store = SqliteStore(env5c2["db_path"], create=False)
    proj_uri = env5c2["proj_uri"]
    exp_uri = env5c2["exp_uri"]

    # MF-1 (R2): rerun-spec preserves project_uri and does not emit a user-facing 5-seg app_uri as app:.
    w_store = SqliteStore(env5c2["db_path"], create=True)
    run_id = "run-20261207T123000Z-a1b2c3d4"
    r_dir = env5c2["runs_root"] / run_id
    w = w_store.open_run(run_id, r_dir / "evidence")
    e0 = EvidenceEvent(
        run_id=run_id,
        seq=0,
        time="2026-12-07T12:30:00.000000Z",
        type="run_created",
        component="provrun",
        actor="alice@acme.example",
        data={
            "org": "acme",
            "domain": "risk",
            "env": "dev",
            "agent": "analyst",
            "project": proj_uri,
            "project_sha256": "c" * 64,
            "app_instance": "app://acme/risk/dev/credit-qa/portal",
        },
    )
    w.append(e0.line())
    e1 = EvidenceEvent(
        run_id=run_id,
        seq=1,
        time="2026-12-07T12:30:01.000000Z",
        type="run_completed",
        component="provrun",
        actor="alice@acme.example",
        data={"status": "completed"},
        prev=sha256_bytes(e0.line().encode()),
    )
    w.append(e1.line())
    w.seal(
        {
            "run_id": run_id,
            "events": 2,
            "last": sha256_bytes(e1.line().encode()),
            "complete": True,
            "payloads": [],
        }
    )

    # Also test MF-2 (R2): POST /api/v1/projects/apps denies unauthorized profile_pin and mismatched profile_pin.
    secret_prof = "profile://acme/risk/dev/secret-pin-prof"
    fake_repo = tmp_path / "fake_repo"
    tour_script = fake_repo / "tours" / "provcat-tutorial" / "run.sh"
    tour_script.parent.mkdir(parents=True, exist_ok=True)
    tour_script.write_text("#!/usr/bin/env bash\necho ok\n", encoding="utf-8")
    sup = JobSupervisor(
        SqliteExecutionStore(env5c2["tmp_path"] / "executions_r2.db"),
        work_dir=env5c2["tmp_path"] / "job_logs_r2",
        catalog_config=str(env5c2["cfg_path"]),
        catalog_cache=env5c2["tmp_path"] / "cache",
        evidence_db=env5c2["db_path"],
        runs_root=env5c2["runs_root"],
        repo_root=fake_repo,
    )
    try:
        app = create_app(
            auth_provider=auth,
            broker=SelectiveDenyBroker([("catalog.read", secret_prof)]),
            catalog_source=env5c2["source"],
            catalog_cache=env5c2["tmp_path"] / "cache",
            evidence_store=ro_store,
            job_supervisor=sup,
        )
        client = _login_client(app)

        # MF-1 (R2): rerun-spec emits project: and 5-segment user-facing app:
        r_rerun = client.get(f"/api/v1/runs/{run_id}/rerun-spec")
        assert r_rerun.status_code == 200, r_rerun.text
        rf_doc = r_rerun.json()["run_file"]
        assert rf_doc["project"] == proj_uri
        assert rf_doc["app"] == "app://acme/risk/dev/credit-qa/portal"

        # MF-2 (R2): unauthorized profile_pin with profile_uri=None is rejected with 403
        r_pin_deny = client.post(
            "/api/v1/projects/apps",
            json={
                "app_uri": "app://acme/risk/dev/credit-qa/pin-test",
                "project_uri": proj_uri,
                "name": "Pin Test",
                "profile_pin": f"{secret_prof}?at=commit:abc123",
            },
        )
        assert r_pin_deny.status_code == 403

        # MF-2 (R2) + MF-1 (R3): matching profile_uri + pinned profile_pin succeeds with HTTP 200
        r_pin_ok = client.post(
            "/api/v1/projects/apps",
            json={
                "app_uri": "app://acme/risk/dev/credit-qa/pin-ok",
                "project_uri": proj_uri,
                "name": "Pin OK",
                "profile_uri": "profile://acme/risk/dev/p1",
                "profile_pin": "profile://acme/risk/dev/p1?at=commit:abc123",
            },
        )
        assert r_pin_ok.status_code == 200, r_pin_ok.text
        assert r_pin_ok.json()["app"]["profile_uri"] == "profile://acme/risk/dev/p1"
        assert r_pin_ok.json()["app"]["profile_pin"] == "profile://acme/risk/dev/p1?at=commit:abc123"

        # MF-2 (R2): mismatched profile_pin vs profile_uri is rejected with 400
        r_pin_mismatch = client.post(
            "/api/v1/projects/apps",
            json={
                "app_uri": "app://acme/risk/dev/credit-qa/pin-test",
                "project_uri": proj_uri,
                "name": "Pin Test",
                "profile_uri": "profile://acme/risk/dev/p1",
                "profile_pin": "profile://acme/risk/dev/p2?at=commit:abc123",
            },
        )
        assert r_pin_mismatch.status_code == 400

        # MF-2 (R3): POST /api/v1/tours/{tour_id}/run accepts project:// URIs from project detail pages
        r_reg_tours = client.post("/api/v1/projects/tours", json={"org": "acme", "env": "dev"})
        assert r_reg_tours.status_code == 200, r_reg_tours.text
        r_tour_proj = client.post(
            "/api/v1/tours/provcat-tutorial/run",
            json={"online": False, "project_uri": "project://acme/tours/dev/provcat-tutorial"},
        )
        assert r_tour_proj.status_code == 202, r_tour_proj.text
        assert r_tour_proj.json()["execution"]["app_uri"] == "project://acme/tours/dev/provcat-tutorial"
        # Omitted owner discovers registered project:// tour via list_projects()
        r_tour_auto = client.post("/api/v1/tours/provcat-tutorial/run", json={"online": False})
        assert r_tour_auto.status_code == 202, r_tour_auto.text
        assert r_tour_auto.json()["execution"]["app_uri"] == "project://acme/tours/dev/provcat-tutorial"

        # MF-4 (R2): POST /api/v1/experiments persists project and GET /api/v1/experiments/diff diffs project
        exp_diff_uri = "experiment://acme/risk/dev/credit-qa/diff-proj"
        r_exp1 = client.post(
            "/api/v1/experiments",
            json={
                "uri": exp_diff_uri,
                "kind": "agent-eval",
                "description": "v1",
                "project": proj_uri,
                "metrics": ["accuracy"],
                "message": "v1 with project",
            },
        )
        assert r_exp1.status_code == 200, r_exp1.text
        assert r_exp1.json()["experiment"]["project"] == proj_uri
        pin1 = r_exp1.json()["pin"]

        # Mismatched experiment.project is rejected with 400 under strict project ownership.
        r_mismatch = client.post(
            "/api/v1/experiments",
            json={
                "uri": exp_diff_uri,
                "kind": "agent-eval",
                "description": "v2",
                "project": "project://acme/risk/dev/other-proj",
                "metrics": ["accuracy"],
                "message": "v2 with mismatched project",
            },
        )
        assert r_mismatch.status_code == 400

        other_exp_uri = "experiment://acme/risk/dev/other-proj/diff-proj"
        r_exp2 = client.post(
            "/api/v1/experiments",
            json={
                "uri": other_exp_uri,
                "kind": "agent-eval",
                "description": "v2",
                "project": "project://acme/risk/dev/other-proj",
                "metrics": ["accuracy"],
                "message": "v2 in other project",
            },
        )
        assert r_exp2.status_code == 200, r_exp2.text
        pin2 = r_exp2.json()["pin"]

        r_diff = client.get("/api/v1/experiments/diff", params={"left_pin": pin1, "right_pin": pin2})
        assert r_diff.status_code == 200, r_diff.text
        diff_fields = {c["field"]: c for c in r_diff.json()["changes"]}
        assert "project" in diff_fields
        assert diff_fields["project"]["left"] == proj_uri
        assert diff_fields["project"]["right"] == "project://acme/risk/dev/other-proj"

        # Legacy 4-segment app:// as Experiment.project is rejected with 400
        r_bad_proj = client.post(
            "/api/v1/experiments",
            json={
                "uri": exp_diff_uri,
                "kind": "agent-eval",
                "description": "bad",
                "project": "app://acme/risk/dev/other",
            },
        )
        assert r_bad_proj.status_code == 400

        # MF-3 (R2): unrooted file:// entry overrides on child paths are blocked
        raw_cfg = env5c2["source"].raw()
        raw_cfg.setdefault("stores", {})["unrooted-local"] = {"driver": "file"}
        raw_cfg.setdefault("entries", {})[f"{exp_uri}/sweep.yaml"] = {
            "target": f"unrooted-local://{tmp_path}/leaked-sweep.yaml"
        }
        raw_cfg["entries"]["profile://acme/risk/dev/evil-prof/profile.yaml"] = {
            "target": f"unrooted-local://{tmp_path}/evil-profile.yaml"
        }
        env5c2["source"].save(raw_cfg)

        r_bad_cfg = client.get("/api/v1/evals/config", params={"experiment": exp_uri})
        assert r_bad_cfg.status_code == 403

        r_bad_prof = client.post(
            "/api/v1/profiles",
            json={
                "uri": "profile://acme/risk/dev/evil-prof",
                "spec": {"metadata": {"name": "evil"}},
            },
        )
        assert r_bad_prof.status_code == 403
        assert not (tmp_path / "evil-profile.yaml").exists()

        # MF-1/MF-2/MF-3 (R4): strict URI validation, malformed profile_uri/profile_pin -> 400 (not 500),
        # selector bypass blocked on projects/apps & profiles, and arbitrary .yaml filename rejected.
        for bad_prof in ("profile://acme/../bad", "profile://acme/p#frag", "profile://acme/p?foo=bar"):
            r_m1 = client.post(
                "/api/v1/projects/apps",
                json={
                    "app_uri": "app://acme/risk/dev/credit-qa/malformed",
                    "project_uri": proj_uri,
                    "name": "Malformed",
                    "profile_uri": bad_prof,
                },
            )
            assert r_m1.status_code == 400, r_m1.text
            r_m2 = client.post(
                "/api/v1/projects/apps",
                json={
                    "app_uri": "app://acme/risk/dev/credit-qa/malformed",
                    "project_uri": proj_uri,
                    "name": "Malformed",
                    "profile_pin": bad_prof,
                },
            )
            assert r_m2.status_code == 400, r_m2.text

        # Selector on app_uri / project_uri / DELETE uri is rejected with 400 (cannot bypass broker).
        r_sel_app = client.post(
            "/api/v1/projects/apps",
            json={
                "app_uri": "app://acme/risk/dev/credit-qa/pin-ok?at=branch:main",
                "project_uri": proj_uri,
                "name": "Bypass",
            },
        )
        assert r_sel_app.status_code == 400
        r_sel_del = client.delete(
            "/api/v1/projects/apps",
            params={"uri": "app://acme/risk/dev/credit-qa/pin-ok?at=branch:main"},
        )
        assert r_sel_del.status_code == 400

        # Arbitrary non-profile.yaml filename and org-root profile.yaml are rejected with 400.
        assert (
            client.post(
                "/api/v1/profiles",
                json={"uri": "profile://acme/risk/dev/prod-base/any.yaml", "spec": {"metadata": {"name": "x"}}},
            ).status_code
            == 400
        )
        assert (
            client.post(
                "/api/v1/profiles",
                json={"uri": "profile://acme/profile.yaml", "spec": {"metadata": {"name": "x"}}},
            ).status_code
            == 400
        )
    finally:
        sup.shutdown()

    # MF-3 (R4): exact-match broker deny on folder URI cannot be bypassed via ?at= or /profile.yaml.
    from provevi import write_profile

    cat_r4 = Catalog.open(env5c2["source"])
    locked_prof = "profile://acme/risk/dev/locked-base"
    locked_pin, _ = write_profile(
        cat_r4,
        locked_prof,
        {"metadata": {"name": "locked-base"}, "authority": {"default_level": "L1_DRAFT"}},
    )
    child_locked = "profile://acme/risk/dev/child-of-locked"
    write_profile(
        cat_r4,
        child_locked,
        {"metadata": {"name": "child-locked"}, "inheritance": {"parent": locked_pin}},
    )

    class ExactDenyBroker(AllowAllBroker):
        name = "exact_deny"

        def __init__(self, denied: set[tuple[str, str]]) -> None:
            super().__init__()
            self._denied = denied

        def decide_action(self, req: ActionRequest) -> Grant:
            if (req.action, req.resource) in self._denied:
                return Grant(
                    id="grant-exact-deny",
                    uri=req.resource,
                    mode=req.action,
                    decision="deny",
                    reason=f"exact deny {req.action} {req.resource}",
                    expires_at=None,
                    policy="exact_deny",
                )
            return super().decide_action(req)

    app_exact = create_app(
        auth_provider=auth,
        broker=ExactDenyBroker(
            {
                ("catalog.read", locked_prof),
                ("catalog.write", locked_prof),
            }
        ),
        catalog_source=env5c2["source"],
        catalog_cache=env5c2["tmp_path"] / "cache",
        evidence_store=ro_store,
    )
    c_exact = _login_client(app_exact)
    assert c_exact.get("/api/v1/profiles/resolve", params={"uri": f"{locked_prof}?at=branch:main"}).status_code == 403
    assert c_exact.get("/api/v1/profiles/resolve", params={"uri": f"{locked_prof}/profile.yaml"}).status_code == 403
    assert c_exact.get("/api/v1/profiles/resolve", params={"uri": child_locked}).status_code == 403
    assert (
        c_exact.post(
            "/api/v1/profiles",
            json={"uri": f"{locked_prof}/profile.yaml", "spec": {"metadata": {"name": "overwrite"}}},
        ).status_code
        == 403
    )


def test_seed_demo_includes_projects_and_profiles(tmp_path: Path):
    """Regression for R2 MF-5: seed_demo seeds profile:// scheme, base+child profiles, and projects:."""
    from moto.server import ThreadedMotoServer

    from provui import seed_demo

    server = ThreadedMotoServer(ip_address="127.0.0.1", port=0)
    server.start()
    try:
        host, port = server.get_host_and_port()
        demo_summary = seed_demo(tmp_path / "demo_r2", s3_endpoint=f"http://{host}:{port}", org="acme", env="dev")
    finally:
        server.stop()
    assert "project://acme/risk/dev/credit-qa" in demo_summary["projects"]
    assert "profile://acme/platform/dev/enterprise-base" in demo_summary["profiles"]
    assert "profile://acme/risk/dev/revenue-portal" in demo_summary["profiles"]
    assert "experiment://acme/risk/dev/credit-qa/baseline" in demo_summary["experiments"]


def test_phase5c2_provui_branch_coverage(env5c2, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Cover edge error branches across tours, noun_api, jobs_api, catalog_api, eval_api, and worker."""
    import argparse
    import asyncio
    from types import SimpleNamespace

    from fastapi import HTTPException

    from provcat import Uri
    from provui import catalog_api, eval_api, noun_api
    from provui.tours import list_tours, tour_project_uri
    from provui.worker import _execute_judge_job

    # 1. tours.py:167
    with pytest.raises(ValueError, match="invalid org segment"):
        tour_project_uri(list_tours()[0], org="BAD!")

    # 2. Resource extractor helper branches (catalog_api, eval_api, noun_api)
    def _fake_req(params: dict[str, str] | None = None, body: dict | None = None, org: str | None = None):
        raw_body = json.dumps(body or {}).encode("utf-8")

        async def _body():
            return raw_body

        st = SimpleNamespace(principal=SimpleNamespace(org=org) if org is not None else None)
        return SimpleNamespace(query_params=params or {}, state=st, body=_body)

    assert noun_api._project_uri_resource(_fake_req({})) == "*"
    assert noun_api._project_uri_resource(_fake_req({"uri": "dataset://acme/bad"})) == "dataset://acme/bad"

    assert asyncio.run(catalog_api._project_query_resource(_fake_req({}, org="acme"))) == "app://acme/*"
    assert asyncio.run(catalog_api._project_query_resource(_fake_req({}, org=None))) == "app://*"
    assert asyncio.run(catalog_api._projects_list_resource(_fake_req({"prefix": "project://acme/risk"}))) == (
        "project://acme/risk"
    )
    assert asyncio.run(catalog_api._projects_list_resource(_fake_req({"tenant": "acme"}))) == "project://acme/*"
    assert asyncio.run(catalog_api._projects_list_resource(_fake_req({}, org=None))) == "project://*"
    assert asyncio.run(catalog_api._profiles_list_resource(_fake_req({"tenant": "acme"}))) == "profile://acme/*"
    assert asyncio.run(catalog_api._profiles_list_resource(_fake_req({}, org=None))) == "profile://*"
    assert asyncio.run(catalog_api._project_app_body_resource(_fake_req(body={}))) == "app://*"
    assert asyncio.run(catalog_api._register_project_tours_resource(_fake_req(body={"org": "BAD!"}))) == "project://*"

    assert eval_api._eval_exp_query_resource(_fake_req({})) == "*"
    assert asyncio.run(eval_api._eval_exp_body_resource(_fake_req(body={}))) == "*"
    assert eval_api._eval_uri_query_resource(_fake_req({})) == "*"
    assert asyncio.run(eval_api._eval_uri_body_resource(_fake_req(body={}))) == "*"

    # catalog_api._strict_selectorless_uri edge checks (scheme, segmentless, selector)
    with pytest.raises(HTTPException) as exc1:
        catalog_api._strict_selectorless_uri("dataset://acme/x", schemes=("app",), label="app_uri")
    assert exc1.value.status_code == 400
    with pytest.raises(HTTPException) as exc2:
        catalog_api._strict_selectorless_uri("app://acme", schemes=("app",), label="app_uri")
    assert exc2.value.status_code == 400
    orig_parse = catalog_api.parse
    monkeypatch.setattr(
        catalog_api,
        "parse",
        lambda _s: Uri(scheme="app", authority="acme", segments=("x",), selector="branch:main"),
    )
    try:
        with pytest.raises(HTTPException) as exc3:
            catalog_api._strict_selectorless_uri("app://acme/x", schemes=("app",), label="app_uri")
        assert exc3.value.status_code == 400
    finally:
        monkeypatch.setattr(catalog_api, "parse", orig_parse)

    # 3. API route branch coverage on writable & read-only/no-evidence apps
    auth = PasswordFileAuthProvider(users_file=env5c2["users_file"], session_secret=SECRET)
    ro_store = SqliteStore(env5c2["db_path"], create=False)
    proj_uri = env5c2["proj_uri"]
    exp_uri = env5c2["exp_uri"]

    # App with read-only config source & no evidence_store
    ro_source = YamlConfig(env5c2["cfg_path"], writable=False)
    app_no_ev = create_app(
        auth_provider=auth,
        broker=AllowAllBroker(),
        catalog_source=ro_source,
        catalog_cache=env5c2["tmp_path"] / "cache",
        evidence_store=None,
    )
    c_no_ev = _login_client(app_no_ev)
    assert c_no_ev.get("/api/v1/projects/runs", params={"uri": proj_uri}).json()["configured"] is False
    # Apps are config-backed: GET succeeds with read-only YamlConfig even without evidence_store; writes return 400.
    write_app(env5c2["source"], "app://acme/risk/dev/credit-qa/existing-ro", AppManifest(name="Existing RO"))
    assert c_no_ev.get("/api/v1/projects/apps").json()["configured"] is True
    assert (
        c_no_ev.post(
            "/api/v1/projects/apps",
            json={"app_uri": "app://acme/risk/dev/credit-qa/x", "project_uri": proj_uri, "name": "x"},
        ).status_code
        == 400
    )
    assert c_no_ev.delete("/api/v1/projects/apps", params={"uri": "app://acme/risk/dev/credit-qa/x"}).status_code == 404
    assert (
        c_no_ev.delete("/api/v1/projects/apps", params={"uri": "app://acme/risk/dev/credit-qa/existing-ro"}).status_code
        == 400
    )
    # EmptyConfig returns configured=False for apps list, 404 for show, and 400 for writes/deletes.
    app_empty_cfg = create_app(
        auth_provider=auth,
        broker=AllowAllBroker(),
        catalog_source=EmptyConfig(),
        catalog_cache=env5c2["tmp_path"] / "cache",
        evidence_store=None,
    )
    c_empty_cfg = _login_client(app_empty_cfg)
    assert c_empty_cfg.get("/api/v1/projects/apps").json()["configured"] is False
    assert (
        c_empty_cfg.get("/api/v1/projects/apps/show", params={"uri": "app://acme/risk/dev/credit-qa/x"}).status_code
        == 404
    )
    assert (
        c_empty_cfg.post(
            "/api/v1/projects/apps",
            json={"app_uri": "app://acme/risk/dev/credit-qa/x", "name": "x"},
        ).status_code
        == 400
    )
    assert (
        c_empty_cfg.delete("/api/v1/projects/apps", params={"uri": "app://acme/risk/dev/credit-qa/x"}).status_code
        == 400
    )
    assert c_no_ev.post(
        "/api/v1/projects", json={"uri": proj_uri, "kind": "agent", "description": "x"}
    ).status_code == (400)
    assert c_no_ev.delete("/api/v1/projects", params={"uri": proj_uri}).status_code == 400
    assert c_no_ev.post("/api/v1/projects/tours", json={"org": "acme"}).status_code == 400

    # Writable app with supervisor + selective denies + read-only catalog store entries
    raw_cfg = env5c2["source"].raw()
    raw_cfg["stores"]["ro-gh"] = {"driver": "github"}
    raw_cfg["stores"]["unrooted-sw"] = {"driver": "file"}
    raw_cfg.setdefault("entries", {})["experiment://acme/risk/dev/credit-qa/ro-exp"] = {
        "target": "ro-gh://owner/repo/main/ro-exp"
    }
    raw_cfg["entries"][f"{exp_uri}/ro-only-exp"] = {"target": "ro-gh://owner/repo/main/ro-only"}
    raw_cfg["entries"]["prompt://acme/risk/dev/credit-qa/ro/p.md"] = {"target": "ro-gh://owner/repo/main/p.md"}
    raw_cfg["entries"]["answer://acme/risk/dev/credit-qa/ro/a.md"] = {"target": "ro-gh://owner/repo/main/a.md"}
    raw_cfg["entries"]["profile://acme/risk/dev/ro-folder"] = {"target": "ro-gh://owner/repo/main/ro-prof"}
    raw_cfg["entries"]["profile://acme/risk/dev/ro-file/profile.yaml"] = {
        "target": "ro-gh://owner/repo/main/ro-prof/profile.yaml"
    }
    raw_cfg["entries"]["experiment://acme/risk/dev/credit-qa/ro-child-exp/experiment.yaml"] = {
        "target": "ro-gh://owner/repo/main/ro-child/experiment.yaml"
    }
    raw_cfg["entries"]["experiment://acme/risk/dev/credit-qa/ro-child-sw/sweep.yaml"] = {
        "target": "ro-gh://owner/repo/main/ro-child/sweep.yaml"
    }
    raw_cfg["entries"]["experiment://acme/risk/dev/credit-qa/ro-sf/saved_filters/f1.yaml"] = {
        "target": "ro-gh://owner/repo/main/ro-sf/f1.yaml"
    }
    raw_cfg["entries"]["prompt://acme/risk/dev/unrooted.txt"] = {"target": f"unrooted-sw://{tmp_path}/u.txt"}
    env5c2["source"].save(raw_cfg)

    sup = JobSupervisor(
        SqliteExecutionStore(tmp_path / "cov_executions.db"),
        work_dir=tmp_path / "cov_work",
        catalog_config=str(env5c2["cfg_path"]),
        catalog_cache=env5c2["tmp_path"] / "cache",
        evidence_db=env5c2["db_path"],
        runs_root=env5c2["runs_root"],
    )
    try:
        app_cov = create_app(
            auth_provider=auth,
            broker=SelectiveDenyBroker(
                [
                    ("catalog.write", "project://acme/tours/dev/provrun"),
                    ("catalog.read", "profile://acme/risk/dev/denied-prof"),
                    ("catalog.delete", "project://acme/risk/dev/credit-qa"),
                ]
            ),
            catalog_source=env5c2["source"],
            catalog_cache=env5c2["tmp_path"] / "cache",
            evidence_store=ro_store,
            job_supervisor=sup,
        )
        client = _login_client(app_cov)

        # jobs_api.py:146 (YAML run with project:) & 924 (conflicting tour project_uri + app_uri)
        r_yaml_proj = client.post(
            "/api/v1/runs",
            json={
                "yaml": yaml.safe_dump(
                    {
                        "project": proj_uri,
                        "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice@acme.local"},
                        "agent": {"name": "a", "backend": "litellm", "model": "openai/gpt-4o-mini", "prompt": "hi"},
                    }
                ),
                "dry_run": True,
            },
        )
        assert r_yaml_proj.status_code == 200, r_yaml_proj.text
        assert (
            client.post(
                "/api/v1/tours/provcat-tutorial/run",
                json={
                    "project_uri": "app://acme/tours/dev/other",
                },
            ).status_code
            == 400
        )

        # catalog_api.py project/tour/app/profile error branches
        assert client.get("/api/v1/projects/show", params={"uri": "dataset://acme/x"}).status_code == 400
        assert client.delete("/api/v1/projects", params={"uri": "dataset://acme/x"}).status_code == 400
        assert client.post("/api/v1/projects/tours", json={"tour_ids": []}).status_code == 400
        assert client.post("/api/v1/projects/tours", json={"tour_ids": ["nonexistent"]}).status_code == 404
        assert client.post("/api/v1/projects/tours", json={"org": "BAD!", "tour_ids": ["provcat"]}).status_code == 400
        assert client.post("/api/v1/projects/tours", json={"tour_ids": ["provrun", "provrun"]}).status_code == 403
        # Denied profile_uri, bad profile_pin scheme & segmentless profile_pin
        assert (
            client.post(
                "/api/v1/projects/apps",
                json={
                    "app_uri": "app://acme/risk/dev/credit-qa/cov1",
                    "project_uri": proj_uri,
                    "name": "cov1",
                    "profile_uri": "profile://acme/risk/dev/denied-prof",
                },
            ).status_code
            == 403
        )
        assert (
            client.post(
                "/api/v1/projects/apps",
                json={
                    "app_uri": "app://acme/risk/dev/credit-qa/cov1",
                    "project_uri": proj_uri,
                    "name": "cov1",
                    "profile_pin": "dataset://acme/x",
                },
            ).status_code
            == 400
        )
        assert (
            client.post(
                "/api/v1/projects/apps",
                json={
                    "app_uri": "app://acme/risk/dev/credit-qa/cov1",
                    "project_uri": proj_uri,
                    "name": "cov1",
                    "profile_pin": "profile://acme",
                },
            ).status_code
            == 400
        )
        # Seed app then deny DELETE via project_uri delete deny (line 1907)
        assert (
            client.post(
                "/api/v1/projects/apps",
                json={"app_uri": "app://acme/risk/dev/credit-qa/del-deny", "project_uri": proj_uri, "name": "d"},
            ).status_code
            == 200
        )
        assert (
            client.delete("/api/v1/projects/apps", params={"uri": "app://acme/risk/dev/credit-qa/del-deny"}).status_code
            == 403
        )

        # Broker denies app_uri write/delete inside handler (lines 1830, 1897) when @require sees different resource
        class _SecondCallDenyBroker(AllowAllBroker):
            name = "second_call_deny"

            def __init__(self) -> None:
                super().__init__()
                self._counts: dict[str, int] = {}

            def decide_action(self, req: ActionRequest) -> Grant:
                key = f"{req.action}:{req.resource}"
                self._counts[key] = self._counts.get(key, 0) + 1
                if self._counts[key] >= 2 and "deny-2nd" in req.resource:
                    return Grant(
                        id="g-2nd",
                        uri=req.resource,
                        mode=req.action,
                        decision="deny",
                        reason="2nd call denied",
                        expires_at=None,
                        policy="second_call_deny",
                    )
                return super().decide_action(req)

        app_2nd = create_app(
            auth_provider=auth,
            broker=_SecondCallDenyBroker(),
            catalog_source=env5c2["source"],
            catalog_cache=env5c2["tmp_path"] / "cache",
            evidence_store=ro_store,
        )
        c_2nd = _login_client(app_2nd)
        assert (
            c_2nd.post(
                "/api/v1/projects/apps",
                json={"app_uri": "app://acme/risk/dev/credit-qa/deny-2nd", "project_uri": proj_uri, "name": "d"},
            ).status_code
            == 403
        )
        assert (
            c_2nd.delete("/api/v1/projects/apps", params={"uri": "app://acme/risk/dev/credit-qa/deny-2nd"}).status_code
            == 403
        )

        # POST /profiles selector, read-only folder, read-only file
        assert (
            client.post(
                "/api/v1/profiles",
                json={"uri": "profile://acme/risk/dev/p1?at=branch:main", "spec": {"metadata": {"name": "p1"}}},
            ).status_code
            == 400
        )
        assert (
            client.post(
                "/api/v1/profiles",
                json={"uri": "profile://acme/risk/dev/ro-folder", "spec": {"metadata": {"name": "ro"}}},
            ).status_code
            == 400
        )
        assert (
            client.post(
                "/api/v1/profiles",
                json={"uri": "profile://acme/risk/dev/ro-file", "spec": {"metadata": {"name": "ro"}}},
            ).status_code
            == 400
        )

        # eval_api.py branches: sweep confinement error (283-284)
        assert (
            client.post(
                "/api/v1/evals/lint",
                json={
                    "sweep": {
                        "experiment": exp_uri,
                        "run": {"org": "acme", "domain": "risk", "env": "dev"},
                        "setups": [
                            {
                                "name": "s1",
                                "backend": "litellm",
                                "model": "openai/gpt-4o-mini",
                            }
                        ],
                        "questions": [{"id": "q1", "prompt": "hi", "inputs": ["file:///etc/passwd"]}],
                    }
                },
            ).status_code
            == 400
        )

        # GET /config on missing experiment (2448-2449)
        r_miss_cfg = client.get(
            "/api/v1/evals/config", params={"experiment": "experiment://acme/risk/dev/credit-qa/none"}
        )
        assert r_miss_cfg.status_code == 200 and r_miss_cfg.json()["experiment_yaml"] == ""

        # PUT /config read-only folder / read-only experiment.yaml / read-only sweep.yaml / oversized / failed lint
        assert (
            client.put(
                "/api/v1/evals/config",
                json={"experiment": "experiment://acme/risk/dev/credit-qa/ro-exp", "experiment_yaml": "kind: ml\n"},
            ).status_code
            == 400
        )
        assert (
            client.put(
                "/api/v1/evals/config",
                json={
                    "experiment": "experiment://acme/risk/dev/credit-qa/ro-child-exp",
                    "experiment_yaml": "kind: ml\n",
                },
            ).status_code
            == 400
        )
        assert (
            client.put(
                "/api/v1/evals/config",
                json={
                    "experiment": "experiment://acme/risk/dev/credit-qa/ro-child-sw",
                    "sweep_yaml": "setups: []\n",
                },
            ).status_code
            == 400
        )
        big_text = "x" * (512 * 1024 + 10)
        assert (
            client.put("/api/v1/evals/config", json={"experiment": exp_uri, "experiment_yaml": big_text}).status_code
            == 413
        )
        assert (
            client.put("/api/v1/evals/config", json={"experiment": exp_uri, "sweep_yaml": big_text}).status_code == 413
        )
        assert (
            client.put("/api/v1/evals/config", json={"experiment": exp_uri, "sweep_yaml": "setups: []\n"}).status_code
            == 400
        )

        # GET/PUT /assets validation, oversized, read-only, _commit_if_supported pin fallback
        assert client.get("/api/v1/evals/assets", params={"uri": "prompt://acme/a\nb"}).status_code == 400
        assert client.get("/api/v1/evals/assets", params={"uri": "prompt://acme/../x"}).status_code == 400
        assert client.get("/api/v1/evals/assets", params={"uri": "dataset://acme/x"}).status_code == 400
        big_asset = env5c2["tmp_path"] / "store" / "prompts" / "acme" / "risk" / "dev" / "credit-qa" / "big.md"
        big_asset.parent.mkdir(parents=True, exist_ok=True)
        big_asset.write_text(big_text, encoding="utf-8")
        assert (
            client.get("/api/v1/evals/assets", params={"uri": "prompt://acme/risk/dev/credit-qa/big.md"}).status_code
            == 413
        )
        assert client.put("/api/v1/evals/assets", json={"uri": "prompt://acme/a\nb", "content": "x"}).status_code == 400
        assert client.put("/api/v1/evals/assets", json={"uri": "prompt://acme/../x", "content": "x"}).status_code == 400
        assert (
            client.put(
                "/api/v1/evals/assets", json={"uri": "prompt://acme/risk/dev/p.md?at=branch:main", "content": "x"}
            ).status_code
            == 400
        )
        assert client.put("/api/v1/evals/assets", json={"uri": "prompt://acme", "content": "x"}).status_code == 400
        assert (
            client.put(
                "/api/v1/evals/assets", json={"uri": "prompt://acme/risk/dev/credit-qa/ok.md", "content": big_text}
            ).status_code
            == 413
        )
        assert (
            client.put(
                "/api/v1/evals/assets", json={"uri": "prompt://acme/risk/dev/credit-qa/ro/p.md", "content": "x"}
            ).status_code
            == 400
        )
        # _commit_if_supported pin fallback on an unversioned file store (lines 2450-2453)
        unver_root = env5c2["tmp_path"] / "unver_store"
        unver_root.mkdir(parents=True, exist_ok=True)
        cfg_unver = env5c2["source"].raw()
        cfg_unver["stores"]["local-unver"] = {"driver": "file", "root": str(unver_root), "versioned": False}
        cfg_unver.setdefault("entries", {})["prompt://acme/risk/dev/credit-qa/unver"] = {
            "target": "local-unver:///unver"
        }
        cfg_unver["entries"]["prompt://acme/risk/dev/credit-qa/unver/fb.md"] = {"target": "local-unver:///unver/fb.md"}
        env5c2["source"].save(cfg_unver)
        orig_pin = Catalog.pin
        monkeypatch.setattr(Catalog, "pin", lambda *_a, **_kw: (_ for _ in ()).throw(RuntimeError("pin boom")))
        try:
            r_pin_fb = client.put(
                "/api/v1/evals/assets",
                json={"uri": "prompt://acme/risk/dev/credit-qa/unver/fb.md", "content": "ok"},
            )
            assert (
                r_pin_fb.status_code == 200
                and r_pin_fb.json()["pinned"] == "prompt://acme/risk/dev/credit-qa/unver/fb.md"
            )
        finally:
            monkeypatch.setattr(Catalog, "pin", orig_pin)

        # POST /answers/from-run: read-only target, run with pinned_bundle, run missing output/response.txt
        r1 = env5c2["run_ids"][0]
        assert (
            client.post(
                "/api/v1/evals/answers/from-run",
                json={"run_id": r1, "uri": "answer://acme/risk/dev/credit-qa/ro/a.md"},
            ).status_code
            == 400
        )
        w_store = SqliteStore(env5c2["db_path"], create=True)
        no_out_id = "run-20261207T124000Z-12345678"
        w_no = w_store.open_run(no_out_id, env5c2["runs_root"] / no_out_id / "evidence")
        ev_no = EvidenceEvent(
            run_id=no_out_id,
            seq=0,
            time="2026-12-07T12:40:00.000000Z",
            type="run_created",
            component="provrun",
            actor="alice@acme.local",
            data={
                "org": "acme",
                "domain": "risk",
                "env": "dev",
                "agent": "a",
                "bundle": "prompt://acme/risk/dev/credit-qa/fb.md",
            },
        )
        w_no.append(ev_no.line())
        w_no.seal(
            {
                "run_id": no_out_id,
                "events": 1,
                "last": sha256_bytes(ev_no.line().encode()),
                "complete": True,
                "payloads": [],
            }
        )
        w_store._execute_write(
            [
                (
                    "UPDATE provevi_runs SET pinned_bundle = ? WHERE run_id = ?",
                    ("prompt://acme/risk/dev/credit-qa/fb.md", no_out_id),
                )
            ]
        )
        assert (
            client.post(
                "/api/v1/evals/answers/from-run",
                json={"run_id": no_out_id, "uri": "answer://acme/risk/dev/credit-qa/baseline/no_out.txt"},
            ).status_code
            == 404
        )

        # GET/POST/DELETE /saved-filters edge entries & errors
        cat_sf = Catalog.open(env5c2["source"])
        cat_sf.put(f"{exp_uri}/saved_filters/subdir/nested.yaml", b"name: n\n")
        cat_sf.put(f"{exp_uri}/saved_filters/notes.txt", b"ignored")
        cat_sf.put(f"{exp_uri}/saved_filters/bad name!.yaml", b"name: bad\n")
        cat_sf.put(f"{exp_uri}/saved_filters/corrupt.yaml", b"a: [1, 2\n")
        cat_sf.commit(exp_uri, "seed saved_filters edge cases")
        r_sf_list = client.get("/api/v1/evals/saved-filters", params={"experiment": exp_uri})
        assert r_sf_list.status_code == 200
        assert (
            client.post(
                "/api/v1/evals/saved-filters", json={"experiment": exp_uri, "name": "bad name!", "filters": {}}
            ).status_code
            == 400
        )
        assert (
            client.post(
                "/api/v1/evals/saved-filters",
                json={"experiment": "experiment://acme/risk/dev/credit-qa/ro-sf", "name": "f1", "filters": {}},
            ).status_code
            == 400
        )
        assert client.delete("/api/v1/evals/saved-filters/bad!", params={"experiment": exp_uri}).status_code == 400
        assert (
            client.delete(
                "/api/v1/evals/saved-filters/f1",
                params={"experiment": "experiment://acme/risk/dev/credit-qa/ro-sf"},
            ).status_code
            == 400
        )

        # GET /judges/progression skipping DAG run, broker-denied run, and assessment for unallowed run
        dag_id = "run-20261207T124100Z-87654321"
        w_dag = w_store.open_run(dag_id, env5c2["runs_root"] / dag_id / "evidence")
        ev_d = EvidenceEvent(
            run_id=dag_id,
            seq=0,
            time="2026-12-07T12:41:00.000000Z",
            type="run_created",
            component="provrun",
            actor="alice@acme.local",
            data={"org": "acme", "domain": "risk", "env": "dev", "agent": "dag", "run_kind": "dag"},
        )
        w_dag.append(ev_d.line())
        w_dag.seal(
            {
                "run_id": dag_id,
                "events": 1,
                "last": sha256_bytes(ev_d.line().encode()),
                "complete": True,
                "payloads": [],
            }
        )
        w_store.record_assessment(
            target_kind="run", target_id=dag_id, name="acc", value=1.0, source="human", created_by="alice"
        )
        app_prog = create_app(
            auth_provider=auth,
            broker=SelectiveDenyBroker([("evidence.read", no_out_id)]),
            catalog_source=env5c2["source"],
            catalog_cache=env5c2["tmp_path"] / "cache",
            evidence_store=ro_store,
        )
        c_prog = _login_client(app_prog)
        assert c_prog.get("/api/v1/evals/judges/progression").status_code == 200
    finally:
        sup.shutdown()

    # 4. worker.py:_execute_judge_job branches (reference, agentic, elo, unknown mode)
    exec_store = SqliteExecutionStore(tmp_path / "w_executions.db")
    r_a, r_b = env5c2["run_ids"][0], env5c2["run_ids"][1]
    ans_uri = "answer://acme/risk/dev/credit-qa/baseline/ref_w.txt"
    ans_path = (
        env5c2["tmp_path"] / "store" / "answers" / "acme" / "risk" / "dev" / "credit-qa" / "baseline" / "ref_w.txt"
    )
    ans_path.parent.mkdir(parents=True, exist_ok=True)
    ans_path.write_text("Revenue was 45 million.", encoding="utf-8")

    def _run_worker_judge(spec_dict: dict) -> int:
        eid = new_execution_id()
        exec_store.upsert(
            ExecutionHandle(
                execution_id=eid,
                kind="judge_pass",
                orchestrator_name="local_process",
                topology="subprocess",
                status="queued",
                requested_by="alice",
            )
        )
        sp = tmp_path / f"{eid}.json"
        sp.write_text(json.dumps(spec_dict), encoding="utf-8")
        ns = argparse.Namespace(
            execution_id=eid,
            executions_db=str(tmp_path / "w_executions.db"),
            stream_file=str(tmp_path / f"{eid}.jsonl"),
            spec_file=str(sp),
            evidence_db=str(env5c2["db_path"]),
            catalog_config=str(env5c2["cfg_path"]),
            catalog_cache=str(env5c2["tmp_path"] / "cache"),
            runs_root=str(env5c2["runs_root"]),
        )
        return asyncio.run(_execute_judge_job(ns))

    # reference mode: unrooted URI fails (761-764), bad backend fails (770-773), deterministic succeeds (755-765,812)
    assert (
        _run_worker_judge(
            {
                "mode": "reference",
                "metric_name": "ref_m",
                "run_ids": [r_a],
                "reference_uri": "file:///etc/passwd",
            }
        )
        == 1
    )
    assert (
        _run_worker_judge(
            {
                "mode": "reference",
                "metric_name": "ref_m",
                "run_ids": [r_a],
                "reference_uri": ans_uri,
                "model": "openai/gpt-4o-mini",
                "backend": "bad-backend",
            }
        )
        == 1
    )
    assert (
        _run_worker_judge({"mode": "reference", "metric_name": "ref_det", "run_ids": [r_a], "reference_uri": ans_uri})
        == 0
    )
    # agentic mode: missing model fails (781-784), valid mock succeeds (774-780, 829-830)
    assert _run_worker_judge({"mode": "agentic", "metric_name": "ag_m", "run_ids": [r_a]}) == 1
    assert (
        _run_worker_judge(
            {
                "mode": "agentic",
                "metric_name": "ag_ok",
                "run_ids": [r_a],
                "model": "openai/gpt-4o-mini",
                "stage_candidate_bundle": False,
                "mock_response": '{"score": 0.9, "rationale": "ok"}',
            }
        )
        == 0
    )
    # elo mode: bad backend fails, LLM mock succeeds, deterministic comparator covers tie/a/b
    assert (
        _run_worker_judge(
            {
                "mode": "elo",
                "metric_name": "elo_m",
                "run_ids": [r_a, r_b],
                "model": "openai/gpt-4o-mini",
                "backend": "bad-backend",
            }
        )
        == 1
    )
    assert (
        _run_worker_judge(
            {
                "mode": "elo",
                "metric_name": "elo_llm",
                "run_ids": [r_a, r_b],
                "model": "openai/gpt-4o-mini",
                "mock_response": '{"winner": "a", "rationale": "better"}',
            }
        )
        == 0
    )
    # Also create a 3rd run with identical response length to r_a to hit tie + a>b + b>a in _len_cmp!
    rf_tie = RunFile.from_dict(
        {
            "project": proj_uri,
            "experiment": exp_uri,
            "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
            "agent": {
                "name": "tie-bot",
                "backend": "litellm",
                "model": "openai/gpt-4o-mini",
                "prompt": "hi",
                "settings": {"mock_response": (env5c2["runs_root"] / r_a / "output" / "response.txt").read_text()},
            },
        }
    )
    r_tie = run_file_sync(
        rf_tie,
        catalog=Catalog.open(env5c2["source"]),
        runs_root=env5c2["runs_root"],
        store=SqliteStore(env5c2["db_path"], create=True),
    ).run_id
    assert _run_worker_judge({"mode": "elo", "metric_name": "elo_det", "run_ids": [r_a, r_b, r_tie]}) == 0
    # unsupported mode fails (796-798)
    assert _run_worker_judge({"mode": "mystery", "metric_name": "m_bad", "run_ids": [r_a]}) == 1
