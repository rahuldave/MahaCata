"""Tests for config-backed 5-segment apps CRUD, strict validation, EmptyConfig and experiment inheritance."""

from __future__ import annotations

import time
from pathlib import Path
from typing import Any

import pytest
import yaml
from fastapi.testclient import TestClient

from provcat import Catalog, EmptyConfig, YamlConfig
from provcat.stores.local import LocalStore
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
from provrun import SqliteExecutionStore
from provrun.access import Grant
from provui.app import create_app
from provui.auth import PasswordFileAuthProvider, add_user
from provui.broker import ActionRequest, AllowAllBroker
from provui.catalog_api import _store_capabilities
from provui.jobs import JobSupervisor
from provui.worker import _resolve_inherited_experiment

SECRET = "config-apps-inheritance-test-secret-0123456789"


class _DenyRuleBroker(AllowAllBroker):
    """Broker denying configured (action, exact_resource) pairs."""

    def __init__(self, rules: list[tuple[str, str]]) -> None:
        super().__init__()
        self._rules = rules

    def decide_action(self, req: ActionRequest) -> Grant:
        for action, res in self._rules:
            if (action == "*" or req.action == action) and req.resource == res:
                return Grant(
                    id="deny-cfg-app",
                    uri=req.resource,
                    mode=req.mode,
                    decision="deny",
                    reason=f"denied {req.action} on {req.resource}",
                    expires_at=None,
                    policy="test-deny",
                )
        return super().decide_action(req)


def _login(client: TestClient) -> None:
    resp = client.post("/auth/login", json={"username": "alice", "password": "secret-password"})
    assert resp.status_code == 200, resp.text


def _wait_exec(client: TestClient, execution_id: str, timeout: float = 20.0) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        r = client.get(f"/api/v1/executions/{execution_id}")
        assert r.status_code == 200, r.text
        ex = r.json()["execution"]
        if ex["status"] in {"completed", "failed", "cancelled"}:
            return ex
        time.sleep(0.1)
    raise AssertionError(f"execution {execution_id} did not finish within {timeout}s")


@pytest.fixture
def app_workspace(tmp_path: Path) -> dict[str, Any]:
    """Create a self-contained rooted-local provcat workspace with project, experiments, profile and evidence DB."""
    users_file = tmp_path / "users.yaml"
    add_user(
        users_file,
        user_id="alice",
        actor="alice@acme.example",
        password="secret-password",
        display_name="Alice",
        org="acme",
        roles=["researcher", "systems"],
    )
    store_root = tmp_path / "store"
    store_root.mkdir()
    runs_root = tmp_path / "runs"
    runs_root.mkdir()
    cache_root = tmp_path / "cache"
    db_path = tmp_path / "evidence.db"
    executions_db = tmp_path / "executions.db"

    cfg_path = tmp_path / "provcat.yaml"
    cfg_path.write_text(
        yaml.safe_dump(
            {
                "stores": {
                    "local": {"driver": "file", "root": str(store_root)},
                },
                "schemes": {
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
                    "run": {
                        "parts": ["org", "domain", "env", "project", "experiment", "run_id"],
                        "rest": "path",
                        "target": "local:///runs/{org}/{domain}/{env}/{project}/{experiment}/{run_id}/{path}",
                    },
                },
                "cache": {"root": str(cache_root)},
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )

    source = YamlConfig(cfg_path, writable=True)
    cat = Catalog.open(source, cache_root=cache_root)

    proj_uri = "project://acme/risk/dev/credit-qa"
    other_proj_uri = "project://acme/risk/dev/other-proj"
    proj_exp = "experiment://acme/risk/dev/credit-qa/proj-default"
    app_exp = "experiment://acme/risk/dev/credit-qa/app-default"
    canary_exp = "experiment://acme/risk/dev/credit-qa/canary"
    extra_exp = "experiment://acme/risk/dev/credit-qa/extra"
    other_exp = "experiment://acme/risk/dev/other-proj/baseline"
    prof_uri = "profile://acme/risk/dev/standard"

    for exp_u, owner_p, desc in (
        (proj_exp, proj_uri, "Project default experiment"),
        (app_exp, proj_uri, "App default experiment"),
        (canary_exp, proj_uri, "Canary experiment"),
        (extra_exp, proj_uri, "Extra experiment"),
        (other_exp, other_proj_uri, "Other project experiment"),
    ):
        write_experiment(
            cat,
            exp_u,
            Experiment(kind="agent-eval", description=desc, inputs=(), metrics=("accuracy",), project=owner_p),
            f"seed {desc}",
        )

    prof_pin, _ = write_profile(
        cat,
        prof_uri,
        {"metadata": {"name": "standard", "owner": "risk"}, "authority": {"default_level": "L1_DRAFT"}},
        message="seed profile",
    )

    write_project(
        cat,
        proj_uri,
        ProjectManifest(
            kind="agent",
            description="Credit QA project",
            owner="alice@acme.example",
            default_experiment=proj_exp,
            experiments=(proj_exp, app_exp, canary_exp, extra_exp),
        ),
    )
    write_project(
        cat,
        other_proj_uri,
        ProjectManifest(
            kind="agent",
            description="Other project",
            owner="alice@acme.example",
            default_experiment=other_exp,
        ),
    )

    # Initialize empty evidence store (Schema v7 without provevi_apps).
    SqliteStore(db_path, create=True)

    return {
        "tmp_path": tmp_path,
        "users_file": users_file,
        "cfg_path": cfg_path,
        "source": source,
        "cache_root": cache_root,
        "runs_root": runs_root,
        "db_path": db_path,
        "executions_db": executions_db,
        "proj_uri": proj_uri,
        "other_proj_uri": other_proj_uri,
        "proj_exp": proj_exp,
        "app_exp": app_exp,
        "canary_exp": canary_exp,
        "extra_exp": extra_exp,
        "other_exp": other_exp,
        "prof_uri": prof_uri,
        "prof_pin": prof_pin,
    }


def test_config_apps_crud_validation_empty_config_and_broker(app_workspace: dict[str, Any]) -> None:
    """Config-backed apps CRUD, strict URI/project/experiment validation, EmptyConfig, and broker checks."""
    auth = PasswordFileAuthProvider(users_file=app_workspace["users_file"], session_secret=SECRET)
    source: YamlConfig = app_workspace["source"]
    proj_uri = app_workspace["proj_uri"]
    other_proj_uri = app_workspace["other_proj_uri"]
    app_exp = app_workspace["app_exp"]
    canary_exp = app_workspace["canary_exp"]
    extra_exp = app_workspace["extra_exp"]
    other_exp = app_workspace["other_exp"]
    prof_uri = app_workspace["prof_uri"]
    prof_pin = app_workspace["prof_pin"]

    # 1. EmptyConfig handling: list returns configured=False, show returns 404, write/delete return 400.
    app_empty = create_app(
        auth_provider=auth,
        broker=AllowAllBroker(),
        catalog_source=EmptyConfig(),
        catalog_cache=app_workspace["cache_root"],
        evidence_store=None,
    )
    c_empty = TestClient(app_empty)
    _login(c_empty)
    r_empty_list = c_empty.get("/api/v1/projects/apps")
    assert r_empty_list.status_code == 200
    assert r_empty_list.json()["configured"] is False
    assert r_empty_list.json()["apps"] == []
    assert (
        c_empty.get("/api/v1/projects/apps/show", params={"uri": "app://acme/risk/dev/credit-qa/portal"}).status_code
        == 404
    )
    assert (
        c_empty.post(
            "/api/v1/projects/apps",
            json={"app_uri": "app://acme/risk/dev/credit-qa/portal", "name": "Portal"},
        ).status_code
        == 400
    )
    assert (
        c_empty.delete("/api/v1/projects/apps", params={"uri": "app://acme/risk/dev/credit-qa/portal"}).status_code
        == 400
    )

    # 2. Full CRUD on writable YAML config WITHOUT evidence_store (apps live purely in provcat config).
    app_no_ev = create_app(
        auth_provider=auth,
        broker=AllowAllBroker(),
        catalog_source=source,
        catalog_cache=app_workspace["cache_root"],
        evidence_store=None,
    )
    client = TestClient(app_no_ev)
    _login(client)

    portal_uri = "app://acme/risk/dev/credit-qa/portal"
    # Create app omitting project_uri (auto-derived via project_of_app) and setting experiment fields.
    r_create = client.post(
        "/api/v1/projects/apps",
        json={
            "app_uri": portal_uri,
            "name": "Credit Portal",
            "description": "Analyst web app",
            "default_experiment": app_exp,
            "canary_experiments": [canary_exp],
            "experiments": [extra_exp],
            "profile_uri": prof_uri,
            "profile_pin": prof_pin,
            "surfaces": ["react_app", "api"],
            "entrypoints": ["POST /api/v1/runs"],
            "status": "active",
        },
    )
    assert r_create.status_code == 200, r_create.text
    created = r_create.json()["app"]
    assert created["app_uri"] == portal_uri
    assert created["project_uri"] == proj_uri
    assert created["owner"] == "alice@acme.example"
    assert created["default_experiment"] == app_exp
    assert created["canary_experiments"] == [canary_exp]
    assert created["experiments"] == [extra_exp]
    assert created["profile_pin"] == prof_pin

    # Verify persisted directly in provcat.yaml under apps:.
    raw_yaml = yaml.safe_load(app_workspace["cfg_path"].read_text(encoding="utf-8"))
    assert portal_uri in raw_yaml["apps"]
    assert raw_yaml["apps"][portal_uri]["default_experiment"] == app_exp

    # List with project_uri and status filters.
    r_list = client.get("/api/v1/projects/apps", params={"project_uri": proj_uri, "status": "active"})
    assert r_list.status_code == 200
    assert r_list.json()["configured"] is True
    assert [a["app_uri"] for a in r_list.json()["apps"]] == [portal_uri]
    assert client.get("/api/v1/projects/apps", params={"status": "retired"}).json()["apps"] == []

    # Show returns app, owning project, resolved profile, and runs=[] without evidence_store.
    r_show = client.get("/api/v1/projects/apps/show", params={"uri": portal_uri})
    assert r_show.status_code == 200, r_show.text
    show_body = r_show.json()
    assert show_body["app"]["app_uri"] == portal_uri
    assert show_body["app"]["default_experiment"] == app_exp
    assert show_body["project"]["uri"] == proj_uri
    assert show_body["profile"]["status"] == "resolved"
    assert show_body["runs"] == []

    # Update app via POST.
    r_update = client.post(
        "/api/v1/projects/apps",
        json={
            "app_uri": portal_uri,
            "project_uri": proj_uri,
            "name": "Credit Portal v2",
            "status": "paused",
            "default_experiment": app_exp,
        },
    )
    assert r_update.status_code == 200
    assert r_update.json()["app"]["name"] == "Credit Portal v2"
    assert r_update.json()["app"]["status"] == "paused"

    # 3. Strict validation & rejection cases.
    # Reserved tab names (case-insensitive) rejected on GET /show and POST.
    for reserved in ("overview", "Overview", "RUNS", "apps", "profile", "prompts", "skills", "answers", "permissions"):
        bad_reserved_uri = f"app://acme/risk/dev/credit-qa/{reserved}"
        assert client.get("/api/v1/projects/apps/show", params={"uri": bad_reserved_uri}).status_code == 400
        assert (
            client.post("/api/v1/projects/apps", json={"app_uri": bad_reserved_uri, "name": "Bad"}).status_code == 400
        )

    # Non-5-segment app URIs rejected.
    for bad_seg_uri in (
        "app://acme/risk/dev/credit-qa",
        "app://acme/risk/dev/credit-qa/portal/extra",
        "app://acme/risk/dev/credit-qa/portal?at=commit:abc",
    ):
        assert client.post("/api/v1/projects/apps", json={"app_uri": bad_seg_uri, "name": "Bad"}).status_code == 400

    # Mismatched project_uri rejected.
    assert (
        client.post(
            "/api/v1/projects/apps",
            json={
                "app_uri": "app://acme/risk/dev/credit-qa/mismatch-proj",
                "project_uri": other_proj_uri,
                "name": "Mismatch",
            },
        ).status_code
        == 400
    )

    # Mismatched experiments (belonging to another project) rejected on app POST.
    for exp_field, exp_val in (
        ("default_experiment", other_exp),
        ("canary_experiments", [other_exp]),
        ("experiments", [other_exp]),
    ):
        assert (
            client.post(
                "/api/v1/projects/apps",
                json={
                    "app_uri": "app://acme/risk/dev/credit-qa/mismatch-exp",
                    "name": "Mismatch Exp",
                    exp_field: exp_val,
                },
            ).status_code
            == 400
        )

    # Mismatched experiment on POST /api/v1/projects rejected.
    assert (
        client.post(
            "/api/v1/projects",
            json={
                "uri": proj_uri,
                "kind": "agent",
                "description": "Mismatch",
                "default_experiment": other_exp,
            },
        ).status_code
        == 400
    )

    # OmegaConf interpolation syntax in app fields rejected.
    assert (
        client.post(
            "/api/v1/projects/apps",
            json={
                "app_uri": "app://acme/risk/dev/credit-qa/interp",
                "name": "Bad",
                "description": "${oc.env:HOME}",
            },
        ).status_code
        == 400
    )

    # 4. Broker enforcement on app experiment references & list filtering.
    app_deny = create_app(
        auth_provider=auth,
        broker=_DenyRuleBroker(
            [
                ("catalog.read", canary_exp),
                ("catalog.read", portal_uri),
            ]
        ),
        catalog_source=source,
        catalog_cache=app_workspace["cache_root"],
        evidence_store=None,
    )
    c_deny = TestClient(app_deny)
    _login(c_deny)
    # Denied app is filtered out of list and blocked on show.
    assert c_deny.get("/api/v1/projects/apps").json()["apps"] == []
    assert c_deny.get("/api/v1/projects/apps/show", params={"uri": portal_uri}).status_code == 403
    # POST referencing a denied canary_experiment returns 403.
    assert (
        c_deny.post(
            "/api/v1/projects/apps",
            json={
                "app_uri": "app://acme/risk/dev/credit-qa/new-app",
                "name": "New App",
                "canary_experiments": [canary_exp],
            },
        ).status_code
        == 403
    )

    # 5. Delete app removes it from provcat.yaml; second delete returns 404.
    r_del = client.delete("/api/v1/projects/apps", params={"uri": portal_uri})
    assert r_del.status_code == 200 and r_del.json()["deleted"] == portal_uri
    assert client.delete("/api/v1/projects/apps", params={"uri": portal_uri}).status_code == 404
    raw_after = yaml.safe_load(app_workspace["cfg_path"].read_text(encoding="utf-8"))
    assert portal_uri not in (raw_after.get("apps") or {})


def test_app_default_experiment_inheritance_across_worker_jobs_and_eval_apis(app_workspace: dict[str, Any]) -> None:
    """app.default_experiment overrides project.default_experiment in worker, jobs_api, and eval_api."""
    source: YamlConfig = app_workspace["source"]
    cat = Catalog.open(source, cache_root=app_workspace["cache_root"])
    proj_uri = app_workspace["proj_uri"]
    proj_exp = app_workspace["proj_exp"]
    app_exp = app_workspace["app_exp"]

    app_with_exp = "app://acme/risk/dev/credit-qa/portal"
    app_without_exp = "app://acme/risk/dev/credit-qa/fallback-ui"
    write_app(cat, app_with_exp, AppManifest(name="Portal", default_experiment=app_exp, status="active"))
    write_app(cat, app_without_exp, AppManifest(name="Fallback UI", default_experiment=None, status="active"))

    # 1. Unit test _resolve_inherited_experiment precedence directly.
    assert _resolve_inherited_experiment(cat, None, app_with_exp) == app_exp
    assert _resolve_inherited_experiment(cat, proj_uri, app_with_exp) == app_exp
    assert _resolve_inherited_experiment(cat, None, app_without_exp) == proj_exp
    assert _resolve_inherited_experiment(cat, None, "app://acme/risk/dev/credit-qa/unregistered") == proj_exp
    assert _resolve_inherited_experiment(cat, "project://acme/risk/dev/missing", None) is None

    auth = PasswordFileAuthProvider(users_file=app_workspace["users_file"], session_secret=SECRET)
    ro_store = SqliteStore(app_workspace["db_path"], create=False)
    sup = JobSupervisor(
        SqliteExecutionStore(app_workspace["executions_db"]),
        work_dir=app_workspace["tmp_path"] / "jobs",
        catalog_config=str(app_workspace["cfg_path"]),
        catalog_cache=app_workspace["cache_root"],
        evidence_db=app_workspace["db_path"],
        runs_root=app_workspace["runs_root"],
    )

    try:
        # 2. Broker checks in jobs_api and eval_api enforce app.default_experiment (over project.default_experiment).
        deny_app_exp_broker = _DenyRuleBroker([("catalog.read", app_exp)])
        app_guarded = create_app(
            auth_provider=auth,
            broker=deny_app_exp_broker,
            catalog_source=source,
            catalog_cache=app_workspace["cache_root"],
            evidence_store=ro_store,
            job_supervisor=sup,
        )
        c_guarded = TestClient(app_guarded)
        _login(c_guarded)

        run_body = {
            "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice@acme.example"},
            "app": app_with_exp,
            "agent": {
                "name": "inherit-bot",
                "backend": "litellm",
                "model": "openai/gpt-4o-mini",
                "prompt": "Hello",
            },
            "mock_response": "Hi there",
            "mode": "lenient",
        }
        assert c_guarded.post("/api/v1/runs", json={**run_body, "dry_run": True}).status_code == 403

        sweep_body = {
            "sweep": {
                "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice@acme.example"},
                "app": app_with_exp,
                "setups": [{"name": "s1", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
                "questions": [{"id": "q1", "prompt": "Say hi", "mock_response": "Hi from sweep"}],
            },
            "mode": "lenient",
        }
        assert c_guarded.post("/api/v1/evals/sweeps", json=sweep_body).status_code == 403

        # 3. End-to-end execution via jobs_api + worker inherits app.default_experiment (fallback: project).
        app_full = create_app(
            auth_provider=auth,
            broker=AllowAllBroker(),
            catalog_source=source,
            catalog_cache=app_workspace["cache_root"],
            evidence_store=ro_store,
            job_supervisor=sup,
        )
        c_full = TestClient(app_full)
        _login(c_full)

        r_run = c_full.post("/api/v1/runs", json=run_body)
        assert r_run.status_code == 202, r_run.text
        ex_run = _wait_exec(c_full, r_run.json()["execution"]["execution_id"])
        assert ex_run["status"] == "completed", ex_run
        run_id = ex_run["result"]["run_id"]
        run_row = ro_store.run(run_id)
        assert run_row is not None
        assert run_row["app_uri"] == app_with_exp
        assert run_row["experiment_id"] == "acme/risk/dev/credit-qa/app-default"

        # App without default_experiment falls back to project.default_experiment.
        r_fb = c_full.post("/api/v1/runs", json={**run_body, "app": app_without_exp})
        assert r_fb.status_code == 202, r_fb.text
        ex_fb = _wait_exec(c_full, r_fb.json()["execution"]["execution_id"])
        assert ex_fb["status"] == "completed", ex_fb
        fb_row = ro_store.run(ex_fb["result"]["run_id"])
        assert fb_row is not None
        assert fb_row["app_uri"] == app_without_exp
        assert fb_row["experiment_id"] == "acme/risk/dev/credit-qa/proj-default"

        # 4. End-to-end sweep via eval_api + worker inherits app.default_experiment.
        r_sw = c_full.post("/api/v1/evals/sweeps", json=sweep_body)
        assert r_sw.status_code == 202, r_sw.text
        ex_sw = _wait_exec(c_full, r_sw.json()["execution"]["execution_id"])
        assert ex_sw["status"] == "completed", ex_sw
        cell_rid = ex_sw["result"]["cells"][0]["run_id"]
        cell_row = ro_store.run(cell_rid)
        assert cell_row is not None
        assert cell_row["experiment_id"] == "acme/risk/dev/credit-qa/app-default"
    finally:
        sup.shutdown()


def test_store_capabilities_respects_local_store_versioned_flag(tmp_path: Path) -> None:
    """_store_capabilities reports supports_commits/supports_log accurately for versioned vs unversioned file stores."""
    rooted_ver = LocalStore("local-ver", {"root": str(tmp_path)})
    rooted_unver = LocalStore("local-unver", {"root": str(tmp_path), "versioned": False})
    unrooted = LocalStore("local-unrooted", {})

    caps_ver = _store_capabilities(rooted_ver)
    assert caps_ver["supports_commits"] is True and caps_ver["supports_log"] is True

    caps_unver = _store_capabilities(rooted_unver)
    assert caps_unver["supports_commits"] is False and caps_unver["supports_log"] is False

    caps_unrooted = _store_capabilities(unrooted)
    assert caps_unrooted["supports_commits"] is False and caps_unrooted["supports_log"] is False


def test_mf3_mf5_mf6_readonly_redaction_experiment_rbac_and_judge_exclusion(
    app_workspace: dict, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Covers MF-3 (read-only YamlConfig path redaction), MF-5 (explicit & default experiment RBAC/confinement),
    MF-6 (_resolve_target_run_ids child-run inclusion & judge-run exclusion), and non-'no app' delete error."""
    from provevi import ProveviError
    from provrun import AgentSpec, EloJudge, RunFile, RunSettings, run_file_sync
    from provui.eval_api import _resolve_target_run_ids

    cfg_path: Path = app_workspace["cfg_path"]
    users_file: Path = app_workspace["users_file"]
    proj_uri = app_workspace["proj_uri"]
    proj_exp = app_workspace["proj_exp"]

    # 1. MF-3 & R2 MF-4: Read-only YamlConfig & ConfigError redact host filesystem paths;
    # read-only DELETE returns 404 for missing apps and 400 for existing apps without leaking path.
    write_app(
        app_workspace["source"],
        "app://acme/risk/dev/credit-qa/ro-existing",
        AppManifest(name="RO Existing"),
    )
    ro_source = YamlConfig(cfg_path, writable=False)
    ro_app = create_app(
        auth_provider=PasswordFileAuthProvider(users_file, SECRET),
        broker=AllowAllBroker(),
        catalog_source=ro_source,
        catalog_cache=app_workspace["cache_root"],
    )
    c_ro = TestClient(ro_app)
    _login(c_ro)
    r_ro_post = c_ro.post(
        "/api/v1/projects/apps",
        json={"app_uri": "app://acme/risk/dev/credit-qa/ro-app", "name": "RO App"},
    )
    assert r_ro_post.status_code == 400
    assert "read-only" in r_ro_post.json()["detail"]
    assert str(cfg_path) not in r_ro_post.json()["detail"]

    r_ro_del_missing = c_ro.delete("/api/v1/projects/apps", params={"uri": "app://acme/risk/dev/credit-qa/missing-ro"})
    assert r_ro_del_missing.status_code == 404
    r_ro_del = c_ro.delete("/api/v1/projects/apps", params={"uri": "app://acme/risk/dev/credit-qa/ro-existing"})
    assert r_ro_del.status_code == 400
    assert "read-only" in r_ro_del.json()["detail"]
    assert str(cfg_path) not in r_ro_del.json()["detail"]

    # Non-'no app' ProveviError on DELETE /api/v1/projects/apps is re-raised as HTTP 400 (covers catalog_api:2724).
    rw_app = create_app(
        auth_provider=PasswordFileAuthProvider(users_file, SECRET),
        broker=AllowAllBroker(),
        catalog_source=app_workspace["source"],
        catalog_cache=app_workspace["cache_root"],
    )
    c_rw = TestClient(rw_app)
    _login(c_rw)

    # ConfigError triggered by mismatched tenant scrubs YamlConfig.path from detail on both app and project writes.
    r_cfg_app = c_rw.post(
        "/api/v1/projects/apps",
        json={"app_uri": "app://acme/risk/dev/credit-qa/bad-tenant", "name": "Bad Tenant", "tenant": "globex"},
    )
    assert r_cfg_app.status_code == 400
    assert str(cfg_path) not in r_cfg_app.json()["detail"]
    r_cfg_proj = c_rw.post(
        "/api/v1/projects",
        json={
            "uri": "project://acme/risk/dev/bad-tenant-proj",
            "kind": "agent",
            "description": "Bad tenant",
            "tenant": "globex",
        },
    )
    assert r_cfg_proj.status_code == 400
    assert str(cfg_path) not in r_cfg_proj.json()["detail"]

    import provui.catalog_api as cat_api_mod
    from provcat import EmptyConfig

    assert cat_api_mod._scrub_source_paths("err", EmptyConfig()) == "err"

    monkeypatch.setattr(cat_api_mod, "delete_app", lambda *_a, **_kw: (_ for _ in ()).throw(ProveviError("boom")))
    r_err_del = c_rw.delete("/api/v1/projects/apps", params={"uri": "app://acme/risk/dev/credit-qa/any"})
    assert r_err_del.status_code == 400
    assert "boom" in r_err_del.json()["detail"]
    monkeypatch.undo()

    # 2. MF-5: Explicit rf.experiment requires catalog.read on POST /api/v1/runs, and bare runs/sweeps
    # authorize default project://.../default + experiment://.../default/default.
    ev_db = tmp_path / "mf5.db"
    store = SqliteStore(ev_db)
    app_deny_exp = create_app(
        auth_provider=PasswordFileAuthProvider(users_file, SECRET),
        broker=_DenyRuleBroker([("catalog.read", proj_exp)]),
        catalog_source=app_workspace["source"],
        catalog_cache=app_workspace["cache_root"],
        evidence_store=store,
    )
    c_deny_exp = TestClient(app_deny_exp)
    _login(c_deny_exp)
    base_run_payload = {
        "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice@acme.example"},
        "agent": {
            "name": "bot",
            "backend": "litellm",
            "model": "openai/gpt-4o-mini",
            "prompt": "Hi",
        },
        "dry_run": True,
    }
    r_explicit_denied = c_deny_exp.post(
        "/api/v1/runs",
        json={**base_run_payload, "experiment": proj_exp},
    )
    assert r_explicit_denied.status_code == 403

    # Bare run and bare sweep denied when project://acme/risk/dev/default is denied.
    sup = JobSupervisor(
        SqliteExecutionStore(tmp_path / "mf5_exec.db"),
        work_dir=tmp_path / "mf5_jobs",
        catalog_config=str(cfg_path),
        catalog_cache=app_workspace["cache_root"],
        evidence_db=ev_db,
        runs_root=tmp_path / "mf5_runs",
    )
    try:
        default_proj = "project://acme/risk/dev/default"
        app_deny_def = create_app(
            auth_provider=PasswordFileAuthProvider(users_file, SECRET),
            broker=_DenyRuleBroker([("catalog.read", default_proj)]),
            catalog_source=app_workspace["source"],
            catalog_cache=app_workspace["cache_root"],
            evidence_store=store,
            job_supervisor=sup,
        )
        c_deny_def = TestClient(app_deny_def)
        _login(c_deny_def)
        r_bare_run = c_deny_def.post("/api/v1/runs", json=base_run_payload)
        assert r_bare_run.status_code == 403

        bare_sweep_body = {
            "sweep": {
                "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice@acme.example"},
                "setups": [{"name": "s1", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
                "questions": [{"id": "q1", "prompt": "Hi"}],
            },
            "mode": "lenient",
        }
        r_bare_sw = c_deny_def.post("/api/v1/evals/sweeps", json=bare_sweep_body)
        assert r_bare_sw.status_code == 403

        # Confinement guard on unrooted file:// default experiment scheme in jobs_api & eval_api.
        unrooted_cfg = tmp_path / "unrooted.yaml"
        unrooted_cfg.write_text(
            yaml.safe_dump(
                {
                    "schemes": {
                        "experiment": {
                            "parts": ["org", "domain", "env", "project", "name"],
                            "rest": "path",
                            "target": "file:///tmp/unrooted/{org}/{domain}/{env}/{project}/{name}/{path}",
                        }
                    }
                }
            ),
            encoding="utf-8",
        )
        app_unrooted = create_app(
            auth_provider=PasswordFileAuthProvider(users_file, SECRET),
            broker=AllowAllBroker(),
            catalog_source=YamlConfig(unrooted_cfg, writable=False),
            catalog_cache=app_workspace["cache_root"],
            evidence_store=store,
            job_supervisor=sup,
        )
        c_unrooted = TestClient(app_unrooted)
        _login(c_unrooted)
        r_unr_run = c_unrooted.post("/api/v1/runs", json=base_run_payload)
        assert r_unr_run.status_code == 403
        assert "unrooted" in r_unr_run.json()["detail"].lower()
        r_unr_sw = c_unrooted.post("/api/v1/evals/sweeps", json=bare_sweep_body)
        assert r_unr_sw.status_code == 403

        # R2 MF-2: Denied model URI on unrooted experiment hits broker FIRST (not confinement).
        denied_model = "model://acme/risk/dev/openai/secret"
        app_unr_broker = create_app(
            auth_provider=PasswordFileAuthProvider(users_file, SECRET),
            broker=_DenyRuleBroker([("catalog.read", denied_model), ("run.create", denied_model)]),
            catalog_source=YamlConfig(unrooted_cfg, writable=False),
            catalog_cache=app_workspace["cache_root"],
            evidence_store=store,
            job_supervisor=sup,
        )
        c_unr_broker = TestClient(app_unr_broker)
        _login(c_unr_broker)
        r_bm_run = c_unr_broker.post(
            "/api/v1/runs",
            json={**base_run_payload, "agent": {**base_run_payload["agent"], "model": denied_model}},
        )
        assert r_bm_run.status_code == 403
        assert "unrooted" not in r_bm_run.text.lower()
        r_bm_sw = c_unr_broker.post(
            "/api/v1/evals/sweeps",
            json={
                "sweep": {
                    "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice@acme.example"},
                    "setups": [{"name": "s1", "backend": "litellm", "model": denied_model}],
                    "questions": [{"id": "q1", "prompt": "Hi"}],
                },
                "mode": "lenient",
            },
        )
        assert r_bm_sw.status_code == 403

        # R3 MF-1: POST /api/v1/evals/judges enforces broker BEFORE unrooted-file confinement!
        r_bm_judge = c_unr_broker.post(
            "/api/v1/evals/judges",
            json={
                "experiment": proj_exp,
                "metric_name": "m",
                "mode": "llm",
                "model": denied_model,
            },
        )
        assert r_bm_judge.status_code == 403
        assert "unrooted" not in r_bm_judge.text.lower()
        r_unr_judge = c_unrooted.post(
            "/api/v1/evals/judges",
            json={
                "experiment": proj_exp,
                "metric_name": "m",
                "mode": "llm",
                "model": "file:///etc/passwd",
            },
        )
        assert r_unr_judge.status_code == 400
    finally:
        sup.shutdown()

    # 3. MF-6: _resolve_target_run_ids keeps child agent runs and excludes run_kind='judge' and judge_run_id runs.
    cat = Catalog.open(app_workspace["source"], cache_root=app_workspace["cache_root"])
    runs_dir = tmp_path / "mf6_runs"
    rf = RunFile(
        settings=RunSettings(org="acme", domain="risk", env="dev", actor="alice@acme.example"),
        agent=AgentSpec(
            name="cand-bot",
            backend="litellm",
            model="openai/gpt-4o-mini",
            prompt="Hi",
            inputs=[],
            settings={"mock_response": "42"},
        ),
        experiment=proj_exp,
        project=proj_uri,
    )
    o_parent = run_file_sync(rf, catalog=cat, runs_root=runs_dir, store=store)
    o_child = run_file_sync(rf, catalog=cat, runs_root=runs_dir, store=store, parent_run=o_parent.run_id)
    EloJudge(
        store,
        run_ids=[o_parent.run_id, o_child.run_id],
        metric_name="q_pair",
        judge_spec=AgentSpec(
            name="elo-j",
            backend="litellm",
            model="openai/gpt-4o-mini",
            prompt="Compare",
            settings={"mock_response": '{"winner": "a", "rationale": "ok"}'},
        ),
        catalog=cat,
        runs_root=runs_dir,
    ).execute_sync()
    resolved_ids = _resolve_target_run_ids(store, [], proj_exp)
    assert sorted(resolved_ids) == sorted([o_parent.run_id, o_child.run_id])

    # R2 MF-3: run_kind='judge' is excluded from summary, record_pairwise, evals/runs, leaderboard,
    # traces, and judge-progression, while judge-trace still inspects the judge child run.
    all_exp_rids = store.runs_of_experiment(proj_exp)
    judge_rids = [rid for rid in all_exp_rids if (store.run(rid) or {}).get("run_kind") == "judge"]
    assert len(judge_rids) == 1
    judge_rid = judge_rids[0]
    assert store.summary(experiment=proj_exp)["total_runs"] == 2
    with pytest.raises(ProveviError, match="cannot record pairwise vote"):
        store.record_pairwise(question_key="q", run_a=o_parent.run_id, run_b=judge_rid, winner="a")

    eval_app = create_app(
        auth_provider=PasswordFileAuthProvider(users_file, SECRET),
        broker=AllowAllBroker(),
        catalog_source=app_workspace["source"],
        catalog_cache=app_workspace["cache_root"],
        evidence_store=store,
    )
    c_eval = TestClient(eval_app)
    _login(c_eval)
    assert c_eval.get("/api/v1/evals/summary", params={"experiment": proj_exp}).json()["total_runs"] == 2
    assert c_eval.get("/api/v1/evals/runs", params={"experiment": proj_exp}).json()["total"] == 2
    assert c_eval.get("/api/v1/evals/runs", params={"experiment": proj_exp, "include_dag": "true"}).json()["total"] == 2
    assert c_eval.get("/api/v1/evals/traces", params={"experiment": proj_exp}).json()["total"] == 2
    assert (
        c_eval.get("/api/v1/evals/assessments", params={"experiment": proj_exp, "include_runs": "true"}).json()["runs"]
        and len(
            c_eval.get("/api/v1/evals/assessments", params={"experiment": proj_exp, "include_runs": "true"}).json()[
                "runs"
            ]
        )
        == 2
    )
    assert c_eval.get("/api/v1/evals/leaderboard", params={"experiment": proj_exp}).json()["totals"]["total_runs"] == 2
    assert c_eval.get("/api/v1/evals/judges/progression", params={"experiment": proj_exp}).status_code == 200
    r_pw = c_eval.get("/api/v1/evals/pairwise", params={"experiment": proj_exp, "include_next": "true"})
    assert r_pw.status_code == 200
    # Direct judge-trace inspection still finds the judge run!
    jt = c_eval.get(f"/api/v1/evals/runs/{o_parent.run_id}/judge-trace")
    assert jt.status_code == 200
    assert any(t["run_id"] == judge_rid for t in jt.json()["judge_traces"])

    # PR1 R1 MF-1 + R2 MF-2: canonical 6-segment run:// denial filters project_runs, show_experiment,
    # compare_experiments, evidence child_runs, AND redacts first_run + recomputes run counts everywhere.
    canon_parent = f"run://acme/risk/dev/credit-qa/proj-default/{o_parent.run_id}"
    canon_child = f"run://acme/risk/dev/credit-qa/proj-default/{o_child.run_id}"
    canon_judge = f"run://acme/risk/dev/credit-qa/proj-default/{judge_rid}"
    deny_broker = _DenyRuleBroker(
        rules=[
            ("run.read", canon_child),
            ("evidence.read", canon_judge),
        ]
    )
    filtered_app = create_app(
        auth_provider=PasswordFileAuthProvider(users_file, SECRET),
        broker=deny_broker,
        catalog_source=app_workspace["source"],
        catalog_cache=app_workspace["cache_root"],
        evidence_store=store,
    )
    c_filt = TestClient(filtered_app)
    _login(c_filt)
    pr_payload = c_filt.get("/api/v1/projects/runs", params={"uri": proj_uri}).json()
    pr_runs = pr_payload["runs"]
    assert all(r["run_id"] != o_child.run_id for r in pr_runs)
    assert any(r["run_id"] == o_parent.run_id for r in pr_runs)
    exp_show = c_filt.get("/api/v1/experiments/show", params={"uri": proj_exp}).json()
    assert all(r["run_id"] != o_child.run_id for r in exp_show["runs"])
    exp_cmp = c_filt.get("/api/v1/experiments/compare", params={"uris": [proj_exp]}).json()
    assert all(r["run_id"] != o_child.run_id for r in exp_cmp["runs"])
    ev_parent = c_filt.get(f"/api/v1/evidence/runs/{o_parent.run_id}").json()
    assert all(r["run_id"] != judge_rid for r in ev_parent["child_runs"])

    # Deny run.read on first_run (o_parent) -> first_run redacted to None and runs count recomputed across endpoints
    first_deny_broker = _DenyRuleBroker(rules=[("run.read", canon_parent)])
    first_deny_app = create_app(
        auth_provider=PasswordFileAuthProvider(users_file, SECRET),
        broker=first_deny_broker,
        catalog_source=app_workspace["source"],
        catalog_cache=app_workspace["cache_root"],
        evidence_store=store,
    )
    c_fd = TestClient(first_deny_app)
    _login(c_fd)
    fd_show = c_fd.get("/api/v1/experiments/show", params={"uri": proj_exp}).json()
    assert fd_show["experiment"]["first_run"] is None
    assert all(v["first_run"] is None for v in fd_show["versions"])
    fd_list = c_fd.get("/api/v1/experiments", params={"project": proj_uri}).json()["experiments"]
    fd_entry = next(e for e in fd_list if e["uri"] == proj_exp)
    assert fd_entry["first_run"] is None and fd_entry["runs"] == 2  # o_child + judge_rid (o_parent excluded)
    fd_pr = c_fd.get("/api/v1/projects/runs", params={"uri": proj_uri}).json()
    fd_pr_exp = next(e for e in fd_pr["experiments"] if e["uri"] == proj_exp)
    assert fd_pr_exp["first_run"] is None and fd_pr_exp["runs"] == 2
    # Catalog-only sibling experiment in same project returns comparable_cat with redacted first_run
    fd_cat_show = c_fd.get("/api/v1/experiments/show", params={"uri": app_workspace["canary_exp"]}).json()
    fd_comp = next(c for c in fd_cat_show["comparable"] if c["uri"] == proj_exp)
    assert fd_comp["first_run"] is None and fd_comp["runs"] == 2

    # R4 MF-2: PUT /api/v1/evals/config enforces 5-segment experiment URI and matching/auto-filled project.
    from provevi import read_experiment

    r_bad_seg = c_eval.put(
        "/api/v1/evals/config",
        json={
            "experiment": "experiment://acme/risk/dev/four-seg",
            "experiment_yaml": "kind: agent-eval\ndescription: bad\ninputs: []\nmetrics: [acc]\n",
        },
    )
    assert r_bad_seg.status_code == 400
    r_bad_proj = c_eval.put(
        "/api/v1/evals/config",
        json={
            "experiment": proj_exp,
            "experiment_yaml": (
                "kind: agent-eval\ndescription: mismatch\ninputs: []\nmetrics: [acc]\n"
                "project: project://acme/risk/dev/other-proj\n"
            ),
        },
    )
    assert r_bad_proj.status_code == 400
    assert "does not match" in r_bad_proj.json()["detail"]
    r_autofill = c_eval.put(
        "/api/v1/evals/config",
        json={
            "experiment": proj_exp,
            "experiment_yaml": "kind: agent-eval\ndescription: auto-filled project\ninputs: []\nmetrics: [acc]\n",
            "message": "autofill test",
        },
    )
    assert r_autofill.status_code == 200, r_autofill.text
    reloaded = read_experiment(cat, proj_exp)
    assert reloaded.experiment.project == proj_uri
    assert reloaded.experiment.description == "auto-filled project"


def test_worker_confinement_sweep_project_cross_org_and_default_project(tmp_path: Path) -> None:
    """PR1 R1 MF-3: sweep confinement checks project/experiment, rejects cross-org, and resolves default project."""
    import asyncio
    import json
    from types import SimpleNamespace

    from provrun import AgentSpec, ExecutionHandle, RunFile, RunSettings, SweepSpec
    from provui.errors import ProvuiError
    from provui.worker import (
        _assert_bundle_scheme_confined,
        _assert_sweep_confined,
        _execute_run_job,
        _execute_sweep_job,
    )

    store_root = tmp_path / "rooted"
    store_root.mkdir()
    cache_root = tmp_path / "cache"
    cfg_path = tmp_path / "provcat.yaml"
    cfg_path.write_text(
        yaml.safe_dump(
            {
                "stores": {
                    "local": {"driver": "file", "root": str(store_root)},
                    "rawfile": {"driver": "file"},
                },
                "schemes": {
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
                },
                "entries": {
                    # Per-project entry routing 'escaped' project's runs to an unrooted file store!
                    "run://acme/risk/dev/escaped/base/run-20000101T000000Z-00000000": {
                        "target": "rawfile:///tmp/escaped",
                    },
                    "experiment://acme/risk/dev/default/unrooted-exp/experiment.yaml": {
                        "target": "rawfile:///tmp/unrooted-exp/experiment.yaml",
                    },
                },
                "projects": {
                    "project://acme/risk/dev/default": {
                        "kind": "agent",
                        "description": "Default project with unrooted experiment",
                        "default_experiment": "experiment://acme/risk/dev/default/unrooted-exp",
                    }
                },
                "cache": {"root": str(cache_root)},
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )

    cat = Catalog.open(YamlConfig(cfg_path), cache_root=cache_root)

    # 1. _assert_sweep_confined passes project/experiment/inherited_exp to bundle confinement.
    sweep_escaped = SweepSpec.from_dict(
        {
            "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice", "bundle_scheme": "run"},
            "project": "project://acme/risk/dev/escaped",
            "experiment": "experiment://acme/risk/dev/escaped/base",
            "setups": [{"name": "s1", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
            "questions": [{"id": "q1", "prompt": "hi"}],
        },
        where="test-escaped",
    )
    with pytest.raises(ProvuiError, match="unrooted"):
        _assert_sweep_confined(cat, sweep_escaped)

    sweep_inherited = SweepSpec.from_dict(
        {
            "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice", "bundle_scheme": "run"},
            "project": "project://acme/risk/dev/escaped",
            "setups": [{"name": "s1", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
            "questions": [{"id": "q1", "prompt": "hi"}],
        },
        where="test-inherited",
    )
    with pytest.raises(ProvuiError, match="unrooted"):
        _assert_sweep_confined(cat, sweep_inherited, inherited_exp="experiment://acme/risk/dev/escaped/base")

    # 2. _assert_bundle_scheme_confined rejects cross-org experiment instead of swallowing RunSettingError.
    rf_cross_org = RunFile(
        settings=RunSettings(org="acme", domain="risk", env="dev", actor="alice", bundle_scheme="run"),
        agent=AgentSpec(name="a1", backend="litellm", model="openai/gpt-4o-mini", prompt="hi"),
        experiment="experiment://globex/risk/dev/p/e",
    )
    with pytest.raises(ProvuiError, match="experiment org"):
        _assert_bundle_scheme_confined(cat, rf_cross_org)

    # 3. Worker _execute_run_job and _execute_sweep_job resolve project://.../default's default_experiment
    # and fail closed when it targets an unrooted file store.
    exec_db = tmp_path / "exec.db"
    exec_store = SqliteExecutionStore(exec_db)
    ev_db = tmp_path / "ev.db"
    SqliteStore(ev_db, create=True)
    runs_root = tmp_path / "runs"
    runs_root.mkdir()

    run_exec = exec_store.upsert(
        ExecutionHandle(
            execution_id="exec-run-default-unrooted",
            kind="run",
            orchestrator_name="local",
            topology="in-process",
            status="running",
            requested_by="alice",
        )
    )
    run_spec_file = tmp_path / "run_spec.json"
    run_spec_file.write_text(
        json.dumps(
            {
                "run_file": {
                    "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
                    "agent": {"name": "a1", "backend": "litellm", "model": "openai/gpt-4o-mini", "prompt": "hi"},
                }
            }
        ),
        encoding="utf-8",
    )
    run_args = SimpleNamespace(
        executions_db=str(exec_db),
        execution_id=run_exec.execution_id,
        stream_file=str(tmp_path / "run.jsonl"),
        spec_file=str(run_spec_file),
        catalog_config=str(cfg_path),
        catalog_cache=str(cache_root),
        evidence_db=str(ev_db),
        runs_root=str(runs_root),
    )
    assert asyncio.run(_execute_run_job(run_args)) == 1
    finished_run = exec_store.get(run_exec.execution_id)
    assert finished_run is not None and finished_run.status == "failed"
    assert "unrooted" in (finished_run.error or "").lower()

    sweep_exec = exec_store.upsert(
        ExecutionHandle(
            execution_id="exec-sweep-default-unrooted",
            kind="sweep",
            orchestrator_name="local",
            topology="in-process",
            status="running",
            requested_by="alice",
        )
    )
    sweep_spec_file = tmp_path / "sweep_spec.json"
    sweep_spec_file.write_text(
        json.dumps(
            {
                "sweep": {
                    "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
                    "setups": [{"name": "s1", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
                    "questions": [{"id": "q1", "prompt": "hi"}],
                }
            }
        ),
        encoding="utf-8",
    )
    sweep_args = SimpleNamespace(
        executions_db=str(exec_db),
        execution_id=sweep_exec.execution_id,
        stream_file=str(tmp_path / "sweep.jsonl"),
        spec_file=str(sweep_spec_file),
        catalog_config=str(cfg_path),
        catalog_cache=str(cache_root),
        evidence_db=str(ev_db),
        runs_root=str(runs_root),
    )
    assert asyncio.run(_execute_sweep_job(sweep_args)) == 1
    finished_sweep = exec_store.get(sweep_exec.execution_id)
    assert finished_sweep is not None and finished_sweep.status == "failed"
    assert "unrooted" in (finished_sweep.error or "").lower()
