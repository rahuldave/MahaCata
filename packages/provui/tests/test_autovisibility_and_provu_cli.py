"""Regression tests for provui auto-visibility fixes, worker profile_pin and provu CLI additions."""

from __future__ import annotations

import asyncio
import json
import shutil
import stat
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx
import pytest
import yaml

from provcat import Catalog, EmptyConfig, Entry, NotFound, Store, Uri, YamlConfig, parse
from provevi import Experiment, SqliteStore, write_profile
from provrun import AgentSpec, ExecutionStore, RunFile, run_agent
from provrun.access import Grant
from provui import (
    ActionRequest,
    AllowAllBroker,
    ConfigError,
    PasswordFileAuthProvider,
    Principal,
    add_user,
    create_app,
    delete_user,
    load_users_file,
    save_users_file,
    set_user_password,
    update_user,
    verify_password,
)
from provui.catalog_api import (
    _descend_physical_target,
    _discover_catalog_items,
    _discover_manifest_folders,
    _enumerate_scheme_roots,
    _known_part_values,
)
from provui.cli import _resolve_repo_root
from provui.cli import main as provu_main
from provui.jobs import JobSupervisor
from provui.noun_api import _resolve_principal_tenant
from provui.worker import _execute_run_job, _execute_sweep_job

SECRET = "autovis-test-secret-0123456789abcdef"


def _seed_user(tmp_path: Path) -> tuple[Path, PasswordFileAuthProvider, dict[str, str]]:
    """Create a users file, auth provider and bearer header for tests."""
    users = tmp_path / "users.yaml"
    rec = add_user(
        users,
        user_id="alice",
        actor="alice@acme.com",
        display_name="Alice",
        org="acme",
        roles=["researcher", "systems", "compliance"],
        password="secret",
    )
    provider = PasswordFileAuthProvider(users, SECRET)
    token = provider.issue_bearer_token(rec.principal)
    return users, provider, {"Authorization": f"Bearer {token}"}


@pytest.mark.anyio
async def test_zero_run_experiment_autovisibility_and_eval_endpoints(tmp_path: Path) -> None:
    """Zero-run experiments committed in catalog appear in /experiments, /experiments/show and /evals/*."""
    _, provider, headers = _seed_user(tmp_path)
    exps_root = tmp_path / "exps"
    exps_root.mkdir()
    cfg_path = tmp_path / "provcat.yaml"
    cfg_doc = {
        "stores": {
            "s-exps": {"driver": "file", "root": str(exps_root)},
        },
        "schemes": {
            "experiment": {
                "parts": ["org", "team", "env", "project", "name"],
                "rest": "path",
                "target": "s-exps:///main/{team}/{env}/{project}/{name}/{path}",
                "tenant": "org",
            },
        },
        "projects": {
            "project://acme/finance/dev/tutorial": {
                "kind": "agent",
                "description": "Financial analysis tutorial",
                "owner": "alice@acme.com",
            }
        },
    }
    cfg_path.write_text(yaml.safe_dump(cfg_doc, sort_keys=False), encoding="utf-8")

    # Write a catalog-only experiment.yaml with ZERO runs in SQLite (omitted {org} part!).
    exp_dir = exps_root / "main" / "finance" / "dev" / "tutorial" / "q1"
    exp_dir.mkdir(parents=True)
    exp_yaml = (
        "kind: agent-eval\n"
        "description: Compare Q1 revenue extraction\n"
        "project: project://acme/finance/dev/tutorial\n"
        "type: fin-qa\n"
        "inputs: []\n"
        "metrics:\n"
        "  - accuracy\n"
    )
    (exp_dir / "experiment.yaml").write_text(exp_yaml, encoding="utf-8")

    store = SqliteStore(tmp_path / "evidence.db", create=True)
    source = YamlConfig(cfg_path, writable=True)
    app = create_app(auth_provider=provider, catalog_source=source, evidence_store=store)

    exp_uri = "experiment://acme/finance/dev/tutorial/q1"
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        # 1. GET /api/v1/experiments discovers the zero-run catalog experiment.
        r_list = await client.get("/api/v1/experiments", headers=headers)
        assert r_list.status_code == 200
        body = r_list.json()
        assert body["configured"] is True
        assert body["types"] == ["fin-qa"]
        assert body["projects"] == ["project://acme/finance/dev/tutorial"]
        assert body["apps"] == ["project://acme/finance/dev/tutorial"]
        assert len(body["experiments"]) == 1
        item = body["experiments"][0]
        assert item["uri"] == exp_uri
        assert item["runs"] == 0
        assert item["versions"] == 1
        assert item["project"] == "project://acme/finance/dev/tutorial"
        assert item["type"] == "fin-qa"
        assert item["kind"] == "agent-eval"
        assert item["description"] == "Compare Q1 revenue extraction"

        # Filters apply cleanly.
        r_proj = await client.get(
            "/api/v1/experiments",
            params={"project": "project://acme/finance/dev/tutorial"},
            headers=headers,
        )
        assert r_proj.status_code == 200 and len(r_proj.json()["experiments"]) == 1
        r_miss_type = await client.get("/api/v1/experiments", params={"type": "other"}, headers=headers)
        assert r_miss_type.status_code == 200 and r_miss_type.json()["experiments"] == []

        # 2. GET /api/v1/experiments/show returns HTTP 200 instead of 404.
        r_show = await client.get("/api/v1/experiments/show", params={"uri": exp_uri}, headers=headers)
        assert r_show.status_code == 200
        show_body = r_show.json()
        assert show_body["experiment"]["uri"] == exp_uri
        assert show_body["experiment"]["project"] == "project://acme/finance/dev/tutorial"
        assert show_body["experiment"]["type"] == "fin-qa"
        assert show_body["experiment"]["manifest"]["description"] == "Compare Q1 revenue extraction"
        assert show_body["runs"] == []
        assert len(show_body["versions"]) == 1
        assert show_body["versions"][0]["runs"] == []
        assert show_body["versions"][0]["sha256"]

        # Missing experiment still returns 404.
        r_missing = await client.get(
            "/api/v1/experiments/show",
            params={"uri": "experiment://acme/finance/dev/tutorial/does-not-exist"},
            headers=headers,
        )
        assert r_missing.status_code == 404

        # 3. Eval Workbench endpoints return 200 cleanly for the zero-run experiment.
        for path in (
            "/api/v1/evals/summary",
            "/api/v1/evals/leaderboard",
            "/api/v1/evals/runs",
            "/api/v1/evals/config",
        ):
            resp = await client.get(path, params={"experiment": exp_uri}, headers=headers)
            assert resp.status_code == 200, f"{path} failed: {resp.text}"
        cfg_body = (await client.get("/api/v1/evals/config", params={"experiment": exp_uri}, headers=headers)).json()
        assert "Compare Q1 revenue extraction" in cfg_body["experiment_yaml"]

    # 4. Broker denying catalog.read hides catalog-only experiments and returns 404 (non-oracle) on /experiments/show.
    class _DenyCatalogReadBroker(AllowAllBroker):
        def decide_action(self, req: ActionRequest) -> Grant:
            if req.action == "catalog.read":
                return Grant(
                    id="deny-cat",
                    uri=req.resource,
                    mode="read",
                    decision="deny",
                    reason="denied",
                    expires_at=None,
                    policy="t",
                )
            return super().decide_action(req)

    denied_app = create_app(
        auth_provider=provider,
        broker=_DenyCatalogReadBroker(),
        catalog_source=source,
        evidence_store=store,
    )
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=denied_app), base_url="http://test") as dclient:
        r_denied_list = await dclient.get("/api/v1/experiments", headers=headers)
        assert r_denied_list.status_code == 200 and r_denied_list.json()["experiments"] == []
        r_denied_show = await dclient.get("/api/v1/experiments/show", params={"uri": exp_uri}, headers=headers)
        assert r_denied_show.status_code == 404
        r_denied_missing = await dclient.get(
            "/api/v1/experiments/show",
            params={"uri": "experiment://acme/finance/dev/tutorial/nonexistent"},
            headers=headers,
        )
        assert r_denied_missing.status_code == 404


class _FakeAuthorityStore(Store):
    """In-memory Store supporting dynamic authority buckets (like lakefs://{org}-{domain}/...)."""

    driver = "fake-lakefs"

    def __init__(self, name: str, files: dict[str, bytes]) -> None:
        self.name = name
        self.options: dict[str, Any] = {}
        self._files = dict(files)

    def _key(self, uri: Uri) -> str:
        return f"{uri.authority}/" + "/".join(uri.segments)

    def stat(self, uri: Uri, cache: Any = None) -> Entry:
        key = self._key(uri).rstrip("/")
        if key in self._files:
            return Entry(uri, "file", len(self._files[key]), "commit:abc123")
        prefix = key + "/"
        if any(k.startswith(prefix) for k in self._files):
            return Entry(uri, "folder", None, "commit:abc123")
        raise NotFound(str(uri))

    def list(self, uri: Uri, cache: Any = None) -> list[Entry]:
        key = self._key(uri).rstrip("/")
        prefix = key + "/"
        seen: dict[str, str] = {}
        for fkey in self._files:
            if not fkey.startswith(prefix):
                continue
            rem = fkey[len(prefix) :]
            seg, sep, _ = rem.partition("/")
            if not seg:
                continue
            seen[seg] = "folder" if sep else seen.get(seg, "file")
        if not seen:
            raise NotFound(str(uri))
        out: list[Entry] = []
        for seg, kind in sorted(seen.items()):
            child_uri = parse(f"{str(uri).rstrip('/')}/{seg}")
            size = len(self._files[f"{prefix}{seg}"]) if kind == "file" else None
            out.append(Entry(child_uri, kind, size, "commit:abc123"))
        return out

    def fetch(self, uri: Uri, cache: Any = None) -> Path:
        raise NotFound(str(uri))

    def read(self, uri: Uri, cache: Any = None) -> bytes:
        key = self._key(uri).rstrip("/")
        if key not in self._files:
            raise NotFound(str(uri))
        return self._files[key]

    def pin(self, uri: Uri, cache: Any = None) -> Uri:
        self.stat(uri, cache)
        return parse(f"{uri.without_selector()}?at=commit:abc123")


def test_catalog_discovery_omitted_part_and_authority_placeholders(tmp_path: Path) -> None:
    """Catalog discovery handles omitted parts below static root, authority placeholders and warnings."""
    data_root = tmp_path / "data"
    (data_root / "main" / "finance" / "dev" / "reports").mkdir(parents=True)
    (data_root / "main" / "finance" / "dev" / "reports" / "q4.txt").write_text("45M", encoding="utf-8")

    cfg_doc: dict[str, Any] = {
        "stores": {
            "s-data": {"driver": "file", "root": str(data_root)},
            "s-unenum": {"driver": "file", "root": str(data_root)},
        },
        "schemes": {
            "data": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "s-data:///{ref}/{domain}/{env}/{path}",
                "ref": "main",
                "tenant": "org",
            },
            "lake": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "lakefs-fake://{org}-{domain}/{ref}/{env}/{path}",
                "ref": "main",
                "tenant": "org",
            },
            "mystery": {
                "parts": ["org", "region"],
                "rest": "path",
                "target": "s-unenum://{org}-{region}/{path}",
            },
        },
        "projects": {
            "project://acme/risk/dev/credit": {
                "kind": "agent",
                "description": "Risk credit",
            }
        },
        "tenants": {"acme": {}, "beta": {}},
    }
    cfg_path = tmp_path / "provcat.yaml"
    cfg_path.write_text(yaml.safe_dump(cfg_doc, sort_keys=False), encoding="utf-8")

    src = YamlConfig(cfg_path)
    view = src.load(None)
    cat = Catalog(view, cache_root=tmp_path / "cache")
    cat.stores["lakefs-fake"] = _FakeAuthorityStore(
        "lakefs-fake",
        {"acme-risk/main/dev/holdings.csv": b"sym,qty\nACME,10\n"},
    )

    warnings: list[str] = []
    items, roots, truncated = _discover_catalog_items(cat, view, None, warnings=warnings)
    assert truncated is False
    discovered_uris = {i["uri"] for i in items}
    # Omitted {org} part in `data` discovered automatically without entries:
    assert "data://acme/finance/dev" in discovered_uris
    assert "data://acme/finance/dev/reports" in discovered_uris
    # Authority placeholder in `lake` seeded from projects:/tenants: discovered automatically:
    assert "lake://acme/risk/dev" in discovered_uris
    assert "lake://acme/risk/dev/holdings.csv" in discovered_uris
    # Unresolvable authority placeholder (`{region}`) produces a non-fatal warning:
    assert any("mystery" in w for w in warnings)

    # Tenant isolation: when tenant="beta", omitted tenant part only uses "beta" (not "acme").
    view_beta = src.load("beta")
    cat_beta = Catalog(view_beta, cache_root=tmp_path / "cache", tenant="beta")
    items_beta, _, _ = _discover_catalog_items(cat_beta, view_beta, "data")
    assert all(i["uri"].startswith("data://beta/") for i in items_beta)

    # _discover_manifest_folders also handles authority placeholders cleanly.
    cat.stores["lakefs-fake"]._files["acme-risk/main/dev/model.yaml"] = b"provider: openai\npinned_model_id: gpt-4o\n"
    m_warnings: list[str] = []
    folders, _, _ = _discover_manifest_folders(cat, view, "lake", "model.yaml", warnings=m_warnings)
    assert any(f["uri"] == "lake://acme/risk/dev" for f in folders)


@pytest.mark.anyio
async def test_noun_api_verify_pinned_bundle_fallback(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """POST /api/v1/runs/{run_id}/verify verifies from pinned_bundle when local run folder is gone."""
    import boto3
    from moto.server import ThreadedMotoServer

    _, provider, headers = _seed_user(tmp_path)
    server = ThreadedMotoServer(ip_address="127.0.0.1", port=0)
    server.start()
    try:
        host, port = server.get_host_and_port()
        endpoint = f"http://{host}:{port}"
        monkeypatch.setenv("AWS_ACCESS_KEY_ID", "demo")
        monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "demo")
        monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")

        s3 = boto3.client(
            "s3",
            endpoint_url=endpoint,
            aws_access_key_id="demo",
            aws_secret_access_key="demo",
            region_name="us-east-1",
        )
        bucket = "acme-verify-runs"
        s3.create_bucket(Bucket=bucket)
        s3.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={"Status": "Enabled"})

        runs_root = tmp_path / "runs"
        cfg_path = tmp_path / "provcat.yaml"
        cfg_doc = {
            "stores": {
                "s3-runs": {"driver": "s3", "endpoint_url": endpoint},
            },
            "schemes": {
                "run": {
                    "parts": ["org", "domain", "env"],
                    "rest": "path",
                    "target": f"s3-runs://{bucket}/{{ref}}/{{domain}}/{{env}}/{{path}}",
                    "ref": "main",
                    "tenant": "org",
                }
            },
            "cache": {"root": str(tmp_path / "cache")},
        }
        cfg_path.write_text(yaml.safe_dump(cfg_doc, sort_keys=False), encoding="utf-8")
        source = YamlConfig(cfg_path)
        cat = Catalog(source.load(None), cache_root=tmp_path / "cache")

        store = SqliteStore(tmp_path / "evidence.db", create=True)
        agent = AgentSpec(
            name="analyst",
            backend="litellm",
            model="gpt-4o-mini",
            prompt="Summarize Q4",
            settings={"mock_response": "Q4 revenue $45M"},
        )
        outcome = await run_agent(
            agent,
            catalog=cat,
            org="acme",
            domain="finance",
            env="dev",
            actor="alice@acme.com",
            runs_root=runs_root,
            bundle_scheme="run",
            store=store,
        )
        assert outcome.status == "completed"
        assert outcome.bundle.pinned and "?at=commit:" in outcome.bundle.pinned

        # Delete local run folder completely (simulating CLI execution on another machine).
        shutil.rmtree(outcome.folder)
        assert not outcome.folder.exists()

        app = create_app(
            auth_provider=provider,
            catalog_source=source,
            catalog_cache=tmp_path / "cache",
            evidence_store=store,
        )
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            resp = await client.post(f"/api/v1/runs/{outcome.run_id}/verify", headers=headers)
            assert resp.status_code == 200
            body = resp.json()
            assert body["ok"] is True, f"unexpected verify problems: {body['problems']}"
            assert body["pinned"] == outcome.bundle.pinned

            # When catalog is unconfigured (EmptyConfig), missing local folder returns ok=False safely.
            app.state.catalog_source = EmptyConfig()
            resp_empty = await client.post(f"/api/v1/runs/{outcome.run_id}/verify", headers=headers)
            assert resp_empty.status_code == 200
            assert resp_empty.json()["ok"] is False
            assert "unavailable" in resp_empty.json()["problems"][0]
    finally:
        server.stop()


@pytest.mark.anyio
async def test_span_assessments_propagate_run_id_in_eval_api(tmp_path: Path) -> None:
    """Span-level assessments include parent run_id in /evals/assessments and /evals/runs."""
    _, provider, headers = _seed_user(tmp_path)
    store = SqliteStore(tmp_path / "evidence.db", create=True)
    cat = Catalog(EmptyConfig().load(None), cache_root=tmp_path / "cache")

    agent = AgentSpec(
        name="analyst",
        backend="litellm",
        model="gpt-4o-mini",
        prompt="Check Q4",
        settings={"mock_response": "Q4 revenue $45M"},
    )
    outcome = await run_agent(
        agent,
        catalog=cat,
        org="acme",
        domain="finance",
        env="dev",
        actor="alice@acme.com",
        runs_root=tmp_path / "runs",
        store=store,
    )
    # Find a real span_id recorded in provevi_events for this run (or insert one if OTel span is absent).
    from provevi.sqlite import connect as sqlite_connect

    conn = sqlite_connect(store.path)
    try:
        row = conn.execute(
            "SELECT span_id FROM provevi_events WHERE run_id = ? AND span_id IS NOT NULL LIMIT 1",
            (outcome.run_id,),
        ).fetchone()
        if row is not None and row[0]:
            span_id = str(row[0])
        else:
            span_id = "abcdef1234567890"
            conn.execute(
                "UPDATE provevi_events SET span_id = ? WHERE run_id = ? AND seq = 1",
                (span_id, outcome.run_id),
            )
            conn.commit()
    finally:
        conn.close()

    span_asmt = store.record_assessment(
        target_kind="span",
        target_id=span_id,
        name="tool_accuracy",
        value=1.0,
        rationale="Correct tool call arguments",
        source="human",
        created_by="alice@acme.com",
    )
    run_asmt = store.record_assessment(
        target_kind="run",
        target_id=outcome.run_id,
        name="overall",
        value=0.9,
        rationale="Good summary",
        source="human",
        created_by="alice@acme.com",
    )
    span_asmt_id = span_asmt["id"]
    run_asmt_id = run_asmt["id"]

    app = create_app(auth_provider=provider, catalog_source=EmptyConfig(), evidence_store=store)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        r_asmts = await client.get("/api/v1/evals/assessments", params={"include_runs": "true"}, headers=headers)
        assert r_asmts.status_code == 200
        by_id = {a["id"]: a for a in r_asmts.json()["assessments"]}
        assert span_asmt_id in by_id
        assert by_id[span_asmt_id]["target_kind"] == "span"
        assert by_id[span_asmt_id]["target_id"] == span_id
        assert by_id[span_asmt_id]["run_id"] == outcome.run_id
        assert by_id[run_asmt_id]["run_id"] == outcome.run_id

        r_runs = await client.get("/api/v1/evals/runs", headers=headers)
        assert r_runs.status_code == 200
        run_items = [r for r in r_runs.json()["runs"] if r["run_id"] == outcome.run_id]
        assert len(run_items) == 1
        span_in_run = [a for a in run_items[0]["assessments"] if a["id"] == span_asmt_id]
        assert len(span_in_run) == 1 and span_in_run[0]["run_id"] == outcome.run_id


@pytest.mark.anyio
async def test_saved_filters_returns_warnings_for_malformed_and_invalid_files(tmp_path: Path) -> None:
    """GET /api/v1/evals/saved-filters reports warnings for skipped files instead of dropping silently."""
    _, provider, headers = _seed_user(tmp_path)
    exps_root = tmp_path / "exps"
    sf_dir = exps_root / "acme" / "risk" / "dev" / "credit" / "base" / "saved_filters"
    sf_dir.mkdir(parents=True)
    (sf_dir / "valid_preset.yaml").write_text(
        "name: valid_preset\ndescription: High cost\nfilters:\n  status: completed\n",
        encoding="utf-8",
    )
    (sf_dir / "bad name!.yaml").write_text("filters:\n  status: failed\n", encoding="utf-8")
    (sf_dir / "broken.yaml").write_text("::: [unclosed yaml", encoding="utf-8")
    (sf_dir / "scalar_root.yaml").write_text("- just\n- a\n- list\n", encoding="utf-8")
    (sf_dir / "notes.txt").write_text("not yaml", encoding="utf-8")

    cfg_path = tmp_path / "provcat.yaml"
    cfg_path.write_text(
        yaml.safe_dump(
            {
                "stores": {"s-exps": {"driver": "file", "root": str(exps_root)}},
                "schemes": {
                    "experiment": {
                        "parts": ["org", "team", "env", "project", "name"],
                        "rest": "path",
                        "target": "s-exps:///{org}/{team}/{env}/{project}/{name}/{path}",
                    }
                },
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    store = SqliteStore(tmp_path / "evidence.db", create=True)
    app = create_app(auth_provider=provider, catalog_source=YamlConfig(cfg_path), evidence_store=store)

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        resp = await client.get(
            "/api/v1/evals/saved-filters",
            params={"experiment": "experiment://acme/risk/dev/credit/base"},
            headers=headers,
        )
        assert resp.status_code == 200
        body = resp.json()
        assert [f["name"] for f in body["saved_filters"]] == ["valid_preset"]
        warnings = body["warnings"]
        assert any("bad name!.yaml" in w for w in warnings)
        assert any("broken.yaml" in w for w in warnings)
        assert any("scalar_root.yaml" in w for w in warnings)
        assert any("notes.txt" in w for w in warnings)


@pytest.mark.anyio
async def test_worker_and_api_profile_pin_forwarding(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """profile_pin is accepted by /runs and /evals/sweeps and forwarded by worker to start_run/run_sweep."""
    _, provider, headers = _seed_user(tmp_path)
    profiles_root = tmp_path / "profiles"
    profiles_root.mkdir()
    cfg_path = tmp_path / "provcat.yaml"
    cfg_path.write_text(
        yaml.safe_dump(
            {
                "stores": {"s-prof": {"driver": "file", "root": str(profiles_root)}},
                "schemes": {
                    "profile": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "s-prof:///{org}/{domain}/{env}/{path}",
                    }
                },
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    source = YamlConfig(cfg_path)
    cat = Catalog(source.load(None), cache_root=tmp_path / "cache")
    prof_uri = "profile://acme/finance/dev/strict-tier"
    # Write a profile file on disk so confinement checks pass.
    p_dir = profiles_root / "acme" / "finance" / "dev" / "strict-tier"
    p_dir.mkdir(parents=True)
    (p_dir / "profile.yaml").write_text("name: strict-tier\nauthority_level: L2\n", encoding="utf-8")
    _ = cat
    _ = write_profile

    store = SqliteStore(tmp_path / "evidence.db", create=True)
    exec_store = ExecutionStore(tmp_path / "executions.db")
    sup = JobSupervisor(
        exec_store,
        work_dir=tmp_path / "work",
        catalog_config=str(cfg_path),
        catalog_cache=tmp_path / "cache",
        evidence_db=tmp_path / "evidence.db",
        runs_root=tmp_path / "runs",
    )
    monkeypatch.setattr(sup, "dispatch", lambda: None)

    app = create_app(
        auth_provider=provider,
        catalog_source=source,
        evidence_store=store,
        job_supervisor=sup,
    )
    pin_uri = f"{prof_uri}?at=commit:abc123"

    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        # 1. Dry-run and enqueue single run with profile_pin
        run_payload = {
            "run": {"org": "acme", "domain": "finance", "env": "dev", "actor": "alice@acme.com"},
            "agent": {"name": "a1", "backend": "litellm", "model": "gpt-4o-mini", "prompt": "hi"},
            "profile_pin": pin_uri,
            "dry_run": True,
        }
        r_dry = await client.post("/api/v1/runs", json=run_payload, headers=headers)
        assert r_dry.status_code == 200
        assert r_dry.json()["profile_pin"] == pin_uri

        run_payload["dry_run"] = False
        r_enq = await client.post("/api/v1/runs", json=run_payload, headers=headers)
        assert r_enq.status_code == 202
        exec_id = r_enq.json()["execution_id"]
        spec_path = tmp_path / "work" / exec_id / "spec.json"
        spec_doc = json.loads(spec_path.read_text(encoding="utf-8"))
        assert spec_doc["profile_pin"] == pin_uri

        # Invalid profile_pin rejected with 400
        bad_payload = {**run_payload, "profile_pin": "data://acme/finance/dev/x"}
        assert (await client.post("/api/v1/runs", json=bad_payload, headers=headers)).status_code == 400

        # 2. Enqueue sweep with profile_pin
        sweep_payload = {
            "sweep": {
                "run": {"org": "acme", "domain": "finance", "env": "dev", "actor": "alice@acme.com"},
                "setups": [{"name": "s1", "backend": "litellm", "model": "gpt-4o-mini"}],
                "questions": [{"id": "q1", "prompt": "hi"}],
            },
            "profile_pin": pin_uri,
        }
        r_sw = await client.post("/api/v1/evals/sweeps", json=sweep_payload, headers=headers)
        assert r_sw.status_code == 202
        sw_exec_id = r_sw.json()["execution"]["execution_id"]
        sw_spec_path = tmp_path / "work" / sw_exec_id / "spec.json"
        sw_spec_doc = json.loads(sw_spec_path.read_text(encoding="utf-8"))
        assert sw_spec_doc["profile_pin"] == pin_uri

    # 3. Verify _execute_run_job forwards profile_pin into start_run()
    captured_run_kw: dict[str, Any] = {}

    class _FakeLive:
        def __init__(self) -> None:
            self.feed = SimpleNamespace(run_id="run-fake-1")

        def cancel(self) -> None:
            pass

        async def follow(self):
            yield {"n": 1, "type": "done", "status": "completed", "run_id": "run-fake-1"}

        async def result(self):
            return SimpleNamespace(
                run_id="run-fake-1",
                status="completed",
                bundle=SimpleNamespace(uri=None, pinned=None),
                error=None,
            )

    def _fake_start_run(rf: RunFile, **kw: Any) -> _FakeLive:
        captured_run_kw.update(kw)
        return _FakeLive()

    monkeypatch.setattr("provui.worker.start_run", _fake_start_run)
    run_args = SimpleNamespace(
        execution_id=exec_id,
        executions_db=str(tmp_path / "executions.db"),
        spec_file=str(spec_path),
        stream_file=str(tmp_path / "work" / exec_id / "stream.jsonl"),
        catalog_config=str(cfg_path),
        catalog_cache=str(tmp_path / "cache"),
        evidence_db=str(tmp_path / "evidence.db"),
        runs_root=str(tmp_path / "runs"),
    )
    rc_run = await _execute_run_job(run_args)
    assert rc_run == 0
    assert captured_run_kw.get("profile_pin") == pin_uri

    # 4. Verify _execute_sweep_job forwards profile_pin when run_sweep accepts it (and skips cleanly when not)
    captured_sweep_kw: dict[str, Any] = {}

    async def _fake_run_sweep_with_pin(spec: Any, *, profile_pin: str | None = None, **kw: Any) -> Any:
        captured_sweep_kw["profile_pin"] = profile_pin
        return SimpleNamespace(
            failed=0,
            skipped_dependency=0,
            cells=[],
            to_dict=lambda: {"cells": [], "failed": 0},
        )

    monkeypatch.setattr("provui.worker.run_sweep", _fake_run_sweep_with_pin)
    sw_args = SimpleNamespace(
        execution_id=sw_exec_id,
        executions_db=str(tmp_path / "executions.db"),
        spec_file=str(sw_spec_path),
        stream_file=str(tmp_path / "work" / sw_exec_id / "stream.jsonl"),
        catalog_config=str(cfg_path),
        catalog_cache=str(tmp_path / "cache"),
        evidence_db=str(tmp_path / "evidence.db"),
        runs_root=str(tmp_path / "runs"),
    )
    rc_sw = await _execute_sweep_job(sw_args)
    assert rc_sw == 0
    assert captured_sweep_kw.get("profile_pin") == pin_uri

    # And when run_sweep does NOT accept profile_pin, _execute_sweep_job still succeeds cleanly.
    sw_exec_2 = sup.enqueue_sweep(
        actor="alice@acme.com",
        sweep_dict=sw_spec_doc["sweep"],
        profile_pin=pin_uri,
        dispatch_now=False,
    )
    called_no_pin = {"ok": False}

    async def _fake_run_sweep_no_pin(
        spec: Any,
        *,
        catalog: Any = None,
        runs_root: Any = None,
        mode: Any = None,
        bundle_scheme: Any = None,
        store: Any = None,
        project: Any = None,
        app: Any = None,
        skip_existing: Any = None,
        on_cell: Any = None,
    ) -> Any:
        called_no_pin["ok"] = True
        return SimpleNamespace(failed=0, skipped_dependency=0, cells=[], to_dict=lambda: {"cells": [], "failed": 0})

    monkeypatch.setattr("provui.worker.run_sweep", _fake_run_sweep_no_pin)
    sw_args_2 = SimpleNamespace(
        execution_id=sw_exec_2.execution_id,
        executions_db=str(tmp_path / "executions.db"),
        spec_file=str(tmp_path / "work" / sw_exec_2.execution_id / "spec.json"),
        stream_file=str(tmp_path / "work" / sw_exec_2.execution_id / "stream.jsonl"),
        catalog_config=str(cfg_path),
        catalog_cache=str(tmp_path / "cache"),
        evidence_db=str(tmp_path / "evidence.db"),
        runs_root=str(tmp_path / "runs"),
    )
    rc_sw2 = await _execute_sweep_job(sw_args_2)
    assert rc_sw2 == 0 and called_no_pin["ok"] is True


def test_provu_cli_user_update_delete_tours_and_permissions(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Exercise provu user update/delete, provu tours list/run, and provu permissions."""
    users_file = tmp_path / "users.yaml"
    assert (
        provu_main(
            [
                "user",
                "add",
                "--file",
                str(users_file),
                "--id",
                "bob",
                "--actor",
                "bob@acme.com",
                "--name",
                "Bob",
                "--org",
                "acme",
                "--roles",
                "researcher",
                "--groups",
                "team-a,team-b",
                "--password",
                "pw-initial",
            ]
        )
        == 0
    )
    capsys.readouterr()

    # Error when no update flags are given
    assert provu_main(["user", "update", "--file", str(users_file), "--id", "bob"]) == 1
    assert "at least one field" in capsys.readouterr().err

    # Update actor, name, org, roles, and groups atomically while preserving password hash
    assert (
        provu_main(
            [
                "user",
                "update",
                "--file",
                str(users_file),
                "--id",
                "bob",
                "--actor",
                "robert@beta.com",
                "--name",
                "Robert",
                "--org",
                "beta",
                "--roles",
                "systems,compliance",
                "--groups",
                "ops",
            ]
        )
        == 0
    )
    assert "updated user bob" in capsys.readouterr().out
    loaded = load_users_file(users_file)
    assert loaded["bob"].principal.actor == "robert@beta.com"
    assert loaded["bob"].principal.display_name == "Robert"
    assert loaded["bob"].principal.org == "beta"
    assert loaded["bob"].principal.roles == ("systems", "compliance")
    assert loaded["bob"].principal.groups == ("ops",)
    assert verify_password("pw-initial", loaded["bob"].password_hash)

    # Clearing groups with empty string works via CLI and Python API
    assert provu_main(["user", "update", "--file", str(users_file), "--id", "bob", "--groups", ""]) == 0
    capsys.readouterr()
    assert load_users_file(users_file)["bob"].principal.groups == ()

    # Unknown user update/delete returns 1
    assert provu_main(["user", "update", "--file", str(users_file), "--id", "ghost", "--org", "x"]) == 1
    capsys.readouterr()
    assert provu_main(["user", "delete", "--file", str(users_file), "--id", "ghost"]) == 1
    capsys.readouterr()

    # provu permissions: single-action JSON + full-matrix text + read-only effective check
    assert (
        provu_main(
            [
                "permissions",
                "--users",
                str(users_file),
                "--id",
                "bob",
                "--action",
                "run.create",
                "--resource",
                "experiment://beta/risk/dev/p/e1",
                "--json",
            ]
        )
        == 0
    )
    perm_json = json.loads(capsys.readouterr().out)
    assert perm_json["broker"] == "allow_all"
    assert perm_json["principal"]["id"] == "bob"
    assert len(perm_json["decisions"]) == 1
    assert perm_json["decisions"][0]["action"] == "run.create"
    assert perm_json["decisions"][0]["decision"] == "grant"
    assert perm_json["decisions"][0]["granted"] is True

    assert (
        provu_main(
            [
                "permissions",
                "--users",
                str(users_file),
                "--id",
                "bob",
                "--resource",
                "data://beta/risk/dev/f.txt",
                "--read-only",
                "--json",
            ]
        )
        == 0
    )
    perm_ro = json.loads(capsys.readouterr().out)
    assert len(perm_ro["decisions"]) >= 10
    assert any(e["action"] == "catalog.write" and e["decision"] == "deny" for e in perm_ro["effective"])

    assert provu_main(["permissions", "--users", str(users_file), "--id", "bob"]) == 0
    perm_text = capsys.readouterr().out
    assert "user=bob" in perm_text and "catalog.read\tgrant" in perm_text

    assert provu_main(["permissions", "--users", str(users_file), "--id", "nobody"]) == 1
    capsys.readouterr()

    # Delete user via CLI and verify atomic removal + owner-only permissions
    assert provu_main(["user", "delete", "--file", str(users_file), "--id", "bob"]) == 0
    assert "deleted user bob" in capsys.readouterr().out
    assert load_users_file(users_file) == {}
    assert stat.S_IMODE(users_file.stat().st_mode) == 0o600

    # Also verify Python auth helpers directly
    add_user(users_file, user_id="eve", actor="eve@a", display_name="Eve", org="a", roles=["user"], password="pw")
    upd = update_user(users_file, "eve", org="z", roles=["executive"])
    assert upd.principal.org == "z" and upd.principal.roles == ("executive",)
    rem = delete_user(users_file, "eve")
    assert rem.principal.id == "eve" and load_users_file(users_file) == {}

    # provu tours list & run against an isolated repo root
    repo_root = tmp_path / "repo"
    script_path = repo_root / "tours" / "provcat-tutorial" / "run.sh"
    script_path.parent.mkdir(parents=True)
    marker = repo_root / "ran.txt"
    script_path.write_text(f"#!/usr/bin/env bash\necho ok > {marker}\n", encoding="utf-8")

    assert provu_main(["tours", "list", "--repo-root", str(repo_root), "--json"]) == 0
    tours_json = json.loads(capsys.readouterr().out)
    by_tid = {t["id"]: t for t in tours_json["tours"]}
    assert by_tid["provcat-tutorial"]["available"] is True
    assert by_tid["provevi-tutorial"]["available"] is False

    assert provu_main(["tours", "list", "--repo-root", str(repo_root)]) == 0
    tours_txt = capsys.readouterr().out
    assert "provcat-tutorial\ttutorial\tprovcat\tavailable" in tours_txt

    assert provu_main(["tours", "run", "provcat-tutorial", "--repo-root", str(repo_root)]) == 0
    assert marker.read_text(encoding="utf-8").strip() == "ok"

    # Reject unknown tour, unsupported --online, and missing script
    assert provu_main(["tours", "run", "no-such-tour", "--repo-root", str(repo_root)]) == 1
    capsys.readouterr()
    assert provu_main(["tours", "run", "provcat-tutorial", "--repo-root", str(repo_root), "--online"]) == 1
    capsys.readouterr()
    assert provu_main(["tours", "run", "provevi-tutorial", "--repo-root", str(repo_root)]) == 1
    capsys.readouterr()


def test_sync_sanity_imports() -> None:
    """Smoke-check Experiment and asyncio imports remain intact for type checkers."""
    assert Experiment is not None and asyncio is not None


@pytest.mark.anyio
async def test_verify_run_pinned_bundle_acl_and_cwd_shadowing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """MUST-FIX #1: verify_one_run enforces catalog.read on pinned_bundle and ignores CWD ./<run_id>/evidence."""
    import boto3
    from moto.server import ThreadedMotoServer

    _, provider, headers = _seed_user(tmp_path)
    server = ThreadedMotoServer(ip_address="127.0.0.1", port=0)
    server.start()
    try:
        host, port = server.get_host_and_port()
        endpoint = f"http://{host}:{port}"
        monkeypatch.setenv("AWS_ACCESS_KEY_ID", "demo")
        monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "demo")
        monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")

        s3 = boto3.client(
            "s3",
            endpoint_url=endpoint,
            aws_access_key_id="demo",
            aws_secret_access_key="demo",
            region_name="us-east-1",
        )
        bucket = "acme-mf1-runs"
        s3.create_bucket(Bucket=bucket)
        s3.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={"Status": "Enabled"})

        cfg_path = tmp_path / "provcat.yaml"
        cfg_path.write_text(
            yaml.safe_dump(
                {
                    "stores": {"s3-runs": {"driver": "s3", "endpoint_url": endpoint}},
                    "schemes": {
                        "run": {
                            "parts": ["org", "domain", "env"],
                            "rest": "path",
                            "target": f"s3-runs://{bucket}/{{ref}}/{{domain}}/{{env}}/{{path}}",
                            "ref": "main",
                            "tenant": "org",
                        }
                    },
                    "tenants": {"acme": {}, "globex": {}},
                    "cache": {"root": str(tmp_path / "cache")},
                },
                sort_keys=False,
            ),
            encoding="utf-8",
        )
        source = YamlConfig(cfg_path)
        cat = Catalog(source.load("acme"), cache_root=tmp_path / "cache", tenant="acme")
        store = SqliteStore(tmp_path / "evidence.db", create=True)
        agent = AgentSpec(
            name="analyst",
            backend="litellm",
            model="gpt-4o-mini",
            prompt="Check Q4",
            settings={"mock_response": "Q4 ok"},
        )
        outcome = await run_agent(
            agent,
            catalog=cat,
            org="acme",
            domain="finance",
            env="dev",
            actor="alice@acme.com",
            runs_root=tmp_path / "runs",
            bundle_scheme="run",
            store=store,
        )
        assert outcome.status == "completed" and outcome.bundle.pinned
        shutil.rmtree(outcome.folder)

        # Plant a rogue ./<run_id>/evidence in server CWD to test CWD shadowing trap.
        rogue_cwd = tmp_path / "rogue_cwd"
        rogue_ev = rogue_cwd / outcome.run_id / "evidence"
        rogue_ev.mkdir(parents=True)
        (rogue_ev / "events.jsonl").write_text("CORRUPT-CWD-TRAP\n", encoding="utf-8")
        monkeypatch.chdir(rogue_cwd)

        app = create_app(
            auth_provider=provider,
            catalog_source=source,
            catalog_cache=tmp_path / "cache",
            evidence_store=store,
        )
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            resp = await client.post(f"/api/v1/runs/{outcome.run_id}/verify", headers=headers)
            assert resp.status_code == 200
            body = resp.json()
            assert body["ok"] is True, f"CWD trap shadowed pinned_bundle: {body['problems']}"
            assert body["pinned"] == outcome.bundle.pinned

        # Deny catalog.read on either physical pinned_bundle or logical bundle_uri -> HTTP 403.
        for deny_prefix in ("run://acme/", "s3-runs://"):

            class _DenyBundleReadBroker(AllowAllBroker):
                def __init__(self, prefix: str = deny_prefix) -> None:
                    super().__init__()
                    self._prefix = prefix

                def decide_action(self, req: ActionRequest) -> Grant:
                    if req.action == "catalog.read" and req.resource.startswith(self._prefix):
                        return Grant(
                            id="deny-bundle",
                            uri=req.resource,
                            mode="read",
                            decision="deny",
                            reason="denied bundle",
                            expires_at=None,
                            policy="t",
                        )
                    return super().decide_action(req)

            denied_app = create_app(
                auth_provider=provider,
                broker=_DenyBundleReadBroker(),
                catalog_source=source,
                catalog_cache=tmp_path / "cache",
                evidence_store=store,
            )
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=denied_app), base_url="http://test"
            ) as dclient:
                r_deny = await dclient.post(f"/api/v1/runs/{outcome.run_id}/verify", headers=headers)
                assert r_deny.status_code == 403
    finally:
        server.stop()


@pytest.mark.anyio
async def test_experiments_broker_filtering_comparable_and_non_oracle(tmp_path: Path) -> None:
    """MUST-FIX #2: /experiments and comparable filter by run.read, and experiment.yaml ACL is uniform & non-oracle."""
    from provevi import EvidenceEvent, sha256_bytes

    _, provider, headers = _seed_user(tmp_path)
    exps_root = tmp_path / "exps"
    for org, name, proj_org in (("acme", "q1", "acme"), ("beta", "q1", "beta"), ("acme", "zero", "acme")):
        d = exps_root / org / "fin" / "dev" / "p1" / name
        d.mkdir(parents=True)
        (d / "experiment.yaml").write_text(
            f"kind: agent-eval\ndescription: {org}-{name}\nproject: project://{proj_org}/fin/dev/p1\ntype: fin-qa\n",
            encoding="utf-8",
        )
    cfg_path = tmp_path / "provcat.yaml"
    cfg_path.write_text(
        yaml.safe_dump(
            {
                "stores": {"s-exps": {"driver": "file", "root": str(exps_root)}},
                "schemes": {
                    "experiment": {
                        "parts": ["org", "team", "env", "project", "name"],
                        "rest": "path",
                        "target": "s-exps:///{org}/{team}/{env}/{project}/{name}/{path}",
                    }
                },
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    source = YamlConfig(cfg_path)
    store = SqliteStore(tmp_path / "evidence.db", create=True)
    acme_exp = "experiment://acme/fin/dev/p1/q1"
    beta_exp = "experiment://beta/fin/dev/p1/q1"
    zero_exp = "experiment://acme/fin/dev/p1/zero"

    for rid, org, exp_uri, actor in (
        ("run-acme-1", "acme", acme_exp, "alice@acme.com"),
        ("run-beta-1", "beta", beta_exp, "bob@beta.com"),
    ):
        ev_dir = tmp_path / "runs" / rid / "evidence"
        ev_dir.mkdir(parents=True)
        writer = store.open_run(rid, ev_dir)
        ev_line = EvidenceEvent(
            rid,
            0,
            "2026-12-08T00:00:00.000000Z",
            "run_created",
            "RunContext",
            actor,
            (exp_uri,),
            {
                "org": org,
                "domain": "fin",
                "env": "dev",
                "mode": "strict",
                "agent": "a1",
                "backend": "litellm",
                "project": f"project://{org}/fin/dev/p1",
                "experiment": exp_uri,
                "experiment_pin": f"{exp_uri}?at=commit:abc",
                "experiment_sha256": "a" * 64,
                "experiment_project": f"project://{org}/fin/dev/p1",
                "experiment_type": "fin-qa",
                "spec": {"name": "a1", "backend": "litellm", "model": "gpt-4o-mini"},
            },
            None,
            "observed",
            None,
        ).line()
        writer.append(ev_line)
        writer.close()
        writer.seal(
            {
                "run_id": rid,
                "events": 1,
                "last": sha256_bytes(ev_line.encode()),
                "payloads": [],
                "complete": True,
                "problems": [],
            }
        )

    class _TenantAndYamlBroker(AllowAllBroker):
        def decide_action(self, req: ActionRequest) -> Grant:
            if req.action == "run.read" and req.resource.startswith("experiment://beta/"):
                return Grant(
                    id="deny-beta",
                    uri=req.resource,
                    mode="read",
                    decision="deny",
                    reason="other tenant",
                    expires_at=None,
                    policy="t",
                )
            if req.action == "catalog.read" and req.resource.endswith("/experiment.yaml"):
                return Grant(
                    id="deny-yaml",
                    uri=req.resource,
                    mode="read",
                    decision="deny",
                    reason="manifest denied",
                    expires_at=None,
                    policy="t",
                )
            return super().decide_action(req)

    app = create_app(
        auth_provider=provider,
        broker=_TenantAndYamlBroker(),
        catalog_source=source,
        evidence_store=store,
    )
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        r_list = await client.get("/api/v1/experiments", headers=headers)
        assert r_list.status_code == 200
        lbody = r_list.json()
        assert [e["uri"] for e in lbody["experiments"]] == [acme_exp]
        assert lbody["projects"] == ["project://acme/fin/dev/p1"]
        assert lbody["apps"] == ["project://acme/fin/dev/p1"]

        # show_experiment on SQLite experiment: comparable excludes beta, denied experiment.yaml hides manifest.
        r_show = await client.get("/api/v1/experiments/show", params={"uri": acme_exp}, headers=headers)
        assert r_show.status_code == 200
        sbody = r_show.json()
        assert all(c["uri"] != beta_exp for c in sbody["comparable"])
        assert sbody["experiment"]["manifest"] is None

        # Zero-run catalog experiment with denied experiment.yaml returns 404 (not 403 oracle).
        r_zero = await client.get("/api/v1/experiments/show", params={"uri": zero_exp}, headers=headers)
        assert r_zero.status_code == 404


@pytest.mark.anyio
async def test_catalog_items_broker_filtering_and_descend_cap(tmp_path: Path) -> None:
    """MUST-FIX #3: /catalog/items filters items and roots via broker; _descend_physical_target caps results."""
    _, provider, headers = _seed_user(tmp_path)
    data_root = tmp_path / "data"
    (data_root / "acme" / "demo").mkdir(parents=True)
    (data_root / "acme" / "demo" / "a.txt").write_text("a", encoding="utf-8")
    (data_root / "globex" / "demo").mkdir(parents=True)
    (data_root / "globex" / "demo" / "g.txt").write_text("g", encoding="utf-8")

    cfg_path = tmp_path / "provcat.yaml"
    cfg_path.write_text(
        yaml.safe_dump(
            {
                "stores": {"s-data": {"driver": "file", "root": str(data_root)}},
                "tenants": {"acme": {}, "globex": {}},
                "schemes": {
                    "files": {
                        "parts": ["org", "proj"],
                        "rest": "path",
                        "target": "s-data:///{org}/{proj}/{path}",
                        "tenant": "org",
                    }
                },
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    source = YamlConfig(cfg_path)

    class _DenyGlobexBroker(AllowAllBroker):
        def decide_action(self, req: ActionRequest) -> Grant:
            if req.action == "catalog.read" and "globex" in req.resource:
                return Grant(
                    id="deny-g",
                    uri=req.resource,
                    mode="read",
                    decision="deny",
                    reason="tenant denied",
                    expires_at=None,
                    policy="t",
                )
            return super().decide_action(req)

    app = create_app(auth_provider=provider, broker=_DenyGlobexBroker(), catalog_source=source)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        resp = await client.get("/api/v1/catalog/items", headers=headers)
        assert resp.status_code == 200
        body = resp.json()
        item_uris = [i["uri"] for i in body["items"]]
        root_uris = [r["uri"] for r in body["roots"]]
        assert any("acme" in u for u in item_uris)
        assert not any("globex" in u for u in item_uris)
        assert not any("globex" in u for u in root_uris)

    # Cap amplification in _descend_physical_target: 10 folders x 10 omitted tenants = 100 > max_results=12.
    amp_root = tmp_path / "amp"
    for i in range(10):
        (amp_root / f"d{i}").mkdir(parents=True)
    amp_cfg = tmp_path / "amp.yaml"
    amp_cfg.write_text(
        yaml.safe_dump(
            {
                "stores": {"s-amp": {"driver": "file", "root": str(amp_root)}},
                "schemes": {
                    "amp": {
                        "parts": ["org", "domain"],
                        "rest": "path",
                        "target": "s-amp:///{domain}/{path}",
                    }
                },
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    amp_src = YamlConfig(amp_cfg)
    amp_cat = Catalog(amp_src.load(None), cache_root=tmp_path / "cache")
    found, trunc, _, ok, _ = _descend_physical_target(
        amp_cat,
        "amp",
        ["org", "domain"],
        None,
        "path",
        "s-amp://",
        "s-amp:///{domain}/{path}",
        {},
        {"org": [f"t{i}" for i in range(10)], "domain": []},
        visit_budget=500,
        max_results=12,
    )
    assert ok is True
    assert len(found) == 12
    assert trunc is True


@pytest.mark.anyio
async def test_profile_pin_conflict_rejected_and_profile_yaml_acl(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """MUST-FIX #8: conflicting run.profile_pin vs payload.profile_pin fails 400; profile.yaml ACL enforced."""
    _, provider, headers = _seed_user(tmp_path)
    profiles_root = tmp_path / "profiles"
    for name in ("p1", "p2"):
        p_dir = profiles_root / "acme" / "finance" / "dev" / name
        p_dir.mkdir(parents=True)
        (p_dir / "profile.yaml").write_text(f"name: {name}\nauthority_level: L2\n", encoding="utf-8")

    cfg_path = tmp_path / "provcat.yaml"
    cfg_path.write_text(
        yaml.safe_dump(
            {
                "stores": {"s-prof": {"driver": "file", "root": str(profiles_root)}},
                "schemes": {
                    "profile": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "s-prof:///{org}/{domain}/{env}/{path}",
                    }
                },
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    source = YamlConfig(cfg_path)
    store = SqliteStore(tmp_path / "evidence.db", create=True)
    sup = JobSupervisor(
        ExecutionStore(tmp_path / "executions.db"),
        work_dir=tmp_path / "work",
        catalog_config=str(cfg_path),
        catalog_cache=tmp_path / "cache",
        evidence_db=tmp_path / "evidence.db",
        runs_root=tmp_path / "runs",
    )
    monkeypatch.setattr(sup, "dispatch", lambda: None)

    p1 = "profile://acme/finance/dev/p1?at=commit:111"
    p2 = "profile://acme/finance/dev/p2?at=commit:222"

    app = create_app(auth_provider=provider, catalog_source=source, evidence_store=store, job_supervisor=sup)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        # Conflicting run.profile_pin vs top-level profile_pin rejected on /runs (YAML & guided) and /evals/sweeps.
        conflict_yaml = (
            f"run:\n  org: acme\n  domain: finance\n  env: dev\n  actor: alice@acme.com\n  profile_pin: {p1}\n"
            "agent:\n  name: a1\n  backend: litellm\n  model: gpt-4o-mini\n  prompt: hi\n"
        )
        r_run_conf = await client.post(
            "/api/v1/runs",
            json={"yaml": conflict_yaml, "profile_pin": p2, "dry_run": True},
            headers=headers,
        )
        assert r_run_conf.status_code == 400
        assert "conflicting profile_pin" in r_run_conf.json()["detail"]

        r_sw_conf = await client.post(
            "/api/v1/evals/sweeps",
            json={
                "sweep": {
                    "run": {
                        "org": "acme",
                        "domain": "finance",
                        "env": "dev",
                        "actor": "alice@acme.com",
                        "profile_pin": p1,
                    },
                    "setups": [{"name": "s1", "backend": "litellm", "model": "gpt-4o-mini"}],
                    "questions": [{"id": "q1", "prompt": "hi"}],
                },
                "profile_pin": p2,
            },
            headers=headers,
        )
        assert r_sw_conf.status_code == 400
        assert "conflicting profile_pin" in r_sw_conf.json()["detail"]

        # Matching canonical pin succeeds and writes eff_profile_pin back into run_file["run"]["profile_pin"].
        r_run_ok = await client.post(
            "/api/v1/runs",
            json={"yaml": conflict_yaml, "profile_pin": f"  {p1}  ", "dry_run": True},
            headers=headers,
        )
        assert r_run_ok.status_code == 200
        assert r_run_ok.json()["profile_pin"] == p1
        assert r_run_ok.json()["run_file"]["run"]["profile_pin"] == p1

    # Denying catalog.read on <folder>/profile.yaml blocks both /runs and /evals/sweeps with 403.
    class _DenyProfileYamlBroker(AllowAllBroker):
        def decide_action(self, req: ActionRequest) -> Grant:
            if req.action == "catalog.read" and req.resource == "profile://acme/finance/dev/p1/profile.yaml":
                return Grant(
                    id="deny-prof-yaml",
                    uri=req.resource,
                    mode="read",
                    decision="deny",
                    reason="profile.yaml denied",
                    expires_at=None,
                    policy="t",
                )
            return super().decide_action(req)

    denied_app = create_app(
        auth_provider=provider,
        broker=_DenyProfileYamlBroker(),
        catalog_source=source,
        evidence_store=store,
        job_supervisor=sup,
    )
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=denied_app), base_url="http://test") as dclient:
        r_deny_run = await dclient.post(
            "/api/v1/runs",
            json={
                "run": {"org": "acme", "domain": "finance", "env": "dev", "actor": "alice@acme.com"},
                "agent": {"name": "a1", "backend": "litellm", "model": "gpt-4o-mini", "prompt": "hi"},
                "profile_pin": p1,
                "dry_run": True,
            },
            headers=headers,
        )
        assert r_deny_run.status_code == 403

        r_deny_sw = await dclient.post(
            "/api/v1/evals/sweeps",
            json={
                "sweep": {
                    "run": {"org": "acme", "domain": "finance", "env": "dev", "actor": "alice@acme.com"},
                    "setups": [{"name": "s1", "backend": "litellm", "model": "gpt-4o-mini"}],
                    "questions": [{"id": "q1", "prompt": "hi"}],
                },
                "profile_pin": p1,
            },
            headers=headers,
        )
        assert r_deny_sw.status_code == 403


@pytest.mark.anyio
async def test_span_assessment_shared_span_id_filtered_by_run_id(tmp_path: Path) -> None:
    """MUST-FIX #9: when two runs share a span_id, ?run_id=<rid> attributes row_out['run_id'] to <rid>."""
    from provevi.sqlite import connect as sqlite_connect

    _, provider, headers = _seed_user(tmp_path)
    store = SqliteStore(tmp_path / "evidence.db", create=True)
    cat = Catalog(EmptyConfig().load(None), cache_root=tmp_path / "cache")
    agent = AgentSpec(
        name="a1",
        backend="litellm",
        model="gpt-4o-mini",
        prompt="hi",
        settings={"mock_response": "ok"},
    )
    out_a = await run_agent(
        agent,
        catalog=cat,
        org="acme",
        domain="fin",
        env="dev",
        actor="alice@acme.com",
        runs_root=tmp_path / "r",
        store=store,
    )
    out_b = await run_agent(
        agent,
        catalog=cat,
        org="acme",
        domain="fin",
        env="dev",
        actor="alice@acme.com",
        runs_root=tmp_path / "r",
        store=store,
    )
    shared_span = "sharedspan123456"
    conn = sqlite_connect(store.path)
    try:
        conn.execute("UPDATE provevi_events SET span_id = ? WHERE run_id = ? AND seq = 1", (shared_span, out_a.run_id))
        conn.execute("UPDATE provevi_events SET span_id = ? WHERE run_id = ? AND seq = 1", (shared_span, out_b.run_id))
        conn.commit()
    finally:
        conn.close()

    asmt = store.record_assessment(
        target_kind="span",
        target_id=shared_span,
        name="quality",
        value=1.0,
        source="human",
        created_by="alice@acme.com",
    )

    app = create_app(auth_provider=provider, catalog_source=EmptyConfig(), evidence_store=store)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        r_a = await client.get("/api/v1/evals/assessments", params={"run_id": out_a.run_id}, headers=headers)
        assert r_a.status_code == 200
        a_items = [x for x in r_a.json()["assessments"] if x["id"] == asmt["id"]]
        assert len(a_items) == 1 and a_items[0]["run_id"] == out_a.run_id

        r_b = await client.get("/api/v1/evals/assessments", params={"run_id": out_b.run_id}, headers=headers)
        assert r_b.status_code == 200
        b_items = [x for x in r_b.json()["assessments"] if x["id"] == asmt["id"]]
        assert len(b_items) == 1 and b_items[0]["run_id"] == out_b.run_id


def test_save_users_file_preserves_mode_and_uses_lock(tmp_path: Path) -> None:
    """MUST-FIX #10b: save_users_file preserves existing file mode and mutators use sibling .lock."""
    users_file = tmp_path / "users.yaml"
    add_user(
        users_file,
        user_id="alice",
        actor="alice@acme.com",
        display_name="Alice",
        org="acme",
        roles=["researcher"],
        password="pw1",
    )
    assert stat.S_IMODE(users_file.stat().st_mode) == 0o600
    assert (tmp_path / "users.yaml.lock").is_file()

    # Custom mode (e.g. 0o640 for group service account) is preserved across save/update/set_user_password.
    users_file.chmod(0o640)
    update_user(users_file, "alice", display_name="Alice Updated")
    assert stat.S_IMODE(users_file.stat().st_mode) == 0o640

    set_user_password(users_file, "alice", "pw2")
    assert stat.S_IMODE(users_file.stat().st_mode) == 0o640

    save_users_file(users_file, load_users_file(users_file))
    assert stat.S_IMODE(users_file.stat().st_mode) == 0o640
    assert verify_password("pw2", load_users_file(users_file)["alice"].password_hash)


def test_update_user_invalid_principal_raises_config_error(tmp_path: Path) -> None:
    """update_user wraps Principal ValueError into ConfigError."""
    users_file = tmp_path / "users.yaml"
    add_user(
        users_file,
        user_id="alice",
        actor="alice@acme.com",
        display_name="Alice",
        org="acme",
        roles=["researcher"],
        password="pw1",
    )
    with pytest.raises(ConfigError):
        update_user(users_file, "alice", roles=["not-a-valid-role"])


def test_cli_resolve_repo_root_and_tours_run_online(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Exercise _resolve_repo_root env/walk/fallback branches and provu tours run --online."""
    env_repo = tmp_path / "env_repo"
    env_repo.mkdir()
    monkeypatch.setenv("PROVUI_REPO_ROOT", str(env_repo))
    assert _resolve_repo_root(None) == env_repo.resolve()

    monkeypatch.delenv("PROVUI_REPO_ROOT", raising=False)
    walk_repo = tmp_path / "walk_repo"
    (walk_repo / "tours").mkdir(parents=True)
    nested = walk_repo / "a" / "b"
    nested.mkdir(parents=True)
    monkeypatch.chdir(nested)
    assert _resolve_repo_root(None) == walk_repo.resolve()

    empty_dir = tmp_path / "no_tours"
    empty_dir.mkdir()
    monkeypatch.chdir(empty_dir)
    monkeypatch.setattr("provui.cli.__file__", str(empty_dir / "cli.py"))
    assert _resolve_repo_root(None) == empty_dir.resolve()

    # Run a tour with supports_online=True and verify --online is forwarded.
    repo_root = tmp_path / "online_repo"
    script_path = repo_root / "tours" / "tutorial" / "run.sh"
    script_path.parent.mkdir(parents=True)
    marker = repo_root / "args.txt"
    script_path.write_text(f'#!/usr/bin/env bash\necho "$1" > {marker}\n', encoding="utf-8")
    assert provu_main(["tours", "run", "tutorial", "--repo-root", str(repo_root), "--online"]) == 0
    assert marker.read_text(encoding="utf-8").strip() == "--online"


@pytest.mark.anyio
async def test_profile_pin_validation_unrooted_and_saved_filters_provcat(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cover profile_pin error branches in /runs and /evals/sweeps plus .provcat skip in saved-filters."""
    _, provider, headers = _seed_user(tmp_path)
    exps_root = tmp_path / "exps"
    sf_dir = exps_root / "acme" / "fin" / "dev" / "p1" / "base" / "saved_filters"
    sf_dir.mkdir(parents=True)
    (sf_dir / ".provcat").write_text("metadata", encoding="utf-8")
    (sf_dir / "ok.yaml").write_text("description: ok\nfilters:\n  status: completed\n", encoding="utf-8")

    cfg_path = tmp_path / "provcat.yaml"
    cfg_path.write_text(
        yaml.safe_dump(
            {
                "stores": {
                    "s-unrooted": {"driver": "file"},
                    "s-exps": {"driver": "file", "root": str(exps_root)},
                },
                "schemes": {
                    "profile": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "s-unrooted:///{org}/{domain}/{env}/{path}",
                    },
                    "experiment": {
                        "parts": ["org", "team", "env", "project", "name"],
                        "rest": "path",
                        "target": "s-exps:///{org}/{team}/{env}/{project}/{name}/{path}",
                    },
                },
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    source = YamlConfig(cfg_path)
    store = SqliteStore(tmp_path / "evidence.db", create=True)
    sup = JobSupervisor(
        ExecutionStore(tmp_path / "executions.db"),
        work_dir=tmp_path / "work",
        catalog_config=str(cfg_path),
        catalog_cache=tmp_path / "cache",
        evidence_db=tmp_path / "evidence.db",
        runs_root=tmp_path / "runs",
    )
    monkeypatch.setattr(sup, "dispatch", lambda: None)

    app = create_app(auth_provider=provider, catalog_source=source, evidence_store=store, job_supervisor=sup)
    base_run = {
        "run": {"org": "acme", "domain": "finance", "env": "dev", "actor": "alice@acme.com"},
        "agent": {"name": "a1", "backend": "litellm", "model": "gpt-4o-mini", "prompt": "hi"},
        "dry_run": True,
    }
    base_sweep = {
        "run": {"org": "acme", "domain": "finance", "env": "dev", "actor": "alice@acme.com"},
        "setups": [{"name": "s1", "backend": "litellm", "model": "gpt-4o-mini"}],
        "questions": [{"id": "q1", "prompt": "hi"}],
    }
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        # jobs_api.py: blank profile_pin, invalid URI profile_pin, non-mapping YAML, invalid YAML syntax
        r_blank = await client.post("/api/v1/runs", json={**base_run, "profile_pin": "   "}, headers=headers)
        assert r_blank.status_code == 400
        r_bad_uri = await client.post("/api/v1/runs", json={**base_run, "profile_pin": "not a uri"}, headers=headers)
        assert r_bad_uri.status_code == 400
        r_list_yaml = await client.post(
            "/api/v1/runs",
            json={"yaml": "- not\n- a\n- dict\n", "dry_run": True},
            headers=headers,
        )
        assert r_list_yaml.status_code == 400
        r_broken_yaml = await client.post(
            "/api/v1/runs",
            json={"yaml": "::: [unclosed", "dry_run": True},
            headers=headers,
        )
        assert r_broken_yaml.status_code == 400

        # eval_api.py: blank, invalid URI, wrong scheme, and unrooted file:// confinement on profile_pin
        r_sw_blank = await client.post(
            "/api/v1/evals/sweeps",
            json={"sweep": base_sweep, "profile_pin": "   "},
            headers=headers,
        )
        assert r_sw_blank.status_code == 400
        r_sw_bad_uri = await client.post(
            "/api/v1/evals/sweeps",
            json={"sweep": base_sweep, "profile_pin": "not a uri"},
            headers=headers,
        )
        assert r_sw_bad_uri.status_code == 400
        r_sw_scheme = await client.post(
            "/api/v1/evals/sweeps",
            json={"sweep": base_sweep, "profile_pin": "data://acme/finance/dev/x"},
            headers=headers,
        )
        assert r_sw_scheme.status_code == 400
        r_sw_unrooted = await client.post(
            "/api/v1/evals/sweeps",
            json={"sweep": base_sweep, "profile_pin": "profile://acme/finance/dev/p1?at=commit:abc"},
            headers=headers,
        )
        assert r_sw_unrooted.status_code == 400

        # eval_api.py: saved-filters skips .provcat silently
        r_sf = await client.get(
            "/api/v1/evals/saved-filters",
            params={"experiment": "experiment://acme/fin/dev/p1/base"},
            headers=headers,
        )
        assert r_sf.status_code == 200
        sf_body = r_sf.json()
        assert [f["name"] for f in sf_body["saved_filters"]] == ["ok"]
        assert sf_body["warnings"] == []


@pytest.mark.anyio
async def test_noun_api_edge_cases_catalog_errors_comparable_and_verify(tmp_path: Path) -> None:
    """Cover noun_api helper errors, broker filtering, zero-run comparable, and bundle.json/confinement in verify."""
    from provevi import EvidenceEvent, sha256_bytes
    from provevi.sqlite import connect as sqlite_connect

    principal = Principal(
        id="alice",
        actor="alice@acme.com",
        display_name="Alice",
        org="acme",
        roles=("researcher",),
    )
    assert _resolve_principal_tenant(None, principal) is None
    assert _resolve_principal_tenant(EmptyConfig(), principal) is None

    class _BrokenSource:
        def raw(self) -> Any:
            raise RuntimeError("broken config")

    assert _resolve_principal_tenant(_BrokenSource(), principal) is None

    _, provider, headers = _seed_user(tmp_path)
    exps_root = tmp_path / "exps"
    for org, name, content in (
        (
            "acme",
            "zero",
            "kind: agent-eval\ndescription: zero-run\nproject: project://acme/fin/dev/p1\ntype: fin-qa\n",
        ),
        (
            "beta",
            "zero-beta",
            "kind: agent-eval\ndescription: beta-zero\nproject: project://beta/fin/dev/p1\ntype: fin-qa\n",
        ),
        ("acme", "corrupt", "::: [not valid yaml"),
    ):
        d = exps_root / org / "fin" / "dev" / "p1" / name
        d.mkdir(parents=True)
        (d / "experiment.yaml").write_text(content, encoding="utf-8")

    cfg_path = tmp_path / "provcat.yaml"
    cfg_path.write_text(
        yaml.safe_dump(
            {
                "stores": {"s-exps": {"driver": "file", "root": str(exps_root)}},
                "schemes": {
                    "experiment": {
                        "parts": ["org", "team", "env", "project", "name"],
                        "rest": "path",
                        "target": "s-exps:///{org}/{team}/{env}/{project}/{name}/{path}",
                    }
                },
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    source = YamlConfig(cfg_path)
    store = SqliteStore(tmp_path / "evidence.db", create=True)
    acme_exp = "experiment://acme/fin/dev/p1/q1"
    beta_exp = "experiment://beta/fin/dev/p1/q1"
    zero_exp = "experiment://acme/fin/dev/p1/zero"

    for rid, org, exp_uri, actor in (
        ("run-acme-1", "acme", acme_exp, "alice@acme.com"),
        ("run-beta-1", "beta", beta_exp, "bob@beta.com"),
    ):
        ev_dir = tmp_path / "runs" / rid / "evidence"
        ev_dir.mkdir(parents=True)
        writer = store.open_run(rid, ev_dir)
        ev_line = EvidenceEvent(
            rid,
            0,
            "2026-12-08T00:00:00.000000Z",
            "run_created",
            "RunContext",
            actor,
            (exp_uri,),
            {
                "org": org,
                "domain": "fin",
                "env": "dev",
                "mode": "strict",
                "agent": "a1",
                "backend": "litellm",
                "project": f"project://{org}/fin/dev/p1",
                "experiment": exp_uri,
                "experiment_pin": f"{exp_uri}?at=commit:abc",
                "experiment_sha256": "a" * 64,
                "experiment_project": f"project://{org}/fin/dev/p1",
                "experiment_type": "fin-qa",
                "spec": {"name": "a1", "backend": "litellm", "model": "gpt-4o-mini"},
            },
            None,
            "observed",
            None,
        ).line()
        writer.append(ev_line)
        writer.close()
        writer.seal(
            {
                "run_id": rid,
                "events": 1,
                "last": sha256_bytes(ev_line.encode()),
                "payloads": [],
                "complete": True,
                "problems": [],
            }
        )

    class _DenyBetaRunReadBroker(AllowAllBroker):
        def decide_action(self, req: ActionRequest) -> Grant:
            if req.action == "run.read" and req.resource.startswith("experiment://beta/"):
                return Grant(
                    id="deny-beta-run",
                    uri=req.resource,
                    mode="read",
                    decision="deny",
                    reason="beta denied",
                    expires_at=None,
                    policy="t",
                )
            return super().decide_action(req)

    app = create_app(
        auth_provider=provider,
        broker=_DenyBetaRunReadBroker(),
        catalog_source=source,
        evidence_store=store,
    )
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        # /experiments skips catalog-only beta (run.read denied) and corrupt experiment.yaml
        r_list = await client.get("/api/v1/experiments", headers=headers)
        assert r_list.status_code == 200
        uris = [e["uri"] for e in r_list.json()["experiments"]]
        assert acme_exp in uris and zero_exp in uris
        assert "experiment://beta/fin/dev/p1/zero-beta" not in uris
        assert "experiment://acme/fin/dev/p1/corrupt" not in uris

        # Insert a trailing-slash duplicate experiment row so store.experiment(zero_exp) is None
        # while store.experiments() yields a row whose normalized URI equals zero_exp.
        conn = sqlite_connect(store.path)
        try:
            conn.execute(
                "INSERT INTO provevi_experiments (id, uri, project_uri, exp_type, first_run, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (
                    "acme/fin/dev/p1/zero/",
                    "experiment://acme/fin/dev/p1/zero/",
                    "project://acme/fin/dev/p1",
                    "fin-qa",
                    "run-acme-1",
                    "2026-12-08T00:00:00.000000Z",
                ),
            )
            conn.commit()
        finally:
            conn.close()

        # /experiments/show on zero-run experiment computes comparable_cat skipping self and denied beta
        r_zero = await client.get("/api/v1/experiments/show", params={"uri": zero_exp}, headers=headers)
        assert r_zero.status_code == 200
        comp_uris = [c["uri"] for c in r_zero.json()["comparable"]]
        assert acme_exp in comp_uris
        assert beta_exp not in comp_uris
        assert "experiment://acme/fin/dev/p1/zero/" not in comp_uris

        # Verify fallback to bundle.json on a local run without experiment_pin:
        # 1) unrooted file:// pinned triggers 403 confinement error
        local_rid = "run-local-1"
        local_ev = tmp_path / "runs" / local_rid / "evidence"
        local_ev.mkdir(parents=True)
        local_writer = store.open_run(local_rid, local_ev)
        local_line = EvidenceEvent(
            local_rid,
            0,
            "2026-12-08T00:00:00.000000Z",
            "run_created",
            "RunContext",
            "alice@acme.com",
            (),
            {
                "org": "acme",
                "domain": "fin",
                "env": "dev",
                "mode": "strict",
                "agent": "a1",
                "backend": "litellm",
                "spec": {"name": "a1", "backend": "litellm", "model": "gpt-4o-mini"},
            },
            None,
            "observed",
            None,
        ).line()
        local_writer.append(local_line)
        local_writer.close()
        local_writer.seal(
            {
                "run_id": local_rid,
                "events": 1,
                "last": sha256_bytes(local_line.encode()),
                "payloads": [],
                "complete": True,
                "problems": [],
            }
        )
        bundle_json = tmp_path / "runs" / local_rid / "bundle.json"
        bundle_json.write_text(json.dumps({"pinned": "file:///etc/passwd"}), encoding="utf-8")
        r_unconf = await client.post(f"/api/v1/runs/{local_rid}/verify", headers=headers)
        assert r_unconf.status_code == 403

        # 2) Corrupt bundle.json is ignored gracefully and verification proceeds locally
        bundle_json.write_text("{not json", encoding="utf-8")
        r_corrupt_b = await client.post(f"/api/v1/runs/{local_rid}/verify", headers=headers)
        assert r_corrupt_b.status_code == 200

    # Corrupt catalog config triggers graceful fallbacks in /experiments and /experiments/show
    cfg_path.write_text("::: [broken yaml", encoding="utf-8")
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        r_list_broken = await client.get("/api/v1/experiments", headers=headers)
        assert r_list_broken.status_code == 200
        r_show_zero_broken = await client.get("/api/v1/experiments/show", params={"uri": zero_exp}, headers=headers)
        assert r_show_zero_broken.status_code == 404
        r_show_sql_broken = await client.get("/api/v1/experiments/show", params={"uri": acme_exp}, headers=headers)
        assert r_show_sql_broken.status_code == 200
        assert r_show_sql_broken.json()["experiment"]["manifest"] is None


def test_catalog_discovery_helper_edge_cases_and_caps(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cover _known_part_values, _descend_physical_target, _enumerate_scheme_roots and scan caps."""
    data_root = tmp_path / "data"
    (data_root / "acme" / "datasets" / "fin").mkdir(parents=True)
    (data_root / "fixed-dir").mkdir(parents=True)
    (data_root / "fixed-dir" / "a.txt").write_text("hi", encoding="utf-8")
    for idx in range(3):
        d = data_root / "many" / f"p{idx}"
        d.mkdir(parents=True)
        (d / "experiment.yaml").write_text("kind: agent-eval\ndescription: x\n", encoding="utf-8")

    cfg_path = tmp_path / "provcat.yaml"
    cfg_path.write_text(
        yaml.safe_dump(
            {
                "stores": {
                    "s-data": {"driver": "file", "root": str(data_root)},
                    "s-unrooted": {"driver": "file"},
                },
                "tenants": {"acme": {}, "beta": {}},
                "schemes": {
                    "lit": {
                        "parts": ["org", "domain"],
                        "rest": "path",
                        "target": "s-data:///{org}/datasets/{domain}/{path}",
                    },
                    "many": {
                        "parts": ["org", "name"],
                        "rest": "path",
                        "target": "s-data:///many/{name}/{path}",
                    },
                    "experiment": {
                        "parts": ["org", "name"],
                        "rest": "path",
                        "target": "s-data:///many/{name}/{path}",
                    },
                },
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    src = YamlConfig(cfg_path)
    view = src.load(None)
    cat = Catalog(view, cache_root=tmp_path / "cache")
    fake_store = _FakeAuthorityStore(
        "lakefs-fake",
        {
            "acme-risk/main/dev/a.txt": b"a",
            "acme-risk/main/prod/b.txt": b"b",
            "beta-risk/main/dev/c.txt": b"c",
            "acme-risk/single.txt": b"one",
        },
    )
    cat.stores["lakefs-fake"] = fake_store

    # 1. _known_part_values: mapping tenants, list tenants, bad/no-authority URIs, defaults & tenant filtering
    kv_map = _known_part_values(
        cat,
        {
            "tenants": {"acme": {}, "   ": {}},
            "projects": {
                "not a uri": {},
                "project:///no-auth": {},
                "project://acme/fin/dev/p1": {},
            },
        },
        "data",
        {"parts": ["org", "domain"], "tenant": "org"},
        ["org", "domain"],
        "org",
    )
    assert kv_map["org"] == ["acme"]

    kv_list = _known_part_values(
        cat,
        {"tenants": ["acme", "beta", " "]},
        "data",
        {"parts": ["org"], "tenant": "org"},
        ["org"],
        "org",
    )
    assert kv_list["org"] == ["acme", "beta"]

    cat_acme = Catalog(src.load("acme"), cache_root=tmp_path / "cache", tenant="acme")
    kv_tenant = _known_part_values(
        cat_acme,
        {
            "entries": {
                "data://beta/fin/dev/x": "s-data:///x",
                "data://acme/fin/dev/y": "s-data:///y",
            }
        },
        "data",
        {"parts": ["org", "env"], "tenant": "org", "defaults": {"org": "other", "env": "dev"}},
        ["org", "env"],
        "org",
    )
    assert kv_tenant["org"] == ["acme"]
    assert kv_tenant["env"] == ["dev", "fin"]

    # 2. _descend_physical_target edge cases
    assert _descend_physical_target(
        cat, "data", ["org"], None, "path", "not a uri", "not a uri/{org}", {}, {}, visit_budget=10
    ) == ([], False, 0, False, [])
    assert _descend_physical_target(
        cat, "data", ["org"], None, "path", "missing://", "missing:///{org}", {}, {}, visit_budget=10
    ) == ([], False, 0, False, [])
    assert _descend_physical_target(
        cat, "data", ["org"], None, "path", "s-unrooted://", "s-unrooted:///{org}", {}, {}, visit_budget=10
    ) == ([], False, 0, False, [])
    assert _descend_physical_target(
        cat,
        "data",
        ["org", "domain"],
        None,
        "path",
        "s-data://",
        "s-data:///{org}/pre-{domain}/{path}",
        {},
        {"org": ["acme"], "domain": ["fin"]},
        visit_budget=10,
    ) == ([], False, 0, False, [])

    # Literal segment after placeholder
    lit_found, _, _, lit_ok, _ = _descend_physical_target(
        cat,
        "lit",
        ["org", "domain"],
        None,
        "path",
        "s-data://",
        "s-data:///{org}/datasets/{domain}/{path}",
        {},
        {},
        visit_budget=20,
    )
    assert lit_ok is True
    assert [u for u, _ in lit_found] == ["lit://acme/fin"]

    # Unresolved omitted part
    assert _descend_physical_target(
        cat,
        "data",
        ["org", "region"],
        None,
        "path",
        "s-data://",
        "s-data:///{org}/{path}",
        {},
        {"org": ["acme"], "region": []},
        visit_budget=10,
    ) == ([], False, 0, False, ["region"])

    # Zero-step descent: existing folder (list), single file (list raises -> stat succeeds), nonexistent (both fail)
    dir_found, _, _, dir_ok, _ = _descend_physical_target(
        cat,
        "fixed",
        ["org"],
        None,
        "path",
        "s-data:///fixed-dir",
        "s-data:///fixed-dir/{path}",
        {"org": "acme"},
        {},
        visit_budget=10,
    )
    assert dir_ok is True and [u for u, _ in dir_found] == ["fixed://acme"]

    file_found, _, _, file_ok, _ = _descend_physical_target(
        cat,
        "fixed",
        ["org", "domain"],
        None,
        None,
        "lakefs-fake://acme-risk/single.txt",
        "lakefs-fake://acme-risk/single.txt",
        {"org": "acme", "domain": "risk"},
        {},
        visit_budget=10,
    )
    assert file_ok is True and [u for u, _ in file_found] == ["fixed://acme/risk"]

    miss_found, _, _, miss_ok, _ = _descend_physical_target(
        cat,
        "fixed",
        ["org", "domain"],
        None,
        None,
        "lakefs-fake://acme-risk/nope",
        "lakefs-fake://acme-risk/nope",
        {"org": "acme", "domain": "risk"},
        {},
        visit_budget=10,
    )
    assert miss_ok is True and miss_found == []

    # 3. _enumerate_scheme_roots edge cases and warnings
    assert _enumerate_scheme_roots(cat, view, "empty", {"parts": [], "target": "s-data:///{path}"}) == ([], False, 0)

    warns: list[str] = []
    _enumerate_scheme_roots(
        cat,
        {},
        "omitted",
        {"parts": ["org", "region"], "rest": "path", "target": "s-data:///{org}/{path}"},
        warnings=warns,
    )
    assert any("omitted part(s) region" in w for w in warns)

    warns.clear()
    _enumerate_scheme_roots(
        cat,
        {},
        "unrooted",
        {"parts": ["org"], "rest": "path", "target": "s-unrooted:///{org}/{path}"},
        warnings=warns,
    )
    assert any("unrooted file store" in w for w in warns)

    warns.clear()
    _enumerate_scheme_roots(
        cat,
        {},
        "nostore",
        {"parts": ["org"], "rest": "path", "target": "missing:///{org}/{path}"},
        warnings=warns,
    )
    assert any("is not configured" in w for w in warns)

    warns.clear()
    _enumerate_scheme_roots(
        cat,
        {},
        "badseg",
        {"parts": ["org", "domain"], "rest": "path", "target": "s-data:///{org}/pre-{domain}/{path}"},
        warnings=warns,
    )
    assert any("could not be enumerated automatically" in w for w in warns)

    # Authority-only placeholders (no path placeholders) with one valid combo and one invalid-URI combo
    auth_view = {
        "tenants": ["acme", "bad#frag"],
        "projects": {"project://acme/risk/dev/p1": {}},
    }
    auth_found, _, _ = _enumerate_scheme_roots(
        cat,
        auth_view,
        "lakeplain",
        {"parts": ["org", "domain"], "tenant": "org", "target": "lakefs-fake://{org}-{domain}/main"},
    )
    assert [u for u, _ in auth_found] == ["lakeplain://acme/risk"]

    # Authority placeholders hitting visit_budget/max_results truncation across combos and within a combo
    trunc_view = {
        "tenants": ["acme", "beta"],
        "projects": {"project://acme/risk/dev/p1": {}},
    }
    _, trunc_budget, _ = _enumerate_scheme_roots(
        cat,
        trunc_view,
        "lake",
        {
            "parts": ["org", "domain", "env"],
            "rest": "path",
            "tenant": "org",
            "target": "lakefs-fake://{org}-{domain}/main/{env}/{path}",
        },
        visit_budget=1,
        max_results=1,
    )
    assert trunc_budget is True

    # Authority placeholders where every combo fails emits a warning
    warns.clear()
    _enumerate_scheme_roots(
        cat,
        trunc_view,
        "lakefail",
        {"parts": ["org", "domain"], "rest": "path", "target": "missing://{org}-{domain}/{path}"},
        warnings=warns,
    )
    assert any("could not be enumerated from known tenants or projects" in w for w in warns)

    # 4. Scan cap branches in _discover_catalog_items and _discover_manifest_folders
    monkeypatch.setattr("provui.catalog_api._MAX_APPS_SCAN", 1)
    _, _, items_trunc = _discover_catalog_items(cat, view, "many", default_org="acme")
    assert items_trunc is True

    monkeypatch.setattr("provui.catalog_api._MAX_MANIFEST_SCAN", 1)
    entries_view = {
        **view,
        "entries": {
            "experiment://acme/p0": "s-data:///many/p0",
            "experiment://acme/p1": "s-data:///many/p1",
        },
    }
    _, _, manifest_trunc = _discover_manifest_folders(cat, entries_view, "experiment", "experiment.yaml")
    assert manifest_trunc is True
