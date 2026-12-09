"""Tests for Phase 5C-2 projects, profiles, provevi_apps and Schema v6 migrations."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest
import yaml
from moto.server import ThreadedMotoServer

from provcat import Catalog, ConfigError, YamlConfig
from provcat.config import check as check_config
from provcat.config import view as config_view
from provevi import (
    AUTHORITY_LEVELS,
    OVERRIDE_POLICIES,
    PROJECT_KINDS,
    SCHEMA_VERSION,
    EvidenceEvent,
    Experiment,
    ProjectManifest,
    ProveviError,
    SqliteStore,
    delete_project,
    experiments_compatible,
    list_projects,
    plain_project,
    read_profile,
    read_project,
    resolve_profile,
    sha256_bytes,
    shown_at,
    verify_run,
    write_profile,
    write_project,
)
from provevi.sqlite import MIGRATIONS, connect, schema_version


def test_provcat_projects_config_validation_and_views(tmp_path: Path) -> None:
    cfg = {
        "projects": {
            "project://shared/tours/dev/provcat": {"kind": "workflow", "description": "Tour"},
        },
        "tenants": {
            "acme": {
                "projects": {
                    "project://acme/risk/prod/rev": {"kind": "agent", "description": "Rev assistant"},
                }
            }
        },
        "admin": {
            "projects": {
                "project://admin/ops/prod/monitor": {"kind": "service", "description": "Ops monitor"},
            }
        },
    }
    check_config(cfg, "test")
    acme_view = config_view(cfg, tenant="acme")
    assert "project://acme/risk/prod/rev" in acme_view["projects"]
    assert "project://shared/tours/dev/provcat" in acme_view["projects"]
    assert "project://admin/ops/prod/monitor" not in acme_view["projects"]

    admin_view = config_view(cfg, tenant=None)
    assert "project://admin/ops/prod/monitor" in admin_view["projects"]
    assert "project://acme/risk/prod/rev" in admin_view["projects"]

    # Validation errors on bad project URIs and tenant isolation
    with pytest.raises(ConfigError, match="must start with project://"):
        check_config({"projects": {"app://acme/x/dev/a": {"kind": "agent"}}}, "bad")
    with pytest.raises(ConfigError, match="is not a URI of acme"):
        config_view(
            {"tenants": {"acme": {"projects": {"project://globex/t/dev/a": {"kind": "agent"}}}}},
            tenant="acme",
        )
    with pytest.raises(ConfigError, match=r"must not contain \$\{\.\.\.\}"):
        config_view(
            {"tenants": {"acme": {"projects": {"project://acme/t/dev/a": {"desc": "${oc.env:SECRET}"}}}}},
            tenant="acme",
        )

    # CRUD via provevi.projects on writable YamlConfig
    cfg_file = tmp_path / "provcat.yaml"
    cfg_file.write_text(yaml.safe_dump(cfg), encoding="utf-8")
    source = YamlConfig(cfg_file, writable=True)
    cat = Catalog.open(source, cache_root=tmp_path / "cache")

    listed = list_projects(cat)
    assert len(listed) == 3
    assert [p.uri for p in list_projects(cat, prefix="project://acme/risk")] == ["project://acme/risk/prod/rev"]
    assert list_projects(cat, prefix="project://ac") == []

    proj = ProjectManifest(
        kind="agent",
        description="Credit QA workspace",
        owner="credit@example.com",
        default_experiment="experiment://acme/risk/dev/credit/base",
        canary_experiments=("experiment://acme/risk/dev/credit/canary",),
        experiments=("experiment://acme/risk/dev/credit/eval",),
        agents=("acme/risk/dev/analyst",),
        entrypoint="runs/credit.yaml",
        supports_online=True,
    )
    assert PROJECT_KINDS == ("agent", "eval", "workflow", "service")
    written = write_project(cat, "project://acme/risk/dev/credit/", proj, tenant="acme")
    assert written.uri == "project://acme/risk/dev/credit"
    assert written.tenant == "acme"
    assert written.as_dict()["project"]["description"] == "Credit QA workspace"
    assert read_project(source, "project://acme/risk/dev/credit", tenant="acme").sha256 == written.sha256

    # Update preserves existing tenant owner and replaces non-canonical duplicate key
    updated_proj = ProjectManifest(kind="eval", description="Updated Credit QA")
    assert write_project(source, "project://acme/risk/dev/credit", updated_proj).tenant == "acme"
    assert read_project(source, "project://acme/risk/dev/credit").project.kind == "eval"

    # Retired apps: config section and app:// project URIs are rejected.
    raw_with_apps = {**source.raw(), "apps": {"app://acme/legacy/dev/old": {"kind": "agent", "description": "Old"}}}
    with pytest.raises(ConfigError, match="unknown section 'apps'"):
        check_config(raw_with_apps, "bad")
    with pytest.raises(ConfigError, match="unknown section 'apps'"):
        source.save(raw_with_apps)
    with pytest.raises(ProveviError, match="not a project URI"):
        read_project(source, "app://acme/legacy/dev/old")
    with pytest.raises(ProveviError, match="not a project URI"):
        write_project(source, "app://acme/legacy/dev/old", updated_proj)
    with pytest.raises(ProveviError, match="not a project URI"):
        delete_project(source, "app://acme/legacy/dev/old")

    # Admin-scoped catalog reading with tenant=, plus writing/deleting under new tenant & admin buckets
    assert [p.uri for p in list_projects(cat, tenant="acme")]
    assert write_project(source, "project://beta/team/dev/newp", updated_proj, tenant="beta").tenant == "beta"
    assert delete_project(source, "project://beta/team/dev/newp", tenant="beta") == "project://beta/team/dev/newp"
    fresh_file = tmp_path / "fresh.yaml"
    fresh_file.write_text("{}", encoding="utf-8")
    fresh_src = YamlConfig(fresh_file, writable=True)
    assert write_project(fresh_src, "project://admin/ops/dev/a", updated_proj, tenant="admin").tenant == "admin"
    assert write_project(fresh_src, "project://acme/ops/dev/b", updated_proj, tenant="acme").tenant == "acme"
    # Duplicate trailing-slash key cleanup on write
    raw_fresh = fresh_src.raw()
    raw_fresh["projects"] = {"project://shared/ops/dev/dup/": updated_proj.to_dict()}
    fresh_src.save(raw_fresh)
    assert write_project(fresh_src, "project://shared/ops/dev/dup", updated_proj).uri == "project://shared/ops/dev/dup"
    # Tenant-scoped catalog write & delete without explicit tenant=
    fresh_acme = Catalog.open(fresh_src, tenant="acme", cache_root=tmp_path / "f_cache")
    assert write_project(fresh_acme, "project://acme/ops/dev/c", updated_proj).tenant == "acme"
    assert delete_project(fresh_acme, "project://acme/ops/dev/c") == "project://acme/ops/dev/c"
    # Non-canonical raw key fallback & None raw config coverage
    from provevi.projects import _project_owner, _safe_canon

    assert _project_owner(None, "project://acme/a/b/c") is None
    assert _safe_canon("not-a-uri") == "not-a-uri"

    # Delete project under specific tenant, admin, and shared scopes
    assert delete_project(source, "project://acme/risk/dev/credit", tenant="acme") == "project://acme/risk/dev/credit"
    assert (
        delete_project(source, "project://admin/ops/prod/monitor", tenant="admin") == "project://admin/ops/prod/monitor"
    )
    assert delete_project(cat, "project://shared/tours/dev/provcat") == "project://shared/tours/dev/provcat"
    with pytest.raises(ProveviError, match="no project"):
        delete_project(source, "project://acme/risk/dev/missing")
    with pytest.raises(ProveviError, match="no project"):
        read_project(source, "project://acme/risk/dev/missing")

    # Tenant-scoped catalog guardrails & validation errors
    acme_cat = Catalog.open(source, tenant="acme", cache_root=tmp_path / "cache2")
    assert list_projects(acme_cat)[0].uri == "project://acme/risk/prod/rev"
    with pytest.raises(ProveviError, match="cannot read projects"):
        list_projects(acme_cat, tenant="globex")
    with pytest.raises(ProveviError, match="cannot write projects"):
        write_project(acme_cat, "project://acme/risk/dev/x", updated_proj, tenant="globex")
    with pytest.raises(ProveviError, match="cannot delete projects"):
        delete_project(acme_cat, "project://acme/risk/prod/rev", tenant="globex")
    with pytest.raises(ProveviError, match="no writable ConfigSource"):
        write_project(Catalog({}), "project://acme/risk/dev/x", updated_proj)
    with pytest.raises(ProveviError, match="no ConfigSource"):
        list_projects(Catalog({}), tenant="acme")
    with pytest.raises(ProveviError, match="cannot read projects"):
        list_projects(123)  # type: ignore[arg-type]
    with pytest.raises(ProveviError, match="cannot write projects"):
        write_project(123, "project://acme/risk/dev/x", updated_proj)  # type: ignore[arg-type]
    with pytest.raises(ProveviError, match="must be a ProjectManifest"):
        write_project(source, "project://acme/risk/dev/x", {})  # type: ignore[arg-type]
    # Mapping-based list_projects with tenants
    assert list_projects(cfg, tenant="acme")[0].uri == "project://acme/risk/prod/rev"
    assert list_projects({"projects": {"project://acme/a/dev/b": {"kind": "agent", "description": "ok"}}})

    # ProjectManifest validation errors
    with pytest.raises(ProveviError, match="not a project URI"):
        read_project(source, "dataset://acme/x")
    with pytest.raises(ProveviError, match="not a valid project URI"):
        read_project(source, "project://acme/a/../b")
    with pytest.raises(ProveviError, match="must not carry a \\?at= selector"):
        read_project(source, "project://acme/a/dev/b?at=branch:main")
    with pytest.raises(ProveviError, match="must include an org and name"):
        read_project(source, "project://acme")
    with pytest.raises(ProveviError, match="kind must be one of"):
        ProjectManifest(kind="bad", description="x")
    with pytest.raises(ProveviError, match="needs a description"):
        ProjectManifest(kind="agent", description="   ")
    with pytest.raises(ProveviError, match="owner must be text"):
        ProjectManifest(kind="agent", description="ok", owner=123)  # type: ignore[arg-type]
    with pytest.raises(ProveviError, match="must be an experiment:// URI"):
        ProjectManifest(kind="agent", description="ok", default_experiment="data://acme/x")
    with pytest.raises(ProveviError, match="not a valid URI"):
        ProjectManifest(kind="agent", description="ok", default_experiment="experiment://acme/a/../b")
    with pytest.raises(ProveviError, match="must not carry a \\?at= selector"):
        ProjectManifest(kind="agent", description="ok", default_experiment="experiment://acme/t/d/p/e?at=branch:main")
    with pytest.raises(ProveviError, match="must include an org and name"):
        ProjectManifest(kind="agent", description="ok", default_experiment="experiment://acme")
    with pytest.raises(ProveviError, match="must be a list of texts"):
        ProjectManifest(kind="agent", description="ok", agents=("",))
    with pytest.raises(ProveviError, match="must be a list of texts"):
        ProjectManifest(kind="agent", description="ok", agents="not-list")  # type: ignore[arg-type]
    with pytest.raises(ProveviError, match="single-line text"):
        ProjectManifest(kind="agent", description="ok", entrypoint="a\nb")
    with pytest.raises(ProveviError, match="true or false"):
        ProjectManifest(kind="agent", description="ok", supports_online="yes")  # type: ignore[arg-type]
    with pytest.raises(ProveviError, match="not a mapping"):
        ProjectManifest.from_dict("bad")
    with pytest.raises(ProveviError, match="unknown keys"):
        ProjectManifest.from_dict({"kind": "agent", "description": "ok", "extra": 1})
    with pytest.raises(ProveviError, match="must be a list of texts"):
        ProjectManifest.from_dict({"kind": "agent", "description": "ok", "agents": "bad"})
    assert (
        ProjectManifest.from_dict({"kind": "agent", "description": "ok", "default_experiment": ""}).default_experiment
        is None
    )
    with pytest.raises(ProveviError):
        ProjectManifest.from_dict({"kind": "bad", "description": "ok"})


def test_profiles_inheritance_resolution_and_catalog_roundtrip(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    assert AUTHORITY_LEVELS[0] == "L0_RETRIEVE"
    assert OVERRIDE_POLICIES == ("strict", "additive", "replace_allowed")

    base = {
        "api_version": "mahacata.profile/v0.1",
        "kind": "ApplicationProfile",
        "metadata": {"name": "enterprise-base", "lifecycle_status": "base_profile"},
        "inheritance": {"parent": None, "override_policy": "additive"},
        "surfaces": {"allowed_surface_types": ["react_app", "api"], "external_facing_allowed": False},
        "authority": {"default_level": "L1_DRAFT"},
        "access": {"access_broker_required": True, "ambient_credentials_allowed": False},
        "sandbox": {"required_by_default": True},
        "evidence": {"bundle_required": True},
    }
    standalone = resolve_profile(base)
    assert standalone.warnings == ()
    assert standalone.field_origins["authority.default_level"] == "added"
    assert standalone.as_dict()["sha256"] == standalone.sha256

    # Child profile loosening authority and external_facing raises warnings
    child = {
        "metadata": {"name": "rev-portal", "lifecycle_status": "draft"},
        "inheritance": {"parent": "profile://acme/platform/prod/enterprise-base"},
        "surfaces": {"external_facing_allowed": True},
        "authority": {"default_level": "L3_LOW_RISK_ACTION"},
        "access": {"ambient_credentials_allowed": True, "access_broker_required": False},
        "sandbox": {"required_by_default": False},
        "evidence": {"bundle_required": False},
        "telemetry": {"level": "usage"},
        "kind": "ApplicationProfile",
    }
    res = resolve_profile(child, base, parent_uri="profile://acme/platform/prod/enterprise-base")
    assert res.field_origins["authority.default_level"] == "overridden"
    assert res.field_origins["surfaces.allowed_surface_types"] == "inherited"
    assert res.field_origins["telemetry.level"] == "added"
    assert len(res.warnings) == 6

    # Strict parent forbids overriding non-metadata fields and weakening override_policy
    strict_base = {**base, "inheritance": {"parent": None, "override_policy": "strict"}}
    with pytest.raises(ProveviError, match="strict parent profile forbids overriding authority.default_level"):
        resolve_profile({"authority": {"default_level": "L2_RECOMMEND"}}, strict_base)
    with pytest.raises(ProveviError, match="strict parent profile forbids overriding kind"):
        resolve_profile({"kind": "OtherProfile"}, strict_base)
    with pytest.raises(ProveviError, match="strict parent profile forbids weakening inheritance.override_policy"):
        resolve_profile({"inheritance": {"override_policy": "additive"}}, strict_base)
    strict_child_ok = resolve_profile(
        {"metadata": {"name": "strict-child"}, "inheritance": {"override_policy": "strict"}},
        strict_base,
    )
    assert strict_child_ok.resolved["inheritance"]["override_policy"] == "strict"

    # Clearing or replacing guarded parent sections emits loosening warnings
    cleared = resolve_profile(
        {
            "sandbox": {"required_by_default": None},
            "access": None,
            "evidence": {"bundle_required": None},
            "surfaces": {"external_facing_allowed": None},
            "authority": {"default_level": None},
        },
        base,
    )
    assert any("sandbox.required_by_default" in w for w in cleared.warnings)
    assert any("access mapping was replaced or cleared" in w for w in cleared.warnings)
    assert any("evidence.bundle_required" in w for w in cleared.warnings)
    assert any("surfaces.external_facing_allowed" in w for w in cleared.warnings)
    assert any("authority.default_level" in w for w in cleared.warnings)

    # Validation errors
    with pytest.raises(ProveviError, match="must be a mapping"):
        resolve_profile("bad")  # type: ignore[arg-type]
    with pytest.raises(ProveviError, match="unknown profile sections"):
        resolve_profile({"mystery": {}})
    with pytest.raises(ProveviError, match="inheritance must be a mapping"):
        resolve_profile({"inheritance": "bad"})
    with pytest.raises(ProveviError, match="override_policy must be one of"):
        resolve_profile({"inheritance": {"override_policy": "wild"}})
    with pytest.raises(ProveviError, match="authority.default_level must be one of"):
        resolve_profile({"authority": {"default_level": "L99"}})

    # Catalog commit/read/inheritance roundtrip on versioned Moto S3
    server = ThreadedMotoServer(ip_address="127.0.0.1", port=0)
    server.start()
    try:
        import boto3

        host, port = server.get_host_and_port()
        endpoint = f"http://{host}:{port}"
        monkeypatch.setenv("AWS_ACCESS_KEY_ID", "demo")
        monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "demo")
        monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
        s3 = boto3.client(
            "s3", endpoint_url=endpoint, aws_access_key_id="demo", aws_secret_access_key="demo", region_name="us-east-1"
        )
        s3.create_bucket(Bucket="prof-bucket")
        s3.put_bucket_versioning(Bucket="prof-bucket", VersioningConfiguration={"Status": "Enabled"})

        cat = Catalog(
            {
                "stores": {"s3-p": {"driver": "s3", "endpoint_url": endpoint}},
                "schemes": {
                    "profile": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "s3-p://prof-bucket/profiles/{org}/{domain}/{env}/{path}",
                    }
                },
            },
            cache_root=tmp_path / "p_cache",
        )
        base_pin, _ = write_profile(cat, "profile://acme/platform/prod/enterprise-base", base, message="base profile")
        assert "?at=commit:" in base_pin
        child_doc = {
            "metadata": {"name": "rev-portal"},
            "inheritance": {"parent": base_pin},
            "authority": {"default_level": "L0_RETRIEVE"},
            "business": "revenue-qa",
        }
        child_pin, _ = write_profile(
            cat, "profile://acme/risk/prod/rev-portal/profile.yaml", child_doc, message="child profile"
        )
        visited: list[str] = []
        resolved = read_profile(cat, child_pin, on_visit=visited.append)
        assert resolved.resolved["authority"]["default_level"] == "L0_RETRIEVE"
        assert resolved.resolved["sandbox"]["required_by_default"] is True
        assert resolved.warnings == ()
        assert len(visited) == 2
        assert visited[0].startswith("profile://acme/risk/prod/rev-portal")
        assert visited[1].startswith("profile://acme/platform/prod/enterprise-base")

        def _deny_parent(u: str) -> None:
            if "enterprise-base" in u:
                raise PermissionError("parent denied")

        with pytest.raises(PermissionError, match="parent denied"):
            read_profile(cat, child_pin, on_visit=_deny_parent)

        # Cycle detection & read/write error handling
        cyc_a = {"inheritance": {"parent": "profile://acme/risk/prod/cyc-b"}}
        cyc_b = {"inheritance": {"parent": "profile://acme/risk/prod/cyc-a"}}
        write_profile(cat, "profile://acme/risk/prod/cyc-a", cyc_a)
        write_profile(cat, "profile://acme/risk/prod/cyc-b", cyc_b)
        with pytest.raises(ProveviError, match="inheritance cycle"):
            read_profile(cat, "profile://acme/risk/prod/cyc-a")
        with pytest.raises(ProveviError, match="requires an unpinned"):
            write_profile(cat, base_pin, base)
        with pytest.raises(ProveviError, match="cannot read profile"):
            read_profile(cat, "profile://acme/risk/prod/does-not-exist")
        with pytest.raises(ProveviError, match="not a profile URI"):
            read_profile(cat, "dataset://acme/x")
        with pytest.raises(ProveviError, match="not a valid profile URI"):
            read_profile(cat, "profile://acme/a/../b")
        with pytest.raises(ProveviError, match="must include an org and name"):
            read_profile(cat, "profile://acme")
        with pytest.raises(ProveviError, match="must include an org and name"):
            write_profile(cat, "profile://acme/profile.yaml", base)
        with pytest.raises(ProveviError, match="profile folder or profile.yaml"):
            write_profile(cat, "profile://acme/risk/prod/rev-portal/other.yaml", base)
        from provevi.profiles import _split_profile_folder_and_file

        with pytest.raises(ProveviError, match="not a valid profile URI"):
            _split_profile_folder_and_file("profile://acme/../profile.yaml")
        # Non-YAML profile bytes
        fs = cat.fs(register=False)
        with fs.open("profile://acme/risk/prod/bad-yaml/profile.yaml", "wb") as fh:
            fh.write(b":::[\x80")
        with pytest.raises(ProveviError, match="not valid YAML"):
            read_profile(cat, "profile://acme/risk/prod/bad-yaml")
    finally:
        server.stop()


def test_sqlite_v6_project_rename_provevi_apps_and_v5_migration(tmp_path: Path) -> None:
    assert SCHEMA_VERSION == 6
    assert plain_project("project://acme/risk/prod/rev")
    assert not plain_project("project://acme/risk/prod/rev?at=branch:main")
    assert not plain_project("app://acme/risk/prod/rev")

    # Experiment with project:// URI
    exp_proj = Experiment("agent-eval", "Project eval", (), ("accuracy",), project="project://acme/risk/dev/rev")
    assert exp_proj.to_dict()["project"] == "project://acme/risk/dev/rev"
    assert "app" not in exp_proj.to_dict()
    assert Experiment.from_bytes(exp_proj.to_bytes()) == exp_proj
    assert experiments_compatible(exp_proj, {"project": "project://acme/risk/dev/rev"})

    # Build a Schema v5 database and verify automatic migration to v6 preserves existing project runs
    db_path = tmp_path / "v5.db"
    conn = connect(db_path)
    for v in (1, 2, 3, 4, 5):
        for stmt in MIGRATIONS[v]:
            stmt(conn) if callable(stmt) else conn.execute(stmt)
        conn.execute("INSERT OR REPLACE INTO provevi_meta VALUES ('schema_version', ?)", (str(v),))
    ev = EvidenceEvent(
        run_id="run-20261207T000000Z-11111111",
        seq=0,
        time="2026-12-07T00:00:00.000000Z",
        type="run_created",
        component="provrun",
        actor="alice@example.com",
        data={
            "org": "acme",
            "domain": "risk",
            "env": "dev",
            "agent": "analyst",
            "app": "app://acme/risk/dev/legacy-proj",
            "app_sha256": "a" * 64,
        },
    )
    conn.execute(
        "INSERT INTO provevi_runs (run_id, org, domain, env, actor, status, started_at, folder, app_uri, app_sha256) "
        "VALUES (?, 'acme', 'risk', 'dev', 'alice@example.com', 'completed', ?, ?, ?, ?)",
        (ev.run_id, ev.time, str(tmp_path / "r1" / "evidence"), "app://acme/risk/dev/legacy-proj", "a" * 64),
    )
    conn.execute(
        "INSERT INTO provevi_events VALUES (?, 0, ?, ?, 'run_created', 'provrun', 'alice@example.com', "
        "?, NULL, 'high', NULL, NULL, NULL)",
        (ev.run_id, ev.line(), ev.time, json.dumps(ev.data)),
    )
    conn.close()

    store = SqliteStore(db_path)
    assert schema_version(sqlite3.connect(db_path)) == 6
    migrated = store.run(ev.run_id)
    assert migrated is not None
    assert migrated["project_uri"] == "app://acme/risk/dev/legacy-proj"
    assert migrated["app_uri"] is None
    assert store.runs_of_project("app://acme/risk/dev/legacy-proj") == [ev.run_id]
    assert store.runs_of_app("app://acme/risk/dev/legacy-proj") == []

    # Record a new Schema v6 run with distinct project_uri, user-facing app_uri and profile_pin
    r2_dir = tmp_path / "runs" / "run-20261207T000001Z-22222222"
    w = store.open_run("run-20261207T000001Z-22222222", r2_dir / "evidence")
    e0 = EvidenceEvent(
        run_id="run-20261207T000001Z-22222222",
        seq=0,
        time="2026-12-07T00:00:01.000000Z",
        type="run_created",
        component="provrun",
        actor="alice@example.com",
        data={
            "org": "acme",
            "domain": "risk",
            "env": "dev",
            "agent": "analyst",
            "project": "project://acme/risk/dev/rev",
            "project_sha256": "b" * 64,
            "app_instance": "app://acme/risk/dev/rev/portal",
            "profile_pin": "profile://acme/risk/dev/rev-portal?at=commit:abc123",
        },
    )
    w.append(e0.line())
    e1 = EvidenceEvent(
        run_id="run-20261207T000001Z-22222222",
        seq=1,
        time="2026-12-07T00:00:02.000000Z",
        type="run_completed",
        component="provrun",
        actor="alice@example.com",
        data={"status": "completed"},
        prev=sha256_bytes(e0.line().encode()),
    )
    w.append(e1.line())
    w.seal(
        {
            "run_id": e0.run_id,
            "events": 2,
            "last": sha256_bytes(e1.line().encode()),
            "complete": True,
            "payloads": [],
        }
    )

    assert shown_at(e0, "names")["data"]["project"] == "project://acme/risk/dev/rev"
    assert verify_run(r2_dir, store=store).ok
    r2 = store.run(e0.run_id)
    assert r2 is not None
    assert r2["project_uri"] == "project://acme/risk/dev/rev"
    assert r2["app_uri"] == "app://acme/risk/dev/rev/portal"
    assert r2["profile_pin"] == "profile://acme/risk/dev/rev-portal?at=commit:abc123"
    assert store.runs_of_project("project://acme/risk/dev/rev") == [e0.run_id]
    assert store.runs_of_app("app://acme/risk/dev/rev/portal") == [e0.run_id]
    assert store.summary(project="project://acme/risk/dev/rev")["total_runs"] == 1

    # CRUD on provevi_apps (one project -> multiple user-facing apps)
    app1 = store.upsert_app(
        "app://acme/risk/dev/rev/portal",
        "project://acme/risk/dev/rev",
        name="Revenue Portal",
        description="Analyst entry UI",
        owner="risk-team@example.com",
        profile_uri="profile://acme/risk/dev/rev-portal",
        profile_pin="profile://acme/risk/dev/rev-portal?at=commit:abc123",
        surfaces=["react_app", "api"],
        entrypoints=["POST /api/v1/runs"],
        status="draft",
    )
    assert app1["name"] == "Revenue Portal"
    assert app1["surfaces"] == ["react_app", "api"]
    store.upsert_app(
        "app://acme/risk/dev/rev/reviewer",
        "project://acme/risk/dev/rev",
        name="Compliance Reviewer",
        status="active",
    )
    assert len(store.apps(project_uri="project://acme/risk/dev/rev")) == 2
    assert [a["name"] for a in store.apps(status="active")] == ["Compliance Reviewer"]
    assert store.delete_app("app://acme/risk/dev/rev/reviewer") is True
    assert store.app("app://acme/risk/dev/rev/reviewer") is None

    with pytest.raises(ProveviError, match="app_uri must start with app://"):
        store.upsert_app("project://acme/x", "project://acme/risk/dev/rev", name="bad")
    with pytest.raises(ProveviError, match="app_uri must not carry a \\?at= selector"):
        store.upsert_app("app://acme/risk/dev/rev/x?at=branch:main", "project://acme/risk/dev/rev", name="bad")
    with pytest.raises(ProveviError, match="app_uri is not a valid URI"):
        store.upsert_app("app://acme/../evil", "project://acme/risk/dev/rev", name="bad")
    with pytest.raises(ProveviError, match="app_uri must not carry a \\?at= selector"):
        store.delete_app("app://acme/risk/dev/rev/portal?at=branch:main")
    assert store.app("app://acme/risk/dev/rev/portal?at=branch:main") is None
    with pytest.raises(ProveviError, match="app_uri must include an org and name"):
        store.upsert_app("app://acme", "project://acme/risk/dev/rev", name="bad")
    with pytest.raises(ProveviError, match="project_uri is not a valid URI"):
        store.upsert_app("app://acme/risk/dev/rev/x", "project://acme/../bad", name="bad")
    with pytest.raises(ProveviError, match="project_uri must not carry a \\?at= selector"):
        store.upsert_app("app://acme/risk/dev/rev/x", "project://acme/risk/dev/rev?at=branch:main", name="bad")
    with pytest.raises(ProveviError, match="project_uri must include an org and name"):
        store.upsert_app("app://acme/risk/dev/rev/x", "project://acme", name="bad")
    with pytest.raises(ProveviError, match="profile_uri is not a valid URI"):
        store.upsert_app(
            "app://acme/risk/dev/rev/x", "project://acme/risk/dev/rev", name="ok", profile_uri="profile://acme/../bad"
        )
    with pytest.raises(ProveviError, match="profile_uri must include an org and name"):
        store.upsert_app(
            "app://acme/risk/dev/rev/x", "project://acme/risk/dev/rev", name="ok", profile_uri="profile://acme"
        )
    with pytest.raises(ProveviError, match="profile_pin is not a valid URI"):
        store.upsert_app(
            "app://acme/risk/dev/rev/x", "project://acme/risk/dev/rev", name="ok", profile_pin="profile://acme/../bad"
        )
    with pytest.raises(ProveviError, match="profile_pin must include an org and name"):
        store.upsert_app(
            "app://acme/risk/dev/rev/x", "project://acme/risk/dev/rev", name="ok", profile_pin="profile://acme"
        )
    with pytest.raises(ProveviError, match="app_uri must start with app://"):
        store.delete_app("dataset://acme/x")
    with pytest.raises(ProveviError, match="app_uri is not a valid URI"):
        store.delete_app("app://acme/../bad")
    with pytest.raises(ProveviError, match="project_uri must start with project://"):
        store.upsert_app("app://acme/risk/dev/rev/x", "dataset://acme/x", name="bad")
    with pytest.raises(ProveviError, match="app name must be non-empty"):
        store.upsert_app("app://acme/risk/dev/rev/x", "project://acme/risk/dev/rev", name="   ")
    with pytest.raises(ProveviError, match="profile_uri must start with profile://"):
        store.upsert_app(
            "app://acme/risk/dev/rev/x",
            "project://acme/risk/dev/rev",
            name="ok",
            profile_uri="dataset://acme/x",
        )
    with pytest.raises(ProveviError, match="profile_uri must not carry a \\?at= selector"):
        store.upsert_app(
            "app://acme/risk/dev/rev/x",
            "project://acme/risk/dev/rev",
            name="ok",
            profile_uri="profile://acme/risk/dev/p?at=commit:abc",
        )
    with pytest.raises(ProveviError, match="profile_pin must start with profile://"):
        store.upsert_app(
            "app://acme/risk/dev/rev/x",
            "project://acme/risk/dev/rev",
            name="ok",
            profile_pin="dataset://acme/x?at=commit:abc",
        )
    with pytest.raises(ProveviError, match="does not match profile_uri"):
        store.upsert_app(
            "app://acme/risk/dev/rev/x",
            "project://acme/risk/dev/rev",
            name="ok",
            profile_uri="profile://acme/risk/dev/p1",
            profile_pin="profile://acme/risk/dev/p2?at=commit:abc",
        )


def test_experiment_project_verification_checks_mf1(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from provevi import verify_experiment, write_experiment
    from provevi.experiments import experiment_problems

    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "demo")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "demo")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")

    # Orphan experiment_project without experiment is flagged
    assert any(
        "experiment_project" in p and "without an experiment" in p
        for p in experiment_problems(None, {"experiment_project": "project://acme/risk/dev/rev"})
    )

    # Real versioned catalog experiment with project:// owner
    server = ThreadedMotoServer(ip_address="127.0.0.1", port=0)
    server.start()
    try:
        import boto3

        host, port = server.get_host_and_port()
        endpoint = f"http://{host}:{port}"
        s3 = boto3.client(
            "s3", endpoint_url=endpoint, aws_access_key_id="demo", aws_secret_access_key="demo", region_name="us-east-1"
        )
        s3.create_bucket(Bucket="exp-mf1-bucket")
        s3.put_bucket_versioning(Bucket="exp-mf1-bucket", VersioningConfiguration={"Status": "Enabled"})
        cat = Catalog(
            {
                "stores": {"s3-e": {"driver": "s3", "endpoint_url": endpoint}},
                "schemes": {
                    "experiment": {
                        "parts": ["org", "domain", "env", "project"],
                        "rest": "name",
                        "target": "s3-e://exp-mf1-bucket/exp/{org}/{domain}/{env}/{project}/{name}",
                    }
                },
            },
            cache_root=tmp_path / "exp_cache",
        )
        exp = Experiment("agent-eval", "MF-1 check", (), ("accuracy",), project="project://acme/risk/dev/rev")
        pinned = write_experiment(cat, "experiment://acme/risk/dev/rev/e1", exp, "init")

        # Missing or mismatched experiment_project is flagged
        assert any(
            "experiment_project" in p
            for p in experiment_problems(
                cat,
                {
                    "experiment": pinned.uri,
                    "experiment_pin": pinned.pin,
                    "experiment_sha256": pinned.sha256,
                    "experiment_project": "project://acme/risk/dev/other",
                },
            )
        )
        # Run project mismatched against experiment_project is flagged
        assert any(
            "belongs to" in p
            for p in experiment_problems(
                cat,
                {
                    "experiment": pinned.uri,
                    "experiment_pin": pinned.pin,
                    "experiment_sha256": pinned.sha256,
                    "experiment_project": "project://acme/risk/dev/rev",
                    "project": "project://acme/risk/dev/other",
                },
            )
        )
        # Matching project & experiment_project passes
        assert (
            experiment_problems(
                cat,
                {
                    "experiment": pinned.uri,
                    "experiment_pin": pinned.pin,
                    "experiment_sha256": pinned.sha256,
                    "experiment_project": "project://acme/risk/dev/rev",
                    "project": "project://acme/risk/dev/rev",
                },
            )
            == []
        )
        # Standalone experiment (no project) rejects unexpected experiment_project
        exp_none = Experiment("agent-eval", "Standalone", (), ("accuracy",))
        pinned_none = write_experiment(cat, "experiment://acme/risk/dev/rev/standalone", exp_none, "init")
        probs_none = experiment_problems(
            cat,
            {
                "experiment": pinned_none.uri,
                "experiment_pin": pinned_none.pin,
                "experiment_sha256": pinned_none.sha256,
                "experiment_project": "project://acme/risk/dev/rev",
            },
        )
        assert any("experiment_project" in p for p in probs_none)
        # Retired app:// project owner and app YAML field are rejected on Experiment
        with pytest.raises(ProveviError, match="must be a project:// URI"):
            Experiment("agent-eval", "Legacy app", (), ("accuracy",), project="app://acme/risk/dev/legacy")
        with pytest.raises(ProveviError, match="keys an experiment does not have: app"):
            Experiment.from_bytes(b"kind: agent-eval\ndescription: Legacy\napp: app://acme/risk/dev/legacy\n")
    finally:
        server.stop()

    # verify_experiment also rejects orphan experiment_project on disk
    store = SqliteStore(tmp_path / "exp_check.db")
    r_dir = tmp_path / "runs" / "run-20261207T000010Z-aaaaaaaa"
    w = store.open_run("run-20261207T000010Z-aaaaaaaa", r_dir / "evidence")
    e0 = EvidenceEvent(
        run_id="run-20261207T000010Z-aaaaaaaa",
        seq=0,
        time="2026-12-07T00:00:10.000000Z",
        type="run_created",
        component="provrun",
        actor="alice@example.com",
        data={
            "org": "acme",
            "domain": "risk",
            "env": "dev",
            "agent": "analyst",
            "experiment_project": "project://acme/risk/dev/rev",
        },
    )
    w.append(e0.line())
    w.seal(
        {
            "run_id": e0.run_id,
            "events": 1,
            "last": sha256_bytes(e0.line().encode()),
            "complete": True,
            "payloads": [],
        }
    )
    problems = verify_experiment(r_dir, Catalog({}))
    assert any("experiment_project" in p for p in problems)


def test_checks_reject_symlinked_bundle_json_and_output_dir(tmp_path: Path) -> None:
    """bundle_pin refuses symlinked bundle.json and _files refuses symlinked output folders."""
    from provevi.checks import _files, bundle_pin
    from provevi.errors import EvidenceError

    outside = tmp_path / "outside"
    outside.mkdir()
    secret_file = outside / "secret.json"
    secret_file.write_text('{"pinned": "run://other/x/dev/r1?at=commit:1"}\n', encoding="utf-8")

    run_dir = tmp_path / "run-20261207T000011Z-bbbbbbbb"
    run_dir.mkdir()
    (run_dir / "bundle.json").symlink_to(secret_file)
    with pytest.raises(EvidenceError, match="symlink"):
        bundle_pin(run_dir)

    (run_dir / "output").symlink_to(outside)
    present, problems = _files(run_dir / "output")
    assert present == set()
    assert problems == ["output is a symlink"]
