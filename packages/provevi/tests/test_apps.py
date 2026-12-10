"""Comprehensive unit tests for config-backed 5-segment user-facing apps (`provevi.apps`)."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
import yaml

from provcat import Catalog, YamlConfig
from provevi import (
    APP_STATUSES,
    RESERVED_APP_NAMES,
    AppManifest,
    AppRecord,
    ProveviError,
    delete_app,
    list_apps,
    project_of_app,
    read_app,
    write_app,
)
from provevi.apps import _app_owner, _canonical_app_uri, _safe_canon_app


def test_app_uri_validation_and_project_of_app() -> None:
    """Validate 5-segment app:// URIs, reserved tab names, and owning project extraction."""
    assert APP_STATUSES == ("draft", "active", "paused", "retired")
    assert {"overview", "apps", "runs", "profile", "prompts", "skills", "answers", "permissions"} <= RESERVED_APP_NAMES

    assert _canonical_app_uri("app://acme/risk/prod/credit/portal/") == "app://acme/risk/prod/credit/portal"
    assert project_of_app("app://acme/risk/prod/credit/portal/") == "project://acme/risk/prod/credit"

    for bad_uri, match in (
        (123, "not an app URI"),
        ("project://acme/risk/prod/credit", "not an app URI"),
        ("app://acme/a/../b/c/d", "not a valid app URI"),
        ("app://acme/risk/prod/credit/portal?at=branch:main", r"must not carry a \?at= selector"),
        ("app://acme/risk/prod/credit/portal?", "not a valid app URI"),
        ("app://acme", "must match app://org/domain/env/project/app_name"),
        ("app://acme/risk/prod/onlyfour", "must match app://org/domain/env/project/app_name"),
        ("app://acme/risk/prod/credit/portal/extra", "must match app://org/domain/env/project/app_name"),
        ("app://acme/risk/prod/credit/runs", "is reserved"),
        ("app://acme/risk/prod/credit/Overview", "is reserved"),
        ("app://acme/risk/prod/credit/PERMISSIONS", "is reserved"),
    ):
        with pytest.raises(ProveviError, match=match):
            _canonical_app_uri(bad_uri)  # type: ignore[arg-type]

    assert _safe_canon_app("app://acme/risk/prod/credit/portal/") == "app://acme/risk/prod/credit/portal"
    assert _safe_canon_app("not-a-uri") == "not-a-uri"


def test_app_manifest_validation_and_serialization() -> None:
    """Verify AppManifest field validation, YAML roundtrip, digest, and from_dict edge cases."""
    manifest = AppManifest(
        name="  Revenue Portal  ",
        description="Analyst Q&A UI",
        owner="risk@acme.test",
        status="active",
        surfaces=("web", "api"),
        entrypoints=("POST /api/v1/chat", "prove-chat"),
        default_experiment="experiment://acme/risk/prod/credit/baseline/",
        canary_experiments=("experiment://acme/risk/prod/credit/canary/",),
        experiments=("experiment://acme/risk/prod/credit/eval/",),
        profile_uri="profile://acme/risk/prod/rev-portal/",
        profile_pin="profile://acme/risk/prod/rev-portal?at=commit:abc123",
    )
    assert manifest.name == "Revenue Portal"
    assert manifest.default_experiment == "experiment://acme/risk/prod/credit/baseline"
    assert manifest.canary_experiments == ("experiment://acme/risk/prod/credit/canary",)
    assert manifest.experiments == ("experiment://acme/risk/prod/credit/eval",)
    assert manifest.profile_uri == "profile://acme/risk/prod/rev-portal"
    assert manifest.profile_pin == "profile://acme/risk/prod/rev-portal?at=commit:abc123"

    raw_bytes = manifest.to_bytes()
    parsed = AppManifest.from_dict(yaml.safe_load(raw_bytes.decode("utf-8")), "app://test")
    assert parsed == manifest
    assert parsed.digest() == manifest.digest()

    # Empty / None optional defaults in from_dict and whitespace-only profiles
    minimal = AppManifest.from_dict(
        {
            "name": "Minimal",
            "description": None,
            "owner": None,
            "status": None,
            "default_experiment": "",
            "profile_uri": "   ",
            "profile_pin": "",
        }
    )
    assert minimal.description == ""
    assert minimal.owner == ""
    assert minimal.status == "draft"
    assert minimal.default_experiment is None
    assert minimal.profile_uri is None
    assert minimal.profile_pin is None

    # Field validation errors
    for kwargs, match in (
        ({"name": "   "}, "non-empty name"),
        ({"name": 123}, "non-empty name"),
        ({"name": "Ok", "description": 123}, "description must be text"),
        ({"name": "Ok", "owner": 123}, "owner must be text"),
        ({"name": "Ok", "status": "live"}, "status must be one of"),
        ({"name": "Ok", "status": 1}, "status must be one of"),
        ({"name": "Ok", "surfaces": "web"}, "must be a list of texts"),
        ({"name": "Ok", "surfaces": ("",)}, "must be a list of texts"),
        ({"name": "Ok", "entrypoints": ("line1\nline2",)}, "single-line text"),
        ({"name": "Ok", "entrypoints": ("bad\x00cmd",)}, "single-line text"),
        ({"name": "Ok", "default_experiment": "data://acme/x"}, "must be an experiment:// URI"),
        (
            {"name": "Ok", "default_experiment": "experiment://acme/risk/prod/four"},
            "experiment://org/domain/env/project/exp_name",
        ),
        (
            {"name": "Ok", "canary_experiments": ("experiment://acme/risk/prod/four",)},
            "experiment://org/domain/env/project/exp_name",
        ),
        (
            {"name": "Ok", "experiments": ("experiment://acme/risk/prod/p/e?at=commit:1",)},
            r"must not carry a \?at= selector",
        ),
        ({"name": "Ok", "profile_uri": 123}, "profile_uri must be text"),
        ({"name": "Ok", "profile_uri": "data://acme/x"}, r"profile_uri must start with profile://"),
        ({"name": "Ok", "profile_uri": "profile://acme/../bad"}, "profile_uri is not a valid URI"),
        (
            {"name": "Ok", "profile_uri": "profile://acme/risk/prod/p?at=commit:1"},
            r"profile_uri must not carry a \?at= selector",
        ),
        ({"name": "Ok", "profile_uri": "profile://acme"}, "profile_uri must include an org and name"),
        ({"name": "Ok", "profile_pin": 123}, "profile_pin must be text"),
        ({"name": "Ok", "profile_pin": "data://acme/x?at=commit:1"}, r"profile_pin must start with profile://"),
        ({"name": "Ok", "profile_pin": "profile://acme/../bad"}, "profile_pin is not a valid URI"),
        ({"name": "Ok", "profile_pin": "profile://acme"}, "profile_pin must include an org and name"),
        (
            {
                "name": "Ok",
                "profile_uri": "profile://acme/risk/prod/p1",
                "profile_pin": "profile://acme/risk/prod/p2?at=commit:1",
            },
            "does not match profile_uri",
        ),
    ):
        with pytest.raises(ProveviError, match=match):
            AppManifest(**kwargs)  # type: ignore[arg-type]

    # from_dict validation errors
    with pytest.raises(ProveviError, match="not a mapping"):
        AppManifest.from_dict("bad", "where")
    with pytest.raises(ProveviError, match="unknown keys: extra"):
        AppManifest.from_dict({"name": "Ok", "extra": 1}, "where")
    for seq_key in ("surfaces", "entrypoints", "canary_experiments", "experiments"):
        with pytest.raises(ProveviError, match=f"app's {seq_key} must be a list of texts"):
            AppManifest.from_dict({"name": "Ok", seq_key: "not-a-list"}, "where")
    with pytest.raises(ProveviError, match="my-app: an app needs a non-empty name"):
        AppManifest.from_dict({"name": ""}, "my-app")


def test_apps_config_crud_filtering_tenants_and_experiment_ownership(tmp_path: Path) -> None:
    """Exercise list/read/write/delete_app across shared, admin, and tenant scopes."""
    cfg_data: dict[str, Any] = {
        "apps": {
            "app://shared/tours/dev/demo/web": {
                "name": "Demo Web",
                "status": "active",
                "profile_uri": "profile://shared/tours/dev/demo-prof",
            }
        },
        "tenants": {
            "acme": {
                "apps": {
                    "app://acme/risk/prod/credit/portal": {
                        "name": "Credit Portal",
                        "status": "active",
                        "default_experiment": "experiment://acme/risk/prod/credit/base",
                        "profile_uri": "profile://acme/risk/prod/portal-prof",
                    }
                }
            }
        },
        "admin": {
            "apps": {
                "app://admin/ops/prod/monitor/console": {
                    "name": "Ops Console",
                    "status": "paused",
                }
            }
        },
    }
    cfg_path = tmp_path / "provcat.yaml"
    cfg_path.write_text(yaml.safe_dump(cfg_data), encoding="utf-8")
    source = YamlConfig(cfg_path, writable=True)
    cat = Catalog.open(source, cache_root=tmp_path / "cache")

    # _app_owner edge cases (None raw, non-mapping admin/tenant sections, shared/admin/tenant owners)
    assert _app_owner(None, "app://acme/risk/prod/credit/portal") is None
    assert (
        _app_owner({"admin": "not-a-map", "tenants": {"acme": "not-a-map"}}, "app://acme/risk/prod/credit/portal")
        is None
    )
    assert _app_owner(cfg_data, "app://admin/ops/prod/monitor/console") == "admin"
    assert _app_owner(cfg_data, "app://acme/risk/prod/credit/portal") == "acme"
    assert _app_owner(cfg_data, "app://shared/tours/dev/demo/web") is None

    # list_apps from Catalog, ConfigSource, and plain mapping with all filters
    all_apps = list_apps(cat)
    assert [r.uri for r in all_apps] == [
        "app://acme/risk/prod/credit/portal",
        "app://admin/ops/prod/monitor/console",
        "app://shared/tours/dev/demo/web",
    ]
    assert all(isinstance(r, AppRecord) for r in all_apps)
    portal_rec = all_apps[0]
    portal_dict = portal_rec.as_dict()
    assert portal_dict["app_uri"] == portal_rec.uri
    assert portal_dict["project_uri"] == "project://acme/risk/prod/credit"
    assert portal_dict["tenant"] == "acme"
    assert portal_dict["app"]["name"] == "Credit Portal"
    assert portal_dict["name"] == "Credit Portal"

    # Whole-segment prefix, project, status, and profile_uri filters
    assert [r.uri for r in list_apps(source, prefix="app://acme/risk")] == ["app://acme/risk/prod/credit/portal"]
    assert list_apps(source, prefix="app://ac") == []
    assert [r.uri for r in list_apps(cat, project="project://acme/risk/prod/credit/")] == [
        "app://acme/risk/prod/credit/portal"
    ]
    assert [r.uri for r in list_apps(cat, status="paused")] == ["app://admin/ops/prod/monitor/console"]
    assert [r.uri for r in list_apps(cat, profile_uri="profile://shared/tours/dev/demo-prof?at=commit:c1")] == [
        "app://shared/tours/dev/demo/web"
    ]
    assert [r.uri for r in list_apps(cfg_data, tenant="acme")] == [
        "app://acme/risk/prod/credit/portal",
        "app://shared/tours/dev/demo/web",
    ]

    # read_app hit & miss (including trailing slash canonicalization)
    read_rec = read_app(cat, "app://acme/risk/prod/credit/portal/")
    assert read_rec.uri == "app://acme/risk/prod/credit/portal" and read_rec.tenant == "acme"
    with pytest.raises(ProveviError, match="no app app://acme/risk/prod/credit/missing"):
        read_app(cat, "app://acme/risk/prod/credit/missing")

    # write_app validation: non-AppManifest and cross-project experiment rejection
    with pytest.raises(ProveviError, match="must be an AppManifest"):
        write_app(source, "app://acme/risk/prod/credit/cli", {"name": "CLI"})  # type: ignore[arg-type]

    for kwargs in (
        {"default_experiment": "experiment://acme/risk/prod/other/e1"},
        {"canary_experiments": ("experiment://acme/risk/prod/other/e2",)},
        {"experiments": ("experiment://acme/risk/prod/other/e3",)},
    ):
        with pytest.raises(ProveviError, match="not owning project 'project://acme/risk/prod/credit'"):
            write_app(cat, "app://acme/risk/prod/credit/cli", AppManifest(name="CLI", **kwargs))  # type: ignore[arg-type]

    # write_app valid experiment bindings, owner preservation, and duplicate non-canonical key cleanup
    valid_cli = AppManifest(
        name="Credit CLI",
        status="active",
        default_experiment="experiment://acme/risk/prod/credit/base",
        canary_experiments=("experiment://acme/risk/prod/credit/canary",),
        experiments=("experiment://acme/risk/prod/credit/eval",),
    )
    written = write_app(cat, "app://acme/risk/prod/credit/cli/", valid_cli, tenant="acme")
    assert written.uri == "app://acme/risk/prod/credit/cli" and written.tenant == "acme"
    # Updating without explicit tenant preserves existing tenant owner ("acme")
    updated_cli = AppManifest(name="Credit CLI v2", status="paused")
    assert write_app(source, "app://acme/risk/prod/credit/cli", updated_cli).tenant == "acme"
    assert read_app(source, "app://acme/risk/prod/credit/cli", tenant="acme").app.name == "Credit CLI v2"

    # Non-canonical trailing-slash duplicate key cleanup on write_app
    raw_dup = source.raw()
    raw_dup["apps"]["app://shared/tours/dev/demo/dup/"] = {"name": "Old Dup"}
    source.save(raw_dup)
    write_app(source, "app://shared/tours/dev/demo/dup", AppManifest(name="Clean Dup"))
    assert "app://shared/tours/dev/demo/dup/" not in source.raw().get("apps", {})
    assert "app://shared/tours/dev/demo/dup" in source.raw().get("apps", {})

    # Tenant-scoped Catalog guardrails for write_app and delete_app
    acme_cat = Catalog.open(source, tenant="acme", cache_root=tmp_path / "cache_acme")
    with pytest.raises(ProveviError, match="cannot write apps for 'globex'"):
        write_app(acme_cat, "app://acme/risk/prod/credit/x", updated_cli, tenant="globex")
    with pytest.raises(ProveviError, match="cannot delete apps for 'globex'"):
        delete_app(acme_cat, "app://acme/risk/prod/credit/cli", tenant="globex")
    # Tenant-scoped Catalog write & delete with tenant=None auto-targets source.tenant and refreshes source.config
    w_acme = write_app(acme_cat, "app://acme/risk/prod/credit/mcp", AppManifest(name="Credit MCP"))
    assert w_acme.tenant == "acme"
    assert read_app(acme_cat, "app://acme/risk/prod/credit/mcp").app.name == "Credit MCP"
    assert delete_app(acme_cat, "app://acme/risk/prod/credit/mcp") == "app://acme/risk/prod/credit/mcp"
    with pytest.raises(ProveviError, match="no app"):
        read_app(acme_cat, "app://acme/risk/prod/credit/mcp")

    # delete_app across admin, named tenant, missing tenant, shared, and unscoped search
    assert (
        delete_app(source, "app://admin/ops/prod/monitor/console", tenant="admin")
        == "app://admin/ops/prod/monitor/console"
    )
    assert "apps" not in (source.raw().get("admin") or {})
    assert delete_app(source, "app://acme/risk/prod/credit/cli", tenant="acme") == "app://acme/risk/prod/credit/cli"
    with pytest.raises(ProveviError, match="no app"):
        delete_app(source, "app://acme/risk/prod/credit/cli", tenant="nonexistent")

    # Unscoped delete_app skips containers without apps dict (admin is now empty) and finds acme/shared apps
    assert delete_app(cat, "app://acme/risk/prod/credit/portal") == "app://acme/risk/prod/credit/portal"
    assert "apps" not in source.raw()["tenants"]["acme"]
    assert delete_app(cat, "app://shared/tours/dev/demo/dup") == "app://shared/tours/dev/demo/dup"
    assert delete_app(cat, "app://shared/tours/dev/demo/web") == "app://shared/tours/dev/demo/web"
    assert "apps" not in source.raw()
    with pytest.raises(ProveviError, match="no app"):
        delete_app(cat, "app://shared/tours/dev/demo/web")
