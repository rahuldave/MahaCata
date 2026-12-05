"""Tests for config-backed provevi.apps application manifests (YAML and etcd)."""

from __future__ import annotations

from pathlib import Path

import pytest

from provcat import Catalog, ConfigError, ConfigSource, YamlConfig
from provevi import APP_KINDS, AppManifest, AppRecord, ProveviError, delete_app, list_apps, read_app, write_app

APP_URI = "app://acme/risk/prod/revenue-assistant"
BASE_EXP = "experiment://acme/risk/prod/revenue/baseline"
CANARY_EXP = "experiment://acme/risk/prod/revenue/canary-v2"
EVAL_EXP = "experiment://acme/risk/dev/revenue/eval-q4"


def test_app_manifest_validation_and_roundtrip() -> None:
    manifest = AppManifest(
        kind="agent",
        description="Revenue Q&A assistant",
        owner="risk-ml@example.com",
        default_experiment=BASE_EXP,
        canary_experiments=(CANARY_EXP,),
        experiments=(EVAL_EXP,),
        agents=("acme/risk/prod/revenue-agent",),
        entrypoint="runs/revenue.yaml",
        supports_online=True,
    )
    raw = manifest.to_bytes()
    parsed = AppManifest.from_bytes(raw, "app")
    assert parsed == manifest
    assert parsed.digest() == manifest.digest()
    assert parsed.to_dict()["default_experiment"] == BASE_EXP
    assert parsed.to_dict()["canary_experiments"] == [CANARY_EXP]
    assert "agent" in APP_KINDS

    # Older/minimal manifests without optional fields remain valid.
    minimal = AppManifest.from_dict({"kind": "workflow", "description": "Catalog walk", "default_experiment": ""})
    assert minimal.default_experiment is None
    assert minimal.canary_experiments == ()
    assert minimal.entrypoint == ""
    assert minimal.supports_online is False

    for kwargs, match in [
        ({"kind": "bad", "description": "desc"}, "kind must be one of"),
        ({"kind": "agent", "description": "   "}, "needs a description"),
        ({"kind": "agent", "description": "ok", "owner": 123}, "owner must be text"),
        ({"kind": "agent", "description": "ok", "default_experiment": "data://a/b"}, "must be an experiment:// URI"),
        (
            {"kind": "agent", "description": "ok", "default_experiment": "experiment://a/b/../c"},
            "is not a valid URI",
        ),
        (
            {"kind": "agent", "description": "ok", "default_experiment": f"{BASE_EXP}?at=commit:abc"},
            "must not carry a \\?at= selector",
        ),
        ({"kind": "agent", "description": "ok", "default_experiment": "experiment://acme"}, "must include an org"),
        ({"kind": "agent", "description": "ok", "canary_experiments": "not-a-list"}, "must be a list of texts"),
        ({"kind": "agent", "description": "ok", "experiments": 123}, "must be a list of texts"),
        ({"kind": "agent", "description": "ok", "agents": ("",)}, "must be a list of texts"),
        ({"kind": "agent", "description": "ok", "entrypoint": "a\nb"}, "single-line text"),
        ({"kind": "agent", "description": "ok", "supports_online": "yes"}, "true or false"),
    ]:
        with pytest.raises(ProveviError, match=match):
            AppManifest(**kwargs)  # type: ignore[arg-type]

    with pytest.raises(ProveviError, match="is not YAML"):
        AppManifest.from_bytes(b"\xff\xfe", "bad")
    with pytest.raises(ProveviError, match="is not a mapping"):
        AppManifest.from_bytes(b"- just-a-list\n", "bad")
    with pytest.raises(ProveviError, match="unknown keys"):
        AppManifest.from_dict({"kind": "agent", "description": "ok", "extra": 1}, "bad")
    with pytest.raises(ProveviError, match="experiments must be a list of texts"):
        AppManifest.from_dict({"kind": "agent", "description": "ok", "experiments": "foo"}, "bad")
    with pytest.raises(ProveviError, match="needs a description"):
        AppManifest.from_dict({"kind": "agent", "description": ""}, "bad")


def test_config_backed_apps_yaml_catalog_and_tenants(tmp_path: Path) -> None:
    cfg_path = tmp_path / "provcat.yaml"
    cfg_path.write_text("tenants:\n  acme: {}\n  globex: {}\n", encoding="utf-8")
    source = YamlConfig(cfg_path, writable=True)
    cat = Catalog.open(source, cache_root=tmp_path / "cache")

    v1 = AppManifest(
        kind="agent",
        description="First version",
        owner="alice@example.com",
        default_experiment=BASE_EXP,
        canary_experiments=(CANARY_EXP,),
    )
    written = write_app(cat, APP_URI + "/", v1, tenant="acme")
    assert isinstance(written, AppRecord)
    assert written.uri == APP_URI
    assert written.tenant == "acme"
    assert written.sha256 == v1.digest()
    assert written.as_dict()["app"]["default_experiment"] == BASE_EXP

    # Readable via Catalog, ConfigSource (admin + tenant view), plain dict, and dict-backed Catalog (no config_source).
    assert read_app(cat, APP_URI) == written
    assert read_app(source, APP_URI, tenant="acme") == written
    assert read_app({"apps": {APP_URI: v1.to_dict()}}, APP_URI).app == v1
    dict_cat = Catalog({"apps": {APP_URI: v1.to_dict()}}, cache_root=tmp_path / "cache-dict")
    assert read_app(dict_cat, APP_URI).tenant is None
    assert [a.uri for a in list_apps(dict_cat)] == [APP_URI]

    # Shared and admin scopes.
    shared_app = AppManifest(kind="workflow", description="Shared tour", entrypoint="tours/provcat/run.sh")
    write_app(source, "app://mahacata/tours/dev/provcat", shared_app)
    admin_app = AppManifest(kind="service", description="Admin monitor")
    write_app(source, "app://ops/admin/prod/monitor", admin_app, tenant="admin")

    # Tenant acme sees shared + acme apps, not admin or globex.
    acme_apps = list_apps(source, tenant="acme")
    assert [a.uri for a in acme_apps] == [APP_URI, "app://mahacata/tours/dev/provcat"]
    assert read_app(source, "app://ops/admin/prod/monitor").tenant == "admin"
    assert [a.uri for a in list_apps(source, prefix="app://acme/risk")] == [APP_URI]
    assert list_apps(source, prefix="app://ac") == []

    # Updating an existing tenant app with tenant=None updates in place under its existing owner.
    v2 = AppManifest(kind="agent", description="Second version", default_experiment=CANARY_EXP)
    updated = write_app(cat, APP_URI, v2)
    assert updated.tenant == "acme"
    assert read_app(cat, APP_URI).app.default_experiment == CANARY_EXP

    # Non-canonical trailing-slash key in raw config is normalized on update.
    raw = source.raw()
    raw["apps"]["app://shared/x/dev/dup/"] = shared_app.to_dict()
    source.save(raw)
    write_app(source, "app://shared/x/dev/dup", shared_app)
    assert "app://shared/x/dev/dup/" not in source.raw()["apps"]
    assert delete_app(source, "app://shared/x/dev/dup") == "app://shared/x/dev/dup"

    # Deleting from specific tenant/admin scopes and missing app errors.
    assert delete_app(cat, APP_URI, tenant="acme") == APP_URI
    assert delete_app(source, "app://ops/admin/prod/monitor", tenant="admin") == "app://ops/admin/prod/monitor"
    with pytest.raises(ProveviError, match="no app"):
        read_app(cat, APP_URI)
    with pytest.raises(ProveviError, match="no app"):
        delete_app(cat, APP_URI)

    # Error handling: bad URIs, bad app object, non-writable catalog, bad source types, tenant mismatch.
    for bad_uri, match in [
        ("data://acme/x", "is not an app URI"),
        ("app://acme/a/../b", "is not a valid app URI"),
        (f"{APP_URI}?at=commit:abc", "must not carry a \\?at= selector"),
        ("app://acme", "must include an org"),
    ]:
        with pytest.raises(ProveviError, match=match):
            read_app(cat, bad_uri)

    with pytest.raises(ProveviError, match="must be an AppManifest"):
        write_app(source, APP_URI, "bad")  # type: ignore[arg-type]
    with pytest.raises(ProveviError, match="no writable ConfigSource"):
        write_app(Catalog({}), APP_URI, v1)
    with pytest.raises(ProveviError, match="cannot read apps"):
        list_apps(123)  # type: ignore[arg-type]
    with pytest.raises(ProveviError, match="cannot write apps"):
        write_app(123, APP_URI, v1)  # type: ignore[arg-type]
    with pytest.raises(ConfigError, match="is not a URI of globex"):
        write_app(source, APP_URI, v1, tenant="globex")
    with pytest.raises(ConfigError, match="read-only"):
        write_app(YamlConfig(cfg_path, writable=False), APP_URI, v1)

    # New tenant bucket creation when tenant does not exist yet in raw config.
    new_tenant_rec = write_app(source, "app://initech/ml/dev/bot", v1, tenant="initech")
    assert new_tenant_rec.tenant == "initech"
    assert read_app(source, "app://initech/ml/dev/bot", tenant="initech") == new_tenant_rec
    # Invalid key in raw mapping exercises _safe_canon fallback cleanly.
    assert read_app({"apps": {"bad-key": {}, APP_URI: v1.to_dict()}}, APP_URI).app == v1


def test_apps_tenant_acl_and_catalog_scope_isolation(tmp_path: Path) -> None:
    # Single-tenant ACL source: raw() is forbidden, only raw_for("acme") works.
    class TenantOnlyConfig(ConfigSource):
        location = "etcd://restricted/acme"

        def raw(self) -> dict:
            raise AssertionError("raw() must not be called when tenant is specified")

        def raw_for(self, tenant: str | None) -> dict:
            assert tenant == "acme"
            return {
                "apps": {"app://shared/tours/dev/provcat": {"kind": "workflow", "description": "Tour"}},
                "tenants": {
                    "acme": {
                        "apps": {APP_URI: {"kind": "agent", "description": "Acme app"}},
                    }
                },
            }

        def save(self, data: dict) -> None:
            raise AssertionError("not writable")

    restricted = TenantOnlyConfig()
    recs = list_apps(restricted, tenant="acme")
    assert [r.uri for r in recs] == [APP_URI, "app://shared/tours/dev/provcat"]
    assert read_app(restricted, APP_URI, tenant="acme").tenant == "acme"
    assert read_app(restricted, "app://shared/tours/dev/provcat", tenant="acme").tenant is None

    # Tenant-scoped Catalog enforces its own tenant on write_app and delete_app.
    cfg_path = tmp_path / "tenant-iso.yaml"
    cfg_path.write_text(
        "apps:\n"
        "  app://shared/tours/dev/provcat:\n"
        "    kind: workflow\n"
        "    description: Shared tour\n"
        "tenants:\n"
        "  acme: {}\n"
        "  globex:\n"
        "    apps:\n"
        "      app://globex/ml/dev/scorer:\n"
        "        kind: eval\n"
        "        description: Globex scorer\n",
        encoding="utf-8",
    )
    source = YamlConfig(cfg_path, writable=True)
    acme_cat = Catalog.open(source, tenant="acme", cache_root=tmp_path / "cache-acme")
    v1 = AppManifest(kind="agent", description="Scoped acme app")

    # Omitting tenant on a tenant-scoped Catalog writes into tenants.acme.apps (never shared).
    written = write_app(acme_cat, APP_URI, v1)
    assert written.tenant == "acme"
    assert APP_URI in source.raw()["tenants"]["acme"]["apps"]
    assert APP_URI not in source.raw().get("apps", {})

    # Tenant-scoped Catalog refuses writing to another tenant or admin, and refuses deleting other tenants or shared.
    with pytest.raises(ProveviError, match="cannot write apps"):
        write_app(acme_cat, "app://globex/ml/dev/other", v1, tenant="globex")
    with pytest.raises(ProveviError, match="cannot write apps"):
        write_app(acme_cat, "app://ops/admin/prod/x", v1, tenant="admin")
    with pytest.raises(ProveviError, match="cannot delete apps"):
        delete_app(acme_cat, "app://globex/ml/dev/scorer", tenant="globex")
    with pytest.raises(ProveviError, match="no app"):
        delete_app(acme_cat, "app://shared/tours/dev/provcat")
    with pytest.raises(ProveviError, match="no app"):
        delete_app(acme_cat, "app://globex/ml/dev/scorer")

    # Deleting its own tenant app works cleanly.
    assert delete_app(acme_cat, APP_URI) == APP_URI
    assert APP_URI not in source.raw()["tenants"]["acme"].get("apps", {})

    # Round 2 regression #3: read_app / list_apps honor tenant= for Catalog and Mapping sources.
    write_app(source, APP_URI, v1, tenant="acme")
    write_app(source, "app://ops/admin/prod/mon", v1, tenant="admin")
    acme_cat_fresh = Catalog.open(source, tenant="acme", cache_root=tmp_path / "cache-acme-2")
    assert [a.uri for a in list_apps(acme_cat_fresh)] == [APP_URI, "app://shared/tours/dev/provcat"]
    admin_cat = Catalog.open(source, cache_root=tmp_path / "cache-admin")
    assert [a.uri for a in list_apps(admin_cat, tenant="acme")] == [APP_URI, "app://shared/tours/dev/provcat"]
    with pytest.raises(ProveviError, match="no app"):
        read_app(admin_cat, "app://globex/ml/dev/scorer", tenant="acme")
    with pytest.raises(ProveviError, match="no app"):
        read_app(admin_cat, "app://ops/admin/prod/mon", tenant="acme")
    with pytest.raises(ProveviError, match="cannot read apps"):
        list_apps(acme_cat, tenant="globex")
    with pytest.raises(ProveviError, match="cannot read apps"):
        read_app(acme_cat, "app://globex/ml/dev/scorer", tenant="globex")
    with pytest.raises(ProveviError, match="no ConfigSource"):
        list_apps(Catalog({}), tenant="acme")
    # Raw multi-tenant dict passed directly honors tenant= slicing.
    raw_cfg = source.raw()
    assert [a.uri for a in list_apps(raw_cfg, tenant="acme")] == [APP_URI, "app://shared/tours/dev/provcat"]
    assert read_app(raw_cfg, APP_URI, tenant="acme").tenant == "acme"
    with pytest.raises(ProveviError, match="no app"):
        read_app(raw_cfg, "app://globex/ml/dev/scorer", tenant="acme")
