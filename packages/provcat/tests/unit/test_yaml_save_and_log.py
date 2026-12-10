"""Tests for opt-in atomic YamlConfig.save() and Catalog.log()."""

from __future__ import annotations

import hashlib
import os
from pathlib import Path

import boto3
import pytest
from moto import mock_aws

from provcat import Catalog, CommitInfo, ConfigError, NotFound, StoreError, UriError, YamlConfig
from provcat.stores.lakefs import LakefsStore
from provcat.uri import parse


def test_yaml_config_save_refused_by_default(tmp_path: Path) -> None:
    cfg_path = tmp_path / "provcat.yaml"
    cfg_path.write_text("stores: {}\n", encoding="utf-8")
    source = YamlConfig(cfg_path)
    with pytest.raises(ConfigError, match="read-only"):
        source.save({"stores": {}})


def test_yaml_config_save_atomic_backup_and_validation(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    cfg_path = tmp_path / "nested" / "provcat.yaml"
    source = YamlConfig(cfg_path, writable=True)

    # First write creates parent directory and file (no .bak yet).
    initial = {
        "stores": {"local": {"driver": "local"}},
        "schemes": {"data": {"parts": ["org", "name"], "target": "file:///tmp/{org}/{name}"}},
    }
    source.save(initial)
    assert cfg_path.is_file()
    assert not cfg_path.with_name("provcat.yaml.bak").exists()
    assert source.raw()["schemes"]["data"]["parts"] == ["org", "name"]

    # Second write creates .bak backup of the previous file.
    updated = {
        "stores": {"local": {"driver": "local"}},
        "schemes": {"data": {"parts": ["org", "name"], "target": "file:///tmp/{org}/{name}"}},
        "stages": {"data://acme/report": {"prod": "file:///tmp/acme/report"}},
    }
    source.save(updated)
    bak = cfg_path.with_name("provcat.yaml.bak")
    assert bak.is_file()
    assert "stages" not in bak.read_text(encoding="utf-8")
    assert "stages" in source.raw()

    # Invalid configuration is rejected before touching disk.
    with pytest.raises(ConfigError):
        source.save({"unknown_section": {}})

    # Temp file is cleaned up if os.replace fails.
    def _boom(_src, _dst):
        raise OSError("disk full")

    monkeypatch.setattr(os, "replace", _boom)
    with pytest.raises(OSError, match="disk full"):
        source.save(initial)
    leftovers = list(cfg_path.parent.glob(".provcat-*.tmp"))
    assert leftovers == []


def test_projects_config_section_validation_and_tenants(tmp_path: Path) -> None:
    cfg_path = tmp_path / "projects-provcat.yaml"
    source = YamlConfig(cfg_path, writable=True)
    cfg = {
        "projects": {
            "project://shared/tours/dev/provcat": {"kind": "workflow", "description": "Catalog tour"},
        },
        "admin": {
            "projects": {
                "project://ops/admin/prod/monitor": {"kind": "service", "description": "Ops monitor"},
            }
        },
        "tenants": {
            "acme": {
                "projects": {
                    "project://acme/risk/prod/revenue": {
                        "kind": "agent",
                        "description": "Revenue assistant",
                        "supports_online": True,
                    },
                }
            },
            "globex": {
                "projects": {
                    "project://globex/ml/dev/scorer": {"kind": "eval", "description": "Scorer"},
                }
            },
        },
    }
    source.save(cfg)

    # Tenant view sees shared + its own projects only; admin view sees all projects.
    acme_cat = Catalog.open(source, tenant="acme", cache_root=tmp_path / "cache")
    assert acme_cat.config_source is source
    assert set(acme_cat.config["projects"]) == {
        "project://shared/tours/dev/provcat",
        "project://acme/risk/prod/revenue",
    }

    admin_cat = Catalog.open(source, cache_root=tmp_path / "cache")
    assert set(admin_cat.config["projects"]) == {
        "project://shared/tours/dev/provcat",
        "project://ops/admin/prod/monitor",
        "project://acme/risk/prod/revenue",
        "project://globex/ml/dev/scorer",
    }

    # 5-segment apps section works cleanly across shared, tenant and admin views.
    source.save(
        {
            "projects": {"project://shared/tours/dev/provcat": {"kind": "workflow"}},
            "apps": {"app://shared/tours/dev/provcat/cli": {"name": "CLI", "description": "Shared CLI"}},
            "tenants": {
                "acme": {
                    "projects": {"project://acme/risk/prod/revenue": {"kind": "agent"}},
                    "apps": {"app://acme/risk/prod/revenue/chat": {"name": "Chat", "description": "Acme chat"}},
                },
                "globex": {
                    "apps": {"app://globex/ml/dev/scorer/api": {"name": "API", "description": "Globex API"}},
                },
            },
            "admin": {
                "apps": {"app://ops/admin/prod/monitor/dash": {"name": "Dash", "description": "Admin dash"}},
            },
        }
    )
    acme_apps_cat = Catalog.open(source, tenant="acme", cache_root=tmp_path / "cache")
    assert set(acme_apps_cat.config["apps"]) == {
        "app://shared/tours/dev/provcat/cli",
        "app://acme/risk/prod/revenue/chat",
    }

    # Validation errors for projects (4-segment) and apps (5-segment, non-reserved).
    for bad, match in [
        ({"projects": {"data://acme/x": {"kind": "agent"}}}, "must start with project://"),
        ({"projects": {"project://acme/a/../b": {"kind": "agent"}}}, "invalid project URI"),
        (
            {"projects": {"project://acme/x/dev/a?at=branch:main": {"kind": "agent"}}},
            "must not carry a \\?at= selector",
        ),
        ({"projects": {"project://acme": {"kind": "agent"}}}, "must match project://org/domain/env/project"),
        ({"projects": {"project://acme/x/dev/a": "not-a-dict"}}, "must be a mapping"),
        (
            {"tenants": {"acme": {"projects": {"project://globex/x/dev/a": {"kind": "agent"}}}}},
            "is not a URI of acme",
        ),
        (
            {"tenants": {"acme": {"projects": {"project://acme/x/dev/a": {"nested": ["${oc.env:HOME}"]}}}}},
            "must not contain",
        ),
        (
            {
                "projects": {"project://acme/x/dev/a": {"kind": "agent"}},
                "tenants": {"acme": {"projects": {"project://acme/x/dev/a/": {"kind": "agent"}}}},
            },
            "is also named elsewhere",
        ),
        (
            {
                "projects": {
                    "project://shared/x/dev/a": {"kind": "agent"},
                    "project://shared/x/dev/a/": {"kind": "agent"},
                },
            },
            "duplicate project URI",
        ),
        ({"apps": {"app://acme/risk/prod/legacy4": {"name": "L"}}}, "must match app://org/domain/env/project/app_name"),
        ({"apps": {"app://acme/risk/prod/rev/overview": {"name": "Bad"}}}, "reserved name"),
        (
            {"tenants": {"acme": {"apps": {"app://globex/risk/prod/rev/chat": {"name": "Bad"}}}}},
            "is not a URI of acme",
        ),
        (
            {"tenants": {"acme": {"apps": {"app://acme/risk/prod/rev/chat": {"name": "${oc.env:HOME}"}}}}},
            "must not contain",
        ),
        (
            {
                "apps": {"app://acme/risk/prod/rev/chat": {"name": "C"}},
                "tenants": {"acme": {"apps": {"app://acme/risk/prod/rev/chat/": {"name": "C"}}}},
            },
            "is also named elsewhere",
        ),
    ]:
        with pytest.raises(ConfigError, match=match):
            source.save(bad)


def test_object_store_and_catalog_log(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    for key, val in {
        "AWS_ACCESS_KEY_ID": "test",
        "AWS_SECRET_ACCESS_KEY": "test",
        "AWS_DEFAULT_REGION": "us-east-1",
    }.items():
        monkeypatch.setenv(key, val)

    with mock_aws():
        s3 = boto3.client("s3")
        s3.create_bucket(Bucket="demo")
        s3.put_bucket_versioning(Bucket="demo", VersioningConfiguration={"Status": "Enabled"})

        cat = Catalog(
            {
                "schemes": {
                    "app": {
                        "parts": ["org", "domain", "env", "name"],
                        "rest": "path",
                        "target": "s3://demo/{ref}/{org}/{domain}/{env}/{name}/{path}",
                        "ref": "main",
                    }
                }
            },
            cache_root=tmp_path / "cache",
        )
        cat.put("app://acme/risk/dev/bot/app.yaml", b"v1\n")
        c1 = cat.commit("app://acme/risk/dev/bot", "first commit", {"author": "alice"})
        cat.put("app://acme/risk/dev/bot/app.yaml", b"v2\n")
        c2 = cat.commit("app://acme/risk/dev/bot", "second commit", {"author": "bob"})

        commits = cat.log("app://acme/risk/dev/bot", limit=10)
        assert len(commits) == 2
        assert isinstance(commits[0], CommitInfo)
        assert commits[0].id == c2.selector.value  # type: ignore[union-attr]
        assert commits[0].message == "second commit"
        assert commits[0].parent == c1.selector.value  # type: ignore[union-attr]
        assert commits[0].metadata["author"] == "bob"
        assert commits[0].as_dict()["id"] == commits[0].id
        assert commits[1].id == c1.selector.value  # type: ignore[union-attr]

        limited = cat.log("app://acme/risk/dev/bot", limit=1)
        assert len(limited) == 1
        assert limited[0].id == commits[0].id

        # Starting at ?at=commit:<c1> skips newer commit c2.
        from_c1 = cat.log(f"app://acme/risk/dev/bot?at=commit:{c1.selector.value}", limit=10)  # type: ignore[union-attr]
        assert [c.id for c in from_c1] == [c1.selector.value]  # type: ignore[union-attr]

        with pytest.raises(NotFound, match="not found in log"):
            cat.log(f"app://acme/risk/dev/bot?at=commit:{'0' * 64}", limit=5)

        with pytest.raises(UriError, match="only supports \\?at=commit:ID"):
            cat.log("s3://demo/main/acme/risk/dev/bot?at=version:v1", limit=5)

        with pytest.raises(UriError, match="limit must be at least 1"):
            cat.log("app://acme/risk/dev/bot", limit=0)

        # Damaged log entry (non-digit name) raises StoreError.
        folder_hash = hashlib.sha256(b"main/acme/risk/dev/bot").hexdigest()
        s3.put_object(
            Bucket="demo",
            Key=f".provcat/log/{folder_hash}/00000000000000000000-bad",
            Body=b"abc",
        )
        with pytest.raises(StoreError, match="not a commit log entry"):
            cat.log("app://acme/risk/dev/bot", limit=5)

        s3.delete_object(Bucket="demo", Key=f".provcat/log/{folder_hash}/00000000000000000000-bad")
        s3.put_object(
            Bucket="demo",
            Key=f".provcat/log/{folder_hash}/00000000000000000001",
            Body=b"not-a-commit-id",
        )
        with pytest.raises(StoreError, match="does not hold a commit ID"):
            cat.log("app://acme/risk/dev/bot", limit=5)

        # Local file store does not support commit logs.
        local_file = tmp_path / "plain.txt"
        local_file.write_text("hi", encoding="utf-8")
        with pytest.raises(StoreError, match="has no commit logs"):
            cat.log(f"file://{local_file}")


def test_lakefs_store_log(monkeypatch: pytest.MonkeyPatch) -> None:
    store = LakefsStore(
        "lakefs",
        {"endpoint_url": "http://127.0.0.1:8000"},
    )
    pages = [
        {
            "results": [
                {
                    "id": "c2",
                    "message": "second",
                    "creation_date": 1700000100,
                    "parents": ["c1"],
                    "metadata": {"by": "alice"},
                },
                {
                    "id": "c1",
                    "message": "first",
                    "creation_date": None,
                    "parents": [],
                    "metadata": {},
                },
            ],
            "pagination": {"has_more": False},
        }
    ]
    monkeypatch.setattr(store, "_api", lambda _uri, _path, _query=None: pages[0])

    commits = store.log(parse("lakefs://repo/main/path"), limit=1)
    assert len(commits) == 1
    assert commits[0].id == "c2"
    assert commits[0].parent == "c1"
    assert commits[0].time.endswith("Z")
    assert commits[0].metadata == {"by": "alice"}

    both = store.log(parse("lakefs://repo/main"), limit=5)
    assert len(both) == 2
    assert both[1].time == ""
    assert both[1].parent is None

    with pytest.raises(UriError, match="limit must be at least 1"):
        store.log(parse("lakefs://repo/main"), limit=0)

    with pytest.raises(UriError, match="write lakefs://repository/ref/path"):
        store.log(parse("lakefs://repo"))

    with pytest.raises(UriError, match="only selector is \\?at=ts:TIME"):
        store.log(parse("lakefs://repo/main?at=version:1"))

    with pytest.raises(UriError, match="in the future"):
        store.log(parse("lakefs://repo/main?at=ts:2099-01-01T00:00:00Z"))

    # ?at=ts: resolves the ref via _commit_at before listing commits.
    monkeypatch.setattr(store, "_commit_at", lambda _uri, _repo, _ref, _moment: "c1")
    at_ts = store.log(parse("lakefs://repo/main?at=ts:2023-11-14T22:15:00Z"), limit=5)
    assert len(at_ts) == 2

    # NotFound from _commits maps through _missing.
    def _not_found(uri, path, _query=None):
        if "/commits" in path:
            raise NotFound("missing ref")
        return {"id": "repo"}

    monkeypatch.setattr(store, "_api", _not_found)
    with pytest.raises(NotFound, match="no branch, tag or commit"):
        store.log(parse("lakefs://repo/missing"))


def test_config_delete_impact_tracks_config_backed_apps() -> None:
    from provcat.config import config_delete_impact

    raw = {
        "stores": {"local-s3": {"driver": "s3"}},
        "schemes": {
            "experiment": {
                "parts": ["org", "domain", "env", "project", "name"],
                "rest": "path",
                "target": "local-s3://experiments/{ref}/{org}/{domain}/{env}/{project}/{name}/{path}",
                "ref": "main",
            },
            "profile": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local-s3://profiles/{ref}/{org}/{domain}/{env}/{name}/{path}",
                "ref": "main",
            },
        },
        "entries": {
            "profile://acme/risk/dev/base": {"target": "local-s3://profiles/main/acme/risk/dev/base"},
        },
        "apps": {
            "app://acme/risk/dev/finqa/chat": {
                "name": "Chat",
                "profile_uri": "profile://acme/risk/dev/base",
                "default_experiment": "experiment://acme/risk/dev/finqa/baseline",
            }
        },
    }
    store_impact = config_delete_impact(raw, "store", "local-s3")
    assert store_impact["apps"] == ["app://acme/risk/dev/finqa/chat"]

    scheme_impact = config_delete_impact(raw, "scheme", "experiment")
    assert scheme_impact["apps"] == ["app://acme/risk/dev/finqa/chat"]

    entry_impact = config_delete_impact(raw, "entry", "profile://acme/risk/dev/base")
    assert entry_impact["apps"] == ["app://acme/risk/dev/finqa/chat"]
