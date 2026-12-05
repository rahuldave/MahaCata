"""Tests for provevi.apps cataloged application manifests."""

from __future__ import annotations

from pathlib import Path

import boto3
import pytest
from moto import mock_aws

from provcat import Catalog, StoreError
from provevi import APP_FILE, APP_KINDS, AppManifest, PinnedApp, ProveviError, read_app, write_app

APP_URI = "app://acme/risk/dev/revenue-assistant"


def _s3_catalog(tmp_path: Path) -> Catalog:
    return Catalog(
        {
            "schemes": {
                "app": {
                    "parts": ["org", "team", "env", "name"],
                    "rest": "path",
                    "target": "s3://apps-bucket/{ref}/{org}/{team}/{env}/{name}/{path}",
                    "ref": "main",
                }
            }
        },
        cache_root=tmp_path / "cache",
    )


def _local_catalog(tmp_path: Path) -> Catalog:
    root = tmp_path / "apps-store"
    root.mkdir()
    return Catalog(
        {
            "schemes": {
                "app": {
                    "parts": ["org", "team", "env", "name"],
                    "rest": "path",
                    "target": f"file://{root}/{{org}}/{{team}}/{{env}}/{{name}}/{{path}}",
                }
            }
        },
        cache_root=tmp_path / "cache",
    )


def test_app_manifest_validation_and_roundtrip() -> None:
    manifest = AppManifest(
        kind="agent",
        description="Revenue Q&A assistant",
        owner="risk-ml@example.com",
        experiments=("experiment://acme/risk/dev/credit/q",),
        agents=("acme/risk/dev/revenue-agent",),
        entrypoint="tours/provrun-tutorial/run.sh",
        supports_online=True,
    )
    raw = manifest.to_bytes()
    parsed = AppManifest.from_bytes(raw, "app.yaml")
    assert parsed == manifest
    assert parsed.to_dict()["kind"] == "agent"
    assert parsed.to_dict()["entrypoint"] == "tours/provrun-tutorial/run.sh"
    assert parsed.to_dict()["supports_online"] is True
    assert "agent" in APP_KINDS
    assert APP_FILE == "app.yaml"

    # Older manifests without entrypoint/supports_online remain valid.
    legacy = AppManifest.from_bytes(b"kind: workflow\ndescription: Catalog walk\n", "legacy.yaml")
    assert legacy.entrypoint == ""
    assert legacy.supports_online is False

    with pytest.raises(ProveviError, match="kind must be one of"):
        AppManifest(kind="bad", description="desc")
    with pytest.raises(ProveviError, match="needs a description"):
        AppManifest(kind="agent", description="   ")
    with pytest.raises(ProveviError, match="owner must be text"):
        AppManifest(kind="agent", description="ok", owner=123)  # type: ignore[arg-type]
    with pytest.raises(ProveviError, match="entrypoint must be single-line text"):
        AppManifest(kind="agent", description="ok", entrypoint="a\nb")
    with pytest.raises(ProveviError, match="supports_online must be true or false"):
        AppManifest(kind="agent", description="ok", supports_online="yes")  # type: ignore[arg-type]
    with pytest.raises(ProveviError, match="experiments must be a list of texts"):
        AppManifest(kind="agent", description="ok", experiments="not-a-list")  # type: ignore[arg-type]
    with pytest.raises(ProveviError, match="agents must be a list of texts"):
        AppManifest(kind="agent", description="ok", agents=("",))

    with pytest.raises(ProveviError, match="is not YAML"):
        AppManifest.from_bytes(b"\xff\xfe", "bad.yaml")
    with pytest.raises(ProveviError, match="is not a mapping"):
        AppManifest.from_bytes(b"- just-a-list\n", "bad.yaml")
    with pytest.raises(ProveviError, match="unknown keys"):
        AppManifest.from_bytes(b"kind: agent\ndescription: ok\nextra: 1\n", "bad.yaml")
    with pytest.raises(ProveviError, match="experiments must be a list of texts"):
        AppManifest.from_bytes(b"kind: agent\ndescription: ok\nexperiments: foo\n", "bad.yaml")
    with pytest.raises(ProveviError, match="needs a description"):
        AppManifest.from_bytes(b"kind: agent\ndescription: ''\n", "bad.yaml")


def test_write_and_read_app_on_s3_commit_store(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    for key, val in {
        "AWS_ACCESS_KEY_ID": "test",
        "AWS_SECRET_ACCESS_KEY": "test",
        "AWS_DEFAULT_REGION": "us-east-1",
    }.items():
        monkeypatch.setenv(key, val)

    with mock_aws():
        s3 = boto3.client("s3")
        s3.create_bucket(Bucket="apps-bucket")
        s3.put_bucket_versioning(Bucket="apps-bucket", VersioningConfiguration={"Status": "Enabled"})
        cat = _s3_catalog(tmp_path)

        app_v1 = AppManifest(kind="agent", description="First version", owner="alice@example.com")
        written = write_app(cat, APP_URI, app_v1, "init app")
        assert isinstance(written, PinnedApp)
        assert written.pinned is True
        assert written.uri == APP_URI
        assert "?at=commit:" in written.pin
        assert written.as_dict()["app"]["owner"] == "alice@example.com"

        reloaded = read_app(cat, written.pin)
        assert reloaded == written

        # Non-require_commit also commits on commit-capable store.
        app_v2 = AppManifest(kind="eval", description="Second version")
        written2 = write_app(cat, APP_URI, app_v2, "v2", require_commit=False)
        assert written2.pinned is True
        assert written2.pin != written.pin

        # Unversioned S3 bucket works end-to-end with require_commit=False (both write_app and read_app).
        s3.create_bucket(Bucket="unversioned-apps")
        unver_cat = Catalog(
            {
                "schemes": {
                    "app": {
                        "parts": ["org", "team", "env", "name"],
                        "rest": "path",
                        "target": "s3://unversioned-apps/{ref}/{org}/{team}/{env}/{name}/{path}",
                        "ref": "main",
                    }
                }
            },
            cache_root=tmp_path / "unver-cache",
        )
        unver_written = write_app(unver_cat, APP_URI, app_v1, "unversioned", require_commit=False)
        assert unver_written.pinned is False and unver_written.pin == APP_URI
        assert read_app(unver_cat, APP_URI, require_commit=False) == unver_written
        with pytest.raises(StoreError, match="no provcat commit"):
            read_app(unver_cat, APP_URI, require_commit=True)

        # Suspended S3 versioning also degrades cleanly when require_commit=False.
        s3.put_bucket_versioning(Bucket="unversioned-apps", VersioningConfiguration={"Status": "Suspended"})
        susp_written = write_app(unver_cat, APP_URI, app_v2, "suspended", require_commit=False)
        assert susp_written.pinned is False and read_app(unver_cat, APP_URI, require_commit=False) == susp_written


def test_write_and_read_app_on_local_store_and_errors(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    cat = _local_catalog(tmp_path)
    app = AppManifest(kind="workflow", description="Local workflow")

    with pytest.raises(ProveviError, match="is not an app URI"):
        write_app(cat, "data://acme/x", app, "msg")
    with pytest.raises(ProveviError, match="name the app folder"):
        write_app(cat, f"{APP_URI}/{APP_FILE}", app, "msg")
    with pytest.raises(ProveviError, match="with no \\?at="):
        write_app(cat, f"{APP_URI}?at=commit:abc", app, "msg")

    written = write_app(cat, APP_URI, app, "local write", require_commit=False)
    assert written.pinned is False
    assert written.pin == APP_URI
    assert read_app(cat, APP_URI, require_commit=False) == written

    with pytest.raises(ProveviError, match="has no commits"):
        read_app(cat, APP_URI, require_commit=True)

    # Unexpected StoreError during commit is not swallowed when require_commit=False.
    def _fail_commit(_uri, _msg):
        raise StoreError("network timeout")

    monkeypatch.setattr(cat, "commit", _fail_commit)
    with pytest.raises(StoreError, match="network timeout"):
        write_app(cat, APP_URI, app, "boom", require_commit=False)


def test_write_and_read_app_on_lakefs_refs_in_path(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from provcat.stores.lakefs import LakefsStore
    from provcat.uri import parse

    cat = Catalog(
        {
            "stores": {"lakefs-acme": {"driver": "lakefs", "endpoint_url": "http://127.0.0.1:8000"}},
            "schemes": {
                "app": {
                    "parts": ["org", "team", "env", "name"],
                    "rest": "path",
                    "target": "lakefs-{org}://{org}-ml-{team}/{ref}/apps/{name}/{path}",
                    "ref": "{env}",
                    "tenant": "org",
                    "match": {"org": "[a-z0-9]+", "team": "[a-z0-9-]+", "env": "[a-z0-9_-]+"},
                }
            },
        },
        cache_root=tmp_path / "cache",
    )
    store = cat.stores["lakefs-acme"]
    assert isinstance(store, LakefsStore)
    stored: dict[str, bytes] = {}
    commit_id = "c" * 64

    monkeypatch.setattr(
        store,
        "put",
        lambda uri, src, _cache: stored.__setitem__(uri.path, src.read_bytes()) or None,
    )
    monkeypatch.setattr(
        store,
        "commit",
        lambda uri, _msg, _meta=None: parse(f"{uri.scheme}://{uri.authority}/{commit_id}/{'/'.join(uri.segments[1:])}"),
    )
    monkeypatch.setattr(
        store,
        "pin",
        lambda uri, _cache: parse(f"{uri.scheme}://{uri.authority}/{commit_id}/{'/'.join(uri.segments[1:])}"),
    )

    def _fake_fetch(uri, _cache):
        dest = tmp_path / "fetched-app.yaml"
        dest.write_bytes(stored[f"dev/{'/'.join(uri.segments[1:])}"])
        return dest

    monkeypatch.setattr(store, "fetch", _fake_fetch)

    manifest = AppManifest(kind="agent", description="LakeFS-backed assistant", owner="ml@example.com")
    written = write_app(cat, APP_URI, manifest, "commit on lakefs")
    assert written.pinned is True
    assert written.pin == f"{APP_URI}?at=commit:{commit_id}"
    assert read_app(cat, written.pin) == written

    # Identical rewrite on lakeFS ("nothing to commit") returns the existing pinned app when require_commit=False.
    monkeypatch.setattr(
        store,
        "commit",
        lambda uri, _msg, _meta=None: (_ for _ in ()).throw(StoreError(f"{uri}: nothing to commit on dev")),
    )
    again = write_app(cat, APP_URI, manifest, "no-op", require_commit=False)
    assert again == written

    # Unversioned bucket ("versioning is off") degrades to pinned=False when require_commit=False.
    monkeypatch.setattr(
        store,
        "commit",
        lambda _uri, _msg, _meta=None: (_ for _ in ()).throw(StoreError("versioning is off on bucket")),
    )
    unver = write_app(cat, APP_URI, manifest, "unversioned", require_commit=False)
    assert unver.pinned is False and unver.pin == APP_URI
