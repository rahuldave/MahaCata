"""Unit tests for CatalogFileSystem.sync_readonly and SyncResult."""

from __future__ import annotations

import stat
from pathlib import Path

import pytest
import yaml

from provcat import Catalog, Hooks, StoreError, UriError, YamlConfig
from provcat.cache import tree_digest
from provcat.fs import SyncResult
from provcat.hooks import AccessDenied

SCHEMES = {"dd": {"parts": ["name"], "rest": "path", "target": "files:///{name}/{path}"}}


@pytest.fixture
def cat(tmp_path: Path) -> Catalog:
    root = tmp_path / "root"
    (root / "ds" / "sub").mkdir(parents=True)
    (root / "ds" / "hello.txt").write_bytes(b"hello world\n")
    (root / "ds" / "sub" / "nested.txt").write_bytes(b"nested bytes\n")
    cfg_path = tmp_path / "catalog.yaml"
    cfg_path.write_text(
        yaml.safe_dump(
            {
                "stores": {"files": {"driver": "file", "root": str(root)}},
                "schemes": SCHEMES,
                "cache": {"root": str(tmp_path / "cache")},
            }
        ),
        encoding="utf-8",
    )
    return Catalog.open(YamlConfig(cfg_path))


def test_sync_readonly_file_and_folder(cat: Catalog, tmp_path: Path) -> None:
    """sync_readonly copies files and nested folders read-only and verifies SHA-256 digests."""
    fs = cat.fs(register=False)

    file_dst = tmp_path / "mounted" / "hello.txt"
    res_file = fs.sync_readonly("dd://ds/hello.txt", file_dst)
    assert isinstance(res_file, SyncResult)
    assert res_file.kind == "file"
    assert res_file.path == file_dst
    assert res_file.uri == "dd://ds/hello.txt"
    assert res_file.digest == tree_digest(file_dst)
    assert file_dst.read_bytes() == b"hello world\n"
    assert stat.S_IMODE(file_dst.stat().st_mode) == 0o444

    dir_dst = tmp_path / "mounted" / "ds_copy"
    res_dir = fs.sync_readonly("dd://ds", dir_dst)
    assert res_dir.kind == "folder"
    assert res_dir.path == dir_dst
    assert res_dir.digest == tree_digest(dir_dst)
    assert (dir_dst / "sub" / "nested.txt").read_bytes() == b"nested bytes\n"
    assert stat.S_IMODE(dir_dst.stat().st_mode) == 0o555
    assert stat.S_IMODE((dir_dst / "sub").stat().st_mode) == 0o555
    assert stat.S_IMODE((dir_dst / "sub" / "nested.txt").stat().st_mode) == 0o444


def test_sync_readonly_errors_hooks_and_digest_cleanup(
    cat: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """sync_readonly rejects globs, existing/symlink targets, missing URIs, hook denials and digest mismatches."""
    fs = cat.fs(register=False)

    with pytest.raises(UriError, match="glob patterns are not allowed"):
        fs.sync_readonly("dd://ds/*.txt", tmp_path / "glob_out")

    existing = tmp_path / "already_here.txt"
    existing.write_text("stale", encoding="utf-8")
    with pytest.raises(FileExistsError, match="already exists"):
        fs.sync_readonly("dd://ds/hello.txt", existing)

    link = tmp_path / "link_target"
    link.symlink_to(existing)
    with pytest.raises(UriError, match="symlinks are not allowed"):
        fs.sync_readonly("dd://ds/hello.txt", link)

    with pytest.raises(FileNotFoundError):
        fs.sync_readonly("dd://ds/missing.txt", tmp_path / "missing_out")

    # Catalog hooks run before anything is written to the local destination.
    def deny_all(_ctx, _req, _next):
        raise AccessDenied("denied by hook")

    denied_cfg = tmp_path / "denied_catalog.yaml"
    denied_cfg.write_text(
        yaml.safe_dump(
            {
                "stores": {"files": {"driver": "file", "root": str(tmp_path / "root")}},
                "schemes": SCHEMES,
                "cache": {"root": str(tmp_path / "cache2")},
            }
        ),
        encoding="utf-8",
    )
    denied_cat = Catalog.open(YamlConfig(denied_cfg), hooks=Hooks({"resolve": [deny_all]}))
    denied_dst = tmp_path / "denied_out.txt"
    with pytest.raises(AccessDenied, match="denied by hook"):
        denied_cat.fs(register=False).sync_readonly("dd://ds/hello.txt", denied_dst)
    assert not denied_dst.exists()

    # Digest mismatch cleans up the private temp dir without touching dst and raises StoreError.
    import provcat.fs as fs_mod

    monkeypatch.setattr(fs_mod, "tree_digest", lambda _p: "0" * 64)
    corrupt_dst = tmp_path / "corrupt_out"
    with pytest.raises(StoreError, match="does not match snapshot"):
        fs.sync_readonly("dd://ds", corrupt_dst)
    assert not corrupt_dst.exists()


def test_sync_readonly_toctou_does_not_delete_preexisting_target(
    cat: Catalog, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """MF-8: a concurrent creator populating dst during snapshot() causes FileExistsError without deleting dst."""
    fs = cat.fs(register=False)

    # 1. Directory race: another process creates a non-empty directory at dst while snapshot() runs.
    race_dir = tmp_path / "race_dir"
    orig_snapshot = cat.snapshot

    def _race_dir_snapshot(u):
        snap = orig_snapshot(u)
        race_dir.mkdir(parents=True, exist_ok=True)
        (race_dir / "precious.txt").write_text("keep me", encoding="utf-8")
        return snap

    monkeypatch.setattr(cat, "snapshot", _race_dir_snapshot)
    with pytest.raises(FileExistsError):
        fs.sync_readonly("dd://ds", race_dir)
    assert (race_dir / "precious.txt").read_text(encoding="utf-8") == "keep me"

    # 2. File race: another process creates a file at dst while snapshot() runs.
    race_file = tmp_path / "race_file.txt"

    def _race_file_snapshot(u):
        snap = orig_snapshot(u)
        race_file.write_text("do not overwrite", encoding="utf-8")
        return snap

    monkeypatch.setattr(cat, "snapshot", _race_file_snapshot)
    with pytest.raises(FileExistsError):
        fs.sync_readonly("dd://ds/hello.txt", race_file)
    assert race_file.read_text(encoding="utf-8") == "do not overwrite"

    # 3. Failed os.rename after os.mkdir cleans up the claimed empty placeholder dir.
    import os as _os

    monkeypatch.setattr(cat, "snapshot", orig_snapshot)
    monkeypatch.setattr(_os, "rename", lambda _src, _dst: (_ for _ in ()).throw(OSError("rename failed")))
    rename_fail_dst = tmp_path / "rename_fail_dir"
    with pytest.raises(OSError, match="rename failed"):
        fs.sync_readonly("dd://ds", rename_fail_dst)
    assert not rename_fail_dst.exists()
