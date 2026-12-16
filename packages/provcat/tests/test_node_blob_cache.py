"""Tests for lock-free NodeBlobCache, Store integration, and copy-on-write projection."""

from __future__ import annotations

import concurrent.futures
import errno
import hashlib
import os
import stat
from pathlib import Path

import pytest

import provcat.node_cache as nc_mod
from provcat import (
    Catalog,
    NodeBlobCache,
    Snapshot,
    StoreError,
    assert_distinct_inodes,
    hooks,
    parse,
    project_readonly,
    project_writable,
)
from provcat.cache import Cache, _freeze, _remove, _thaw, tree_digest


def test_node_blob_cache_is_cache_subclass_and_sharded_blobs(tmp_path: Path) -> None:
    cache = NodeBlobCache(tmp_path / "node-cache")
    assert isinstance(cache, Cache)
    assert cache.lock_free is True

    payload = b"immutable financial statement bytes"
    expected_sha = hashlib.sha256(payload).hexdigest()
    blob_path, digest = cache.put_blob_bytes(payload)
    assert digest == expected_sha
    assert blob_path == cache.root / "blobs" / "sha256" / expected_sha[:2] / expected_sha[2:4] / expected_sha
    assert stat.S_IMODE(blob_path.stat().st_mode) == 0o444
    assert cache.get_blob(expected_sha) == blob_path
    again_path, again_digest = cache.put_blob_bytes(payload)
    assert again_path == blob_path
    assert again_digest == expected_sha


def test_node_blob_cache_put_blob_from_file_and_rejects_bad_inputs(tmp_path: Path) -> None:
    cache = NodeBlobCache(tmp_path / "node-cache")
    src = tmp_path / "report.txt"
    src.write_bytes(b"quarterly revenue")

    blob_path, digest = cache.put_blob(src)
    assert blob_path.read_bytes() == b"quarterly revenue"
    assert stat.S_IMODE(blob_path.stat().st_mode) == 0o444
    blob_path_2, digest_2 = cache.put_blob(src)
    assert blob_path_2 == blob_path
    assert digest_2 == digest

    with pytest.raises(StoreError, match="invalid SHA-256"):
        cache.blob_path("not-a-sha")
    sym = tmp_path / "sym.txt"
    sym.symlink_to(src)
    with pytest.raises(StoreError, match="plain file"):
        cache.put_blob(sym)
    with pytest.raises(StoreError, match="plain file"):
        cache.put_blob(tmp_path)


def test_node_blob_cache_detects_tampered_blob_and_replaces_directory(tmp_path: Path) -> None:
    cache = NodeBlobCache(tmp_path / "node-cache")
    payload = b"clean bytes"
    blob_path, digest = cache.put_blob_bytes(payload)

    blob_path.chmod(0o644)
    blob_path.write_bytes(b"corrupted!!")
    assert cache.get_blob(digest) is None
    fixed, fixed_digest = cache.put_blob_bytes(payload)
    assert fixed_digest == digest
    assert fixed.read_bytes() == payload
    assert cache.get_blob(digest) == fixed

    # Replace a bogus directory sitting at a blob path
    fixed.unlink()
    fixed.mkdir()
    (fixed / "junk").write_text("x", encoding="utf-8")
    assert cache.get_blob(digest) is None
    repaired, _ = cache.put_blob_bytes(payload)
    assert repaired.is_file()
    assert repaired.read_bytes() == payload

    # Also exercise directory replacement via _write_atomic
    target_dir = tmp_path / "node-cache" / "dir-turned-file"
    target_dir.mkdir(parents=True)
    cache._write_atomic(target_dir, lambda t: t.write_text("file-now", encoding="utf-8"))
    assert target_dir.is_file()
    assert target_dir.read_text(encoding="utf-8") == "file-now"

    missing_sha = hashlib.sha256(b"never-stored").hexdigest()
    assert cache.get_blob(missing_sha) is None


def test_project_readonly_writable_symlink_and_hardlink_guards(tmp_path: Path) -> None:
    src_file = tmp_path / "src.txt"
    src_file.write_text("hello world", encoding="utf-8")

    # Hardlink check for single file
    hard_file = tmp_path / "hard.txt"
    os.link(src_file, hard_file)
    with pytest.raises(StoreError, match="hardlink forbidden"):
        assert_distinct_inodes(src_file, hard_file)

    # Hardlink check inside directory tree
    src_dir = tmp_path / "src_dir"
    (src_dir / "nested").mkdir(parents=True)
    (src_dir / "nested" / "a.txt").write_text("alpha", encoding="utf-8")
    hard_dir = tmp_path / "hard_dir"
    (hard_dir / "nested").mkdir(parents=True)
    os.link(src_dir / "nested" / "a.txt", hard_dir / "nested" / "a.txt")
    with pytest.raises(StoreError, match="hardlink forbidden"):
        assert_distinct_inodes(src_dir, hard_dir)

    # Mismatched file vs dir raises StoreError
    with pytest.raises(StoreError, match="mismatched types"):
        assert_distinct_inodes(src_file, src_dir)

    # Symlink dest to src rejected by assert_distinct_inodes
    sym_to_src = tmp_path / "sym_to_src"
    sym_to_src.symlink_to(src_file)
    with pytest.raises(StoreError, match="symbolic link"):
        assert_distinct_inodes(src_file, sym_to_src)

    # project_readonly / project_writable reject existing or symlinked dest
    victim_dir = tmp_path / "victim_dir"
    victim_dir.mkdir()
    victim_file = victim_dir / "keep.txt"
    victim_file.write_text("untouched", encoding="utf-8")
    victim_file.chmod(0o400)
    sym_dest = tmp_path / "sym_dest"
    sym_dest.symlink_to(victim_dir)
    with pytest.raises(StoreError, match="already exists"):
        project_readonly(src_dir, sym_dest)
    with pytest.raises(StoreError, match="already exists"):
        project_writable(src_dir, sym_dest)
    assert stat.S_IMODE(victim_file.stat().st_mode) == 0o400

    # _freeze / _thaw / _remove never follow symlinks
    sym_holder = tmp_path / "sym_holder"
    sym_holder.mkdir()
    (sym_holder / "ext_link").symlink_to(victim_file)
    _thaw(sym_holder)
    _thaw(sym_holder / "ext_link")
    _freeze(sym_holder)
    _freeze(sym_holder / "ext_link")
    assert stat.S_IMODE(victim_file.stat().st_mode) == 0o400
    _thaw(sym_holder)
    _remove(sym_holder / "ext_link")
    assert victim_file.exists()
    _remove(sym_holder)
    assert not sym_holder.exists()
    _remove(tmp_path / "already-gone")  # FileNotFoundError tolerated

    # project_readonly produces distinct inode, frozen permissions, verified digest
    ro_file = tmp_path / "ro.txt"
    digest = project_readonly(src_file, ro_file)
    assert digest == tree_digest(src_file)
    assert_distinct_inodes(src_file, ro_file)
    assert stat.S_IMODE(ro_file.stat().st_mode) == 0o444

    # project_writable produces distinct inode and writable permissions
    rw_dir = tmp_path / "rw_dir"
    project_writable(src_dir, rw_dir)
    assert_distinct_inodes(src_dir, rw_dir)
    (rw_dir / "nested" / "a.txt").write_text("mutated", encoding="utf-8")
    assert (src_dir / "nested" / "a.txt").read_text(encoding="utf-8") == "alpha"

    # Symlinks and missing src paths are rejected before cloning
    with pytest.raises(StoreError, match="symbolic link"):
        project_readonly(sym_to_src, tmp_path / "out_sym")
    sym_dir = tmp_path / "sym_dir"
    sym_dir.mkdir()
    (sym_dir / "bad").symlink_to(src_file)
    with pytest.raises(StoreError, match="plain file or folder"):
        project_writable(sym_dir, tmp_path / "out_sym_dir")
    with pytest.raises(StoreError, match="not a plain file or folder"):
        project_readonly(tmp_path / "does-not-exist", tmp_path / "out_missing")


def test_node_blob_cache_immutable_put_get_folders_and_stores(tmp_path: Path) -> None:
    cache = NodeBlobCache(tmp_path / "node-cache")

    # put writes immutable blob and atomic meta; get always verifies blob SHA-256
    p1 = cache.put("s3", ["bucket", "a.txt"], lambda tmp: (tmp.write_text("v1", encoding="utf-8"), "etag-1")[1])
    assert cache.get("s3", ["bucket", "a.txt"], "etag-1") == p1
    assert cache.get("s3", ["bucket", "a.txt"], None) == p1
    assert cache.get("s3", ["bucket", "a.txt"], "etag-2") is None

    # Concurrent writers writing v1 and v2 never corrupt each other's immutable blob bytes
    p2 = cache.put("s3", ["bucket", "a.txt"], lambda tmp: (tmp.write_text("v2", encoding="utf-8"), "etag-2")[1])
    assert p1 != p2
    assert p1.read_text(encoding="utf-8") == "v1"
    assert p2.read_text(encoding="utf-8") == "v2"
    assert cache.get("s3", ["bucket", "a.txt"], "etag-2") == p2
    assert cache.get("s3", ["bucket", "a.txt"], "etag-1") is None

    # Tampered blob is rejected on get()
    p2.chmod(0o644)
    p2.write_text("xx", encoding="utf-8")
    assert cache.get("s3", ["bucket", "a.txt"], "etag-2") is None

    # Corrupt meta (non-hex sha256) returns None
    cache._write_json(cache._record("meta", "s3", ["bucket", "badmeta"]), {"version": "v1", "file": {"sha256": "bad"}})
    assert cache.get("s3", ["bucket", "badmeta"], "v1") is None

    # Size mismatch in meta returns None
    _, ok_sha = cache.put_blob_bytes(b"abc")
    cache._write_json(
        cache._record("meta", "s3", ["bucket", "badsize"]),
        {"version": "v1", "file": {"sha256": ok_sha, "size": 999}},
    )
    assert cache.get("s3", ["bucket", "badsize"], "v1") is None

    # Missing version raises StoreError
    with pytest.raises(StoreError, match="no version"):
        cache.put("s3", ["bucket", "novers.txt"], lambda tmp: tmp.write_text("x", encoding="utf-8") and None)

    # Immutable per-version install_folder + folder_done + covered + concurrent threads
    with cache.lock("s3", ["bucket", "dir"]):
        with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
            futs = [
                pool.submit(
                    cache.install_folder,
                    "s3",
                    ["bucket", "dir"],
                    "commit-1",
                    lambda d: (
                        (d / "sub").mkdir(exist_ok=True),
                        (d / "sub" / "keep.txt").write_text("keep", encoding="utf-8"),
                    ),
                )
                for _ in range(10)
            ]
            installed_paths = [f.result() for f in futs]
    installed = installed_paths[0]
    assert all(p == installed for p in installed_paths)
    assert cache.folder_done("s3", ["bucket", "dir"], "commit-1") == installed
    assert cache.folder_done("s3", ["bucket", "dir"], "commit-2") is None
    assert (
        cache.covered("s3", ["bucket", "dir", "sub", "keep.txt"], "commit-1", min_len=2)
        == installed / "sub" / "keep.txt"
    )
    assert cache.covered("s3", ["bucket", "dir", "missing.txt"], "commit-1", min_len=2) is None
    assert cache.covered("s3", ["bucket", "dir", "sub", "keep.txt"], "commit-9", min_len=2) is None

    # Installing commit-2 keeps commit-1's immutable directory intact (active peer never deleted!)
    installed_v2 = cache.install_folder(
        "s3",
        ["bucket", "dir"],
        "commit-2",
        lambda d: (d / "keep.txt").write_text("v2", encoding="utf-8"),
    )
    assert installed_v2 != installed
    assert (installed / "sub" / "keep.txt").read_text(encoding="utf-8") == "keep"
    assert (installed_v2 / "keep.txt").read_text(encoding="utf-8") == "v2"

    # Symlink guard in folder_done / covered / prune
    sym_target = tmp_path / "outside"
    sym_target.mkdir()
    stale_base = cache.path("s3", ["bucket", "prunedir"])
    stale_base.mkdir(parents=True)
    (stale_base / "keep.txt").write_text("k", encoding="utf-8")
    (stale_base / "drop.txt").write_text("d", encoding="utf-8")
    (stale_base / "empty_sub").mkdir()
    (stale_base / "bad_sym").symlink_to(sym_target)
    cache.prune("s3", ["bucket", "prunedir"], {("keep.txt",)})
    assert (stale_base / "keep.txt").exists()
    assert not (stale_base / "drop.txt").exists()
    assert not (stale_base / "empty_sub").exists()
    assert not (stale_base / "bad_sym").is_symlink()
    assert sym_target.exists()
    cache.prune("s3", ["bucket", "nope"], set())

    # folder_done rejects symlinked path
    sym_done = tmp_path / "sym_done"
    sym_done.symlink_to(sym_target)
    cache._write_json(
        cache._record("done", "s3", ["bucket", "symfolder"]),
        {"store": "s3", "key": ["bucket", "symfolder"], "version": "v1", "path": str(sym_done)},
    )
    assert cache.folder_done("s3", ["bucket", "symfolder"], "v1") is None

    cache.mark_folder("s3", ["bucket", "prunedir"], "v1")
    assert cache.folder_done("s3", ["bucket", "prunedir"], "v1") == stale_base
    cache.unmark_folder("s3", ["bucket", "prunedir"])
    assert cache.folder_done("s3", ["bucket", "prunedir"], None) is None

    assert cache.get_ref("lakefs", ["repo", "main"]) is None
    cache.set_ref("lakefs", ["repo", "main"], "abc123")
    assert cache.get_ref("lakefs", ["repo", "main"]) == "abc123"

    # Rooted versioned LocalStore commit fetch uses lock-free install_folder cleanly
    local_root = tmp_path / "local-store"
    local_root.mkdir()
    local_cat = Catalog(
        {"stores": {"local": {"driver": "file", "root": str(local_root)}}},
        cache=cache,
    )
    src_a = tmp_path / "a.txt"
    src_a.write_text("committed-a", encoding="utf-8")
    local_cat.put("local:///proj/a.txt", src_a)
    committed = local_cat.commit("local:///proj", "initial commit")
    fetched = local_cat.fetch(committed)
    assert (fetched / "a.txt").read_text(encoding="utf-8") == "committed-a"
    assert not (cache.root / ".provcat" / "locks").exists()
    assert not (cache.root / ".provcat-node" / "locks").exists()


def test_node_blob_cache_moto_s3_folder_and_commit_fetch_and_logical_only_presign(tmp_path: Path) -> None:
    """Verify ObjectStore folder/commit fetches on NodeBlobCache and logical_only presigned reads."""
    boto3 = pytest.importorskip("boto3")
    moto = pytest.importorskip("moto")

    with moto.mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket="acme-bucket")
        client.put_bucket_versioning(Bucket="acme-bucket", VersioningConfiguration={"Status": "Enabled"})

        cache = NodeBlobCache(tmp_path / "s3-node-cache")
        cfg = {
            "stores": {"s3": {"driver": "s3", "region": "us-east-1"}},
            "schemes": {
                "data": {
                    "parts": ["org", "domain"],
                    "rest": "path",
                    "target": "s3://acme-bucket/{org}/{domain}/{path}",
                    "pass_selector": True,
                }
            },
        }
        cat = Catalog(cfg, cache=cache)
        f1 = tmp_path / "f1.txt"
        f2 = tmp_path / "f2.txt"
        f1.write_text("file-one", encoding="utf-8")
        f2.write_text("file-two", encoding="utf-8")
        cat.put("s3://acme-bucket/acme/finance/pack/f1.txt", f1)
        cat.put("s3://acme-bucket/acme/finance/pack/sub/f2.txt", f2)

        # Unpinned folder fetch on ObjectStore uses lock-free install_folder
        folder_path = cat.fetch("s3://acme-bucket/acme/finance/pack")
        assert (folder_path / "f1.txt").read_text(encoding="utf-8") == "file-one"
        assert (folder_path / "sub" / "f2.txt").read_text(encoding="utf-8") == "file-two"

        # Committed folder fetch on ObjectStore uses lock-free install_folder
        committed_folder = cat.commit("s3://acme-bucket/acme/finance/pack", "commit pack")
        commit_path = cat.fetch(committed_folder)
        assert (commit_path / "sub" / "f2.txt").read_text(encoding="utf-8") == "file-two"

        # Catalog.issue_presigned_read_for_snapshot works under provcat.logical_only hook
        gated_cat = Catalog(cfg, cache=cache, hooks={"fetch": [hooks.logical_only]})
        snap = gated_cat.snapshot("data://acme/finance/pack/f1.txt")
        url = gated_cat.issue_presigned_read_for_snapshot(snap, expires_seconds=120)
        assert "Signature=" in url

        folder_snap = gated_cat.snapshot("data://acme/finance/pack")
        child_url = gated_cat.issue_presigned_read_for_snapshot(folder_snap, rel_path="sub/f2.txt", expires_seconds=120)
        assert "Signature=" in child_url

        # Spoofed snapshot pinned URI pointing at another bucket or key is rejected
        spoofed_bucket = Snapshot(
            uri=parse("data://acme/finance/pack/f1.txt"),
            pinned=parse("s3://evil-bucket/acme/finance/pack/f1.txt?at=version:1"),
            path=snap.path,
            digest=snap.digest,
            kind="file",
        )
        with pytest.raises(StoreError, match="does not match resolved"):
            gated_cat.issue_presigned_read_for_snapshot(spoofed_bucket)

        # Spoofed snapshot pinned URI pointing at another tenant prefix on non-refs_in_path S3 store is rejected
        spoofed_tenant = Snapshot(
            uri=parse("data://acme/finance/pack/f1.txt"),
            pinned=parse("s3://acme-bucket/other-tenant/finance/pack/f1.txt?at=version:1"),
            path=snap.path,
            digest=snap.digest,
            kind="file",
        )
        with pytest.raises(StoreError, match="does not match resolved"):
            gated_cat.issue_presigned_read_for_snapshot(spoofed_tenant)

        spoofed_key = Snapshot(
            uri=parse("data://acme/finance/pack/f1.txt"),
            pinned=parse("s3://acme-bucket/other/secret.txt?at=version:1"),
            path=snap.path,
            digest=snap.digest,
            kind="file",
        )
        with pytest.raises(StoreError, match="does not match resolved"):
            gated_cat.issue_presigned_read_for_snapshot(spoofed_key)

        # Spoofed version selector against pinned stage:prod and unpinned S3 target are both rejected
        v1_id = snap.pinned.selector.value
        f1_v2 = tmp_path / "f1_v2.txt"
        f1_v2.write_text("unapproved-v2", encoding="utf-8")
        cat.put("s3://acme-bucket/acme/finance/pack/f1.txt", f1_v2)
        v2_id = cat.pin("s3://acme-bucket/acme/finance/pack/f1.txt").selector.value
        assert v2_id != v1_id

        folder_cid = committed_folder.selector.value
        staged_cfg = {
            **cfg,
            "stages": {
                "data://acme/finance/pack/f1.txt": {"prod": f"version:{v1_id}"},
                "data://acme/finance/pack": {"prod": f"commit:{folder_cid}"},
            },
        }
        staged_cat = Catalog(staged_cfg, cache=cache, hooks={"fetch": [hooks.logical_only]})
        # Folder snapshot addressed via ?at=stage:prod works for child files under logical_only
        staged_folder_snap = staged_cat.snapshot("data://acme/finance/pack?at=stage:prod")
        staged_child_url = staged_cat.issue_presigned_read_for_snapshot(
            staged_folder_snap, rel_path="sub/f2.txt", expires_seconds=120
        )
        assert "Signature=" in staged_child_url
        spoofed_version = Snapshot(
            uri=parse("data://acme/finance/pack/f1.txt?at=stage:prod"),
            pinned=parse(f"s3://acme-bucket/acme/finance/pack/f1.txt?at=version:{v2_id}"),
            path=snap.path,
            digest=snap.digest,
            kind="file",
        )
        with pytest.raises(StoreError, match="does not match resolved"):
            staged_cat.issue_presigned_read_for_snapshot(spoofed_version)

        unpinned_s3 = Snapshot(
            uri=parse("data://acme/finance/pack/f1.txt"),
            pinned=parse("s3://acme-bucket/acme/finance/pack/f1.txt"),
            path=snap.path,
            digest=snap.digest,
            kind="file",
        )
        with pytest.raises(StoreError, match="pinned version: or commit: selector"):
            gated_cat.issue_presigned_read_for_snapshot(unpinned_s3)

        # refs_in_path (lakeFS) rejects ?at= selector, arbitrary branch swaps, and mismatched commit pins
        lfs_cfg = {
            "stores": {
                "lfs": {
                    "driver": "lakefs",
                    "endpoint_url": "http://127.0.0.1:8000",
                    "api_url": "http://127.0.0.1:8000/api/v1",
                }
            },
            "schemes": {
                "lfsdata": {
                    "parts": ["repo"],
                    "rest": "path",
                    "ref": "dev",
                    "target": "lfs://{repo}/{ref}/{path}",
                }
            },
        }
        lfs_cat = Catalog(lfs_cfg, cache=cache, hooks={"fetch": [hooks.logical_only]})
        c1 = "a" * 64
        c2 = "b" * 64
        with pytest.raises(StoreError, match="must not carry a \\?at= selector"):
            lfs_cat.issue_presigned_read_for_snapshot(
                Snapshot(
                    uri=parse("lfsdata://repo/doc.txt"),
                    pinned=parse(f"lfs://repo/{c1}/doc.txt?at=branch:prod"),
                    path=snap.path,
                    digest=snap.digest,
                    kind="file",
                )
            )
        with pytest.raises(StoreError, match="must carry a pinned commit ref"):
            lfs_cat.issue_presigned_read_for_snapshot(
                Snapshot(
                    uri=parse("lfsdata://repo/doc.txt"),
                    pinned=parse("lfs://repo/prod/doc.txt"),
                    path=snap.path,
                    digest=snap.digest,
                    kind="file",
                )
            )
        with pytest.raises(StoreError, match="must carry a pinned commit ref"):
            lfs_cat.issue_presigned_read_for_snapshot(
                Snapshot(
                    uri=parse("lfsdata://repo/doc.txt"),
                    pinned=parse("lfs://repo/main/doc.txt"),
                    path=snap.path,
                    digest=snap.digest,
                    kind="file",
                )
            )
        with pytest.raises(StoreError, match="does not match resolved"):
            lfs_cat.issue_presigned_read_for_snapshot(
                Snapshot(
                    uri=parse(f"lfsdata://repo/doc.txt?at=commit:{c1}"),
                    pinned=parse(f"lfs://repo/{c2}/doc.txt"),
                    path=snap.path,
                    digest=snap.digest,
                    kind="file",
                )
            )

        # Crafted commit manifest containing '..' traversal segment is rejected under lock-free NodeBlobCache
        import json

        from provcat import UriError

        bad_manifest = {
            "format": "provcat-commit/1",
            "folder": "acme/finance/pack",
            "files": {"../../escape.txt": {"version": "v1"}},
        }
        bad_bytes = json.dumps(bad_manifest).encode("utf-8")
        bad_cid = hashlib.sha256(bad_bytes).hexdigest()
        client.put_object(Bucket="acme-bucket", Key=f".provcat/commits/{bad_cid}.json", Body=bad_bytes)
        with pytest.raises(UriError, match="bad path segment"):
            cat.fetch(f"s3://acme-bucket/acme/finance/pack?at=commit:{bad_cid}")

        # Same traversal rejection on rooted LocalStore._fetch_commit_folder under NodeBlobCache
        local_root = tmp_path / "local-traversal"
        (local_root / ".provcat" / "commits").mkdir(parents=True)
        local_manifest = {
            "format": "provcat-commit/1",
            "folder": "proj",
            "files": {"../../escape.txt": {"version": "v1"}},
        }
        local_bytes = json.dumps(local_manifest).encode("utf-8")
        local_cid = hashlib.sha256(local_bytes).hexdigest()
        (local_root / ".provcat" / "commits" / f"{local_cid}.json").write_bytes(local_bytes)
        local_cat = Catalog(
            {"stores": {"local": {"driver": "file", "root": str(local_root)}}},
            cache=cache,
        )
        with pytest.raises(UriError, match="bad path segment"):
            local_cat.fetch(f"local:///proj?at=commit:{local_cid}")


def test_node_blob_cache_snapshot_concurrent_and_materialize_from_blobs(tmp_path: Path) -> None:
    cache = NodeBlobCache(tmp_path / "node-cache")
    tree = tmp_path / "pack"
    (tree / "sub").mkdir(parents=True)
    (tree / "empty").mkdir()
    (tree / "a.txt").write_text("alpha", encoding="utf-8")
    (tree / "sub" / "b.txt").write_text("beta", encoding="utf-8")
    expected_digest = tree_digest(tree)

    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
        results = list(pool.map(lambda _: cache.snapshot(tree, "pack"), range(12)))
    assert all(digest == expected_digest for _, digest in results)
    snap_path = results[0][0]
    assert snap_path == cache.root / "trees" / "folder" / expected_digest / "pack"
    assert stat.S_IMODE(snap_path.stat().st_mode) == 0o555
    assert tree_digest(snap_path) == expected_digest

    # Corrupt existing snapshot (replace with symlink) -> snapshot repairs it cleanly
    snap_path.chmod(0o755)
    for child in sorted(snap_path.rglob("*")):
        child.chmod(0o755 if child.is_dir() else 0o644)
    for child in sorted(snap_path.rglob("*"), reverse=True):
        child.rmdir() if child.is_dir() else child.unlink()
    snap_path.rmdir()
    snap_path.symlink_to(tree)
    repaired_path, repaired_digest = cache.snapshot(tree, "pack")
    assert not repaired_path.is_symlink()
    assert stat.S_IMODE(repaired_path.stat().st_mode) == 0o555
    assert repaired_digest == expected_digest

    # materialize_from_blobs builds an identical verified folder snapshot from blobs alone
    cache2 = NodeBlobCache(tmp_path / "node-cache-2")
    _, sha_a = cache2.put_blob_bytes(b"alpha")
    _, sha_b = cache2.put_blob_bytes(b"beta")
    mat_dir = cache2.materialize_from_blobs(
        "pack",
        "folder",
        expected_digest,
        files=[("a.txt", sha_a), ("sub/b.txt", sha_b)],
        empty_dirs=["empty"],
    )
    assert tree_digest(mat_dir) == expected_digest
    assert (mat_dir / "empty").is_dir()
    # Fast hit also re-enforces 0o555 if permissions were loosened
    mat_dir.chmod(0o755)
    assert (
        cache2.materialize_from_blobs(
            "pack",
            "folder",
            expected_digest,
            files=[("a.txt", sha_a), ("sub/b.txt", sha_b)],
            empty_dirs=["empty"],
        )
        == mat_dir
    )
    assert stat.S_IMODE(mat_dir.stat().st_mode) == 0o555

    mat_file = cache2.materialize_from_blobs("a.txt", "file", sha_a, files=[("", sha_a)])
    assert mat_file.read_bytes() == b"alpha"
    assert_distinct_inodes(cache2.blob_path(sha_a), mat_file)

    with pytest.raises(StoreError, match="unsupported snapshot kind"):
        cache2.materialize_from_blobs("x", "pipe", sha_a, files=[("", sha_a)])
    with pytest.raises(StoreError, match="invalid expected digest"):
        cache2.materialize_from_blobs("x", "file", "bad", files=[("", sha_a)])
    with pytest.raises(StoreError, match="requires exactly one blob"):
        cache2.materialize_from_blobs("x", "file", sha_a, files=[])
    missing_sha = hashlib.sha256(b"missing").hexdigest()
    with pytest.raises(StoreError, match="missing or corrupt blob"):
        cache2.materialize_from_blobs("x", "file", missing_sha, files=[("", missing_sha)])
    with pytest.raises(StoreError, match="missing or corrupt blob"):
        cache2.materialize_from_blobs("x", "folder", expected_digest, files=[("a.txt", missing_sha)])
    with pytest.raises(StoreError, match="!= expected"):
        cache2.materialize_from_blobs("x", "file", sha_b, files=[("", sha_a)])


def test_node_blob_cache_error_and_race_branches(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    cache = NodeBlobCache(tmp_path / "node-cache")

    with pytest.raises(StoreError, match="cannot write"):
        cache._write_atomic(cache.root / "x", lambda _p: (_ for _ in ()).throw(OSError("disk full")))

    # _move_aside tolerates FileNotFoundError (peer already removed) and falls back on other OSError
    cache._move_aside(tmp_path / "vanished")
    doomed = tmp_path / "doomed.txt"
    doomed.write_text("bye", encoding="utf-8")
    monkeypatch.setattr(nc_mod.os, "replace", lambda _a, _b: (_ for _ in ()).throw(OSError("cross-dev")))
    cache._move_aside(doomed)
    assert not doomed.exists()
    monkeypatch.undo()

    # get_blob returns None when _sha256 raises OSError
    _, sha = cache.put_blob_bytes(b"hello")
    monkeypatch.setattr(nc_mod, "_sha256", lambda _p: (_ for _ in ()).throw(OSError("io err")))
    assert cache.get_blob(sha) is None
    monkeypatch.undo()

    # _install_blob wraps OSError in StoreError
    monkeypatch.setattr(nc_mod.os, "replace", lambda _a, _b: (_ for _ in ()).throw(OSError("boom")))
    with pytest.raises(StoreError, match="cannot install blob"):
        cache.put_blob_bytes(b"new-blob-err")
    monkeypatch.undo()

    # get() returns None on OSError during stat or concurrent meta rewrite
    cache.put("s3", ["b", "k"], lambda t: (t.write_text("hi", encoding="utf-8"), "v1")[1])
    orig_read_json = cache._read_json
    calls = {"n": 0}

    def _changed_meta(path: Path):
        calls["n"] += 1
        data = orig_read_json(path)
        if calls["n"] == 2 and data is not None:
            return {**data, "version": "v2"}
        return data

    monkeypatch.setattr(cache, "_read_json", _changed_meta)
    assert cache.get("s3", ["b", "k"], "v1") is None
    monkeypatch.undo()

    monkeypatch.setattr(cache, "get_blob", lambda _sha: tmp_path / "vanished-blob")
    assert cache.get("s3", ["b", "k"], "v1") is None
    monkeypatch.undo()

    # install_folder replaces dangling symlink at version_dir and handles ENOTEMPTY peer race + OSError
    ver_dir = cache._version_folder_path("s3", ["b", "dangling"], "v1")
    ver_dir.parent.mkdir(parents=True, exist_ok=True)
    ver_dir.symlink_to(tmp_path / "nowhere")
    res = cache.install_folder(
        "s3", ["b", "dangling"], "v1", lambda d: (d / "ok.txt").write_text("1", encoding="utf-8")
    )
    assert res == ver_dir and not res.is_symlink()

    race_dir = cache._version_folder_path("s3", ["b", "race2"], "v1")
    orig_rename = nc_mod.os.rename

    def _rename_enotempty(src: Path, dst: Path) -> None:
        if dst == race_dir:
            race_dir.mkdir(parents=True, exist_ok=True)
            raise OSError(errno.ENOTEMPTY, "not empty")
        orig_rename(src, dst)

    monkeypatch.setattr(nc_mod.os, "rename", _rename_enotempty)
    assert (
        cache.install_folder("s3", ["b", "race2"], "v1", lambda d: (d / "a").write_text("1", encoding="utf-8"))
        == race_dir
    )
    monkeypatch.undo()

    monkeypatch.setattr(nc_mod.os, "rename", lambda _a, _b: (_ for _ in ()).throw(OSError(errno.EACCES, "perm")))
    with pytest.raises(StoreError, match="cannot write"):
        cache.install_folder("s3", ["b", "fail"], "v1", lambda d: (d / "a").write_text("1", encoding="utf-8"))
    monkeypatch.undo()

    # Deterministic EEXIST race in _install_tree ensures 0o555 enforcement and clean return
    race_snap_dir = tmp_path / "race_snap_tree"
    race_snap_dir.mkdir()
    (race_snap_dir / "x.txt").write_text("race-snap", encoding="utf-8")
    race_digest = tree_digest(race_snap_dir)
    race_dest = cache.root / "trees" / "folder" / race_digest / "race_snap_tree"
    orig_rename_snap = nc_mod.os.rename

    def _rename_eexist_snap(src: Path, dst: Path) -> None:
        if dst == race_dest:
            orig_rename_snap(src, dst)
            raise OSError(errno.EEXIST, "exists")
        orig_rename_snap(src, dst)

    monkeypatch.setattr(nc_mod.os, "rename", _rename_eexist_snap)
    got_path, got_digest = cache.snapshot(race_snap_dir, "race_snap_tree")
    assert got_path == race_dest
    assert got_digest == race_digest
    assert stat.S_IMODE(race_dest.stat().st_mode) == 0o555
    monkeypatch.undo()

    # snapshot / materialize_from_blobs / _install_tree OSError wrapping
    monkeypatch.setattr(nc_mod.os, "rename", lambda _a, _b: (_ for _ in ()).throw(OSError(errno.EACCES, "denied")))
    src_f = tmp_path / "f.txt"
    src_f.write_text("snap", encoding="utf-8")
    with pytest.raises(StoreError, match="cannot write a snapshot"):
        cache.snapshot(src_f, "f.txt")
    _, snap_sha = cache.put_blob_bytes(b"snap2")
    with pytest.raises(StoreError, match="cannot materialize snapshot"):
        cache.materialize_from_blobs("f2.txt", "file", snap_sha, files=[("", snap_sha)])
    monkeypatch.undo()

    # runumkyy: install_folder lstat race handling (existing dir, file/symlink moved aside, EEXIST non-dir/vanished)
    dest_file = cache._version_folder_path("s3", ["b", "file-at-dest"], "v1")
    dest_file.parent.mkdir(parents=True, exist_ok=True)
    dest_file.write_text("bogus-file", encoding="utf-8")
    installed_f = cache.install_folder(
        "s3", ["b", "file-at-dest"], "v1", lambda d: (d / "ok.txt").write_text("ok", encoding="utf-8")
    )
    assert installed_f == dest_file and (installed_f / "ok.txt").read_text(encoding="utf-8") == "ok"

    # ENOTEMPTY where dest disappeared before lstat re-raises StoreError
    monkeypatch.setattr(nc_mod.os, "rename", lambda _a, _b: (_ for _ in ()).throw(OSError(errno.ENOTEMPTY, "gone")))
    with pytest.raises(StoreError, match="cannot write"):
        cache.install_folder("s3", ["b", "vanished"], "v1", lambda d: (d / "a").write_text("1", encoding="utf-8"))
    monkeypatch.undo()

    # ENOTEMPTY where dest became a regular file (not dir) re-raises StoreError
    non_dir_dest = cache._version_folder_path("s3", ["b", "nondir-race"], "v1")

    def _rename_turns_into_file(_src: Path, dst: Path) -> None:
        if dst == non_dir_dest:
            dst.write_text("not-a-dir", encoding="utf-8")
            raise OSError(errno.EEXIST, "file exists")
        os.rename(_src, dst)

    monkeypatch.setattr(nc_mod.os, "rename", _rename_turns_into_file)
    with pytest.raises(StoreError, match="cannot write"):
        cache.install_folder("s3", ["b", "nondir-race"], "v1", lambda d: (d / "a").write_text("1", encoding="utf-8"))
    monkeypatch.undo()

    # Stress concurrent install_folder across multiple versions to ensure zero TOCTOU failures
    import concurrent.futures

    for round_idx in range(5):
        ver = f"stress-v{round_idx}"
        with concurrent.futures.ThreadPoolExecutor(max_workers=12) as pool:
            futs = [
                pool.submit(
                    cache.install_folder,
                    "s3",
                    ["b", "stress"],
                    ver,
                    lambda d: (d / "ok.txt").write_text("steady", encoding="utf-8"),
                )
                for _ in range(20)
            ]
            paths = [f.result() for f in futs]
        assert len(set(paths)) == 1
        assert (paths[0] / "ok.txt").read_text(encoding="utf-8") == "steady"

    # Non-dir symlink at dest is cleaned via os.unlink (including FileNotFoundError race)
    sym_dest = cache._version_folder_path("s3", ["b", "sym-at-dest"], "v1")
    sym_dest.parent.mkdir(parents=True, exist_ok=True)
    sym_dest.symlink_to(tmp_path)
    installed_sym = cache.install_folder(
        "s3", ["b", "sym-at-dest"], "v1", lambda d: (d / "ok.txt").write_text("sym-ok", encoding="utf-8")
    )
    assert installed_sym == sym_dest and not installed_sym.is_symlink()
    assert (installed_sym / "ok.txt").read_text(encoding="utf-8") == "sym-ok"

    vanish_unlink_dest = cache._version_folder_path("s3", ["b", "vanish-unlink"], "v1")
    vanish_unlink_dest.parent.mkdir(parents=True, exist_ok=True)
    vanish_unlink_dest.write_text("stale", encoding="utf-8")
    real_unlink = os.unlink

    def _vanishing_unlink(p: Path) -> None:
        real_unlink(p)
        raise FileNotFoundError("already removed")

    monkeypatch.setattr(nc_mod.os, "unlink", _vanishing_unlink)
    installed_vu = cache.install_folder(
        "s3", ["b", "vanish-unlink"], "v1", lambda d: (d / "ok.txt").write_text("vu", encoding="utf-8")
    )
    assert (installed_vu / "ok.txt").read_text(encoding="utf-8") == "vu"


def test_provc_cli_node_cache_and_mutual_exclusion(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """Verify provc --node-cache fetches through NodeBlobCache and rejects --cache + --node-cache."""
    from provcat.cli import main as provc_main

    store_root = tmp_path / "store"
    store_root.mkdir()
    src = tmp_path / "sample.txt"
    src.write_text("hello-node-cache", encoding="utf-8")
    cfg = tmp_path / "provcat.yaml"
    cfg.write_text(
        f"stores:\n  local:\n    driver: file\n    root: {store_root}\n",
        encoding="utf-8",
    )
    node_cache_dir = tmp_path / "node-cache"
    assert (
        provc_main(["--config", str(cfg), "--node-cache", str(node_cache_dir), "put", "local:///doc.txt", str(src)])
        == 0
    )
    capsys.readouterr()
    assert provc_main(["--config", str(cfg), "--node-cache", str(node_cache_dir), "cat", "local:///doc.txt"]) == 0
    assert capsys.readouterr().out == "hello-node-cache"
    assert provc_main(["--config", str(cfg), "--node-cache", str(node_cache_dir), "fetch", "local:///doc.txt"]) == 0
    fetched_path = Path(capsys.readouterr().out.strip())
    assert fetched_path.read_text(encoding="utf-8") == "hello-node-cache"
    # Legacy --cache path still works when --node-cache is omitted
    assert provc_main(["--config", str(cfg), "--cache", str(tmp_path / "legacy-c"), "cat", "local:///doc.txt"]) == 0
    assert capsys.readouterr().out == "hello-node-cache"

    # --cache and --node-cache are mutually exclusive
    rc_conflict = provc_main(
        [
            "--config",
            str(cfg),
            "--cache",
            str(tmp_path / "c1"),
            "--node-cache",
            str(node_cache_dir),
            "resolve",
            "local:///doc.txt",
        ]
    )
    assert rc_conflict == 1
    assert "cannot combine --cache and --node-cache" in capsys.readouterr().err
