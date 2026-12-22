"""Unit tests for PR 5 provcat hardening and cleanup fixes."""

from __future__ import annotations

import json
import multiprocessing
import os
import stat
import subprocess
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
from typing import Any

import pytest
import yaml

from provcat import (
    Catalog,
    ConfigError,
    NodeBlobCache,
    OfflineMiss,
    ResolveError,
    Snapshot,
    StoreError,
    Uri,
    UriError,
    YamlConfig,
    parse,
    project_writable,
)
from provcat.cache import _bytes_of, _clone, _freeze, _thaw, _thaw_file_mode, tree_digest
from provcat.cli import main as provc_main
from provcat.config import View
from provcat.stores import make_store
from provcat.stores.azure import AzureStore
from provcat.stores.gcs import GcsStore
from provcat.stores.lakefs import LakefsStore
from provcat.stores.s3 import S3Store


def _mp_worker_install(args: tuple[str, str, int]) -> tuple[str, str]:
    """Subprocess worker for multi-process NodeBlobCache concurrency test."""
    cache_root, payload_text, idx = args
    cache = NodeBlobCache(Path(cache_root))
    src_file = Path(cache_root) / f"src-{idx}.txt"
    src_file.parent.mkdir(parents=True, exist_ok=True)
    src_file.write_text(payload_text, encoding="utf-8")
    blob_path, digest = cache.put_blob(src_file)

    def _fill(tmp_dir: Path) -> None:
        (tmp_dir / "data.txt").write_text(payload_text, encoding="utf-8")

    folder = cache.install_folder("s", ["shared", f"item-{idx % 2}"], "v1", _fill)
    return str(blob_path), f"{digest}:{folder.is_dir()}"


def test_node_cache_validation_move_aside_and_collisions(tmp_path: Path) -> None:
    """Verify blob_path type guard, frozen _move_aside, folder_done containment, and path collisions."""
    cache = NodeBlobCache(tmp_path / "node-cache")

    with pytest.raises(StoreError, match="invalid SHA-256"):
        cache.blob_path(12345)  # type: ignore[arg-type]

    # Frozen directory is moved aside cleanly.
    frozen_dir = tmp_path / "frozen"
    frozen_dir.mkdir()
    (frozen_dir / "x.txt").write_text("hi", encoding="utf-8")
    _freeze(frozen_dir)
    cache._move_aside(frozen_dir)
    assert not frozen_dir.exists()

    # folder_done rejects tampered done markers pointing outside allowed roots.
    done_path = cache._record("done", "s", ["k"])
    cache._write_json(done_path, {"store": "s", "key": ["k"], "version": "v1", "path": str(cache.root)})
    assert cache.folder_done("s", ["k"], "v1") is None

    # materialize_from_blobs rejects invalid paths, duplicates, and file-vs-folder prefix collisions.
    src_blob = tmp_path / "hello.txt"
    src_blob.write_bytes(b"hello")
    _, sha = cache.put_blob(src_blob)
    valid_digest = "a" * 64
    with pytest.raises(StoreError, match="invalid relative directory"):
        cache.materialize_from_blobs("snap", "folder", valid_digest, [], empty_dirs=["/abs"])
    with pytest.raises(StoreError, match="invalid relative file"):
        cache.materialize_from_blobs("snap", "folder", valid_digest, [("", sha)])
    with pytest.raises(StoreError, match="duplicate file path"):
        cache.materialize_from_blobs("snap", "folder", valid_digest, [("a.txt", sha), ("a.txt", sha)])
    with pytest.raises(StoreError, match="path collision"):
        cache.materialize_from_blobs("snap", "folder", valid_digest, [("a", sha), ("a/b", sha)])
    with pytest.raises(StoreError, match="path collision"):
        cache.materialize_from_blobs("snap", "folder", valid_digest, [("a/b", sha), ("a", sha)])
    with pytest.raises(StoreError, match="path collision"):
        cache.materialize_from_blobs("snap", "folder", valid_digest, [("a", sha)], empty_dirs=["a"])


def test_node_cache_multiprocess_concurrency(tmp_path: Path) -> None:
    """Concurrent processes install shared blobs and versioned folders without errors or corruption."""
    cache_root = tmp_path / "mp-cache"
    tasks = [(str(cache_root), f"payload-{i % 2}", i) for i in range(6)]
    with ProcessPoolExecutor(max_workers=3, mp_context=multiprocessing.get_context("spawn")) as pool:
        results = list(pool.map(_mp_worker_install, tasks))
    assert len(results) == 6
    assert all(r[1].endswith(":True") for r in results)


def test_cache_bytes_of_clone_and_thaw_preserves_exec(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Cover _bytes_of non-dict guard, _clone -- separator + failure cleanup, and _thaw +x preservation."""
    assert _bytes_of({"version": "v1", "file": "corrupt"}) == ("v1", None, None)

    # Filename starting with '-' clones safely with '--'.
    src_dash = tmp_path / "-leading-dash.txt"
    src_dash.write_text("dash", encoding="utf-8")
    dst_dash = tmp_path / "out-dash.txt"
    _clone(src_dash, dst_dash)
    assert dst_dash.read_text(encoding="utf-8") == "dash"

    # Failed cp cleans up frozen partial destination and falls back cleanly.
    src_dir = tmp_path / "src_dir"
    src_dir.mkdir()
    (src_dir / "f.txt").write_text("ok", encoding="utf-8")
    dst_dir = tmp_path / "dst_dir"

    def _fail_cp(cmd: list[str], **_kw: Any) -> subprocess.CompletedProcess[bytes]:
        assert "--" in cmd
        dst_dir.mkdir(exist_ok=True)
        (dst_dir / "partial.txt").write_text("bad", encoding="utf-8")
        _freeze(dst_dir)
        return subprocess.CompletedProcess(cmd, 1, b"", b"boom")

    monkeypatch.setattr(subprocess, "run", _fail_cp)
    _clone(src_dir, dst_dir)
    assert (dst_dir / "f.txt").read_text(encoding="utf-8") == "ok"

    # _thaw and project_writable preserve existing +x bits on regular files.
    script_dir = tmp_path / "bin_src"
    script_dir.mkdir()
    exe = script_dir / "run.sh"
    exe.write_text("#!/bin/sh\necho hi\n", encoding="utf-8")
    exe.chmod(0o555)
    plain = script_dir / "note.txt"
    plain.write_text("plain", encoding="utf-8")
    plain.chmod(0o444)
    projected = tmp_path / "bin_proj"
    monkeypatch.undo()
    project_writable(script_dir, projected)
    assert stat.S_IMODE(os.lstat(projected / "run.sh").st_mode) & 0o111 == 0o111
    assert stat.S_IMODE(os.lstat(projected / "note.txt").st_mode) == 0o644

    # Single executable file _thaw preserves +x and makes it writable; missing path falls back to 0o644.
    single_exe = tmp_path / "tool.sh"
    single_exe.write_text("#!/bin/sh\n", encoding="utf-8")
    single_exe.chmod(0o555)
    _thaw(single_exe)
    assert stat.S_IMODE(os.lstat(single_exe).st_mode) == 0o755
    assert _thaw_file_mode(tmp_path / "does-not-exist") == 0o644


def test_catalog_presigned_hook_args_and_file_rel_path(tmp_path: Path) -> None:
    """issue_presigned_read forwards presigned/expires_seconds in hook args; file snapshot rejects rel_path."""
    seen: list[dict[str, Any]] = []

    def _rec_hook(_ctx: Any, req: Any, nxt: Any) -> Any:
        seen.append(dict(req.args))
        return nxt(req)

    root = tmp_path / "store"
    root.mkdir()
    (root / "a.txt").write_text("hello", encoding="utf-8")
    cat = Catalog(
        {"stores": {"loc": {"driver": "file", "root": str(root)}}},
        cache_root=tmp_path / "cache",
        hooks={"fetch": [_rec_hook]},
    )
    with pytest.raises(StoreError, match="does not support presigned read"):
        cat.issue_presigned_read("loc:///a.txt", expires_seconds=120)
    assert seen and seen[-1] == {"presigned": True, "expires_seconds": 120}

    snap = Snapshot(
        uri=parse("loc:///a.txt"),
        pinned=parse("loc:///a.txt"),
        path=root / "a.txt",
        kind="file",
        digest=tree_digest(root / "a.txt"),
    )
    with pytest.raises(StoreError, match="not allowed for file snapshot"):
        cat.issue_presigned_read_for_snapshot(snap, rel_path="sub.txt")


def test_yaml_config_save_symlink_and_view_and_cli_stage_set(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """YamlConfig.save rejects symlink config, accepts View, and provc config set supports --stage."""
    real_cfg = tmp_path / "real.yaml"
    real_cfg.write_text("stores: {}\n", encoding="utf-8")
    link_cfg = tmp_path / "link.yaml"
    link_cfg.symlink_to(real_cfg)
    with pytest.raises(ConfigError, match="symbolic link"):
        YamlConfig(link_cfg, writable=True).save({"stores": {}})

    yc = YamlConfig(real_cfg, writable=True)
    yc.save(
        View(
            {
                "stores": {},
                "schemes": {
                    "data": {
                        "parts": ["org", "domain", "env", "name"],
                        "tenant": "org",
                        "target": "s-acme:///{org}/{domain}/{env}/{name}",
                    }
                },
                "stages": {"data://acme/d/e/x": {"dev": "branch:main"}},
                "tenants": {
                    "acme": View(
                        {
                            "stores": {
                                "s-acme": {"driver": "file"},
                            },
                            "entries": {"data://acme/d/e/y": {"target": "s-acme://acme/y"}},
                        },
                        "acme",
                    )
                },
            },
            None,
        )
    )
    saved_nested = yaml.safe_load(real_cfg.read_text(encoding="utf-8"))
    assert "stages" in saved_nested and "s-acme" in saved_nested["tenants"]["acme"]["stores"]

    # Also verify lists containing nested View/plain values dump cleanly.
    yc.save(
        {
            "stores": {"s1": {"driver": "file"}},
            "schemes": {
                "data": {"parts": ["org", "domain"], "target": "s1:///{org}/{domain}"},
            },
            "stages": {"data://acme/d/e/x": {"dev": "branch:main"}},
        }
    )

    # provc config set stage --stage updates one stage without clobbering sibling stages.
    rc = provc_main(
        [
            "--config",
            str(real_cfg),
            "config",
            "set",
            "stage",
            "data://acme/d/e/x",
            "commit:abc1234",
            "--stage",
            "prod",
        ]
    )
    assert rc == 0
    out = json.loads(capsys.readouterr().out)
    assert out["stage"] == "prod"
    saved = yaml.safe_load(real_cfg.read_text(encoding="utf-8"))
    assert saved["stages"]["data://acme/d/e/x"] == {"dev": "branch:main", "prod": "commit:abc1234"}

    # --stage is rejected for non-stage kind and blank values.
    assert provc_main(["--config", str(real_cfg), "config", "set", "store", "s1", "{}", "--stage", "prod"]) == 1
    capsys.readouterr()
    assert (
        provc_main(["--config", str(real_cfg), "config", "set", "stage", "data://acme/d/e/x", "   ", "--stage", "p"])
        == 1
    )
    capsys.readouterr()

    # Non-mapping existing stages.<key> raises ConfigError cleanly.
    bad_stage_cfg = tmp_path / "bad_stage.yaml"
    bad_stage_cfg.write_text("stores: {}\nstages:\n  data://acme/d/e/x: not-a-map\n", encoding="utf-8")
    assert (
        provc_main(
            [
                "--config",
                str(bad_stage_cfg),
                "config",
                "set",
                "stage",
                "data://acme/d/e/x",
                "commit:abc",
                "--stage",
                "p",
            ]
        )
        == 1
    )
    capsys.readouterr()


def test_fs_nested_transaction_and_non_recursive_folder_get(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """CatalogFileSystem rejects nested transactions and skips fetch on non-recursive folder get."""
    root = tmp_path / "store"
    (root / "folder").mkdir(parents=True)
    (root / "folder" / "f.txt").write_text("hi", encoding="utf-8")
    cat = Catalog({"stores": {"loc": {"driver": "file", "root": str(root)}}}, cache_root=tmp_path / "cache")
    fs = cat.fs(register=False)

    with fs.transaction(commit_folder="loc:///folder", message="m1"), pytest.raises(UriError, match="nested"):
        fs.transaction(commit_folder="loc:///folder", message="m2")
    with fs.transaction, pytest.raises(UriError, match="nested"):
        with fs.transaction:
            pass
    with fs.transaction(), pytest.raises(UriError, match="nested"):
        with fs.transaction:
            pass
    with fs.transaction, pytest.raises(UriError, match="nested"):
        fs.start_transaction()

    # Top-level start_transaction succeeds, rejects nesting, and ends cleanly.
    txn = fs.start_transaction()
    assert txn is fs.transaction
    with pytest.raises(UriError, match="nested"):
        fs.start_transaction()
    fs.end_transaction()
    assert fs._intrans is False

    # Context-managed with fs.start_transaction(): commits cleanly, rejects nesting, and does not wedge _intrans.
    staged_src = tmp_path / "staged.txt"
    staged_src.write_text("ctx-txn", encoding="utf-8")
    with fs.start_transaction() as ctx_txn:
        fs.put_file(str(staged_src), "loc:///ctx_txn.txt")
        with pytest.raises(UriError, match="nested"):
            with fs.transaction:
                pass
        with pytest.raises(UriError, match="nested"):
            fs.start_transaction()
    assert fs._intrans is False
    assert (root / "ctx_txn.txt").read_text(encoding="utf-8") == "ctx-txn"
    # Re-entering a completed transaction is refused cleanly.
    with pytest.raises(UriError, match="nested"):
        with ctx_txn:
            pass
    # Subsequent non-transactional write still goes straight to the store.
    plain_src = tmp_path / "plain.txt"
    plain_src.write_text("after-txn", encoding="utf-8")
    fs.put_file(str(plain_src), "loc:///after_txn.txt")
    assert (root / "after_txn.txt").read_text(encoding="utf-8") == "after-txn"

    fetch_called = False
    orig_fetch = cat.fetch

    def _guard_fetch(u: Any) -> Path:
        nonlocal fetch_called
        fetch_called = True
        return orig_fetch(u)

    monkeypatch.setattr(cat, "fetch", _guard_fetch)
    fs.get("loc:///folder", tmp_path / "dest", recursive=False)
    assert fetch_called is False

    # Offline fs.get(recursive=False) must skip stat() so cached files work on remote stores.
    (root / "solo.txt").write_text("cached-body", encoding="utf-8")
    cat.fetch("loc:///solo.txt")
    off_cat = Catalog(
        {"stores": {"loc": {"driver": "file", "root": str(root)}}},
        cache_root=tmp_path / "cache",
        offline=True,
    )

    def _fail_offline_stat(u: Any) -> Any:
        raise OfflineMiss(f"{u}: offline, and only fetch can use the cache")

    monkeypatch.setattr(off_cat, "stat", _fail_offline_stat)
    off_out = tmp_path / "offline_solo.txt"
    off_cat.fs(register=False).get("loc:///solo.txt", off_out, recursive=False)
    assert off_out.read_text(encoding="utf-8") == "cached-body"


def test_store_credential_provider_validation_s3_whitespace_and_lakefs_pinned_presign(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Cover callable credential_provider guard, S3 whitespace key rejection, and lakeFS pinned commit presign."""
    with pytest.raises(ConfigError, match="credential_provider must be callable"):
        make_store("s3", {"driver": "s3"}, credential_provider="nope")  # type: ignore[arg-type]

    s3_blank = S3Store(
        "s3", {}, credential_provider=lambda _n: {"AWS_ACCESS_KEY_ID": "   ", "AWS_SECRET_ACCESS_KEY": "k"}
    )
    with pytest.raises(StoreError, match="credential_provider returned no S3 credentials"):
        s3_blank._session()

    lake = LakefsStore("lfs", {"api_url": "http://127.0.0.1:8000", "endpoint_url": "http://127.0.0.1:8000"})
    pin_called = False

    def _fail_pin(*_a: Any, **_k: Any) -> Uri:
        nonlocal pin_called
        pin_called = True
        raise AssertionError("pin() should not be called for a 64-hex commit URI")

    monkeypatch.setattr(lake, "pin", _fail_pin)
    monkeypatch.setattr(lake, "_head", lambda *_a, **_k: None)
    monkeypatch.setattr(lake, "_call", lambda *_a, **_k: "https://presigned.example/obj")
    commit_id = "a" * 64
    url = lake.issue_presigned_read(parse(f"lfs://repo/{commit_id}/file.csv"), NodeBlobCache(tmp_path / "c"))
    assert url == "https://presigned.example/obj"
    assert pin_called is False

    # GCS lazy _client initialization under self._lock via _call() and Azure _service() lock cache.
    gcs = GcsStore("gs", {"anonymous": True})
    fake_gcs_client = object()
    monkeypatch.setattr(gcs, "_make_client", lambda: fake_gcs_client)
    assert gcs._call(parse("gs://bucket/k"), lambda c: c) is fake_gcs_client
    assert gcs._call(parse("gs://bucket/k"), lambda c: c) is fake_gcs_client

    az = AzureStore("az", {})
    fake_az_client = object()
    monkeypatch.setattr(az, "_service_unlocked", lambda _acct: fake_az_client)
    assert az._service("acct1") is fake_az_client
    assert az._service("acct1") is fake_az_client

    # provcat.example.yaml forbids trailing hyphen on data+table domain.
    ex_cfg = Path(__file__).parents[2] / "config" / "provcat.example.yaml"
    ex_cat = Catalog.open(str(ex_cfg), cache_root=tmp_path / "ex-cache")
    with pytest.raises(ResolveError, match="domain"):
        ex_cat.resolve("data+table://acme/sales-/dev/fam/tbl")


def test_pr5_followups_cache_s3_presign_txn_and_cli(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Cover PR 5 follow-up minors across node_cache, cache, s3, catalog presign, fs transactions, and provc CLI."""
    from provcat.cache import LocalCache
    from provcat.cli import main as provc_main
    from provcat.hooks import Hooks
    from provcat.node_cache import NODE_META

    # 1. NodeBlobCache non-dict meta["file"], folder_done root rejection, non-str expected_digest
    nc = NodeBlobCache(tmp_path / "nc")
    rec_meta = nc._record("meta", "s", ["a.txt"])
    nc._write_json(rec_meta, {"store": "s", "key": ["a.txt"], "version": "v1", "file": "corrupt"})
    assert nc.get("s", ["a.txt"], "v1") is None

    store_root = nc.root / "store"
    store_root.mkdir(parents=True, exist_ok=True)
    folders_root = nc.root / NODE_META / "folders"
    folders_root.mkdir(parents=True, exist_ok=True)
    for bad_root in (store_root, folders_root):
        nc._write_json(
            nc._record("done", "s", ["dir"]), {"store": "s", "key": ["dir"], "version": "v1", "path": str(bad_root)}
        )
        assert nc.folder_done("s", ["dir"], "v1") is None

    with pytest.raises(StoreError, match="invalid expected digest"):
        nc.materialize_from_blobs("snap", "file", 123, [])  # type: ignore[arg-type]

    # 2. LocalCache._unchanged guards non-dict meta["file"]
    lc = LocalCache(tmp_path / "lc")
    probe = tmp_path / "probe.txt"
    probe.write_text("hi", encoding="utf-8")
    assert lc._unchanged(probe, "s", ["a.txt"], {"version": "v1", "file": ["not-a-dict"]}) is False

    # 3. S3Store strips whitespace-only region before fallback in _make_client and _session
    seen_regions: list[str] = []

    class _FakeSession:
        region_name = "eu-west-1"

        def client(self, _svc: str, **kw: Any) -> Any:
            seen_regions.append(kw["region_name"])
            return object()

    s3_ws = S3Store("s3", {"region": "   "})
    monkeypatch.setattr(s3_ws, "_session", lambda: _FakeSession())
    s3_ws._make_client()
    assert seen_regions == ["eu-west-1"]

    s3_cred = S3Store(
        "s3",
        {"region": "   "},
        credential_provider=lambda _n: {
            "AWS_ACCESS_KEY_ID": "ak",
            "AWS_SECRET_ACCESS_KEY": "sk",
            "AWS_DEFAULT_REGION": "ap-south-1",
        },
    )
    sess = s3_cred._session()
    assert sess.region_name == "ap-south-1"

    # 4. Catalog.issue_presigned_read_for_snapshot forwards presigned=True, expires_seconds in fetch hook args
    data_root = tmp_path / "presign_root"
    data_root.mkdir()
    (data_root / "f.txt").write_text("hello", encoding="utf-8")
    seen_fetch_args: list[dict[str, Any]] = []

    def _capture_fetch(ctx: Any, req: Any, nxt: Any) -> Any:
        seen_fetch_args.append(dict(req.args))
        return nxt(req)

    hooks = Hooks({"fetch": [_capture_fetch]})
    cat_p = Catalog(
        {"stores": {"loc": {"driver": "file", "root": str(data_root)}}},
        cache_root=tmp_path / "pcache",
        hooks=hooks,
    )
    from dataclasses import replace

    snap = replace(cat_p.snapshot("loc:///f.txt"), pinned=parse("loc:///f.txt?at=version:v1"))
    monkeypatch.setattr(
        cat_p.stores["loc"],
        "issue_presigned_read",
        lambda *_a, **_k: "https://example.test/signed",
    )
    assert cat_p.issue_presigned_read_for_snapshot(snap, expires_seconds=120) == "https://example.test/signed"
    assert any(a.get("presigned") is True and a.get("expires_seconds") == 120 for a in seen_fetch_args)

    # 5. CatalogTransaction: no eager _transaction clobber, guard self.fs is None, preserve pre-enter writes, rollback
    fs = cat_p.fs(register=False)
    unentered = fs.transaction(commit_folder="loc:///f.txt", message="unused")
    assert fs._transaction is not unentered
    assert fs._intrans is False

    # Queued write after start_transaction() disallows entering `with fs.transaction:` and preserves queued write
    t_pre = fs.start_transaction()
    src_a = tmp_path / "a_pre.txt"
    src_a.write_text("pre-queued", encoding="utf-8")
    fs.put_file(str(src_a), "loc:///pre_queued.txt")
    with pytest.raises(UriError, match="nested"):
        with fs.transaction:
            pass
    assert fs._intrans is True
    assert not (data_root / "pre_queued.txt").exists()
    fs.end_transaction()
    assert (data_root / "pre_queued.txt").read_text(encoding="utf-8") == "pre-queued"
    with pytest.raises(UriError, match="nested"):
        t_pre(commit_folder="loc:///f.txt", message="after-close")

    # Rollback on exception inside `with fs.start_transaction():`
    src_rb = tmp_path / "rb.txt"
    src_rb.write_text("discard-me", encoding="utf-8")
    with pytest.raises(RuntimeError, match="abort-txn"):
        with fs.start_transaction():
            fs.put_file(str(src_rb), "loc:///rolled_back.txt")
            raise RuntimeError("abort-txn")
    assert fs._intrans is False
    assert not (data_root / "rolled_back.txt").exists()

    # 6. provc config set stage rejects whitespace-only --stage and trims valid --stage
    cfg_path = tmp_path / "provcat.yaml"
    cfg_path.write_text(
        yaml.safe_dump(
            {
                "stores": {"loc": {"driver": "file", "root": str(data_root)}},
                "schemes": {"data": {"parts": ["org"], "rest": "path", "target": "loc:///{org}/{path}"}},
            }
        ),
        encoding="utf-8",
    )
    assert (
        provc_main(
            ["--config", str(cfg_path), "config", "set", "stage", "data://acme/a", "branch:main", "--stage", "   "]
        )
        == 1
    )
    assert (
        provc_main(
            ["--config", str(cfg_path), "config", "set", "stage", "data://acme/a", "branch:main", "--stage", " dev "]
        )
        == 0
    )
    saved_cfg = yaml.safe_load(cfg_path.read_text(encoding="utf-8"))
    assert saved_cfg["stages"]["data://acme/a"]["dev"] == "branch:main"
