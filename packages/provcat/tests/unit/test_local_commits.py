"""Unit tests for rooted LocalStore content-addressed folder commits."""

from __future__ import annotations

import hashlib
from pathlib import Path

import pytest

from provcat import Catalog, NotFound, StoreError, UriError, parse


def _make_catalog(tmp_path: Path, *, versioned: bool = True) -> tuple[Catalog, Path]:
    root = tmp_path / "store"
    root.mkdir(parents=True, exist_ok=True)
    cat = Catalog(
        {
            "stores": {"local": {"driver": "file", "root": str(root), "versioned": versioned}},
            "schemes": {
                "experiment": {
                    "parts": ["org", "domain", "env", "project", "name"],
                    "rest": "path",
                    "target": "local:///experiments/{org}/{domain}/{env}/{project}/{name}/{path}",
                    "tenant": "org",
                },
            },
        },
        cache_root=tmp_path / "cache",
    )
    return cat, root


def test_rooted_local_store_commit_pin_log_and_immutable_reads(tmp_path: Path) -> None:
    """Rooted LocalStore supports commit, pin, log, stat, list, fetch and snapshot at ?at=commit:."""
    cat, root = _make_catalog(tmp_path)
    exp_folder = "experiment://acme/risk/dev/rev/baseline"
    exp_file = f"{exp_folder}/experiment.yaml"
    nested_file = f"{exp_folder}/notes/readme.txt"

    cat.put(exp_file, b"kind: agent-eval\ndescription: v1\n")
    cat.put(nested_file, b"hello v1\n")

    # Working tree hides .provcat and refuses reading/writing/deleting inside .provcat.
    c1 = cat.commit(exp_folder, "initial version", metadata={"author": "alice"})
    assert c1.selector is not None and c1.selector.kind == "commit"
    cid1 = c1.selector.value
    assert (root / ".provcat" / "commits" / f"{cid1}.json").is_file()
    assert all(e.uri.segments[-1] != ".provcat" for e in cat.list("local:///"))
    with pytest.raises(NotFound):
        cat.stat("local:///.provcat")
    with pytest.raises(UriError):
        cat.put("local:///.provcat/evil.txt", b"x")
    with pytest.raises(UriError):
        cat.delete("local:///.provcat/evil.txt")

    # Committing unchanged folder fails unless allow_empty (via store directly).
    with pytest.raises(StoreError, match="nothing to commit"):
        cat.commit(exp_folder, "duplicate")

    # Mutate working tree and create a second commit.
    cat.put(exp_file, b"kind: agent-eval\ndescription: v2\n")
    c2 = cat.commit(exp_folder, "second version")
    cid2 = c2.selector.value
    assert cid2 != cid1

    # Log returns commits newest first with parent chain and metadata.
    logs = cat.log(exp_folder, limit=10)
    assert [c.id for c in logs] == [cid2, cid1]
    assert logs[0].parent == cid1 and logs[0].message == "second version"
    assert logs[1].parent is None and logs[1].metadata["author"] == "alice"
    assert cat.log(exp_folder, limit=0) == []
    assert cat.log("experiment://acme/risk/dev/rev/never-committed") == []

    # Delete working-tree files: pinned commits still read immutable v1 and v2 bytes!
    cat.delete(exp_file)
    cat.delete(nested_file)
    assert cat.read(f"{exp_file}?at=commit:{cid1}") == b"kind: agent-eval\ndescription: v1\n"
    assert cat.read(f"{exp_file}?at=commit:{cid2}") == b"kind: agent-eval\ndescription: v2\n"
    assert cat.stat(f"{exp_folder}?at=commit:{cid1}").kind == "folder"
    assert cat.stat(f"{exp_file}?at=commit:{cid1}").kind == "file"
    assert {e.uri.segments[-1] for e in cat.list(f"{exp_folder}?at=commit:{cid1}")} == {
        "experiment.yaml",
        "notes",
    }
    with pytest.raises(NotFound, match="is a file"):
        cat.list(f"{exp_file}?at=commit:{cid1}")

    # Pin returns newest commit for folder and deleted committed file; snapshot materializes folder.
    pinned_folder = cat.pin(exp_folder)
    assert pinned_folder.selector is not None and pinned_folder.selector.value == cid2
    assert cat.pin(f"{exp_folder}?at=commit:{cid1}").selector.value == cid1
    snap = cat.snapshot(f"{exp_folder}?at=commit:{cid1}")
    assert (snap.path / "experiment.yaml").read_bytes() == b"kind: agent-eval\ndescription: v1\n"
    assert (snap.path / "notes" / "readme.txt").read_bytes() == b"hello v1\n"
    # Second fetch hits cache cleanly.
    fetched_again = cat.fetch(f"{exp_folder}?at=commit:{cid1}")
    assert fetched_again == snap.path or (fetched_again / "experiment.yaml").exists()
    assert cat.fetch(f"{exp_file}?at=commit:{cid1}").name == "experiment.yaml"

    # Uncommitted modified file pins unpinned until committed; uncommitted file stays unpinned.
    cat.put(exp_file, b"uncommitted draft\n")
    assert cat.pin(exp_file).selector is None
    cat.put("local:///loose/file.txt", b"loose")
    assert cat.pin("local:///loose/file.txt").selector is None
    with pytest.raises(NotFound):
        cat.pin("local:///does/not/exist")


def test_rooted_local_store_commit_validation_tamper_and_unversioned_opt_out(tmp_path: Path) -> None:
    """Cover validation errors, symlink rejection, tamper detection and versioned=False opt-out."""
    cat, root = _make_catalog(tmp_path)
    store = cat.stores["local"]
    cat.put("local:///f/a.txt", b"hello")
    c1 = cat.commit("local:///f", "first")
    cid1 = c1.selector.value

    # Invalid commit args & selectors
    with pytest.raises(UriError, match="needs a message"):
        store.commit(parse("local:///f"), "")
    with pytest.raises(UriError, match="without"):
        store.commit(c1, "msg")
    with pytest.raises(UriError, match=".provcat"):
        store.commit(parse("local:///.provcat"), "msg")
    with pytest.raises(UriError, match="is a file|commit the folder"):
        store.commit(parse("local:///f/a.txt"), "msg")
    with pytest.raises(NotFound):
        store.commit(parse("local:///missing"), "msg")
    with pytest.raises(UriError, match="supports only"):
        cat.stat("local:///f/a.txt?at=branch:main")
    with pytest.raises(UriError, match="bad commit ID"):
        cat.stat("local:///f/a.txt?at=commit:short")
    with pytest.raises(UriError, match="cannot map pinned"):
        store.locate(c1)
    with pytest.raises(NotFound, match="does not hold"):
        cat.stat(f"local:///other/a.txt?at=commit:{cid1}")
    with pytest.raises(NotFound, match="not in commit"):
        cat.stat(f"local:///f/missing.txt?at=commit:{cid1}")
    with pytest.raises(NotFound, match="not in commit"):
        cat.fetch(f"local:///f/missing-sub?at=commit:{cid1}")
    with pytest.raises(NotFound, match="no commit"):
        cat.stat(f"local:///f?at=commit:{'0' * 64}")

    # Empty folder & symlink rejection
    empty_dir = root / "empty"
    empty_dir.mkdir()
    with pytest.raises(StoreError, match="no files to commit"):
        cat.commit("local:///empty", "empty")
    sym_dir = root / "symdir"
    sym_dir.symlink_to(root / "f")
    with pytest.raises(StoreError, match="symbolic link"):
        cat.commit("local:///symdir", "sym")
    sym_in = root / "f" / "badlink.txt"
    sym_in.symlink_to(root / "f" / "a.txt")
    with pytest.raises(StoreError, match="symbolic link"):
        cat.commit("local:///f", "symfile")
    sym_in.unlink()
    sym_sub = root / "f" / "sublink"
    sym_sub.symlink_to(empty_dir)
    with pytest.raises(StoreError, match="symbolic link"):
        cat.commit("local:///f", "symsub")
    sym_sub.unlink()

    # Tampered commit manifest or tampered object blob raises StoreError.
    obj_hash = hashlib.sha256(b"hello").hexdigest()
    obj_path = root / ".provcat" / "objects" / obj_hash
    obj_path.chmod(0o644)
    obj_path.write_bytes(b"corrupted")
    with pytest.raises(StoreError, match="was modified"):
        cat.read(f"local:///f/a.txt?at=commit:{cid1}")
    obj_path.unlink()
    with pytest.raises(StoreError, match="is missing"):
        cat.read(f"local:///f/a.txt?at=commit:{cid1}")

    manifest_path = root / ".provcat" / "commits" / f"{cid1}.json"
    manifest_path.chmod(0o644)
    manifest_path.write_bytes(b'{"tampered": true}')
    with pytest.raises(StoreError, match="does not match its ID"):
        cat.stat(f"local:///f?at=commit:{cid1}")

    # versioned=False opt-out refuses commit, log, and ?at= selectors.
    cat_unv, _ = _make_catalog(tmp_path / "unv", versioned=False)
    cat_unv.put("local:///x/a.txt", b"1")
    with pytest.raises(StoreError, match="has no commits"):
        cat_unv.commit("local:///x", "nope")
    with pytest.raises(StoreError, match="has no commit logs"):
        cat_unv.log("local:///x")
    with pytest.raises(UriError, match="no versions"):
        cat_unv.stat(f"local:///x/a.txt?at=commit:{'a' * 64}")
    assert cat_unv.pin("local:///x/a.txt").selector is None


def test_local_commits_edge_and_corruption_branches(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import hashlib
    import json
    import os

    from provcat.cache import LocalCache
    from provcat.stores.local import _FORMAT, LocalStore
    from provcat.uri import parse

    # Direct unversioned store calls cover locate/pin/commit/log guards.
    unv_root = tmp_path / "unv_direct"
    unv_root.mkdir()
    unv_store = LocalStore("local", {"root": str(unv_root), "versioned": False})
    cache = LocalCache(tmp_path / "cache")
    sel_uri = parse(f"local:///a.txt?at=commit:{'a' * 64}")
    with pytest.raises(UriError, match="no versions"):
        unv_store.locate(sel_uri)
    with pytest.raises(UriError, match="no versions"):
        unv_store.pin(sel_uri, cache)
    with pytest.raises(StoreError, match="has no commits"):
        unv_store.commit(parse("local:///x"), "msg")
    with pytest.raises(StoreError, match="has no commit logs"):
        unv_store.log(parse("local:///x"))

    # Versioned store edge cases: subfolder listing, .provcat skipped inside root commit,
    # non-matching parent commit skipped during pin.
    root = tmp_path / "v_edge"
    root.mkdir()
    store = LocalStore("local", {"root": str(root)})
    (root / "sub1").mkdir()
    (root / "sub2").mkdir()
    (root / "sub1" / "a.txt").write_bytes(b"a")
    (root / "sub2" / "b.txt").write_bytes(b"b")
    root_pin = store.commit(parse("local:///"), "root commit")
    listed_sub1 = store.list(parse(f"local:///sub1?at=commit:{root_pin.selector.value}"), cache)
    assert [e.uri.segments[-1] for e in listed_sub1] == ["a.txt"]
    # Second root commit skips .provcat directory automatically.
    (root / "sub1" / "c.txt").write_bytes(b"c")
    root_pin2 = store.commit(parse("local:///"), "root commit 2")
    assert root_pin2.selector.value != root_pin.selector.value

    # File created after parent commit is not in parent commit -> pin falls through to uncommitted URI.
    (root / "sub1" / "uncommitted.txt").write_bytes(b"new")
    assert store.pin(parse("local:///sub1/uncommitted.txt"), cache).selector is None

    # Empty log directory returns None from _newest_commit.
    empty_log = store._log_dir("empty_folder")
    empty_log.mkdir(parents=True)
    assert store._newest_commit(parse("local:///empty_folder"), "empty_folder") is None

    # Corrupt log entry names & IDs in _newest_commit and log().
    bad_dir = store._log_dir("bad_log")
    bad_dir.mkdir(parents=True)
    bad_name = bad_dir / "000000000000000-bad"
    bad_name.write_text("x", encoding="utf-8")
    with pytest.raises(StoreError, match="not a commit log entry"):
        store._newest_commit(parse("local:///bad_log"), "bad_log")
    with pytest.raises(StoreError, match="not a commit log entry"):
        store.log(parse("local:///bad_log"))
    bad_name.unlink()
    bad_cid_file = bad_dir / "000000000000001"
    bad_cid_file.write_text("not-a-hex-id\n", encoding="utf-8")
    with pytest.raises(StoreError, match="does not hold a commit ID"):
        store._newest_commit(parse("local:///bad_log"), "bad_log")
    with pytest.raises(StoreError, match="does not hold a commit ID"):
        store.log(parse("local:///bad_log"))

    # Manifest validation errors: non-JSON, non-provcat format, missing/bad/naive time, bad object hash.
    commits_dir = root / ".provcat" / "commits"
    for payload, err in [
        (b"{not-json", "is not JSON"),
        (b'{"format": "wrong"}', "not a provcat commit"),
    ]:
        cid = hashlib.sha256(payload).hexdigest()
        (commits_dir / f"{cid}.json").write_bytes(payload)
        with pytest.raises(StoreError, match=err):
            store._load_manifest(parse("local:///x"), cid)

    for time_val, err in [
        (None, "records no time"),
        ("not-a-time", "not a time"),
        ("2026-01-01T00:00:00", "without a zone"),
    ]:
        doc = {"format": _FORMAT, "folder": "x", "files": {}}
        if time_val is not None:
            doc["time"] = time_val
        raw = json.dumps(doc, sort_keys=True).encode("utf-8")
        cid = hashlib.sha256(raw).hexdigest()
        (commits_dir / f"{cid}.json").write_bytes(raw)
        with pytest.raises(StoreError, match=err):
            store._commit_time(parse("local:///x"), cid)

    with pytest.raises(StoreError, match="invalid object hash"):
        store._object_bytes(parse("local:///x"), "bad")

    # Manifest with case-folding twin names refused on _fetch_commit_folder.
    twin_doc = {
        "format": _FORMAT,
        "folder": "tw",
        "time": "2026-01-01T00:00:00+00:00",
        "files": {"A.txt": {"version": "a" * 64, "size": 1}, "a.txt": {"version": "a" * 64, "size": 1}},
    }
    twin_raw = json.dumps(twin_doc, sort_keys=True).encode("utf-8")
    twin_cid = hashlib.sha256(twin_raw).hexdigest()
    (commits_dir / f"{twin_cid}.json").write_bytes(twin_raw)
    with pytest.raises(StoreError, match="one name on a disk"):
        store.fetch(parse(f"local:///tw?at=commit:{twin_cid}"), cache)

    # _collect_commit_files rejects twin names, control characters, and non-regular files (FIFO).
    tw_dir = root / "tw_work"
    tw_dir.mkdir()
    (tw_dir / "A.txt").write_bytes(b"1")
    (tw_dir / "a.txt").write_bytes(b"2")
    if (tw_dir / "A.txt").exists() and (tw_dir / "a.txt").exists() and len(list(tw_dir.iterdir())) == 2:
        with pytest.raises(StoreError, match="one name on a disk"):
            store.commit(parse("local:///tw_work"), "twins")

    ctrl_dir = root / "ctrl_work"
    ctrl_dir.mkdir()
    (ctrl_dir / "bad\x01name.txt").write_bytes(b"1")
    with pytest.raises(StoreError, match="cannot be stored in a URI"):
        store.commit(parse("local:///ctrl_work"), "ctrl")

    fifo_dir = root / "fifo_work"
    fifo_dir.mkdir()
    os.mkfifo(fifo_dir / "pipe")
    with pytest.raises(StoreError, match="non-regular file"):
        store.commit(parse("local:///fifo_work"), "fifo")

    # _write_exclusive returns False when file already exists, and cleans up on write failure.
    ex_file = tmp_path / "exclusive.bin"
    assert store._write_exclusive(ex_file, b"first") is True
    assert store._write_exclusive(ex_file, b"second") is False

    ex_fail = tmp_path / "exclusive_fail.bin"
    monkeypatch.setattr(os, "fsync", lambda _fd: (_ for _ in ()).throw(OSError("disk full")))
    with pytest.raises(OSError, match="disk full"):
        store._write_exclusive(ex_fail, b"boom")
    assert not ex_fail.exists()

    # _store_object cleans up temp file on fsync error.
    src_obj = tmp_path / "obj_src.bin"
    src_obj.write_bytes(b"unique-error-bytes")
    h = hashlib.sha256(b"unique-error-bytes").hexdigest()
    with pytest.raises(OSError, match="disk full"):
        store._store_object(src_obj, h)
    assert not (root / ".provcat" / "objects" / h).exists()
    monkeypatch.undo()

    # OSError paths on _load_manifest, _object_bytes, and _fetch_commit_folder.
    orig_read_bytes = Path.read_bytes
    monkeypatch.setattr(
        Path,
        "read_bytes",
        lambda self: (_ for _ in ()).throw(OSError("io fail")) if ".provcat" in self.parts else orig_read_bytes(self),
    )
    with pytest.raises(StoreError, match="cannot read commit"):
        store._load_manifest(parse("local:///sub1"), root_pin.selector.value)
    obj_hex = next(iter((root / ".provcat" / "objects").iterdir())).name
    with pytest.raises(StoreError, match="cannot read committed object"):
        store._object_bytes(parse("local:///sub1"), obj_hex)
    monkeypatch.undo()

    monkeypatch.setattr(cache, "mark_folder", lambda *_a, **_kw: (_ for _ in ()).throw(OSError("cache full")))
    with pytest.raises(StoreError, match="cannot write"):
        store.fetch(parse(f"local:///sub1?at=commit:{root_pin.selector.value}"), cache)
    monkeypatch.undo()

    # MF-1: .provcat paths are refused on list, fetch/read, pin, and snapshot, and regular file .provcat is skipped.
    cat_mf, root_mf = _make_catalog(tmp_path / "mf1")
    cat_mf.put("local:///d/ok.txt", b"ok")
    (root_mf / "d" / ".provcat").write_bytes(b"sneaky-regular-file")
    mf_pin = cat_mf.commit("local:///d", "skip regular .provcat file")
    mf_cid = mf_pin.selector.value
    listed_names = [e.uri.segments[-1] for e in cat_mf.list(str(mf_pin))]
    assert listed_names == ["ok.txt"]
    with pytest.raises(NotFound, match=r"\.provcat is reserved"):
        cat_mf.read(f"local:///.provcat/commits/{mf_cid}.json")
    with pytest.raises(NotFound, match=r"\.provcat is reserved"):
        cat_mf.list("local:///.provcat")
    with pytest.raises(NotFound, match=r"\.provcat is reserved"):
        cat_mf.pin(f"local:///.provcat/commits/{mf_cid}.json")
    with pytest.raises(NotFound, match=r"\.provcat is reserved"):
        cat_mf.snapshot(f"local:///.provcat/commits/{mf_cid}.json")

    # MF-2: _store_object rejects concurrent mutation (TOCTOU) and leaves no poisoned blob.
    mutated = tmp_path / "mutated.txt"
    mutated.write_bytes(b"after-mutation")
    old_digest = hashlib.sha256(b"before-mutation").hexdigest()
    with pytest.raises(StoreError, match="file changed during commit"):
        store._store_object(mutated, old_digest)
    assert not (root / ".provcat" / "objects" / old_digest).exists()


def test_rooted_local_store_symlink_into_provcat_blocked(tmp_path: Path) -> None:
    """Intra-root symlinks pointing to or inside .provcat/ cannot bypass metadata isolation."""
    cat, root = _make_catalog(tmp_path)
    cat.put("local:///d/ok.txt", b"immutable-payload")
    pin = cat.commit("local:///d", "initial")
    cid = pin.selector.value
    obj_hex = hashlib.sha256(b"immutable-payload").hexdigest()

    alias = root / "alias"
    alias.symlink_to(root / ".provcat")

    # Root listing hides symlink to .provcat just like .provcat itself.
    assert "alias" not in [e.uri.segments[-1] for e in cat.list("local:///")]
    with pytest.raises(NotFound, match=r"\.provcat is reserved"):
        cat.stat("local:///alias")
    with pytest.raises(NotFound, match=r"\.provcat is reserved"):
        cat.list("local:///alias")
    with pytest.raises(NotFound, match=r"\.provcat is reserved"):
        cat.read(f"local:///alias/commits/{cid}.json")
    with pytest.raises(NotFound, match=r"\.provcat is reserved"):
        cat.pin(f"local:///alias/objects/{obj_hex}")
    with pytest.raises(UriError, match=r"\.provcat is reserved"):
        cat.put(f"local:///alias/objects/{obj_hex}", b"POISONED")
    with pytest.raises(UriError, match=r"\.provcat is reserved"):
        cat.delete(f"local:///alias/objects/{obj_hex}")
    with pytest.raises(UriError, match=r"\.provcat holds"):
        cat.commit("local:///alias", "sneaky commit")

    # Committed bytes remain completely intact.
    assert cat.read(f"local:///d/ok.txt?at=commit:{cid}") == b"immutable-payload"
    # Unversioned store does not treat .provcat specially.
    cat_unv, root_unv = _make_catalog(tmp_path / "unv_meta", versioned=False)
    assert cat_unv.stores["local"]._path_in_meta(root_unv / ".provcat") is False
