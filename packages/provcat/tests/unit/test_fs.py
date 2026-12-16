"""Catalog.open_file, and the fsspec file system over the catalog."""

import json

import fsspec
import pytest
from fsspec.registry import _registry

from provcat import Catalog, hooks
from provcat.errors import ConfigError, UriError
from provcat.fs import CatalogFileSystem
from provcat.hooks import AccessDenied
from provcat.stores import register_driver
from provcat.stores.local import LocalStore
from provcat.uri import Selector


@register_driver
class MovingStore(LocalStore):
    """A file store with a branch that moves: pin gives the current version,
    and fetch of a version gives the bytes of that version."""

    driver = "movingtest"
    versions = {}  # version -> bytes
    head = None

    def pin(self, uri, cache):
        if uri.selector is not None:
            return uri
        return uri.with_selector(Selector("commit", type(self).head))

    def fetch(self, uri, cache):
        out = cache.root / "moving" / uri.selector.value
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_bytes(type(self).versions[uri.selector.value])
        return out


SCHEMES = {"dd": {"parts": ["name"], "rest": "path", "target": "files:///{name}/{path}"}}


@pytest.fixture
def cat(tmp_path):
    root = tmp_path / "root"
    (root / "ds" / "sub").mkdir(parents=True)
    (root / "ds" / "a.csv").write_bytes(b"0123456789")
    (root / "ds" / "sub" / "b.csv").write_bytes(b"B")
    yield Catalog(
        {"stores": {"files": {"driver": "file", "root": str(root)}}, "schemes": SCHEMES}, cache_root=tmp_path / "cache"
    )
    for s in list(_registry):
        if isinstance(_registry[s], type) and issubclass(_registry[s], CatalogFileSystem):
            del _registry[s]


SEEN = []


def rec(ctx, req, next):
    out = next(req)
    SEEN.append(
        (req.spot, str(req.physical) if req.physical else None, {k: v for k, v in req.args.items() if k != "metadata"})
    )
    return out


class EP:
    def __init__(self, fn):
        self.value, self.fn = "tests:x", fn

    def load(self):
        return self.fn


@pytest.fixture
def hooked(tmp_path, monkeypatch):
    """Open catalogs as app nb with the given hooks at every spot."""
    SEEN.clear()

    def use(*fns):
        names = [f"t{i}" for i in range(len(fns))]
        monkeypatch.setattr(hooks, "_registered", lambda: {n: EP(f) for n, f in zip(names, fns)})
        f = tmp_path / "hooks.yaml"
        f.write_text(json.dumps({"apps": {"nb": {"*": names}}}))
        monkeypatch.setenv("PROVCAT_HOOKS", str(f))
        monkeypatch.setenv("PROVCAT_APP", "nb")
        hooks._forget_process_app()

    return use


def test_a_read_pins_at_open_and_records_its_ranges(hooked, cat, tmp_path):
    hooked(rec)
    c = Catalog(cat.config, cache_root=tmp_path / "c2")
    SEEN.clear()
    with c.open_file("dd://ds/a.csv") as f:
        f.seek(2)
        assert f.read(3) == b"234"
        f.seek(0)
        assert f.read(4) == b"0123"
        assert f.read() == b"456789"
        assert str(f.pinned) == "files:///ds/a.csv"
    spots = [s for s, *_ in SEEN]
    assert spots[:4] == ["resolve", "pin", "fetch", "open"]
    assert spots[4:-1] == ["read_block"] * (len(spots) - 5) and spots[-1] == "close"
    assert SEEN[-1][2] == {"mode": "rb", "ranges": [(0, 10)]}
    assert SEEN[4][2] == {"offset": 2, "length": 3}


def test_a_read_keeps_the_version_of_its_open(tmp_path):
    MovingStore.versions = {"v1": b"one", "v2": b"two"}
    MovingStore.head = "v1"
    c = Catalog({"stores": {"m": {"driver": "movingtest", "root": str(tmp_path)}}}, cache_root=tmp_path / "c")
    f = c.open_file("m:///x")
    MovingStore.head = "v2"
    assert f.read() == b"one" and f.pinned.selector == Selector("commit", "v1")
    f.close()
    with c.open_file("m:///x") as f2:
        assert f2.read() == b"two"


def test_a_folder_or_a_bad_mode_is_refused(cat):
    with pytest.raises(IsADirectoryError):
        cat.open_file("dd://ds")
    with pytest.raises(ValueError, match="rb or wb"):
        cat.open_file("dd://ds/a.csv", "r+b")


def test_a_write_reaches_the_store_at_close(hooked, cat, tmp_path):
    hooked(rec)
    c = Catalog(cat.config, cache_root=tmp_path / "c2")
    SEEN.clear()
    with c.open_file("dd://ds/new.csv", "wb") as f:
        f.write(b"he")
        f.write(b"llo")
        assert not (tmp_path / "root" / "ds" / "new.csv").exists()
    assert (tmp_path / "root" / "ds" / "new.csv").read_bytes() == b"hello"
    assert [s for s, *_ in SEEN] == ["resolve", "open", "put", "close"]
    assert f.entries[0].size == 5


def test_a_write_that_fails_puts_nothing(cat, tmp_path):
    with pytest.raises(KeyError):
        with cat.open_file("dd://ds/new.csv", "wb") as f:
            f.write(b"half")
            raise KeyError("stop")
    assert not (tmp_path / "root" / "ds" / "new.csv").exists()


def test_a_write_to_a_fixed_version_is_refused(cat):
    with pytest.raises(UriError, match="fixed version"):
        cat.open_file("dd://ds/a.csv?at=commit:abc", "wb")


def test_gates_stop_an_open_a_block_and_a_write(hooked, cat, tmp_path):
    def gate(ctx, req, next):
        if req.spot == "read_block" and req.args["offset"] >= 5:
            raise AccessDenied("not past 5")
        if req.spot == "put":
            raise AccessDenied("no writes")
        return next(req)

    hooked(gate, hooks.logical_only)
    c = Catalog(cat.config, cache_root=tmp_path / "c2")
    with pytest.raises(AccessDenied, match="only logical"):
        c.open_file("files:///ds/a.csv")
    with c.open_file("dd://ds/a.csv") as f:
        assert f.read(5) == b"01234"
        with pytest.raises(AccessDenied, match="not past 5"):
            f.read(1)
    with pytest.raises(AccessDenied, match="no writes"):
        with c.open_file("dd://ds/new.csv", "wb") as w:
            w.write(b"x")
    assert not (tmp_path / "root" / "ds" / "new.csv").exists()


def test_the_file_system_lists_and_reads_logical_uris(cat):
    fs = cat.fs()
    assert fs.ls("dd://ds", detail=False) == ["dd://ds/a.csv", "dd://ds/sub"]
    assert fs.ls("dd://ds/a.csv", detail=False) == ["dd://ds/a.csv"]
    info = fs.info("dd://ds/a.csv")
    assert info["size"] == 10 and info["type"] == "file" and info["uri"] == "files:///ds/a.csv"
    assert fs.isdir("dd://ds/sub") and fs.isfile("dd://ds/sub/b.csv")
    assert fs.find("dd://ds") == ["dd://ds/a.csv", "dd://ds/sub/b.csv"]
    assert fs.cat("dd://ds/a.csv") == b"0123456789"
    assert not fs.exists("dd://ds/nope.csv")
    with pytest.raises(FileNotFoundError):
        fs.info("dd://ds/nope.csv")
    with pytest.raises(FileNotFoundError):
        fs.open("dd://ds/nope.csv")


def test_fsspec_open_takes_a_logical_uri_after_fs(cat, tmp_path):
    cat.fs()
    with fsspec.open("dd://ds/a.csv", "rt") as f:
        assert f.read() == "0123456789"
    with fsspec.open("dd://ds/out.txt", "wt") as f:
        f.write("written")
    assert (tmp_path / "root" / "ds" / "out.txt").read_text() == "written"
    fs, path = fsspec.url_to_fs("dd://ds/out.txt")
    assert fs.catalog is cat and path == "dd://ds/out.txt"
    fs.rm("dd://ds/out.txt")
    assert not (tmp_path / "root" / "ds" / "out.txt").exists()


def test_register_false_leaves_fsspec_alone(cat):
    fs = cat.fs(register=False)
    assert "dd" not in _registry and fs.cat("dd://ds/sub/b.csv") == b"B"


def test_a_physical_uri_works_on_the_object_but_is_not_registered(cat):
    fs = cat.fs()
    assert fs.cat("files:///ds/sub/b.csv") == b"B"
    assert "files" not in _registry


def test_a_scheme_that_fsspec_knows_is_refused(tmp_path):
    c = Catalog(
        {
            "stores": {"files": {"driver": "file", "root": str(tmp_path)}},
            "schemes": {"memory": {"parts": ["name"], "target": "files:///{name}"}},
        },
        cache_root=tmp_path / "c",
    )
    with pytest.raises(ConfigError, match="'memory' is already an fsspec protocol"):
        c.fs()
    assert c.fs(register=False).catalog is c


def test_the_last_catalog_to_register_serves_the_scheme(cat, tmp_path):
    cat.fs()
    other = Catalog(cat.config, cache_root=tmp_path / "other")
    other.fs()
    assert fsspec.url_to_fs("dd://ds/a.csv")[0].catalog is other


def test_a_catalog_of_another_app_cannot_take_a_scheme_over(cat, tmp_path):
    seen = {"a": 0, "b": 0}

    def count(name):
        def hook(ctx, req, next):
            seen[name] += 1
            return next(req)

        return hook

    a = Catalog(cat.config, cache_root=tmp_path / "a", hooks={"*": [count("a")]}, app="tenantA")
    b = Catalog(cat.config, cache_root=tmp_path / "b", hooks={"*": [count("b")]}, app="tenantB")
    a.fs()
    with pytest.raises(ConfigError, match="app 'tenantA'.*app 'tenantB'.*fs\\(replace=True\\)"):
        b.fs()
    with pytest.raises(ConfigError, match="with other hooks"):
        Catalog(cat.config, cache_root=tmp_path / "a2", hooks={"*": [count("b")]}, app="tenantA").fs()
    assert b.fs(register=False).cat_file("dd://ds/a.csv") == b"0123456789"
    with fsspec.open("dd://ds/a.csv", "rb") as f:
        f.read()
    assert seen["a"] > 0 and seen["b"] > 0
    before = seen["b"]
    with fsspec.open("dd://ds/a.csv", "rb") as f:
        f.read()
    assert seen["b"] == before  # fsspec still opens the catalog of tenant A


def test_a_cell_run_again_takes_the_scheme_over_with_replace(cat, tmp_path):
    def rec(ctx, req, next):
        return next(req)

    Catalog(cat.config, cache_root=tmp_path / "a", hooks={"*": [rec]}).fs()

    def rec(ctx, req, next):  # noqa: F811  the cell again: a new function
        return next(req)

    again = Catalog(cat.config, cache_root=tmp_path / "a", hooks={"*": [rec]})
    with pytest.raises(ConfigError, match="other hooks"):
        again.fs()
    again.fs(replace=True)
    assert fsspec.url_to_fs("dd://ds/a.csv")[0].catalog is again


def test_a_writer_dropped_without_close_puts_nothing(cat, tmp_path):
    import gc

    f = cat.open_file("dd://ds/dropped.csv", "wb")
    f.write(b"partial")
    del f
    gc.collect()
    assert not (tmp_path / "root" / "ds" / "dropped.csv").exists()


def test_a_refusal_after_open_drops_the_handle_unseen(hooked, cat, tmp_path):
    import gc

    def late(ctx, req, next):
        out = next(req)
        if req.spot == "open":
            raise AccessDenied("post-check refused")
        return out

    hooked(rec, late)
    c = Catalog(cat.config, cache_root=tmp_path / "c2")
    for mode in ("wb", "rb"):
        with pytest.raises(AccessDenied):
            c.open_file("dd://ds/a.csv" if mode == "rb" else "dd://ds/never.csv", mode)
    gc.collect()
    assert not (tmp_path / "root" / "ds" / "never.csv").exists()
    assert "close" not in [s for s, *_ in SEEN] and "put" not in [s for s, *_ in SEEN]


def test_lines_and_whole_reads_run_one_hook_each(hooked, tmp_path):
    hooked(rec)
    (tmp_path / "root").mkdir()
    (tmp_path / "root" / "l.txt").write_bytes(b"one\ntwo\nthree")
    c = Catalog({"stores": {"files": {"driver": "file", "root": str(tmp_path / "root")}}}, cache_root=tmp_path / "c")
    with c.open_file("files:///l.txt") as f:
        assert list(f) == [b"one\n", b"two\n", b"three"]
        f.seek(0)
        assert f.readline(2) == b"on"
        f.seek(0)
        assert f.read() == b"one\ntwo\nthree"
        assert f.ranges == [(0, 13)]
    blocks = [a for s, _, a in SEEN if s == "read_block"]
    assert [b["offset"] for b in blocks] == [0, 4, 8, 13, 0, 0]


def test_a_read_never_goes_past_the_size_at_open(tmp_path):
    (tmp_path / "f").write_bytes(b"0123456789")
    c = Catalog(cache_root=tmp_path / "c")
    with c.open_file(f"file://{tmp_path}/f") as f:
        with (tmp_path / "f").open("ab") as more:
            more.write(b"EXTRA")
        f.seek(6)
        buf = bytearray(100)
        assert f.readinto(buf) == 4 and bytes(buf[:4]) == b"6789"
        assert f.read() == b"" and f.ranges == [(6, 10)]


def test_a_handle_that_fails_to_open_leaves_nothing(tmp_path, monkeypatch):
    import gc
    import sys
    import warnings

    from provcat.files import CatalogReader
    from provcat.uri import parse

    # Flush unrelated unclosed objects from earlier tests in the same xdist worker first.
    gc.collect()
    unraisables = []
    monkeypatch.setattr(sys, "unraisablehook", unraisables.append)
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        with pytest.raises(FileNotFoundError):
            CatalogReader(parse("file:///x"), parse("file:///x"), tmp_path / "nope", None, None)
        gc.collect()
    assert not unraisables


def test_a_transaction_puts_only_when_it_ends_well(cat, tmp_path):
    fs = cat.fs()
    with pytest.raises(KeyError):
        with fs.transaction:
            with fs.open("dd://ds/t1.csv", "wb") as f:
                f.write(b"1")
            raise KeyError("stop")
    assert not (tmp_path / "root" / "ds" / "t1.csv").exists()
    with fs.transaction:
        with fs.open("dd://ds/t2.csv", "wb") as f:
            f.write(b"2")
        assert not (tmp_path / "root" / "ds" / "t2.csv").exists()
    assert (tmp_path / "root" / "ds" / "t2.csv").read_bytes() == b"2"


def test_copy_and_a_recursive_rm(cat, tmp_path):
    fs = cat.fs()
    fs.copy("dd://ds/a.csv", "dd://ds/sub/copy.csv")
    assert (tmp_path / "root" / "ds" / "sub" / "copy.csv").read_bytes() == b"0123456789"
    fs.rm("dd://ds/sub", recursive=True)
    assert not list((tmp_path / "root" / "ds" / "sub").rglob("*.csv"))


def test_a_path_with_a_selector_is_not_a_pattern(tmp_path):
    MovingStore.versions = {"v1": b"one", "feature/x": b"fx"}
    MovingStore.head = "v1"
    c = Catalog({"stores": {"m": {"driver": "movingtest", "root": str(tmp_path)}}}, cache_root=tmp_path / "c")
    fs = c.fs(register=False)
    assert fs.cat("m:///x?at=commit:v1") == b"one"
    assert fs.cat_file("m:///x?at=commit:feature%2Fx") == b"fx"
    assert fs._parent("m:///d/x?at=branch:feature/x") == "m:///d?at=branch:feature%2Fx"


@register_driver
class FakeLakefsStore(LocalStore):
    """Minimal refs_in_path store mimicking lakeFS commit URIs for unit tests."""

    driver = "fakelakefs"
    refs_in_path = True
    commit_id = "c" * 64

    def pin(self, uri, cache):
        return uri.__class__(uri.scheme, uri.authority, (type(self).commit_id, *uri.segments[1:]))

    def commit(self, uri, message, metadata=None):
        return uri.__class__(uri.scheme, uri.authority, (type(self).commit_id, *uri.segments[1:]))


def _reset_mem_store() -> None:
    import sys
    from pathlib import Path

    unit_dir = str(Path(__file__).resolve().parent)
    if unit_dir not in sys.path:
        sys.path.insert(0, unit_dir)
    from test_bucket_commits import MemoryStore

    MemoryStore.buckets = {}


def _mem_catalog(tmp_path, *, ref_template: bool = False):
    _reset_mem_store()
    schemes = {
        "dataset": {
            "parts": ["org", "domain", "env"],
            "rest": "path",
            "target": "mem://bucket/{org}/{domain}/{env}/{path}",
        },
        "fixed": {
            "parts": ["org"],
            "rest": "path",
            "target": "mem://bucket/fixed/{org}/{path}",
        },
    }
    if ref_template:
        schemes["lk"] = {
            "parts": ["repo"],
            "rest": "path",
            "ref": "main",
            "target": "flk://{repo}/{ref}/{path}",
        }
        schemes["lknoref"] = {
            "parts": ["repo"],
            "rest": "path",
            "target": "flk://{repo}/main/{path}",
        }
        stores = {
            "mem": {"driver": "memtest"},
            "flk": {"driver": "fakelakefs", "root": str(tmp_path / "flkroot")},
        }
    else:
        stores = {"mem": {"driver": "memtest"}}
    return Catalog({"stores": stores, "schemes": schemes}, cache_root=tmp_path / "cache")


def test_fs_pin_commit_transaction_and_selector_preservation(tmp_path):
    c = _mem_catalog(tmp_path, ref_template=True)
    fs = c.fs(register=False)

    with fs.transaction(commit_folder="dataset://acme/eval/dev/proj", message="initial v1") as txn:
        with fs.open("dataset://acme/eval/dev/proj/a.txt", "wb") as f:
            f.write(b"alpha")
        with fs.open("dataset://acme/eval/dev/proj/sub/b.txt", "wb") as f:
            f.write(b"beta")
        assert txn.committed_uri is None

    assert txn.committed_uri is not None
    assert txn.committed_uri.startswith("dataset://acme/eval/dev/proj?at=commit:")
    pinned_folder = txn.committed_uri

    # Overwrite on branch; pinned snapshot must keep old content and preserve ?at=commit: across ls/walk/find
    with fs.open("dataset://acme/eval/dev/proj/a.txt", "wb") as f:
        f.write(b"alpha-v2")

    assert fs.pin("dataset://acme/eval/dev/proj") == pinned_folder
    pinned_file = fs.pin("dataset://acme/eval/dev/proj/a.txt")
    assert pinned_file.startswith("dataset://acme/eval/dev/proj/a.txt?at=version:")
    assert fs.pin("mem://bucket/acme/eval/dev/proj").startswith("mem://bucket/acme/eval/dev/proj?at=commit:")

    # Trailing slash normalization + selector preservation
    assert fs.info("dataset://acme/eval/dev/proj/")["name"] == "dataset://acme/eval/dev/proj"
    listed = fs.ls(pinned_folder, detail=False)
    assert listed == [
        f"dataset://acme/eval/dev/proj/a.txt?at={pinned_folder.split('?at=')[1]}",
        f"dataset://acme/eval/dev/proj/sub?at={pinned_folder.split('?at=')[1]}",
    ]
    found = fs.find(pinned_folder)
    assert len(found) == 2 and all("?at=commit:" in p for p in found)
    assert fs.cat(found[0]) == b"alpha"

    walked = list(fs.walk(pinned_folder))
    assert walked[0][0] == pinned_folder
    assert walked[0][1] == ["sub"] and walked[0][2] == ["a.txt"]
    assert walked[1][2] == ["b.txt"]
    # Bottom-up walk, maxdepth, file walk, and error policies
    walked_bu = list(fs.walk(pinned_folder, topdown=False, maxdepth=1))
    assert len(walked_bu) == 1
    walked_bu_full = list(fs.walk(pinned_folder, topdown=False))
    assert len(walked_bu_full) == 2 and walked_bu_full[-1][0] == pinned_folder
    assert list(fs.walk(found[0]))[0][2] == [""]
    with pytest.raises(ValueError, match="maxdepth"):
        list(fs.walk(pinned_folder, maxdepth=0))
    assert list(fs.walk("dataset://acme/eval/dev/missing")) == []
    seen_errs = []
    list(fs.walk("dataset://acme/eval/dev/missing", on_error=seen_errs.append))
    assert len(seen_errs) == 1
    with pytest.raises(FileNotFoundError):
        list(fs.walk("dataset://acme/eval/dev/missing", on_error="raise"))
    with pytest.raises(FileNotFoundError):
        fs.pin("dataset://acme/eval/dev/missing")

    # .provcat metadata prefix is hidden from bucket root ls/find
    root_items = fs.ls("mem://bucket", detail=False)
    assert all(".provcat" not in item for item in root_items)

    # Transaction failure aborts both staged writes and folder commit
    with pytest.raises(RuntimeError, match="boom"):
        with fs.transaction(commit_folder="dataset://acme/eval/dev/proj", message="never") as failed_txn:
            with fs.open("dataset://acme/eval/dev/proj/c.txt", "wb") as f:
                f.write(b"nope")
            raise RuntimeError("boom")
    assert failed_txn.committed_uri is None
    assert not fs.exists("dataset://acme/eval/dev/proj/c.txt")
    with pytest.raises(UriError, match="needs a message"):
        fs.transaction(commit_folder="dataset://acme/eval/dev/proj", message="")

    # refs_in_path (lakeFS-style) pin/commit converts to logical ?at=commit:<id> when {ref} exists,
    # and falls back to physical when scheme lacks {ref}
    assert fs.commit("lk://repo/proj", "lakefs v1") == f"lk://repo/proj?at=commit:{'c' * 64}"
    assert fs.pin("lk://repo/proj") == f"lk://repo/proj?at=commit:{'c' * 64}"
    assert fs.commit("lknoref://repo/proj", "lakefs v1").startswith("flk://repo/")


def test_fs_recursive_get_put_copy_rm_and_validations(tmp_path):
    c = _mem_catalog(tmp_path)
    fs = c.fs(register=False)

    # Build a local tree to upload
    src_dir = tmp_path / "upload"
    (src_dir / "nested").mkdir(parents=True)
    (src_dir / "one.txt").write_bytes(b"111")
    (src_dir / "nested" / "two.txt").write_bytes(b"222")

    # Put single file and recursive folder (including inside a transaction)
    fs.put(src_dir / "one.txt", "dataset://acme/eval/dev/single/one.txt")
    assert fs.cat("dataset://acme/eval/dev/single/one.txt") == b"111"
    fs.put(src_dir, "dataset://acme/eval/dev/ignored", recursive=False)
    assert not fs.exists("dataset://acme/eval/dev/ignored")

    with fs.transaction(commit_folder="dataset://acme/eval/dev/tree", message="upload tree") as txn:
        fs.put(src_dir, "dataset://acme/eval/dev/tree", recursive=True)
    pinned = txn.committed_uri
    assert pinned is not None

    # Recursive get through Catalog.fetch()
    out_dir = tmp_path / "downloaded"
    fs.get(pinned, out_dir, recursive=True)
    assert (out_dir / "one.txt").read_bytes() == b"111"
    assert (out_dir / "nested" / "two.txt").read_bytes() == b"222"

    # Single-file recursive get into directory and file targets, non-recursive get, list put, plus missing URI
    single_out = tmp_path / "single_out"
    single_out.mkdir()
    fs.get(f"dataset://acme/eval/dev/tree/one.txt?at={pinned.split('?at=')[1]}", single_out, recursive=True)
    assert (single_out / "one.txt").read_bytes() == b"111"
    nonrec_out = tmp_path / "nonrec.txt"
    fs.get(f"dataset://acme/eval/dev/tree/one.txt?at={pinned.split('?at=')[1]}", str(nonrec_out), recursive=False)
    assert nonrec_out.read_bytes() == b"111"
    list_out = tmp_path / "list_get.txt"
    fs.get([f"dataset://acme/eval/dev/tree/one.txt?at={pinned.split('?at=')[1]}"], [str(list_out)])
    assert list_out.read_bytes() == b"111"
    fs.put([str(src_dir / "one.txt")], ["dataset://acme/eval/dev/list/one.txt"])
    assert fs.cat("dataset://acme/eval/dev/list/one.txt") == b"111"
    with pytest.raises(FileNotFoundError):
        fs.get("dataset://acme/eval/dev/missing", out_dir, recursive=True)

    # Recursive copy from pinned snapshot into a new branch folder
    fs.copy(pinned, "dataset://acme/eval/dev/copied", recursive=True)
    assert fs.cat("dataset://acme/eval/dev/copied/nested/two.txt") == b"222"
    with pytest.raises(UriError, match="fixed version"):
        fs.copy(pinned, pinned, recursive=True)

    # Recursive rm deletes branch folder cleanly, and refuses pinned URIs
    with pytest.raises(UriError, match="cannot delete a pinned"):
        fs.rm(pinned, recursive=True)
    fs.rm("dataset://acme/eval/dev/copied", recursive=True)
    assert not fs.exists("dataset://acme/eval/dev/copied")

    # Reject symlinks, pinned targets, .provcat segments, control chars, and case-colliding twins on put
    sym = tmp_path / "sym.txt"
    sym.symlink_to(src_dir / "one.txt")
    with pytest.raises(UriError, match="symlinks"):
        fs.put(sym, "dataset://acme/eval/dev/bad/sym.txt")

    sym_dir = tmp_path / "symdir"
    sym_dir.mkdir()
    (sym_dir / "link").symlink_to(src_dir / "nested")
    with pytest.raises(UriError, match="symlinks"):
        fs.put(sym_dir, "dataset://acme/eval/dev/bad", recursive=True)

    sym_file_dir = tmp_path / "symfiledir"
    sym_file_dir.mkdir()
    (sym_file_dir / "f.txt").symlink_to(src_dir / "one.txt")
    with pytest.raises(UriError, match="symlinks"):
        fs.put(sym_file_dir, "dataset://acme/eval/dev/bad", recursive=True)

    with pytest.raises(UriError, match="fixed version"):
        fs.put(src_dir / "one.txt", f"dataset://acme/eval/dev/tree/one.txt?at={pinned.split('?at=')[1]}")

    with pytest.raises(UriError, match="reserved segment"):
        fs.put(src_dir / "one.txt", "dataset://acme/eval/dev/.provcat/bad.txt")

    bad_ctrl_dir = tmp_path / "ctrldir"
    bad_ctrl_dir.mkdir()
    (bad_ctrl_dir / "bad\x01name.txt").write_bytes(b"x")
    with pytest.raises(UriError, match="control character"):
        fs.put(bad_ctrl_dir, "dataset://acme/eval/dev/badctrl", recursive=True)

    twin_dir = tmp_path / "twindir"
    twin_dir.mkdir()
    (twin_dir / "Readme.md").write_bytes(b"a")
    (twin_dir / "readme.md").write_bytes(b"b")
    with pytest.raises(UriError, match="case-colliding"):
        fs.put(twin_dir, "dataset://acme/eval/dev/badtwin", recursive=True)


def test_object_store_commit_rejects_control_chars_and_nested_meta(tmp_path):
    from provcat.errors import StoreError

    c = _mem_catalog(tmp_path)
    store = c.stores["mem"]
    store.write("bucket", "acme/eval/dev/badkeys/bad\x07.txt", b"1")
    with pytest.raises(StoreError, match="cannot be committed"):
        c.commit("dataset://acme/eval/dev/badkeys", "should fail")
    store.buckets = {}
    store.write("bucket", "acme/eval/dev/badmeta/.provcat/sneaky.txt", b"1")
    with pytest.raises(StoreError, match="cannot be committed"):
        c.commit("dataset://acme/eval/dev/badmeta", "should fail")


def test_local_store_pin_returns_logical_uri(cat, tmp_path):
    fs = cat.fs(register=False)
    assert fs.pin("dd://ds/a.csv") == "dd://ds/a.csv"
    # Verify _copy_tree_writable skips a stray .provcat file in a local folder
    (tmp_path / "root" / "ds" / ".provcat").write_bytes(b"meta")
    out = tmp_path / "local_get"
    fs.get("dd://ds", out, recursive=True)
    assert not (out / ".provcat").exists() and (out / "a.csv").read_bytes() == b"0123456789"
    # Verify _to_logical_pin fallback when logical scheme rejects the returned selector
    MovingStore.versions = {"v1": b"one"}
    MovingStore.head = "v1"
    mc = Catalog(
        {
            "stores": {"m": {"driver": "movingtest", "root": str(tmp_path), "versioned": False}},
            "schemes": {"mv": {"parts": ["name"], "target": "m:///{name}"}},
        },
        cache_root=tmp_path / "mc",
    )
    assert mc.fs(register=False).pin("mv://x") == "m:///x?at=commit:v1"


def test_fs_pin_non_default_branch_and_put_list_glob_maxdepth(tmp_path):
    # MF-1: scheme with {ref} on a non-default branch must not return a logical URI resolving to default branch
    _reset_mem_store()
    c = Catalog(
        {
            "stores": {"mem": {"driver": "memtest"}},
            "schemes": {
                "branched": {
                    "parts": ["name"],
                    "rest": "path",
                    "target": "mem://bucket/{ref}/{name}/{path}",
                    "ref": "main",
                }
            },
        },
        cache_root=tmp_path / "cache_br",
    )
    fs = c.fs(register=False)
    fs.pipe("branched://ds/f.txt?at=branch:feature", b"from-feature")
    pinned = fs.commit("branched://ds?at=branch:feature", "commit feature branch")
    # Returned URI must resolve to the exact feature branch physical prefix and read the feature bytes
    res_phys = c.resolve(pinned).physical
    assert res_phys.authority == "bucket" and res_phys.segments[:2] == ("feature", "ds")
    assert fs.cat(f"{pinned.split('?')[0]}/f.txt?{pinned.split('?')[1]}") == b"from-feature"

    # MF-2: list/glob put & put_file reject symlinks, invalid segments and twins; maxdepth limits recursion
    c2 = _mem_catalog(tmp_path)
    fs2 = c2.fs(register=False)
    tree = tmp_path / "depth_tree"
    (tree / "d1" / "d2").mkdir(parents=True)
    (tree / "top.txt").write_bytes(b"top")
    (tree / "d1" / "mid.txt").write_bytes(b"mid")
    (tree / "d1" / "d2" / "deep.txt").write_bytes(b"deep")
    fs2.put(tree, "dataset://acme/eval/dev/shallow", recursive=True, maxdepth=1)
    assert fs2.exists("dataset://acme/eval/dev/shallow/top.txt")
    assert not fs2.exists("dataset://acme/eval/dev/shallow/d1/mid.txt")

    sym = tmp_path / "list_sym.txt"
    sym.symlink_to(tree / "top.txt")
    with pytest.raises(UriError, match="symlinks"):
        fs2.put([str(sym)], ["dataset://acme/eval/dev/bad/sym.txt"])
    with pytest.raises(UriError, match="symlinks"):
        fs2.put_file(sym, "dataset://acme/eval/dev/bad/sym.txt")
    glob_dir = tmp_path / "glob_sym"
    glob_dir.mkdir()
    (glob_dir / "link.txt").symlink_to(tree / "top.txt")
    with pytest.raises(UriError, match="symlinks"):
        fs2.put(str(glob_dir / "*.txt"), "dataset://acme/eval/dev/bad/")

    twin_a = tmp_path / "Case.txt"
    twin_b = tmp_path / "case.txt"
    twin_a.write_bytes(b"a")
    twin_b.write_bytes(b"b")
    with pytest.raises(UriError, match="case-colliding"):
        fs2.put(
            [str(twin_a), str(twin_b)],
            ["dataset://acme/eval/dev/lt/Case.txt", "dataset://acme/eval/dev/lt/case.txt"],
        )

    # MF-R2-1: directory glob with twins/maxdepth/1-file trailing slash
    g_root = tmp_path / "glob_tree"
    (g_root / "sub").mkdir(parents=True)
    (g_root / "sub" / "Twin.txt").write_bytes(b"A")
    (g_root / "sub" / "twin.txt").write_bytes(b"B")
    with pytest.raises(UriError, match="case-colliding"):
        fs2.put(str(g_root / "*"), "dataset://acme/eval/dev/globtwins", recursive=True)
    assert not fs2.exists("dataset://acme/eval/dev/globtwins")

    g_depth = tmp_path / "glob_depth"
    (g_depth / "b" / "c").mkdir(parents=True)
    (g_depth / "top.txt").write_bytes(b"top")
    (g_depth / "b" / "mid.txt").write_bytes(b"mid")
    (g_depth / "b" / "c" / "deep.txt").write_bytes(b"deep")
    fs2.put(str(g_depth / "*"), "dataset://acme/eval/dev/gdepth", recursive=True, maxdepth=1)
    assert fs2.exists("dataset://acme/eval/dev/gdepth/top.txt")
    assert not fs2.exists("dataset://acme/eval/dev/gdepth/b/mid.txt")

    one_dir = tmp_path / "one_glob"
    one_dir.mkdir()
    (one_dir / "only.txt").write_bytes(b"only")
    fs2.put(str(one_dir / "*.txt"), "dataset://acme/eval/dev/trailing/")
    assert fs2.cat("dataset://acme/eval/dev/trailing/only.txt") == b"only"

    # MF-R3-1: symlinked intermediate directory in **/*.txt glob rejected; nested 1-file trailing-/ keeps subdir;
    # trailing-/ before ?at=branch:... places file inside folder
    ext_secret = tmp_path / "ext_secret"
    ext_secret.mkdir()
    (ext_secret / "leak.txt").write_bytes(b"TOP_SECRET")
    g_sym = tmp_path / "glob_sym_sub"
    g_sym.mkdir()
    (g_sym / "escape").symlink_to(ext_secret)
    with pytest.raises(UriError, match="symlinks"):
        fs2.put(str(g_sym / "**/*.txt"), "dataset://acme/eval/dev/leak", recursive=True)
    assert not fs2.exists("dataset://acme/eval/dev/leak")

    one_sub = tmp_path / "one_sub"
    (one_sub / "sub").mkdir(parents=True)
    (one_sub / "sub" / "only.txt").write_bytes(b"nested")
    fs2.put(str(one_sub / "*"), "dataset://acme/eval/dev/nest_slash/", recursive=True)
    assert fs2.cat("dataset://acme/eval/dev/nest_slash/sub/only.txt") == b"nested"

    fs.put(one_dir / "only.txt", "branched://ds/sub/?at=branch:feature")
    assert fs.cat("branched://ds/sub/only.txt?at=branch:feature") == b"only"

    # Cover remaining put / put_file edge validation branches
    with pytest.raises(ValueError, match="maxdepth"):
        fs2.put(one_dir, "dataset://acme/eval/dev/bad", maxdepth=0)
    with pytest.raises(FileNotFoundError):
        fs2.put(tmp_path / "does_not_exist.txt", "dataset://acme/eval/dev/missing.txt")
    with pytest.raises(FileNotFoundError):
        fs2.put([str(tmp_path / "does_not_exist.txt")], ["dataset://acme/eval/dev/missing.txt"])
    fs2.put_file(one_dir, "dataset://acme/eval/dev/ignored_dir")
    fs2.put_file(one_dir / "only.txt", "dataset://acme/eval/dev/putfile/only.txt")
    assert fs2.cat("dataset://acme/eval/dev/putfile/only.txt") == b"only"
    pinned_pf = fs2.pin("dataset://acme/eval/dev/putfile/only.txt")
    with pytest.raises(UriError, match="fixed version"):
        fs2.put_file(one_dir / "only.txt", pinned_pf)
    from provcat import parse

    with pytest.raises(UriError, match="symlinks"):
        fs2._upload_file(sym, parse("dataset://acme/eval/dev/bad/sym.txt"))
    # Symlinked glob base
    sym_base = tmp_path / "sym_base"
    sym_base.symlink_to(one_dir)
    with pytest.raises(UriError, match="symlinks"):
        fs2.put(str(sym_base / "*.txt"), "dataset://acme/eval/dev/bad_base/")
    # Non-recursive directory glob skips subdirectories; maxdepth on glob skips deeper files
    fs2.put(str(g_depth / "*"), "dataset://acme/eval/dev/nonrec_glob", recursive=False)
    assert fs2.exists("dataset://acme/eval/dev/nonrec_glob/top.txt")
    assert not fs2.exists("dataset://acme/eval/dev/nonrec_glob/b/mid.txt")
    fs2.put(str(g_depth / "**/*"), "dataset://acme/eval/dev/glob_md1", recursive=True, maxdepth=1)
    assert not fs2.exists("dataset://acme/eval/dev/glob_md1/b/mid.txt")
    # List containing a directory with recursive=True, empty glob, mismatched rpath list, pinned list target
    fs2.put([str(one_sub)], "dataset://acme/eval/dev/list_dir", recursive=True)
    assert fs2.cat("dataset://acme/eval/dev/list_dir/sub/only.txt") == b"nested"
    fs2.put(str(tmp_path / "no_match_*.xyz"), "dataset://acme/eval/dev/empty_glob/")
    with pytest.raises(ValueError, match="rpath list length"):
        fs2.put([str(one_dir / "only.txt"), str(tree / "top.txt")], ["dataset://acme/eval/dev/only1.txt"])
    with pytest.raises(UriError, match="fixed version"):
        fs2.put([str(one_dir / "only.txt")], [pinned_pf])
