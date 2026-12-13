"""Tests for the provcat Cache ABC and custom cache injection into Catalog and Store drivers."""

from __future__ import annotations

import contextlib
import shutil
from collections.abc import Callable, Iterable, Iterator
from pathlib import Path

import pytest

from provcat import Cache, Catalog, ConfigError, LocalCache, parse
from provcat.cache import snapshot as cache_snapshot
from provcat.cache import tree_digest
from provcat.stores.local import LocalStore


class MemoryBackedCache(Cache):
    """Custom Cache subclass that stores files under a private directory without inheriting LocalCache."""

    def __init__(self, base: Path) -> None:
        self._base = base
        self._versions: dict[tuple[str, tuple[str, ...]], str] = {}
        self._folders: dict[tuple[str, tuple[str, ...]], str] = {}
        self._refs: dict[tuple[str, tuple[str, ...]], str] = {}
        self.snapshot_calls: list[tuple[Path, str]] = []

    def path(self, store: str, key: Iterable[str]) -> Path:
        return self._base.joinpath("data", store, *key)

    def get(self, store: str, key: list[str], version: str | None) -> Path | None:
        p = self.path(store, key)
        recorded = self._versions.get((store, tuple(key)))
        if not p.is_file() or recorded is None:
            return None
        if version is not None and recorded != version:
            return None
        return p

    def put(
        self,
        store: str,
        key: list[str],
        fill: Callable[[Path], str | None],
        version: str | None = None,
    ) -> Path:
        p = self.path(store, key)
        p.parent.mkdir(parents=True, exist_ok=True)
        got = fill(p) or version
        assert got is not None
        self._versions[(store, tuple(key))] = got
        return p

    def folder_done(self, store: str, key: list[str], version: str | None) -> Path | None:
        p = self.path(store, key)
        recorded = self._folders.get((store, tuple(key)))
        if not p.is_dir() or recorded is None:
            return None
        if version is not None and recorded != version:
            return None
        return p

    def covered(self, store: str, key: list[str], version: str, min_len: int) -> Path | None:
        p = self.path(store, key)
        if not p.exists():
            return None
        for n in range(len(key), min_len - 1, -1):
            if self.folder_done(store, key[:n], version):
                return p
        return None

    def mark_folder(self, store: str, key: list[str], version: str) -> None:
        self._folders[(store, tuple(key))] = version

    def unmark_folder(self, store: str, key: list[str]) -> None:
        self._folders.pop((store, tuple(key)), None)

    def prune(self, store: str, key: list[str], keep: set[tuple[str, ...]]) -> None:
        base = self.path(store, key)
        if not base.is_dir():
            return
        for f in sorted(base.rglob("*"), reverse=True):
            rel = f.relative_to(base).parts
            if f.is_file() and rel not in keep:
                f.unlink()
                self._versions.pop((store, tuple(key) + rel), None)
            elif f.is_dir() and not any(f.iterdir()):
                f.rmdir()

    @contextlib.contextmanager
    def lock(self, store: str, key: list[str]) -> Iterator[None]:
        yield

    def install_folder(
        self,
        store: str,
        key: list[str],
        version: str,
        fill: Callable[[Path], None],
    ) -> Path:
        dest = self.path(store, key)
        if dest.exists():
            shutil.rmtree(dest)
        dest.mkdir(parents=True, exist_ok=True)
        fill(dest)
        self.mark_folder(store, key, version)
        return dest

    def get_ref(self, store: str, name: list[str]) -> str | None:
        return self._refs.get((store, tuple(name)))

    def set_ref(self, store: str, name: list[str], value: str) -> None:
        self._refs[(store, tuple(name))] = value

    def snapshot(self, src: Path, name: str) -> tuple[Path, str]:
        self.snapshot_calls.append((src, name))
        digest = tree_digest(src)
        dest = self._base / "snaps" / digest / name
        if not dest.exists():
            dest.parent.mkdir(parents=True, exist_ok=True)
            if src.is_dir():
                shutil.copytree(src, dest)
            else:
                shutil.copyfile(src, dest)
        return dest, digest


def test_local_cache_is_cache_subclass(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    lc = LocalCache(tmp_path / "lc")
    assert isinstance(lc, Cache)
    src = tmp_path / "hello.txt"
    src.write_text("hello world\n", encoding="utf-8")
    p1, d1 = cache_snapshot(lc, src, "hello.txt")
    p2, d2 = lc.snapshot(src, "hello.txt")
    assert p1 == p2
    assert d1 == d2

    # Tampered snapshot is detected and replaced cleanly.
    p1.chmod(0o644)
    p1.write_text("tampered\n", encoding="utf-8")
    p3, d3 = lc.snapshot(src, "hello.txt")
    assert p3 == p1 and d3 == d1
    assert p3.read_text(encoding="utf-8") == "hello world\n"

    # OSError during tmpdir creation or clone surfaces as StoreError.
    from provcat.errors import StoreError

    with pytest.raises(StoreError, match="cannot write a snapshot of"):
        lc.snapshot(tmp_path / "missing-file.txt", "missing.txt")

    def _boom_tmpdir() -> Path:
        raise OSError("disk full")

    monkeypatch.setattr(lc, "_tmpdir", _boom_tmpdir)
    with pytest.raises(StoreError, match="cannot write a snapshot in the cache"):
        lc.snapshot(src, "hello.txt")


def test_catalog_accepts_custom_cache_and_rejects_both_cache_and_cache_root(tmp_path: Path) -> None:
    custom = MemoryBackedCache(tmp_path / "custom-cache")
    assert not isinstance(custom, LocalCache)
    assert isinstance(custom, Cache)

    with pytest.raises(ConfigError, match="cache or cache_root"):
        Catalog({}, cache=custom, cache_root=tmp_path / "other")

    data_dir = tmp_path / "data"
    data_dir.mkdir()
    doc = data_dir / "report.txt"
    doc.write_text("Q4 revenue: 42M\n", encoding="utf-8")

    cat = Catalog(
        {
            "stores": {"local": {"driver": "file", "root": str(tmp_path)}},
            "schemes": {"data": {"parts": ["org"], "rest": "path", "target": "local:///data/{path}"}},
        },
        cache=custom,
    )
    assert cat.cache is custom

    snap = cat.snapshot("data://acme/report.txt")
    assert snap.digest == tree_digest(doc)
    assert snap.path.read_text(encoding="utf-8") == "Q4 revenue: 42M\n"
    assert len(custom.snapshot_calls) == 1

    # Module-level snapshot() delegates to Cache.snapshot() without touching LocalCache internals.
    snap_path, snap_digest = cache_snapshot(custom, doc, "report.txt")
    assert snap_path == snap.path
    assert snap_digest == snap.digest

    # LocalStore commit + snapshot through custom Cache exercises Cache methods on a real Store driver.
    store = LocalStore("local", {"root": str(tmp_path)})
    committed = store.commit(parse("local:///data"), "initial commit")
    pinned_uri = parse(f"local:///data/report.txt?at={committed.selector}")
    fetched = store.fetch(pinned_uri, custom)
    assert fetched.read_text(encoding="utf-8") == "Q4 revenue: 42M\n"
