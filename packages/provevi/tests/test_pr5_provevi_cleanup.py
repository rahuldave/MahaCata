"""Unit tests for PR 5 provevi hardening and cleanup fixes."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from provcat import Catalog
from provevi import (
    EvidenceError,
    FolderRecord,
    ProveviError,
    QueryableEvidenceStore,
    SqliteStore,
    elo_ratings_from_votes,
    read_bundle_file,
    verify_run,
)
from provevi._cli_ops import _normalize_rel_path
from provevi.cli import main as prove_main
from provevi.store import _safe_local_payload_path


class _PaddedSurfaceStore(QueryableEvidenceStore):
    """Minimal QueryableEvidenceStore stub returning padded and non-string surface values."""

    def __init__(self, rows: dict[str, dict[str, Any]]) -> None:
        self._rows = rows

    def open_run(self, run_id: str, folder: Path) -> Any:
        raise NotImplementedError

    def read_run(self, run_id: str, folder: Path | None = None) -> Any:
        raise NotImplementedError

    def list_runs(self) -> list[str]:
        return sorted(self._rows)

    def open_writable(self) -> QueryableEvidenceStore:
        return self

    def run(self, run_id: str) -> dict[str, Any] | None:
        return self._rows.get(run_id)

    def runs_reading(self, uri: str) -> list[str]:
        return []

    def runs_of_experiment(self, experiment: str) -> list[str]:
        return []

    def runs_of_experiments(self, experiments: Any) -> list[str]:
        return []

    def runs_of_project(self, project: str) -> list[str]:
        return []

    def runs_of_app(self, app: str) -> list[str]:
        return []

    def runs_of_session(self, session_id: str) -> list[str]:
        return []

    def runs_of_profile(self, profile_uri: str) -> list[str]:
        return []

    def runs_of_model(self, model_uri: str, **_kw: Any) -> dict[str, list[str]]:
        return {"exact_uri": [], "pinned_model_id": []}

    def runs_of_agent(self, agent: str, version: str | None = None) -> list[str]:
        return []

    def runs_of_agent_uri(self, agent_uri: str) -> list[str]:
        return []

    def runs_of_span(self, span_id: str) -> list[str]:
        return []

    def model_usage(self, run_ids: Any) -> dict[str, Any]:
        return {"run_count": 0, "call_count": 0, "cost_usd": 0.0}

    def experiments(self, **_kw: Any) -> list[dict[str, Any]]:
        return []

    def experiment(self, uri: str) -> dict[str, Any] | None:
        return None

    def comparable_experiments(self, uri: str) -> list[dict[str, Any]]:
        return []

    def agents(self) -> list[dict[str, Any]]:
        return []

    def agent(self, name: str) -> dict[str, Any] | None:
        return None

    def access(self, run_id: str) -> list[dict[str, Any]]:
        return []

    def inputs(self, run_id: str) -> list[dict[str, Any]]:
        return []

    def child_runs(self, run_id: str) -> list[str]:
        return []

    def assessments(self, **_kw: Any) -> list[dict[str, Any]]:
        return []

    def assessment_target(self, assessment_id: str) -> tuple[str, str] | None:
        return None

    def record_assessment(self, **_kw: Any) -> str:
        raise NotImplementedError

    def delete_assessment(self, assessment_id: str) -> bool:
        return False

    def pairwise_votes(self, **_kw: Any) -> list[dict[str, Any]]:
        return []

    def record_pairwise(self, **_kw: Any) -> str:
        raise NotImplementedError

    def elo_ratings(self, **_kw: Any) -> list[dict[str, Any]]:
        return []

    def summary(self, **_kw: Any) -> dict[str, Any]:
        return {}


def test_store_payload_guards_and_padded_surface_fallback(tmp_path: Path) -> None:
    """Cover NUL byte guard, FolderRecord.payload_digest symlink rejection, and stripped surface fallback."""
    ev_dir = tmp_path / "run-1" / "evidence"
    payloads = ev_dir / "payloads"
    payloads.mkdir(parents=True)
    secret = tmp_path / "secret.txt"
    secret.write_text("top-secret", encoding="utf-8")
    (payloads / "good").write_bytes(b"abc")
    (payloads / "link").symlink_to(secret)

    assert _safe_local_payload_path(payloads, "bad\x00name") is None

    rec = FolderRecord(ev_dir)
    assert rec.payload_digest("good") is not None
    assert rec.payload_digest("link") is None
    assert rec.payload_digest("../secret.txt") is None

    stub = _PaddedSurfaceStore(
        {
            "run-a": {"surface": " react_app ", "started_at": "2026-12-01T00:00:00Z"},
            "run-b": {"surface": 123, "started_at": "2026-12-01T00:00:01Z"},
        }
    )
    assert stub.runs_of_surface("react_app") == ["run-a"]


def test_sqlite_null_folder_and_nul_payload_bytes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Cover SqliteStore.run_folder NULL folder guard and SqliteRecord.payload_bytes NUL guard."""
    db_path = tmp_path / "evidence.db"
    store = SqliteStore(db_path, create=True)
    import sqlite3

    conn = sqlite3.connect(db_path)
    conn.execute(
        "INSERT INTO provevi_runs (run_id, status, started_at, folder) VALUES (?, ?, ?, ?)",
        ("run-null-folder", "completed", "2026-12-01T00:00:00Z", str(tmp_path / "run-null-folder" / "evidence")),
    )
    conn.commit()
    conn.close()

    rec = store.read_run("run-null-folder")
    assert rec.payload_bytes("bad\x00name") is None

    monkeypatch.setattr(store, "_query", lambda *_a, **_k: [(None,)])
    assert store.run_folder("run-null-folder") is None


def test_checks_unpinned_bundle_directory_and_store_error(tmp_path: Path) -> None:
    """Cover read_bundle_file unpinned/dir checks and verify_run handling ProveviError from store.run()."""
    root = tmp_path / "store"
    (root / "bundle" / "sub").mkdir(parents=True)
    (root / "bundle" / "sub" / "x.txt").write_text("hi", encoding="utf-8")
    cat = Catalog({"stores": {"loc": {"driver": "file", "root": str(root)}}}, cache_root=tmp_path / "cache")
    pinned = str(cat.commit("loc:///bundle", "seed"))

    with pytest.raises(EvidenceError, match="not pinned"):
        read_bundle_file(cat, "loc:///bundle", "output/response.txt")
    assert read_bundle_file(cat, pinned, "sub") is None

    class _BoomStore(_PaddedSurfaceStore):
        def run(self, run_id: str) -> dict[str, Any] | None:
            raise ProveviError("corrupt database")

    res = verify_run(tmp_path / "missing-run", store=_BoomStore({}), catalog=cat)
    assert not res.ok
    assert any("corrupt database" in p for p in res.problems)


def test_evals_group_by_validation_cli_store_overrides_and_rel_path(tmp_path: Path) -> None:
    """Cover elo_ratings_from_votes group_by guard, prove subcommand --store flags, and _normalize_rel_path."""
    store = SqliteStore(tmp_path / "evidence.db", create=True)
    with pytest.raises(ProveviError, match="group_by must be one of"):
        elo_ratings_from_votes(store, [], group_by="invalid")

    with pytest.raises(ProveviError, match="invalid output path"):
        _normalize_rel_path("a\\b.txt")
    with pytest.raises(ProveviError, match="invalid output path"):
        _normalize_rel_path("a\x00b.txt")

    store_uri = f"sqlite:///{tmp_path / 'evidence.db'}"
    assert prove_main(["agents", "--store", store_uri]) == 0
    assert prove_main(["assess", "list", "--store", store_uri, "--json"]) == 0
    assert prove_main(["pairwise", "list", "--store", store_uri, "--json"]) == 0
    assert prove_main(["elo", "--store", store_uri, "--json"]) == 0
    assert prove_main(["summary", "--store", store_uri, "--json"]) == 0
