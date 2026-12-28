"""Tests for provevi SQLite Schema v9 (surface column, backfill, tamper detection, and fallback query)."""

from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Any

import pytest

from provevi import EvidenceEvent, QueryableEvidenceStore, SqliteStore, sha256_bytes
from provevi.sqlite import MIGRATIONS, SCHEMA_VERSION, connect, derive


def _write_run(
    store: SqliteStore,
    runs_root: Path,
    run_id: str,
    *,
    started_at: str,
    surface: str | None = None,
    session_id: str | None = None,
) -> None:
    """Write a minimal sealed run with optional surface and session_id into store."""
    ev_dir = runs_root / run_id / "evidence"
    ev_dir.mkdir(parents=True, exist_ok=True)
    writer = store.open_run(run_id, ev_dir)
    created_data: dict[str, object] = {
        "org": "acme",
        "domain": "benefits",
        "env": "staging",
        "mode": "lenient",
    }
    if surface is not None:
        created_data["surface"] = surface
    if session_id is not None:
        created_data["session_id"] = session_id
    ev1 = EvidenceEvent(
        run_id=run_id,
        seq=0,
        time=started_at,
        type="run_created",
        component="Runner",
        actor="alice",
        data=created_data,
        prev=None,
    )
    line1 = ev1.line()
    writer.append(line1)
    ev2 = EvidenceEvent(
        run_id=run_id,
        seq=1,
        time=started_at,
        type="run_completed",
        component="Runner",
        actor="alice",
        data={"status": "completed"},
        prev=sha256_bytes(line1.encode("utf-8")),
    )
    line2 = ev2.line()
    writer.append(line2)
    events_bytes = (ev_dir / "events.jsonl").read_bytes()
    writer.seal(
        {
            "run_id": run_id,
            "events_sha256": sha256_bytes(events_bytes),
            "event_count": 2,
            "status": "completed",
        }
    )


def test_v9_schema_records_and_queries_surface_chronologically(tmp_path: Path) -> None:
    """Runs sharing a surface are persisted in provevi_runs and ordered chronologically."""
    assert SCHEMA_VERSION == 10
    store = SqliteStore(tmp_path / "evidence.db", create=True)
    _write_run(store, tmp_path, "run-001", started_at="2026-12-10T01:00:00Z", surface="react_app")
    _write_run(store, tmp_path, "run-002", started_at="2026-12-10T02:00:00Z", surface="cli")
    _write_run(store, tmp_path, "run-003", started_at="2026-12-10T03:00:00Z", surface="react_app")
    _write_run(store, tmp_path, "run-004", started_at="2026-12-10T04:00:00Z")

    r1 = store.run("run-001")
    assert r1 is not None and r1["surface"] == "react_app"
    r4 = store.run("run-004")
    assert r4 is not None and r4["surface"] is None
    assert store.runs_of_surface("react_app") == ["run-001", "run-003"]
    assert store.runs_of_surface("cli") == ["run-002"]
    assert store.runs_of_surface("missing") == []
    assert store.runs_of_surface("   ") == []


def test_v8_to_v9_migration_backfills_surface_and_preserves_check(tmp_path: Path) -> None:
    """Opening a v8 database migrates to v9, backfills surface from run_created, and passes problems()."""
    db = tmp_path / "v8.db"
    conn = connect(db)
    try:
        for ver in range(1, 9):
            for step in MIGRATIONS[ver]:
                if isinstance(step, str):
                    conn.executescript(step)
                else:
                    step(conn)
            conn.execute("INSERT OR REPLACE INTO provevi_meta (key, value) VALUES ('schema_version', ?)", (str(ver),))
        conn.commit()

        def _seed_v8_run(rid: str, raw_surface: Any, *, corrupt_line: bool = False) -> None:
            ev_dir = tmp_path / rid / "evidence"
            ev_dir.mkdir(parents=True)
            data: dict[str, Any] = {"org": "acme", "domain": "benefits", "env": "staging", "mode": "lenient"}
            if raw_surface is not None:
                data["surface"] = raw_surface
            ev1 = EvidenceEvent(
                run_id=rid,
                seq=0,
                time="2026-12-10T01:00:00Z",
                type="run_created",
                component="Runner",
                actor="alice",
                data=data,
                prev=None,
            )
            from provevi.events import canonical

            l1 = "not-json" if corrupt_line else ev1.line()
            (ev_dir / "events.jsonl").write_text(l1 + "\n", encoding="utf-8")
            conn.execute(
                "INSERT INTO provevi_runs (run_id, org, domain, env, actor, mode, started_at, status, folder) "
                "VALUES (?, 'acme', 'benefits', 'staging', 'alice', 'lenient', '2026-12-10T01:00:00Z', 'open', ?)",
                (rid, str(ev_dir)),
            )
            conn.execute(
                "INSERT INTO provevi_run_params (run_id, key, value) VALUES (?, 'mode', ?)",
                (rid, canonical("lenient")),
            )
            conn.execute(
                "INSERT INTO provevi_events (run_id, seq, time, type, component, actor, data, confidence, line) "
                "VALUES (?, 0, '2026-12-10T01:00:00Z', 'run_created', 'Runner', 'alice', ?, 'observed', ?)",
                (rid, canonical(data), l1),
            )

        _seed_v8_run("run-surf-1", "react_app")
        _seed_v8_run("run-surf-pad", "  cli  ")
        _seed_v8_run("run-surf-blank", "   ")
        _seed_v8_run("run-surf-none", None)
        _seed_v8_run("run-surf-corrupt", "api", corrupt_line=True)
        conn.commit()
    finally:
        conn.close()

    migrated = SqliteStore(db, create=True)
    assert migrated.runs_of_surface("react_app") == ["run-surf-1"]
    assert migrated.runs_of_surface("cli") == ["run-surf-pad"]
    assert (migrated.run("run-surf-1") or {})["surface"] == "react_app"
    assert (migrated.run("run-surf-pad") or {})["surface"] == "cli"
    assert (migrated.run("run-surf-blank") or {})["surface"] is None
    assert (migrated.run("run-surf-none") or {})["surface"] is None
    assert (migrated.run("run-surf-corrupt") or {})["surface"] is None
    assert migrated.read_run("run-surf-1").problems() == []


def test_v9_surface_tamper_detected_by_record_check(tmp_path: Path) -> None:
    """Mutating provevi_runs.surface without altering events.jsonl fails SqliteRecord.problems()."""
    db = tmp_path / "tamper.db"
    store = SqliteStore(db, create=True)
    _write_run(store, tmp_path, "run-tamper", started_at="2026-12-10T01:00:00Z", surface="react_app")
    conn = sqlite3.connect(db)
    try:
        conn.execute("UPDATE provevi_runs SET surface = ? WHERE run_id = ?", ("cli", "run-tamper"))
        conn.commit()
    finally:
        conn.close()
    problems = store.read_run("run-tamper").problems()
    assert any("surface" in p for p in problems)


@pytest.mark.parametrize("bad_meta", ["", "   ", 123, ["cli"], {"s": "cli"}])
def test_derive_ignores_empty_or_non_string_surface(bad_meta: object) -> None:
    """derive() maps blank or non-string surface values on run_created to None."""
    ev = EvidenceEvent(
        run_id="run-bad-surf",
        seq=0,
        time="2026-12-10T01:00:00Z",
        type="run_created",
        component="Runner",
        actor="alice",
        data={"org": "acme", "domain": "d", "env": "dev", "surface": bad_meta},
        prev=None,
    )
    assert derive(ev, None, False)["run"]["surface"] is None


def test_queryable_evidence_store_default_runs_of_surface_fallback() -> None:
    """Concrete QueryableEvidenceStore.runs_of_surface() filters and sorts runs by started_at."""
    rows = {
        "r2": {"run_id": "r2", "surface": "cli", "started_at": "2026-12-10T02:00:00Z"},
        "r1": {"run_id": "r1", "surface": "cli", "started_at": "2026-12-10T01:00:00Z"},
        "r3": {"run_id": "r3", "surface": "api", "started_at": "2026-12-10T01:30:00Z"},
    }

    class _Stub:
        def list_runs(self) -> list[str]:
            return list(rows)

        def run(self, run_id: str) -> dict | None:
            return rows.get(run_id)

    stub: Any = _Stub()
    assert QueryableEvidenceStore.runs_of_surface(stub, "cli") == ["r1", "r2"]
    assert QueryableEvidenceStore.runs_of_surface(stub, "api") == ["r3"]
    assert QueryableEvidenceStore.runs_of_surface(stub, "  ") == []
