"""Tests for provevi SQLite Schema v8 (session_id column, backfill, tamper detection and live visibility)."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest

from provevi import EvidenceEvent, SqliteStore, sha256_bytes, shown_at
from provevi.sqlite import SCHEMA_VERSION, derive


def _write_run(
    store: SqliteStore,
    runs_root: Path,
    run_id: str,
    *,
    started_at: str,
    session_id: str | None = None,
    surface: str | None = None,
) -> None:
    """Write a minimal sealed run with optional session_id and surface into store."""
    ev_dir = runs_root / run_id / "evidence"
    ev_dir.mkdir(parents=True, exist_ok=True)
    writer = store.open_run(run_id, ev_dir)
    created_data: dict[str, object] = {
        "org": "acme",
        "domain": "benefits",
        "env": "staging",
        "mode": "lenient",
    }
    if session_id is not None:
        created_data["session_id"] = session_id
    if surface is not None:
        created_data["surface"] = surface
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
    manifest = {
        "run_id": run_id,
        "events_sha256": sha256_bytes(events_bytes),
        "event_count": 2,
        "status": "completed",
    }
    writer.seal(manifest)


def test_v8_schema_records_and_queries_session_runs_chronologically(tmp_path: Path) -> None:
    """Runs sharing a session_id are persisted in provevi_runs and ordered chronologically."""
    assert SCHEMA_VERSION == 10
    db = tmp_path / "evidence.db"
    store = SqliteStore(db, create=True)

    _write_run(
        store, tmp_path, "run-001", started_at="2026-12-10T01:00:00Z", session_id="sess-alpha", surface="react_app"
    )
    _write_run(store, tmp_path, "run-002", started_at="2026-12-10T02:00:00Z", session_id="sess-beta")
    _write_run(store, tmp_path, "run-003", started_at="2026-12-10T03:00:00Z", session_id="sess-alpha")

    r1 = store.run("run-001")
    assert r1 is not None
    assert r1["session_id"] == "sess-alpha"
    assert store.runs_of_session("sess-alpha") == ["run-001", "run-003"]
    assert store.runs_of_session("sess-beta") == ["run-002"]
    assert store.runs_of_session("sess-missing") == []
    assert store.runs_of_session("   ") == []


def test_v7_to_v8_migration_backfills_session_id_and_preserves_check(tmp_path: Path) -> None:
    """Opening a v7 database migrates to v8, backfills session_id from run_created and passes problems()."""
    from provevi.sqlite import MIGRATIONS, connect

    db = tmp_path / "v7.db"
    conn = connect(db)
    try:
        for ver in range(1, 8):
            for step in MIGRATIONS[ver]:
                if isinstance(step, str):
                    conn.executescript(step)
                else:
                    step(conn)
            conn.execute("INSERT OR REPLACE INTO provevi_meta (key, value) VALUES ('schema_version', ?)", (str(ver),))
        conn.commit()
        ev_dir = tmp_path / "run-mig-1" / "evidence"
        ev_dir.mkdir(parents=True)
        ev1 = EvidenceEvent(
            run_id="run-mig-1",
            seq=0,
            time="2026-12-10T01:00:00Z",
            type="run_created",
            component="Runner",
            actor="alice",
            data={"org": "acme", "domain": "benefits", "env": "staging", "mode": "lenient", "session_id": "sess-mig"},
            prev=None,
        )
        l1 = ev1.line()
        ev2 = EvidenceEvent(
            run_id="run-mig-1",
            seq=1,
            time="2026-12-10T01:00:01Z",
            type="run_completed",
            component="Runner",
            actor="alice",
            data={"status": "completed"},
            prev=sha256_bytes(l1.encode("utf-8")),
        )
        l2 = ev2.line()
        (ev_dir / "events.jsonl").write_text(l1 + "\n" + l2 + "\n", encoding="utf-8")
        conn.execute(
            "INSERT INTO provevi_runs (run_id, org, domain, env, actor, status, started_at, ended_at, mode, folder) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                "run-mig-1",
                "acme",
                "benefits",
                "staging",
                "alice",
                "completed",
                "2026-12-10T01:00:00Z",
                "2026-12-10T01:00:01Z",
                "lenient",
                str(ev_dir),
            ),
        )
        from provevi.events import canonical

        for ev, line in ((ev1, l1), (ev2, l2)):
            conn.execute(
                "INSERT INTO provevi_events (run_id, seq, time, type, component, actor, confidence, data, prev, line) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    ev.run_id,
                    ev.seq,
                    ev.time,
                    ev.type,
                    ev.component,
                    ev.actor,
                    ev.confidence,
                    canonical(ev.data),
                    ev.prev,
                    line,
                ),
            )
        conn.execute(
            "INSERT INTO provevi_run_params (run_id, key, value) VALUES (?, ?, ?)",
            ("run-mig-1", "mode", canonical("lenient")),
        )
        # Insert runs with padded/blank session_id to cover backfill normalization.
        for extra_rid, extra_sid, started in (
            ("run-mig-pad", " sess-pad ", "2026-12-10T01:30:00Z"),
            ("run-mig-blank", "   ", "2026-12-10T01:45:00Z"),
        ):
            extra_dir = tmp_path / extra_rid / "evidence"
            extra_dir.mkdir(parents=True)
            e1 = EvidenceEvent(
                run_id=extra_rid,
                seq=0,
                time=started,
                type="run_created",
                component="Runner",
                actor="alice",
                data={
                    "org": "acme",
                    "domain": "benefits",
                    "env": "staging",
                    "mode": "lenient",
                    "session_id": extra_sid,
                },
                prev=None,
            )
            el1 = e1.line()
            e2 = EvidenceEvent(
                run_id=extra_rid,
                seq=1,
                time=started,
                type="run_completed",
                component="Runner",
                actor="alice",
                data={"status": "completed"},
                prev=sha256_bytes(el1.encode("utf-8")),
            )
            el2 = e2.line()
            (extra_dir / "events.jsonl").write_text(el1 + "\n" + el2 + "\n", encoding="utf-8")
            conn.execute(
                "INSERT INTO provevi_runs "
                "(run_id, org, domain, env, actor, status, started_at, ended_at, mode, folder) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    extra_rid,
                    "acme",
                    "benefits",
                    "staging",
                    "alice",
                    "completed",
                    started,
                    started,
                    "lenient",
                    str(extra_dir),
                ),
            )
            for ev, line in ((e1, el1), (e2, el2)):
                conn.execute(
                    "INSERT INTO provevi_events "
                    "(run_id, seq, time, type, component, actor, confidence, data, prev, line) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        ev.run_id,
                        ev.seq,
                        ev.time,
                        ev.type,
                        ev.component,
                        ev.actor,
                        ev.confidence,
                        canonical(ev.data),
                        ev.prev,
                        line,
                    ),
                )
            conn.execute(
                "INSERT INTO provevi_run_params (run_id, key, value) VALUES (?, ?, ?)",
                (extra_rid, "mode", canonical("lenient")),
            )
        conn.execute(
            "INSERT INTO provevi_runs (run_id, org, domain, env, actor, status, started_at, folder) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (
                "run-mig-2",
                "acme",
                "benefits",
                "staging",
                "alice",
                "completed",
                "2026-12-10T02:00:00Z",
                str(tmp_path / "r2"),
            ),
        )
        conn.execute(
            "INSERT INTO provevi_runs (run_id, org, domain, env, actor, status, started_at, folder) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (
                "run-corrupt",
                "acme",
                "benefits",
                "staging",
                "alice",
                "completed",
                "2026-12-10T03:00:00Z",
                str(tmp_path / "rc"),
            ),
        )
        conn.execute(
            "INSERT INTO provevi_events (run_id, seq, time, type, component, actor, confidence, data, line) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            ("run-corrupt", 0, "2026-01-01T00:00:00Z", "run_created", "Runner", "alice", "observed", "{not-json", "{}"),
        )
        conn.commit()
    finally:
        conn.close()

    migrated = SqliteStore(db, create=True)
    assert migrated.runs_of_session("sess-mig") == ["run-mig-1"]
    assert migrated.runs_of_session("sess-pad") == ["run-mig-pad"]
    assert migrated.run("run-mig-1")["session_id"] == "sess-mig"
    assert migrated.run("run-mig-pad")["session_id"] == "sess-pad"
    assert migrated.run("run-mig-blank")["session_id"] is None
    assert migrated.run("run-mig-2")["session_id"] is None
    assert migrated.run("run-corrupt")["session_id"] is None
    assert migrated.read_run("run-mig-1").problems() == []
    assert migrated.read_run("run-mig-pad").problems() == []
    assert migrated.read_run("run-mig-blank").problems() == []


def test_v8_session_id_tamper_detected_by_record_check(tmp_path: Path) -> None:
    """Mutating provevi_runs.session_id without altering events.jsonl fails SqliteRecord.check()."""
    db = tmp_path / "tamper.db"
    store = SqliteStore(db, create=True)
    _write_run(store, tmp_path, "run-tamper", started_at="2026-12-10T01:00:00Z", session_id="sess-real")

    ev_list = [EvidenceEvent.from_line(line) for line in store.read_run("run-tamper").lines()]
    derived = derive(ev_list[0], ev_list[-1], True)
    assert derived["run"]["session_id"] == "sess-real"
    assert store.read_run("run-tamper").problems() == []

    conn = sqlite3.connect(db)
    try:
        conn.execute("UPDATE provevi_runs SET session_id = ? WHERE run_id = ?", ("sess-forged", "run-tamper"))
        conn.commit()
    finally:
        conn.close()

    problems = store.read_run("run-tamper").problems()
    assert any("session_id" in p for p in problems)


def test_live_shown_at_names_preserves_session_id_and_surface() -> None:
    """Visibility level 'names' preserves session_id and surface while stripping prompt bodies."""
    ev = EvidenceEvent(
        run_id="run-live-1",
        seq=1,
        time="2026-01-01T00:00:00Z",
        type="run_created",
        component="Runner",
        actor="alice",
        confidence="observed",
        data={
            "org": "acme",
            "domain": "benefits",
            "env": "staging",
            "session_id": "sess-123",
            "surface": "react_app",
            "spec": {"prompt": "secret user prompt"},
        },
    )
    shown = shown_at(ev, "names")
    assert shown is not None
    assert shown["data"]["session_id"] == "sess-123"
    assert shown["data"]["surface"] == "react_app"
    assert "spec" not in shown["data"]
    assert json.dumps(shown).find("secret user prompt") == -1


@pytest.mark.parametrize("bad_meta", [123, "   ", ""])
def test_derive_ignores_empty_or_non_string_session_id(bad_meta: object) -> None:
    """derive() maps blank or non-string session_id values on run_created to None."""
    ev = EvidenceEvent(
        run_id="run-bad-sid",
        seq=1,
        time="2026-01-01T00:00:00Z",
        type="run_created",
        component="Runner",
        actor="alice",
        confidence="observed",
        data={"org": "acme", "domain": "d", "env": "dev", "session_id": bad_meta},
    )
    assert derive(ev, None, False)["run"]["session_id"] is None
