"""Tests for provevi PayloadStore(ABC), FilePayloadStore, and QueryableEvidenceStore(EvidenceStore)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from provevi import (
    EvidenceEvent,
    EvidenceStore,
    FilePayloadStore,
    FileRunWriter,
    FileStore,
    FolderRecord,
    PayloadStore,
    ProveviError,
    QueryableEvidenceStore,
    RunNotFound,
    RunRecord,
    RunWriter,
    SqliteStore,
    sha256_bytes,
    verify_run,
)
from provevi.evals import elo_ratings_from_votes, run_model_name, summarize_eval_runs
from provevi.live import replay
from provevi.mlflow_copy import tracking_target
from provevi.telemetry import TelemetryPolicy


class MemoryPayloadStore(PayloadStore):
    """In-memory PayloadStore implementation proving no disk layout is required."""

    def __init__(self) -> None:
        self._blobs: dict[str, bytes] = {}

    def put(self, data: bytes | str) -> str:
        raw = data.encode("utf-8") if isinstance(data, str) else data
        digest = sha256_bytes(raw)
        self._blobs.setdefault(digest, raw)
        return digest

    def get(self, digest: str) -> bytes:
        if digest not in self._blobs:
            raise KeyError(digest)
        return self._blobs[digest]

    def names(self) -> list[str]:
        return sorted(self._blobs)


class MemoryRunRecord(RunRecord):
    """In-memory RunRecord backed by lists and a MemoryPayloadStore."""

    def __init__(self, raw_lines: list[str], manifest: dict[str, Any], payloads: MemoryPayloadStore) -> None:
        self._lines = list(raw_lines)
        self._manifest = manifest
        self._payloads = payloads

    def lines(self) -> list[str]:
        return list(self._lines)

    def manifest_bytes(self) -> bytes | None:
        return json.dumps(self._manifest).encode("utf-8")

    def payload_digest(self, name: str) -> str | None:
        try:
            return sha256_bytes(self._payloads.get(name))
        except KeyError:
            return None

    def payload_bytes(self, name: str) -> bytes | None:
        try:
            return self._payloads.get(name)
        except KeyError:
            return None

    def payload_files(self) -> tuple[set[str], list[str]]:
        return set(self._payloads.names()), []


class MemoryRunWriter(RunWriter):
    """Non-file RunWriter whose writes_local_files is False."""

    def __init__(self, payloads: MemoryPayloadStore) -> None:
        self.raw_lines: list[str] = []
        self.payloads = payloads
        self._manifest: dict[str, Any] = {}

    def append(self, line: str) -> None:
        self.raw_lines.append(line)

    def put_payload(self, data: bytes | str) -> str:
        return self.payloads.put(data)

    def get_payload(self, digest: str) -> bytes:
        return self.payloads.get(digest)

    def payload_names(self) -> list[str]:
        return self.payloads.names()

    def seal(self, manifest: dict) -> None:
        self._manifest = dict(manifest)

    def manifest(self) -> dict:
        return dict(self._manifest)


class MemoryQueryableStore(QueryableEvidenceStore):
    """Minimal in-memory QueryableEvidenceStore with zero SQLite files on disk."""

    def __init__(self) -> None:
        self._runs: dict[str, dict[str, Any]] = {}
        self._records: dict[str, MemoryRunRecord] = {}
        self._assessments: dict[str, dict[str, Any]] = {}
        self._votes: list[dict[str, Any]] = []

    def add_run(
        self,
        run_id: str,
        *,
        lines: list[str],
        manifest: dict[str, Any],
        payloads: MemoryPayloadStore,
        row: dict[str, Any],
    ) -> None:
        self._runs[run_id] = dict(row)
        self._records[run_id] = MemoryRunRecord(lines, manifest, payloads)

    def open_run(self, run_id: str, folder: Path) -> RunWriter:
        return MemoryRunWriter(MemoryPayloadStore())

    def read_run(self, run_id: str, folder: Path | None = None) -> RunRecord:
        if run_id not in self._records:
            raise RunNotFound(f"no run {run_id!r}")
        return self._records[run_id]

    def list_runs(self) -> list[str]:
        return sorted(self._runs)

    def open_writable(self) -> QueryableEvidenceStore:
        return self

    def runs_reading(self, uri: str) -> list[str]:
        return []

    def runs_of_experiment(self, experiment: str) -> list[str]:
        return sorted(self._runs)

    def runs_of_project(self, project: str) -> list[str]:
        return sorted(self._runs)

    def runs_of_app(self, app: str) -> list[str]:
        return []

    def runs_of_session(self, session_id: str) -> list[str]:
        return []

    def runs_of_profile(self, profile_uri: str) -> list[str]:
        return []

    def runs_of_model(
        self,
        model_uri: str,
        *,
        pinned_model_id: str | None = None,
        org: str | None = None,
        env: str | None = None,
    ) -> dict[str, list[str]]:
        return {"exact_uri": [], "pinned_model_id": []}

    def model_usage(self, run_ids: list[str] | tuple[str, ...]) -> dict[str, Any]:
        return {"run_count": len(run_ids), "call_count": 0, "cost_usd": 0.0}

    def runs_of_experiments(self, experiments: list[str] | tuple[str, ...]) -> list[str]:
        return sorted(self._runs)

    def runs_of_agent(self, agent: str, version: str | None = None) -> list[str]:
        return [rid for rid, r in sorted(self._runs.items()) if r.get("agent_id") == agent]

    def runs_of_agent_uri(self, agent_uri: str) -> list[str]:
        target = agent_uri.split("?", 1)[0].rstrip("/")
        matched = []
        for rid, rec in self._records.items():
            for line in rec.lines():
                ev = json.loads(line)
                if ev.get("type") == "run_created":
                    data = ev.get("data") or {}
                    if (data.get("agent_uri") or "").split("?", 1)[0].rstrip("/") == target:
                        matched.append(rid)
        return sorted(matched)

    def runs_of_span(self, span_id: str) -> list[str]:
        matched = []
        for rid, rec in self._records.items():
            for line in rec.lines():
                ev = json.loads(line)
                if (ev.get("data") or {}).get("span_id") == span_id:
                    matched.append(rid)
                    break
        return sorted(matched)

    def experiments(
        self, *, project: str | None = None, app: str | None = None, exp_type: str | None = None
    ) -> list[dict]:
        return []

    def comparable_experiments(self, experiment: str) -> list[dict]:
        return []

    def experiment(self, experiment: str) -> dict | None:
        return None

    def agents(self) -> list[dict]:
        return []

    def agent(self, agent: str) -> dict | None:
        return None

    def run(self, run_id: str) -> dict | None:
        return self._runs.get(run_id)

    def access(self, run_id: str) -> list[dict]:
        return []

    def inputs(self, run_id: str) -> list[dict]:
        return []

    def child_runs(self, run_id: str) -> list[str]:
        return []

    def record_assessment(
        self,
        *,
        target_kind: str,
        target_id: str,
        name: str,
        value: Any,
        rationale: str | None = None,
        source: str = "human",
        created_by: str | None = None,
        metadata: dict[str, Any] | None = None,
        assessment_id: str | None = None,
    ) -> dict[str, Any]:
        aid = assessment_id or f"asmt-{len(self._assessments) + 1:04d}"
        row = {
            "id": aid,
            "target_kind": target_kind,
            "target_id": target_id,
            "name": name,
            "value": value,
            "rationale": rationale,
            "source": source,
            "created_by": created_by,
            "created_at": "2026-01-01T00:00:00Z",
            "metadata": metadata or {},
        }
        self._assessments[aid] = row
        return row

    def assessments(
        self,
        *,
        run_id: str | None = None,
        target_kind: str | None = None,
        target_id: str | None = None,
        name: str | None = None,
        source: str | None = None,
        experiment: str | None = None,
    ) -> list[dict[str, Any]]:
        out = []
        for a in self._assessments.values():
            if target_kind and a["target_kind"] != target_kind:
                continue
            if target_id and a["target_id"] != target_id:
                continue
            if name and a["name"] != name:
                continue
            if source and a["source"] != source:
                continue
            out.append(a)
        return out

    def assessment_target(self, assessment_id: str) -> tuple[str, str] | None:
        a = self._assessments.get(assessment_id)
        return (a["target_kind"], a["target_id"]) if a else None

    def delete_assessment(self, assessment_id: str) -> bool:
        return self._assessments.pop(assessment_id, None) is not None

    def record_pairwise(
        self,
        *,
        question_key: str,
        run_a: str,
        run_b: str,
        winner: str,
        experiment: str | None = None,
        rationale: str | None = None,
        created_by: str | None = None,
        vote_id: str | None = None,
    ) -> dict[str, Any]:
        vid = vote_id or f"pair-{len(self._votes) + 1:04d}"
        row = {
            "id": vid,
            "question_key": question_key,
            "run_a": run_a,
            "run_b": run_b,
            "winner": winner,
            "experiment_id": experiment or "default",
            "rationale": rationale,
            "created_by": created_by,
            "created_at": "2026-01-01T00:00:00Z",
        }
        self._votes.append(row)
        return row

    def pairwise_votes(
        self,
        *,
        experiment: str | None = None,
        question_key: str | None = None,
        run_id: str | None = None,
    ) -> list[dict[str, Any]]:
        return list(self._votes)

    def elo_ratings(self, *, experiment: str | None = None, group_by: str = "agent") -> list[dict[str, Any]]:
        return elo_ratings_from_votes(self, self._votes, group_by=group_by)

    def summary(
        self,
        *,
        org: str | None = None,
        domain: str | None = None,
        env: str | None = None,
        project: str | None = None,
        app: str | None = None,
        experiment: str | None = None,
        actor: str | None = None,
    ) -> dict[str, Any]:
        return summarize_eval_runs(self, list(self._runs.values()), experiment=experiment)


def _signed_events(run_id: str, agent_uri: str, payload_sha: str) -> tuple[list[str], dict[str, Any]]:
    e1 = EvidenceEvent(
        run_id=run_id,
        seq=0,
        time="2026-01-01T00:00:00Z",
        type="run_created",
        component="test",
        actor="alice@acme.example",
        data={"agent_uri": agent_uri, "spec": {"model": "openai/gpt-4o-mini"}, "span_id": "span-root-1"},
        prev=None,
    )
    l1 = e1.line()
    h1 = sha256_bytes(l1.encode("utf-8"))
    e2 = EvidenceEvent(
        run_id=run_id,
        seq=1,
        time="2026-01-01T00:00:01Z",
        type="model_called",
        component="test",
        actor="alice@acme.example",
        data={"model": "openai/gpt-4o-mini", "span_id": "span-call-1"},
        payload=payload_sha,
        prev=h1,
    )
    l2 = e2.line()
    h2 = sha256_bytes(l2.encode("utf-8"))
    e3 = EvidenceEvent(
        run_id=run_id,
        seq=2,
        time="2026-01-01T00:00:02Z",
        type="run_completed",
        component="test",
        actor="alice@acme.example",
        data={},
        prev=h2,
    )
    l3 = e3.line()
    h3 = sha256_bytes(l3.encode("utf-8"))
    manifest = {
        "run_id": run_id,
        "events": 3,
        "last": h3,
        "payloads": [payload_sha],
        "complete": True,
        "problems": [],
    }
    return [l1, l2, l3], manifest


def test_payload_store_abc_and_file_payload_store(tmp_path: Path) -> None:
    fp = FilePayloadStore(tmp_path / "payloads")
    assert isinstance(fp, PayloadStore)
    assert fp.names() == []
    sha = fp.put("hello payload")
    assert fp.get(sha) == b"hello payload"
    assert fp.names() == [sha]

    mem = MemoryPayloadStore()
    writer = FileRunWriter(tmp_path / "ev", payloads=mem)
    assert writer.writes_local_files is True
    sha2 = writer.put_payload(b"in-memory-bytes")
    assert writer.get_payload(sha2) == b"in-memory-bytes"
    assert writer.payload_names() == [sha2]
    assert not (tmp_path / "ev" / "payloads").exists()
    writer.close()

    # Non-file RunWriter defaults to writes_local_files == False.
    mem_writer = MemoryRunWriter(mem)
    assert mem_writer.writes_local_files is False


def test_folder_and_sqlite_record_payload_bytes_reject_traversal_and_symlinks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ev_dir = tmp_path / "run-1" / "evidence"
    payloads = ev_dir / "payloads"
    payloads.mkdir(parents=True)
    secret = tmp_path / "secret.txt"
    secret.write_text("top-secret", encoding="utf-8")

    # Symlink file inside payloads/
    good_sha = sha256_bytes(b"ok")
    (payloads / good_sha).write_bytes(b"ok")
    sym_name = "a" * 64
    (payloads / sym_name).symlink_to(secret)

    rec = FolderRecord(ev_dir)
    assert rec.payload_bytes(good_sha) == b"ok"
    assert rec.payload_bytes("") is None
    assert rec.payload_bytes("../secret.txt") is None
    assert rec.payload_bytes("sub/file") is None
    assert rec.payload_bytes(sym_name) is None

    # Symlinked payloads/ directory
    sym_ev = tmp_path / "run-sym" / "evidence"
    sym_ev.mkdir(parents=True)
    (sym_ev / "payloads").symlink_to(payloads)
    assert FolderRecord(sym_ev).payload_bytes(good_sha) is None

    # SqliteStore + SqliteRecord hardening & new QueryableEvidenceStore methods
    db = tmp_path / "ev.db"
    store = SqliteStore(db, create=True)
    assert isinstance(store, QueryableEvidenceStore)
    assert store.storage_path() == db.resolve()
    assert store.storage_uri() == f"sqlite:///{db.resolve()}"
    assert FileStore(tmp_path).storage_path() is None
    assert FileStore(tmp_path).storage_uri() == "file"

    run_id = "run-20260101T000000Z-11111111"
    run_ev = tmp_path / run_id / "evidence"
    w = store.open_run(run_id, run_ev)
    assert w.writes_local_files is True
    p_sha = w.put_payload(json.dumps({"answer": "42"}))
    lines, manifest = _signed_events(run_id, "agent://acme/fin/dev/analyst?at=commit:abc1234", p_sha)
    for line in lines:
        w.append(line)
    w.close()
    w.seal(manifest)

    # New query methods replacing raw SQL in provui
    ro = SqliteStore(db, create=False)
    rw = ro.open_writable()
    assert isinstance(rw, SqliteStore) and rw.create is True
    assert ro.runs_of_agent_uri("agent://acme/fin/dev/analyst") == [run_id]
    assert ro.runs_of_agent_uri("agent://acme/fin/dev/other") == []
    assert ro.runs_of_span("span-call-1") == [run_id]
    assert ro.runs_of_span("span-missing") == []
    asmt = rw.record_assessment(target_kind="span", target_id="span-call-1", name="accuracy", value=1.0)
    assert ro.assessment_target(asmt["id"]) == ("span", "span-call-1")
    assert ro.assessment_target("asmt-missing") is None

    # SqliteRecord.payload_bytes rejects traversal and symlinks (with and without explicit folder)
    srec = ro.read_run(run_id, folder=run_ev)
    assert srec.payload_bytes(p_sha) == json.dumps({"answer": "42"}).encode("utf-8")
    assert ro.read_run(run_id).payload_bytes(p_sha) == json.dumps({"answer": "42"}).encode("utf-8")
    assert srec.payload_bytes("../secret.txt") is None
    assert srec.payload_bytes("b" * 64) is None

    # Missing file under explicit folder returns None cleanly
    empty_ev = tmp_path / "empty-ev"
    (empty_ev / "payloads").mkdir(parents=True)
    assert ro.read_run(run_id, folder=empty_ev).payload_bytes(p_sha) is None

    # Replace payload with symlink and verify both folder-scoped and DB-location reads return None
    p_file = run_ev / "payloads" / p_sha
    p_file.unlink()
    p_file.symlink_to(secret)
    assert ro.read_run(run_id, folder=run_ev).payload_bytes(p_sha) is None
    assert ro.read_run(run_id).payload_bytes(p_sha) is None

    # Symlinked payloads dir with explicit folder AND with folder=None (R1 MF-2 regression)
    sym_ev2 = tmp_path / "sym-ev2"
    sym_ev2.mkdir()
    (sym_ev2 / "payloads").symlink_to(run_ev / "payloads")
    assert ro.read_run(run_id, folder=sym_ev2).payload_bytes(p_sha) is None

    outside_dir = tmp_path / "outside"
    outside_dir.mkdir()
    (outside_dir / p_sha).write_bytes(b"escaped")
    # Replace run_ev/payloads with symlink to outside_dir; both folder=run_ev and folder=None must reject it
    import shutil as _shutil

    _shutil.rmtree(run_ev / "payloads")
    (run_ev / "payloads").symlink_to(outside_dir)
    assert ro.read_run(run_id, folder=run_ev).payload_bytes(p_sha) is None
    assert ro.read_run(run_id).payload_bytes(p_sha) is None

    # Also verify symlinked evidence/ and symlinked run dir are rejected with folder=None
    run_id_evsym = "run-20260101T000009Z-11111119"
    run_ev_sym_parent = tmp_path / run_id_evsym / "evidence"
    w_sym = store.open_run(run_id_evsym, run_ev_sym_parent)
    p_sym_sha = w_sym.put_payload(b"sym-ev-test")
    lines_s, man_s = _signed_events(run_id_evsym, "agent://acme/fin/dev/analyst", p_sym_sha)
    for ln in lines_s:
        w_sym.append(ln)
    w_sym.close()
    w_sym.seal(man_s)
    real_ev_copy = tmp_path / "real-ev-copy"
    _shutil.move(str(run_ev_sym_parent), str(real_ev_copy))
    run_ev_sym_parent.symlink_to(real_ev_copy)
    assert ro.read_run(run_id_evsym).payload_bytes(p_sym_sha) is None
    # R2 MF-1 regression: symlinked <run_id>/ must also be rejected when folder != None and in FolderRecord
    assert ro.read_run(run_id_evsym, folder=run_ev_sym_parent).payload_bytes(p_sym_sha) is None
    assert FolderRecord(run_ev_sym_parent).payload_bytes(p_sym_sha) is None
    assert ro.read_run(run_id_evsym, folder=run_ev_sym_parent).payload_bytes(p_sym_sha) is None
    # Restore real evidence/ dir and symlink the parent <run_id>/ dir instead
    run_ev_sym_parent.unlink()
    _shutil.move(str(real_ev_copy), str(run_ev_sym_parent))
    real_run_copy = tmp_path / "real-run-copy"
    _shutil.move(str(tmp_path / run_id_evsym), str(real_run_copy))
    (tmp_path / run_id_evsym).symlink_to(real_run_copy)
    assert ro.read_run(run_id_evsym).payload_bytes(p_sym_sha) is None
    # R2 MF-1 regression: symlinked <run_id>/ must also be rejected when folder != None and in FolderRecord
    assert ro.read_run(run_id_evsym, folder=run_ev_sym_parent).payload_bytes(p_sym_sha) is None
    assert FolderRecord(run_ev_sym_parent).payload_bytes(p_sym_sha) is None

    # R1 MF-1 regression: SqliteStore / SqliteRunWriter with custom FilePayloadStore(other_dir) and MemoryPayloadStore
    other_payloads = tmp_path / "custom-payload-dir"
    db_alt = tmp_path / "ev-alt.db"
    store_alt = SqliteStore(db_alt, create=True, payload_store=FilePayloadStore(other_payloads))
    rid_alt = "run-20260101T000010Z-22222220"
    w_alt = store_alt.open_run(rid_alt, tmp_path / rid_alt / "evidence")
    alt_sha = w_alt.put_payload(b"alt-dir-payload")
    assert (other_payloads / alt_sha).is_file()
    assert not (tmp_path / rid_alt / "evidence" / "payloads" / alt_sha).exists()
    alt_lines, alt_man = _signed_events(rid_alt, "agent://acme/fin/dev/analyst", alt_sha)
    for ln in alt_lines:
        w_alt.append(ln)
    w_alt.close()
    w_alt.seal(alt_man)
    from provevi import verify

    assert verify(store_alt.read_run(rid_alt), run_id=rid_alt) == []
    assert store_alt.uses_external_payloads() is True
    assert store.uses_external_payloads() is False
    assert FileStore(tmp_path).uses_external_payloads() is False
    assert store_alt.read_run(rid_alt).payload_bytes(alt_sha) == b"alt-dir-payload"

    # R2 MF-1 & MF-2 regression: FilePayloadStore.get rejects symlinks/traversal and payload_digest handles missing file
    sym_alt_sha = "c" * 64
    (other_payloads / sym_alt_sha).symlink_to(secret)
    fp_alt = FilePayloadStore(other_payloads)
    with pytest.raises(FileNotFoundError):
        fp_alt.get(sym_alt_sha)
    with pytest.raises(FileNotFoundError):
        fp_alt.get("../secret.txt")
    # Remove the stored payload file from FilePayloadStore and confirm payload_digest returns None cleanly
    (other_payloads / alt_sha).unlink()
    assert store_alt.read_run(rid_alt).payload_digest(alt_sha) is None
    assert store_alt.read_run(rid_alt).payload_bytes(alt_sha) is None

    mem_ps = MemoryPayloadStore()
    db_mem = tmp_path / "ev-mem.db"
    store_mem = SqliteStore(db_mem, create=True, payload_store=mem_ps)
    rid_mem = "run-20260101T000011Z-22222221"
    w_mem = store_mem.open_run(rid_mem, tmp_path / rid_mem / "evidence")
    mem_sha = w_mem.put_payload(b"mem-sqlite-payload")
    assert mem_ps.location(mem_sha) == f"payload://{mem_sha}"
    mem_lines, mem_man = _signed_events(rid_mem, "agent://acme/fin/dev/analyst", mem_sha)
    for ln in mem_lines:
        w_mem.append(ln)
    w_mem.close()
    w_mem.seal(mem_man)
    assert verify(store_mem.read_run(rid_mem), run_id=rid_mem) == []
    assert store_mem.read_run(rid_mem).payload_bytes(mem_sha) == b"mem-sqlite-payload"
    assert store_mem.read_run(rid_mem).payload_digest(mem_sha) == mem_sha
    assert store_mem.read_run(rid_mem).payload_digest("0" * 64) is None
    mem_ps._blobs.pop(mem_sha)
    assert store_mem.read_run(rid_mem).payload_digest(mem_sha) is None
    assert store_mem.read_run(rid_mem).payload_bytes(mem_sha) is None

    # R1 MF-3 regression: mlflow_copy._lock works on a custom QueryableEvidenceStore without .path or .root
    from provevi.mlflow_copy import _lock as mlflow_lock

    monkeypatch.setenv("PROVRUN_RUNS", str(tmp_path / "runs-lock"))
    mem_q = MemoryQueryableStore()
    with mlflow_lock(mem_q):
        pass
    with mlflow_lock(store):
        pass

    # Corrupt/non-dict run_created data rows are safely ignored by runs_of_agent_uri
    import sqlite3

    conn = sqlite3.connect(str(db))
    try:
        for idx, bad_data in enumerate((b"raw-bytes", "{bad-json", '["not-a-dict"]'), start=1):
            bad_rid = f"run-20260101T00000{idx}Z-9999999{idx}"
            conn.execute(
                "INSERT INTO provevi_runs (run_id, status, started_at, folder) "
                "VALUES (?, 'completed', '2026-01-01T00:00:00Z', ?)",
                (bad_rid, str(tmp_path)),
            )
            conn.execute(
                "INSERT INTO provevi_events (run_id, seq, time, type, component, actor, data, confidence, line) "
                "VALUES (?, 0, '2026-01-01T00:00:00Z', 'run_created', 't', 'a', ?, 'observed', '{}')",
                (bad_rid, bad_data),
            )
        conn.execute(
            "UPDATE provevi_payloads SET location = zeroblob(1) WHERE run_id = ? AND sha256 = ?",
            (run_id, p_sha),
        )
        conn.commit()
    finally:
        conn.close()
    assert ro.read_run(run_id).payload_bytes(p_sha) is None
    assert ro.runs_of_agent_uri("agent://acme/fin/dev/analyst") == [run_id, run_id_evsym]


def test_custom_queryable_evidence_store_works_with_provevi_consumers(tmp_path: Path) -> None:
    mem_store = MemoryQueryableStore()
    assert isinstance(mem_store, EvidenceStore)
    assert isinstance(mem_store, QueryableEvidenceStore)
    assert mem_store.storage_path() is None
    assert mem_store.storage_uri() is None

    payloads = MemoryPayloadStore()
    body_sha = payloads.put(json.dumps({"response": "ok"}))
    run_id = "run-20260101T000000Z-22222222"
    lines, manifest = _signed_events(run_id, "agent://acme/fin/dev/analyst", body_sha)
    mem_store.add_run(
        run_id,
        lines=lines,
        manifest=manifest,
        payloads=payloads,
        row={"run_id": run_id, "agent_id": "acme/fin/dev/analyst", "status": "completed", "pinned_bundle": None},
    )

    assert run_model_name(mem_store, run_id) == "openai/gpt-4o-mini"
    items = list(replay(mem_store, run_id, level="bodies"))
    assert any(it.get("type") == "done" for it in items)

    # verify_run against non-existent local folder exercises QueryableEvidenceStore branch cleanly
    chk = verify_run(tmp_path / run_id, store=mem_store)
    assert not chk.ok

    # destination_of uses store.storage_path() rather than isinstance(store, FileStore)
    pol = TelemetryPolicy.from_dict(
        {"version": 1, "hosts": [], "destinations": {"local": {"kind": "mlflow", "receives": "usage"}}},
        source="test",
    )
    with pytest.raises(ProveviError, match="no file for MLflow"):
        tracking_target(pol, mem_store, environ={})
