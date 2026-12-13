"""Tests proving provui routes work against a non-SQLite QueryableEvidenceStore with zero raw SQL or .path access."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import yaml
from fastapi.testclient import TestClient

from provcat import YamlConfig
from provevi import (
    EvidenceEvent,
    PayloadStore,
    ProveviError,
    QueryableEvidenceStore,
    RunNotFound,
    RunRecord,
    RunWriter,
    sha256_bytes,
)
from provui import AllowAllBroker, PasswordFileAuthProvider, add_user, create_app


class InMemoryPayloadStore(PayloadStore):
    """In-memory content-addressed payload store."""

    def __init__(self) -> None:
        self._blobs: dict[str, bytes] = {}

    def put(self, data: bytes | str) -> str:
        raw = data.encode("utf-8") if isinstance(data, str) else data
        d = sha256_bytes(raw)
        self._blobs[d] = raw
        return d

    def put_raw_tampered(self, digest: str, raw: bytes) -> None:
        self._blobs[digest] = raw

    def get(self, digest: str) -> bytes:
        if digest not in self._blobs:
            raise KeyError(digest)
        return self._blobs[digest]

    def names(self) -> list[str]:
        return sorted(self._blobs)


class InMemoryRunRecord(RunRecord):
    """RunRecord served strictly from memory without local disk folders."""

    def __init__(self, raw_lines: list[str], manifest: dict[str, Any], payloads: InMemoryPayloadStore) -> None:
        self._lines = list(raw_lines)
        self._manifest = dict(manifest)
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


class InMemoryQueryableStore(QueryableEvidenceStore):
    """Non-SQLite QueryableEvidenceStore with no .path attribute and no SQLite database."""

    def __init__(self) -> None:
        self.runs: dict[str, dict[str, Any]] = {}
        self.records: dict[str, InMemoryRunRecord] = {}
        self.assessments_by_id: dict[str, dict[str, Any]] = {}
        self.votes: list[dict[str, Any]] = []
        self.fail_next_assessment = False

    def open_run(self, run_id: str, folder: Path) -> RunWriter:
        raise NotImplementedError

    def read_run(self, run_id: str, folder: Path | None = None) -> RunRecord:
        if run_id not in self.records:
            raise RunNotFound(f"no run {run_id!r}")
        return self.records[run_id]

    def list_runs(self) -> list[str]:
        return sorted(self.runs)

    def open_writable(self) -> QueryableEvidenceStore:
        return self

    def runs_reading(self, uri: str) -> list[str]:
        return []

    def runs_of_experiment(self, experiment: str) -> list[str]:
        return sorted(self.runs)

    def runs_of_project(self, project: str) -> list[str]:
        return sorted(self.runs)

    def runs_of_app(self, app: str) -> list[str]:
        return []

    def runs_of_session(self, session_id: str) -> list[str]:
        return []

    def runs_of_profile(self, profile_uri: str) -> list[str]:
        return []

    def runs_of_model(
        self, model_uri: str, *, pinned_model_id: str | None = None, org: str | None = None, env: str | None = None
    ) -> dict[str, list[str]]:
        return {"exact_uri": [], "pinned_model_id": []}

    def model_usage(self, run_ids: list[str] | tuple[str, ...]) -> dict[str, Any]:
        return {"run_count": len(run_ids), "call_count": 0, "cost_usd": 0.0}

    def runs_of_experiments(self, experiments: list[str] | tuple[str, ...]) -> list[str]:
        return sorted(self.runs)

    def runs_of_agent(self, agent: str, version: str | None = None) -> list[str]:
        return [rid for rid, row in sorted(self.runs.items()) if row.get("agent_id") == agent]

    def runs_of_agent_uri(self, agent_uri: str) -> list[str]:
        target = agent_uri.split("?", 1)[0].rstrip("/")
        out = []
        for rid, rec in self.records.items():
            for line in rec.lines():
                ev = json.loads(line)
                if ev.get("type") == "run_created":
                    data = ev.get("data") or {}
                    if (data.get("agent_uri") or "").split("?", 1)[0].rstrip("/") == target:
                        out.append(rid)
        return sorted(out)

    def runs_of_span(self, span_id: str) -> list[str]:
        out = []
        for rid, rec in self.records.items():
            for line in rec.lines():
                ev = json.loads(line)
                if (ev.get("data") or {}).get("span_id") == span_id:
                    out.append(rid)
                    break
        return sorted(out)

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
        return self.runs.get(run_id)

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
        if self.fail_next_assessment:
            self.fail_next_assessment = False
            raise ProveviError("simulated store error")
        aid = assessment_id or f"asmt-{(len(self.assessments_by_id) + 1):08x}"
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
        self.assessments_by_id[aid] = row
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
        return list(self.assessments_by_id.values())

    def assessment_target(self, assessment_id: str) -> tuple[str, str] | None:
        row = self.assessments_by_id.get(assessment_id)
        return (row["target_kind"], row["target_id"]) if row else None

    def delete_assessment(self, assessment_id: str) -> bool:
        return self.assessments_by_id.pop(assessment_id, None) is not None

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
        raise ProveviError("pairwise store rejection")

    def pairwise_votes(
        self, *, experiment: str | None = None, question_key: str | None = None, run_id: str | None = None
    ) -> list[dict[str, Any]]:
        return list(self.votes)

    def elo_ratings(self, *, experiment: str | None = None, group_by: str = "agent") -> list[dict[str, Any]]:
        return []

    def summary(self, **kwargs: Any) -> dict[str, Any]:
        return {"total_runs": len(self.runs)}


def _seed_store(run_id: str, agent_uri: str) -> tuple[InMemoryQueryableStore, str, str]:
    store = InMemoryQueryableStore()
    payloads = InMemoryPayloadStore()
    good_body = json.dumps({"answer": "remote payload"})
    good_sha = payloads.put(good_body)
    bad_sha = "f" * 64
    payloads.put_raw_tampered(bad_sha, b"corrupted bytes")

    e1 = EvidenceEvent(
        run_id=run_id,
        seq=0,
        time="2026-01-01T00:00:00Z",
        type="run_created",
        component="Runner",
        actor="alice@acme.example",
        data={"agent_uri": agent_uri, "spec": {"model": "openai/gpt-4o-mini"}, "span_id": "span-root-1"},
    )
    l1 = e1.line()
    h1 = sha256_bytes(l1.encode("utf-8"))
    e2 = EvidenceEvent(
        run_id=run_id,
        seq=1,
        time="2026-01-01T00:00:01Z",
        type="model_called",
        component="Backend",
        actor="alice@acme.example",
        data={"model": "openai/gpt-4o-mini", "span_id": "span-call-1"},
        payload=good_sha,
        prev=h1,
    )
    l2 = e2.line()
    h2 = sha256_bytes(l2.encode("utf-8"))
    e3 = EvidenceEvent(
        run_id=run_id,
        seq=2,
        time="2026-01-01T00:00:02Z",
        type="run_completed",
        component="Runner",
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
        "payloads": [good_sha],
        "complete": True,
        "problems": [],
    }
    store.runs[run_id] = {
        "run_id": run_id,
        "org": "acme",
        "domain": "fin",
        "env": "dev",
        "mode": "lenient",
        "actor": "alice@acme.example",
        "agent_id": "acme/fin/dev/other-class",
        "spec_sha256": "a" * 64,
        "status": "completed",
        "started_at": "2026-01-01T00:00:00Z",
        "ended_at": "2026-01-01T00:00:02Z",
        "experiment_id": "acme/fin/dev/proj/exp",
        "experiment_pin": None,
        "pinned_bundle": None,
        "params": {},
    }
    store.records[run_id] = InMemoryRunRecord([l1, l2, l3], manifest, payloads)
    return store, good_sha, bad_sha


def test_provui_routes_work_with_non_sqlite_queryable_store(tmp_path: Path) -> None:
    pw_file = tmp_path / "users.yaml"
    rec = add_user(
        pw_file,
        user_id="alice",
        actor="alice@acme.example",
        display_name="Alice",
        org="acme",
        roles=["researcher", "systems", "compliance"],
        password="correct-horse-battery-staple",
    )
    auth = PasswordFileAuthProvider(users_file=pw_file, session_secret="s" * 32)
    token = auth.issue_bearer_token(rec.principal)
    headers = {"Authorization": f"Bearer {token}"}

    root = tmp_path / "cat"
    agent_dir = root / "agents" / "acme" / "fin" / "dev" / "analyst"
    agent_dir.mkdir(parents=True)
    agent_uri = "agent://acme/fin/dev/analyst"
    (agent_dir / "agent.yaml").write_text(
        yaml.safe_dump({"uri": agent_uri, "model": "openai/gpt-4o-mini", "tools": []}),
        encoding="utf-8",
    )
    cfg_path = tmp_path / "provcat.yaml"
    cfg_path.write_text(
        yaml.safe_dump(
            {
                "stores": {"local": {"driver": "file", "root": str(root)}},
                "schemes": {
                    "agent": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "local:///agents/{org}/{domain}/{env}/{path}",
                    }
                },
            }
        ),
        encoding="utf-8",
    )

    run_id = "run-20260101T000000Z-66666666"
    mem_store, good_sha, bad_sha = _seed_store(run_id, agent_uri)
    assert not hasattr(mem_store, "path")
    assert mem_store.storage_path() is None

    app = create_app(
        auth_provider=auth,
        broker=AllowAllBroker(),
        catalog_source=YamlConfig(cfg_path),
        evidence_store=mem_store,
        mlflow_tracking_uri=f"sqlite:///{tmp_path / 'mlflow.db'}",
        mlflow_level="usage",
    )
    client = TestClient(app)

    # 1. Agent inspection route uses store.runs_of_agent_uri() instead of raw store._query()
    res_agent = client.get("/api/v1/agents/manifests/show", params={"uri": agent_uri}, headers=headers)
    assert res_agent.status_code == 200, res_agent.text
    assert [r["run_id"] for r in res_agent.json()["runs"]] == [run_id]

    # 2. Payload fetch reads via QueryableEvidenceStore.read_run().payload_bytes() with SHA-256 verification
    res_p = client.get(f"/api/v1/evidence/runs/{run_id}/payloads/{good_sha}", headers=headers)
    assert res_p.status_code == 200, res_p.text
    assert res_p.json()["content"]["answer"] == "remote payload"

    res_bad = client.get(f"/api/v1/evidence/runs/{run_id}/payloads/{bad_sha}", headers=headers)
    assert res_bad.status_code == 400
    assert "SHA-256" in res_bad.json()["detail"]

    # 3. Span assessment create + delete uses open_writable(), runs_of_span(), assessment_target() (no sqlite_connect)
    res_create = client.post(
        "/api/v1/evals/assessments",
        json={"target_kind": "span", "target_id": "span-call-1", "name": "accuracy", "value": 0.95},
        headers=headers,
    )
    assert res_create.status_code == 201, res_create.text
    asmt_id = res_create.json()["assessment"]["id"]

    res_del = client.delete(f"/api/v1/evals/assessments/{asmt_id}", headers=headers)
    assert res_del.status_code == 200, res_del.text
    assert res_del.json()["deleted"] is True

    # 4. Error paths work cleanly when store.storage_path() is None (no store.path AttributeError)
    mem_store.fail_next_assessment = True
    res_err = client.post(
        "/api/v1/evals/assessments",
        json={"target_kind": "run", "target_id": run_id, "name": "accuracy", "value": 0.5},
        headers=headers,
    )
    assert res_err.status_code == 400
    assert "simulated store error" in res_err.json()["detail"]

    res_pw = client.post(
        "/api/v1/evals/pairwise",
        json={"run_a": run_id, "run_b": run_id, "winner": "tie", "question_key": "q1"},
        headers=headers,
    )
    assert res_pw.status_code == 400
    assert "pairwise store rejection" in res_pw.json()["detail"]

    # 5. _safe_payload_bytes handles RunNotFound cleanly and _sanitize_problems / _sanitize_mlflow_error accept None
    from provui.evidence_api import _safe_payload_bytes, _sanitize_mlflow_error
    from provui.noun_api import _sanitize_problems

    assert _safe_payload_bytes(mem_store, "run-20260101T000000Z-99999999", good_sha) is None
    # When local run_folder exists under runs_root but store.read_run raises RunNotFound, FolderRecord fallback works
    disk_runs = tmp_path / "disk-runs"
    orphan_id = "run-20260101T000000Z-88888888"
    orphan_payloads = disk_runs / orphan_id / "evidence" / "payloads"
    orphan_payloads.mkdir(parents=True)
    disk_bytes = b'{"source": "folder-record"}'
    disk_sha = sha256_bytes(disk_bytes)
    (orphan_payloads / disk_sha).write_bytes(disk_bytes)
    assert _safe_payload_bytes(mem_store, orphan_id, disk_sha, runs_root=disk_runs) == disk_bytes
    # R1 MF-2 & R2 MF-3 regression: _read_payload_json rejects symlinks/traversal and supports non-local stores
    from provui.eval_api import _read_payload_json

    assert _read_payload_json(mem_store, None, run_id, good_sha) == {"answer": "remote payload"}
    # Non-local store still serves payloads when runs_root is configured (e.g. via JobSupervisor)
    empty_runs = tmp_path / "empty-runs"
    empty_runs.mkdir()
    assert _read_payload_json(mem_store, empty_runs, run_id, good_sha) == {"answer": "remote payload"}
    assert _read_payload_json(mem_store, empty_runs, "../escape", good_sha) is None
    sym_runs = tmp_path / "sym-runs"
    sym_runs.mkdir()
    (sym_runs / run_id).symlink_to(disk_runs / orphan_id)
    assert _read_payload_json(mem_store, sym_runs, run_id, good_sha) is None

    # R2 MF-3 regression: SqliteStore with FilePayloadStore works via _safe_payload_bytes and _read_payload_json
    from provevi import FilePayloadStore, SqliteStore

    ext_payloads = tmp_path / "ext-payloads"
    sq_store = SqliteStore(tmp_path / "ext.db", create=True, payload_store=FilePayloadStore(ext_payloads))
    sq_rid = "run-20260101T000007Z-77777777"
    sq_w = sq_store.open_run(sq_rid, tmp_path / "nonexistent-local" / sq_rid / "evidence")
    sq_sha = sq_w.put_payload(json.dumps({"external": True}))
    sq_ev = EvidenceEvent(
        run_id=sq_rid,
        seq=0,
        time="2026-01-01T00:00:00Z",
        type="run_created",
        component="Runner",
        actor="alice@acme.example",
        data={},
    )
    sq_line = sq_ev.line()
    sq_w.append(sq_line)
    sq_w.close()
    sq_w.seal(
        {
            "run_id": sq_rid,
            "events": 1,
            "last": sha256_bytes(sq_line.encode("utf-8")),
            "payloads": [sq_sha],
            "complete": True,
            "problems": [],
        }
    )
    assert _safe_payload_bytes(sq_store, sq_rid, sq_sha, runs_root=empty_runs) == json.dumps({"external": True}).encode(
        "utf-8"
    )
    assert _read_payload_json(sq_store, empty_runs, sq_rid, sq_sha) == {"external": True}
    # Cover local ev_dir read path and defense-in-depth confinement guard in _read_payload_json
    sq_local_runs = tmp_path / "sq-local-runs"
    sq_local_store = SqliteStore(tmp_path / "local.db", create=True)
    sq_local_rid = "run-20260101T000008Z-88888887"
    sq_lw = sq_local_store.open_run(sq_local_rid, sq_local_runs / sq_local_rid / "evidence")
    sq_lsha = sq_lw.put_payload(json.dumps({"local_disk": True}))
    sq_lev = EvidenceEvent(
        run_id=sq_local_rid,
        seq=0,
        time="2026-01-01T00:00:00Z",
        type="run_created",
        component="Runner",
        actor="alice@acme.example",
        data={},
    )
    sq_lline = sq_lev.line()
    sq_lw.append(sq_lline)
    sq_lw.close()
    sq_lw.seal(
        {
            "run_id": sq_local_rid,
            "events": 1,
            "last": sha256_bytes(sq_lline.encode("utf-8")),
            "payloads": [sq_lsha],
            "complete": True,
            "problems": [],
        }
    )
    assert _read_payload_json(sq_local_store, sq_local_runs, sq_local_rid, sq_lsha) == {"local_disk": True}
    from unittest.mock import patch

    with patch.object(Path, "is_relative_to", return_value=False):
        assert _read_payload_json(sq_local_store, sq_local_runs, sq_local_rid, sq_lsha) is None
    assert _sanitize_problems(["err"], run_folder=tmp_path / "r", store_path=None, catalog_source=None) == ["err"]
    assert "boom" in _sanitize_mlflow_error(
        "boom", tracking_uri=f"sqlite:///{tmp_path / 'mlflow.db'}", store_path=None, run_folder=None
    )
