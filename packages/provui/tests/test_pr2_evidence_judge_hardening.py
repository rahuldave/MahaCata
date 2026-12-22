"""Focused regression tests for PR 2: provui evidence and judge inspection hardening."""

from __future__ import annotations

import asyncio
import json
import os
import sqlite3
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx
import pytest
import yaml
from fastapi import HTTPException

from provcat import AccessDenied as ProvcatAccessDenied
from provcat import Catalog, YamlConfig
from provevi import SqliteStore
from provevi.events import canonical, sha256_bytes
from provrun.evidence import EvidenceRecorder
from provui import PasswordFileAuthProvider, add_user, create_app
from provui.broker import AllowAllBroker
from provui.eval_api import _read_payload_json
from provui.evidence_api import (
    _extract_code_turns,
    _has_symlinked_local_evidence,
    _has_symlinked_local_payload,
    _read_bounded_bundle_file,
    _read_bounded_local_payload,
    _safe_payload_bytes,
    _safe_payload_bytes_bounded,
)
from provui.worker import _execute_judge_job


def _make_auth(tmp_path: Path) -> tuple[PasswordFileAuthProvider, dict[str, str]]:
    """Create a test PasswordFileAuthProvider and Bearer header."""
    users_file = tmp_path / "users.yaml"
    rec = add_user(
        users_file,
        user_id="alice",
        actor="alice@example.com",
        display_name="Alice",
        org="acme",
        roles=["researcher", "systems", "compliance"],
        password="correct-horse-battery-staple",
    )
    provider = PasswordFileAuthProvider(users_file=users_file, session_secret="s" * 32)
    token = provider.issue_bearer_token(rec.principal)
    return provider, {"Authorization": f"Bearer {token}"}


def test_symlink_payload_and_evidence_helpers(tmp_path: Path) -> None:
    """Reject invalid run_id/sha256, symlinked evidence/payloads, and direct folder/payloads symlinks."""
    store = SqliteStore(tmp_path / "ev.db")
    runs_root = tmp_path / "runs"
    runs_root.mkdir()
    good_sha = "a" * 64

    # Invalid run_id or sha256 fail closed
    assert _has_symlinked_local_payload(store, "../escape", good_sha, runs_root=runs_root) is True
    assert _has_symlinked_local_payload(store, "bad\x00id", good_sha, runs_root=runs_root) is True
    assert _has_symlinked_local_payload(store, "..", good_sha, runs_root=runs_root) is True
    assert _has_symlinked_local_payload(store, "r1", "not-a-sha", runs_root=runs_root) is True

    # Symlinked evidence/payloads detected by _has_symlinked_local_evidence
    r_ev = runs_root / "r_ev"
    (r_ev / "evidence").mkdir(parents=True)
    outside = tmp_path / "outside"
    outside.mkdir()
    (r_ev / "evidence" / "payloads").symlink_to(outside)
    assert _has_symlinked_local_evidence(store, "r_ev", runs_root=runs_root) is True

    # Non-standard direct run_folder/payloads symlink detected by _has_symlinked_local_payload
    r_direct = runs_root / "r_direct"
    r_direct.mkdir()
    (r_direct / "payloads").symlink_to(outside)
    assert _has_symlinked_local_payload(store, "r_direct", good_sha, runs_root=runs_root) is True

    r_direct_file = runs_root / "r_direct_file"
    (r_direct_file / "payloads").mkdir(parents=True)
    target = outside / "secret"
    target.write_text("x", encoding="utf-8")
    (r_direct_file / "payloads" / good_sha).symlink_to(target)
    assert _has_symlinked_local_payload(store, "r_direct_file", good_sha, runs_root=runs_root) is True


def test_bounded_local_payload_and_bundle_access_denied_propagation(tmp_path: Path) -> None:
    """_read_bounded_local_payload closes fd cleanly on size/non-reg; AccessDenied propagates from bundle reads."""
    p = tmp_path / "big.bin"
    p.write_bytes(b"0123456789ABCDEF")
    data, too_large = _read_bounded_local_payload(p, 4)
    assert data is None and too_large is True

    fifo = tmp_path / "pipe"
    os.mkfifo(fifo)
    with pytest.raises(HTTPException) as ei_fifo:
        _read_bounded_local_payload(fifo, 64)
    assert ei_fifo.value.status_code == 400

    # AccessDenied from fs.info() and fs.open() must propagate rather than returning (None, False)
    class _DenyInfoFs:
        def info(self, _path: str) -> dict[str, Any]:
            raise ProvcatAccessDenied("denied info")

        def open(self, _path: str, _mode: str) -> Any:  # pragma: no cover
            raise AssertionError("should not open")

    class _DenyOpenFs:
        def info(self, _path: str) -> dict[str, Any]:
            return {"type": "file", "size": 10}

        def open(self, _path: str, _mode: str) -> Any:
            raise ProvcatAccessDenied("denied open")

    class _OsErrInfoFs:
        def info(self, _path: str) -> dict[str, Any]:
            raise OSError("disk error")

    class _OsErrOpenFs:
        def open(self, _path: str, _mode: str) -> Any:
            raise OSError("read error")

    class _CatWrap:
        def __init__(self, fs_obj: Any) -> None:
            self._fs = fs_obj

        def fs(self, *, register: bool = False) -> Any:
            return self._fs

    pin = "run://acme/fin/dev/r1?at=commit:" + "a" * 64
    with pytest.raises(ProvcatAccessDenied, match="denied info"):
        _read_bounded_bundle_file(_CatWrap(_DenyInfoFs()), pin, "evidence/payloads/" + "a" * 64, 1024)
    with pytest.raises(ProvcatAccessDenied, match="denied open"):
        _read_bounded_bundle_file(_CatWrap(_DenyOpenFs()), pin, "evidence/payloads/" + "a" * 64, 1024)
    assert _read_bounded_bundle_file(_CatWrap(_OsErrInfoFs()), pin, "evidence/payloads/" + "a" * 64, 1024) == (
        None,
        False,
    )
    assert _read_bounded_bundle_file(_CatWrap(_OsErrOpenFs()), pin, "evidence/payloads/" + "a" * 64, 1024) == (
        None,
        False,
    )


def test_safe_payload_bytes_skips_store_run_when_catalog_none_and_uses_pinned_snapshot(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Skip store.run() when catalog is None and honor explicit pinned_bundle snapshot against TOCTOU."""
    store = SqliteStore(tmp_path / "ev.db")
    calls: list[str] = []
    orig_run = store.run

    def _spy_run(rid: str) -> Any:
        calls.append(rid)
        return orig_run(rid)

    monkeypatch.setattr(store, "run", _spy_run)
    sha = "b" * 64
    assert _safe_payload_bytes(store, "r_missing", sha, catalog=None, runs_root=tmp_path) is None
    assert _safe_payload_bytes_bounded(store, "r_missing", sha, max_bytes=1024, catalog=None, runs_root=tmp_path) == (
        None,
        False,
    )
    assert calls == []

    # Explicit pinned_bundle snapshot avoids re-reading store.run()
    seen_pins: list[str] = []
    payload_bytes = b'{"ok":true}'
    payload_sha = sha256_bytes(payload_bytes)
    monkeypatch.setattr(
        "provui.evidence_api.read_bundle_file",
        lambda cat, pinned, rel: seen_pins.append(pinned) or payload_bytes,
    )
    got = _safe_payload_bytes(
        store,
        "r_snap",
        payload_sha,
        catalog=object(),
        runs_root=tmp_path,
        pinned_bundle="  run://acme/fin/dev/r_snap?at=commit:111  ",
    )
    assert got == payload_bytes
    assert seen_pins == ["run://acme/fin/dev/r_snap?at=commit:111"]
    assert calls == []

    # When pinned_bundle is omitted and catalog is provided, falls back to store.run(run_id)
    assert _safe_payload_bytes(store, "r_missing2", payload_sha, catalog=object(), runs_root=tmp_path) is None
    assert calls == ["r_missing2"]


def test_evidence_api_code_turns_sanitization_and_output_artifact_nofollow(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Sanitize lone surrogates & non-bool container_recycled in code_turns; use O_NOFOLLOW for output artifacts."""
    store = SqliteStore(tmp_path / "ev.db")
    runs_root = tmp_path / "runs"
    run_id = "run-pr2-turn"
    ev_dir = runs_root / run_id / "evidence"
    out_dir = runs_root / run_id / "output"
    ev_dir.mkdir(parents=True)
    out_dir.mkdir(parents=True)

    # Direct _collect_code_turns check for lone-surrogate sanitization
    from provevi.events import EvidenceEvent

    surr_ev = EvidenceEvent(
        seq=2,
        time="2026-01-01T00:00:00Z",
        run_id="r_surr",
        actor="alice",
        type="code_executed",
        component="code_sandbox",
        confidence="observed",
        data={"code_turn_id": "turn_1", "container_recycled": "false", "warnings": ["bad\ud800surrogate", {"k": 1}]},
    )
    surr_turns = _extract_code_turns([surr_ev], has_bodies=True)
    assert len(surr_turns) == 1
    assert surr_turns[0]["container_recycled"] is False
    assert surr_turns[0]["warnings"][0] == "bad?surrogate"
    assert "{'k': 1}" in surr_turns[0]["warnings"][1]

    rec = EvidenceRecorder(run_id, "alice@example.com", ev_dir, store=store)
    rec.emit("run_created", "runner", data={"agent_id": "demo", "org": "acme", "domain": "fin", "env": "dev"})
    rec.emit(
        "code_executed",
        "code_sandbox",
        confidence="observed",
        data={
            "code_turn_id": "turn_1",
            "turn_index": 1,
            "lang": "python",
            "exit_code": 0,
            "timed_out": False,
            "duration_ms": 12.0,
            "stdout_bytes": 3,
            "stderr_bytes": 0,
            "truncated_inline": False,
            "container_recycled": "false",
            "warnings": ["plain-warn", {"k": 1}],
        },
    )
    out_file = out_dir / "report.txt"
    out_file.write_text("hello artifact\n", encoding="utf-8")
    rec.emit(
        "output_artifact_created",
        "outputs",
        refs=[f"run://acme/fin/dev/{run_id}/output/report.txt"],
        data={"path": "report.txt", "sha256": sha256_bytes(b"hello artifact\n"), "bytes": 15},
    )
    rec.emit("run_completed", "runner", data={"status": "completed"})
    rec.close()

    provider, headers = _make_auth(tmp_path)
    app = create_app(
        auth_provider=provider,
        broker=AllowAllBroker(),
        evidence_store=store,
    )
    app.state.job_supervisor = SimpleNamespace(runs_root=runs_root)

    async def _exercise() -> None:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            r_ev = await client.get(f"/api/v1/evidence/runs/{run_id}", headers=headers)
            assert r_ev.status_code == 200
            body = r_ev.json()
            assert len(body["code_turns"]) == 1
            turn = body["code_turns"][0]
            assert turn["container_recycled"] is False
            assert turn["warnings"][0] == "plain-warn"
            assert "{'k': 1}" in turn["warnings"][1]

            # Preview & download regular output artifact via O_NOFOLLOW
            r_prev = await client.get(f"/api/v1/evidence/runs/{run_id}/outputs/report.txt", headers=headers)
            assert r_prev.status_code == 200
            assert "hello artifact" in r_prev.json()["text"]

            r_dl = await client.get(f"/api/v1/evidence/runs/{run_id}/outputs/report.txt?download=true", headers=headers)
            assert r_dl.status_code == 200
            assert r_dl.content == b"hello artifact\n"

            # Simulated TOCTOU swap to FIFO, symlink, intermediate dir symlink, or hardlink rejected with 403
            from provui import evidence_api as ev_mod

            # Hardlinked output file rejected with 403
            hard_alias = tmp_path / "hard_alias.txt"
            os.link(out_file, hard_alias)
            r_hard = await client.get(f"/api/v1/evidence/runs/{run_id}/outputs/report.txt", headers=headers)
            assert r_hard.status_code == 403
            assert "hardlinked" in r_hard.json()["detail"]
            hard_alias.unlink()

            # Intermediate-dir symlink inside output/ rejected via dir_fd traversal even if _safe_output_file bypassed
            outside_dir = tmp_path / "outside_dir"
            outside_dir.mkdir()
            (outside_dir / "nested.txt").write_text("secret", encoding="utf-8")
            (out_dir / "sub").symlink_to(outside_dir)
            rec2 = EvidenceRecorder(
                run_id + "-sub", "alice@example.com", runs_root / (run_id + "-sub") / "evidence", store=store
            )
            sub_out = runs_root / (run_id + "-sub") / "output"
            sub_out.mkdir(parents=True)
            (sub_out / "sub").symlink_to(outside_dir)
            rec2.emit("run_created", "runner", data={"agent_id": "demo", "org": "acme", "domain": "fin", "env": "dev"})
            rec2.emit(
                "output_artifact_created",
                "outputs",
                refs=[f"run://acme/fin/dev/{run_id}-sub/output/sub/nested.txt"],
                data={"path": "sub/nested.txt", "sha256": sha256_bytes(b"secret"), "bytes": 6},
            )
            rec2.emit("run_completed", "runner", data={"status": "completed"})
            rec2.close()
            monkeypatch.setattr(ev_mod, "_has_symlinked_local_output", lambda *_a, **_kw: False)
            monkeypatch.setattr(ev_mod, "_safe_output_file", lambda _rf, _rel: outside_dir / "nested.txt")
            r_mid_sym = await client.get(f"/api/v1/evidence/runs/{run_id}-sub/outputs/sub/nested.txt", headers=headers)
            assert r_mid_sym.status_code == 403

            # FIFO swap on report.txt rejected with 403
            out_file.unlink()
            os.mkfifo(out_file)
            monkeypatch.setattr(ev_mod, "_safe_output_file", lambda _rf, _rel: out_file)
            r_fifo = await client.get(f"/api/v1/evidence/runs/{run_id}/outputs/report.txt", headers=headers)
            assert r_fifo.status_code == 403

            # Leaf symlink swap on report.txt rejected with 403
            out_file.unlink()
            out_file.symlink_to(outside_dir / "nested.txt")
            r_sym = await client.get(f"/api/v1/evidence/runs/{run_id}/outputs/report.txt", headers=headers)
            assert r_sym.status_code == 403

    asyncio.run(_exercise())


def test_get_run_payload_uses_authorized_pinned_bundle_snapshot(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """get_run_payload passes authorized pinned_bundle snapshot so concurrent DB edits cannot redirect reads."""
    store = SqliteStore(tmp_path / "ev.db")
    runs_root = tmp_path / "runs"
    runs_root.mkdir()
    cat_root = tmp_path / "cat_store"
    cat_root.mkdir()
    cfg_path = tmp_path / "provcat.yaml"
    cfg_doc = {
        "stores": {"local": {"driver": "file", "root": str(cat_root)}},
        "schemes": {
            "run": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "pass_selector": True,
                "target": "local:///runs/{org}/{domain}/{env}/{path}",
            },
        },
    }
    cfg_path.write_text(yaml.safe_dump(cfg_doc), encoding="utf-8")
    cat = Catalog(cfg_doc, cache_root=tmp_path / "cache")

    payload_raw = canonical({"secret": "bundle-only"}).encode("utf-8")
    payload_sha = sha256_bytes(payload_raw)
    bundle_base = "run://acme/fin/dev/r_toctou"
    cat.put(f"{bundle_base}/evidence/payloads/{payload_sha}", payload_raw)
    cat.commit(bundle_base, "seed bundle")
    pinned = cat.pin(bundle_base)

    ev_dir = tmp_path / "tmp_ev"
    ev_dir.mkdir()
    rec = EvidenceRecorder("r_toctou", "alice@example.com", ev_dir, store=store)
    rec.emit("run_created", "runner", data={"agent_id": "a", "org": "acme", "domain": "fin", "env": "dev"})
    rec.emit("run_completed", "runner", data={"status": "completed"})
    rec.close()
    with sqlite3.connect(tmp_path / "ev.db") as conn:
        conn.execute("UPDATE provevi_runs SET pinned_bundle = ? WHERE run_id = ?", (str(pinned), "r_toctou"))
        conn.commit()

    # Mutate provevi_runs.pinned_bundle right after _open_bundle_catalog runs to prove snapshot is used
    from provui import evidence_api as ev_mod

    orig_open = ev_mod._open_bundle_catalog

    def _mutate_after_open(*a: Any, **kw: Any) -> Any:
        res = orig_open(*a, **kw)
        with sqlite3.connect(tmp_path / "ev.db") as conn:
            conn.execute(
                "UPDATE provevi_runs SET pinned_bundle = ? WHERE run_id = ?",
                ("run://acme/fin/dev/evil?at=commit:" + "f" * 64, "r_toctou"),
            )
            conn.commit()
        return res

    monkeypatch.setattr(ev_mod, "_open_bundle_catalog", _mutate_after_open)

    provider, headers = _make_auth(tmp_path)
    app = create_app(
        auth_provider=provider,
        broker=AllowAllBroker(),
        evidence_store=store,
        catalog_source=YamlConfig(cfg_path),
    )
    app.state.job_supervisor = SimpleNamespace(runs_root=runs_root)

    async def _fetch() -> tuple[int, dict[str, Any]]:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            r = await client.get(f"/api/v1/evidence/runs/r_toctou/payloads/{payload_sha}", headers=headers)
            return r.status_code, r.json()

    status, body = asyncio.run(_fetch())
    assert status == 200
    assert body["content"] == {"secret": "bundle-only"}


def test_eval_api_external_payload_empty_run_dir_canonical_input_filter_empty_jrid_and_judge_backends(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Cover eval_api empty run_dir external fallback, canon_in filter, empty jrid skip, and empty judge_backends."""
    # 1. _read_payload_json allows external payload fallback when empty non-symlink run_dir exists
    runs_root = tmp_path / "runs"
    (runs_root / "r_ext").mkdir(parents=True)
    raw_bytes = b'{"answer":"from-external"}'
    digest = sha256_bytes(raw_bytes)

    class _FakeExtStore:
        def run(self, rid: str) -> Any:
            return None

        def uses_external_payloads(self) -> bool:
            return True

        def read_run(self, rid: str, folder: Path | None = None) -> Any:
            assert folder is None

            class _Rec:
                def payload_bytes(self, sha: str) -> bytes | None:
                    return raw_bytes if sha == digest else None

            return _Rec()

    assert _read_payload_json(_FakeExtStore(), runs_root, "r_ext", digest) == {"answer": "from-external"}  # type: ignore[arg-type]

    # 2. evals/runs ?input= matches percent-decoded canon_in facet and list_eval_traces skips empty jrid
    store = SqliteStore(tmp_path / "ev.db")
    ev_dir = runs_root / "r_eval1" / "evidence"
    ev_dir.mkdir(parents=True)
    rec = EvidenceRecorder("r_eval1", "alice@example.com", ev_dir, store=store)
    rec.emit("run_created", "runner", data={"agent_id": "a", "org": "acme", "domain": "fin", "env": "dev"})
    rec.emit(
        "input_staged",
        "stager",
        refs=["data://acme/fin/dev/%64oc.txt"],
        data={"uri": "data://acme/fin/dev/%64oc.txt", "agent_path": "doc.txt"},
    )
    rec.emit("run_completed", "runner", data={"status": "completed"})
    rec.close()
    store.record_assessment(
        target_kind="run",
        target_id="r_eval1",
        name="quality",
        value=0.9,
        source="judge",
        created_by="judge-a",
        metadata={"judge_run_id": ""},
    )

    provider, headers = _make_auth(tmp_path)
    app = create_app(
        auth_provider=provider,
        broker=AllowAllBroker(),
        evidence_store=store,
    )
    app.state.job_supervisor = SimpleNamespace(runs_root=runs_root)

    async def _run_api() -> None:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            r_runs = await client.get(
                "/api/v1/evals/runs",
                params={"input": "data://acme/fin/dev/doc.txt"},
                headers=headers,
            )
            assert r_runs.status_code == 200
            ids = [r["run_id"] for r in r_runs.json()["runs"]]
            assert "r_eval1" in ids

            r_tr = await client.get("/api/v1/evals/traces", headers=headers)
            assert r_tr.status_code == 200
            tr_row = next(t for t in r_tr.json()["traces"] if t["run_id"] == "r_eval1")
            assert tr_row["judge_run_ids"] == []

            # Empty judge_backends() returns clear 400 message
            monkeypatch.setattr("provui.eval_api.judge_backends", lambda: frozenset())
            r_empty = await client.post(
                "/api/v1/evals/judges",
                json={
                    "run_ids": ["r_eval1"],
                    "mode": "llm",
                    "metric_name": "quality",
                    "model": "gpt-4o-mini",
                    "backend": "litellm",
                },
                headers=headers,
            )
            assert r_empty.status_code == 400
            assert "no judge backends are registered" in r_empty.json()["detail"]

    asyncio.run(_run_api())


def test_worker_judge_pass_rejects_mock_response_on_non_mock_backend_or_with_tools(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """worker._run_judge_pass enforces supports_offline_mock and forbids mock_response when tools are set."""
    from types import SimpleNamespace

    from provrun.orchestrator import ExecutionHandle, SqliteExecutionStore

    exec_db = SqliteExecutionStore(tmp_path / "exec.db")
    exec_db.upsert(
        ExecutionHandle(
            execution_id="ex_j1",
            kind="judge_pass",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
        )
    )
    ev_store = SqliteStore(tmp_path / "ev.db")
    ev_dir = tmp_path / "runs" / "r1" / "evidence"
    ev_dir.mkdir(parents=True)
    rec = EvidenceRecorder("r1", "alice@example.com", ev_dir, store=ev_store)
    rec.emit("run_created", "runner", data={"agent_id": "a", "org": "acme", "domain": "fin", "env": "dev"})
    rec.emit("run_completed", "runner", data={"status": "completed"})
    rec.close()

    spec_path = tmp_path / "judge_spec.json"
    spec_path.write_text(
        json.dumps(
            {
                "run_ids": ["r1"],
                "mode": "llm",
                "metric_name": "quality",
                "model": "gpt-4o-mini",
                "backend": "pydantic-ai",
                "mock_response": '{"score": 1.0}',
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setattr("provui.worker.backend_supports", lambda backend, cap: False)
    args = SimpleNamespace(
        execution_id="ex_j1",
        spec_file=str(spec_path),
        executions_db=str(tmp_path / "exec.db"),
        evidence_db=str(tmp_path / "ev.db"),
        runs_root=str(tmp_path / "runs"),
        catalog_config=None,
        catalog_cache=None,
        node_cache=None,
        stream_file=str(tmp_path / "events.ndjson"),
        control_url=None,
        control_token_file=None,
    )
    rc = asyncio.run(_execute_judge_job(args))
    assert rc == 1
    h = exec_db.get("ex_j1")
    assert h is not None and h.status == "failed"
    assert "offline-mock" in (h.error or "")


def test_intermediate_dir_nofollow_and_provcat_access_denied_across_bundle_callers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Reject intermediate dir symlinks in local payload reads and propagate ProvcatAccessDenied cleanly."""
    from provui import evidence_api as ev_mod
    from provui.evidence_api import _open_rel_file_nofollow

    # 1. _open_rel_file_nofollow rejects invalid rel_parts and intermediate dir symlinks
    with pytest.raises(ValueError, match="invalid relative"):
        _open_rel_file_nofollow(tmp_path, ("..", "secret"))
    base = tmp_path / "run_base"
    outside = tmp_path / "outside"
    base.mkdir()
    outside.mkdir()
    (outside / "p").write_bytes(b"secret")
    (base / "evidence").symlink_to(outside)
    with pytest.raises(HTTPException) as ei_mid:
        _read_bounded_local_payload(base / "evidence" / "p", 1024, base_dir=base)
    assert ei_mid.value.status_code == 400

    # 2. ProvcatAccessDenied propagates across inventory (redacted), payload (403), and output (403)
    store = SqliteStore(tmp_path / "ev_acl.db")
    runs_root = tmp_path / "runs_acl"
    runs_root.mkdir()
    cat_root = tmp_path / "cat_acl"
    cat_root.mkdir()
    cfg_path = tmp_path / "provcat_acl.yaml"
    cfg_doc = {
        "stores": {"local": {"driver": "file", "root": str(cat_root)}},
        "schemes": {
            "run": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "pass_selector": True,
                "target": "local:///runs/{org}/{domain}/{env}/{path}",
            },
        },
    }
    cfg_path.write_text(yaml.safe_dump(cfg_doc), encoding="utf-8")
    pinned = "run://acme/fin/dev/r_acl?at=commit:" + "a" * 64
    inv_sha = "b" * 64
    tmp_ev = tmp_path / "tmp_ev_acl"
    tmp_ev.mkdir()
    rec = EvidenceRecorder("r_acl", "alice@example.com", tmp_ev, store=store)
    rec.emit("run_created", "runner", data={"agent_id": "a", "org": "acme", "domain": "fin", "env": "dev"})
    rec.emit(
        "sandbox_started",
        "runner",
        confidence="observed",
        payload=inv_sha,
        data={"runtime_inventory_sha256": inv_sha},
    )
    rec.emit(
        "output_artifact_created",
        "outputs",
        refs=["run://acme/fin/dev/r_acl/output/out.txt"],
        data={"path": "out.txt", "sha256": inv_sha, "bytes": 4},
    )
    rec.emit("run_completed", "runner", data={"status": "completed"})
    rec.close()
    with sqlite3.connect(tmp_path / "ev_acl.db") as conn:
        conn.execute("UPDATE provevi_runs SET pinned_bundle = ? WHERE run_id = ?", (pinned, "r_acl"))
        conn.commit()

    class _DenyAllFs:
        def info(self, _path: str) -> dict[str, Any]:
            raise ProvcatAccessDenied("hook denied read")

        def open(self, _path: str, _mode: str) -> Any:
            raise ProvcatAccessDenied("hook denied read")

    class _DenyCat:
        def fs(self, *, register: bool = False) -> Any:
            return _DenyAllFs()

    monkeypatch.setattr(ev_mod, "_open_bundle_catalog", lambda *_a, **_kw: _DenyCat())
    monkeypatch.setattr(
        ev_mod,
        "read_bundle_file",
        lambda *_a, **_kw: (_ for _ in ()).throw(ProvcatAccessDenied("hook denied bundle")),
    )

    provider, headers = _make_auth(tmp_path)
    app = create_app(
        auth_provider=provider,
        broker=AllowAllBroker(),
        evidence_store=store,
        catalog_source=YamlConfig(cfg_path),
    )
    app.state.job_supervisor = SimpleNamespace(runs_root=runs_root)

    async def _check() -> None:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            r_ev = await client.get("/api/v1/evidence/runs/r_acl", headers=headers)
            assert r_ev.status_code == 200
            ri = r_ev.json()["runtime_inventory"]
            assert ri["redacted"] is True
            assert "catalog access required" in ri["error"]

            r_pay = await client.get(f"/api/v1/evidence/runs/r_acl/payloads/{inv_sha}", headers=headers)
            assert r_pay.status_code == 403

            r_out = await client.get("/api/v1/evidence/runs/r_acl/outputs/out.txt", headers=headers)
            assert r_out.status_code == 403

    asyncio.run(_check())
