"""Tests for Stage 1.5C provui Evidence workspace runtime_inventory and code_turns API."""

from __future__ import annotations

import asyncio
import json
import shutil
import sqlite3
from pathlib import Path
from typing import Any

import httpx
import pytest
import yaml

from provcat import Catalog, YamlConfig
from provevi import SqliteStore
from provevi.events import canonical, sha256_bytes
from provrun.access import Grant
from provrun.evidence import EvidenceRecorder
from provrun.runtime_inventory import build_runtime_inventory
from provui import PasswordFileAuthProvider, add_user, create_app
from provui.broker import ActionRequest, AllowAllBroker


def _make_auth(tmp_path: Path) -> tuple[PasswordFileAuthProvider, dict[str, str]]:
    """Create a test PasswordFileAuthProvider and Bearer header for Alice."""
    users_file = tmp_path / "users.yaml"
    rec = add_user(
        users_file,
        user_id="alice",
        actor="alice@example.com",
        display_name="Alice Researcher",
        org="acme",
        roles=["researcher", "systems", "compliance"],
        password="correct-horse-battery-staple",
    )
    provider = PasswordFileAuthProvider(users_file=users_file, session_secret="s" * 32)
    token = provider.issue_bearer_token(rec.principal)
    return provider, {"Authorization": f"Bearer {token}"}


class _NoBodiesBroker(AllowAllBroker):
    """Broker granting evidence.read while denying evidence.bodies."""

    def decide_action(self, request: ActionRequest) -> Grant:
        """Deny evidence.bodies requests while delegating all other actions."""
        if request.action == "evidence.bodies":
            return Grant(
                id="grant-no-bodies",
                uri=request.resource,
                mode="api",
                decision="deny",
                reason="evidence.bodies denied by test policy",
                expires_at=None,
                policy="no_bodies_test",
            )
        return super().decide_action(request)


async def _get_json(app: Any, path: str, headers: dict[str, str]) -> tuple[int, dict[str, Any]]:
    """Issue one ASGI GET request and return (status_code, json_body)."""
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        resp = await client.get(path, headers=headers)
        return resp.status_code, resp.json()


def _seed_code_mode_run(
    store: SqliteStore,
    runs_root: Path,
    run_id: str,
    *,
    include_inventory: bool = True,
    include_orphan_call: bool = False,
    pinned_bundle: str | None = None,
) -> dict[str, Any]:
    """Record a sealed run with optional runtime_inventory, code_executed turns, and linked calls."""
    run_folder = runs_root / run_id
    ev_dir = run_folder / "evidence"
    ev_dir.mkdir(parents=True, exist_ok=True)
    rec = EvidenceRecorder(run_id, "alice@example.com", ev_dir, store=store)
    rec.emit(
        "run_created",
        "runner",
        data={
            "org": "acme",
            "domain": "risk",
            "env": "dev",
            "spec": {"name": "analyst", "backend": "pydantic-ai", "model": "gpt-4o", "tool_mode": "code"},
        },
    )

    inv_doc: dict[str, Any] | None = None
    inv_sha: str | None = None
    if include_inventory:
        inv_doc, inv_sha = build_runtime_inventory(
            runtime_kind="docker",
            facts={
                "os": "linux",
                "arch": "x86_64",
                "interpreters": {"python3": "3.13.2", "bash": "GNU bash 5.2", "node": None},
                "packages": [
                    {"ecosystem": "python", "name": "pydantic", "version": "2.11.0"},
                    {"ecosystem": "python", "name": "httpx", "version": "0.28.1"},
                ],
                "path_executables": ["bash", "python3", "sqlite3"],
            },
            image={
                "uri": "image://acme/risk/dev/py313?at=commit:" + "a" * 40,
                "digest": "sha256:" + "1" * 64,
                "image_id": "sha256:" + "2" * 64,
                "lineage": {
                    "source_code": "code://acme/risk/dev/app",
                    "dockerfile": "Dockerfile",
                    "lockfile_sha256": None,
                    "base_image": "python:3.13-slim",
                },
            },
            code_pkg=None,
            tools_manifest={"schema_version": 1, "tools": ["mcp-call", "llm-call"]},
        )
        rec.emit(
            "sandbox_started",
            "PydanticAIBackend",
            data={"agent": "analyst", "backend": "pydantic-ai", "runtime_inventory_sha256": inv_sha},
            payload=inv_doc,
        )
    else:
        rec.emit("sandbox_started", "PydanticAIBackend", data={"agent": "analyst", "backend": "pydantic-ai"})

    if include_inventory:
        # Host-observed MCP tool call and RLM model call linked to turn_1
        rec.emit(
            "tool_called",
            "BrokerGateway",
            confidence="observed",
            data={
                "tool": "sql/query",
                "code_turn_id": "turn_1",
                "status": "ok",
                "duration": 14.5,
                "secret_note": "should-not-leak-below-bodies",
            },
            payload={"arguments": {"sql": "SELECT 1"}, "result": {"rows": [{"x": 1}]}},
        )
        rec.emit(
            "model_called",
            "BrokerGateway",
            confidence="observed",
            data={
                "model": "gpt-4o-mini",
                "model_uri": "model://acme/risk/dev/fast",
                "code_turn_id": "turn_1",
                "input_tokens": 20,
                "output_tokens": 8,
                "cost_usd": 0.0001,
                "raw_prompt_hint": "private-hint",
            },
            payload={"prompt": "summarize", "text": "done"},
        )
        # Non-observed (inferred) call carrying code_turn_id MUST NOT be linked as host-observed
        rec.emit(
            "tool_called",
            "UntrustedSelfReport",
            confidence="inferred",
            data={"tool": "spoofed", "code_turn_id": "turn_1"},
        )
        # Observed call without code_turn_id MUST NOT be linked
        rec.emit(
            "tool_called",
            "BrokerGateway",
            confidence="observed",
            data={"tool": "direct/ping", "status": "ok"},
        )
        script = "print('top 5')\n"
        stdout = "top 5\n"
        rec.emit(
            "code_executed",
            "CodeModeToolset",
            data={
                "code_turn_id": "turn_1",
                "turn_index": 1,
                "lang": "python",
                "exit_code": 0,
                "timed_out": False,
                "duration_ms": 42.2,
                "stdout_bytes": len(stdout),
                "stderr_bytes": 0,
                "truncated_inline": False,
                "script_sha256": sha256_bytes(script.encode()),
                "stdout_sha256": sha256_bytes(stdout.encode()),
                "stderr_sha256": sha256_bytes(b""),
                "stdout_path": "/scratch/turns/turn_1_stdout.txt",
                "stderr_path": "/scratch/turns/turn_1_stderr.txt",
                "container_recycled": True,
                "warnings": ["container had 2 running PIDs; recycled container"],
            },
            payload={"script": script, "stdout": stdout, "stderr": ""},
        )

    if include_orphan_call:
        rec.emit(
            "tool_called",
            "BrokerGateway",
            confidence="observed",
            data={"tool": "sql/slow_query", "code_turn_id": "turn_2", "status": "error"},
            payload={"error": "cancelled"},
        )

    rec.emit("run_completed", "runner", data={"status": "completed"})
    rec.close()
    if pinned_bundle is not None:
        with sqlite3.connect(store.path) as conn:
            conn.execute("UPDATE provevi_runs SET pinned_bundle = ? WHERE run_id = ?", (pinned_bundle, run_id))
            conn.commit()
    return {"folder": run_folder, "inv_doc": inv_doc, "inv_sha": inv_sha}


def test_stage1_5c_runtime_inventory_and_code_turns_rbac_and_linking(tmp_path: Path) -> None:
    """Verify runtime_inventory and code_turns API payload with and without evidence.bodies."""
    runs_root = tmp_path / "runs"
    store = SqliteStore(tmp_path / "evidence.db")
    plain_info = _seed_code_mode_run(store, runs_root, "run-plain-001", include_inventory=False)
    del plain_info
    cm_info = _seed_code_mode_run(store, runs_root, "run-cm-001", include_inventory=True, include_orphan_call=True)

    auth, headers = _make_auth(tmp_path)
    app = create_app(auth_provider=auth, broker=AllowAllBroker(), evidence_store=store)

    # 1. Non-Code-Mode run has runtime_inventory=None and code_turns=[]
    st_plain, body_plain = asyncio.run(_get_json(app, "/api/v1/evidence/runs/run-plain-001", headers))
    assert st_plain == 200
    assert body_plain["runtime_inventory"] is None
    assert body_plain["code_turns"] == []

    # 2. Code Mode run WITH evidence.bodies returns verified inventory + grouped turns + orphan turn
    st_cm, body_cm = asyncio.run(_get_json(app, "/api/v1/evidence/runs/run-cm-001", headers))
    assert st_cm == 200
    assert body_cm["has_bodies_access"] is True

    ri = body_cm["runtime_inventory"]
    assert ri is not None
    assert ri["available"] is True and ri["redacted"] is False and ri["error"] is None
    assert ri["sha256"] == cm_info["inv_sha"]
    assert ri["payload_sha256"] == cm_info["inv_sha"]
    assert ri["inventory"]["runtime_kind"] == "docker"
    assert ri["inventory"]["os"] == "linux"
    assert ri["inventory"]["arch"] == "x86_64"
    assert len(ri["inventory"]["packages"]) == 2
    assert ri["inventory"]["path_executables"] == ["bash", "python3", "sqlite3"]
    assert ri["inventory"]["tools_manifest"]["tools"] == ["mcp-call", "llm-call"]

    turns = body_cm["code_turns"]
    assert len(turns) == 2
    t1, t2 = turns[0], turns[1]
    assert t1["orphan"] is False
    assert t1["code_turn_id"] == "turn_1"
    assert t1["turn_index"] == 1
    assert t1["lang"] == "python"
    assert t1["exit_code"] == 0
    assert t1["stdout_path"] == "/scratch/turns/turn_1_stdout.txt"
    assert t1["stderr_path"] == "/scratch/turns/turn_1_stderr.txt"
    assert t1["container_recycled"] is True
    assert len(t1["warnings"]) == 1
    assert t1["payload"] is not None
    # Strictly only the 2 host-observed calls linked to turn_1 (excludes reported & untagged calls)
    assert len(t1["linked_calls"]) == 2
    assert [c["type"] for c in t1["linked_calls"]] == ["tool_called", "model_called"]
    assert all(c["confidence"] == "observed" for c in t1["linked_calls"])
    assert t1["linked_calls"][0]["data"]["secret_note"] == "should-not-leak-below-bodies"

    # Orphan turn_2 has linked observed call even without code_executed
    assert t2["orphan"] is True
    assert t2["code_turn_id"] == "turn_2"
    assert t2["exit_code"] is None
    assert t2["payload"] is None
    assert len(t2["linked_calls"]) == 1
    assert t2["linked_calls"][0]["data"]["tool"] == "sql/slow_query"

    # Turn script/stdout payload is fetchable via existing /payloads/{sha256} endpoint
    st_pay, body_pay = asyncio.run(
        _get_json(app, f"/api/v1/evidence/runs/run-cm-001/payloads/{t1['payload']}", headers)
    )
    assert st_pay == 200
    assert body_pay["content"]["script"] == "print('top 5')\n"
    assert body_pay["content"]["stdout"] == "top 5\n"

    # 3. Same run WITHOUT evidence.bodies strictly redacts inventory and turn bodies/paths/warnings
    app_nb = create_app(auth_provider=auth, broker=_NoBodiesBroker(), evidence_store=store)
    st_nb, body_nb = asyncio.run(_get_json(app_nb, "/api/v1/evidence/runs/run-cm-001", headers))
    assert st_nb == 200
    assert body_nb["has_bodies_access"] is False

    ri_nb = body_nb["runtime_inventory"]
    assert ri_nb is not None
    assert ri_nb["available"] is False
    assert ri_nb["redacted"] is True
    assert ri_nb["inventory"] is None
    assert ri_nb["sha256"] == cm_info["inv_sha"]

    t1_nb = body_nb["code_turns"][0]
    assert t1_nb["code_turn_id"] == "turn_1"
    assert t1_nb["duration_ms"] == 42.2
    assert t1_nb["stdout_path"] is None
    assert t1_nb["stderr_path"] is None
    assert t1_nb["container_recycled"] is None
    assert t1_nb["warnings"] == []
    assert "secret_note" not in t1_nb["linked_calls"][0]["data"]
    assert "raw_prompt_hint" not in t1_nb["linked_calls"][1]["data"]
    assert t1_nb["linked_calls"][1]["data"]["input_tokens"] == 20

    # Payload endpoint remains 403 without evidence.bodies
    st_pay_nb, _ = asyncio.run(_get_json(app_nb, f"/api/v1/evidence/runs/run-cm-001/payloads/{t1['payload']}", headers))
    assert st_pay_nb == 403


def test_stage1_5c_runtime_inventory_bundle_fallback_and_failure_modes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify catalog pinned_bundle fallback and fail-closed error handling for runtime_inventory."""
    import provui.evidence_api as ev_mod

    # Set up rooted local file catalog containing a committed run:// bundle
    store_root = tmp_path / "cat_store"
    cat_cfg = {
        "stores": {"local": {"driver": "file", "root": str(store_root)}},
        "schemes": {
            "run": {
                "parts": ["org", "domain", "env", "run_id"],
                "rest": "path",
                "target": "local:///runs/{org}/{domain}/{env}/{run_id}/{path}",
            },
        },
    }
    cat_path = tmp_path / "provcat.yaml"
    cat_path.write_text(yaml.safe_dump(cat_cfg), encoding="utf-8")
    cat = Catalog.open(str(cat_path))

    runs_root = tmp_path / "runs"
    store = SqliteStore(tmp_path / "evidence.db")
    bundle_uri = "run://acme/risk/dev/run-bundle-001"
    info = _seed_code_mode_run(store, runs_root, "run-bundle-001", include_inventory=True)
    inv_sha = info["inv_sha"]
    assert inv_sha is not None
    raw_inv_bytes = (info["folder"] / "evidence" / "payloads" / inv_sha).read_bytes()
    cat.put(f"{bundle_uri}/evidence/payloads/{inv_sha}", raw_inv_bytes)
    pinned = str(cat.commit(bundle_uri, "commit bundle"))
    with sqlite3.connect(store.path) as conn:
        conn.execute(
            "UPDATE provevi_runs SET bundle_uri = ?, pinned_bundle = ? WHERE run_id = ?",
            (bundle_uri, pinned, "run-bundle-001"),
        )
        conn.commit()

    # Remove the local run folder so evidence_api must fall back to pinned_bundle in catalog
    shutil.rmtree(info["folder"])

    auth, headers = _make_auth(tmp_path)
    app = create_app(
        auth_provider=auth,
        broker=AllowAllBroker(),
        catalog_source=YamlConfig(cat_path),
        evidence_store=store,
    )

    st_b, body_b = asyncio.run(_get_json(app, "/api/v1/evidence/runs/run-bundle-001", headers))
    assert st_b == 200
    assert body_b["runtime_inventory"]["available"] is True
    assert body_b["runtime_inventory"]["inventory"]["runtime_kind"] == "docker"

    # Missing payload -> inline error without crashing page
    info_miss = _seed_code_mode_run(store, runs_root, "run-miss-001", include_inventory=True)
    (info_miss["folder"] / "evidence" / "payloads" / info_miss["inv_sha"]).unlink()
    st_m, body_m = asyncio.run(_get_json(app, "/api/v1/evidence/runs/run-miss-001", headers))
    assert st_m == 200
    assert body_m["runtime_inventory"]["available"] is False
    assert "unavailable" in body_m["runtime_inventory"]["error"]

    # Tampered payload (SHA-256 integrity failure inside _safe_payload_bytes) -> inline error
    info_tamp = _seed_code_mode_run(store, runs_root, "run-tamp-001", include_inventory=True)
    (info_tamp["folder"] / "evidence" / "payloads" / info_tamp["inv_sha"]).write_bytes(b'{"tampered":true}')
    st_t, body_t = asyncio.run(_get_json(app, "/api/v1/evidence/runs/run-tamp-001", headers))
    assert st_t == 200
    assert body_t["runtime_inventory"]["available"] is False
    assert "SHA-256" in body_t["runtime_inventory"]["error"]

    # Oversized payload -> inline size limit error
    _seed_code_mode_run(store, runs_root, "run-big-001", include_inventory=True)
    monkeypatch.setattr(ev_mod, "_MAX_RUNTIME_INVENTORY_BYTES", 16)
    st_big, body_big = asyncio.run(_get_json(app, "/api/v1/evidence/runs/run-big-001", headers))
    assert st_big == 200
    assert body_big["runtime_inventory"]["available"] is False
    assert "size limit" in body_big["runtime_inventory"]["error"]
    monkeypatch.undo()

    # Invalid JSON payload, non-object JSON payload, and canonical SHA-256 mismatch
    for rid, raw_bytes, err_needle in (
        ("run-badjson-001", b"{not-json", "not valid JSON"),
        ("run-listjson-001", b"[1, 2, 3]", "JSON object"),
        ("run-mismatch-001", canonical({"schema_version": 1, "runtime_kind": "bwrap"}).encode("utf-8"), "mismatch"),
    ):
        rf = runs_root / rid
        ev_dir = rf / "evidence"
        ev_dir.mkdir(parents=True, exist_ok=True)
        pay_sha = sha256_bytes(raw_bytes)
        declared_sha = "f" * 64 if rid == "run-mismatch-001" else pay_sha
        rec = EvidenceRecorder(rid, "alice@example.com", ev_dir, store=store)
        rec.emit("run_created", "runner", data={"org": "acme", "domain": "risk", "env": "dev"})
        # Write raw payload directly to payloads dir and reference its sha in event payload
        pay_path = rf / "evidence" / "payloads" / pay_sha
        pay_path.parent.mkdir(parents=True, exist_ok=True)
        pay_path.write_bytes(raw_bytes)
        ev = rec.emit(
            "sandbox_started",
            "PydanticAIBackend",
            data={"runtime_inventory_sha256": declared_sha},
        )
        # Patch event line in SQLite / events.jsonl with explicit payload sha256 pointing to raw_bytes
        ev_file = rf / "evidence" / "events.jsonl"
        lines = ev_file.read_text(encoding="utf-8").splitlines()
        patched: list[str] = []
        for ln in lines:
            obj = json.loads(ln)
            if obj.get("seq") == ev.seq:
                obj["payload"] = pay_sha
            patched.append(json.dumps(obj, sort_keys=True))
        ev_file.write_text("\n".join(patched) + "\n", encoding="utf-8")
        with sqlite3.connect(store.path) as conn:
            row_ev = conn.execute(
                "SELECT line FROM provevi_events WHERE run_id = ? AND seq = ?", (rid, ev.seq)
            ).fetchone()
            assert row_ev is not None
            ev_obj = json.loads(row_ev[0])
            ev_obj["payload"] = pay_sha
            conn.execute(
                "UPDATE provevi_events SET payload = ?, line = ? WHERE run_id = ? AND seq = ?",
                (pay_sha, json.dumps(ev_obj, sort_keys=True), rid, ev.seq),
            )
            conn.commit()
        rec.close()

        st_x, body_x = asyncio.run(_get_json(app, f"/api/v1/evidence/runs/{rid}", headers))
        assert st_x == 200
        assert body_x["runtime_inventory"]["available"] is False
        assert err_needle in body_x["runtime_inventory"]["error"]


def test_stage1_5c_r1_must_fixes_and_100_coverage(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify every R1 MUST-FIX: schema validation, NaN/Inf, bounded reads, duplicate/orphan turn ordering."""
    import provui.evidence_api as ev_mod
    from provui.evidence_api import (
        _read_bounded_bundle_file,
        _read_bounded_local_payload,
        _safe_payload_bytes_bounded,
        _validate_runtime_inventory_doc,
    )

    # --- MF-1: Schema validation rejects every malformed runtime_inventory.json shape ---
    valid_doc: dict[str, Any] = {
        "schema_version": 1,
        "runtime_kind": "docker",
        "os": "linux",
        "arch": "x86_64",
        "interpreters": {"python3": "3.13.2", "node": None},
        "packages": [{"ecosystem": "python", "name": "httpx", "version": "0.28.1"}],
        "path_executables": ["python3"],
        "image": {
            "uri": "image://a/b/c/d",
            "digest": "sha256:" + "1" * 64,
            "image_id": None,
            "lineage": {"base_image": "py"},
        },
        "code_pkg": {"uri": "code+pkg://a/b/c/e", "sha256": "a" * 64, "lockfile": "uv.lock"},
        "tools_manifest": {"schema_version": 1},
    }
    assert _validate_runtime_inventory_doc(valid_doc) is None
    for mut, needle in (
        ({"runtime_kind": ""}, "runtime_kind"),
        ({"os": 123}, "'os'"),
        ({"arch": None}, "'arch'"),
        ({"interpreters": "bad"}, "interpreters"),
        ({"interpreters": {"python3": 123}}, "interpreters"),
        ({"packages": "not-a-list"}, "packages"),
        ({"packages": [{"ecosystem": "python", "name": 1, "version": "1"}]}, "packages"),
        ({"path_executables": [123]}, "path_executables"),
        ({"image": "not-a-dict"}, "'image'"),
        ({"image": {"uri": 123}}, "image.uri"),
        ({"image": {"lineage": {"base": 99}}}, "image.lineage"),
        ({"code_pkg": []}, "'code_pkg'"),
        ({"code_pkg": {"lockfile": 42}}, "code_pkg.lockfile"),
        ({"tools_manifest": ["bad"]}, "tools_manifest"),
    ):
        bad_doc = {**valid_doc, **mut}
        err = _validate_runtime_inventory_doc(bad_doc)
        assert err is not None and needle in err, (mut, err)

    # --- MF-3: Bounded local & catalog bundle payload readers ---
    # Local directory at payload path rejected (non-regular), OSError on open rejected, symlink rejected
    dir_p = tmp_path / "dir_payload"
    dir_p.mkdir()
    with pytest.raises(ev_mod.HTTPException) as exc_dir:
        _read_bounded_local_payload(dir_p, 1024)
    assert exc_dir.value.status_code == 400 and "regular file" in str(exc_dir.value.detail)

    sym_target = tmp_path / "target.bin"
    sym_target.write_bytes(b"hello")
    sym_p = tmp_path / "sym_payload"
    sym_p.symlink_to(sym_target)
    with pytest.raises(ev_mod.HTTPException) as exc_sym:
        _read_bounded_local_payload(sym_p, 1024)
    assert exc_sym.value.status_code == 400
    assert str(tmp_path) not in str(exc_sym.value.detail)

    # MF-R2-3: FIFO at payload path fails immediately (O_NONBLOCK) without hanging event loop
    fifo_p = tmp_path / "fifo_payload"
    ev_mod.os.mkfifo(fifo_p)
    with pytest.raises(ev_mod.HTTPException) as exc_fifo:
        _read_bounded_local_payload(fifo_p, 1024)
    assert exc_fifo.value.status_code == 400 and "regular file" in str(exc_fifo.value.detail)

    # Chunk exceeding max_bytes even if st_size lied (e.g., growing file) triggers len(chunk) > max_bytes
    real_f = tmp_path / "grow.bin"
    real_f.write_bytes(b"0123456789")
    orig_fstat = ev_mod.os.fstat
    monkeypatch.setattr(
        ev_mod.os,
        "fstat",
        lambda fd: type("St", (), {"st_mode": orig_fstat(fd).st_mode, "st_size": 1})(),
    )
    raw_g, too_big_g = _read_bounded_local_payload(real_f, 4)
    assert raw_g is None and too_big_g is True
    monkeypatch.undo()

    # Catalog bundle bounded reader: unpinned URI, oversized bundle payload, tampered bundle payload, symlinked local
    store_root = tmp_path / "cat_r1"
    cat_cfg = {
        "stores": {"local": {"driver": "file", "root": str(store_root)}},
        "schemes": {
            "run": {
                "parts": ["org", "domain", "env", "run_id"],
                "rest": "path",
                "target": "local:///runs/{org}/{domain}/{env}/{run_id}/{path}",
            },
        },
    }
    cat_path = tmp_path / "provcat_r1.yaml"
    cat_path.write_text(yaml.safe_dump(cat_cfg), encoding="utf-8")
    cat = Catalog.open(str(cat_path))
    assert _read_bounded_bundle_file(cat, "run://acme/risk/dev/unpinned", "evidence/payloads/x", 64) == (None, False)
    assert _read_bounded_bundle_file(cat, "run://acme/risk/dev/missing?at=commit:" + "a" * 40, "x", 64) == (None, False)

    runs_root = tmp_path / "runs_r1"
    store = SqliteStore(tmp_path / "ev_r1.db")
    info_b = _seed_code_mode_run(store, runs_root, "run-r1-bundle", include_inventory=True)
    inv_sha = info_b["inv_sha"]
    assert inv_sha is not None
    raw_inv = (info_b["folder"] / "evidence" / "payloads" / inv_sha).read_bytes()
    b_uri = "run://acme/risk/dev/run-r1-bundle"
    cat.put(f"{b_uri}/evidence/payloads/{inv_sha}", raw_inv)
    pinned_b = str(cat.commit(b_uri, "seed"))
    with sqlite3.connect(store.path) as conn:
        conn.execute("UPDATE provevi_runs SET pinned_bundle = ? WHERE run_id = ?", (pinned_b, "run-r1-bundle"))
        conn.commit()
    shutil.rmtree(info_b["folder"])

    # Oversized bundle payload returns too_large=True without buffering whole file
    assert _safe_payload_bytes_bounded(store, "run-r1-bundle", inv_sha, max_bytes=8, catalog=cat) == (None, True)
    # Tampered bundle payload raises HTTP 400
    cat.put(f"{b_uri}/evidence/payloads/{inv_sha}", b'{"tampered":true}')
    pinned_bad = str(cat.commit(b_uri, "tamper"))
    with sqlite3.connect(store.path) as conn:
        conn.execute("UPDATE provevi_runs SET pinned_bundle = ? WHERE run_id = ?", (pinned_bad, "run-r1-bundle"))
        conn.commit()
    with pytest.raises(ev_mod.HTTPException) as exc_bt:
        _safe_payload_bytes_bounded(store, "run-r1-bundle", inv_sha, max_bytes=1024 * 1024, catalog=cat)
    assert exc_bt.value.status_code == 400 and "SHA-256" in str(exc_bt.value.detail)

    # Symlinked local payload raises HTTP 400 in _safe_payload_bytes_bounded
    info_sym = _seed_code_mode_run(store, runs_root, "run-r1-sym", include_inventory=True)
    sym_pay = info_sym["folder"] / "evidence" / "payloads" / info_sym["inv_sha"]
    sym_pay.unlink()
    sym_pay.symlink_to(sym_target)
    with pytest.raises(ev_mod.HTTPException) as exc_sp:
        _safe_payload_bytes_bounded(store, "run-r1-sym", info_sym["inv_sha"], max_bytes=1024 * 1024)
    assert exc_sp.value.status_code == 400 and "symlink" in str(exc_sp.value.detail)

    # --- MF-2 (NaN/Infinity), MF-1 (API schema error), MF-4 (duplicate turn_id + no strip), MF-5 (seq order) ---
    auth, headers = _make_auth(tmp_path)
    app = create_app(
        auth_provider=auth, broker=AllowAllBroker(), catalog_source=YamlConfig(cat_path), evidence_store=store
    )

    def _write_raw_inv_run(rid: str, raw_bytes: bytes) -> None:
        rf = runs_root / rid
        ev_dir = rf / "evidence"
        ev_dir.mkdir(parents=True, exist_ok=True)
        pay_sha = sha256_bytes(raw_bytes)
        rec = EvidenceRecorder(rid, "alice@example.com", ev_dir, store=store)
        rec.emit("run_created", "runner", data={"org": "acme", "domain": "risk", "env": "dev"})
        pay_path = ev_dir / "payloads" / pay_sha
        pay_path.parent.mkdir(parents=True, exist_ok=True)
        pay_path.write_bytes(raw_bytes)
        ev = rec.emit("sandbox_started", "PydanticAIBackend", data={"runtime_inventory_sha256": pay_sha})
        assert ev is not None
        with sqlite3.connect(store.path) as conn:
            row_ev = conn.execute(
                "SELECT line FROM provevi_events WHERE run_id = ? AND seq = ?", (rid, ev.seq)
            ).fetchone()
            assert row_ev is not None
            ev_obj = json.loads(row_ev[0])
            ev_obj["payload"] = pay_sha
            conn.execute(
                "UPDATE provevi_events SET payload = ?, line = ? WHERE run_id = ? AND seq = ?",
                (pay_sha, json.dumps(ev_obj, sort_keys=True), rid, ev.seq),
            )
            conn.commit()
        rec.close()

    # MF-2 & MF-R2-1: NaN and overflowing floats (1e309 / -1e309) fail inline as invalid JSON
    for bad_rid, bad_payload in (
        ("run-r1-nan", b'{"runtime_kind":"docker","os":"linux","arch":"x86_64","x":NaN}'),
        (
            "run-r2-overflow",
            b'{"runtime_kind":"docker","os":"linux","arch":"x86_64","interpreters":{},"packages":[],"path_executables":[],"tools_manifest":{"v":1e309}}',
        ),
        (
            "run-r2-neg-overflow",
            b'{"runtime_kind":"docker","os":"linux","arch":"x86_64","interpreters":{},"packages":[],"path_executables":[],"tools_manifest":{"v":-1e309}}',
        ),
    ):
        _write_raw_inv_run(bad_rid, bad_payload)
        st_nan, body_nan = asyncio.run(_get_json(app, f"/api/v1/evidence/runs/{bad_rid}", headers))
        assert st_nan == 200
        assert body_nan["runtime_inventory"]["available"] is False
        assert "not valid JSON" in body_nan["runtime_inventory"]["error"]

    # Valid finite float inside tools_manifest passes parse_float cleanly
    finite_bytes = canonical(
        {
            "runtime_kind": "docker",
            "os": "linux",
            "arch": "x86_64",
            "interpreters": {},
            "packages": [],
            "path_executables": [],
            "tools_manifest": {"v": 1.5},
        }
    ).encode("utf-8")
    _write_raw_inv_run("run-r2-finite", finite_bytes)
    st_fin, body_fin = asyncio.run(_get_json(app, "/api/v1/evidence/runs/run-r2-finite", headers))
    assert st_fin == 200 and body_fin["runtime_inventory"]["available"] is True
    assert body_fin["runtime_inventory"]["inventory"]["tools_manifest"]["v"] == 1.5

    # MF-R3-1: Deeply nested (1200-deep) valid canonical runtime_inventory.json fails inline instead of RecursionError
    nested_tail = '{"a":' * 1200 + "[1]" + "}" * 1200
    deep_raw = (
        '{"arch":"x86_64","interpreters":{},"os":"linux","packages":[],'
        '"path_executables":[],"runtime_kind":"docker","tools_manifest":' + nested_tail + "}"
    ).encode("utf-8")
    _write_raw_inv_run("run-r3-deep", deep_raw)
    st_deep, body_deep = asyncio.run(_get_json(app, "/api/v1/evidence/runs/run-r3-deep", headers))
    assert st_deep == 200
    assert body_deep["runtime_inventory"]["available"] is False
    assert "nesting depth" in body_deep["runtime_inventory"]["error"]
    # Also verify list nesting depth triggers _check_json_tree
    deep_list = (
        b'{"arch":"x86_64","interpreters":{},"os":"linux","packages":[],"path_executables":[],"runtime_kind":"docker","tools_manifest":{"x":'
        + (b"[" * 40)
        + b"1"
        + (b"]" * 40)
        + b"}}"
    )
    _write_raw_inv_run("run-r3-deeplist", deep_list)
    st_dl, body_dl = asyncio.run(_get_json(app, "/api/v1/evidence/runs/run-r3-deeplist", headers))
    assert st_dl == 200 and body_dl["runtime_inventory"]["available"] is False
    assert "nesting depth" in body_dl["runtime_inventory"]["error"]

    # MF-R4-1: Lone UTF-16 surrogates in list element, dict value, or dict key fail inline (no HTTP 500)
    for rid_sur, doc_sur in (
        (
            "run-r4-sur-list",
            {
                "runtime_kind": "bwrap",
                "os": "linux",
                "arch": "x86_64",
                "interpreters": {},
                "packages": [],
                "path_executables": ["bad\udc80bin"],
            },
        ),
        (
            "run-r4-sur-val",
            {
                "runtime_kind": "bwrap",
                "os": "linux",
                "arch": "x86_64",
                "interpreters": {},
                "packages": [],
                "path_executables": [],
                "tools_manifest": {"k": "\ud800"},
            },
        ),
        (
            "run-r4-sur-key",
            {
                "runtime_kind": "bwrap",
                "os": "linux",
                "arch": "x86_64",
                "interpreters": {},
                "packages": [],
                "path_executables": [],
                "tools_manifest": {"\ud800": "v"},
            },
        ),
    ):
        _write_raw_inv_run(rid_sur, canonical(doc_sur).encode("utf-8"))
        st_s, body_s = asyncio.run(_get_json(app, f"/api/v1/evidence/runs/{rid_sur}", headers))
        assert st_s == 200
        assert body_s["runtime_inventory"]["available"] is False
        assert "surrogate" in body_s["runtime_inventory"]["error"]

    # Literal escaped backslash-u text ("\\ud800") is NOT a lone surrogate and passes cleanly
    lit_doc = {
        "runtime_kind": "bwrap",
        "os": "linux",
        "arch": "x86_64",
        "interpreters": {},
        "packages": [],
        "path_executables": ["\\ud800"],
    }
    _write_raw_inv_run("run-r4-lit-ok", canonical(lit_doc).encode("utf-8"))
    st_lit, body_lit = asyncio.run(_get_json(app, "/api/v1/evidence/runs/run-r4-lit-ok", headers))
    assert st_lit == 200 and body_lit["runtime_inventory"]["available"] is True
    assert body_lit["runtime_inventory"]["inventory"]["path_executables"] == ["\\ud800"]

    # MF-1 via API: valid canonical JSON failing schema check returns inline error
    bad_schema_bytes = canonical(
        {"runtime_kind": "docker", "os": "linux", "arch": "x86_64", "interpreters": {}, "packages": "oops"}
    ).encode("utf-8")
    _write_raw_inv_run("run-r1-schema", bad_schema_bytes)
    st_sch, body_sch = asyncio.run(_get_json(app, "/api/v1/evidence/runs/run-r1-schema", headers))
    assert st_sch == 200
    assert body_sch["runtime_inventory"]["available"] is False
    assert "packages" in body_sch["runtime_inventory"]["error"]

    # MF-4 & MF-5: Early orphan turn + duplicate code_turn_id partitioned by seq + whitespace-padded ID not merged
    rf_ord = runs_root / "run-r1-order"
    ev_ord = rf_ord / "evidence"
    ev_ord.mkdir(parents=True, exist_ok=True)
    rec = EvidenceRecorder("run-r1-order", "alice@example.com", ev_ord, store=store)
    rec.emit("run_created", "runner", data={"org": "acme", "domain": "risk", "env": "dev"})
    # seq 2: early orphan call (turn_0 never emits code_executed)
    rec.emit("tool_called", "BrokerGateway", confidence="observed", data={"tool": "early", "code_turn_id": "turn_0"})
    # seq 3: call for first turn_1
    rec.emit(
        "tool_called", "BrokerGateway", confidence="observed", data={"tool": "first_call", "code_turn_id": "turn_1"}
    )
    # seq 4: whitespace-padded " turn_1 " MUST NOT merge into "turn_1"
    rec.emit(
        "tool_called", "BrokerGateway", confidence="observed", data={"tool": "padded_call", "code_turn_id": " turn_1 "}
    )
    # seq 5: first code_executed for turn_1
    rec.emit(
        "code_executed",
        "CodeModeToolset",
        data={"code_turn_id": "turn_1", "turn_index": 1, "lang": "python", "exit_code": 0, "timed_out": False},
    )
    # seq 6: call for second duplicate turn_1
    rec.emit(
        "tool_called", "BrokerGateway", confidence="observed", data={"tool": "second_call", "code_turn_id": "turn_1"}
    )
    # seq 7: second code_executed for duplicate turn_1
    rec.emit(
        "code_executed",
        "CodeModeToolset",
        data={"code_turn_id": "turn_1", "turn_index": 2, "lang": "python", "exit_code": 0, "timed_out": False},
    )
    rec.emit("run_completed", "runner", data={"status": "completed"})
    rec.close()

    st_ord, body_ord = asyncio.run(_get_json(app, "/api/v1/evidence/runs/run-r1-order", headers))
    assert st_ord == 200
    turns = body_ord["code_turns"]
    # Chronological order by seq: [turn_0 (seq 2), " turn_1 " (seq 4), turn_1 #1 (seq 5), turn_1 #2 (seq 7)]
    assert [t["seq"] for t in turns] == sorted(t["seq"] for t in turns)
    assert turns[0]["orphan"] is True and turns[0]["code_turn_id"] == "turn_0"
    assert turns[1]["orphan"] is True and turns[1]["code_turn_id"] == " turn_1 "
    assert turns[2]["orphan"] is False and [c["data"]["tool"] for c in turns[2]["linked_calls"]] == ["first_call"]
    assert turns[3]["orphan"] is False and [c["data"]["tool"] for c in turns[3]["linked_calls"]] == ["second_call"]
    assert turns[0]["container_recycled"] is None


def test_stage1_5d1_provui_evidence_and_judge_hardening(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify PR 1.5D-1 provui hardening: schema checks, observed confidence, catalog RBAC, caps, and dynamic judges."""
    import os

    import provui.eval_api as eval_mod
    import provui.evidence_api as ev_mod
    import provui.worker as worker_mod
    from provcat import ProvcatError
    from provui.evidence_api import (
        _read_bounded_bundle_file,
        _read_bounded_local_payload,
        _validate_runtime_inventory_doc,
    )

    # 1. schema_version and scanners validation
    base_doc: dict[str, Any] = {
        "schema_version": 1,
        "runtime_kind": "bwrap",
        "os": "linux",
        "arch": "x86_64",
        "interpreters": {},
        "packages": [],
        "path_executables": [],
        "scanners": [],
    }
    assert _validate_runtime_inventory_doc(base_doc) is None
    assert _validate_runtime_inventory_doc({**base_doc, "schema_version": None, "scanners": None}) is None
    for mut, needle in (
        ({"schema_version": 0}, "schema_version"),
        ({"schema_version": True}, "schema_version"),
        ({"schema_version": "1"}, "schema_version"),
        ({"scanners": "not-a-list"}, "scanners"),
    ):
        err = _validate_runtime_inventory_doc({**base_doc, **mut})
        assert err is not None and needle in err

    # 2. _read_bounded_local_payload closes fd if os.fdopen fails
    f_ok = tmp_path / "fdopen_fail.bin"
    f_ok.write_bytes(b"abc")
    closed_fds: list[int] = []
    orig_close = os.close

    def _track_close(fd: int) -> None:
        closed_fds.append(fd)
        orig_close(fd)

    monkeypatch.setattr(ev_mod.os, "fdopen", lambda _fd, _mode: (_ for _ in ()).throw(OSError("boom")))
    monkeypatch.setattr(ev_mod.os, "close", _track_close)
    with pytest.raises(OSError, match="boom"):
        _read_bounded_local_payload(f_ok, 128)
    assert len(closed_fds) == 1
    monkeypatch.undo()

    # 3. _read_bounded_bundle_file rejects bad rel_paths, non-file types, and oversized entries without fs.open()
    class _FakeFs:
        def __init__(
            self,
            size: int | None,
            *,
            entry_type: str | None = "file",
            raise_info: Exception | None = None,
        ) -> None:
            self._size = size
            self._entry_type = entry_type
            self._raise_info = raise_info
            self.opened = False

        def info(self, _path: str) -> dict[str, Any]:
            if self._raise_info is not None:
                raise self._raise_info
            return {"type": self._entry_type, "size": self._size}

        def open(self, _path: str, _mode: str) -> Any:
            self.opened = True
            raise AssertionError("fs.open should not be called when info() short-circuits")

    class _FakeCatalog:
        def __init__(self, fs_obj: Any) -> None:
            self._fs = fs_obj

        def fs(self, *, register: bool = False) -> Any:
            del register
            return self._fs

    pin = "run://acme/risk/dev/r1?at=commit:" + "a" * 40
    fs_big = _FakeFs(size=9999)
    for bad_rel in ("", "/", "a/../b", "a/./b", "a//b"):
        assert _read_bounded_bundle_file(_FakeCatalog(fs_big), pin, bad_rel, 64) == (None, False)
    assert _read_bounded_bundle_file(_FakeCatalog(fs_big), pin, "evidence/payloads/x", 64) == (None, True)
    assert fs_big.opened is False
    fs_dir = _FakeFs(size=0, entry_type="directory")
    assert _read_bounded_bundle_file(_FakeCatalog(fs_dir), pin, "evidence/payloads/x", 64) == (None, False)
    assert fs_dir.opened is False
    fs_miss = _FakeFs(size=None, raise_info=FileNotFoundError("missing"))
    assert _read_bounded_bundle_file(_FakeCatalog(fs_miss), pin, "evidence/payloads/x", 64) == (None, False)
    assert fs_miss.opened is False

    # 4. Non-observed sandbox_started/code_executed ignored; missing payload ref fails inline; warnings capped
    runs_root = tmp_path / "runs_d1"
    store = SqliteStore(tmp_path / "ev_d1.db")

    rf_unobs = runs_root / "run-d1-unobs"
    ev_unobs = rf_unobs / "evidence"
    ev_unobs.mkdir(parents=True, exist_ok=True)
    rec = EvidenceRecorder("run-d1-unobs", "alice@example.com", ev_unobs, store=store)
    rec.emit("run_created", "runner", data={"org": "acme", "domain": "risk", "env": "dev"})
    rec.emit(
        "sandbox_started",
        "SelfReport",
        confidence="inferred",
        data={"runtime_inventory_sha256": "a" * 64},
        payload={"runtime_kind": "fake"},
    )
    rec.emit(
        "code_executed",
        "SelfReport",
        confidence="inferred",
        data={"code_turn_id": "turn_spoof", "turn_index": 1, "lang": "python", "exit_code": 0},
    )
    rec.emit(
        "code_executed",
        "CodeModeToolset",
        confidence="observed",
        data={
            "code_turn_id": "turn_real",
            "turn_index": 1,
            "lang": "python",
            "exit_code": 0,
            "warnings": [f"w{i}-" + ("x" * 700) for i in range(40)],
        },
    )
    rec.emit("run_completed", "runner", data={"status": "completed"})
    rec.close()

    rf_nopay = runs_root / "run-d1-nopay"
    ev_nopay = rf_nopay / "evidence"
    ev_nopay.mkdir(parents=True, exist_ok=True)
    rec2 = EvidenceRecorder("run-d1-nopay", "alice@example.com", ev_nopay, store=store)
    rec2.emit("run_created", "runner", data={"org": "acme", "domain": "risk", "env": "dev"})
    rec2.emit(
        "sandbox_started",
        "PydanticAIBackend",
        confidence="observed",
        data={"runtime_inventory_sha256": "b" * 64},
    )
    rec2.emit("run_completed", "runner", data={"status": "completed"})
    rec2.close()

    auth, headers = _make_auth(tmp_path)
    app = create_app(auth_provider=auth, broker=AllowAllBroker(), evidence_store=store)

    st_u, body_u = asyncio.run(_get_json(app, "/api/v1/evidence/runs/run-d1-unobs", headers))
    assert st_u == 200
    assert body_u["runtime_inventory"] is None
    assert len(body_u["code_turns"]) == 1
    assert body_u["code_turns"][0]["code_turn_id"] == "turn_real"
    assert len(body_u["code_turns"][0]["warnings"]) == 32
    assert all(len(w) == 512 for w in body_u["code_turns"][0]["warnings"])

    st_np, body_np = asyncio.run(_get_json(app, "/api/v1/evidence/runs/run-d1-nopay", headers))
    assert st_np == 200
    assert body_np["runtime_inventory"]["available"] is False
    assert body_np["runtime_inventory"]["payload_sha256"] is None
    assert "missing or invalid" in body_np["runtime_inventory"]["error"]

    # 5. Catalog read denial -> redacted: True; ProvcatError -> inline error (no 500)
    store_root = tmp_path / "cat_d1"
    cat_cfg = {
        "stores": {"local": {"driver": "file", "root": str(store_root)}},
        "schemes": {
            "run": {
                "parts": ["org", "domain", "env", "run_id"],
                "rest": "path",
                "target": "local:///runs/{org}/{domain}/{env}/{run_id}/{path}",
            },
        },
    }
    cat_path = tmp_path / "provcat_d1.yaml"
    cat_path.write_text(yaml.safe_dump(cat_cfg), encoding="utf-8")
    cat = Catalog.open(str(cat_path))
    info_cat = _seed_code_mode_run(store, runs_root, "run-d1-cat", include_inventory=True)
    b_uri = "run://acme/risk/dev/run-d1-cat"
    inv_sha = info_cat["inv_sha"]
    assert inv_sha is not None
    cat.put(
        f"{b_uri}/evidence/payloads/{inv_sha}", (info_cat["folder"] / "evidence" / "payloads" / inv_sha).read_bytes()
    )
    pinned_cat = str(cat.commit(b_uri, "seed"))
    with sqlite3.connect(store.path) as conn:
        conn.execute("UPDATE provevi_runs SET pinned_bundle = ? WHERE run_id = ?", (pinned_cat, "run-d1-cat"))
        conn.commit()
    shutil.rmtree(info_cat["folder"])

    class _NoCatalogReadBroker(AllowAllBroker):
        def decide_action(self, request: ActionRequest) -> Grant:
            if request.action == "catalog.read":
                return Grant(
                    id="grant-no-cat",
                    uri=request.resource,
                    mode="api",
                    decision="deny",
                    reason="catalog.read denied by test policy",
                    expires_at=None,
                    policy="no_cat_test",
                )
            return super().decide_action(request)

    app_nocat = create_app(
        auth_provider=auth,
        broker=_NoCatalogReadBroker(),
        catalog_source=YamlConfig(cat_path),
        evidence_store=store,
    )
    st_nc, body_nc = asyncio.run(_get_json(app_nocat, "/api/v1/evidence/runs/run-d1-cat", headers))
    assert st_nc == 200
    assert body_nc["runtime_inventory"]["available"] is False
    assert body_nc["runtime_inventory"]["redacted"] is True
    assert "catalog access required" in body_nc["runtime_inventory"]["error"]

    app_cat = create_app(
        auth_provider=auth,
        broker=AllowAllBroker(),
        catalog_source=YamlConfig(cat_path),
        evidence_store=store,
    )
    monkeypatch.setattr(
        ev_mod,
        "_open_bundle_catalog",
        lambda *_a, **_kw: (_ for _ in ()).throw(ProvcatError("backend down")),
    )
    st_pe, body_pe = asyncio.run(_get_json(app_cat, "/api/v1/evidence/runs/run-d1-cat", headers))
    assert st_pe == 200
    assert body_pe["runtime_inventory"]["available"] is False
    assert body_pe["runtime_inventory"]["redacted"] is False
    assert "catalog error" in body_pe["runtime_inventory"]["error"]
    monkeypatch.undo()

    # 5b. TOCTOU guard: concurrent provevi_runs.pinned_bundle change after _open_bundle_catalog does not redirect read
    other_uri = "run://acme/risk/dev/run-d1-other"
    cat.put(f"{other_uri}/evidence/payloads/{inv_sha}", b'{"tampered":true}')
    pinned_other = str(cat.commit(other_uri, "other"))
    orig_open_bundle = ev_mod._open_bundle_catalog

    def _mutating_open_bundle(*a: Any, **kw: Any) -> Any:
        cat_ret = orig_open_bundle(*a, **kw)
        with sqlite3.connect(store.path) as conn:
            conn.execute("UPDATE provevi_runs SET pinned_bundle = ? WHERE run_id = ?", (pinned_other, "run-d1-cat"))
            conn.commit()
        return cat_ret

    monkeypatch.setattr(ev_mod, "_open_bundle_catalog", _mutating_open_bundle)
    st_toctou, body_toctou = asyncio.run(_get_json(app_cat, "/api/v1/evidence/runs/run-d1-cat", headers))
    assert st_toctou == 200
    # Must read from the original authorized pinned_cat (valid inventory), NOT from pinned_other (tampered)
    assert body_toctou["runtime_inventory"]["available"] is True
    assert body_toctou["runtime_inventory"]["inventory"]["runtime_kind"] == "docker"
    monkeypatch.undo()

    # 6. Dynamic judge_backends() in eval_api & worker + generalized mock_response error
    from types import SimpleNamespace

    from provui.jobs import JobSupervisor

    app_jobs = create_app(
        auth_provider=auth,
        broker=AllowAllBroker(),
        evidence_store=store,
        job_supervisor=JobSupervisor(work_dir=tmp_path / "work_d1", evidence_db=store.path),
    )

    async def _post_json(app_inst: Any, path: str, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        transport = httpx.ASGITransport(app=app_inst)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            resp = await client.post(path, headers=headers, json=body)
            return resp.status_code, resp.json()

    monkeypatch.setattr(eval_mod, "judge_backends", lambda: frozenset({"custom_judge_plugin"}))
    st_j1, body_j1 = asyncio.run(
        _post_json(
            app_jobs,
            "/api/v1/evals/judges",
            {
                "run_ids": ["run-d1-unobs"],
                "metric_name": "quality",
                "mode": "llm",
                "model": "gpt-4o-mini",
                "backend": "not_registered",
            },
        )
    )
    assert st_j1 == 400 and "custom_judge_plugin" in str(body_j1["detail"])
    monkeypatch.undo()

    st_j2, body_j2 = asyncio.run(
        _post_json(
            app_jobs,
            "/api/v1/evals/judges",
            {
                "run_ids": ["run-d1-unobs"],
                "metric_name": "quality",
                "mode": "llm",
                "model": "gpt-4o-mini",
                "backend": "pydantic-ai",
                "mock_response": '{"score": 1.0}',
            },
        )
    )
    assert st_j2 == 400 and "offline-mock backends without tools" in str(body_j2["detail"])

    spec_file = tmp_path / "judge_spec.json"
    spec_file.write_text(
        json.dumps(
            {
                "mode": "llm",
                "metric_name": "quality",
                "model": "gpt-4o-mini",
                "backend": "litellm",
                "run_ids": ["run-d1-unobs"],
            }
        ),
        encoding="utf-8",
    )
    finished_errors: list[str] = []

    class _FakeExecStore:
        def transition_status(self, _eid: str, status: str, *, error_summary: str | None = None, **_kw: Any) -> Any:
            if error_summary:
                finished_errors.append(error_summary)
            return SimpleNamespace(run_ids=(), status=status)

    monkeypatch.setattr(worker_mod, "judge_backends", lambda: frozenset({"custom_judge_plugin"}))
    rc_w = asyncio.run(
        worker_mod._execute_judge_job_body(
            SimpleNamespace(spec_file=str(spec_file), evidence_db=str(store.path), runs_root=str(runs_root)),
            _FakeExecStore(),  # type: ignore[arg-type]
            "exec-d1-judge",
            tmp_path / "judge_stream.jsonl",
        )
    )
    assert rc_w == 1
    assert any("unsupported backend" in err for err in finished_errors)
    monkeypatch.undo()
