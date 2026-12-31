"""Focused tests for PR 2B-2: EffectInterpreter, keyed workflow steps, and WorkflowContext.human_ask()."""

from __future__ import annotations

import asyncio
import json
import os
import stat
import subprocess
import sys
import threading
from datetime import datetime
from pathlib import Path
from typing import Any

import provcat
import provevi
import pytest
from provevi.profiles import compile_profile_policy

import provrun
from provrun import (
    EFFECT_MODES,
    MAX_EFFECT_DEPTH,
    MAX_EFFECT_KEY_LEN,
    MAX_EFFECT_RESULT_BYTES,
    MAX_WAIT_CONTEXT_BYTES,
    MAX_WAIT_PROMPT_BYTES,
    WORKFLOW_WAIT_KINDS,
    AgentSpec,
    EffectInterpreter,
    EffectRequest,
    ExecutionFencedError,
    LocalFileJournalBackend,
    ProvrunError,
    RunPausedSignal,
    RunSettingError,
    SqliteExecutionStore,
    UnsafeEffectAmbiguousError,
    WorkflowBackend,
    WorkflowContext,
    compute_effect_key,
    compute_request_sha256,
    current_effect_interpreter,
    read_events,
    run_agent,
    use_effect_interpreter,
)
from provrun.durability_store import EffectRecord
from provrun.orchestrator import ExecutionHandle


def _make_store_and_exec(
    tmp_path: Path,
    exec_id: str = "exec-wf-1",
    *,
    attempt_id: str = "att-1",
) -> tuple[SqliteExecutionStore, int]:
    """Create a SqliteExecutionStore with one running execution and active worker lease."""
    store = SqliteExecutionStore(tmp_path / "executions.db")
    store.upsert(
        ExecutionHandle(
            execution_id=exec_id,
            kind="single_run",
            orchestrator_name="local_process",
            topology="in_process",
            status="running",
            run_ids=(),
            requested_by="tester",
            event_log_path=str(tmp_path / f"{exec_id}.ndjson"),
            started_at="2026-01-01T00:00:00.000000Z",
        )
    )
    lease = store.acquire_lease(exec_id, attempt_id=attempt_id, worker_node_id="node-1")
    return store, lease.fencing_epoch


def _make_catalog(tmp_path: Path) -> provcat.Catalog:
    """Create a minimal local file Catalog for end-to-end WorkflowBackend run_agent tests."""
    root = tmp_path / "cat_store"
    root.mkdir(parents=True, exist_ok=True)
    cfg = {
        "stores": {"local": {"driver": "file", "root": str(root)}},
        "schemes": {
            "data": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "local:///data/{org}/{domain}/{env}/{path}",
            },
            "run": {
                "parts": ["org", "domain", "env", "project", "experiment", "run_id"],
                "rest": "path",
                "target": "local:///runs/{org}/{domain}/{env}/{project}/{experiment}/{run_id}/{path}",
            },
        },
    }
    return provcat.Catalog(cfg, cache_root=tmp_path / "cache")


def test_effect_interpreter_validation_keys_contextvar_and_lazy_import(tmp_path: Path) -> None:
    """Validates keys, request digests, ContextVar scoping, constructor args, and zero eager pydantic import."""
    assert EFFECT_MODES == ("live", "recovery", "historical_replay")
    assert WORKFLOW_WAIT_KINDS == ("approval", "clarification", "artifact_review", "form")

    # Importing provrun and provrun.effects must never load pydantic or logfire at import time.
    probe = subprocess.run(
        [
            sys.executable,
            "-c",
            "import sys, provrun, provrun.effects; "
            "assert 'pydantic' not in sys.modules and 'logfire' not in sys.modules",
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    assert probe.returncode == 0, probe.stderr

    # compute_effect_key is deterministic, lowercase 64-hex, and rejects bad execution IDs or keys.
    k1 = compute_effect_key("exec-1", "step-a")
    k2 = compute_effect_key("exec-1", " step-a ")
    assert k1 == k2 and len(k1) == 64 and k1 == k1.lower()
    assert k1 != compute_effect_key("exec-2", "step-a")
    for bad_exec in ("", "bad:colon", "bad/slash", 123):
        with pytest.raises(RunSettingError, match="invalid execution_id"):
            compute_effect_key(bad_exec, "k")  # type: ignore[arg-type] - testing runtime guard
    for bad_key, match in [
        ("", "non-empty string"),
        ("   ", "non-empty string"),
        (123, "non-empty string"),
        ("k" * (MAX_EFFECT_KEY_LEN + 1), "exceeds limit"),
        ("bad\x00key", "control or NUL"),
        ("bad\ud800key", "valid UTF-8"),
    ]:
        with pytest.raises(RunSettingError, match=match):
            compute_effect_key("exec-1", bad_key)  # type: ignore[arg-type] - testing runtime guard

    # compute_request_sha256 is key-order invariant and rejects non-finite, huge ints, deep nesting, non-JSON.
    d1 = compute_request_sha256({"b": 2.5, "a": [1, True, None, "ok"]})
    d2 = compute_request_sha256({"a": [1, True, None, "ok"], "b": 2.5})
    assert d1 == d2 and len(d1) == 64
    sig = RunPausedSignal(wait_id="wait-standalone")
    assert sig.pause_data == {"wait_id": "wait-standalone", "reason": "waiting_human"}
    with pytest.raises(RunSettingError, match="must be a mapping"):
        compute_request_sha256(["not-a-dict"])  # type: ignore[arg-type] - testing runtime guard
    with pytest.raises(RunSettingError, match="finite JSON numbers"):
        compute_request_sha256({"x": float("nan")})
    with pytest.raises(RunSettingError, match="exceeds maximum magnitude"):
        compute_request_sha256({"x": 10**5000})
    with pytest.raises(RunSettingError, match="mapping keys must be strings"):
        compute_request_sha256({1: "bad"})  # type: ignore[dict-item] - testing runtime guard
    with pytest.raises(RunSettingError, match="non-JSON value"):
        compute_request_sha256({"x": object()})
    with pytest.raises(RunSettingError, match="valid UTF-8"):
        compute_request_sha256({"x": "bad\ud800val"})
    with pytest.raises(RunSettingError, match="valid UTF-8"):
        compute_request_sha256({"bad\ud800key": "ok"})
    deep: Any = "leaf"
    for _ in range(MAX_EFFECT_DEPTH + 3):
        deep = [deep]
    with pytest.raises(RunSettingError, match="maximum nesting depth"):
        compute_request_sha256({"x": deep})

    req = EffectRequest(tool_name="fetch", key="k1", args={"id": 1})
    assert req.semantics == "idempotent_with_key" and req.server_uri == "workflow://local"

    # Constructor guards and ContextVar scoping.
    store, epoch = _make_store_and_exec(tmp_path)
    blob_root = tmp_path / "effects"
    for kw, match in [
        ({"execution_id": "bad:id"}, "invalid execution_id"),
        ({"attempt_id": ""}, "attempt_id must be a non-empty"),
        ({"fencing_epoch": 0}, "fencing_epoch must be a positive"),
        ({"fencing_epoch": True}, "fencing_epoch must be a positive"),
        ({"mode": "bogus"}, "effect interpreter mode"),
        ({"requested_by_principal_id": ""}, "requested_by_principal_id"),
        ({"requested_by_actor": ""}, "requested_by_actor"),
    ]:
        base = {
            "execution_id": "exec-wf-1",
            "attempt_id": "att-1",
            "fencing_epoch": epoch,
            "store": store,
            "blob_root": blob_root,
        }
        base.update(kw)
        with pytest.raises(RunSettingError, match=match):
            EffectInterpreter(**base)  # type: ignore[arg-type] - testing runtime guards

    interp = EffectInterpreter(
        execution_id="exec-wf-1",
        attempt_id="att-1",
        fencing_epoch=epoch,
        store=store,
        blob_root=blob_root,
    )
    assert current_effect_interpreter() is None
    with use_effect_interpreter(interp) as bound:
        assert bound is interp
        assert current_effect_interpreter() is interp
    assert current_effect_interpreter() is None


def test_effect_interpreter_live_recovery_historical_replay_and_unsafe_guards(tmp_path: Path) -> None:
    """Tests live execution, blob permissions, recovery replay, historical_replay isolation, and unsafe_to_retry."""
    store, epoch = _make_store_and_exec(tmp_path)
    blob_root = tmp_path / "effects"
    live = EffectInterpreter(
        execution_id="exec-wf-1",
        attempt_id="att-1",
        fencing_epoch=epoch,
        store=store,
        blob_root=blob_root,
        mode="live",
    )

    calls = [0]

    def _compute() -> dict[str, Any]:
        calls[0] += 1
        return {"rows": [1, 2, 3], "count": calls[0]}

    res1, rep1 = live.run_step("query_db", {"sql": "select 1"}, _compute, key="q1")
    assert res1 == {"rows": [1, 2, 3], "count": 1} and rep1 is False and calls[0] == 1

    # Blob folder is 0o700 and blob file is 0o600 with immutable content-addressed effect://<key>.<sha>.json URI.
    eff_key = compute_effect_key("exec-wf-1", "q1")
    stored = store.get_effect(eff_key)
    assert stored is not None and stored.status == "completed" and stored.response_sha256 is not None
    assert stored.response_uri == f"effect://{eff_key}.{stored.response_sha256}.json"
    if os.name == "posix":
        assert stat.S_IMODE(blob_root.stat().st_mode) == 0o700
        assert stat.S_IMODE((blob_root / f"{eff_key}.{stored.response_sha256}.json").stat().st_mode) == 0o600

    # Recovery and historical_replay both return cached output without calling _compute().
    for mode in ("recovery", "historical_replay"):
        replay_interp = EffectInterpreter(
            execution_id="exec-wf-1",
            attempt_id="att-2",
            fencing_epoch=epoch,
            store=store,
            blob_root=blob_root,
            mode=mode,
        )
        res_r, rep_r = replay_interp.run_step("query_db", {"sql": "select 1"}, _compute, key="q1")
        assert res_r == {"rows": [1, 2, 3], "count": 1} and rep_r is True and calls[0] == 1

    # Mismatched args or tool name on completed effect fails closed!
    with pytest.raises(RunSettingError, match="different tool or argument digest"):
        live.run_step("query_db", {"sql": "select 2"}, _compute, key="q1")
    with pytest.raises(RunSettingError, match="different tool or argument digest"):
        live.run_step("other_tool", {"sql": "select 1"}, _compute, key="q1")

    # Validation guards on step inputs.
    with pytest.raises(RunSettingError, match="step name"):
        live.run_step("", {}, _compute, key="bad-name")
    with pytest.raises(RunSettingError, match="invalid effect semantics"):
        live.run_step("query_db", {}, _compute, key="bad-sem", semantics="magic")
    with pytest.raises(RunSettingError, match="server_uri"):
        live.run_step("query_db", {}, _compute, key="bad-uri", server_uri="")

    # historical_replay refuses any unrecorded effect without calling fn().
    hist = EffectInterpreter(
        execution_id="exec-wf-1",
        attempt_id="att-2",
        fencing_epoch=epoch,
        store=store,
        blob_root=blob_root,
        mode="historical_replay",
    )
    with pytest.raises(RunSettingError, match="historical_replay forbids executing unrecorded effect"):
        hist.run_step("query_db", {"sql": "new"}, _compute, key="unrecorded-key")
    assert calls[0] == 1

    # Retryable step failure marks status='failed' and allows retry on next attempt.
    flaky_calls = [0]

    def _flaky() -> dict[str, Any]:
        flaky_calls[0] += 1
        if flaky_calls[0] == 1:
            raise RuntimeError("transient network error")
        return {"ok": True}

    with pytest.raises(RuntimeError, match="transient network error"):
        live.run_step("fetch_api", {"id": 7}, _flaky, key="flaky-1", semantics="idempotent_with_key")
    flaky_rec = store.get_effect(compute_effect_key("exec-wf-1", "flaky-1"))
    assert flaky_rec is not None and flaky_rec.status == "failed"
    # Mismatched args on failed effect also fails closed, and historical_replay refuses failed effect.
    with pytest.raises(RunSettingError, match="different tool or argument digest"):
        live.run_step("fetch_api", {"id": 8}, _flaky, key="flaky-1")
    with pytest.raises(RunSettingError, match="historical_replay forbids executing"):
        hist.run_step("fetch_api", {"id": 7}, _flaky, key="flaky-1")
    # Retry succeeds and caches!
    flaky_res, flaky_rep = live.run_step("fetch_api", {"id": 7}, _flaky, key="flaky-1")
    assert flaky_res == {"ok": True} and flaky_rep is False and flaky_calls[0] == 2

    # unsafe_to_retry failure transitions to 'ambiguous' and blocks all future retries!
    unsafe_calls = [0]

    def _unsafe_boom() -> dict[str, Any]:
        unsafe_calls[0] += 1
        raise RuntimeError("timeout after POST")

    with pytest.raises(RuntimeError, match="timeout after POST"):
        live.run_step("charge_card", {"amt": 50}, _unsafe_boom, key="charge-1", semantics="unsafe_to_retry")
    amb_key = compute_effect_key("exec-wf-1", "charge-1")
    amb_rec = store.get_effect(amb_key)
    assert amb_rec is not None and amb_rec.status == "ambiguous"
    with pytest.raises(UnsafeEffectAmbiguousError, match="cannot be retried automatically") as exc_info:
        live.run_step("charge_card", {"amt": 50}, _unsafe_boom, key="charge-1", semantics="unsafe_to_retry")
    assert exc_info.value.effect_key == amb_key and exc_info.value.tool_name == "charge_card"
    assert exc_info.value.status == "ambiguous" and unsafe_calls[0] == 1

    # unsafe_to_retry stuck in 'started' (simulated crash before reconcile) also fails closed!
    stuck_key = compute_effect_key("exec-wf-1", "stuck-unsafe")
    store.upsert_effect(
        EffectRecord(
            effect_key=stuck_key,
            execution_id="exec-wf-1",
            attempt_id="att-1",
            fencing_epoch=epoch,
            server_uri="workflow://local",
            tool_name="wire_transfer",
            semantics="unsafe_to_retry",
            status="started",
            request_sha256=compute_request_sha256({"amt": 99}),
        )
    )
    with pytest.raises(UnsafeEffectAmbiguousError, match="status 'started'"):
        live.run_step("wire_transfer", {"amt": 99}, _unsafe_boom, key="stuck-unsafe", semantics="unsafe_to_retry")

    # Completed unsafe_to_retry replays safely, but downgrading its semantics fails closed!
    done_unsafe_calls = [0]

    def _unsafe_ok() -> dict[str, Any]:
        done_unsafe_calls[0] += 1
        return {"tx": "ok-1"}

    u_res, u_rep = live.run_step("send_email", {"to": "a@b"}, _unsafe_ok, key="mail-1", semantics="unsafe_to_retry")
    assert u_res == {"tx": "ok-1"} and u_rep is False and done_unsafe_calls[0] == 1
    u_res2, u_rep2 = live.run_step("send_email", {"to": "a@b"}, _unsafe_ok, key="mail-1", semantics="unsafe_to_retry")
    assert u_res2 == {"tx": "ok-1"} and u_rep2 is True and done_unsafe_calls[0] == 1
    with pytest.raises(RunSettingError, match="cannot downgrade semantics"):
        live.run_step("send_email", {"to": "a@b"}, _unsafe_ok, key="mail-1", semantics="idempotent_with_key")

    # Async step live + failure + replay works identically.
    async_calls = [0]

    async def _async_step_fn() -> dict[str, Any]:
        async_calls[0] += 1
        if async_calls[0] == 1:
            raise RuntimeError("async boom")
        return {"async": True}

    with pytest.raises(RuntimeError, match="async boom"):
        asyncio.run(live.run_async_step("async_op", {"n": 1}, _async_step_fn, key="async-1"))
    a_res, a_rep = asyncio.run(live.run_async_step("async_op", {"n": 1}, _async_step_fn, key="async-1"))
    assert a_res == {"async": True} and a_rep is False and async_calls[0] == 2
    a_res2, a_rep2 = asyncio.run(live.run_async_step("async_op", {"n": 1}, _async_step_fn, key="async-1"))
    assert a_res2 == {"async": True} and a_rep2 is True and async_calls[0] == 2

    # Stale fencing epoch fails closed during failure rollback without masking original error.
    fenced_store, fenced_epoch = _make_store_and_exec(tmp_path / "fenced_sub", exec_id="exec-wf-fenced")
    stale_interp = EffectInterpreter(
        execution_id="exec-wf-fenced",
        attempt_id="att-1",
        fencing_epoch=fenced_epoch,
        store=fenced_store,
        blob_root=blob_root,
    )

    def _lose_lease_and_fail() -> Any:
        fenced_store.claim_recovery_lease(
            "exec-wf-fenced",
            expected_fencing_epoch=fenced_epoch,
            recovery_attempt_id="att-2",
            worker_node_id="node-2",
        )
        raise ValueError("lost lease mid-step")

    with pytest.raises(ValueError, match="lost lease mid-step"):
        stale_interp.run_step("op", {"k": 1}, _lose_lease_and_fail, key="fenced-fail")
    fenced_rec = fenced_store.get_effect(compute_effect_key("exec-wf-fenced", "fenced-fail"))
    assert fenced_rec is not None and fenced_rec.status == "started"
    assert fenced_rec.attempt_id == "att-1" and fenced_rec.fencing_epoch == fenced_epoch

    # Atomic claim_effect_start prevents concurrent double execution AND rejects in-flight started rows!
    race_store, race_epoch = _make_store_and_exec(tmp_path / "race_sub", exec_id="exec-wf-race")
    race_blobs = tmp_path / "race_blobs"
    race_interp = EffectInterpreter(
        execution_id="exec-wf-race",
        attempt_id="att-1",
        fencing_epoch=race_epoch,
        store=race_store,
        blob_root=race_blobs,
    )
    barrier = threading.Barrier(2)
    entered = threading.Event()
    release = threading.Event()
    race_runs = [0]
    race_errors: list[BaseException] = []
    race_results: list[Any] = []

    def _racer(is_first: bool) -> None:
        barrier.wait()
        if not is_first:
            entered.wait(timeout=5.0)
        try:
            res = race_interp.run_step(
                "charge_card",
                {"amt": 100},
                lambda: _bump_race(race_runs),
                key="race-unsafe",
                semantics="unsafe_to_retry",
            )
            race_results.append(res)
        except BaseException as exc:  # noqa: BLE001 - capture worker thread failure for assertion
            race_errors.append(exc)
            release.set()

    def _bump_race(counter: list[int]) -> dict[str, int]:
        counter[0] += 1
        entered.set()
        release.wait(timeout=5.0)
        return {"ran": counter[0]}

    t1 = threading.Thread(target=_racer, args=(True,))
    t2 = threading.Thread(target=_racer, args=(False,))
    t1.start()
    t2.start()
    t1.join()
    t2.join()
    assert race_runs[0] == 1
    assert len(race_results) == 1 and race_results[0] == ({"ran": 1}, False)
    assert len(race_errors) == 1 and isinstance(race_errors[0], UnsafeEffectAmbiguousError)

    # Sequential in-flight started idempotent_with_key row fails closed instead of double-executing.
    inflight_key = compute_effect_key("exec-wf-race", "in-flight-idem")
    race_store.upsert_effect(
        EffectRecord(
            effect_key=inflight_key,
            execution_id="exec-wf-race",
            attempt_id="att-1",
            fencing_epoch=race_epoch,
            server_uri="workflow://local",
            tool_name="fetch",
            semantics="idempotent_with_key",
            status="started",
            request_sha256=compute_request_sha256({"id": 1}),
        )
    )
    with pytest.raises(ExecutionFencedError, match="already in flight"):
        race_interp.run_step("fetch", {"id": 1}, lambda: {"ran": True}, key="in-flight-idem")
    # historical_replay also fails closed on a started idempotent_with_key row.
    race_hist = EffectInterpreter(
        execution_id="exec-wf-race",
        attempt_id="att-2",
        fencing_epoch=race_epoch,
        store=race_store,
        blob_root=race_blobs,
        mode="historical_replay",
    )
    with pytest.raises(RunSettingError, match="historical_replay forbids executing"):
        race_hist.run_step("fetch", {"id": 1}, lambda: {"ran": True}, key="in-flight-idem")

    # claim_effect_start validation and stale-epoch guards on SqliteExecutionStore.
    with pytest.raises(RunSettingError, match="must be an EffectRecord"):
        race_store.claim_effect_start("not-an-effect")  # type: ignore[arg-type] - testing runtime guard
    with pytest.raises(RunSettingError, match="requires status='started'"):
        race_store.claim_effect_start(
            EffectRecord(
                effect_key="k-plan",
                execution_id="exec-wf-race",
                attempt_id="att-1",
                fencing_epoch=race_epoch,
                server_uri="workflow://local",
                tool_name="op",
                semantics="idempotent_with_key",
                status="planned",
                request_sha256=compute_request_sha256({}),
            )
        )
    with pytest.raises(ExecutionFencedError, match="effect claim fenced"):
        race_store.claim_effect_start(
            EffectRecord(
                effect_key="k-stale",
                execution_id="exec-wf-race",
                attempt_id="att-1",
                fencing_epoch=race_epoch + 5,
                server_uri="workflow://local",
                tool_name="op",
                semantics="idempotent_with_key",
                status="started",
                request_sha256=compute_request_sha256({}),
            )
        )
    # Claiming on a terminal execution rolls back cleanly and raises ExecutionFencedError.
    race_store.update_status("exec-wf-race", "completed")
    with pytest.raises(ExecutionFencedError, match="cannot mutate execution"):
        race_store.claim_effect_start(
            EffectRecord(
                effect_key="k-done-exec",
                execution_id="exec-wf-race",
                attempt_id="att-1",
                fencing_epoch=race_epoch,
                server_uri="workflow://local",
                tool_name="op",
                semantics="idempotent_with_key",
                status="started",
                request_sha256=compute_request_sha256({}),
            )
        )
    from provrun.orchestrator import ExecutionStore

    with pytest.raises(NotImplementedError, match="claim_effect_start"):
        ExecutionStore.claim_effect_start(
            object(),  # type: ignore[arg-type] - testing ABC default method
            EffectRecord(
                effect_key="k-abc",
                execution_id="exec-wf-race",
                attempt_id="att-1",
                fencing_epoch=1,
                server_uri="workflow://local",
                tool_name="op",
                semantics="idempotent_with_key",
                status="started",
                request_sha256=compute_request_sha256({}),
            ),
        )


def test_effect_blob_security_hardlinks_symlinks_tampering_and_limits(tmp_path: Path) -> None:
    """Rejects symlink/hardlink/FIFO/tampered/corrupt/oversized blobs and cross-execution effect collisions."""
    store, epoch = _make_store_and_exec(tmp_path)
    blob_root = tmp_path / "effects"
    interp = EffectInterpreter(
        execution_id="exec-wf-1",
        attempt_id="att-1",
        fencing_epoch=epoch,
        store=store,
        blob_root=blob_root,
    )

    # Non-JSON result or oversized result fails cleanly.
    with pytest.raises(RunSettingError, match="non-JSON value"):
        interp.run_step("bad_res", {}, lambda: object(), key="bad-res-1")
    with pytest.raises(RunSettingError, match="exceeds limit"):
        interp.run_step("huge_res", {}, lambda: {"s": "x" * (MAX_EFFECT_RESULT_BYTES + 16)}, key="huge-res-1")

    # Symlinked blob_root or uncreatable blob_root (file parent) fails closed.
    sym_root = tmp_path / "sym_effects"
    real_dir = tmp_path / "real_dir"
    real_dir.mkdir()
    sym_root.symlink_to(real_dir)
    sym_interp = EffectInterpreter(
        execution_id="exec-wf-1", attempt_id="att-1", fencing_epoch=epoch, store=store, blob_root=sym_root
    )
    with pytest.raises(RunSettingError, match="must not be a symlink"):
        sym_interp.run_step("op", {}, lambda: {"ok": 1}, key="sym-root")

    # Pre-existing wide-mode blob_root (0o755) is rejected fail-closed!
    if os.name == "posix":
        wide_root = tmp_path / "wide_effects"
        wide_root.mkdir(mode=0o755)
        os.chmod(wide_root, 0o755)
        wide_interp = EffectInterpreter(
            execution_id="exec-wf-1", attempt_id="att-1", fencing_epoch=epoch, store=store, blob_root=wide_root
        )
        with pytest.raises(RunSettingError, match="owner-only \\(0o700\\)"):
            wide_interp.run_step("op", {}, lambda: {"ok": 1}, key="wide-root")

    blocker_file = tmp_path / "blocker_file"
    blocker_file.write_text("x")
    bad_parent_interp = EffectInterpreter(
        execution_id="exec-wf-1",
        attempt_id="att-1",
        fencing_epoch=epoch,
        store=store,
        blob_root=blocker_file / "child",
    )
    with pytest.raises(RunSettingError, match="cannot create effect blob_root"):
        bad_parent_interp.run_step("op", {}, lambda: {"ok": 1}, key="bad-parent")

    missing_root_interp = EffectInterpreter(
        execution_id="exec-wf-1",
        attempt_id="att-1",
        fencing_epoch=epoch,
        store=store,
        blob_root=tmp_path / "does_not_exist",
    )
    # Seed a completed effect for testing read-side security checks.
    res, _ = interp.run_step("op", {"a": 1}, lambda: {"val": "good"}, key="blob-sec")
    assert res == {"val": "good"}
    ek = compute_effect_key("exec-wf-1", "blob-sec")
    sec_rec = store.get_effect(ek)
    assert sec_rec is not None and sec_rec.response_sha256 is not None
    blob_path = blob_root / f"{ek}.{sec_rec.response_sha256}.json"
    orig_bytes = blob_path.read_bytes()

    # Missing blob_root on read fails cleanly.
    with pytest.raises(RunSettingError, match="cannot open effect blob_root"):
        missing_root_interp.run_step("op", {"a": 1}, lambda: {"val": "x"}, key="blob-sec")

    # 1. Tampered content -> digest mismatch!
    blob_path.write_bytes(b'{"val":"evil"}')
    with pytest.raises(ProvrunError, match="digest mismatch"):
        interp.run_step("op", {"a": 1}, lambda: {"val": "x"}, key="blob-sec")

    # 2. Hardlinked blob (st_nlink > 1) -> rejected!
    blob_path.write_bytes(orig_bytes)
    hardlink = tmp_path / "hardlink.json"
    os.link(blob_path, hardlink)
    try:
        with pytest.raises(RunSettingError, match="must not be a hardlink"):
            interp.run_step("op", {"a": 1}, lambda: {"val": "x"}, key="blob-sec")
    finally:
        hardlink.unlink()

    # 3. Symlinked blob -> rejected via O_NOFOLLOW!
    outside = tmp_path / "outside.json"
    outside.write_bytes(orig_bytes)
    blob_path.unlink()
    blob_path.symlink_to(outside)
    with pytest.raises(RunSettingError, match="cannot open cached effect blob"):
        interp.run_step("op", {"a": 1}, lambda: {"val": "x"}, key="blob-sec")

    # 4. Non-regular file (directory at blob path) -> rejected!
    blob_path.unlink()
    blob_path.mkdir()
    with pytest.raises(RunSettingError, match="must be a regular file"):
        interp.run_step("op", {"a": 1}, lambda: {"val": "x"}, key="blob-sec")
    blob_path.rmdir()

    # 5. Oversized blob on disk (st_size > MAX_EFFECT_RESULT_BYTES) -> rejected!
    blob_path.write_bytes(b"a" * (MAX_EFFECT_RESULT_BYTES + 1))
    with pytest.raises(RunSettingError, match="exceeds limit"):
        interp.run_step("op", {"a": 1}, lambda: {"val": "x"}, key="blob-sec")
    blob_path.unlink()

    # 6. Invalid UTF-8 or non-finite JSON with matching digest -> rejected!
    bad_utf8 = b"\xff\xfe"
    bad_utf8_sha = provevi.sha256_bytes(bad_utf8)
    ek_u = compute_effect_key("exec-wf-1", "bad-utf8")
    (blob_root / f"{ek_u}.{bad_utf8_sha}.json").write_bytes(bad_utf8)
    store.upsert_effect(
        EffectRecord(
            effect_key=ek_u,
            execution_id="exec-wf-1",
            attempt_id="att-1",
            fencing_epoch=epoch,
            server_uri="workflow://local",
            tool_name="op",
            semantics="idempotent_with_key",
            status="completed",
            request_sha256=compute_request_sha256({"a": 1}),
            response_sha256=bad_utf8_sha,
            response_uri=f"effect://{ek_u}.{bad_utf8_sha}.json",
        )
    )
    with pytest.raises(RunSettingError, match="not valid UTF-8"):
        interp.run_step("op", {"a": 1}, lambda: {}, key="bad-utf8")

    nan_bytes = b'{"x": NaN}'
    nan_sha = provevi.sha256_bytes(nan_bytes)
    ek_nan = compute_effect_key("exec-wf-1", "bad-nan")
    (blob_root / f"{ek_nan}.{nan_sha}.json").write_bytes(nan_bytes)
    store.upsert_effect(
        EffectRecord(
            effect_key=ek_nan,
            execution_id="exec-wf-1",
            attempt_id="att-1",
            fencing_epoch=epoch,
            server_uri="workflow://local",
            tool_name="op",
            semantics="idempotent_with_key",
            status="completed",
            request_sha256=compute_request_sha256({"a": 1}),
            response_sha256=nan_sha,
            response_uri=f"effect://{ek_nan}.{nan_sha}.json",
        )
    )
    with pytest.raises(RunSettingError, match="invalid JSON"):
        interp.run_step("op", {"a": 1}, lambda: {}, key="bad-nan")

    # 7. Bad response_uri or bad response_sha256 in DB -> rejected!
    ek_uri = compute_effect_key("exec-wf-1", "bad-uri-db")
    store.upsert_effect(
        EffectRecord(
            effect_key=ek_uri,
            execution_id="exec-wf-1",
            attempt_id="att-1",
            fencing_epoch=epoch,
            server_uri="workflow://local",
            tool_name="op",
            semantics="idempotent_with_key",
            status="completed",
            request_sha256=compute_request_sha256({}),
            response_sha256="a" * 64,
            response_uri="file:///etc/passwd",
        )
    )
    with pytest.raises(RunSettingError, match="unexpected response_uri"):
        interp.run_step("op", {}, lambda: {}, key="bad-uri-db")

    ek_sha = compute_effect_key("exec-wf-1", "bad-sha-db")
    store.upsert_effect(
        EffectRecord(
            effect_key=ek_sha,
            execution_id="exec-wf-1",
            attempt_id="att-1",
            fencing_epoch=epoch,
            server_uri="workflow://local",
            tool_name="op",
            semantics="idempotent_with_key",
            status="completed",
            request_sha256=compute_request_sha256({}),
            response_sha256="not-hex",
            response_uri=f"effect://{ek_sha}.json",
        )
    )
    with pytest.raises(RunSettingError, match="valid response_sha256"):
        interp.run_step("op", {}, lambda: {}, key="bad-sha-db")

    # 8. Cross-execution effect row ownership check via a store wrapper returning another execution's row.
    class _CrossExecStore:
        def claim_effect_start(self, effect: EffectRecord) -> tuple[EffectRecord, bool]:
            return (
                EffectRecord(
                    effect_key=effect.effect_key,
                    execution_id="other-exec",
                    attempt_id="att-1",
                    fencing_epoch=1,
                    server_uri="workflow://local",
                    tool_name="op",
                    semantics="idempotent_with_key",
                    status="completed",
                    request_sha256=compute_request_sha256({}),
                ),
                False,
            )

        def get_effect(self, effect_key: str) -> EffectRecord | None:
            return EffectRecord(
                effect_key=effect_key,
                execution_id="other-exec",
                attempt_id="att-1",
                fencing_epoch=1,
                server_uri="workflow://local",
                tool_name="op",
                semantics="idempotent_with_key",
                status="completed",
                request_sha256=compute_request_sha256({}),
            )

    cross_interp = EffectInterpreter(
        execution_id="exec-wf-1",
        attempt_id="att-1",
        fencing_epoch=epoch,
        store=_CrossExecStore(),  # type: ignore[arg-type] - minimal store stub for cross-exec guard
        blob_root=blob_root,
    )
    with pytest.raises(ExecutionFencedError, match="belongs to execution 'other-exec'"):
        cross_interp.run_step("op", {}, lambda: {}, key="cross-1")


def test_workflow_backend_end_to_end_durable_pause_seal_and_resume_sync_and_async(tmp_path: Path) -> None:
    """End-to-end run_agent: step 1 -> human_ask pauses & seals run_paused -> resolve -> resume replays cleanly."""
    cat = _make_catalog(tmp_path)
    runs_root = tmp_path / "runs"
    store, epoch = _make_store_and_exec(tmp_path, exec_id="exec-e2e-1")
    journal = LocalFileJournalBackend(tmp_path / "journal")
    blob_root = tmp_path / "effect_blobs"

    step1_calls = [0]
    step2_calls = [0]

    def _sync_approval_wf(wf_ctx: WorkflowContext) -> dict[str, Any]:
        # Pass MappingProxyType (wf_ctx.settings) inside args to verify nested Mapping cloning!
        prepared = wf_ctx.step(
            "prepare_export",
            {"table": "orders", "cfg": wf_ctx.settings},
            lambda: _inc_and_return(step1_calls, {"row_count": 42}),
            key="prep-1",
        )
        wf_ctx.write_output_text("draft.txt", f"rows={prepared['row_count']}\n")
        decision = wf_ctx.human_ask(
            "Approve exporting 42 rows?",
            kind="approval",
            wait_key="approve-export",
            ui_doc='# Confirm Export\n<Confirm name="approved" approve-label="Go" reject-label="Stop" />',
            context={"rows": [{"table": "orders", "count": 42}]},
            required_roles=["compliance", "compliance"],
            deadline_seconds=3600,
        )
        if not decision["approved"]:
            return {"summary": "Export denied", "approved": False, "comment": decision["comment"]}
        final = wf_ctx.step(
            "run_export",
            {"row_count": prepared["row_count"]},
            lambda: _inc_and_return(step2_calls, {"exported": True}),
            key="export-1",
            semantics="unsafe_to_retry",
        )
        return {"summary": "Export completed", "approved": True, "exported": final["exported"]}

    def _inc_and_return(counter: list[int], val: dict[str, Any]) -> dict[str, Any]:
        counter[0] += 1
        return val

    agent = AgentSpec(
        name="wf-hitl",
        backend="workflow",
        model="workflow:export_approval",
        prompt="Run export",
        settings={"workflow": "export_approval", "env_tag": "prod"},
        tools=["prepare_export", "run_export"],
    )

    # Attempt 1: runs step 1 once, opens durable wait, flushes journal outbox, seals with run_paused!
    interp1 = EffectInterpreter(
        execution_id="exec-e2e-1",
        attempt_id="att-1",
        fencing_epoch=epoch,
        store=store,
        blob_root=blob_root,
        mode="live",
        journal=journal,
    )
    backend1 = WorkflowBackend(workflows={"export_approval": _sync_approval_wf}, effect_interpreter=interp1)
    out1 = asyncio.run(
        run_agent(
            agent,
            catalog=cat,
            org="acme",
            domain="fin",
            env="dev",
            actor="tester",
            runs_root=runs_root,
            bundle_scheme=None,
            backend=backend1,
            execution_id="exec-e2e-1",
        )
    )
    assert out1.status == "paused" and out1.error is None
    assert step1_calls[0] == 1 and step2_calls[0] == 0
    assert (out1.folder / "output" / "draft.txt").read_text() == "rows=42\n"
    # Paused evidence bundle verifies cleanly with provevi.verify_run!
    check1 = provevi.verify_run(out1.folder)
    assert check1.problems == [], check1.problems
    evs1 = read_events(out1.folder / "evidence")
    ev_types1 = [e.type for e in evs1]
    assert "human_wait_opened" in ev_types1
    assert "human_approval_requested" in ev_types1
    assert ev_types1[-1] == "run_paused"
    sb_done1 = next(e for e in evs1 if e.type == "sandbox_completed")
    assert sb_done1.data["status"] == "paused"
    # Verify HITL telemetry redaction contract: scalar/digest fields in data; body fields strictly outside data.
    wait = store.get_wait_by_key("exec-e2e-1", "workflow:approve-export")
    assert wait is not None and wait.status == "active" and wait.kind == "approval"
    ev_open1 = next(e for e in evs1 if e.type == "human_wait_opened")
    assert ev_open1.data["wait_id"] == wait.wait_id and ev_open1.data["kind"] == "approval"
    assert ev_open1.data["fencing_epoch"] == epoch and len(ev_open1.data["response_schema_sha256"]) == 64
    for secret_k in ("prompt_text", "ui_doc", "context_json", "wait_key", "response_json"):
        assert secret_k not in ev_open1.data
    ev_paused1 = evs1[-1]
    assert ev_paused1.data["wait_id"] == wait.wait_id and ev_paused1.data["reason"] == "waiting_human"
    assert ev_paused1.data["kind"] == "approval"

    # Durable wait exists with compiled UI doc AST, deduplicated roles, and flushed journal outbox!
    assert json.loads(wait.required_roles_json) == ["compliance"]
    assert wait.ui_doc_ast_json is not None and '"confirm"' in wait.ui_doc_ast_json
    j_recs = journal.read_since("exec-e2e-1")
    assert any(r.event_type == "wait_opened" for r in j_recs)

    # Re-running while wait is still active pauses again without re-running step 1!
    interp_still_active = EffectInterpreter(
        execution_id="exec-e2e-1",
        attempt_id="att-1b",
        fencing_epoch=epoch,
        store=store,
        blob_root=blob_root,
        mode="recovery",
    )
    backend_active = WorkflowBackend(
        workflows={"export_approval": _sync_approval_wf}, effect_interpreter=interp_still_active
    )
    out_still = asyncio.run(
        run_agent(
            agent,
            catalog=cat,
            org="acme",
            domain="fin",
            env="dev",
            actor="tester",
            runs_root=runs_root,
            bundle_scheme=None,
            backend=backend_active,
            execution_id="exec-e2e-1",
        )
    )
    assert out_still.status == "paused" and step1_calls[0] == 1 and step2_calls[0] == 0

    # Resolve wait as approved!
    resolved, ok, _ = store.resolve_wait(
        wait.wait_id,
        status="approved",
        decision="approved",
        response_json=json.dumps({"approved": True, "comment": "looks safe", "conditions": []}),
        resolved_by_principal_id="user:alice",
        resolved_by_actor="alice",
        grant_id="grant-99",
    )
    assert ok and resolved is not None

    # Attempt 2 (recovery): replays step 1 & wait response, executes step 2 once, completes cleanly!
    interp2 = EffectInterpreter(
        execution_id="exec-e2e-1",
        attempt_id="att-2",
        fencing_epoch=epoch,
        store=store,
        blob_root=blob_root,
        mode="recovery",
    )
    backend2 = WorkflowBackend(workflows={"export_approval": _sync_approval_wf}, effect_interpreter=interp2)
    out2 = asyncio.run(
        run_agent(
            agent,
            catalog=cat,
            org="acme",
            domain="fin",
            env="dev",
            actor="tester",
            runs_root=runs_root,
            bundle_scheme=None,
            backend=backend2,
            execution_id="exec-e2e-1",
            parent_run=out1.run_id,
        )
    )
    assert out2.status == "completed" and out2.error is None
    assert step1_calls[0] == 1 and step2_calls[0] == 1
    assert json.loads((out2.folder / "output" / "response.json").read_text()) == {
        "approved": True,
        "exported": True,
        "summary": "Export completed",
    }
    check2 = provevi.verify_run(out2.folder)
    assert check2.problems == [], check2.problems
    evs2 = read_events(out2.folder / "evidence")
    ev_types2 = [e.type for e in evs2]
    assert "human_wait_resolved" in ev_types2 and "human_approval_granted" in ev_types2
    ev_res2 = next(e for e in evs2 if e.type == "human_wait_resolved")
    assert ev_res2.data["wait_id"] == wait.wait_id and ev_res2.data["grant_id"] == "grant-99"
    assert ev_res2.data["decision"] == "approved" and ev_res2.data["fencing_epoch"] == epoch
    assert len(ev_res2.data["response_schema_sha256"]) == 64 and len(ev_res2.data["response_sha256"]) == 64
    assert "response_json" not in ev_res2.data and ev_res2.payload is not None
    tc_events = [e for e in evs2 if e.type == "tool_called"]
    assert tc_events[0].data["replayed"] is True and tc_events[1].data["replayed"] is False

    # Attempt 3 (historical_replay): replays EVERY step AND human wait with ZERO external executions!
    interp3 = EffectInterpreter(
        execution_id="exec-e2e-1",
        attempt_id="att-3",
        fencing_epoch=epoch,
        store=store,
        blob_root=blob_root,
        mode="historical_replay",
    )
    backend3 = WorkflowBackend(workflows={"export_approval": _sync_approval_wf})
    with use_effect_interpreter(interp3):
        out3 = asyncio.run(
            run_agent(
                agent,
                catalog=cat,
                org="acme",
                domain="fin",
                env="dev",
                actor="tester",
                runs_root=runs_root,
                bundle_scheme=None,
                backend=backend3,
                execution_id="exec-e2e-1",
            )
        )
    assert out3.status == "completed" and step1_calls[0] == 1 and step2_calls[0] == 1
    assert json.loads((out3.folder / "output" / "response.json").read_text()) == {
        "approved": True,
        "exported": True,
        "summary": "Export completed",
    }
    assert provevi.verify_run(out3.folder).problems == []
    evs3 = read_events(out3.folder / "evidence")
    ev_types3 = [e.type for e in evs3]
    assert "human_wait_resolved" in ev_types3 and "human_approval_granted" in ev_types3
    tc_events3 = [e for e in evs3 if e.type == "tool_called"]
    assert len(tc_events3) == 2 and all(e.data["replayed"] is True for e in tc_events3)

    # Async workflow with keyed async_step + rejected approval wait branches cleanly and emits human_approval_denied!
    store_a, epoch_a = _make_store_and_exec(tmp_path / "async_sub", exec_id="exec-async-1")
    async_step_calls = [0]

    async def _async_wf(wf_ctx: WorkflowContext) -> dict[str, Any]:
        val = await wf_ctx.async_step(
            "prepare_export",
            {"cfg": wf_ctx.settings},
            lambda: _async_inc(async_step_calls),
            key="a1",
        )
        ans = wf_ctx.human_ask("Approve async export?", kind="approval", wait_key="async-appr")
        return {"val": val["n"], "approved": ans["approved"]}

    async def _async_inc(counter: list[int]) -> dict[str, Any]:
        counter[0] += 1
        return {"n": counter[0]}

    interp_a1 = EffectInterpreter(
        execution_id="exec-async-1",
        attempt_id="att-1",
        fencing_epoch=epoch_a,
        store=store_a,
        blob_root=tmp_path / "async_blobs",
    )
    ba1 = WorkflowBackend(workflows={"export_approval": _async_wf}, effect_interpreter=interp_a1)
    out_a1 = asyncio.run(
        run_agent(
            agent,
            catalog=cat,
            org="acme",
            domain="fin",
            env="dev",
            actor="tester",
            runs_root=runs_root,
            bundle_scheme=None,
            backend=ba1,
            execution_id="exec-async-1",
        )
    )
    assert out_a1.status == "paused" and async_step_calls[0] == 1
    w_a = store_a.get_wait_by_key("exec-async-1", "workflow:async-appr")
    assert w_a is not None
    store_a.resolve_wait(
        w_a.wait_id,
        status="rejected",
        decision="rejected",
        response_json=json.dumps({"approved": False, "comment": "too risky", "conditions": []}),
        resolved_by_principal_id="user:bob",
        resolved_by_actor="bob",
    )
    interp_a2 = EffectInterpreter(
        execution_id="exec-async-1",
        attempt_id="att-2",
        fencing_epoch=epoch_a,
        store=store_a,
        blob_root=tmp_path / "async_blobs",
        mode="recovery",
    )
    ba2 = WorkflowBackend(workflows={"export_approval": _async_wf}, effect_interpreter=interp_a2)
    out_a2 = asyncio.run(
        run_agent(
            agent,
            catalog=cat,
            org="acme",
            domain="fin",
            env="dev",
            actor="tester",
            runs_root=runs_root,
            bundle_scheme=None,
            backend=ba2,
            execution_id="exec-async-1",
        )
    )
    assert out_a2.status == "completed" and async_step_calls[0] == 1
    assert json.loads((out_a2.folder / "output" / "response.json").read_text()) == {"val": 1, "approved": False}
    evs_a2 = [e.type for e in read_events(out_a2.folder / "evidence")]
    assert "human_approval_denied" in evs_a2

    # Gateway-enabled workflow (otel_ingest=True) also pauses and seals cleanly through runner's gateway branch.
    gw_agent = AgentSpec(
        name="wf-gw-pause",
        backend="workflow",
        model="workflow:export_approval",
        prompt="Run with gateway",
        settings={"workflow": "export_approval"},
        tools=["prepare_export"],
        otel_ingest=True,
    )
    store_gw, epoch_gw = _make_store_and_exec(tmp_path / "gw_sub", exec_id="exec-gw-1")
    interp_gw = EffectInterpreter(
        execution_id="exec-gw-1",
        attempt_id="att-1",
        fencing_epoch=epoch_gw,
        store=store_gw,
        blob_root=tmp_path / "gw_blobs",
    )
    out_gw = asyncio.run(
        run_agent(
            gw_agent,
            catalog=cat,
            org="acme",
            domain="fin",
            env="dev",
            actor="tester",
            runs_root=runs_root,
            bundle_scheme=None,
            backend=WorkflowBackend(workflows={"export_approval": _async_wf}, effect_interpreter=interp_gw),
            execution_id="exec-gw-1",
        )
    )
    assert out_gw.status == "paused" and out_gw.error is None
    assert provevi.verify_run(out_gw.folder).problems == []


def test_human_ask_validation_policy_floors_and_workflow_context_guards(tmp_path: Path) -> None:
    """Validates human_ask input/schema/policy guards, wait errors, and WorkflowContext interpreter errors."""
    store, epoch = _make_store_and_exec(tmp_path, exec_id="exec-ha-1")
    policy = compile_profile_policy(
        {
            "human_in_loop": {
                "enabled": True,
                "default_deadline_seconds": 1800,
                "forbid_self_approval": True,
            }
        }
    )
    interp = EffectInterpreter(
        execution_id="exec-ha-1",
        attempt_id="att-1",
        fencing_epoch=epoch,
        store=store,
        blob_root=tmp_path / "blobs",
        run_id="run-20260101T000000Z-12345678",
        profile_policy=policy,
    )

    # Prompt / kind / schema / context / wait_key / deadline / forbid_self_approval / required_roles guards.
    for kw, match in [
        ({"prompt": ""}, "prompt must be a non-empty"),
        ({"prompt": "hi\x00there"}, "NUL"),
        ({"prompt": "hi\ud800"}, "valid UTF-8"),
        ({"prompt": "a" * (MAX_WAIT_PROMPT_BYTES + 1)}, "exceeds limit"),
        ({"kind": "timer"}, "human_ask kind must be one of"),
        ({"kind": "form", "schema": None}, "requires an explicit schema"),
        ({"context": ["not-a-dict"]}, "context must be a mapping"),
        ({"context": {"k": "bad\ud800val"}}, "valid UTF-8"),
        ({"context": {"x": "a" * (MAX_WAIT_CONTEXT_BYTES + 1)}}, "exceeds limit"),
        ({"wait_key": "policy:spoof"}, "invalid wait_key"),
        ({"wait_key": ""}, "invalid wait_key"),
        ({"deadline_seconds": 0}, "positive integer"),
        ({"deadline_seconds": True}, "positive integer"),
        ({"deadline_seconds": 3600}, "exceeds profile human_in_loop ceiling"),
        ({"forbid_self_approval": "yes"}, "forbid_self_approval must be a bool"),
        ({"forbid_self_approval": False}, "cannot weaken profile"),
        ({"required_roles": "admin"}, "sequence of non-empty strings"),
        ({"required_roles": [""]}, "non-empty strings"),
        ({"required_roles": ["bad\nrole"]}, "control characters"),
        ({"required_roles": ["role\ud800bad"]}, "valid UTF-8"),
    ]:
        args: dict[str, Any] = {"prompt": "Need input", "kind": "clarification"}
        args.update(kw)
        with pytest.raises(RunSettingError, match=match):
            interp.human_ask(**args)

    # Invalid schema and invalid ui_doc fail closed BEFORE opening any provrun_waits row!
    with pytest.raises(RunSettingError, match="unsupported schema type|invalid|schema"):
        interp.human_ask("Bad schema?", kind="form", schema={"type": "bogus"}, wait_key="bad-schema-wait")
    assert store.get_wait_by_key("exec-ha-1", "workflow:bad-schema-wait") is None
    with pytest.raises(RunSettingError, match="raw HTML|unsupported|script|tag"):
        interp.human_ask(
            "Bad ui_doc?",
            kind="clarification",
            ui_doc="<script>alert(1)</script>",
            wait_key="bad-uidoc-wait",
        )
    assert store.get_wait_by_key("exec-ha-1", "workflow:bad-uidoc-wait") is None

    # Profile human_in_loop floors apply even when enabled=False (matching HumanInLoopPolicy.effective_* monotonicity).
    disabled_strict_hil = compile_profile_policy(
        {"human_in_loop": {"enabled": False, "forbid_self_approval": True, "default_deadline_seconds": 300}}
    )
    disabled_pol_interp = EffectInterpreter(
        execution_id="exec-ha-1",
        attempt_id="att-1",
        fencing_epoch=epoch,
        store=store,
        blob_root=tmp_path / "blobs",
        run_id="run-20260101T000000Z-12345678",
        profile_policy=disabled_strict_hil,
    )
    with pytest.raises(RunSettingError, match="cannot weaken profile"):
        disabled_pol_interp.human_ask("Approve?", kind="approval", wait_key="dis-fsa", forbid_self_approval=False)
    with pytest.raises(RunSettingError, match="exceeds profile human_in_loop ceiling"):
        disabled_pol_interp.human_ask("Approve?", kind="approval", wait_key="dis-dl", deadline_seconds=999)
    assert store.get_wait_by_key("exec-ha-1", "workflow:dis-fsa") is None
    assert store.get_wait_by_key("exec-ha-1", "workflow:dis-dl") is None

    # Missing run_id without ctx fails cleanly.
    no_run_interp = EffectInterpreter(
        execution_id="exec-ha-1", attempt_id="att-1", fencing_epoch=epoch, store=store, blob_root=tmp_path / "blobs"
    )
    with pytest.raises(RunSettingError, match="requires a non-empty run_id"):
        no_run_interp.human_ask("Need answer?", kind="clarification", wait_key="missing-run")

    # Explicit wait_key="auto-1" is stored under "workflow:auto-1" and never collides with unkeyed "workflow:auto:1"!
    with pytest.raises(RunPausedSignal) as p_explicit:
        interp.human_ask("Explicit auto-1 question?", kind="clarification", wait_key="auto-1")
    w_exp = store.get_wait_by_key("exec-ha-1", "workflow:auto-1")
    assert w_exp is not None and p_explicit.value.wait_id == w_exp.wait_id
    store.resolve_wait(
        w_exp.wait_id,
        status="answered",
        decision="answered",
        response_json=json.dumps({"answer": "WRONG_EXPLICIT_ANSWER"}),
        resolved_by_principal_id="user:alice",
        resolved_by_actor="alice",
    )

    # Auto wait_key ("workflow:auto:1") + clarification defaults to QuestionResponse + profile deadline/FSA floor!
    # Crucially, it opens a brand-new wait instead of colliding with resolved explicit "workflow:auto-1"!
    with pytest.raises(RunPausedSignal) as p_exc:
        interp.human_ask("What is the customer ID?", kind="clarification")
    w_auto = store.get_wait_by_key("exec-ha-1", "workflow:auto:1")
    assert w_auto is not None and p_exc.value.wait_id == w_auto.wait_id and w_auto.wait_id != w_exp.wait_id
    assert w_auto.forbid_self_approval is True
    assert w_auto.deadline_at is not None
    dt_created = datetime.fromisoformat(w_auto.created_at.replace("Z", "+00:00"))
    dt_deadline = datetime.fromisoformat(w_auto.deadline_at.replace("Z", "+00:00"))
    assert 1790 <= (dt_deadline - dt_created).total_seconds() <= 1810
    assert json.loads(w_auto.response_schema_json) == provrun.validate_wait_schema(provrun.QuestionResponse)[0]

    # A fresh interpreter calling unkeyed human_ask() sees the active "workflow:auto:1", not "workflow:auto-1".
    fresh_interp = EffectInterpreter(
        execution_id="exec-ha-1",
        attempt_id="att-1b",
        fencing_epoch=epoch,
        store=store,
        blob_root=tmp_path / "blobs",
        run_id="run-20260101T000000Z-12345678",
        profile_policy=policy,
    )
    with pytest.raises(RunPausedSignal) as p_auto_replay:
        fresh_interp.human_ask("What is the customer ID?", kind="clarification")
    assert p_auto_replay.value.wait_id == w_auto.wait_id

    # Kind mismatch and schema mismatch on same wait_key fail closed!
    with pytest.raises(RunSettingError, match="previously opened with kind"):
        interp.human_ask("Again?", kind="approval", wait_key="auto-1")
    with pytest.raises(RunSettingError, match="different response schema"):
        interp.human_ask("Again?", kind="clarification", schema={"type": "object"}, wait_key="auto-1")

    # historical_replay refuses unresolved active wait AND refuses opening new wait!
    hist = EffectInterpreter(
        execution_id="exec-ha-1",
        attempt_id="att-2",
        fencing_epoch=epoch,
        store=store,
        blob_root=tmp_path / "blobs",
        mode="historical_replay",
        run_id="run-20260101T000000Z-12345678",
    )
    with pytest.raises(RunSettingError, match="unresolved active wait"):
        hist.human_ask("What is the customer ID?", kind="clarification")
    with pytest.raises(RunSettingError, match="historical_replay forbids opening new human wait"):
        hist.human_ask("Brand new?", kind="clarification", wait_key="never-opened")

    # Cancelled/timed_out wait raises ExecutionFencedError; rejected without response_json raises ExecutionFencedError.
    store.resolve_wait(
        w_auto.wait_id,
        status="cancelled",
        decision="cancelled",
        response_json="{}",
        resolved_by_principal_id="user:ops",
        resolved_by_actor="ops",
    )
    fresh_cancelled = EffectInterpreter(
        execution_id="exec-ha-1",
        attempt_id="att-1c",
        fencing_epoch=epoch,
        store=store,
        blob_root=tmp_path / "blobs",
        run_id="run-20260101T000000Z-12345678",
        profile_policy=policy,
    )
    with pytest.raises(ExecutionFencedError, match="ended with status 'cancelled'"):
        fresh_cancelled.human_ask("What is the customer ID?", kind="clarification")

    # Rejected wait with empty response_json raises ExecutionFencedError.
    class _EmptyRejectedStore:
        def get_wait_by_key(self, execution_id: str, wait_key: str) -> Any:
            from provrun.durability_store import WaitRecord

            return WaitRecord(
                wait_id="wait-empty-rej",
                execution_id=execution_id,
                attempt_id="att-1",
                fencing_epoch=1,
                run_id="run-20260101T000000Z-12345678",
                step_seq=1,
                wait_key=wait_key,
                kind="approval",
                prompt_text="Approve?",
                response_schema_json=w_auto.response_schema_json,
                requested_by_principal_id="system:workflow",
                requested_by_actor="workflow",
                status="rejected",
                response_json=None,
            )

    rej_interp = EffectInterpreter(
        execution_id="exec-ha-1",
        attempt_id="att-1",
        fencing_epoch=epoch,
        store=_EmptyRejectedStore(),  # type: ignore[arg-type] - minimal stub
        blob_root=tmp_path / "blobs",
        run_id="run-20260101T000000Z-12345678",
    )
    with pytest.raises(ExecutionFencedError, match="no response payload"):
        rej_interp.human_ask("Approve?", kind="approval", schema=provrun.QuestionResponse, wait_key="empty-rej")

    # WorkflowContext guards: keyed step/async_step/human_ask without interpreter, and unkeyed in historical_replay.
    cat = _make_catalog(tmp_path / "c2")
    runs_root = tmp_path / "r2"
    agent = AgentSpec(
        name="wf-guards",
        backend="workflow",
        model="workflow:guard_wf",
        prompt="test",
        settings={"workflow": "guard_wf"},
        tools=["s1"],
    )

    def _no_interp_keyed(wf_ctx: WorkflowContext) -> str:
        wf_ctx.step("s1", {}, lambda: 1, key="k1")
        return "unreachable"

    def _no_interp_human_ask(wf_ctx: WorkflowContext) -> str:
        wf_ctx.human_ask("Hi?", kind="clarification")
        return "unreachable"

    async def _no_interp_async_keyed(wf_ctx: WorkflowContext) -> str:
        await wf_ctx.async_step("s1", {}, lambda: _async_val(), key="k1")
        return "unreachable"

    async def _async_val() -> int:
        return 1

    def _unkeyed_in_hist(wf_ctx: WorkflowContext) -> str:
        wf_ctx.step("s1", {}, lambda: 1)
        return "unreachable"

    async def _unkeyed_async_in_hist(wf_ctx: WorkflowContext) -> str:
        await wf_ctx.async_step("s1", {}, lambda: _async_val())
        return "unreachable"

    for wf_fn, interp_arg, match in [
        (_no_interp_keyed, None, "requires an active EffectInterpreter"),
        (_no_interp_human_ask, None, "requires an active EffectInterpreter"),
        (_no_interp_async_keyed, None, "requires an active EffectInterpreter"),
        (_unkeyed_in_hist, hist, "historical_replay requires an explicit key"),
        (_unkeyed_async_in_hist, hist, "historical_replay requires an explicit key"),
    ]:
        out = asyncio.run(
            run_agent(
                agent,
                catalog=cat,
                org="acme",
                domain="fin",
                env="dev",
                actor="tester",
                runs_root=runs_root,
                bundle_scheme=None,
                backend=WorkflowBackend(workflows={"guard_wf": wf_fn}, effect_interpreter=interp_arg),
            )
        )
        assert out.status == "failed" and isinstance(out.error, RunSettingError)
        assert match in str(out.error)

    # Also verify unsafe_effect_ambiguous event is emitted onto RunContext evidence when ctx is active!
    store_u, epoch_u = _make_store_and_exec(tmp_path / "u_sub", exec_id="exec-u-1")
    interp_u = EffectInterpreter(
        execution_id="exec-u-1",
        attempt_id="att-1",
        fencing_epoch=epoch_u,
        store=store_u,
        blob_root=tmp_path / "u_blobs",
    )

    def _unsafe_wf(wf_ctx: WorkflowContext) -> str:
        wf_ctx.step(
            "s1", {"n": 1}, lambda: (_ for _ in ()).throw(RuntimeError("boom")), key="u1", semantics="unsafe_to_retry"
        )
        return "nope"

    out_u1 = asyncio.run(
        run_agent(
            agent,
            catalog=cat,
            org="acme",
            domain="fin",
            env="dev",
            actor="tester",
            runs_root=runs_root,
            bundle_scheme=None,
            backend=WorkflowBackend(workflows={"guard_wf": _unsafe_wf}, effect_interpreter=interp_u),
            execution_id="exec-u-1",
        )
    )
    assert out_u1.status == "failed"
    assert any(e.type == "unsafe_effect_ambiguous" for e in read_events(out_u1.folder / "evidence"))

    out_u2 = asyncio.run(
        run_agent(
            agent,
            catalog=cat,
            org="acme",
            domain="fin",
            env="dev",
            actor="tester",
            runs_root=runs_root,
            bundle_scheme=None,
            backend=WorkflowBackend(workflows={"guard_wf": _unsafe_wf}, effect_interpreter=interp_u),
            execution_id="exec-u-1",
        )
    )
    assert out_u2.status == "failed" and isinstance(out_u2.error, UnsafeEffectAmbiguousError)
    assert any(e.type == "unsafe_effect_ambiguous" for e in read_events(out_u2.folder / "evidence"))

    # 1. WorkflowContext.human_ask() forwards run.profile and merges monotonically with interpreter policy.
    strict_hil = compile_profile_policy(
        {
            "execution": {"allowed_backends": ["workflow"]},
            "human_in_loop": {"enabled": True, "default_deadline_seconds": 1800, "forbid_self_approval": True},
        }
    )
    loose_hil = compile_profile_policy(
        {
            "execution": {"allowed_backends": ["workflow"]},
            "human_in_loop": {"enabled": True, "default_deadline_seconds": 86400, "forbid_self_approval": False},
        }
    )
    store_p, epoch_p = _make_store_and_exec(tmp_path / "pol_sub", exec_id="exec-pol-1")
    interp_no_pol = EffectInterpreter(
        execution_id="exec-pol-1",
        attempt_id="att-1",
        fencing_epoch=epoch_p,
        store=store_p,
        blob_root=tmp_path / "pol_blobs",
        profile_policy=None,
    )
    interp_strict_pol = EffectInterpreter(
        execution_id="exec-pol-1",
        attempt_id="att-1",
        fencing_epoch=epoch_p,
        store=store_p,
        blob_root=tmp_path / "pol_blobs",
        profile_policy=strict_hil,
    )

    def _wf_weaken_fsa(wf_ctx: WorkflowContext) -> str:
        wf_ctx.human_ask("Approve?", kind="approval", wait_key="p-fsa", forbid_self_approval=False)
        return "unreachable"

    def _wf_weaken_dl(wf_ctx: WorkflowContext) -> str:
        wf_ctx.human_ask("Approve?", kind="approval", wait_key="p-dl", deadline_seconds=3600)
        return "unreachable"

    def _wf_valid_pol(wf_ctx: WorkflowContext) -> str:
        wf_ctx.human_ask("Approve?", kind="approval", wait_key="p-ok")
        return "unreachable"

    # run.profile strict floor blocks weakening even when EffectInterpreter.profile_policy is None.
    for fn, match in [(_wf_weaken_fsa, "cannot weaken profile"), (_wf_weaken_dl, "exceeds profile human_in_loop")]:
        out_p = asyncio.run(
            run_agent(
                agent,
                catalog=cat,
                org="acme",
                domain="fin",
                env="dev",
                actor="tester",
                runs_root=runs_root,
                bundle_scheme=None,
                backend=WorkflowBackend(workflows={"guard_wf": fn}, effect_interpreter=interp_no_pol),
                execution_id="exec-pol-1",
                profile=strict_hil,
            )
        )
        assert out_p.status == "failed" and isinstance(out_p.error, RunSettingError) and match in str(out_p.error)

    # Looser run.profile CANNOT weaken a stricter EffectInterpreter.profile_policy!
    for fn, match in [(_wf_weaken_fsa, "cannot weaken profile"), (_wf_weaken_dl, "exceeds profile human_in_loop")]:
        out_m = asyncio.run(
            run_agent(
                agent,
                catalog=cat,
                org="acme",
                domain="fin",
                env="dev",
                actor="tester",
                runs_root=runs_root,
                bundle_scheme=None,
                backend=WorkflowBackend(workflows={"guard_wf": fn}, effect_interpreter=interp_strict_pol),
                execution_id="exec-pol-1",
                profile=loose_hil,
            )
        )
        assert out_m.status == "failed" and isinstance(out_m.error, RunSettingError) and match in str(out_m.error)

    # Valid call under strict run.profile persists forbid_self_approval=True and ~1800s deadline.
    out_ok_p = asyncio.run(
        run_agent(
            agent,
            catalog=cat,
            org="acme",
            domain="fin",
            env="dev",
            actor="tester",
            runs_root=runs_root,
            bundle_scheme=None,
            backend=WorkflowBackend(workflows={"guard_wf": _wf_valid_pol}, effect_interpreter=interp_no_pol),
            execution_id="exec-pol-1",
            profile=strict_hil,
        )
    )
    assert out_ok_p.status == "paused"
    w_pol = store_p.get_wait_by_key("exec-pol-1", "workflow:p-ok")
    assert w_pol is not None and w_pol.forbid_self_approval is True and w_pol.deadline_at is not None
    p_c = datetime.fromisoformat(w_pol.created_at.replace("Z", "+00:00"))
    p_d = datetime.fromisoformat(w_pol.deadline_at.replace("Z", "+00:00"))
    assert 1790 <= (p_d - p_c).total_seconds() <= 1810

    # 2. Mutating args inside sync/async step callables does NOT corrupt tool_called evidence or crash post-commit,
    #    and non-mapping args / lone surrogates fail BEFORE executing fn().
    store_m, epoch_m = _make_store_and_exec(tmp_path / "mut_sub", exec_id="exec-mut-1")
    interp_m = EffectInterpreter(
        execution_id="exec-mut-1",
        attempt_id="att-1",
        fencing_epoch=epoch_m,
        store=store_m,
        blob_root=tmp_path / "mut_blobs",
    )

    def _wf_mutate_sync(wf_ctx: WorkflowContext) -> dict[str, Any]:
        payload: dict[str, Any] = {"amt": 10}

        def _mut() -> dict[str, int]:
            payload["amt"] = 999999
            payload["extra"] = object()
            return {"ok": 1}

        return wf_ctx.step("s1", payload, _mut, key="mut-sync")

    async def _wf_mutate_async(wf_ctx: WorkflowContext) -> dict[str, Any]:
        payload: dict[str, Any] = {"amt": 20}

        async def _mut_a() -> dict[str, int]:
            payload["amt"] = 888888
            payload["extra"] = object()
            return {"ok": 2}

        return await wf_ctx.async_step("s1", payload, _mut_a, key="mut-async")

    for wf_fn, expected_amt in [(_wf_mutate_sync, 10), (_wf_mutate_async, 20)]:
        out_mut = asyncio.run(
            run_agent(
                agent,
                catalog=cat,
                org="acme",
                domain="fin",
                env="dev",
                actor="tester",
                runs_root=runs_root,
                bundle_scheme=None,
                backend=WorkflowBackend(workflows={"guard_wf": wf_fn}, effect_interpreter=interp_m),
                execution_id="exec-mut-1",
            )
        )
        assert out_mut.status == "completed", out_mut.error
        assert provevi.verify_run(out_mut.folder).problems == []
        tc = next(e for e in read_events(out_mut.folder / "evidence") if e.type == "tool_called")
        assert tc.payload is not None
        recorded_payload = json.loads((out_mut.folder / "evidence" / "payloads" / tc.payload).read_text())
        assert recorded_payload["args"] == {"amt": expected_amt}

    # Non-mapping args on keyed step/async_step fail closed before executing callable.
    def _wf_bad_args_sync(wf_ctx: WorkflowContext) -> str:
        wf_ctx.step("s1", ["bad"], lambda: 1, key="bad-args-s")  # type: ignore[arg-type] - testing runtime guard
        return "unreachable"

    async def _wf_bad_args_async(wf_ctx: WorkflowContext) -> str:
        await wf_ctx.async_step("s1", ["bad"], _async_val, key="bad-args-a")  # type: ignore[arg-type] - runtime guard
        return "unreachable"

    for wf_fn in (_wf_bad_args_sync, _wf_bad_args_async):
        out_ba = asyncio.run(
            run_agent(
                agent,
                catalog=cat,
                org="acme",
                domain="fin",
                env="dev",
                actor="tester",
                runs_root=runs_root,
                bundle_scheme=None,
                backend=WorkflowBackend(workflows={"guard_wf": wf_fn}, effect_interpreter=interp_m),
                execution_id="exec-mut-1",
            )
        )
        assert out_ba.status == "failed" and isinstance(out_ba.error, RunSettingError)
        assert "must be a mapping" in str(out_ba.error)


def test_claim_effect_start_invariants_preflight_blob_cleanup_approval_consistency_and_post_pause_failure(
    tmp_path: Path,
) -> None:
    """Verifies claim_effect_start invariants, preflight checks, blob cleanup, approval checks, and post-pause fail."""
    store = SqliteExecutionStore(tmp_path / "r2.db")
    for eid in ("exec-owner", "exec-other"):
        store.upsert(
            ExecutionHandle(
                execution_id=eid,
                kind="single_run",
                orchestrator_name="local_process",
                topology="in_process",
                status="running",
                run_ids=(),
                requested_by="tester",
                event_log_path=str(tmp_path / f"{eid}.ndjson"),
                started_at="2026-01-01T00:00:00.000000Z",
            )
        )
    owner_epoch = store.acquire_lease("exec-owner", attempt_id="att-1", worker_node_id="n1").fencing_epoch
    other_epoch = store.acquire_lease("exec-other", attempt_id="att-o1", worker_node_id="n2").fencing_epoch
    req_sha = compute_request_sha256({"id": 1})

    # 1. Cross-execution claim_effect_start never overwrites another execution's failed or planned row.
    for st_name in ("failed", "planned"):
        shared_key = f"shared-cross-{st_name}"
        owner_rec = EffectRecord(
            effect_key=shared_key,
            execution_id="exec-owner",
            attempt_id="att-1",
            fencing_epoch=owner_epoch,
            server_uri="mcp://srv-a",
            tool_name="op",
            semantics="idempotent_with_key",
            status=st_name,
            request_sha256=req_sha,
        )
        store.upsert_effect(owner_rec)
        got, claimed = store.claim_effect_start(
            EffectRecord(
                effect_key=shared_key,
                execution_id="exec-other",
                attempt_id="att-o1",
                fencing_epoch=other_epoch,
                server_uri="mcp://srv-a",
                tool_name="op",
                semantics="idempotent_with_key",
                status="started",
                request_sha256=req_sha,
            )
        )
        assert claimed is False and got.execution_id == "exec-owner" and got.status == st_name
        persisted = store.get_effect(shared_key)
        assert persisted is not None and persisted.execution_id == "exec-owner" and persisted.status == st_name

    # 2. claim_effect_start enforces transition invariants: grant_consumed, grant_id, server_uri, semantics.
    grant_key = compute_effect_key("exec-owner", "grant-consumed-failed")
    store.upsert_effect(
        EffectRecord(
            effect_key=grant_key,
            execution_id="exec-owner",
            attempt_id="att-1",
            fencing_epoch=owner_epoch,
            server_uri="mcp://srv-a",
            tool_name="op",
            semantics="idempotent_with_key",
            status="failed",
            request_sha256=req_sha,
            grant_id="grant-1",
            grant_consumed=True,
        )
    )
    for bad_kw in [
        {"attempt_id": "att-2", "grant_id": "grant-1", "grant_consumed": True},
        {"attempt_id": "att-1", "grant_id": "grant-1", "grant_consumed": False},
        {"attempt_id": "att-1", "grant_id": "grant-WRONG", "grant_consumed": True},
        {"attempt_id": "att-1", "server_uri": "mcp://srv-b", "grant_id": "grant-1", "grant_consumed": True},
        {"attempt_id": "att-1", "semantics": "connector_deduplicated", "grant_id": "grant-1", "grant_consumed": True},
    ]:
        rec_kw: dict[str, Any] = {
            "effect_key": grant_key,
            "execution_id": "exec-owner",
            "attempt_id": "att-1",
            "fencing_epoch": owner_epoch,
            "server_uri": "mcp://srv-a",
            "tool_name": "op",
            "semantics": "idempotent_with_key",
            "status": "started",
            "request_sha256": req_sha,
            "grant_id": "grant-1",
            "grant_consumed": True,
        }
        rec_kw.update(bad_kw)
        existing_g, claimed_g = store.claim_effect_start(EffectRecord(**rec_kw))
        assert claimed_g is False
        assert existing_g.attempt_id == "att-1" and existing_g.server_uri == "mcp://srv-a"
        assert existing_g.semantics == "idempotent_with_key" and existing_g.grant_id == "grant-1"

    # EffectInterpreter raises ExecutionFencedError (not historical_replay error) on grant conflict in live mode!
    blob_root = tmp_path / "r2_blobs"
    owner_interp = EffectInterpreter(
        execution_id="exec-owner",
        attempt_id="att-2",
        fencing_epoch=owner_epoch,
        store=store,
        blob_root=blob_root,
        mode="live",
    )
    fn_runs = [0]
    with pytest.raises(ExecutionFencedError, match="cannot be claimed from status 'failed'"):
        owner_interp.run_step(
            "op",
            {"id": 1},
            lambda: fn_runs.append(1) or {"ok": True},
            key="grant-consumed-failed",
            server_uri="mcp://srv-a",
        )
    assert fn_runs == [0]

    # planned -> started persists new grant_id and grant_consumed=True when previously unset.
    plan_grant_key = compute_effect_key("exec-owner", "planned-grant")
    store.upsert_effect(
        EffectRecord(
            effect_key=plan_grant_key,
            execution_id="exec-owner",
            attempt_id="att-1",
            fencing_epoch=owner_epoch,
            server_uri="mcp://srv-a",
            tool_name="op",
            semantics="idempotent_with_key",
            status="planned",
            request_sha256=req_sha,
        )
    )
    claimed_rec, claimed_ok = store.claim_effect_start(
        EffectRecord(
            effect_key=plan_grant_key,
            execution_id="exec-owner",
            attempt_id="att-1",
            fencing_epoch=owner_epoch,
            server_uri="mcp://srv-a",
            tool_name="op",
            semantics="idempotent_with_key",
            status="started",
            request_sha256=req_sha,
            grant_id="g-new",
            grant_consumed=True,
        )
    )
    assert claimed_ok is True and claimed_rec.grant_id == "g-new" and claimed_rec.grant_consumed is True
    reloaded_pg = store.get_effect(plan_grant_key)
    assert reloaded_pg is not None and reloaded_pg.grant_id == "g-new" and reloaded_pg.grant_consumed is True

    # 3. Seeded unsafe_to_retry with status='failed' is blocked by claim_effect_start AND run_step (emitting evidence).
    cat = _make_catalog(tmp_path / "r2_cat")
    runs_root = tmp_path / "r2_runs"
    failed_unsafe_key = compute_effect_key("exec-owner", "seeded-failed-unsafe")
    store.upsert_effect(
        EffectRecord(
            effect_key=failed_unsafe_key,
            execution_id="exec-owner",
            attempt_id="att-1",
            fencing_epoch=owner_epoch,
            server_uri="workflow://local",
            tool_name="s1",
            semantics="unsafe_to_retry",
            status="failed",
            request_sha256=compute_request_sha256({"amt": 10}),
        )
    )
    _, fu_claimed = store.claim_effect_start(
        EffectRecord(
            effect_key=failed_unsafe_key,
            execution_id="exec-owner",
            attempt_id="att-2",
            fencing_epoch=owner_epoch,
            server_uri="workflow://local",
            tool_name="s1",
            semantics="unsafe_to_retry",
            status="started",
            request_sha256=compute_request_sha256({"amt": 10}),
        )
    )
    assert fu_claimed is False
    fu_runs = [0]

    def _wf_failed_unsafe(wf_ctx: WorkflowContext) -> str:
        wf_ctx.step(
            "s1",
            {"amt": 10},
            lambda: fu_runs.append(1) or {"ok": True},
            key="seeded-failed-unsafe",
            semantics="unsafe_to_retry",
        )
        return "unreachable"

    agent = AgentSpec(
        name="wf-r2",
        backend="workflow",
        model="workflow:r2_wf",
        prompt="test",
        settings={"workflow": "r2_wf"},
        tools=["s1"],
    )
    out_fu = asyncio.run(
        run_agent(
            agent,
            catalog=cat,
            org="acme",
            domain="fin",
            env="dev",
            actor="tester",
            runs_root=runs_root,
            bundle_scheme=None,
            backend=WorkflowBackend(workflows={"r2_wf": _wf_failed_unsafe}, effect_interpreter=owner_interp),
            execution_id="exec-owner",
        )
    )
    assert out_fu.status == "failed" and isinstance(out_fu.error, UnsafeEffectAmbiguousError)
    assert fu_runs == [0]
    assert any(e.type == "unsafe_effect_ambiguous" for e in read_events(out_fu.folder / "evidence"))

    # 4. Seeded unsafe_to_retry (status='planned') blocks downgrade in BOTH store and interpreter!
    planned_unsafe_key = compute_effect_key("exec-owner", "seeded-planned-unsafe")
    store.upsert_effect(
        EffectRecord(
            effect_key=planned_unsafe_key,
            execution_id="exec-owner",
            attempt_id="att-1",
            fencing_epoch=owner_epoch,
            server_uri="workflow://local",
            tool_name="s1",
            semantics="unsafe_to_retry",
            status="planned",
            request_sha256=compute_request_sha256({"amt": 20}),
        )
    )
    pu_rec, pu_claimed = store.claim_effect_start(
        EffectRecord(
            effect_key=planned_unsafe_key,
            execution_id="exec-owner",
            attempt_id="att-2",
            fencing_epoch=owner_epoch,
            server_uri="workflow://local",
            tool_name="s1",
            semantics="idempotent_with_key",
            status="started",
            request_sha256=compute_request_sha256({"amt": 20}),
        )
    )
    assert pu_claimed is False and pu_rec.semantics == "unsafe_to_retry" and pu_rec.status == "planned"
    pu_runs = [0]
    with pytest.raises(RunSettingError, match="cannot downgrade semantics"):
        owner_interp.run_step(
            "s1",
            {"amt": 20},
            lambda: pu_runs.append(1) or {"ok": True},
            key="seeded-planned-unsafe",
            semantics="idempotent_with_key",
        )
    assert pu_runs == [0]

    # 5. _preflight_step rejects server_uri mismatch on completed replay AND non-unsafe semantics mismatch!
    srv_res, srv_rep = owner_interp.run_step(
        "op", {"k": 1}, lambda: {"v": 1}, key="srv-k", server_uri="workflow://ns-a"
    )
    assert srv_res == {"v": 1} and srv_rep is False
    with pytest.raises(RunSettingError, match="was recorded for server_uri 'workflow://ns-a'"):
        owner_interp.run_step("op", {"k": 1}, lambda: {"v": 2}, key="srv-k", server_uri="workflow://ns-b")
    with pytest.raises(RunSettingError, match="was recorded with semantics 'idempotent_with_key'"):
        owner_interp.run_step(
            "op", {"k": 1}, lambda: {"v": 2}, key="srv-k", semantics="at_least_once", server_uri="workflow://ns-a"
        )

    # 6. Invalid blob_root fails BEFORE claiming started or calling fn() (even for unsafe_to_retry),
    #    and post-callable validation/blob failure transitions idempotent->failed (retryable) and unsafe->ambiguous!
    sym_dir = tmp_path / "r2_sym_blobs"
    real_dir = tmp_path / "r2_real_dir"
    real_dir.mkdir()
    sym_dir.symlink_to(real_dir)
    blocker = tmp_path / "r2_blocker"
    blocker.write_text("x")
    bad_roots = [sym_dir, blocker / "child"]
    if os.name == "posix":
        wide_dir = tmp_path / "r2_wide_blobs"
        wide_dir.mkdir(mode=0o755)
        os.chmod(wide_dir, 0o755)
        bad_roots.append(wide_dir)
    for idx, br in enumerate(bad_roots):
        b_interp = EffectInterpreter(
            execution_id="exec-owner", attempt_id="att-1", fencing_epoch=owner_epoch, store=store, blob_root=br
        )
        ran_before_fail = [0]
        with pytest.raises(RunSettingError):
            b_interp.run_step(
                "charge",
                {"n": idx},
                lambda: ran_before_fail.append(1) or {"ok": True},
                key=f"bad-root-{idx}",
                semantics="unsafe_to_retry",
            )
        assert ran_before_fail == [0]
        assert store.get_effect(compute_effect_key("exec-owner", f"bad-root-{idx}")) is None

    # Idempotent non-JSON result cleans up to status='failed' so fixed retry succeeds!
    bad_res_calls = [0]

    def _bad_then_good() -> Any:
        bad_res_calls[0] += 1
        return object() if bad_res_calls[0] == 1 else {"fixed": True}

    with pytest.raises(RunSettingError, match="non-JSON value"):
        owner_interp.run_step("op", {"x": 1}, _bad_then_good, key="cleanup-idem")
    c_rec = store.get_effect(compute_effect_key("exec-owner", "cleanup-idem"))
    assert c_rec is not None and c_rec.status == "failed"
    fixed_res, fixed_rep = owner_interp.run_step("op", {"x": 1}, _bad_then_good, key="cleanup-idem")
    assert fixed_res == {"fixed": True} and fixed_rep is False and bad_res_calls[0] == 2

    # Unsafe non-JSON result transitions to status='ambiguous' AND emits unsafe_effect_ambiguous onto evidence!
    def _wf_unsafe_bad_res(wf_ctx: WorkflowContext) -> Any:
        return wf_ctx.step("s1", {"x": 2}, lambda: object(), key="cleanup-unsafe", semantics="unsafe_to_retry")

    out_ub = asyncio.run(
        run_agent(
            agent,
            catalog=cat,
            org="acme",
            domain="fin",
            env="dev",
            actor="tester",
            runs_root=runs_root,
            bundle_scheme=None,
            backend=WorkflowBackend(workflows={"r2_wf": _wf_unsafe_bad_res}, effect_interpreter=owner_interp),
            execution_id="exec-owner",
        )
    )
    assert out_ub.status == "failed" and isinstance(out_ub.error, RunSettingError)
    ub_rec = store.get_effect(compute_effect_key("exec-owner", "cleanup-unsafe"))
    assert ub_rec is not None and ub_rec.status == "ambiguous"
    assert any(e.type == "unsafe_effect_ambiguous" for e in read_events(out_ub.folder / "evidence"))

    # 7. Contradictory approval status vs response payload raises ExecutionFencedError instead of wrong audit event.
    approval_interp = EffectInterpreter(
        execution_id="exec-owner",
        attempt_id="att-1",
        fencing_epoch=owner_epoch,
        store=store,
        blob_root=blob_root,
        run_id="run-20260101T000000Z-abcdef12",
    )
    for w_key, bad_status, payload_approved, match in [
        ("contra-1", "approved", False, "contradicts response"),
        ("contra-2", "rejected", True, "contradicts response"),
        ("contra-3", "answered", True, "ended with invalid status"),
    ]:
        with pytest.raises(RunPausedSignal) as sig_c:
            approval_interp.human_ask("Approve?", kind="approval", wait_key=w_key)
        store.resolve_wait(
            sig_c.value.wait_id,
            status=bad_status,
            decision=bad_status,
            response_json=json.dumps({"approved": payload_approved, "comment": "x", "conditions": []}),
            resolved_by_principal_id="user:alice",
            resolved_by_actor="alice",
        )
        with pytest.raises(ExecutionFencedError, match=match):
            approval_interp.human_ask("Approve?", kind="approval", wait_key=w_key)

    # 8. Post-backend failure after RunPausedSignal (tampered staged input) clears paused_signal and seals run_failed!
    fs = cat.fs(register=False)
    fs.pipe_file("data://acme/fin/dev/doc.txt", b"immutable-input-content\n")
    fs.commit("data://acme/fin/dev", message="seed doc")

    def _wf_tamper_input_then_pause(wf_ctx: WorkflowContext) -> str:
        staged = wf_ctx.input_dir / "doc.txt"
        os.chmod(staged, 0o600)
        staged.write_text("tampered-during-run!\n")
        wf_ctx.human_ask("Approve after tamper?", kind="approval", wait_key="tamper-pause")
        return "unreachable"

    tamper_agent = AgentSpec(
        name="wf-r2-tamper",
        backend="workflow",
        model="workflow:r2_wf",
        prompt="test",
        settings={"workflow": "r2_wf"},
        inputs=[provrun.InputSpec(uri="data://acme/fin/dev/doc.txt", name="doc.txt")],
    )
    out_tamper = asyncio.run(
        run_agent(
            tamper_agent,
            catalog=cat,
            org="acme",
            domain="fin",
            env="dev",
            actor="tester",
            runs_root=runs_root,
            bundle_scheme=None,
            backend=WorkflowBackend(workflows={"r2_wf": _wf_tamper_input_then_pause}, effect_interpreter=owner_interp),
            execution_id="exec-owner",
        )
    )
    assert out_tamper.status == "failed" and out_tamper.error is not None
    ev_types_tamper = [e.type for e in read_events(out_tamper.folder / "evidence")]
    assert ev_types_tamper[-1] == "run_failed"
    assert "run_paused" not in ev_types_tamper


def test_stale_fenced_worker_cannot_corrupt_committed_blob_plus_cross_epoch_retry_and_form_replay(
    tmp_path: Path,
) -> None:
    """Proves stale workers cannot overwrite committed blobs, cross-epoch retry updates rows, and form replay works."""
    # 1. Stale fenced worker returning a value (sync AND async) must NOT corrupt epoch-2 committed blob on disk!
    store, epoch1 = _make_store_and_exec(tmp_path / "stale_race", exec_id="exec-stale-1", attempt_id="att-1")
    blobs = tmp_path / "stale_blobs"
    w1_sync = EffectInterpreter(
        execution_id="exec-stale-1", attempt_id="att-1", fencing_epoch=epoch1, store=store, blob_root=blobs
    )

    def _stale_sync_fn() -> dict[str, int]:
        lease2, ok2 = store.claim_recovery_lease(
            "exec-stale-1",
            expected_fencing_epoch=epoch1,
            recovery_attempt_id="att-2",
            worker_node_id="node-2",
        )
        assert ok2 and lease2 is not None
        store.reconcile_started_effects("exec-stale-1", fencing_epoch=lease2.fencing_epoch)
        store.mark_recovery_complete("exec-stale-1", fencing_epoch=lease2.fencing_epoch)
        w2 = EffectInterpreter(
            execution_id="exec-stale-1",
            attempt_id="att-2",
            fencing_epoch=lease2.fencing_epoch,
            store=store,
            blob_root=blobs,
            mode="recovery",
        )
        res2, rep2 = w2.run_step("op", {"id": 1}, lambda: {"version": 2}, key="k-sync")
        assert res2 == {"version": 2} and rep2 is False
        return {"version": 1}

    with pytest.raises(ExecutionFencedError, match="effect write fenced"):
        w1_sync.run_step("op", {"id": 1}, _stale_sync_fn, key="k-sync")

    # Recovery and historical_replay both cleanly read {"version": 2} with zero digest mismatch!
    for mode in ("recovery", "historical_replay"):
        reader = EffectInterpreter(
            execution_id="exec-stale-1",
            attempt_id="att-3",
            fencing_epoch=epoch1 + 1,
            store=store,
            blob_root=blobs,
            mode=mode,
        )
        got, rep = reader.run_step("op", {"id": 1}, lambda: {"version": 99}, key="k-sync")
        assert got == {"version": 2} and rep is True

    # Same stale-worker race for run_async_step!
    store_a, epoch_a1 = _make_store_and_exec(tmp_path / "stale_async", exec_id="exec-stale-a", attempt_id="att-1")
    blobs_a = tmp_path / "stale_blobs_a"
    w1_async = EffectInterpreter(
        execution_id="exec-stale-a", attempt_id="att-1", fencing_epoch=epoch_a1, store=store_a, blob_root=blobs_a
    )

    async def _stale_async_fn() -> dict[str, int]:
        lease2, ok2 = store_a.claim_recovery_lease(
            "exec-stale-a",
            expected_fencing_epoch=epoch_a1,
            recovery_attempt_id="att-2",
            worker_node_id="node-2",
        )
        assert ok2 and lease2 is not None
        store_a.reconcile_started_effects("exec-stale-a", fencing_epoch=lease2.fencing_epoch)
        store_a.mark_recovery_complete("exec-stale-a", fencing_epoch=lease2.fencing_epoch)
        w2 = EffectInterpreter(
            execution_id="exec-stale-a",
            attempt_id="att-2",
            fencing_epoch=lease2.fencing_epoch,
            store=store_a,
            blob_root=blobs_a,
            mode="recovery",
        )

        async def _w2_val() -> dict[str, int]:
            return {"version": 20}

        res2, rep2 = await w2.run_async_step("op", {"id": 2}, _w2_val, key="k-async")
        assert res2 == {"version": 20} and rep2 is False
        return {"version": 10}

    with pytest.raises(ExecutionFencedError, match="effect write fenced"):
        asyncio.run(w1_async.run_async_step("op", {"id": 2}, _stale_async_fn, key="k-async"))

    hist_a = EffectInterpreter(
        execution_id="exec-stale-a",
        attempt_id="att-3",
        fencing_epoch=epoch_a1 + 1,
        store=store_a,
        blob_root=blobs_a,
        mode="historical_replay",
    )

    async def _never() -> dict[str, int]:
        return {"version": 99}

    got_a, rep_a = asyncio.run(hist_a.run_async_step("op", {"id": 2}, _never, key="k-async"))
    assert got_a == {"version": 20} and rep_a is True

    # 2. Cross-attempt and cross-epoch retry via claim_effect_start persists new attempt_id & fencing_epoch on UPDATE.
    store_r, ep_r1 = _make_store_and_exec(tmp_path / "cross_retry", exec_id="exec-retry-ep", attempt_id="att-1")
    blobs_r = tmp_path / "retry_blobs"
    r1 = EffectInterpreter(
        execution_id="exec-retry-ep", attempt_id="att-1", fencing_epoch=ep_r1, store=store_r, blob_root=blobs_r
    )
    with pytest.raises(RuntimeError, match="attempt-1 fail"):
        r1.run_step("fetch", {"q": "x"}, lambda: (_ for _ in ()).throw(RuntimeError("attempt-1 fail")), key="retry-ep")
    lease_r2, ok_r2 = store_r.claim_recovery_lease(
        "exec-retry-ep", expected_fencing_epoch=ep_r1, recovery_attempt_id="att-2", worker_node_id="node-2"
    )
    assert ok_r2 and lease_r2 is not None
    store_r.mark_recovery_complete("exec-retry-ep", fencing_epoch=lease_r2.fencing_epoch)
    ek_r = compute_effect_key("exec-retry-ep", "retry-ep")
    # Directly verify claim_effect_start updates attempt_id and fencing_epoch while in status='started'.
    claimed_r, ok_r = store_r.claim_effect_start(
        EffectRecord(
            effect_key=ek_r,
            execution_id="exec-retry-ep",
            attempt_id="att-2",
            fencing_epoch=lease_r2.fencing_epoch,
            server_uri="workflow://local",
            tool_name="fetch",
            semantics="idempotent_with_key",
            status="started",
            request_sha256=compute_request_sha256({"q": "x"}),
        )
    )
    assert ok_r is True and claimed_r.attempt_id == "att-2" and claimed_r.fencing_epoch == lease_r2.fencing_epoch
    in_flight = store_r.get_effect(ek_r)
    assert in_flight is not None and in_flight.status == "started"
    assert in_flight.attempt_id == "att-2" and in_flight.fencing_epoch == lease_r2.fencing_epoch
    # Mark failed again, then run end-to-end via EffectInterpreter on att-3 / ep_r3 to prove _commit_step_success works!
    store_r.upsert_effect(
        EffectRecord(
            effect_key=ek_r,
            execution_id="exec-retry-ep",
            attempt_id="att-2",
            fencing_epoch=lease_r2.fencing_epoch,
            server_uri="workflow://local",
            tool_name="fetch",
            semantics="idempotent_with_key",
            status="failed",
            request_sha256=compute_request_sha256({"q": "x"}),
        )
    )
    lease_r3, ok_r3 = store_r.claim_recovery_lease(
        "exec-retry-ep",
        expected_fencing_epoch=lease_r2.fencing_epoch,
        recovery_attempt_id="att-3",
        worker_node_id="node-3",
    )
    assert ok_r3 and lease_r3 is not None
    store_r.mark_recovery_complete("exec-retry-ep", fencing_epoch=lease_r3.fencing_epoch)
    r3 = EffectInterpreter(
        execution_id="exec-retry-ep",
        attempt_id="att-3",
        fencing_epoch=lease_r3.fencing_epoch,
        store=store_r,
        blob_root=blobs_r,
        mode="recovery",
    )
    res_r3, rep_r3 = r3.run_step("fetch", {"q": "x"}, lambda: {"recovered": True}, key="retry-ep")
    assert res_r3 == {"recovered": True} and rep_r3 is False
    done_r3 = store_r.get_effect(ek_r)
    assert done_r3 is not None and done_r3.status == "completed"
    assert done_r3.attempt_id == "att-3" and done_r3.fencing_epoch == lease_r3.fencing_epoch

    # 3. Non-approval human_ask (kind='form' with custom schema) replays cleanly without approval events,
    #    and schema-invalid stored response_json is rejected fail-closed by validate_wait_response()!
    cat = _make_catalog(tmp_path / "form_cat")
    runs_root = tmp_path / "form_runs"
    store_f, ep_f = _make_store_and_exec(tmp_path / "form_store", exec_id="exec-form-1")
    form_schema = {
        "type": "object",
        "properties": {"ticker": {"type": "string"}, "limit": {"type": "integer"}},
        "required": ["ticker", "limit"],
        "additionalProperties": False,
    }

    def _form_wf(wf_ctx: WorkflowContext) -> dict[str, Any]:
        ans = wf_ctx.human_ask("Enter trade parameters", kind="form", schema=form_schema, wait_key="trade-form")
        return {"ticker": ans["ticker"], "limit": ans["limit"]}

    form_agent = AgentSpec(
        name="wf-form",
        backend="workflow",
        model="workflow:form_wf",
        prompt="fill form",
        settings={"workflow": "form_wf"},
    )
    interp_f1 = EffectInterpreter(
        execution_id="exec-form-1", attempt_id="att-1", fencing_epoch=ep_f, store=store_f, blob_root=tmp_path / "fb"
    )
    out_f1 = asyncio.run(
        run_agent(
            form_agent,
            catalog=cat,
            org="acme",
            domain="fin",
            env="dev",
            actor="tester",
            runs_root=runs_root,
            bundle_scheme=None,
            backend=WorkflowBackend(workflows={"form_wf": _form_wf}, effect_interpreter=interp_f1),
            execution_id="exec-form-1",
        )
    )
    assert out_f1.status == "paused"
    w_form = store_f.get_wait_by_key("exec-form-1", "workflow:trade-form")
    assert w_form is not None and w_form.kind == "form"
    store_f.resolve_wait(
        w_form.wait_id,
        status="answered",
        decision="answered",
        response_json=json.dumps({"ticker": "ACME", "limit": 25}),
        resolved_by_principal_id="user:dana",
        resolved_by_actor="dana",
    )
    interp_f2 = EffectInterpreter(
        execution_id="exec-form-1",
        attempt_id="att-2",
        fencing_epoch=ep_f,
        store=store_f,
        blob_root=tmp_path / "fb",
        mode="recovery",
        run_id="run-20260101T000000Z-feedbeef",
    )
    out_f2 = asyncio.run(
        run_agent(
            form_agent,
            catalog=cat,
            org="acme",
            domain="fin",
            env="dev",
            actor="tester",
            runs_root=runs_root,
            bundle_scheme=None,
            backend=WorkflowBackend(workflows={"form_wf": _form_wf}, effect_interpreter=interp_f2),
            execution_id="exec-form-1",
        )
    )
    assert out_f2.status == "completed" and out_f2.error is None
    assert json.loads((out_f2.folder / "output" / "response.json").read_text()) == {"ticker": "ACME", "limit": 25}
    evs_f2 = [e.type for e in read_events(out_f2.folder / "evidence")]
    assert "human_wait_resolved" in evs_f2
    assert "human_approval_granted" not in evs_f2 and "human_approval_denied" not in evs_f2

    # Schema-invalid stored response_json on replay fails closed via validate_wait_response()!
    with pytest.raises(RunPausedSignal) as sig_bad:
        interp_f2.human_ask("Enter trade parameters", kind="form", schema=form_schema, wait_key="bad-resp-form")
    store_f.resolve_wait(
        sig_bad.value.wait_id,
        status="answered",
        decision="answered",
        response_json=json.dumps({"ticker": "ACME", "limit": "not-an-int"}),
        resolved_by_principal_id="user:dana",
        resolved_by_actor="dana",
    )
    with pytest.raises(RunSettingError, match="limit"):
        interp_f2.human_ask("Enter trade parameters", kind="form", schema=form_schema, wait_key="bad-resp-form")

    # 4. WorkflowBackend.execute() rejects mismatched EffectInterpreter.execution_id != run.execution_id!
    out_mismatch = asyncio.run(
        run_agent(
            form_agent,
            catalog=cat,
            org="acme",
            domain="fin",
            env="dev",
            actor="tester",
            runs_root=runs_root,
            bundle_scheme=None,
            backend=WorkflowBackend(workflows={"form_wf": _form_wf}, effect_interpreter=interp_f2),
            execution_id="exec-DIFFERENT",
        )
    )
    assert out_mismatch.status == "failed" and isinstance(out_mismatch.error, RunSettingError)
    assert "does not match run execution_id" in str(out_mismatch.error)

    # 5. Deeply nested JSON (50,000 levels, under byte limits) raises RunSettingError, never uncaught RecursionError!
    deep_json_bytes = (b"[" * 50000) + b"1" + (b"]" * 50000)
    deep_sha = provevi.sha256_bytes(deep_json_bytes)
    ek_deep = compute_effect_key("exec-form-1", "deep-json-blob")
    fb_dir = tmp_path / "fb"
    fb_dir.mkdir(mode=0o700, exist_ok=True)
    os.chmod(fb_dir, 0o700)
    (fb_dir / f"{ek_deep}.{deep_sha}.json").write_bytes(deep_json_bytes)
    store_f.upsert_effect(
        EffectRecord(
            effect_key=ek_deep,
            execution_id="exec-form-1",
            attempt_id="att-1",
            fencing_epoch=ep_f,
            server_uri="workflow://local",
            tool_name="op",
            semantics="idempotent_with_key",
            status="completed",
            request_sha256=compute_request_sha256({}),
            response_sha256=deep_sha,
            response_uri=f"effect://{ek_deep}.{deep_sha}.json",
        )
    )
    with pytest.raises(RunSettingError, match="invalid JSON"):
        interp_f2.run_step("op", {}, lambda: {}, key="deep-json-blob")

    # 6. Post-commit journal flush failure still emits human_wait_opened + RunPausedSignal (leaving outbox pending)!
    class _BoomJournal:
        def append_batch(self, execution_id: str, records: Any) -> Any:
            raise OSError("archive journal unreachable")

    store_j, ep_j = _make_store_and_exec(tmp_path / "jfail_sub", exec_id="exec-jfail-1")
    interp_j = EffectInterpreter(
        execution_id="exec-jfail-1",
        attempt_id="att-1",
        fencing_epoch=ep_j,
        store=store_j,
        blob_root=tmp_path / "jfail_blobs",
        journal=_BoomJournal(),  # type: ignore[arg-type] - minimal failing journal stub
    )

    def _wf_jfail(wf_ctx: WorkflowContext) -> str:
        wf_ctx.human_ask("Approve under unreachable journal?", kind="approval", wait_key="jfail-w")
        return "unreachable"

    out_j = asyncio.run(
        run_agent(
            form_agent,
            catalog=cat,
            org="acme",
            domain="fin",
            env="dev",
            actor="tester",
            runs_root=runs_root,
            bundle_scheme=None,
            backend=WorkflowBackend(workflows={"form_wf": _wf_jfail}, effect_interpreter=interp_j),
            execution_id="exec-jfail-1",
        )
    )
    assert out_j.status == "paused" and out_j.error is None
    evs_j = [e.type for e in read_events(out_j.folder / "evidence")]
    assert "human_wait_opened" in evs_j and evs_j[-1] == "run_paused"
    w_j = store_j.get_wait_by_key("exec-jfail-1", "workflow:jfail-w")
    assert w_j is not None and w_j.status == "active"
    assert len(store_j.list_pending_outbox("exec-jfail-1")) >= 1

    # 7. Replay on existing wait_key enforces prompt_text, required_roles, and monotonic forbid_self_approval!
    store_w, ep_w = _make_store_and_exec(tmp_path / "wbind_sub", exec_id="exec-wbind-1")
    interp_loose_w = EffectInterpreter(
        execution_id="exec-wbind-1",
        attempt_id="att-1",
        fencing_epoch=ep_w,
        store=store_w,
        blob_root=tmp_path / "wbind_blobs",
        run_id="run-20260101T000000Z-11223344",
        requested_by_principal_id="user:alice",
        requested_by_actor="alice",
    )
    with pytest.raises(RunPausedSignal) as sig_wb:
        interp_loose_w.human_ask(
            "Approve deleting staging?",
            kind="approval",
            wait_key="wb-1",
            forbid_self_approval=False,
            required_roles=["dev"],
        )
    # Prompt mismatch, roles mismatch, and stricter forbid_self_approval on active wait all fail closed!
    with pytest.raises(RunSettingError, match="different prompt"):
        interp_loose_w.human_ask(
            "Approve deleting PROD?",
            kind="approval",
            wait_key="wb-1",
            forbid_self_approval=False,
            required_roles=["dev"],
        )
    with pytest.raises(RunSettingError, match="different required_roles"):
        interp_loose_w.human_ask(
            "Approve deleting staging?",
            kind="approval",
            wait_key="wb-1",
            forbid_self_approval=False,
            required_roles=["security"],
        )
    with pytest.raises(RunSettingError, match="violating forbid_self_approval=True"):
        interp_loose_w.human_ask(
            "Approve deleting staging?",
            kind="approval",
            wait_key="wb-1",
            forbid_self_approval=True,
            required_roles=["dev"],
        )
    # Self-approved wait cannot replay under forbid_self_approval=True!
    store_w.resolve_wait(
        sig_wb.value.wait_id,
        status="approved",
        decision="approved",
        response_json=json.dumps({"approved": True, "comment": "self", "conditions": []}),
        resolved_by_principal_id="user:alice",
        resolved_by_actor="alice",
    )
    with pytest.raises(ExecutionFencedError, match="was self-approved"):
        interp_loose_w.human_ask(
            "Approve deleting staging?",
            kind="approval",
            wait_key="wb-1",
            forbid_self_approval=True,
            required_roles=["dev"],
        )

    # 8. ContextVar use_effect_interpreter() takes precedence over WorkflowBackend(effect_interpreter=...)!
    store_cv, ep_cv = _make_store_and_exec(tmp_path / "cv_sub", exec_id="exec-cv-1")
    live_cv = EffectInterpreter(
        execution_id="exec-cv-1",
        attempt_id="att-1",
        fencing_epoch=ep_cv,
        store=store_cv,
        blob_root=tmp_path / "cv_blobs",
        mode="live",
    )
    hist_cv = EffectInterpreter(
        execution_id="exec-cv-1",
        attempt_id="att-2",
        fencing_epoch=ep_cv,
        store=store_cv,
        blob_root=tmp_path / "cv_blobs",
        mode="historical_replay",
    )
    cv_calls = [0]

    def _wf_cv(wf_ctx: WorkflowContext) -> dict[str, int]:
        return wf_ctx.step("s1", {"a": 1}, lambda: cv_calls.append(1) or {"n": 1}, key="cv-unrecorded")

    cv_agent = AgentSpec(
        name="wf-cv",
        backend="workflow",
        model="workflow:cv_wf",
        prompt="cv precedence",
        settings={"workflow": "cv_wf"},
        tools=["s1"],
    )
    with use_effect_interpreter(hist_cv):
        out_cv = asyncio.run(
            run_agent(
                cv_agent,
                catalog=cat,
                org="acme",
                domain="fin",
                env="dev",
                actor="tester",
                runs_root=runs_root,
                bundle_scheme=None,
                backend=WorkflowBackend(workflows={"cv_wf": _wf_cv}, effect_interpreter=live_cv),
                execution_id="exec-cv-1",
            )
        )
    assert out_cv.status == "failed" and isinstance(out_cv.error, RunSettingError)
    assert "historical_replay forbids" in str(out_cv.error) and cv_calls == [0]
