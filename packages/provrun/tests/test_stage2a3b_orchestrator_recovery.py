"""Tests for Stage 2 PR 2A-3b: Orchestrator park/resume, epoch-fenced teardown, and multi-run crash sealing."""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import sys
import uuid
from dataclasses import dataclass
from types import SimpleNamespace
from pathlib import Path
from typing import Any

import pytest
from provevi import EvidenceEvent, FileStore, SqliteStore, sha256_bytes, verify_run
from provevi.events import now as _ev_now
from provevi.sqlite import connect as _ev_connect
from provrun import (
    FENCING_EPOCH_ENV,
    EffectRecord,
    ExecutionFencedError,
    ExecutionHandle,
    ExecutionPlan,
    LocalDockerOrchestrator,
    LocalFileJournalBackend,
    LocalProcessOrchestrator,
    RunSettings,
    RuntimeConfig,
    SqliteExecutionStore,
    WaitRecord,
)
from provrun.cli import cmd_executions
from provrun.orchestrator import (
    _append_cancelled_event_idempotent,
    _handle_runner_parked_outcome,
    _parked_epoch_moved,
    _reconcile_execution_with_lease,
    _safe_get_lease,
    _seal_crashed_run_evidence,
    _utc_now,
)
from provrun.secrets import LocalEnvSecretsManager, SecretLease, SecretsManager


def _eid(prefix: str = "exec") -> str:
    return f"{prefix}-20261229T000000Z-{uuid.uuid4().hex[:8]}"


def _seed(
    store: SqliteExecutionStore,
    *,
    eid: str | None = None,
    status: str = "running",
    orchestrator_name: str = "local_process",
    topology: str = "subprocess",
    external_ref: str | None = None,
    event_log_path: str | None = None,
    run_ids: tuple[str, ...] = (),
    metadata: dict[str, Any] | None = None,
    started_at: str | None = "2026-01-01T00:00:00.000000Z",
) -> str:
    exec_id = eid or _eid()
    store.upsert(
        ExecutionHandle(
            execution_id=exec_id,
            kind="single_run",
            orchestrator_name=orchestrator_name,
            topology=topology,
            status=status,
            run_ids=run_ids,
            external_ref=external_ref,
            requested_by="tester",
            event_log_path=event_log_path,
            started_at=started_at,
            metadata=metadata or {},
        )
    )
    return exec_id


def _make_wait(eid: str, *, wait_id: str = "w-1", fencing_epoch: int = 1) -> WaitRecord:
    return WaitRecord(
        wait_id=wait_id,
        execution_id=eid,
        attempt_id="att-1",
        fencing_epoch=fencing_epoch,
        run_id="run-20261229T000000Z-aaaa1111",
        step_seq=1,
        kind="approval",
        prompt_text="Approve?",
        response_schema_json='{"type": "object"}',
        requested_by_principal_id="u:alice",
        requested_by_actor="alice",
        created_at=_utc_now(),
    )


def _make_effect(
    eid: str,
    *,
    key: str,
    semantics: str = "idempotent_with_key",
    status: str = "started",
    fencing_epoch: int = 1,
) -> EffectRecord:
    return EffectRecord(
        effect_key=key,
        execution_id=eid,
        attempt_id="att-1",
        fencing_epoch=fencing_epoch,
        server_uri="mcp://acme/s/dev/tool",
        tool_name="write_row",
        semantics=semantics,
        status=status,
        request_sha256="a" * 64,
        updated_at=_utc_now(),
    )


def _make_plan(
    eid: str,
    *,
    topology: str = "in_process",
    payload: dict[str, Any] | None = None,
    credential_refs: tuple[str, ...] = (),
    image: str | None = None,
) -> ExecutionPlan:
    return ExecutionPlan(
        execution_id=eid,
        kind="single_run",
        run_settings=RunSettings(org="acme", domain="fin", env="dev", actor="tester"),
        runtime_config=RuntimeConfig(
            topology=topology,
            credential_refs=credential_refs,
            image=image,
        ),
        payload=payload or {},
        requested_by="tester",
    )


class _TrackingSecretsManager(SecretsManager):
    """Test SecretsManager tracking resolved and revoked leases."""

    def __init__(self) -> None:
        self.revoked: list[str] = []

    def supports(self, ref: str) -> bool:
        return True

    def resolve(self, ref: str, *, ttl_seconds: int = 3600) -> SecretLease:
        return SecretLease(ref=ref, scheme="env", env_vars={"TRACKED_SECRET": "val"}, expires_at="2099-01-01T00:00:00Z")

    def revoke(self, lease: SecretLease) -> None:
        self.revoked.append(lease.ref)


class _LegacyStoreNoLeases(SqliteExecutionStore):
    """Legacy ExecutionStore proxy raising NotImplementedError on get_lease()."""

    def get_lease(self, execution_id: str) -> Any:  # type: ignore[override] - intentional legacy test proxy
        raise NotImplementedError("legacy store")


@dataclass
class _StubOutcome:
    status: str
    run_id: str = "run-20261229T000000Z-bbbb2222"
    pause_reason: str | None = None
    error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {"status": self.status, "run_id": self.run_id}


def _open_unsealed_run(
    runs_root: Path,
    ev_store: SqliteStore | None,
    run_id: str,
    *,
    execution_id: str,
    extra_events: list[tuple[str, dict[str, Any]]] | None = None,
    seal_status: str | None = None,
    payloads: list[bytes] | None = None,
) -> Path:
    """Create an open (or optionally ended/sealed) provevi run folder and optional SQLite rows."""
    ev_dir = runs_root / run_id / "evidence"
    ev_dir.mkdir(parents=True, exist_ok=True)
    writer = (ev_store if ev_store is not None else FileStore(runs_root)).open_run(run_id, ev_dir)
    run_uri = f"run://acme/fin/dev/agent/exp/{run_id}"
    payload_shas = [writer.put_payload(raw) for raw in (payloads or [])]
    specs: list[tuple[str, dict[str, Any]]] = [
        (
            "run_created",
            {
                "org": "acme",
                "domain": "fin",
                "env": "dev",
                "agent": "agent",
                "execution_id": execution_id,
                "attempt_index": 1,
                "trace_id": "t" * 32,
                "span_id": "s" * 16,
            },
        ),
        *(extra_events or []),
    ]
    if seal_status is not None:
        end_type = (
            "run_completed"
            if seal_status == "completed"
            else ("run_paused" if seal_status == "paused" else "run_failed")
        )
        specs.append((end_type, {}))
    prev: str | None = None
    count = 0
    for seq, (ev_type, data) in enumerate(specs):
        ev = EvidenceEvent(
            run_id=run_id,
            seq=seq,
            time=_ev_now(),
            type=ev_type,
            component="RunContext",
            actor="tester",
            refs=(run_uri,),
            data=data,
            payload=None,
            confidence="observed",
            prev=prev,
        )
        line = ev.line()
        writer.append(line)
        prev = sha256_bytes(line.encode("utf-8"))
        count += 1
    if seal_status is not None:
        writer.seal(
            {
                "run_id": run_id,
                "events": count,
                "last": prev,
                "payloads": sorted(payload_shas),
                "complete": True,
                "problems": [],
            }
        )
    writer.close()
    conn = getattr(writer, "_conn", None)
    if conn is not None:
        conn.close()
    return ev_dir


def test_local_process_orchestrator_park_resume_fencing_and_teardown(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify LocalProcessOrchestrator lease acquisition, park/resume, epoch-fenced teardown, and legacy fallback."""
    store = SqliteExecutionStore(tmp_path / "executions.db")
    journal = LocalFileJournalBackend(tmp_path / "journal")
    secrets = _TrackingSecretsManager()
    orch = LocalProcessOrchestrator(
        store=store,
        work_dir=tmp_path / "work",
        journal=journal,
        secrets_manager=secrets,
        control_plane_url="http://127.0.0.1:9999",
        worker_node_id="node-a",
    )

    # 1. Helper checks: _safe_get_lease, _parked_epoch_moved, _append_cancelled_event_idempotent (no path & dedup).
    legacy_store = _LegacyStoreNoLeases(tmp_path / "legacy.db")
    assert _safe_get_lease(legacy_store, "exec-any") == (None, False)
    assert _parked_epoch_moved(legacy_store, "exec-any", 1) is False
    assert _parked_epoch_moved(store, "exec-any", None) is False
    _append_cancelled_event_idempotent(store, None, "exec-any")

    # 2. in_process submit() acquires lease epoch 1, handles parked outcome, streams/waits cleanly, parks & resumes!
    eid_p = _eid("exec-inproc-park")

    async def _run_park_flow() -> None:
        h = await orch.submit(
            _make_plan(eid_p, topology="in_process", credential_refs=("env:MY_SECRET",)),
            callable_fn=lambda: asyncio.sleep(0, result=_StubOutcome(status="paused", pause_reason="checkpoint")),
        )
        assert h.status == "running"
        tok_ep1 = store.mint_worker_token(eid_p)
        assert store.authenticate_worker_token(eid_p, tok_ep1) == "ok"
        lease1 = store.get_lease(eid_p)
        assert lease1 is not None and lease1.fencing_epoch == 1 and lease1.worker_node_id == "node-a"
        outcome = await orch.wait(eid_p)
        assert outcome.handle.status == "paused"
        assert isinstance(outcome.result, _StubOutcome) and outcome.result.status == "paused"
        evs = [ev async for ev in orch.stream_events(eid_p)]
        assert any(ev.get("type") == "paused" and ev.get("reason") == "checkpoint" for ev in evs)
        # Journal outbox was flushed!
        assert store.list_pending_outbox(eid_p) == []
        j_recs = journal.read_since(eid_p, fencing_epoch=1)
        assert any(r.event_type == "execution_paused" for r in j_recs)

        # Resume rotates shim token, bumps attempt_index & fencing_epoch, clears cached result, .result.json,
        # and finished epoch-1 task/waiter so a subsequent wait() does not return queued immediately!
        done_waiter: asyncio.Task[Any] = asyncio.create_task(asyncio.sleep(0))
        await done_waiter
        orch._proc_waiters[eid_p] = done_waiter
        (orch.work_dir / f"{eid_p}.result.json").write_text('{"stale": true}', encoding="utf-8")
        resumed = await orch.resume(eid_p)
        assert resumed.status == "queued"
        assert not (orch.work_dir / f"{eid_p}.result.json").exists()
        assert eid_p not in orch._results
        assert eid_p not in orch._tasks and eid_p not in orch._proc_waiters
        lease2 = store.get_lease(eid_p)
        assert lease2 is not None and lease2.fencing_epoch == 2 and lease2.attempt_index == 2
        assert store.authenticate_worker_token(eid_p, tok_ep1) == "unauthorized"
        with contextlib.closing(store._connect(readonly=True)) as _c:
            rotated_hash = _c.execute(
                "SELECT shim_token_sha256 FROM provrun_executions WHERE execution_id = ?", (eid_p,)
            ).fetchone()[0]
        assert isinstance(rotated_hash, str) and len(rotated_hash) == 64
        assert store.list_pending_outbox(eid_p) == []
        assert any(
            r.event_type == "execution_resumed" and r.fencing_epoch == 2
            for r in journal.read_since(eid_p, fencing_epoch=2)
        )
        evs_after = store.read_events(resumed.event_log_path)
        assert any(ev.get("type") == "execution_resumed" and ev.get("fencing_epoch") == 2 for ev in evs_after)
        # Subsequent wait() polls past queued until epoch-2 completes instead of returning queued immediately!
        store.claim_next_queued(orchestrator_name=orch.name, max_concurrent=10)

        async def _complete_ep2() -> None:
            await asyncio.sleep(0.05)
            store.transition_status(eid_p, "completed", finished_at=_utc_now(), fencing_epoch=2)

        bg = asyncio.create_task(_complete_ep2())
        out_after_resume = await asyncio.wait_for(orch.wait(eid_p), timeout=3.0)
        await bg
        assert out_after_resume.handle.status == "completed"

        # Unleased park_execution() (parked_epoch=None) + resume() -> _stop_parked_runtime(parked_epoch=None)
        # MUST abort and preserve epoch-2 task and leases!
        eid_unleased_p = _seed(store, status="running", topology="in_process")
        h_ul, l_ul, _ = store.park_execution(eid_unleased_p, reason="unleased pause")
        assert l_ul is None
        await orch.resume(eid_unleased_p)
        ul_ev = asyncio.Event()

        async def _ul_ep2_task() -> None:
            ul_ev.set()
            await asyncio.sleep(60)

        t_ul = asyncio.create_task(_ul_ep2_task())
        await ul_ev.wait()
        orch._tasks[eid_unleased_p] = t_ul
        orch._leases[eid_unleased_p] = [
            SecretLease(ref="env:UL_EP2", scheme="env", env_vars={"K": "V"}, expires_at="2099-01-01T00:00:00Z")
        ]
        await orch._stop_parked_runtime(eid_unleased_p, h_ul, parked_epoch=None)
        assert not t_ul.done() and "env:UL_EP2" not in secrets.revoked
        t_ul.cancel()
        with pytest.raises(asyncio.CancelledError):
            await t_ul

        # Stale-epoch fencing on LocalProcessOrchestrator.submit(topology="in_process") across completed/parked/
        # failed/cancelled paths leaves newer epoch-2 status, event log, _results, and SecretLeases untouched!
        for mode in ("completed", "paused", "failed", "cancelled"):
            eid_sf = _eid(f"exec-sf-{mode}")
            gate_sf = asyncio.Event()
            ready_sf = asyncio.Event()

            async def _sf_body(m: str = mode, g: asyncio.Event = gate_sf, r: asyncio.Event = ready_sf) -> Any:
                r.set()
                await g.wait()
                if m == "failed":
                    raise RuntimeError("stale boom")
                if m == "cancelled":
                    raise asyncio.CancelledError()
                return _StubOutcome(status=m)

            await orch.submit(
                _make_plan(eid_sf, topology="in_process", credential_refs=(f"env:SF1_{mode}",)),
                callable_fn=_sf_body,
            )
            await ready_sf.wait()
            # Advance lease to clean epoch 2 and install epoch-2 sentinel result and lease!
            store.claim_recovery_lease(eid_sf, expected_fencing_epoch=1, recovery_attempt_id="r", worker_node_id="n2")
            store.mark_recovery_complete(eid_sf, fencing_epoch=2)
            ep2_sentinel_res = {"epoch": 2}
            ep2_sec = SecretLease(
                ref=f"env:SF2_{mode}", scheme="env", env_vars={"K": "V"}, expires_at="2099-01-01T00:00:00Z"
            )
            orch._results[eid_sf] = ep2_sentinel_res
            orch._leases[eid_sf] = [ep2_sec]
            ev_count_before = len(store.read_events(store.get(eid_sf).event_log_path))  # type: ignore[union-attr] - seeded
            gate_sf.set()
            with (
                pytest.raises((RuntimeError, asyncio.CancelledError))
                if mode in ("failed", "cancelled")
                else contextlib.nullcontext()
            ):
                await orch._tasks[eid_sf]
            h_sf = store.get(eid_sf)
            assert h_sf is not None and h_sf.status == "running"
            assert orch._results.get(eid_sf) is ep2_sentinel_res
            assert orch._leases.get(eid_sf) == [ep2_sec]
            assert f"env:SF2_{mode}" not in secrets.revoked
            assert len(store.read_events(h_sf.event_log_path)) == ev_count_before

    asyncio.run(_run_park_flow())

    # 3. _handle_runner_parked_outcome ExecutionFencedError paths: cancelled vs failed (and cancel_requested race).
    eid_f_canc = _seed(store, status="running", event_log_path=str(tmp_path / "f_canc.ndjson"))
    store.acquire_lease(eid_f_canc, attempt_id="att-1", worker_node_id="n1")
    store.mark_cancel_requested(eid_f_canc)
    out_fc = _handle_runner_parked_outcome(
        store=store,
        journal=journal,
        execution_id=eid_f_canc,
        outcome_status="paused",
        run_ids=(),
        result_json=None,
        event_log=tmp_path / "f_canc.ndjson",
        fallback_handle=store.get(eid_f_canc),  # type: ignore[arg-type] - seeded above
        fencing_epoch=1,
    )
    assert out_fc.status == "cancelled"
    assert store.list_pending_outbox(eid_f_canc) == []
    # Calling _append_cancelled_event_idempotent a second time does not duplicate.
    _append_cancelled_event_idempotent(store, tmp_path / "f_canc.ndjson", eid_f_canc)
    canc_evs = [e for e in store.read_events(tmp_path / "f_canc.ndjson") if e.get("type") == "execution_cancelled"]
    assert len(canc_evs) == 1

    # Active wait without waiting_human target fails park_execution -> _handle_runner_parked_outcome transitions failed!
    eid_f_fail = _seed(store, status="running", event_log_path=str(tmp_path / "f_fail.ndjson"))
    store.acquire_lease(eid_f_fail, attempt_id="att-1", worker_node_id="n1")
    out_ff = _handle_runner_parked_outcome(
        store=store,
        journal=journal,
        execution_id=eid_f_fail,
        outcome_status="waiting_human",  # no active wait -> park_execution raises ExecutionFencedError!
        run_ids=("run-20261229T000000Z-cccc3333",),
        result_json={"x": 1},
        event_log=tmp_path / "f_fail.ndjson",
        fallback_handle=store.get(eid_f_fail),  # type: ignore[arg-type] - seeded above
        fencing_epoch=1,
    )
    assert out_ff.status == "failed" and "ExecutionFencedError" in (out_ff.error or "")
    assert any(e.get("type") == "execution_failed" for e in store.read_events(tmp_path / "f_fail.ndjson"))

    # Race where cancel_requested is set after park_execution raises ExecutionFencedError -> becomes cancelled.
    eid_f_race = _seed(store, status="running", event_log_path=str(tmp_path / "f_race.ndjson"))
    store.acquire_lease(eid_f_race, attempt_id="att-1", worker_node_id="n1")
    real_trans = store.transition_status

    def _set_cancel_on_fail(target_eid: str, target_st: str, **kw: Any):
        if target_eid == eid_f_race and target_st == "failed":
            store.mark_cancel_requested(eid_f_race)
        return real_trans(target_eid, target_st, **kw)

    monkeypatch.setattr(store, "transition_status", _set_cancel_on_fail)
    out_fr = _handle_runner_parked_outcome(
        store=store,
        journal=journal,
        execution_id=eid_f_race,
        outcome_status="waiting_human",
        run_ids=(),
        result_json=None,
        event_log=tmp_path / "f_race.ndjson",
        fallback_handle=store.get(eid_f_race),  # type: ignore[arg-type] - seeded above
        fencing_epoch=1,
    )
    monkeypatch.setattr(store, "transition_status", real_trans)
    assert out_fr.status == "cancelled"
    assert any(e.get("type") == "execution_cancelled" for e in store.read_events(tmp_path / "f_race.ndjson"))

    # Race where fencing_epoch=None on lease-supporting store fails park_execution after a lease is acquired ->
    # require_no_lease=True prevents overwriting the newly leased row to failed!
    eid_f_nl = _seed(store, status="running", event_log_path=str(tmp_path / "f_nl.ndjson"))
    real_park_ex = store.park_execution

    def _acquire_and_fence_park(target_eid: str, **kw: Any):
        if target_eid == eid_f_nl:
            store.acquire_lease(eid_f_nl, attempt_id="att-1", worker_node_id="n1")
            raise ExecutionFencedError("concurrent lease acquired")
        return real_park_ex(target_eid, **kw)

    monkeypatch.setattr(store, "park_execution", _acquire_and_fence_park)
    out_fnl = _handle_runner_parked_outcome(
        store=store,
        journal=journal,
        execution_id=eid_f_nl,
        outcome_status="paused",
        run_ids=(),
        result_json=None,
        event_log=tmp_path / "f_nl.ndjson",
        fallback_handle=store.get(eid_f_nl),  # type: ignore[arg-type] - seeded above
        fencing_epoch=None,
    )
    monkeypatch.setattr(store, "park_execution", real_park_ex)
    assert out_fnl.status == "running" and store.get(eid_f_nl).status == "running"  # type: ignore[union-attr] - fenced

    # Foreign run_id rejected by park_execution() MUST NOT be attached onto the failing execution by fallback!
    foreign_rid = "run-20261229T000000Z-forn0001"
    _seed(store, status="running", run_ids=(foreign_rid,))
    eid_f_forn = _seed(store, status="running", event_log_path=str(tmp_path / "f_forn.ndjson"))
    store.acquire_lease(eid_f_forn, attempt_id="att-1", worker_node_id="n1")
    out_fforn = _handle_runner_parked_outcome(
        store=store,
        journal=journal,
        execution_id=eid_f_forn,
        outcome_status="paused",
        run_ids=(foreign_rid,),
        result_json=None,
        event_log=tmp_path / "f_forn.ndjson",
        fallback_handle=store.get(eid_f_forn),  # type: ignore[arg-type] - seeded above
        fencing_epoch=1,
    )
    assert out_fforn.status == "failed" and out_fforn.run_ids == ()
    assert store.get(eid_f_forn).run_ids == ()  # type: ignore[union-attr] - foreign run_id not attached

    # 4. in_process submit() cancel & exception paths + park() happy path, cancel_requested path, & Fix #1 epoch fence!
    async def _run_park_and_fence() -> None:
        # (a) in_process CancelledError + Exception + completed paths
        eid_err = _eid("exec-inproc-err")

        async def _boom() -> None:
            raise RuntimeError("kaboom")

        await orch.submit(_make_plan(eid_err), callable_fn=_boom)
        out_err = await orch.wait(eid_err)
        assert out_err.handle.status == "failed" and "kaboom" in (out_err.handle.error or "")

        eid_c = _eid("exec-inproc-cancel")
        started_ev = asyncio.Event()

        async def _hang() -> None:
            started_ev.set()
            await asyncio.sleep(60)

        await orch.submit(_make_plan(eid_c), callable_fn=_hang)
        await started_ev.wait()
        c_h = await orch.cancel(eid_c)
        assert c_h.status == "cancelled"

        eid_ok = _eid("exec-inproc-ok")
        await orch.submit(_make_plan(eid_ok), callable_fn=lambda: asyncio.sleep(0, result={"ok": True}))
        out_ok = await orch.wait(eid_ok)
        assert out_ok.handle.status == "completed" and out_ok.result == {"ok": True}

        # (b) park() on a live in-process task with active wait -> stops task, flushes outbox, emits waiting_human once!
        eid_live_park = _eid("exec-live-park")
        park_started = asyncio.Event()

        async def _wait_forever() -> None:
            park_started.set()
            await asyncio.sleep(60)

        await orch.submit(_make_plan(eid_live_park, credential_refs=("env:P_SECRET",)), callable_fn=_wait_forever)
        await park_started.wait()
        t_live_park = orch._tasks[eid_live_park]
        store.open_wait(_make_wait(eid_live_park, wait_id="w-live-1"))
        parked_h = await orch.park(eid_live_park, reason="awaiting approval", wait_id="w-live-1")
        assert parked_h.status == "waiting_human"
        assert t_live_park.done() and eid_live_park not in orch._tasks
        assert "env:P_SECRET" in secrets.revoked
        assert store.list_pending_outbox(eid_live_park) == []
        assert any(r.event_type == "execution_parked" for r in journal.read_since(eid_live_park, fencing_epoch=1))
        # Repeat park() is idempotent and does not duplicate park_key event.
        parked_again = await orch.park(eid_live_park, reason="awaiting approval", wait_id="w-live-1")
        assert parked_again.status == "waiting_human"
        wh_evs = [e for e in store.read_events(parked_h.event_log_path) if e.get("type") == "waiting_human"]
        assert len(wh_evs) == 1

        # (b2) Live-subprocess park() awaits and clears _proc_waiters[eid] so resume() -> wait() waits for epoch 2!
        eid_sub_park = _eid("exec-sub-park")
        sub_proc = await asyncio.create_subprocess_exec(
            sys.executable,
            "-c",
            "import time; time.sleep(30)",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            start_new_session=True,
        )
        _seed(
            store,
            eid=eid_sub_park,
            status="running",
            topology="subprocess",
            external_ref=f"pid:{sub_proc.pid}",
            event_log_path=str(tmp_path / f"{eid_sub_park}.ndjson"),
        )
        store.acquire_lease(eid_sub_park, attempt_id="att-1", worker_node_id="node-a")
        orch._procs[eid_sub_park] = sub_proc
        sub_waiter = asyncio.create_task(orch._watch_subprocess(eid_sub_park, sub_proc, attempt_epoch=1))
        orch._proc_waiters[eid_sub_park] = sub_waiter
        await asyncio.sleep(0.05)
        sub_parked = await orch.park(eid_sub_park, reason="subprocess pause")
        assert sub_parked.status == "paused"
        assert sub_waiter.done()
        assert eid_sub_park not in orch._procs and eid_sub_park not in orch._proc_waiters
        await orch.resume(eid_sub_park)

        async def _finish_sub_ep2() -> None:
            await asyncio.sleep(0.05)
            store.transition_status(eid_sub_park, "completed", finished_at=_utc_now(), fencing_epoch=2)

        bg_sub = asyncio.create_task(_finish_sub_ep2())
        sub_wait_out = await asyncio.wait_for(orch.wait(eid_sub_park), timeout=3.0)
        await bg_sub
        assert sub_wait_out.handle.status == "completed"

        # (c) park() when cancel_requested is set -> raises ExecutionFencedError, flushes outbox, cancels & stops task!
        eid_park_canc = _eid("exec-park-canc")
        pc_started = asyncio.Event()

        async def _pc_wait() -> None:
            pc_started.set()
            await asyncio.sleep(60)

        await orch.submit(_make_plan(eid_park_canc), callable_fn=_pc_wait)
        await pc_started.wait()
        t_park_canc = orch._tasks[eid_park_canc]
        store.mark_cancel_requested(eid_park_canc)
        with pytest.raises(ExecutionFencedError, match="cancel"):
            await orch.park(eid_park_canc, reason="too late")
        pc_h = store.get(eid_park_canc)
        assert pc_h is not None and pc_h.status == "cancelled"
        assert t_park_canc.done() and eid_park_canc not in orch._tasks
        assert store.list_pending_outbox(eid_park_canc) == []
        assert any(r.event_type == "execution_cancelled" for r in journal.read_since(eid_park_canc, fencing_epoch=1))
        assert len([e for e in store.read_events(pc_h.event_log_path) if e.get("type") == "execution_cancelled"]) == 1

        # (c2) Non-cancel ExecutionFencedError in park() (e.g. missing wait_id) re-raises WITHOUT stopping live task
        #      or revoking its SecretLeases!
        eid_park_nc = _eid("exec-park-nc")
        pnc_started = asyncio.Event()

        async def _pnc_wait() -> None:
            pnc_started.set()
            await asyncio.sleep(60)

        await orch.submit(_make_plan(eid_park_nc, credential_refs=("env:P_NC_LIVE",)), callable_fn=_pnc_wait)
        await pnc_started.wait()
        t_pnc = orch._tasks[eid_park_nc]
        with pytest.raises(ExecutionFencedError):
            await orch.park(eid_park_nc, reason="missing wait", wait_id="nonexistent-wait")
        assert not t_pnc.done() and "env:P_NC_LIVE" not in secrets.revoked
        assert store.get(eid_park_nc).status == "running"  # type: ignore[union-attr] - still running
        await orch.cancel(eid_park_nc)

        # (c3) resume() clears stale _procs[eid] left behind by external store.park_execution() so reconcile() recovers!
        eid_res_proc = _seed(store, status="running", external_ref="pid:999991", topology="subprocess")
        store.acquire_lease(eid_res_proc, attempt_id="att-1", worker_node_id="node-a")
        orch._procs[eid_res_proc] = object()  # type: ignore[assignment] - stale epoch-1 proc sentinel
        store.park_execution(eid_res_proc, reason="external park")
        await orch.resume(eid_res_proc)
        assert eid_res_proc not in orch._procs
        store.transition_status(eid_res_proc, "running", external_ref="pid:999992", fencing_epoch=2)
        rec_res_proc = await orch.reconcile(predicate=lambda h: h.execution_id == eid_res_proc)
        assert [h.execution_id for h in rec_res_proc] == [eid_res_proc] and rec_res_proc[0].status == "failed"

        # (d) MONOLITH FIX #1: _stop_parked_runtime(parked_epoch=1) MUST abort when lease has moved to epoch 2!
        eid_ep_fence = _eid("exec-ep-fence")
        ep2_started = asyncio.Event()

        async def _ep2_task() -> None:
            ep2_started.set()
            await asyncio.sleep(60)

        h_f1 = ExecutionHandle(
            execution_id=eid_ep_fence,
            kind="single_run",
            orchestrator_name=orch.name,
            topology="in_process",
            status="running",
            requested_by="tester",
            event_log_path=str(tmp_path / "ep_fence.ndjson"),
        )
        store.upsert(h_f1)
        store.acquire_lease(eid_ep_fence, attempt_id="att-1", worker_node_id="n1")
        store.park_execution(eid_ep_fence, reason="pause")
        await orch.resume(eid_ep_fence)  # lease is now fencing_epoch=2!
        ep2_t = asyncio.create_task(_ep2_task())
        await ep2_started.wait()
        orch._tasks[eid_ep_fence] = ep2_t
        ep2_lease = SecretLease(
            ref="env:EP2_ONLY", scheme="env", env_vars={"K": "V"}, expires_at="2099-01-01T00:00:00Z"
        )
        orch._leases[eid_ep_fence] = [ep2_lease]
        # Stale epoch-1 teardown must NOT cancel ep2_t and must NOT revoke ep2_lease!
        await orch._stop_parked_runtime(eid_ep_fence, h_f1, parked_epoch=1)
        assert not ep2_t.done()
        assert "env:EP2_ONLY" not in secrets.revoked
        assert orch._leases.get(eid_ep_fence) == [ep2_lease]
        # Also verify mid-teardown epoch advance (after task.cancel() yields, before proc/lease teardown)!
        eid_ep_mid = _eid("exec-ep-mid")
        h_mid = ExecutionHandle(
            execution_id=eid_ep_mid,
            kind="single_run",
            orchestrator_name=orch.name,
            topology="in_process",
            status="running",
            requested_by="tester",
            event_log_path=str(tmp_path / "ep_mid.ndjson"),
        )
        store.upsert(h_mid)
        store.acquire_lease(eid_ep_mid, attempt_id="att-1", worker_node_id="n1")
        store.park_execution(eid_ep_mid, reason="pause")
        mid_started = asyncio.Event()

        async def _mid_task() -> None:
            mid_started.set()
            try:
                await asyncio.sleep(60)
            except asyncio.CancelledError:
                store.prepare_resume(eid_ep_mid, worker_node_id="n2")
                raise

        t_mid = asyncio.create_task(_mid_task())
        await mid_started.wait()
        orch._tasks[eid_ep_mid] = t_mid
        mid_sec = SecretLease(ref="env:MID_EP2", scheme="env", env_vars={"K": "V"}, expires_at="2099-01-01T00:00:00Z")
        orch._leases[eid_ep_mid] = [mid_sec]
        await orch._stop_parked_runtime(eid_ep_mid, h_mid, parked_epoch=1)
        assert "env:MID_EP2" not in secrets.revoked
        ep2_t.cancel()
        with pytest.raises(asyncio.CancelledError):
            await ep2_t

        # (e) _stop_parked_runtime stops live child proc AND cross-process PID when epoch still matches!
        eid_sub_stop = _eid("exec-sub-stop")
        sub_proc = await asyncio.create_subprocess_exec(
            sys.executable, "-c", "import time; time.sleep(30)", start_new_session=True
        )
        h_sub = ExecutionHandle(
            execution_id=eid_sub_stop,
            kind="single_run",
            orchestrator_name=orch.name,
            topology="subprocess",
            status="running",
            external_ref=f"pid:{sub_proc.pid}",
            requested_by="tester",
        )
        store.upsert(h_sub)
        store.acquire_lease(eid_sub_stop, attempt_id="att-1", worker_node_id="n1")
        orch._procs[eid_sub_stop] = sub_proc
        await orch._stop_parked_runtime(eid_sub_stop, h_sub, parked_epoch=1)
        assert sub_proc.returncode is not None and eid_sub_stop not in orch._procs

        eid_xpid = _eid("exec-xpid-stop")
        x_proc = await asyncio.create_subprocess_exec(
            sys.executable, "-c", "import time; time.sleep(30)", start_new_session=True
        )
        h_xpid = ExecutionHandle(
            execution_id=eid_xpid,
            kind="single_run",
            orchestrator_name=orch.name,
            topology="subprocess",
            status="running",
            external_ref=f"pid:{x_proc.pid}",
            requested_by="tester",
        )
        store.upsert(h_xpid)
        store.acquire_lease(eid_xpid, attempt_id="att-1", worker_node_id="n1")
        # Force os.killpg -> PermissionError to exercise the os.kill(target_pid, SIGTERM) fallback!
        real_killpg = os.killpg

        def _deny_killpg(pgid: int, sig: int) -> None:
            if pgid == x_proc.pid:
                raise PermissionError("simulated pgid denied")
            real_killpg(pgid, sig)

        monkeypatch.setattr(os, "killpg", _deny_killpg)
        try:
            await orch._stop_parked_runtime(eid_xpid, h_xpid, parked_epoch=1)
        finally:
            monkeypatch.setattr(os, "killpg", real_killpg)
        await asyncio.wait_for(x_proc.wait(), timeout=5.0)
        assert x_proc.returncode is not None

        # (f) Cross-process wait() exits immediately when handle is parked!
        eid_xwait = _seed(store, status="running", external_ref="pid:999991")
        store.acquire_lease(eid_xwait, attempt_id="att-1", worker_node_id="n1")
        store.park_execution(eid_xwait, reason="remote pause")
        x_out = await orch.wait(eid_xwait)
        assert x_out.handle.status == "paused"

    asyncio.run(_run_park_and_fence())

    # 5. launch_claimed(): reuses existing resumed lease, attaches credential_refs, exports PROVRUN_FENCING_EPOCH,
    #    and cleans up token file on Popen error.
    eid_lc = _seed(store, status="queued")
    store.acquire_lease(eid_lc, attempt_id="att-1", worker_node_id="node-a")
    h_lc = store.get(eid_lc)
    assert h_lc is not None
    env_dump = tmp_path / "lc_env.json"
    proc_lc, upd_lc, tr_lc = orch.launch_claimed(
        h_lc,
        cmd=[
            sys.executable,
            "-c",
            f"import json, os, pathlib; pathlib.Path({str(env_dump)!r}).write_text(json.dumps(dict(os.environ)))",
        ],
        runtime_config=RuntimeConfig(topology="subprocess", credential_refs=("env:LC_OK",)),
        log_path=tmp_path / "lc.log",
        event_log_path=tmp_path / "lc.jsonl",
    )
    proc_lc.wait(timeout=10)
    assert tr_lc is True and upd_lc is not None and upd_lc.metadata.get("fencing_epoch") == 1
    assert upd_lc.metadata.get("leases")
    lc_env = json.loads(env_dump.read_text(encoding="utf-8"))
    assert lc_env.get(FENCING_EPOCH_ENV) == "1"

    eid_lc_err = _seed(store, status="queued")
    h_lc_err = store.get(eid_lc_err)
    assert h_lc_err is not None
    with pytest.raises(OSError):
        orch.launch_claimed(
            h_lc_err,
            cmd=["/nonexistent-binary-provrun-stage2a3b"],
            runtime_config=RuntimeConfig(topology="subprocess", credential_refs=("env:LC_ERR",)),
            log_path=tmp_path / "lc_err.log",
            event_log_path=tmp_path / "lc_err.jsonl",
        )
    assert not (orch.work_dir / ".control_tokens" / f"{eid_lc_err}.control.token").exists()
    assert "env:LC_ERR" in secrets.revoked

    # launch_claimed() wrote_token_file == False guard: when _prepare_control_plane_env() fails before writing
    # PROVRUN_CONTROL_TOKEN_FILE, a pre-existing _control_token_files[eid] and token file on disk stay intact!
    eid_lc_pre = _seed(store, status="queued")
    h_lc_pre = store.get(eid_lc_pre)
    assert h_lc_pre is not None
    pre_tok_path = orch.work_dir / ".control_tokens" / f"{eid_lc_pre}.control.token"
    pre_tok_path.parent.mkdir(parents=True, exist_ok=True)
    pre_tok_path.write_text("live-epoch-token", encoding="utf-8")
    orch._control_token_files[eid_lc_pre] = pre_tok_path
    real_prep_ctrl = orch._prepare_control_plane_env

    def _fail_prep_ctrl(target_eid: str, **kw: Any) -> dict[str, str]:
        if target_eid == eid_lc_pre:
            raise ExecutionFencedError("fenced before token write")
        return real_prep_ctrl(target_eid, **kw)

    monkeypatch.setattr(orch, "_prepare_control_plane_env", _fail_prep_ctrl)
    with pytest.raises(ExecutionFencedError, match="fenced before token write"):
        orch.launch_claimed(
            h_lc_pre,
            cmd=[sys.executable, "-c", "pass"],
            runtime_config=RuntimeConfig(topology="subprocess", credential_refs=("env:LC_PRE_TOK",)),
            log_path=tmp_path / "lc_pre.log",
            event_log_path=tmp_path / "lc_pre.jsonl",
        )
    monkeypatch.setattr(orch, "_prepare_control_plane_env", real_prep_ctrl)
    assert "env:LC_PRE_TOK" in secrets.revoked
    assert orch._control_token_files.get(eid_lc_pre) == pre_tok_path
    assert pre_tok_path.read_text(encoding="utf-8") == "live-epoch-token"
    orch._control_token_files.pop(eid_lc_pre, None)

    # launch_claimed() transition_status() exception after epoch 2 took over MUST preserve epoch-2 leases & token!
    eid_lc_tr = _seed(store, status="queued")
    h_lc_tr = store.get(eid_lc_tr)
    assert h_lc_tr is not None
    ep2_lc_sec = SecretLease(ref="env:LC_TR_EP2", scheme="env", env_vars={"K": "V"}, expires_at="2099-01-01T00:00:00Z")
    ep2_lc_tok = orch.work_dir / ".control_tokens" / f"{eid_lc_tr}.control.token"
    real_lc_trans = store.transition_status

    def _bump_and_raise_lc(target_eid: str, target_st: str, **kw: Any):
        if target_eid == eid_lc_tr and target_st == "running":
            store.claim_recovery_lease(
                eid_lc_tr, expected_fencing_epoch=1, recovery_attempt_id="ep2", worker_node_id="n2"
            )
            store.mark_recovery_complete(eid_lc_tr, fencing_epoch=2)
            orch._leases[eid_lc_tr] = [ep2_lc_sec]
            ep2_lc_tok.parent.mkdir(parents=True, exist_ok=True)
            ep2_lc_tok.write_text("lc-ep2-token", encoding="utf-8")
            orch._control_token_files[eid_lc_tr] = ep2_lc_tok
            raise RuntimeError("transient transition failure")
        return real_lc_trans(target_eid, target_st, **kw)

    monkeypatch.setattr(store, "transition_status", _bump_and_raise_lc)
    with pytest.raises(RuntimeError, match="transient transition failure"):
        orch.launch_claimed(
            h_lc_tr,
            cmd=[sys.executable, "-c", "import time; time.sleep(30)"],
            runtime_config=RuntimeConfig(topology="subprocess", credential_refs=("env:LC_TR_EP1",)),
            log_path=tmp_path / "lc_tr.log",
            event_log_path=tmp_path / "lc_tr.jsonl",
        )
    monkeypatch.setattr(store, "transition_status", real_lc_trans)
    assert "env:LC_TR_EP1" in secrets.revoked
    assert "env:LC_TR_EP2" not in secrets.revoked
    assert orch._leases.get(eid_lc_tr) == [ep2_lc_sec]
    assert ep2_lc_tok.read_text(encoding="utf-8") == "lc-ep2-token"
    orch._leases.pop(eid_lc_tr, None)
    orch._control_token_files.pop(eid_lc_tr, None)

    # launch_claimed() returning transitioned=False:
    # (1) epoch-2 takeover revokes epoch-1 leases, clears stale _control_token_files[eid] WITHOUT unlinking epoch-2's
    #     live token on disk, and a follow-on release_leases(eid) (as JobSupervisor calls) also preserves epoch-2!
    eid_lc_f2 = _seed(store, status="queued")
    h_lc_f2 = store.get(eid_lc_f2)
    assert h_lc_f2 is not None
    f2_tok = orch.work_dir / ".control_tokens" / f"{eid_lc_f2}.control.token"

    def _bump_before_lc_trans(target_eid: str, target_st: str, **kw: Any):
        if target_eid == eid_lc_f2 and target_st == "running":
            store.claim_recovery_lease(
                eid_lc_f2, expected_fencing_epoch=1, recovery_attempt_id="ep2", worker_node_id="n2"
            )
            store.mark_recovery_complete(eid_lc_f2, fencing_epoch=2)
            f2_tok.write_text("EPOCH-2-LIVE-TOKEN", encoding="utf-8")
        return real_lc_trans(target_eid, target_st, **kw)

    monkeypatch.setattr(store, "transition_status", _bump_before_lc_trans)
    proc_f2, _, tr_f2 = orch.launch_claimed(
        h_lc_f2,
        cmd=[sys.executable, "-c", "pass"],
        runtime_config=RuntimeConfig(topology="subprocess", credential_refs=("env:LC_F2_EP1",)),
        log_path=tmp_path / "lc_f2.log",
        event_log_path=tmp_path / "lc_f2.jsonl",
    )
    monkeypatch.setattr(store, "transition_status", real_lc_trans)
    proc_f2.wait(timeout=10)
    assert tr_f2 is False
    assert "env:LC_F2_EP1" in secrets.revoked
    assert eid_lc_f2 not in orch._control_token_files
    assert f2_tok.read_text(encoding="utf-8") == "EPOCH-2-LIVE-TOKEN"
    orch.release_leases(eid_lc_f2)
    assert f2_tok.read_text(encoding="utf-8") == "EPOCH-2-LIVE-TOKEN"

    # (2) same-epoch cancel returning transitioned=False revokes epoch-1 leases AND unlinks its .control.token!
    eid_lc_fc = _seed(store, status="queued")
    h_lc_fc = store.get(eid_lc_fc)
    assert h_lc_fc is not None
    fc_tok = orch.work_dir / ".control_tokens" / f"{eid_lc_fc}.control.token"

    def _cancel_before_lc_trans(target_eid: str, target_st: str, **kw: Any):
        if target_eid == eid_lc_fc and target_st == "running":
            real_lc_trans(eid_lc_fc, "cancelled", finished_at=_utc_now(), error="cancelled")
        return real_lc_trans(target_eid, target_st, **kw)

    monkeypatch.setattr(store, "transition_status", _cancel_before_lc_trans)
    proc_fc, _, tr_fc = orch.launch_claimed(
        h_lc_fc,
        cmd=[sys.executable, "-c", "pass"],
        runtime_config=RuntimeConfig(topology="subprocess", credential_refs=("env:LC_FC_EP1",)),
        log_path=tmp_path / "lc_fc.log",
        event_log_path=tmp_path / "lc_fc.jsonl",
    )
    monkeypatch.setattr(store, "transition_status", real_lc_trans)
    proc_fc.wait(timeout=10)
    assert tr_fc is False and "env:LC_FC_EP1" in secrets.revoked and not fc_tok.exists()

    # Direct _revoke_leases() / release_leases() stale-epoch token guard: when epoch 1 succeeded (leaving both
    # _control_token_files[eid] and _control_token_epochs[eid] == 1 populated) and epoch 2 took over on disk,
    # calling release_leases(eid) revokes epoch-1's leases while preserving epoch-2's live .control.token file!
    eid_rev_ep = _seed(store, status="queued")
    h_rev_ep = store.get(eid_rev_ep)
    assert h_rev_ep is not None
    proc_rev, _, tr_rev = orch.launch_claimed(
        h_rev_ep,
        cmd=[sys.executable, "-c", "pass"],
        runtime_config=RuntimeConfig(topology="subprocess", credential_refs=("env:REV_EP1",)),
        log_path=tmp_path / "rev_ep.log",
        event_log_path=tmp_path / "rev_ep.jsonl",
    )
    proc_rev.wait(timeout=10)
    assert tr_rev is True and orch._control_token_epochs.get(eid_rev_ep) == 1
    rev_tok = orch._control_token_files[eid_rev_ep]
    store.claim_recovery_lease(eid_rev_ep, expected_fencing_epoch=1, recovery_attempt_id="ep2", worker_node_id="n2")
    store.mark_recovery_complete(eid_rev_ep, fencing_epoch=2)
    rev_tok.write_text("EPOCH-2-TOKEN-KEEP", encoding="utf-8")
    orch.release_leases(eid_rev_ep)
    assert "env:REV_EP1" in secrets.revoked
    assert rev_tok.read_text(encoding="utf-8") == "EPOCH-2-TOKEN-KEEP"

    # 6. subprocess submit() lost-start (epoch moved before update_status), _watch_subprocess parked/stale/unleased!
    async def _run_sub_races() -> None:
        # (a) Subprocess submit where epoch advances before update_status -> did_start=False kills proc, preserves ep2!
        eid_sub_lost = _eid("exec-sub-lost")
        real_upd = store.update_status
        ep2_sub_sec = SecretLease(
            ref="env:SUB_EP2", scheme="env", env_vars={"K": "V"}, expires_at="2099-01-01T00:00:00Z"
        )
        ep2_proc_sentinel: Any = object()
        ep2_tok_path = orch.work_dir / ".control_tokens" / f"{eid_sub_lost}.control.token"

        def _bump_before_start(target_eid: str, target_st: str, **kw: Any):
            if target_eid == eid_sub_lost and target_st == "running":
                store.claim_recovery_lease(
                    eid_sub_lost, expected_fencing_epoch=1, recovery_attempt_id="rec", worker_node_id="n2"
                )
                store.mark_recovery_complete(eid_sub_lost, fencing_epoch=2)
                # Install epoch-2 live lease, control token, and proc sentinel to verify stale epoch-1 preserves all 3!
                orch._leases[eid_sub_lost] = [ep2_sub_sec]
                orch._procs[eid_sub_lost] = ep2_proc_sentinel
                ep2_tok_path.parent.mkdir(parents=True, exist_ok=True)
                ep2_tok_path.write_text("epoch-2-token", encoding="utf-8")
                orch._control_token_files[eid_sub_lost] = ep2_tok_path
            return real_upd(target_eid, target_st, **kw)

        monkeypatch.setattr(store, "update_status", _bump_before_start)
        lost_h = await orch.submit(
            _make_plan(eid_sub_lost, topology="subprocess", payload={"x": 1}, credential_refs=("env:SUB_LOST",))
        )
        monkeypatch.setattr(store, "update_status", real_upd)
        assert lost_h.status == "queued"
        assert "env:SUB_LOST" in secrets.revoked
        assert "env:SUB_EP2" not in secrets.revoked
        assert orch._leases.get(eid_sub_lost) == [ep2_sub_sec]
        assert orch._procs.get(eid_sub_lost) is ep2_proc_sentinel
        assert ep2_tok_path.read_text(encoding="utf-8") == "epoch-2-token"
        orch._procs.pop(eid_sub_lost, None)
        orch._leases.pop(eid_sub_lost, None)
        orch._control_token_files.pop(eid_sub_lost, None)

        # (a2) Subprocess submit where execution was cancelled before update_status -> releases slot cleanly
        eid_sub_canc_lost = _eid("exec-sub-clost")

        def _cancel_before_start(target_eid: str, target_st: str, **kw: Any):
            if target_eid == eid_sub_canc_lost and target_st == "running":
                store.transition_status(eid_sub_canc_lost, "cancelled", finished_at=_utc_now(), error="cancelled")
            return real_upd(target_eid, target_st, **kw)

        monkeypatch.setattr(store, "update_status", _cancel_before_start)
        clost_h = await orch.submit(_make_plan(eid_sub_canc_lost, topology="subprocess", payload={"x": 1}))
        monkeypatch.setattr(store, "update_status", real_upd)
        assert clost_h.status == "cancelled" and eid_sub_canc_lost not in orch._procs

        # (a3) Subprocess submit spawn failure (_prepare_control_plane_env raises) after epoch 2 took over MUST NOT
        #      append execution_failed or revoke epoch-2 leases/token!
        eid_sub_err = _eid("exec-sub-err")
        ep2_err_sec = SecretLease(
            ref="env:SUB_ERR_EP2", scheme="env", env_vars={"K": "V"}, expires_at="2099-01-01T00:00:00Z"
        )
        ep2_err_tok = orch.work_dir / ".control_tokens" / f"{eid_sub_err}.control.token"
        real_prep_sub = orch._prepare_control_plane_env

        def _bump_and_fail_prep(target_eid: str, **kw: Any) -> dict[str, str]:
            if target_eid == eid_sub_err:
                store.claim_recovery_lease(
                    eid_sub_err, expected_fencing_epoch=1, recovery_attempt_id="ep2", worker_node_id="n2"
                )
                store.mark_recovery_complete(eid_sub_err, fencing_epoch=2)
                orch._leases[eid_sub_err] = [ep2_err_sec]
                ep2_err_tok.parent.mkdir(parents=True, exist_ok=True)
                ep2_err_tok.write_text("sub-err-ep2-token", encoding="utf-8")
                orch._control_token_files[eid_sub_err] = ep2_err_tok
                raise ExecutionFencedError("stale epoch on prep")
            return real_prep_sub(target_eid, **kw)

        monkeypatch.setattr(orch, "_prepare_control_plane_env", _bump_and_fail_prep)
        with pytest.raises(ExecutionFencedError, match="stale epoch on prep"):
            await orch.submit(
                _make_plan(eid_sub_err, topology="subprocess", payload={"x": 1}, credential_refs=("env:SUB_ERR_EP1",))
            )
        monkeypatch.setattr(orch, "_prepare_control_plane_env", real_prep_sub)
        h_serr = store.get(eid_sub_err)
        assert h_serr is not None and h_serr.status == "queued"
        assert not any(ev.get("type") == "execution_failed" for ev in store.read_events(h_serr.event_log_path))
        assert "env:SUB_ERR_EP1" in secrets.revoked and "env:SUB_ERR_EP2" not in secrets.revoked
        assert orch._leases.get(eid_sub_err) == [ep2_err_sec]
        assert ep2_err_tok.read_text(encoding="utf-8") == "sub-err-ep2-token"
        orch._leases.pop(eid_sub_err, None)
        orch._control_token_files.pop(eid_sub_err, None)

        # (a4) Subprocess submit update_status('running') raises after epoch 2 took over MUST preserve epoch-2
        #      _procs, SecretLeases, and .control.token!
        eid_sub_uerr = _eid("exec-sub-uerr")
        ep2_uerr_sec = SecretLease(
            ref="env:SUB_UERR_EP2", scheme="env", env_vars={"K": "V"}, expires_at="2099-01-01T00:00:00Z"
        )
        ep2_uerr_proc: Any = object()
        ep2_uerr_tok = orch.work_dir / ".control_tokens" / f"{eid_sub_uerr}.control.token"

        def _bump_and_raise_upd(target_eid: str, target_st: str, **kw: Any):
            if target_eid == eid_sub_uerr and target_st == "running":
                store.claim_recovery_lease(
                    eid_sub_uerr, expected_fencing_epoch=1, recovery_attempt_id="ep2", worker_node_id="n2"
                )
                store.mark_recovery_complete(eid_sub_uerr, fencing_epoch=2)
                orch._leases[eid_sub_uerr] = [ep2_uerr_sec]
                orch._procs[eid_sub_uerr] = ep2_uerr_proc
                ep2_uerr_tok.parent.mkdir(parents=True, exist_ok=True)
                ep2_uerr_tok.write_text("sub-uerr-ep2-token", encoding="utf-8")
                orch._control_token_files[eid_sub_uerr] = ep2_uerr_tok
                raise RuntimeError("db error during update_status")
            return real_upd(target_eid, target_st, **kw)

        monkeypatch.setattr(store, "update_status", _bump_and_raise_upd)
        with pytest.raises(RuntimeError, match="db error during update_status"):
            await orch.submit(
                _make_plan(eid_sub_uerr, topology="subprocess", payload={"x": 1}, credential_refs=("env:SUB_UERR_EP1",))
            )
        monkeypatch.setattr(store, "update_status", real_upd)
        assert "env:SUB_UERR_EP1" in secrets.revoked and "env:SUB_UERR_EP2" not in secrets.revoked
        assert orch._leases.get(eid_sub_uerr) == [ep2_uerr_sec]
        assert orch._procs.get(eid_sub_uerr) is ep2_uerr_proc
        assert ep2_uerr_tok.read_text(encoding="utf-8") == "sub-uerr-ep2-token"
        orch._procs.pop(eid_sub_uerr, None)
        orch._leases.pop(eid_sub_uerr, None)
        orch._control_token_files.pop(eid_sub_uerr, None)

        # (b) Subprocess submit forwards PROVRUN_FENCING_EPOCH, removes stale .result.json before spawn,
        #     and cancel while running uses idempotent execution_cancelled event.
        eid_sub_c = _eid("exec-sub-cancel")
        stale_res_file = orch.work_dir / f"{eid_sub_c}.result.json"
        orch.work_dir.mkdir(parents=True, exist_ok=True)
        stale_res_file.write_text('{"stale": true}', encoding="utf-8")
        captured_sub_env: dict[str, str] = {}
        stale_existed_at_spawn: list[bool] = []
        orig_create = asyncio.create_subprocess_exec

        async def _spawn_sleeper(*_a: Any, **kw: Any):
            captured_sub_env.update(kw.get("env") or {})
            stale_existed_at_spawn.append(stale_res_file.exists())
            return await orig_create(
                sys.executable,
                "-c",
                "import time; time.sleep(30)",
                start_new_session=True,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )

        monkeypatch.setattr(asyncio, "create_subprocess_exec", _spawn_sleeper)
        await orch.submit(_make_plan(eid_sub_c, topology="subprocess", payload={"x": 1}))
        monkeypatch.setattr(asyncio, "create_subprocess_exec", orig_create)
        assert captured_sub_env.get(FENCING_EPOCH_ENV) == "1"
        assert stale_existed_at_spawn == [False]
        sc_h = await orch.cancel(eid_sub_c)
        assert sc_h.status == "cancelled"
        assert len([e for e in store.read_events(sc_h.event_log_path) if e.get("type") == "execution_cancelled"]) == 1

        # (c) _watch_subprocess: parked preserved, stale epoch skipped without touching ep-2 state,
        #     and race between line 4181 and finally with launch_claimed(no credential_refs) preserves ep-2 token!
        eid_ws_park = _seed(store, status="running", event_log_path=str(tmp_path / "ws_park.ndjson"))
        store.acquire_lease(eid_ws_park, attempt_id="att-1", worker_node_id="n1")
        store.park_execution(eid_ws_park, reason="worker paused")
        p_ok = await asyncio.create_subprocess_exec(
            sys.executable, "-c", "pass", stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
        )
        ws_h = await orch._watch_subprocess(eid_ws_park, p_ok)
        assert ws_h.status == "paused"

        eid_ws_stale = _seed(store, status="running", event_log_path=str(tmp_path / "ws_stale.ndjson"))
        store.acquire_lease(eid_ws_stale, attempt_id="att-1", worker_node_id="n1")
        store.claim_recovery_lease(eid_ws_stale, expected_fencing_epoch=1, recovery_attempt_id="r", worker_node_id="n2")
        store.mark_recovery_complete(eid_ws_stale, fencing_epoch=2)
        (orch.work_dir / f"{eid_ws_stale}.result.json").write_text('{"stale": 1}', encoding="utf-8")
        ep2_proc_sent: Any = object()
        ep2_res_sent = {"epoch": 2}
        ep2_l_sent = [
            SecretLease(ref="env:WS_EP2", scheme="env", env_vars={"K": "V"}, expires_at="2099-01-01T00:00:00Z")
        ]
        orch._procs[eid_ws_stale] = ep2_proc_sent
        orch._results[eid_ws_stale] = ep2_res_sent
        orch._leases[eid_ws_stale] = ep2_l_sent
        p_stale = await asyncio.create_subprocess_exec(
            sys.executable,
            "-c",
            "import sys; sys.exit(2)",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        ws_stale = await orch._watch_subprocess(eid_ws_stale, p_stale, attempt_epoch=1)
        assert ws_stale.status == "running"
        assert orch._procs.get(eid_ws_stale) is ep2_proc_sent
        assert orch._results.get(eid_ws_stale) is ep2_res_sent
        assert orch._leases.get(eid_ws_stale) is ep2_l_sent
        assert not (tmp_path / "ws_stale.ndjson").exists()
        orch._procs.pop(eid_ws_stale, None)

        # _watch_subprocess() result.json race: if epoch 2 resumes and populates orch._results[eid] between owns_epoch
        # and store.get(), stale epoch-1 result.json MUST NOT overwrite epoch-2's live result!
        eid_ws_res = _seed(store, status="running", topology="subprocess")
        store.acquire_lease(eid_ws_res, attempt_id="att-1", worker_node_id="n1")
        store.park_execution(eid_ws_res, reason="pause")
        (orch.work_dir / f"{eid_ws_res}.result.json").write_text('{"epoch": 1, "stale": true}', encoding="utf-8")
        proc_ws_res = await asyncio.create_subprocess_exec(
            sys.executable, "-c", "pass", stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
        )
        real_ws_get = store.get

        def _resume_during_get(target_eid: str):
            res = real_ws_get(target_eid)
            if target_eid == eid_ws_res and store.get_lease(eid_ws_res).fencing_epoch == 1:  # type: ignore[union-attr] - seeded
                store.prepare_resume(eid_ws_res, worker_node_id="n2")
                orch._results[eid_ws_res] = {"epoch": 2, "fresh": True}
            return res

        monkeypatch.setattr(store, "get", _resume_during_get)
        await orch._watch_subprocess(eid_ws_res, proc_ws_res, attempt_epoch=1)
        monkeypatch.setattr(store, "get", real_ws_get)
        assert orch._results.get(eid_ws_res) == {"epoch": 2, "fresh": True}

        # _watch_subprocess() normal completion with .result.json caches parsed_result on transitioned=True!
        eid_ws_ok = _seed(store, status="running", topology="subprocess")
        store.acquire_lease(eid_ws_ok, attempt_id="att-1", worker_node_id="n1")
        (orch.work_dir / f"{eid_ws_ok}.result.json").write_text('{"ok": 42}', encoding="utf-8")
        proc_ws_ok = await asyncio.create_subprocess_exec(
            sys.executable, "-c", "pass", stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
        )
        ws_ok_h = await orch._watch_subprocess(eid_ws_ok, proc_ws_ok, attempt_epoch=1)
        assert ws_ok_h.status == "completed" and orch._results.get(eid_ws_ok) == {"ok": 42}

        # Race between owns_epoch=True and finally: ep2 resumes and calls launch_claimed() with no credential_refs;
        # ep1's _watch_subprocess finally MUST NOT unlink ep2's live .control.token file!
        eid_tok_race = _seed(store, status="running", event_log_path=str(tmp_path / "tok_race.ndjson"))
        store.acquire_lease(eid_tok_race, attempt_id="att-1", worker_node_id="n1")
        ep1_leases = [
            SecretLease(ref="env:TOK_EP1", scheme="env", env_vars={"K": "V"}, expires_at="2099-01-01T00:00:00Z")
        ]
        orch._leases[eid_tok_race] = ep1_leases
        store.park_execution(eid_tok_race, reason="pause before race")
        real_get = store.get
        ep2_launched_proc: list[Any] = []

        def _launch_ep2_during_watch(target_eid: str):
            res = real_get(target_eid)
            if target_eid == eid_tok_race and not ep2_launched_proc:
                store.prepare_resume(eid_tok_race, worker_node_id="n2")
                h_q = real_get(eid_tok_race)
                assert h_q is not None
                p2, _, _ = orch.launch_claimed(
                    h_q,
                    cmd=[sys.executable, "-c", "pass"],
                    runtime_config=RuntimeConfig(topology="subprocess"),
                    log_path=tmp_path / "tok_race_ep2.log",
                    event_log_path=tmp_path / "tok_race_ep2.jsonl",
                )
                ep2_launched_proc.append(p2)
            return res

        p_tr1 = await asyncio.create_subprocess_exec(
            sys.executable, "-c", "pass", stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
        )
        monkeypatch.setattr(store, "get", _launch_ep2_during_watch)
        try:
            await orch._watch_subprocess(eid_tok_race, p_tr1, attempt_epoch=1, attempt_leases=ep1_leases)
        finally:
            monkeypatch.setattr(store, "get", real_get)
        assert len(ep2_launched_proc) == 1
        ep2_launched_proc[0].wait(timeout=10)
        assert (orch.work_dir / ".control_tokens" / f"{eid_tok_race}.control.token").is_file()

        eid_ws_none = _seed(store, status="running", event_log_path=str(tmp_path / "ws_none.ndjson"))
        p_none = await asyncio.create_subprocess_exec(
            sys.executable, "-c", "pass", stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
        )
        ws_none = await orch._watch_subprocess(eid_ws_none, p_none, attempt_epoch=None)
        assert ws_none.status == "completed"

    asyncio.run(_run_sub_races())

    # 7. Legacy store without get_lease() works across submit() and launch_claimed() without error.
    leg_orch = LocalProcessOrchestrator(
        store=legacy_store, work_dir=tmp_path / "leg_work", secrets_manager=LocalEnvSecretsManager({})
    )

    async def _run_legacy() -> None:
        eid_leg = _eid("exec-legacy")
        await leg_orch.submit(_make_plan(eid_leg), callable_fn=lambda: asyncio.sleep(0, result={"ok": True}))
        out_leg = await leg_orch.wait(eid_leg)
        assert out_leg.handle.status == "completed"

    asyncio.run(_run_legacy())

    # 8. _sweep_orphan_control_tokens skips '..' traversal filenames, and reconcile() skips parked,
    #    queued_for_dispatch (even if custom list_reconcilable yields them), and live-PID handles!
    tok_dir = orch.work_dir / ".control_tokens"
    tok_dir.mkdir(parents=True, exist_ok=True)
    bad_tok = tok_dir / "bad..eid.control.token"
    bad_tok.write_text("x", encoding="utf-8")
    eid_p_skip = _seed(store, status="running", external_ref=f"pid:{os.getpid()}")
    store.acquire_lease(eid_p_skip, attempt_id="att-1", worker_node_id="n1")
    store.park_execution(eid_p_skip, reason="park")
    eid_q_skip = _seed(store, status="queued", metadata={"queued_for_dispatch": 1})
    eid_q_recent = _seed(store, status="queued", started_at=_utc_now())
    eid_live_pid = _seed(store, status="running", external_ref=f"pid:{os.getpid()}")
    orig_list_rec = store.list_reconcilable
    monkeypatch.setattr(
        store,
        "list_reconcilable",
        lambda **_kw: [store.get(eid_p_skip), store.get(eid_q_skip), store.get(eid_q_recent), store.get(eid_live_pid)],
    )
    assert asyncio.run(orch.reconcile()) == []
    monkeypatch.setattr(store, "list_reconcilable", orig_list_rec)
    assert bad_tok.exists()


def test_local_docker_orchestrator_park_resume_fencing_and_reconcile(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify LocalDockerOrchestrator lease acquisition, park/resume, epoch-fenced teardown, and reconcile."""
    store = SqliteExecutionStore(tmp_path / "executions.db")
    journal = LocalFileJournalBackend(tmp_path / "journal")
    secrets = _TrackingSecretsManager()
    orch = LocalDockerOrchestrator(
        store=store,
        work_dir=tmp_path / "docker_work",
        journal=journal,
        secrets_manager=secrets,
        worker_node_id="docker-node-1",
    )
    stopped: list[str] = []
    removed_nets: list[str] = []
    monkeypatch.setattr(orch, "_list_live_container_eids", lambda: set())
    monkeypatch.setattr(orch, "_stop_containers_by_label", lambda eid: stopped.append(eid))
    monkeypatch.setattr(orch, "_remove_networks_by_label", lambda eid: removed_nets.append(eid))
    monkeypatch.setattr(orch, "_sweep_orphan_resources", lambda **_kw: None)

    async def _run_docker_flows() -> None:
        # 1. submit() acquires lease epoch 1, handles parked outcome, streams/waits cleanly, and resumes!
        eid_dp = _eid("exec-dpark")
        await orch.submit(
            _make_plan(eid_dp, topology="single_container", image="img@sha256:" + "a" * 64),
            callable_fn=lambda: asyncio.sleep(0, result=_StubOutcome(status="paused", pause_reason="docker pause")),
        )
        d_lease1 = store.get_lease(eid_dp)
        assert d_lease1 is not None and d_lease1.fencing_epoch == 1
        d_tok1 = store.mint_worker_token(eid_dp)
        assert store.authenticate_worker_token(eid_dp, d_tok1) == "ok"
        out_dp = await orch.wait(eid_dp)
        assert out_dp.handle.status == "paused"
        evs = [ev async for ev in orch.stream_events(eid_dp)]
        assert any(ev.get("type") == "paused" for ev in evs)
        resumed = await orch.resume(eid_dp)
        assert resumed.status == "queued"
        assert eid_dp not in orch._tasks and eid_dp not in orch._results
        d_lease2 = store.get_lease(eid_dp)
        assert d_lease2 is not None and d_lease2.fencing_epoch == 2 and d_lease2.attempt_index == 2
        assert store.authenticate_worker_token(eid_dp, d_tok1) == "unauthorized"
        with contextlib.closing(store._connect(readonly=True)) as _c:
            d_rotated_hash = _c.execute(
                "SELECT shim_token_sha256 FROM provrun_executions WHERE execution_id = ?", (eid_dp,)
            ).fetchone()[0]
        assert isinstance(d_rotated_hash, str) and len(d_rotated_hash) == 64
        assert store.list_pending_outbox(eid_dp) == []
        assert any(
            r.event_type == "execution_resumed" and r.fencing_epoch == 2
            for r in journal.read_since(eid_dp, fencing_epoch=2)
        )
        assert any(ev.get("type") == "execution_resumed" for ev in store.read_events(resumed.event_log_path))
        # wait() after resume() clears epoch-1 task and reconciles dead resumed execution cleanly!
        store.claim_next_queued(orchestrator_name=orch.name, max_concurrent=10)
        h_dp_claimed = store.get(eid_dp)
        assert h_dp_claimed is not None
        store.upsert(ExecutionHandle(**{**h_dp_claimed.__dict__, "started_at": "2026-01-01T00:00:00.000000Z"}))
        out_dp_after_resume = await asyncio.wait_for(orch.wait(eid_dp), timeout=3.0)
        assert out_dp_after_resume.handle.status == "failed"

        # Unleased Docker park_execution() + resume() -> _stop_parked_runtime(parked_epoch=None) preserves epoch-2!
        eid_dul = _seed(store, status="running", orchestrator_name=orch.name, topology="single_container")
        _, l_dul, _ = store.park_execution(eid_dul, reason="unleased docker pause")
        assert l_dul is None
        await orch.resume(eid_dul)
        dul_ev = asyncio.Event()

        async def _dul_task() -> None:
            dul_ev.set()
            await asyncio.sleep(60)

        t_dul = asyncio.create_task(_dul_task())
        await dul_ev.wait()
        orch._tasks[eid_dul] = t_dul
        orch._leases[eid_dul] = [
            SecretLease(ref="env:DUL_EP2", scheme="env", env_vars={"K": "V"}, expires_at="2099-01-01T00:00:00Z")
        ]
        await orch._stop_parked_runtime(eid_dul, parked_epoch=None)
        assert not t_dul.done() and "env:DUL_EP2" not in secrets.revoked
        t_dul.cancel()
        with pytest.raises(asyncio.CancelledError):
            await t_dul

        # Stale-epoch fencing on LocalDockerOrchestrator.submit() across completed/paused/failed/cancelled!
        for mode in ("completed", "paused", "failed", "cancelled"):
            eid_dsf = _eid(f"exec-dsf-{mode}")
            dg = asyncio.Event()
            dr = asyncio.Event()

            async def _dsf_body(m: str = mode, g: asyncio.Event = dg, r: asyncio.Event = dr) -> Any:
                r.set()
                await g.wait()
                if m == "failed":
                    raise RuntimeError("stale docker boom")
                if m == "cancelled":
                    raise asyncio.CancelledError()
                return _StubOutcome(status=m)

            await orch.submit(
                _make_plan(
                    eid_dsf,
                    topology="single_container",
                    image="img@sha256:" + "a" * 64,
                    credential_refs=(f"env:DSF1_{mode}",),
                ),
                callable_fn=_dsf_body,
            )
            await dr.wait()
            store.claim_recovery_lease(eid_dsf, expected_fencing_epoch=1, recovery_attempt_id="r", worker_node_id="n2")
            store.mark_recovery_complete(eid_dsf, fencing_epoch=2)
            ep2_d_res = {"epoch": 2}
            ep2_d_sec = SecretLease(
                ref=f"env:DSF2_{mode}", scheme="env", env_vars={"K": "V"}, expires_at="2099-01-01T00:00:00Z"
            )
            orch._results[eid_dsf] = ep2_d_res
            if mode != "completed":
                orch._leases[eid_dsf] = [ep2_d_sec]
            if mode == "cancelled":
                orch._cancelling.add(eid_dsf)
            d_ev_before = len(store.read_events(store.get(eid_dsf).event_log_path))  # type: ignore[union-attr] - seeded
            dg.set()
            await orch._tasks[eid_dsf]
            h_dsf = store.get(eid_dsf)
            assert h_dsf is not None and h_dsf.status == "running"
            assert orch._results.get(eid_dsf) is ep2_d_res
            if mode != "completed":
                assert orch._leases.get(eid_dsf) == [ep2_d_sec]
                assert f"env:DSF2_{mode}" not in secrets.revoked
            else:
                assert f"env:DSF1_{mode}" in secrets.revoked and eid_dsf not in orch._leases
            if mode == "cancelled":
                assert eid_dsf in orch._cancelling
                orch._cancelling.discard(eid_dsf)
            assert len(store.read_events(h_dsf.event_log_path)) == d_ev_before

        # 2. submit() completed, failed outcome, exception, cancelling-return, and cancel() idempotency!
        eid_dok = _eid("exec-dok")
        await orch.submit(
            _make_plan(eid_dok, topology="single_container", image="img@sha256:" + "a" * 64),
            callable_fn=lambda: asyncio.sleep(0, result=_StubOutcome(status="completed")),
        )
        assert (await orch.wait(eid_dok)).handle.status == "completed"

        eid_dfail = _eid("exec-dfail")
        await orch.submit(
            _make_plan(eid_dfail, topology="single_container", image="img@sha256:" + "a" * 64),
            callable_fn=lambda: asyncio.sleep(0, result=_StubOutcome(status="failed", error="bad exit")),
        )
        assert (await orch.wait(eid_dfail)).handle.status == "failed"

        eid_dexc = _eid("exec-dexc")

        async def _d_boom() -> None:
            raise ValueError("docker boom")

        await orch.submit(
            _make_plan(eid_dexc, topology="single_container", image="img@sha256:" + "a" * 64),
            callable_fn=_d_boom,
        )
        assert (await orch.wait(eid_dexc)).handle.status == "failed"

        eid_d_cancel = _eid("exec-dcancel")
        dc_ev = asyncio.Event()

        async def _dc_wait() -> None:
            dc_ev.set()
            await asyncio.sleep(60)

        await orch.submit(
            _make_plan(eid_d_cancel, topology="single_container", image="img@sha256:" + "a" * 64),
            callable_fn=_dc_wait,
        )
        await dc_ev.wait()
        dc_h = await orch.cancel(eid_d_cancel)
        assert dc_h.status == "cancelled"
        assert len([e for e in store.read_events(dc_h.event_log_path) if e.get("type") == "execution_cancelled"]) == 1

        # Returning normally while execution_id is in self._cancelling transitions to cancelled and caches result.
        eid_d_cret = _eid("exec-dcret")

        async def _dc_ret() -> _StubOutcome:
            orch._cancelling.add(eid_d_cret)
            return _StubOutcome(status="completed")

        await orch.submit(
            _make_plan(eid_d_cret, topology="single_container", image="img@sha256:" + "a" * 64),
            callable_fn=_dc_ret,
        )
        cret_out = await orch.wait(eid_d_cret)
        assert cret_out.handle.status == "cancelled" and isinstance(cret_out.result, _StubOutcome)

        # 3. park() happy path + cancel_requested ExecutionFencedError path!
        eid_dpark_live = _eid("exec-dpark-live")
        dl_ev = asyncio.Event()

        async def _dl_wait() -> None:
            dl_ev.set()
            await asyncio.sleep(60)

        await orch.submit(
            _make_plan(
                eid_dpark_live,
                topology="single_container",
                image="img@sha256:" + "a" * 64,
                credential_refs=("env:D_PARK",),
            ),
            callable_fn=_dl_wait,
        )
        await dl_ev.wait()
        t_dl = orch._tasks[eid_dpark_live]
        dp_h = await orch.park(eid_dpark_live, reason="manual pause")
        assert dp_h.status == "paused" and eid_dpark_live in stopped and eid_dpark_live in removed_nets
        assert t_dl.done() and eid_dpark_live not in orch._tasks
        assert "env:D_PARK" in secrets.revoked
        assert store.list_pending_outbox(eid_dpark_live) == []
        assert any(r.event_type == "execution_paused" for r in journal.read_since(eid_dpark_live, fencing_epoch=1))
        dp_again = await orch.park(eid_dpark_live, reason="manual pause")
        assert dp_again.status == "paused"
        assert len([e for e in store.read_events(dp_h.event_log_path) if e.get("type") == "paused"]) == 1

        eid_dpark_canc = _eid("exec-dpark-canc")
        dpc_ev = asyncio.Event()

        async def _dpc_wait() -> None:
            dpc_ev.set()
            await asyncio.sleep(60)

        await orch.submit(
            _make_plan(eid_dpark_canc, topology="single_container", image="img@sha256:" + "a" * 64),
            callable_fn=_dpc_wait,
        )
        await dpc_ev.wait()
        t_dpc = orch._tasks[eid_dpark_canc]
        store.mark_cancel_requested(eid_dpark_canc)
        with pytest.raises(ExecutionFencedError, match="cancel"):
            await orch.park(eid_dpark_canc, reason="too late")
        dpc_h = store.get(eid_dpark_canc)
        assert dpc_h is not None and dpc_h.status == "cancelled"
        assert t_dpc.done() and eid_dpark_canc not in orch._tasks
        assert eid_dpark_canc in stopped and eid_dpark_canc in removed_nets
        assert store.list_pending_outbox(eid_dpark_canc) == []
        assert any(r.event_type == "execution_cancelled" for r in journal.read_since(eid_dpark_canc, fencing_epoch=1))
        assert len([e for e in store.read_events(dpc_h.event_log_path) if e.get("type") == "execution_cancelled"]) == 1

        # (3b) Non-cancel ExecutionFencedError in Docker park() re-raises WITHOUT stopping containers/networks/task
        #      or revoking SecretLeases!
        stopped.clear()
        removed_nets.clear()
        eid_dpark_nc = _eid("exec-dpark-nc")
        dpnc_ev = asyncio.Event()

        async def _dpnc_wait() -> None:
            dpnc_ev.set()
            await asyncio.sleep(60)

        await orch.submit(
            _make_plan(
                eid_dpark_nc,
                topology="single_container",
                image="img@sha256:" + "a" * 64,
                credential_refs=("env:D_NC_LIVE",),
            ),
            callable_fn=_dpnc_wait,
        )
        await dpnc_ev.wait()
        t_dpnc = orch._tasks[eid_dpark_nc]
        with pytest.raises(ExecutionFencedError):
            await orch.park(eid_dpark_nc, reason="missing wait", wait_id="nonexistent-docker-wait")
        assert eid_dpark_nc not in stopped and eid_dpark_nc not in removed_nets
        assert not t_dpnc.done() and "env:D_NC_LIVE" not in secrets.revoked
        assert store.get(eid_dpark_nc).status == "running"  # type: ignore[union-attr] - still running
        await orch.cancel(eid_dpark_nc)

        # 4. MONOLITH FIX #1: Docker _stop_parked_runtime(parked_epoch=1) aborts when lease moved to epoch 2!
        stopped.clear()
        removed_nets.clear()
        eid_dfence = _seed(store, status="running", orchestrator_name=orch.name, topology="single_container")
        store.acquire_lease(eid_dfence, attempt_id="att-1", worker_node_id="n1")
        store.park_execution(eid_dfence, reason="pause")
        await orch.resume(eid_dfence)  # epoch 2!
        ep2_ev = asyncio.Event()

        async def _ep2_docker_task() -> None:
            ep2_ev.set()
            await asyncio.sleep(60)

        t_ep2 = asyncio.create_task(_ep2_docker_task())
        await ep2_ev.wait()
        orch._tasks[eid_dfence] = t_ep2
        orch._leases[eid_dfence] = [
            SecretLease(ref="env:D_EP2", scheme="env", env_vars={"K": "V"}, expires_at="2099-01-01T00:00:00Z")
        ]
        await orch._stop_parked_runtime(eid_dfence, parked_epoch=1)
        assert eid_dfence not in stopped and eid_dfence not in removed_nets
        assert not t_ep2.done() and "env:D_EP2" not in secrets.revoked

        # Also test mid-teardown epoch advance during _stop_containers_by_label before task/lease cleanup!
        eid_dmid = _seed(store, status="running", orchestrator_name=orch.name, topology="single_container")
        store.acquire_lease(eid_dmid, attempt_id="att-1", worker_node_id="n1")
        store.park_execution(eid_dmid, reason="pause")
        dm_ev = asyncio.Event()

        async def _dm_task() -> None:
            dm_ev.set()
            await asyncio.sleep(60)

        t_dm = asyncio.create_task(_dm_task())
        await dm_ev.wait()
        orch._tasks[eid_dmid] = t_dm
        orch._leases[eid_dmid] = [
            SecretLease(ref="env:D_MID", scheme="env", env_vars={"K": "V"}, expires_at="2099-01-01T00:00:00Z")
        ]

        def _bump_on_stop(target_eid: str) -> None:
            stopped.append(target_eid)
            if target_eid == eid_dmid:
                store.prepare_resume(eid_dmid, worker_node_id="n2")

        monkeypatch.setattr(orch, "_stop_containers_by_label", _bump_on_stop)
        await orch._stop_parked_runtime(eid_dmid, parked_epoch=1)
        assert eid_dmid not in removed_nets
        assert not t_dm.done() and "env:D_MID" not in secrets.revoked

        # Also test mid-teardown epoch advance during _remove_networks_by_label before task/lease cleanup!
        eid_dmid_net = _seed(store, status="running", orchestrator_name=orch.name, topology="single_container")
        store.acquire_lease(eid_dmid_net, attempt_id="att-1", worker_node_id="n1")
        store.park_execution(eid_dmid_net, reason="pause")
        dmn_ev = asyncio.Event()

        async def _dmn_task() -> None:
            dmn_ev.set()
            await asyncio.sleep(60)

        t_dmn = asyncio.create_task(_dmn_task())
        await dmn_ev.wait()
        orch._tasks[eid_dmid_net] = t_dmn
        orch._leases[eid_dmid_net] = [
            SecretLease(ref="env:D_MID_NET", scheme="env", env_vars={"K": "V"}, expires_at="2099-01-01T00:00:00Z")
        ]
        real_rem_nets = orch._remove_networks_by_label

        def _bump_on_rem_net(target_eid: str) -> None:
            real_rem_nets(target_eid)
            if target_eid == eid_dmid_net:
                store.prepare_resume(eid_dmid_net, worker_node_id="n2")

        monkeypatch.setattr(orch, "_remove_networks_by_label", _bump_on_rem_net)
        await orch._stop_parked_runtime(eid_dmid_net, parked_epoch=1)
        monkeypatch.setattr(orch, "_remove_networks_by_label", real_rem_nets)
        assert not t_dmn.done() and "env:D_MID_NET" not in secrets.revoked

        # Docker reconcile() epoch-guarded release_leases(): if epoch 3 resumes after _reconcile_execution_with_lease()
        # returns epoch-2 updated, reconcile() MUST preserve epoch-3 leases!
        eid_drec_race = _seed(store, status="running", orchestrator_name=orch.name, topology="single_container")
        store.acquire_lease(eid_drec_race, attempt_id="att-1", worker_node_id="n1")
        ep3_d_sec = SecretLease(
            ref="env:D_REC_EP3", scheme="env", env_vars={"K": "V"}, expires_at="2099-01-01T00:00:00Z"
        )
        real_d_rec = _reconcile_execution_with_lease

        def _d_rec_then_bump(**kw: Any):
            res = real_d_rec(**kw)
            if res is not None and res.execution_id == eid_drec_race:
                _, l3, _ = store.prepare_resume(eid_drec_race, worker_node_id="n3")
                assert l3.fencing_epoch == 3
                orch._leases[eid_drec_race] = [ep3_d_sec]
            return res

        monkeypatch.setattr("provrun.docker_orchestrator._reconcile_execution_with_lease", _d_rec_then_bump)
        drec_list = await orch.reconcile(predicate=lambda h: h.execution_id == eid_drec_race)
        monkeypatch.setattr("provrun.docker_orchestrator._reconcile_execution_with_lease", real_d_rec)
        assert [h.execution_id for h in drec_list] == [eid_drec_race]
        assert "env:D_REC_EP3" not in secrets.revoked and orch._leases.get(eid_drec_race) == [ep3_d_sec]
        orch._leases.pop(eid_drec_race, None)

        t_ep2.cancel()
        t_dm.cancel()
        t_dmn.cancel()
        for t in (t_ep2, t_dm, t_dmn):
            with pytest.raises(asyncio.CancelledError):
                await t

        # 5. Cross-process Docker wait() returns cleanly when handle is parked directly OR reconciled to failed!
        eid_dwait = _seed(store, status="running", orchestrator_name=orch.name, topology="single_container")
        store.acquire_lease(eid_dwait, attempt_id="att-1", worker_node_id="n1")
        store.park_execution(eid_dwait, reason="remote park")
        dw_out = await orch.wait(eid_dwait)
        assert dw_out.handle.status == "paused"

        eid_dwait_rec = _seed(
            store,
            status="running",
            orchestrator_name=orch.name,
            topology="single_container",
            event_log_path=str(tmp_path / "d_ul_fail.ndjson"),
        )
        dw_rec_out = await orch.wait(eid_dwait_rec)
        assert dw_rec_out.handle.status == "failed"
        assert any(
            e.get("type") == "execution_failed" and "error" in e
            for e in store.read_events(tmp_path / "d_ul_fail.ndjson")
        )

        # 6. Docker reconcile() respects startup grace, skips parked/queued_for_dispatch/live containers,
        #    and transitions unleased cancel_requested rows cleanly!
        eid_d_grace = _seed(
            store,
            status="queued",
            orchestrator_name=orch.name,
            topology="single_container",
            started_at=_utc_now(),
        )
        eid_d_qdisp = _seed(
            store,
            status="queued",
            orchestrator_name=orch.name,
            topology="single_container",
            metadata={"queued_for_dispatch": 1},
        )
        eid_d_live = _seed(
            store,
            status="running",
            orchestrator_name=orch.name,
            topology="single_container",
        )
        eid_d_unleased_canc = _seed(
            store,
            status="running",
            orchestrator_name=orch.name,
            topology="single_container",
            event_log_path=str(tmp_path / "d_ul_canc.ndjson"),
            metadata={"cancel_requested": True},
        )
        monkeypatch.setattr(orch, "_list_live_container_eids", lambda: {eid_d_live})
        orig_list_d = store.list_reconcilable
        monkeypatch.setattr(
            store,
            "list_reconcilable",
            lambda **_kw: [
                store.get(eid_dwait),  # parked row defensively skipped
                store.get(eid_d_qdisp),  # queued_for_dispatch defensively skipped
                store.get(eid_d_grace),  # startup grace skipped
                store.get(eid_d_live),  # live container skipped
                store.get(eid_d_unleased_canc),
            ],
        )
        rec = await orch.reconcile(grace_seconds=60.0)
        monkeypatch.setattr(store, "list_reconcilable", orig_list_d)
        assert {h.execution_id: h.status for h in rec} == {eid_d_unleased_canc: "cancelled"}
        assert store.get(eid_d_grace).status == "queued"  # type: ignore[union-attr] - within startup grace
        assert store.get(eid_d_qdisp).status == "queued"  # type: ignore[union-attr] - queued_for_dispatch skipped
        assert store.get(eid_d_live).status == "running"  # type: ignore[union-attr] - live container skipped
        assert any(e.get("type") == "execution_cancelled" for e in store.read_events(tmp_path / "d_ul_canc.ndjson"))

    asyncio.run(_run_docker_flows())


def test_crash_recovery_multi_run_and_fail_closed_evidence_sealing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify multi-run crash sealing, SQLite fail-closed corrupt row handling, and torn UTF-8 disk recovery."""
    store = SqliteExecutionStore(tmp_path / "executions.db")
    journal = LocalFileJournalBackend(tmp_path / "journal")
    runs_root = tmp_path / "runs"
    runs_root.mkdir()
    ev_store = SqliteStore(tmp_path / "evidence.db")
    orch = LocalProcessOrchestrator(
        store=store,
        work_dir=tmp_path / "work",
        journal=journal,
        evidence_store=ev_store,
        runs_root=runs_root,
        worker_node_id="rec-node",
    )
    monkeypatch.setattr("provrun.orchestrator._is_handle_pid_alive", lambda _h: False)

    # 1. MONOLITH FIX #2: Multi-run crash sealing seals ALL unsealed run_ids (and leaves already-sealed untouched),
    #    prunes orphan payload files, reconciles interrupted & ambiguous effects, and passes verify_run()!
    eid_multi = _eid("exec-multi")
    r_sealed = "run-20261229T000001Z-1111aaaa"
    r_crash1 = "run-20261229T000002Z-2222bbbb"
    r_crash2 = "run-20261229T000003Z-3333cccc"
    # Commit one real payload in provevi_payloads + disk alongside an uncommitted orphan payload in r_crash1!
    committed_bytes = b'{"committed": true}'
    committed_sha = sha256_bytes(committed_bytes)
    ev_dir_s = _open_unsealed_run(runs_root, ev_store, r_sealed, execution_id=eid_multi, seal_status="completed")
    ev_dir_1 = _open_unsealed_run(runs_root, ev_store, r_crash1, execution_id=eid_multi, payloads=[committed_bytes])
    ev_dir_2 = _open_unsealed_run(runs_root, ev_store, r_crash2, execution_id=eid_multi)
    committed_pl = ev_dir_1 / "payloads" / committed_sha
    orphan_pl = ev_dir_1 / "payloads" / ("d" * 64)
    orphan_pl.write_bytes(b"uncommitted orphan")

    _seed(
        store,
        eid=eid_multi,
        status="running",
        external_ref="pid:999901",
        event_log_path=str(tmp_path / "multi.ndjson"),
        run_ids=(r_sealed, r_crash1, r_crash2, r_crash1),  # duplicate r_crash1 deduplicated cleanly!
    )
    store.acquire_lease(eid_multi, attempt_id="att-1", worker_node_id="n1")
    store.upsert_effect(_make_effect(eid_multi, key=f"{eid_multi}:e-idem", semantics="idempotent_with_key"))
    store.upsert_effect(_make_effect(eid_multi, key=f"{eid_multi}:e-unsafe", semantics="unsafe_to_retry"))

    rec_list = asyncio.run(orch.reconcile(predicate=lambda h: h.execution_id == eid_multi))
    assert len(rec_list) == 1
    rec_h = rec_list[0]
    assert rec_h.status == "failed" and rec_h.metadata.get("recoverable") is False
    assert rec_h.metadata.get("ambiguous_effect_keys") == [f"{eid_multi}:e-unsafe"]
    assert not orphan_pl.exists()
    assert committed_pl.is_file() and committed_pl.read_bytes() == committed_bytes
    # Both crashed runs AND the already-sealed run verify cleanly against BOTH disk and SqliteStore!
    for r_dir in (ev_dir_s, ev_dir_1, ev_dir_2):
        res = verify_run(r_dir.parent, store=ev_store)
        assert res.ok, f"verify_run failed for {r_dir}: {res.problems}"
    # Verify exact closing recovery events on both disk events.jsonl and SQLite provevi_events for r_crash1 & r_crash2!
    for rid_c, c_dir in ((r_crash1, ev_dir_1), (r_crash2, ev_dir_2)):
        disk_evs = [
            EvidenceEvent.from_line(ln) for ln in (c_dir / "events.jsonl").read_text("utf-8").splitlines() if ln
        ]
        with contextlib.closing(_ev_connect(ev_store.path)) as conn:
            db_evs = [
                EvidenceEvent.from_line(row[0])
                for row in conn.execute("SELECT line FROM provevi_events WHERE run_id = ? ORDER BY seq", (rid_c,))
            ]
        assert [e.line() for e in disk_evs] == [e.line() for e in db_evs]
        assert [e.type for e in disk_evs] == [
            "run_created",
            "tool_called",
            "tool_called",
            "attempt_recovered",
            "unsafe_effect_ambiguous",
            "run_failed",
        ]
        tool_evs = [e for e in disk_evs if e.type == "tool_called"]
        assert {
            e.data["effect_key"]: (e.data["status"], e.data["semantics"], e.data["fencing_epoch"]) for e in tool_evs
        } == {
            f"{eid_multi}:e-idem": ("interrupted", "idempotent_with_key", 2),
            f"{eid_multi}:e-unsafe": ("interrupted", "unsafe_to_retry", 2),
        }
        rec_ev = next(e for e in disk_evs if e.type == "attempt_recovered")
        assert rec_ev.data == {
            "execution_id": eid_multi,
            "fencing_epoch": 2,
            "recovered_from_epoch": 1,
            "attempt_index": 1,
        }
        amb_ev = next(e for e in disk_evs if e.type == "unsafe_effect_ambiguous")
        assert amb_ev.data == {
            "execution_id": eid_multi,
            "fencing_epoch": 2,
            "effect_keys": [f"{eid_multi}:e-unsafe"],
        }
    # Journal captured attempt_recovered + unsafe_effect_ambiguous at recovery epoch 2.
    j_rec = journal.read_since(eid_multi, fencing_epoch=2)
    assert [r.event_type for r in j_rec] == ["attempt_recovered", "unsafe_effect_ambiguous"]

    # SQLite provevi_runs shows r_sealed still completed, both crashed runs sealed as failed.
    def _db_run_status(rid: str) -> str | None:
        with contextlib.closing(_ev_connect(ev_store.path)) as conn:
            row = conn.execute("SELECT status FROM provevi_runs WHERE run_id = ?", (rid,)).fetchone()
            return str(row[0]) if row is not None and row[0] is not None else None

    assert _db_run_status(r_sealed) == "completed"
    assert _db_run_status(r_crash1) == "failed"
    assert _db_run_status(r_crash2) == "failed"

    # 2. Already-sealed SQLite run missing disk manifest.json gets healed cleanly from SQLite!
    eid_heal = _eid("exec-heal")
    r_heal = "run-20261229T000004Z-4444dddd"
    ev_dir_heal = _open_unsealed_run(runs_root, ev_store, r_heal, execution_id=eid_heal, seal_status="completed")
    (ev_dir_heal / "manifest.json").unlink()
    assert not (ev_dir_heal / "manifest.json").exists()
    healed = _seal_crashed_run_evidence(
        r_heal,
        execution_id=eid_heal,
        fencing_epoch=2,
        recovered_from_epoch=1,
        attempt_index=1,
        interrupted_effects=(),
        ambiguous_effects=(),
        error_message="reconciled",
        runs_root=None,  # also exercises fallback to evidence_store.run_folder(run_id)!
        evidence_store=ev_store,
    )
    assert healed is True and (ev_dir_heal / "manifest.json").is_file()
    assert verify_run(ev_dir_heal.parent).ok

    # 3. Worker crashed after writing run_completed/run_paused/run_failed into SQLite before sealing manifest:
    #    (a) clean ended run_paused -> seals complete: True, status="paused" without duplicate closing events.
    r_ended_ok = "run-20261229T000005Z-5555eeee"
    ev_dir_eok = _open_unsealed_run(
        runs_root, ev_store, r_ended_ok, execution_id="exec-eok", extra_events=[("run_paused", {"reason": "p"})]
    )
    assert _seal_crashed_run_evidence(
        r_ended_ok,
        execution_id="exec-eok",
        fencing_epoch=2,
        recovered_from_epoch=1,
        attempt_index=1,
        interrupted_effects=(),
        ambiguous_effects=(),
        error_message="reconciled",
        runs_root=runs_root,
        evidence_store=ev_store,
    )
    assert _db_run_status(r_ended_ok) == "paused"
    assert verify_run(ev_dir_eok.parent).ok

    #    (b) ended run_completed conflicting with an interrupted effect -> seals complete: False with problems!
    r_ended_conf = "run-20261229T000006Z-6666ffff"
    ev_dir_econf = _open_unsealed_run(
        runs_root, ev_store, r_ended_conf, execution_id="exec-econf", extra_events=[("run_completed", {})]
    )
    assert _seal_crashed_run_evidence(
        r_ended_conf,
        execution_id="exec-econf",
        fencing_epoch=2,
        recovered_from_epoch=1,
        attempt_index=1,
        interrupted_effects=(_make_effect("exec-econf", key="exec-econf:k1", status="failed"),),
        ambiguous_effects=(),
        error_message="reconciled",
        runs_root=runs_root,
        evidence_store=ev_store,
    )
    assert _db_run_status(r_ended_conf) == "completed"
    conf_mf = json.loads((ev_dir_econf / "manifest.json").read_text(encoding="utf-8"))
    assert conf_mf["complete"] is False and conf_mf["problems"]
    conf_v = verify_run(ev_dir_econf.parent, store=ev_store)
    assert not conf_v.ok and not any("and its events say" in p for p in conf_v.problems)

    # 4. MONOLITH FIX #3: Fail CLOSED when SQLite provevi_events contains a corrupt/unparseable row!
    r_corrupt_db = "run-20261229T000007Z-7777aaaa"
    ev_dir_cdb = _open_unsealed_run(runs_root, ev_store, r_corrupt_db, execution_id="exec-cdb")
    with contextlib.closing(_ev_connect(ev_store.path)) as conn:
        conn.execute(
            "INSERT INTO provevi_events VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                r_corrupt_db,
                1,
                "{corrupt json row",
                _ev_now(),
                "step",
                "c",
                "a",
                "{}",
                None,
                "observed",
                "0" * 64,
                None,
                None,
            ),
        )
        conn.commit()
    assert (
        _seal_crashed_run_evidence(
            r_corrupt_db,
            execution_id="exec-cdb",
            fencing_epoch=2,
            recovered_from_epoch=1,
            attempt_index=1,
            interrupted_effects=(),
            ambiguous_effects=(),
            error_message="reconciled",
            runs_root=runs_root,
            evidence_store=ev_store,
        )
        is False
    )
    assert not (ev_dir_cdb / "manifest.json").exists()
    with contextlib.closing(_ev_connect(ev_store.path)) as conn:
        assert conn.execute("SELECT manifest FROM provevi_runs WHERE run_id = ?", (r_corrupt_db,)).fetchone()[0] is None

    # Valid-JSON SQLite provevi_events row with broken seq / prev chain also fails closed (never seals complete=True)!
    r_bad_chain = "run-20261229T000014Z-1414bbbb"
    ev_dir_bc = _open_unsealed_run(runs_root, ev_store, r_bad_chain, execution_id="exec-bc")
    bad_ev = EvidenceEvent(
        run_id=r_bad_chain,
        seq=2,  # gap: expected seq 1!
        time=_ev_now(),
        type="tool_called",
        component="c",
        actor="a",
        refs=(),
        data={},
        payload=None,
        confidence="observed",
        prev="0" * 64,  # broken chain!
    )
    with contextlib.closing(_ev_connect(ev_store.path)) as conn:
        conn.execute(
            "INSERT INTO provevi_events VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                r_bad_chain,
                2,
                bad_ev.line(),
                bad_ev.time,
                bad_ev.type,
                bad_ev.component,
                bad_ev.actor,
                "{}",
                None,
                "observed",
                "0" * 64,
                None,
                None,
            ),
        )
        conn.commit()
    assert (
        _seal_crashed_run_evidence(
            r_bad_chain,
            execution_id="exec-bc",
            fencing_epoch=2,
            recovered_from_epoch=1,
            attempt_index=1,
            interrupted_effects=(),
            ambiguous_effects=(),
            error_message="reconciled",
            runs_root=runs_root,
            evidence_store=ev_store,
        )
        is False
    )
    assert not (ev_dir_bc / "manifest.json").exists()

    # Symlink runs_root/<run_id> -> outside MUST fail closed and NEVER fall back to evidence_store.run_folder()!
    outside_root = tmp_path / "outside_root"
    outside_root.mkdir()
    r_escape = "run-20261229T000015Z-1515cccc"
    outside_ev_dir = _open_unsealed_run(outside_root, ev_store, r_escape, execution_id="exec-esc")
    outside_keep = outside_ev_dir / "payloads" / ("e" * 64)
    outside_keep.parent.mkdir(parents=True, exist_ok=True)
    outside_keep.write_bytes(b"must not delete")
    (runs_root / r_escape).symlink_to(outside_root / r_escape)
    assert (
        _seal_crashed_run_evidence(
            r_escape,
            execution_id="exec-esc",
            fencing_epoch=2,
            recovered_from_epoch=1,
            attempt_index=1,
            interrupted_effects=(),
            ambiguous_effects=(),
            error_message="reconciled",
            runs_root=runs_root,
            evidence_store=ev_store,
        )
        is False
    )
    assert outside_keep.is_file() and not (outside_ev_dir / "manifest.json").exists()

    # Corrupt manifest string in provevi_runs (bad JSON and non-list payloads) returns False safely.
    r_bad_mf = "run-20261229T000008Z-8888bbbb"
    ev_dir_bmf = _open_unsealed_run(runs_root, ev_store, r_bad_mf, execution_id="exec-bmf", seal_status="completed")
    (ev_dir_bmf / "manifest.json").unlink()
    with contextlib.closing(_ev_connect(ev_store.path)) as conn:
        conn.execute("UPDATE provevi_runs SET manifest = 'not-json' WHERE run_id = ?", (r_bad_mf,))
        conn.commit()
    assert (
        _seal_crashed_run_evidence(
            r_bad_mf,
            execution_id="exec-bmf",
            fencing_epoch=2,
            recovered_from_epoch=1,
            attempt_index=1,
            interrupted_effects=(),
            ambiguous_effects=(),
            error_message="reconciled",
            runs_root=runs_root,
            evidence_store=ev_store,
        )
        is False
    )
    with contextlib.closing(_ev_connect(ev_store.path)) as conn:
        conn.execute('UPDATE provevi_runs SET manifest = \'{"payloads": "bad"}\' WHERE run_id = ?', (r_bad_mf,))
        conn.commit()
    assert (
        _seal_crashed_run_evidence(
            r_bad_mf,
            execution_id="exec-bmf",
            fencing_epoch=2,
            recovered_from_epoch=1,
            attempt_index=1,
            interrupted_effects=(),
            ambiguous_effects=(),
            error_message="reconciled",
            runs_root=runs_root,
            evidence_store=ev_store,
        )
        is False
    )

    # 5. MONOLITH FIX #4: Disk-only events.jsonl with torn invalid UTF-8 trailing bytes recovers intact prefix!
    r_disk_utf8 = "run-20261229T000009Z-9999cccc"
    ev_dir_disk = _open_unsealed_run(runs_root, None, r_disk_utf8, execution_id="exec-disk")
    with (ev_dir_disk / "events.jsonl").open("ab") as fh:
        fh.write(b"\n")
        fh.write(b"\xff\xfe\xfd truncated-utf8-crash")
    assert (
        _seal_crashed_run_evidence(
            r_disk_utf8,
            execution_id="exec-disk",
            fencing_epoch=2,
            recovered_from_epoch=1,
            attempt_index=1,
            interrupted_effects=(),
            ambiguous_effects=(),
            error_message="reconciled disk crash",
            runs_root=runs_root,
            evidence_store=None,
        )
        is True
    )
    assert verify_run(ev_dir_disk.parent).ok
    # Already-sealed disk-only run (manifest.json exists) is a clean no-op (returns False).
    assert (
        _seal_crashed_run_evidence(
            r_disk_utf8,
            execution_id="exec-disk",
            fencing_epoch=2,
            recovered_from_epoch=1,
            attempt_index=1,
            interrupted_effects=(),
            ambiguous_effects=(),
            error_message="reconciled disk crash",
            runs_root=runs_root,
            evidence_store=None,
        )
        is False
    )

    # Disk-only torn JSON trailing line also recovers intact prefix!
    r_disk_json = "run-20261229T000010Z-1010dddd"
    ev_dir_djson = _open_unsealed_run(runs_root, None, r_disk_json, execution_id="exec-djson")
    with (ev_dir_djson / "events.jsonl").open("ab") as fh:
        fh.write(b'{"partial": true\n')
    assert (
        _seal_crashed_run_evidence(
            r_disk_json,
            execution_id="exec-djson",
            fencing_epoch=2,
            recovered_from_epoch=1,
            attempt_index=1,
            interrupted_effects=(),
            ambiguous_effects=(),
            error_message="reconciled torn json",
            runs_root=runs_root,
        )
        is True
    )
    assert verify_run(ev_dir_djson.parent).ok

    # Disk-only chain/run_id/seq/canonical validation:
    # (a) idx == 0 with wrong run_id / seq / prev MUST fail closed (return False, no manifest, untouched events.jsonl).
    r_disk_bad0 = "run-20261229T000010Z-1010bad0"
    ev_dir_bad0 = runs_root / r_disk_bad0 / "evidence"
    ev_dir_bad0.mkdir(parents=True)
    bad0_ev = EvidenceEvent(
        run_id="run-20261229T000010Z-9999diff",
        seq=5,
        time=_ev_now(),
        type="run_created",
        actor="user:test",
        component="Test",
        refs=("run://org/dom/dev/proj/app/run-20261229T000010Z-9999diff",),
        data={"execution_id": "exec-bad0"},
        prev="f" * 64,
    )
    bad0_raw = bad0_ev.line() + "\n"
    (ev_dir_bad0 / "events.jsonl").write_text(bad0_raw, encoding="utf-8")
    assert (
        _seal_crashed_run_evidence(
            r_disk_bad0,
            execution_id="exec-bad0",
            fencing_epoch=2,
            recovered_from_epoch=1,
            attempt_index=1,
            interrupted_effects=(),
            ambiguous_effects=(),
            error_message="reconciled",
            runs_root=runs_root,
        )
        is False
    )
    assert not (ev_dir_bad0 / "manifest.json").exists()
    assert (ev_dir_bad0 / "events.jsonl").read_text(encoding="utf-8") == bad0_raw

    # (b) idx == 1 valid JSON with broken seq/prev truncates to verified prefix and seals cleanly (verify_run().ok).
    r_disk_bad1 = "run-20261229T000010Z-1010bad1"
    ev_dir_bad1 = _open_unsealed_run(runs_root, None, r_disk_bad1, execution_id="exec-bad1")
    broken_ev = EvidenceEvent(
        run_id=r_disk_bad1,
        seq=9,
        time=_ev_now(),
        type="tool_called",
        actor="user:test",
        component="Test",
        refs=("mcp://srv/t",),
        data={"tool": "corrupt_tail"},
        prev="0" * 64,
    )
    with (ev_dir_bad1 / "events.jsonl").open("a", encoding="utf-8") as fh:
        fh.write(broken_ev.line() + "\n")
    assert (
        _seal_crashed_run_evidence(
            r_disk_bad1,
            execution_id="exec-bad1",
            fencing_epoch=2,
            recovered_from_epoch=1,
            attempt_index=1,
            interrupted_effects=(),
            ambiguous_effects=(),
            error_message="reconciled broken tail",
            runs_root=runs_root,
        )
        is True
    )
    assert verify_run(ev_dir_bad1.parent).ok
    assert "corrupt_tail" not in (ev_dir_bad1 / "events.jsonl").read_text(encoding="utf-8")

    # (c) idx == 1 non-canonical JSON line (extra whitespace) truncates to verified prefix and seals cleanly!
    r_disk_noncanon = "run-20261229T000010Z-1010nc01"
    ev_dir_nc = _open_unsealed_run(runs_root, None, r_disk_noncanon, execution_id="exec-nc")
    nc_prev = sha256_bytes((ev_dir_nc / "events.jsonl").read_text("utf-8").splitlines()[0].encode("utf-8"))
    nc_ev = EvidenceEvent(
        run_id=r_disk_noncanon,
        seq=1,
        time=_ev_now(),
        type="tool_called",
        actor="user:test",
        component="Test",
        refs=("mcp://srv/t",),
        data={"tool": "noncanon_tail"},
        prev=nc_prev,
    )
    with (ev_dir_nc / "events.jsonl").open("a", encoding="utf-8") as fh:
        fh.write(nc_ev.line() + "   \n")
    assert (
        _seal_crashed_run_evidence(
            r_disk_noncanon,
            execution_id="exec-nc",
            fencing_epoch=2,
            recovered_from_epoch=1,
            attempt_index=1,
            interrupted_effects=(),
            ambiguous_effects=(),
            error_message="reconciled noncanon",
            runs_root=runs_root,
        )
        is True
    )
    assert verify_run(ev_dir_nc.parent).ok
    assert "noncanon_tail" not in (ev_dir_nc / "events.jsonl").read_text(encoding="utf-8")

    # (d) Double-ending event streams ([run_created, run_completed, tool_called]) MUST fail closed on BOTH disk-only
    #     and SqliteStore so verify_run() never sees "the run ends more than once"!
    for mode_de, de_store in (("disk", None), ("sqlite", ev_store)):
        r_de = f"run-20261229T000010Z-10de{mode_de[:4]}"
        ev_dir_de = _open_unsealed_run(
            runs_root,
            de_store,
            r_de,
            execution_id=f"exec-de-{mode_de}",
            extra_events=[("run_completed", {}), ("tool_called", {"tool": "after_end"})],
        )
        assert (
            _seal_crashed_run_evidence(
                r_de,
                execution_id=f"exec-de-{mode_de}",
                fencing_epoch=2,
                recovered_from_epoch=1,
                attempt_index=1,
                interrupted_effects=(),
                ambiguous_effects=(),
                error_message="reconciled",
                runs_root=runs_root,
                evidence_store=de_store,
            )
            is False
        )
        assert not (ev_dir_de / "manifest.json").exists()
        if de_store is not None:
            with contextlib.closing(_ev_connect(de_store.path)) as conn:
                assert conn.execute("SELECT manifest FROM provevi_runs WHERE run_id = ?", (r_de,)).fetchone()[0] is None

    # (e) Execution ownership guard: _seal_crashed_run_evidence() MUST refuse to seal (or heal) a run whose
    #     run_created.data["execution_id"] belongs to a different execution!
    for mode_own, own_store in (("disk", None), ("sqlite", ev_store)):
        r_foreign = f"run-20261229T000010Z-10fw{mode_own[:4]}"
        ev_dir_fw = _open_unsealed_run(runs_root, own_store, r_foreign, execution_id="exec-OTHER")
        assert (
            _seal_crashed_run_evidence(
                r_foreign,
                execution_id="exec-ATTACKER",
                fencing_epoch=2,
                recovered_from_epoch=1,
                attempt_index=1,
                interrupted_effects=(),
                ambiguous_effects=(),
                error_message="reconciled",
                runs_root=runs_root,
                evidence_store=own_store,
            )
            is False
        )
        assert not (ev_dir_fw / "manifest.json").exists()
        if own_store is not None:
            with contextlib.closing(_ev_connect(own_store.path)) as conn:
                assert (
                    conn.execute("SELECT manifest FROM provevi_runs WHERE run_id = ?", (r_foreign,)).fetchone()[0]
                    is None
                )
    r_foreign_sealed = "run-20261229T000010Z-10fwseal"
    ev_dir_fws = _open_unsealed_run(
        runs_root, ev_store, r_foreign_sealed, execution_id="exec-OTHER", seal_status="completed"
    )
    (ev_dir_fws / "manifest.json").unlink()
    assert (
        _seal_crashed_run_evidence(
            r_foreign_sealed,
            execution_id="exec-ATTACKER",
            fencing_epoch=2,
            recovered_from_epoch=1,
            attempt_index=1,
            interrupted_effects=(),
            ambiguous_effects=(),
            error_message="reconciled",
            runs_root=runs_root,
            evidence_store=ev_store,
        )
        is False
    )
    assert not (ev_dir_fws / "manifest.json").exists()

    # Corrupt seq=0 row in an already-sealed SQLite run MUST fail closed on heal without overwriting disk or payloads!
    r_heal_bad = "run-20261229T000010Z-10hbad01"
    ev_dir_hbad = _open_unsealed_run(
        runs_root, ev_store, r_heal_bad, execution_id="exec-OTHER", seal_status="completed"
    )
    (ev_dir_hbad / "manifest.json").unlink()
    hbad_orig = (ev_dir_hbad / "events.jsonl").read_text(encoding="utf-8")
    hbad_pl = ev_dir_hbad / "payloads" / ("e" * 64)
    hbad_pl.parent.mkdir(parents=True, exist_ok=True)
    hbad_pl.write_bytes(b"keep-disk-data")
    with contextlib.closing(_ev_connect(ev_store.path)) as conn:
        conn.execute("UPDATE provevi_events SET line = ? WHERE run_id = ? AND seq = 0", ("{corrupt", r_heal_bad))
        conn.commit()
    assert (
        _seal_crashed_run_evidence(
            r_heal_bad,
            execution_id="exec-ATTACKER",
            fencing_epoch=2,
            recovered_from_epoch=1,
            attempt_index=1,
            interrupted_effects=(),
            ambiguous_effects=(),
            error_message="reconciled",
            runs_root=runs_root,
            evidence_store=ev_store,
        )
        is False
    )
    assert not (ev_dir_hbad / "manifest.json").exists()
    assert (ev_dir_hbad / "events.jsonl").read_text(encoding="utf-8") == hbad_orig
    assert hbad_pl.read_bytes() == b"keep-disk-data"

    # Corrupt seq=1 row (or manifest mismatch) in already-sealed SQLite run MUST fail closed on heal without
    # overwriting intact disk events.jsonl or deleting payloads/!
    r_heal_bad1 = "run-20261229T000010Z-10hbad02"
    ev_dir_hbad1 = _open_unsealed_run(
        runs_root, ev_store, r_heal_bad1, execution_id="exec-hbad1", seal_status="completed"
    )
    (ev_dir_hbad1 / "manifest.json").unlink()
    hbad1_orig = (ev_dir_hbad1 / "events.jsonl").read_text(encoding="utf-8")
    hbad1_pl = ev_dir_hbad1 / "payloads" / ("f" * 64)
    hbad1_pl.parent.mkdir(parents=True, exist_ok=True)
    hbad1_pl.write_bytes(b"intact-payload")
    with contextlib.closing(_ev_connect(ev_store.path)) as conn:
        conn.execute("UPDATE provevi_events SET line = ? WHERE run_id = ? AND seq = 1", ("{corrupt-row-1", r_heal_bad1))
        conn.commit()
    assert (
        _seal_crashed_run_evidence(
            r_heal_bad1,
            execution_id="exec-hbad1",
            fencing_epoch=2,
            recovered_from_epoch=1,
            attempt_index=1,
            interrupted_effects=(),
            ambiguous_effects=(),
            error_message="reconciled",
            runs_root=runs_root,
            evidence_store=ev_store,
        )
        is False
    )
    assert not (ev_dir_hbad1 / "manifest.json").exists()
    assert (ev_dir_hbad1 / "events.jsonl").read_text(encoding="utf-8") == hbad1_orig
    assert hbad1_pl.read_bytes() == b"intact-payload"

    # Already-sealed SQLite run with a broken chain (seq mismatch) or mismatched manifest last hash also fails closed!
    r_heal_chain = "run-20261229T000010Z-10hbad03"
    ev_dir_hch = _open_unsealed_run(runs_root, ev_store, r_heal_chain, execution_id="exec-hch", seal_status="completed")
    (ev_dir_hch / "manifest.json").unlink()
    bad_ch_ev = EvidenceEvent(
        run_id=r_heal_chain,
        seq=9,
        time=_ev_now(),
        type="run_completed",
        actor="tester",
        component="RunContext",
        refs=(f"run://acme/fin/dev/agent/exp/{r_heal_chain}",),
        data={},
        prev="0" * 64,
    )
    with contextlib.closing(_ev_connect(ev_store.path)) as conn:
        conn.execute(
            "UPDATE provevi_events SET line = ? WHERE run_id = ? AND seq = 1", (bad_ch_ev.line(), r_heal_chain)
        )
        conn.commit()
    assert (
        _seal_crashed_run_evidence(
            r_heal_chain,
            execution_id="exec-hch",
            fencing_epoch=2,
            recovered_from_epoch=1,
            attempt_index=1,
            interrupted_effects=(),
            ambiguous_effects=(),
            error_message="reconciled",
            runs_root=runs_root,
            evidence_store=ev_store,
        )
        is False
    )
    r_heal_mf = "run-20261229T000010Z-10hbad04"
    ev_dir_hmf = _open_unsealed_run(runs_root, ev_store, r_heal_mf, execution_id="exec-hmf", seal_status="completed")
    (ev_dir_hmf / "manifest.json").unlink()
    with contextlib.closing(_ev_connect(ev_store.path)) as conn:
        conn.execute(
            "UPDATE provevi_runs SET manifest = ? WHERE run_id = ?",
            (json.dumps({"run_id": r_heal_mf, "events": 2, "last": "0" * 64, "payloads": []}), r_heal_mf),
        )
        conn.commit()
    assert (
        _seal_crashed_run_evidence(
            r_heal_mf,
            execution_id="exec-hmf",
            fencing_epoch=2,
            recovered_from_epoch=1,
            attempt_index=1,
            interrupted_effects=(),
            ambiguous_effects=(),
            error_message="reconciled",
            runs_root=runs_root,
            evidence_store=ev_store,
        )
        is False
    )

    # SQLite provevi_runs.manifest IS NULL while disk manifest.json already exists (e.g. crash between files.seal()
    # and SQLite COMMIT with complete=False, problems=[...]) MUST fail closed and preserve disk manifest.json!
    r_disk_premf = "run-20261229T000010Z-10premf1"
    ev_dir_premf = _open_unsealed_run(
        runs_root, ev_store, r_disk_premf, execution_id="exec-premf", extra_events=[("run_completed", {})]
    )
    premf_lines = (ev_dir_premf / "events.jsonl").read_text("utf-8").splitlines()
    premf_doc = {
        "run_id": r_disk_premf,
        "events": len(premf_lines),
        "last": sha256_bytes(premf_lines[-1].encode("utf-8")),
        "payloads": [],
        "complete": False,
        "problems": ["lost 3 events in lenient mode"],
    }
    premf_raw = json.dumps(premf_doc, sort_keys=True, indent=2) + "\n"
    (ev_dir_premf / "manifest.json").write_text(premf_raw, encoding="utf-8")
    assert (
        _seal_crashed_run_evidence(
            r_disk_premf,
            execution_id="exec-premf",
            fencing_epoch=2,
            recovered_from_epoch=1,
            attempt_index=1,
            interrupted_effects=(),
            ambiguous_effects=(),
            error_message="reconciled",
            runs_root=runs_root,
            evidence_store=ev_store,
        )
        is False
    )
    assert (ev_dir_premf / "manifest.json").read_text(encoding="utf-8") == premf_raw
    assert not verify_run(ev_dir_premf.parent).ok

    # SQLite heal MUST also fail closed if manifest_sha256, provevi_payloads, or provevi_events.seq disagree!
    r_heal_pl = "run-20261229T000010Z-10hpl001"
    pl_raw = b'{"keep": "committed"}'
    pl_sha = sha256_bytes(pl_raw)
    ev_dir_hpl = _open_unsealed_run(
        runs_root, ev_store, r_heal_pl, execution_id="exec-hpl", seal_status="completed", payloads=[pl_raw]
    )
    (ev_dir_hpl / "manifest.json").unlink()
    with contextlib.closing(_ev_connect(ev_store.path)) as conn:
        orig_mf = json.loads(
            conn.execute("SELECT manifest FROM provevi_runs WHERE run_id = ?", (r_heal_pl,)).fetchone()[0]
        )
        tampered_mf = json.dumps({**orig_mf, "payloads": []}, sort_keys=True, indent=2) + "\n"
        conn.execute("UPDATE provevi_runs SET manifest = ? WHERE run_id = ?", (tampered_mf, r_heal_pl))
        conn.commit()
    assert (
        _seal_crashed_run_evidence(
            r_heal_pl,
            execution_id="exec-hpl",
            fencing_epoch=2,
            recovered_from_epoch=1,
            attempt_index=1,
            interrupted_effects=(),
            ambiguous_effects=(),
            error_message="reconciled",
            runs_root=runs_root,
            evidence_store=ev_store,
        )
        is False
    )
    assert (ev_dir_hpl / "payloads" / pl_sha).read_bytes() == pl_raw

    r_heal_seq = "run-20261229T000010Z-10hseq01"
    ev_dir_hseq = _open_unsealed_run(runs_root, ev_store, r_heal_seq, execution_id="exec-hseq", seal_status="completed")
    (ev_dir_hseq / "manifest.json").unlink()
    with contextlib.closing(_ev_connect(ev_store.path)) as conn:
        conn.execute("UPDATE provevi_events SET seq = 99 WHERE run_id = ? AND seq = 1", (r_heal_seq,))
        conn.commit()
    assert (
        _seal_crashed_run_evidence(
            r_heal_seq,
            execution_id="exec-hseq",
            fencing_epoch=2,
            recovered_from_epoch=1,
            attempt_index=1,
            interrupted_effects=(),
            ambiguous_effects=(),
            error_message="reconciled",
            runs_root=runs_root,
            evidence_store=ev_store,
        )
        is False
    )
    assert not (ev_dir_hseq / "manifest.json").exists()

    # Concurrent SQLite vs disk-only sealing shares .seal.lock so only one seals cleanly and never diverges!
    r_sq_vs_disk = "run-20261229T000010Z-10sqdk01"
    ev_dir_sqdk = _open_unsealed_run(runs_root, ev_store, r_sq_vs_disk, execution_id="exec-sqdk")
    import concurrent.futures as _cf

    with _cf.ThreadPoolExecutor(max_workers=2) as pool:
        f_sq = pool.submit(
            _seal_crashed_run_evidence,
            r_sq_vs_disk,
            execution_id="exec-sqdk",
            fencing_epoch=2,
            recovered_from_epoch=1,
            attempt_index=1,
            interrupted_effects=(),
            ambiguous_effects=(),
            error_message="sqlite seal",
            runs_root=runs_root,
            evidence_store=ev_store,
        )
        f_dk = pool.submit(
            _seal_crashed_run_evidence,
            r_sq_vs_disk,
            execution_id="exec-sqdk",
            fencing_epoch=3,
            recovered_from_epoch=1,
            attempt_index=1,
            interrupted_effects=(),
            ambiguous_effects=(),
            error_message="disk seal",
            runs_root=runs_root,
            evidence_store=None,
        )
        sqdk_results = [f_sq.result(), f_dk.result()]
    assert sqdk_results.count(True) == 1 and sqdk_results.count(False) == 1
    assert verify_run(ev_dir_sqdk.parent).ok

    # Unsealed SQLite run with mismatched provevi_events.seq MUST fail closed (never drop recovery events)!
    r_seqdrop = "run-20261229T000010Z-10seqdrp"
    ev_dir_sd = _open_unsealed_run(
        runs_root, ev_store, r_seqdrop, execution_id="exec-sd", extra_events=[("tool_called", {"tool": "t1"})]
    )
    with contextlib.closing(_ev_connect(ev_store.path)) as conn:
        conn.execute("UPDATE provevi_events SET seq = 2 WHERE run_id = ? AND seq = 1", (r_seqdrop,))
        conn.commit()
    assert (
        _seal_crashed_run_evidence(
            r_seqdrop,
            execution_id="exec-sd",
            fencing_epoch=2,
            recovered_from_epoch=1,
            attempt_index=1,
            interrupted_effects=(),
            ambiguous_effects=(),
            error_message="reconciled",
            runs_root=runs_root,
            evidence_store=ev_store,
        )
        is False
    )
    assert not (ev_dir_sd / "manifest.json").exists()

    # Unsealed SQLite run with valid seq=1 column but broken prev hash inside line MUST fail closed (strict=True)!
    r_bad_prev = "run-20261229T000010Z-10badprv"
    ev_dir_bp = _open_unsealed_run(
        runs_root, ev_store, r_bad_prev, execution_id="exec-bp", extra_events=[("tool_called", {"tool": "t1"})]
    )
    bp_ev = EvidenceEvent(
        run_id=r_bad_prev,
        seq=1,
        time=_ev_now(),
        type="tool_called",
        actor="tester",
        component="RunContext",
        refs=(f"run://acme/fin/dev/agent/exp/{r_bad_prev}",),
        data={"tool": "t1"},
        prev="0" * 64,
    )
    with contextlib.closing(_ev_connect(ev_store.path)) as conn:
        conn.execute("UPDATE provevi_events SET line = ? WHERE run_id = ? AND seq = 1", (bp_ev.line(), r_bad_prev))
        conn.commit()
    assert (
        _seal_crashed_run_evidence(
            r_bad_prev,
            execution_id="exec-bp",
            fencing_epoch=2,
            recovered_from_epoch=1,
            attempt_index=1,
            interrupted_effects=(),
            ambiguous_effects=(),
            error_message="reconciled",
            runs_root=runs_root,
            evidence_store=ev_store,
        )
        is False
    )
    assert not (ev_dir_bp / "manifest.json").exists()

    # Float seq=1.5 in provevi_events MUST fail closed on SQLite heal (type(row_seq) is int)!
    r_fseq = "run-20261229T000010Z-10fltseq"
    ev_dir_fseq = _open_unsealed_run(runs_root, ev_store, r_fseq, execution_id="exec-fseq", seal_status="completed")
    (ev_dir_fseq / "manifest.json").unlink()
    with contextlib.closing(_ev_connect(ev_store.path)) as conn:
        conn.execute("UPDATE provevi_events SET seq = 1.5 WHERE run_id = ? AND seq = 1", (r_fseq,))
        conn.commit()
    assert (
        _seal_crashed_run_evidence(
            r_fseq,
            execution_id="exec-fseq",
            fencing_epoch=2,
            recovered_from_epoch=1,
            attempt_index=1,
            interrupted_effects=(),
            ambiguous_effects=(),
            error_message="reconciled",
            runs_root=runs_root,
            evidence_store=ev_store,
        )
        is False
    )
    assert not (ev_dir_fseq / "manifest.json").exists()

    # Symlinked run_folder or evidence/ when runs_root=None MUST fail closed (never bypass .seal.lock)!
    sym_orig_runs = tmp_path / "sym_orig_runs"
    sym_real_runs = tmp_path / "sym_real_runs"
    sym_orig_runs.mkdir()
    sym_real_runs.mkdir()
    r_symrf = "run-20261229T000010Z-10symrf1"
    _open_unsealed_run(sym_orig_runs, ev_store, r_symrf, execution_id="exec-symrf")
    (sym_orig_runs / r_symrf).rename(sym_real_runs / r_symrf)
    (sym_orig_runs / r_symrf).symlink_to(sym_real_runs / r_symrf)
    assert (
        _seal_crashed_run_evidence(
            r_symrf,
            execution_id="exec-symrf",
            fencing_epoch=2,
            recovered_from_epoch=1,
            attempt_index=1,
            interrupted_effects=(),
            ambiguous_effects=(),
            error_message="reconciled",
            runs_root=None,
            evidence_store=ev_store,
        )
        is False
    )
    r_symev = "run-20261229T000010Z-10symev1"
    _open_unsealed_run(sym_orig_runs, ev_store, r_symev, execution_id="exec-symev")
    real_ev_target = sym_real_runs / f"{r_symev}_ev"
    (sym_orig_runs / r_symev / "evidence").rename(real_ev_target)
    (sym_orig_runs / r_symev / "evidence").symlink_to(real_ev_target)
    assert (
        _seal_crashed_run_evidence(
            r_symev,
            execution_id="exec-symev",
            fencing_epoch=2,
            recovered_from_epoch=1,
            attempt_index=1,
            interrupted_effects=(),
            ambiguous_effects=(),
            error_message="reconciled",
            runs_root=None,
            evidence_store=ev_store,
        )
        is False
    )

    # Concurrent disk-only _seal_crashed_run_evidence() calls are serialized by .seal.lock so only one seals
    # and the bundle passes verify_run() (plus symlinked .seal.lock fails closed)!
    import concurrent.futures

    r_disk_conc = "run-20261229T000010Z-10conc01"
    ev_dir_conc = _open_unsealed_run(runs_root, None, r_disk_conc, execution_id="exec-conc")
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        futs = [
            pool.submit(
                _seal_crashed_run_evidence,
                r_disk_conc,
                execution_id="exec-conc",
                fencing_epoch=2 + idx,
                recovered_from_epoch=1,
                attempt_index=1,
                interrupted_effects=(),
                ambiguous_effects=(),
                error_message=f"reconciled-{idx}",
                runs_root=runs_root,
                evidence_store=None,
            )
            for idx in range(4)
        ]
        conc_results = [f.result() for f in futs]
    assert conc_results.count(True) == 1 and conc_results.count(False) == 3
    assert verify_run(ev_dir_conc.parent).ok

    r_disk_sym_lock = "run-20261229T000010Z-10syml01"
    ev_dir_syml = _open_unsealed_run(runs_root, None, r_disk_sym_lock, execution_id="exec-syml")
    (ev_dir_syml / ".seal.lock").symlink_to(tmp_path / "outside.lock")
    assert (
        _seal_crashed_run_evidence(
            r_disk_sym_lock,
            execution_id="exec-syml",
            fencing_epoch=2,
            recovered_from_epoch=1,
            attempt_index=1,
            interrupted_effects=(),
            ambiguous_effects=(),
            error_message="reconciled",
            runs_root=runs_root,
            evidence_store=None,
        )
        is False
    )

    # (f) mid_recovery=True on an already status="failed" row (crash between transition_status('failed') and
    #     mark_recovery_complete()) completes recovery via allow_from_terminal=True and marks recovery complete!
    eid_mid_fail = _seed(store, status="running", external_ref="pid:999912")
    store.acquire_lease(eid_mid_fail, attempt_id="att-1", worker_node_id="n1")
    store.claim_recovery_lease(eid_mid_fail, expected_fencing_epoch=1, recovery_attempt_id="rec-2", worker_node_id="n2")
    store.transition_status(
        eid_mid_fail,
        "failed",
        finished_at=_utc_now(),
        error="crashed before mark_recovery_complete",
        fencing_epoch=2,
        allow_recovering=True,
    )
    mid_f_lease = store.get_lease(eid_mid_fail)
    assert mid_f_lease is not None and mid_f_lease.recovered_from_epoch == 1 and mid_f_lease.fencing_epoch == 2
    rec_mid_fail = asyncio.run(orch.reconcile(predicate=lambda h: h.execution_id == eid_mid_fail))
    assert [h.execution_id for h in rec_mid_fail] == [eid_mid_fail] and rec_mid_fail[0].status == "failed"
    done_f_lease = store.get_lease(eid_mid_fail)
    assert done_f_lease is not None and done_f_lease.fencing_epoch == 3 and done_f_lease.recovered_from_epoch == 3

    # Edge rejections: invalid run_id, missing ev_dir, FIFO events.jsonl, empty/non-run_created events.jsonl.
    assert (
        _seal_crashed_run_evidence(
            "bad..run",
            execution_id="e",
            fencing_epoch=2,
            recovered_from_epoch=1,
            attempt_index=1,
            interrupted_effects=(),
            ambiguous_effects=(),
            error_message="err",
            runs_root=runs_root,
        )
        is False
    )
    assert (
        _seal_crashed_run_evidence(
            "run-20261229T000011Z-1111eeee",
            execution_id="e",
            fencing_epoch=2,
            recovered_from_epoch=1,
            attempt_index=1,
            interrupted_effects=(),
            ambiguous_effects=(),
            error_message="err",
            runs_root=None,
        )
        is False
    )
    r_empty = "run-20261229T000012Z-1212ffff"
    empty_ev_dir = runs_root / r_empty / "evidence"
    empty_ev_dir.mkdir(parents=True)
    (empty_ev_dir / "events.jsonl").write_text("", encoding="utf-8")
    assert (
        _seal_crashed_run_evidence(
            r_empty,
            execution_id="e",
            fencing_epoch=2,
            recovered_from_epoch=1,
            attempt_index=1,
            interrupted_effects=(),
            ambiguous_effects=(),
            error_message="err",
            runs_root=runs_root,
        )
        is False
    )
    bad_first = EvidenceEvent(
        run_id=r_empty,
        seq=0,
        time=_ev_now(),
        type="tool_called",
        component="c",
        actor="a",
        refs=(),
        data={},
        payload=None,
        confidence="observed",
        prev="0" * 64,
    )
    (empty_ev_dir / "events.jsonl").write_text(bad_first.line() + "\n", encoding="utf-8")
    assert (
        _seal_crashed_run_evidence(
            r_empty,
            execution_id="e",
            fencing_epoch=2,
            recovered_from_epoch=1,
            attempt_index=1,
            interrupted_effects=(),
            ambiguous_effects=(),
            error_message="err",
            runs_root=runs_root,
        )
        is False
    )
    r_fifo = "run-20261229T000013Z-1313aaaa"
    fifo_ev_dir = runs_root / r_fifo / "evidence"
    fifo_ev_dir.mkdir(parents=True)
    os.mkfifo(fifo_ev_dir / "events.jsonl")
    assert (
        _seal_crashed_run_evidence(
            r_fifo,
            execution_id="e",
            fencing_epoch=2,
            recovered_from_epoch=1,
            attempt_index=1,
            interrupted_effects=(),
            ambiguous_effects=(),
            error_message="err",
            runs_root=runs_root,
        )
        is False
    )

    # 6. _reconcile_execution_with_lease edge branches:
    #    (a) mid-recovery retry picks up prior-epoch failed effects;
    #    (b) mid-recovery on already-cancelled execution reconciles effects, flushes outbox, marks recovery complete;
    #    (c) lease advance between claim_recovery_lease and seal returns None cleanly!
    eid_retry_eff = _seed(store, status="running", external_ref="pid:999902")
    store.acquire_lease(eid_retry_eff, attempt_id="att-1", worker_node_id="n1")
    store.upsert_effect(_make_effect(eid_retry_eff, key=f"{eid_retry_eff}:e1", semantics="idempotent_with_key"))
    l_r2, won_r2 = store.claim_recovery_lease(
        eid_retry_eff, expected_fencing_epoch=1, recovery_attempt_id="rec-2", worker_node_id="n2"
    )
    assert won_r2 and l_r2 is not None
    # Simulate first reconciler crashing after marking e1 failed at epoch 2!
    store.reconcile_started_effects(eid_retry_eff, fencing_epoch=2)
    h_retry = store.get(eid_retry_eff)
    assert h_retry is not None
    rec_retry = _reconcile_execution_with_lease(
        store=store,
        journal=journal,
        handle=h_retry,
        lease=l_r2,
        mid_recovery=True,
        worker_node_id="n3",
        target_error="recovered",
        failed_event_error="recovered",
        runs_root=runs_root,
        evidence_store=ev_store,
        now_iso=_utc_now(),
    )
    assert rec_retry is not None and rec_retry.status == "failed"
    j_r3 = journal.read_since(eid_retry_eff, fencing_epoch=3)
    assert j_r3[0].payload["failed_effects"] == [f"{eid_retry_eff}:e1"]

    # (b) mid-recovery on already-cancelled execution seals unsealed run_ids, writes attempt_recovered,
    #     reconciles started effects, flushes outbox, and marks recovery complete!
    r_mid_canc = "run-20261229T000016Z-1616dddd"
    eid_mid_canc = _seed(store, status="running", external_ref="pid:999903", run_ids=(r_mid_canc,))
    ev_dir_mc = _open_unsealed_run(runs_root, ev_store, r_mid_canc, execution_id=eid_mid_canc)
    store.acquire_lease(eid_mid_canc, attempt_id="att-1", worker_node_id="n1")
    store.upsert_effect(_make_effect(eid_mid_canc, key=f"{eid_mid_canc}:ec1", semantics="idempotent_with_key"))
    l_mc, _ = store.claim_recovery_lease(
        eid_mid_canc, expected_fencing_epoch=1, recovery_attempt_id="rec-2", worker_node_id="n2"
    )
    assert l_mc is not None
    store.transition_status(eid_mid_canc, "cancelled", finished_at=_utc_now(), error="cancelled", allow_recovering=True)
    h_mc = store.get(eid_mid_canc)
    assert h_mc is not None
    assert (
        _reconcile_execution_with_lease(
            store=store,
            journal=journal,
            handle=h_mc,
            lease=l_mc,
            mid_recovery=True,
            worker_node_id="n3",
            target_error="err",
            failed_event_error="err",
            runs_root=runs_root,
            evidence_store=ev_store,
            now_iso=_utc_now(),
        )
        is None
    )
    l_mc_after = store.get_lease(eid_mid_canc)
    assert l_mc_after is not None and l_mc_after.recovered_from_epoch == l_mc_after.fencing_epoch
    assert store.get_effect(f"{eid_mid_canc}:ec1").status == "failed"  # type: ignore[union-attr] - reconciled
    assert store.list_pending_outbox(eid_mid_canc) == []
    assert (ev_dir_mc / "manifest.json").is_file() and verify_run(ev_dir_mc.parent, store=ev_store).ok
    assert any(r.event_type == "attempt_recovered" for r in journal.read_since(eid_mid_canc, fencing_epoch=3))

    # Mid-recovery on an already-completed execution simply marks recovery complete and returns None.
    eid_mid_done = _seed(store, status="running", external_ref="pid:999907")
    store.acquire_lease(eid_mid_done, attempt_id="att-1", worker_node_id="n1")
    l_md, _ = store.claim_recovery_lease(
        eid_mid_done, expected_fencing_epoch=1, recovery_attempt_id="rec-2", worker_node_id="n2"
    )
    assert l_md is not None
    h_md_run = store.get(eid_mid_done)
    assert h_md_run is not None
    h_md = ExecutionHandle(**{**h_md_run.__dict__, "status": "completed"})
    store.upsert(h_md)
    assert (
        _reconcile_execution_with_lease(
            store=store,
            journal=journal,
            handle=h_md,
            lease=l_md,
            mid_recovery=True,
            worker_node_id="n3",
            target_error="err",
            failed_event_error="err",
            runs_root=runs_root,
            evidence_store=ev_store,
            now_iso=_utc_now(),
        )
        is None
    )
    l_md_after = store.get_lease(eid_mid_done)
    assert l_md_after is not None and l_md_after.recovered_from_epoch == l_md_after.fencing_epoch

    # Lease advance right after claim_recovery_lease skips on_cas_won & journal; advance before seal skips sealing!
    eid_race1 = _seed(store, status="running", external_ref="pid:999904")
    l_r1 = store.acquire_lease(eid_race1, attempt_id="att-1", worker_node_id="n1")
    h_r1 = store.get(eid_race1)
    assert h_r1 is not None
    real_get_lease = store.get_lease
    race1_calls = {"n": 0}
    cas_won_spy: list[str] = []

    def _bump_on_first_get_lease(target_eid: str):
        if target_eid == eid_race1:
            race1_calls["n"] += 1
            if race1_calls["n"] == 1:
                store.claim_recovery_lease(
                    eid_race1, expected_fencing_epoch=2, recovery_attempt_id="comp", worker_node_id="n9"
                )
        return real_get_lease(target_eid)

    monkeypatch.setattr(store, "get_lease", _bump_on_first_get_lease)
    assert (
        _reconcile_execution_with_lease(
            store=store,
            journal=journal,
            handle=h_r1,
            lease=l_r1,
            mid_recovery=False,
            worker_node_id="n2",
            target_error="err",
            failed_event_error="err",
            runs_root=runs_root,
            evidence_store=ev_store,
            now_iso=_utc_now(),
            on_cas_won=lambda: cas_won_spy.append(eid_race1),
        )
        is None
    )
    monkeypatch.setattr(store, "get_lease", real_get_lease)
    assert cas_won_spy == [] and journal.read_since(eid_race1, fencing_epoch=2) == []

    r_race2 = "run-20261229T000017Z-1717eeee"
    eid_race2 = _seed(store, status="running", external_ref="pid:999905", run_ids=(r_race2,))
    ev_dir_r2 = _open_unsealed_run(runs_root, ev_store, r_race2, execution_id=eid_race2)
    l_r2_start = store.acquire_lease(eid_race2, attempt_id="att-1", worker_node_id="n1")
    h_r2_start = store.get(eid_race2)
    assert h_r2_start is not None
    race2_calls = {"n": 0}

    def _bump_on_second_get_lease(target_eid: str):
        if target_eid == eid_race2:
            race2_calls["n"] += 1
            if race2_calls["n"] == 2:
                store.claim_recovery_lease(
                    eid_race2, expected_fencing_epoch=2, recovery_attempt_id="comp2", worker_node_id="n9"
                )
        return real_get_lease(target_eid)

    monkeypatch.setattr(store, "get_lease", _bump_on_second_get_lease)
    assert (
        _reconcile_execution_with_lease(
            store=store,
            journal=journal,
            handle=h_r2_start,
            lease=l_r2_start,
            mid_recovery=False,
            worker_node_id="n2",
            target_error="err",
            failed_event_error="err",
            runs_root=runs_root,
            evidence_store=ev_store,
            now_iso=_utc_now(),
        )
        is None
    )
    monkeypatch.setattr(store, "get_lease", real_get_lease)
    assert not (ev_dir_r2 / "manifest.json").exists()
    assert store.get(eid_race2).status == "running"  # type: ignore[union-attr] - stayed running
    with contextlib.closing(_ev_connect(ev_store.path)) as conn:
        assert conn.execute("SELECT manifest FROM provevi_runs WHERE run_id = ?", (r_race2,)).fetchone()[0] is None

    # 6b. Competing reconciler bumping epoch right before reconcile_started_effects() yields cleanly and does NOT abort
    #     the reconcile() loop for subsequent orphaned executions; FencedEpochError from journal.append_batch() too!
    eid_eff_fenced = _seed(store, status="running", external_ref="pid:999908")
    eid_eff_sibling = _seed(store, status="running", external_ref="pid:999909")
    store.acquire_lease(eid_eff_fenced, attempt_id="att-1", worker_node_id="n1")
    store.acquire_lease(eid_eff_sibling, attempt_id="att-1", worker_node_id="n1")
    real_rec_eff = store.reconcile_started_effects

    def _bump_before_rec_eff(target_eid: str, *, fencing_epoch: int):
        if target_eid == eid_eff_fenced:
            store.claim_recovery_lease(
                eid_eff_fenced,
                expected_fencing_epoch=fencing_epoch,
                recovery_attempt_id="comp-eff",
                worker_node_id="n9",
            )
        return real_rec_eff(target_eid, fencing_epoch=fencing_epoch)

    monkeypatch.setattr(store, "reconcile_started_effects", _bump_before_rec_eff)
    rec_loop_out = asyncio.run(orch.reconcile(predicate=lambda h: h.execution_id in {eid_eff_fenced, eid_eff_sibling}))
    monkeypatch.setattr(store, "reconcile_started_effects", real_rec_eff)
    assert [h.execution_id for h in rec_loop_out] == [eid_eff_sibling]
    assert store.get(eid_eff_fenced).status == "running"  # type: ignore[union-attr] - yielded to epoch 3
    assert store.get_lease(eid_eff_fenced).fencing_epoch == 3  # type: ignore[union-attr] - bumped by competitor
    assert store.get(eid_eff_sibling).status == "failed"  # type: ignore[union-attr] - sibling still recovered

    eid_j_fenced = _seed(store, status="running", external_ref="pid:999910")
    l_jf = store.acquire_lease(eid_j_fenced, attempt_id="att-1", worker_node_id="n1")
    h_jf = store.get(eid_j_fenced)
    assert h_jf is not None
    real_append_batch = journal.append_batch

    def _raise_fenced_batch(*args: Any, **kwargs: Any):
        raise ExecutionFencedError("stale epoch on journal")

    monkeypatch.setattr(journal, "append_batch", _raise_fenced_batch)
    assert (
        _reconcile_execution_with_lease(
            store=store,
            journal=journal,
            handle=h_jf,
            lease=l_jf,
            mid_recovery=False,
            worker_node_id="n2",
            target_error="err",
            failed_event_error="err",
            runs_root=runs_root,
            evidence_store=ev_store,
            now_iso=_utc_now(),
        )
        is None
    )
    monkeypatch.setattr(journal, "append_batch", real_append_batch)

    # 6c. LocalProcessOrchestrator.reconcile() epoch-guarded lease/token revocation: if epoch 3 resumes between
    #     asyncio.to_thread(_reconcile_execution_with_lease, ...) returning and reconcile() cleaning up, epoch-3
    #     SecretLeases and .control.token MUST be preserved untouched!
    eid_prec_race = _seed(store, status="running", external_ref="pid:999911")
    store.acquire_lease(eid_prec_race, attempt_id="att-1", worker_node_id="n1")
    ep3_p_sec = SecretLease(ref="env:P_REC_EP3", scheme="env", env_vars={"K": "V"}, expires_at="2099-01-01T00:00:00Z")
    ep3_p_tok = orch.work_dir / ".control_tokens" / f"{eid_prec_race}.control.token"
    real_p_rec = _reconcile_execution_with_lease

    def _p_rec_then_bump(**kw: Any):
        res = real_p_rec(**kw)
        if res is not None and res.execution_id == eid_prec_race:
            _, l3, _ = store.prepare_resume(eid_prec_race, worker_node_id="n3")
            assert l3.fencing_epoch == 3
            orch._leases[eid_prec_race] = [ep3_p_sec]
            ep3_p_tok.parent.mkdir(parents=True, exist_ok=True)
            ep3_p_tok.write_text("ep3-live-token", encoding="utf-8")
            orch._control_token_files[eid_prec_race] = ep3_p_tok
        return res

    rec_secrets = _TrackingSecretsManager()
    orch.secrets_manager = rec_secrets
    monkeypatch.setattr("provrun.orchestrator._reconcile_execution_with_lease", _p_rec_then_bump)
    prec_list = asyncio.run(orch.reconcile(predicate=lambda h: h.execution_id == eid_prec_race))
    monkeypatch.setattr("provrun.orchestrator._reconcile_execution_with_lease", real_p_rec)
    assert [h.execution_id for h in prec_list] == [eid_prec_race]
    assert "env:P_REC_EP3" not in rec_secrets.revoked and orch._leases.get(eid_prec_race) == [ep3_p_sec]
    assert ep3_p_tok.read_text(encoding="utf-8") == "ep3-live-token"
    orch._leases.pop(eid_prec_race, None)
    orch._control_token_files.pop(eid_prec_race, None)

    # 7. CLI `provr executions reconcile` seals BOTH local_process AND local_docker unsealed runs (with --runs AND
    #    with runs=None via SqliteStore.run_folder() fallback)!
    cli_runs = tmp_path / "cli_runs"
    cli_runs.mkdir()
    cli_ev_db = tmp_path / "cli_ev.db"
    cli_exec_db = tmp_path / "cli_exec.db"
    cli_ev_store = SqliteStore(cli_ev_db)
    cli_exec_store = SqliteExecutionStore(cli_exec_db)
    r_cli = "run-20261229T000018Z-1818ffff"
    eid_cli = _seed(cli_exec_store, status="running", external_ref="pid:999906", run_ids=(r_cli,))
    cli_ev_dir = _open_unsealed_run(cli_runs, cli_ev_store, r_cli, execution_id=eid_cli)
    cli_exec_store.acquire_lease(eid_cli, attempt_id="att-1", worker_node_id="n1")
    # Also seed a crashed LocalDockerOrchestrator execution with its own unsealed provevi run!
    r_cli_docker = "run-20261229T000019Z-1919dddd"
    eid_cli_docker = _seed(
        cli_exec_store,
        status="running",
        orchestrator_name="local_docker",
        topology="single_container",
        external_ref="docker:dead-ctr",
        run_ids=(r_cli_docker,),
    )
    cli_docker_ev_dir = _open_unsealed_run(cli_runs, cli_ev_store, r_cli_docker, execution_id=eid_cli_docker)
    cli_exec_store.acquire_lease(eid_cli_docker, attempt_id="att-1", worker_node_id="n1")
    # Stub only Docker CLI subprocess helpers so LocalDockerOrchestrator.reconcile() itself runs end-to-end!
    monkeypatch.setattr(
        "provrun.docker_orchestrator.LocalDockerOrchestrator._list_live_container_eids",
        lambda self: set(),
    )
    monkeypatch.setattr(
        "provrun.docker_orchestrator.LocalDockerOrchestrator._cleanup_orphan_sidecars_and_networks",
        lambda self, **_kw: None,
    )
    monkeypatch.setattr(
        "provrun.docker_orchestrator.LocalDockerOrchestrator._stop_containers_by_label",
        lambda self, _eid: None,
    )
    monkeypatch.setattr(
        "provrun.docker_orchestrator.LocalDockerOrchestrator._remove_networks_by_label",
        lambda self, _eid: None,
    )
    rc = cmd_executions(
        SimpleNamespace(
            exec_cmd="reconcile",
            executions_db=str(cli_exec_db),
            store=f"sqlite:///{cli_ev_db}",
            runs=str(cli_runs),
            json=False,
        )
    )
    assert rc == 0
    assert cli_exec_store.get(eid_cli).status == "failed"  # type: ignore[union-attr] - reconciled by CLI
    assert (cli_ev_dir / "manifest.json").is_file()
    assert verify_run(cli_ev_dir.parent, store=cli_ev_store).ok
    assert cli_exec_store.get(eid_cli_docker).status == "failed"  # type: ignore[union-attr] - Docker reconciled by CLI
    assert (cli_docker_ev_dir / "manifest.json").is_file()
    assert verify_run(cli_docker_ev_dir.parent, store=cli_ev_store).ok

    # CLI `reconcile --store sqlite:///...` WITHOUT `--runs` falls back to SqliteStore.run_folder() and seals disk!
    custom_cli_runs = tmp_path / "custom_cli_runs"
    custom_cli_runs.mkdir()
    r_cli_noruns = "run-20261229T000020Z-2020aaaa"
    eid_cli_noruns = _seed(cli_exec_store, status="running", external_ref="pid:999907", run_ids=(r_cli_noruns,))
    cli_noruns_ev_dir = _open_unsealed_run(custom_cli_runs, cli_ev_store, r_cli_noruns, execution_id=eid_cli_noruns)
    cli_exec_store.acquire_lease(eid_cli_noruns, attempt_id="att-1", worker_node_id="n1")
    rc_noruns = cmd_executions(
        SimpleNamespace(
            exec_cmd="reconcile",
            executions_db=str(cli_exec_db),
            store=f"sqlite:///{cli_ev_db}",
            runs=None,
            json=True,
        )
    )
    assert rc_noruns == 0
    assert cli_exec_store.get(eid_cli_noruns).status == "failed"  # type: ignore[union-attr] - reconciled without --runs
    assert (cli_noruns_ev_dir / "manifest.json").is_file()
    assert verify_run(cli_noruns_ev_dir.parent, store=cli_ev_store).ok
    # Also verify CLI reconcile tolerates a missing sqlite --store file and default runs_root without failing.
    rc_missing_ev = cmd_executions(
        SimpleNamespace(
            exec_cmd="reconcile",
            executions_db=str(cli_exec_db),
            store=f"sqlite:///{tmp_path / 'does_not_exist.db'}",
            runs=None,
            json=True,
        )
    )
    assert rc_missing_ev == 0
