"""Stage 2 PR 2A-2c tests: single state-machine gate, epoch event seqs, and Stage 1 caller guards."""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import sqlite3
import sys
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from provrun import (
    EffectRecord,
    ExecutionFencedError,
    ExecutionHandle,
    ExecutionStore,
    LocalDockerOrchestrator,
    LocalFileJournalBackend,
    LocalProcessOrchestrator,
    SqliteExecutionReporter,
    SqliteExecutionStore,
    WaitRecord,
    flush_journal_outbox,
    new_execution_id,
)
from provrun.errors import ProvrunError, RunSettingError
from provui.internal_executions_api import internal_executions_api_router

from .conformance_durability import (  # noqa: F401 - collect extended durability conformance suite
    TestSqliteExecutionStoreDurabilityConformance,
)


def _seed(
    store: SqliteExecutionStore,
    *,
    status: str = "running",
    orchestrator_name: str = "local_process",
    topology: str = "subprocess",
    metadata: Mapping[str, Any] | None = None,
    run_ids: tuple[str, ...] = (),
    external_ref: str | None = None,
    event_log_path: str | None = None,
    execution_id: str | None = None,
) -> str:
    """Persist a test `ExecutionHandle` in `store` and return its `execution_id`."""
    eid = execution_id or new_execution_id()
    store.upsert(
        ExecutionHandle(
            execution_id=eid,
            kind="single_run",
            orchestrator_name=orchestrator_name,
            topology=topology,
            status=status,
            run_ids=run_ids,
            external_ref=external_ref,
            requested_by="alice",
            event_log_path=event_log_path,
            started_at="2020-01-01T00:00:00Z",
            metadata=dict(metadata or {}),
        )
    )
    return eid


def _make_wait(eid: str, wait_id: str = "w-1", *, fencing_epoch: int = 1, attempt_id: str = "att-1") -> WaitRecord:
    """Build a valid active `WaitRecord` for state-machine tests."""
    return WaitRecord(
        wait_id=wait_id,
        execution_id=eid,
        attempt_id=attempt_id,
        fencing_epoch=fencing_epoch,
        run_id="run-1",
        step_seq=1,
        kind="approval",
        prompt_text="Approve step?",
        response_schema_json='{"type": "object"}',
        requested_by_principal_id="u:alice",
        requested_by_actor="alice",
    )


def test_stage1_event_seq_atomic_migration_and_epoch_scoping(tmp_path: Path) -> None:
    """Opening a Stage 1 DB atomically migrates provrun_execution_event_seqs to (execution_id, fencing_epoch, seq)."""
    db_path = tmp_path / "stage1.db"
    eid = new_execution_id()
    with contextlib.closing(sqlite3.connect(str(db_path))) as conn:
        conn.executescript(
            """
            CREATE TABLE provrun_executions (
                execution_id TEXT PRIMARY KEY,
                kind TEXT NOT NULL,
                orchestrator_name TEXT NOT NULL,
                topology TEXT NOT NULL,
                status TEXT NOT NULL,
                run_ids_json TEXT NOT NULL,
                external_ref TEXT,
                requested_by TEXT NOT NULL,
                event_log_path TEXT,
                started_at TEXT,
                finished_at TEXT,
                exit_code INTEGER,
                result_json TEXT,
                error TEXT,
                metadata_json TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
            CREATE TABLE provrun_execution_event_seqs (
                execution_id TEXT NOT NULL,
                seq INTEGER NOT NULL,
                created_at TEXT NOT NULL,
                PRIMARY KEY (execution_id, seq)
            );
            """
        )
        conn.execute(
            """
            INSERT INTO provrun_executions (
                execution_id, kind, orchestrator_name, topology, status, run_ids_json,
                requested_by, metadata_json, updated_at
            ) VALUES (
                ?, 'single_run', 'local_process', 'subprocess', 'running', '[]',
                'alice', '{}', '2026-01-01T00:00:00Z'
            )
            """,
            (eid,),
        )
        conn.execute(
            "INSERT INTO provrun_execution_event_seqs (execution_id, seq, created_at) "
            "VALUES (?, 1, '2026-01-01T00:00:00Z')",
            (eid,),
        )
        conn.commit()

    store = SqliteExecutionStore(db_path)
    with contextlib.closing(store._connect()) as conn:
        cols = [r[1] for r in conn.execute("PRAGMA table_info(provrun_execution_event_seqs)").fetchall()]
        assert cols == ["execution_id", "fencing_epoch", "seq", "created_at"]
        migrated = conn.execute(
            "SELECT execution_id, fencing_epoch, seq FROM provrun_execution_event_seqs WHERE execution_id = ?",
            (eid,),
        ).fetchall()
        assert [(r["execution_id"], r["fencing_epoch"], r["seq"]) for r in migrated] == [(eid, 0, 1)]

    # Epoch 1 and epoch 2 deduplicate independently for the same seq=1, while stale epoch 1 is fenced after epoch 2.
    ev_log = tmp_path / "stream.jsonl"
    store.acquire_lease(eid, attempt_id="att-1", worker_node_id="n1")
    tok_epoch1 = store.mint_worker_token(eid, fencing_epoch=1)
    assert store.verify_worker_token(eid, tok_epoch1) is True
    assert store.append_events_batch(eid, [{"seq": 1, "msg": "e1"}], event_log_path=ev_log, fencing_epoch=1) == (
        1,
        0,
        "ok",
    )
    assert store.append_events_batch(eid, [{"seq": 1, "msg": "e1-dup"}], event_log_path=ev_log, fencing_epoch=1) == (
        0,
        1,
        "ok",
    )
    store.park_execution(eid)
    _, lease2, tok_epoch2 = store.prepare_resume(eid)
    assert lease2.fencing_epoch == 2
    assert store.verify_worker_token(eid, tok_epoch1) is False
    assert store.verify_worker_token(eid, tok_epoch2) is True
    store.claim_next_queued(orchestrator_name="local_process", max_concurrent=5)
    assert store.append_events_batch(eid, [{"seq": 1, "msg": "e1-stale"}], event_log_path=ev_log, fencing_epoch=1) == (
        0,
        0,
        "fenced_epoch_mismatch",
    )
    assert store.append_events_batch(eid, [{"seq": 1, "msg": "e2"}], event_log_path=ev_log, fencing_epoch=2) == (
        1,
        0,
        "ok",
    )
    lines = [json.loads(ln) for ln in ev_log.read_text(encoding="utf-8").splitlines()]
    assert [ln["msg"] for ln in lines] == ["e1", "e2"]


def test_state_machine_gate_full_rejection_matrix_and_shims(tmp_path: Path) -> None:
    """Exercise park/resume/report/mint/heartbeat/attach/claim/reconcilable/reporter/HTTP-API guards."""
    store = SqliteExecutionStore(tmp_path / "executions.db")

    # 1. ExecutionStore.update_status forwards optional flags + ABC stubs for park_execution / prepare_resume.
    seen_kwargs: list[dict[str, Any]] = []

    class _SpyStore(ExecutionStore):
        def upsert(self, handle: ExecutionHandle) -> None:
            return None

        def get(self, execution_id: str) -> ExecutionHandle | None:
            return None

        def list(
            self, *, status: str | None = None, kind: str | None = None, limit: int = 100
        ) -> list[ExecutionHandle]:
            return []

        def list_reconcilable(self, *, limit: int = 500) -> list[ExecutionHandle]:
            return []

        def count_running(self, *, orchestrator_name: str | None = None) -> int:
            return 0

        def find_by_run_id(self, run_id: str, *, kinds: Iterable[str] | None = None) -> ExecutionHandle | None:
            return None

        def attach_run_id(self, execution_id: str, run_id: str) -> ExecutionHandle | None:
            return None

        def mark_cancel_requested(self, execution_id: str) -> ExecutionHandle | None:
            return None

        def claim_next_queued(self, *, orchestrator_name: str, max_concurrent: int) -> ExecutionHandle | None:
            return None

        def transition_status(
            self, execution_id: str, status: str, **kwargs: Any
        ) -> tuple[ExecutionHandle | None, bool]:
            seen_kwargs.append(dict(kwargs))
            return None, False

        def append_event(self, event_log_path: str | Path, event: Mapping[str, Any]) -> None:
            return None

        def read_events(self, event_log_path: str | Path | None, *, offset: int = 0) -> list[dict[str, Any]]:
            return []

    spy = _SpyStore()
    spy.update_status("exec-1", "cancelled")
    assert "allow_from_parked" not in seen_kwargs[-1]
    assert "fencing_epoch" not in seen_kwargs[-1]
    assert "allow_recovering" not in seen_kwargs[-1]
    assert "require_no_lease" not in seen_kwargs[-1]
    spy.update_status(
        "exec-1",
        "cancelled",
        allow_from_parked=True,
        fencing_epoch=2,
        allow_recovering=True,
        require_no_lease=True,
    )
    assert seen_kwargs[-1]["allow_from_parked"] is True
    assert seen_kwargs[-1]["fencing_epoch"] == 2
    assert seen_kwargs[-1]["allow_recovering"] is True
    assert seen_kwargs[-1]["require_no_lease"] is True
    with pytest.raises(RunSettingError, match="cannot pass both fencing_epoch and require_no_lease"):
        store.transition_status("exec-1", "failed", fencing_epoch=1, require_no_lease=True)
    # transition_status merges and deduplicates run_ids while preserving order.
    eid_merge_rids = _seed(store, status="running", run_ids=("r1",))
    h_merged_rids, ok_merged_rids = store.transition_status(eid_merge_rids, "completed", run_ids=("r2", "r1"))
    assert ok_merged_rids is True and h_merged_rids is not None and h_merged_rids.run_ids == ("r1", "r2")
    with pytest.raises(NotImplementedError, match="does not implement prepare_resume"):
        spy.prepare_resume("exec-1")
    with pytest.raises(NotImplementedError, match="does not implement park_execution"):
        spy.park_execution("exec-1")

    # 2. park_execution validation & all rejection codes
    with pytest.raises(RunSettingError, match="target_status must be one of"):
        store.park_execution("exec-1", target_status="completed")
    with pytest.raises(RunSettingError, match="exit_code must be a 32-bit integer"):
        store.park_execution("exec-1", exit_code=True)
    with pytest.raises(RunSettingError, match="invalid run_id"):
        store.park_execution("exec-1", run_ids=["bad/id"])
    with pytest.raises(ProvrunError, match="not found"):
        store.park_execution("exec-missing")

    eid_term = _seed(store, status="completed")
    with pytest.raises(ExecutionFencedError, match="cannot park terminal"):
        store.park_execution(eid_term)

    eid_queued = _seed(store, status="queued")
    with pytest.raises(ExecutionFencedError, match="expected 'running'"):
        store.park_execution(eid_queued)

    eid_other_owner = _seed(store, status="running", run_ids=("run-owned",))
    eid_p = _seed(store, status="running")
    store.acquire_lease(eid_p, attempt_id="att-1", worker_node_id="n1")
    with pytest.raises(ExecutionFencedError, match="wait 'w-nope' is not active"):
        store.park_execution(eid_p, active_wait_id="w-nope")
    with pytest.raises(ExecutionFencedError, match="requires 'paused'"):
        store.park_execution(eid_p, target_status="waiting_human")
    with pytest.raises(ExecutionFencedError, match="fenced_epoch_mismatch"):
        store.park_execution(eid_p, fencing_epoch=9)
    with pytest.raises(ExecutionFencedError, match="run_id_owned_by_other_execution"):
        store.park_execution(eid_p, run_ids=["run-owned"])
    with pytest.raises(RunSettingError, match="finite JSON"):
        store.park_execution(eid_p, result={"v": float("nan")})

    # Blocking unsafe effect prevents park_execution
    store.upsert_effect(
        EffectRecord(
            effect_key=f"{eid_p}:unsafe",
            execution_id=eid_p,
            attempt_id="att-1",
            fencing_epoch=1,
            server_uri="mcp://s",
            tool_name="charge",
            semantics="unsafe_to_retry",
            status="started",
            request_sha256="a" * 64,
        )
    )
    with pytest.raises(ExecutionFencedError, match="cannot park execution"):
        store.park_execution(eid_p)

    # Mid-recovery blocks park_execution, mint_worker_token, transition_status (even with fencing_epoch=None),
    # and claim_next_queued.
    rec_l, won = store.claim_recovery_lease(
        eid_p, expected_fencing_epoch=1, recovery_attempt_id="rec-1", worker_node_id="n2"
    )
    assert won is True and rec_l is not None
    # list_reconcilable surfaces mid-recovery leases even if parked/queued_for_dispatch
    assert eid_p in [h.execution_id for h in store.list_reconcilable()]
    with pytest.raises(ExecutionFencedError, match="crash recovery is in progress"):
        store.park_execution(eid_p)
    with pytest.raises(ExecutionFencedError, match="while recovery is in progress"):
        store.mint_worker_token(eid_p)
    with pytest.raises(ExecutionFencedError, match="stale fencing_epoch"):
        store.mint_worker_token(eid_p, fencing_epoch=rec_l.fencing_epoch)
    _, ok_rec_block = store.transition_status(eid_p, "failed")
    assert ok_rec_block is False
    _, ok_rec_stale = store.transition_status(eid_p, "failed", fencing_epoch=1, allow_recovering=True)
    assert ok_rec_stale is False
    _, ok_rec_comp = store.transition_status(
        eid_p, "completed", fencing_epoch=rec_l.fencing_epoch, allow_recovering=True
    )
    assert ok_rec_comp is False
    # Reconcile started unsafe effect -> ambiguous; complete recovery
    store.reconcile_started_effects(eid_p, fencing_epoch=rec_l.fencing_epoch)
    store.mark_recovery_complete(eid_p, fencing_epoch=rec_l.fencing_epoch)
    # Completed still blocked by ambiguous effect
    _, ok_amb_comp = store.transition_status(eid_p, "completed", fencing_epoch=rec_l.fencing_epoch)
    assert ok_amb_comp is False

    # cancel_requested during park_execution atomically finalizes cancellation, cancels active wait, and enqueues outbox
    eid_canc = _seed(store, status="running")
    store.acquire_lease(eid_canc, attempt_id="att-1", worker_node_id="n1")
    store.open_wait(_make_wait(eid_canc, wait_id="w-canc"))
    store.mark_cancel_requested(eid_canc)
    with pytest.raises(ExecutionFencedError, match="cancellation was requested"):
        store.park_execution(eid_canc)
    h_canc = store.get(eid_canc)
    assert h_canc is not None and h_canc.status == "cancelled" and h_canc.metadata.get("recoverable") is False
    w_canc_after = store.get_wait("w-canc")
    assert w_canc_after is not None and w_canc_after.status == "cancelled"
    out_j = LocalFileJournalBackend(tmp_path / "j_canc")
    assert flush_journal_outbox(store, out_j, execution_id=eid_canc) == 2
    assert [r.event_type for r in out_j.read_since(eid_canc, fencing_epoch=1)] == ["wait_opened", "execution_cancelled"]

    # 3. prepare_resume rejection matrix (all statuses, started unsafe_to_retry, ambiguous, cancel_requested,
    #    mid-recovery, and no-lease resume).
    with pytest.raises(ProvrunError, match="not found"):
        store.prepare_resume("exec-missing")
    for bad_st in ("queued", "running", "completed", "cancelled", "failed"):
        eid_bad = _seed(store, status=bad_st)
        with pytest.raises(ExecutionFencedError, match=f"from status {bad_st!r}"):
            store.prepare_resume(eid_bad)

    eid_canc_res = _seed(store, status="paused", metadata={"cancel_requested": True})
    with pytest.raises(ExecutionFencedError, match="cancellation was requested"):
        store.prepare_resume(eid_canc_res)

    # Started unsafe_to_retry blocks prepare_resume
    eid_started_res = _seed(store, status="running")
    store.acquire_lease(eid_started_res, attempt_id="att-1", worker_node_id="n1")
    store.upsert_effect(
        EffectRecord(
            effect_key=f"{eid_started_res}:unsafe",
            execution_id=eid_started_res,
            attempt_id="att-1",
            fencing_epoch=1,
            server_uri="mcp://s",
            tool_name="charge",
            semantics="unsafe_to_retry",
            status="started",
            request_sha256="b" * 64,
        )
    )
    store.upsert(ExecutionHandle(**{**(store.get(eid_started_res).__dict__), "status": "paused"}))  # type: ignore[union-attr] - exists
    with pytest.raises(ExecutionFencedError, match="started unsafe_to_retry effect"):
        store.prepare_resume(eid_started_res)

    # Mid-recovery blocks prepare_resume
    eid_mid_res = _seed(store, status="running")
    store.acquire_lease(eid_mid_res, attempt_id="att-1", worker_node_id="n1")
    store.claim_recovery_lease(eid_mid_res, expected_fencing_epoch=1, recovery_attempt_id="rec", worker_node_id="n2")
    store.upsert(ExecutionHandle(**{**(store.get(eid_mid_res).__dict__), "status": "paused"}))  # type: ignore[union-attr] - exists
    with pytest.raises(ExecutionFencedError, match="prior epoch recovery is unfinished"):
        store.prepare_resume(eid_mid_res)

    # Recoverable failed execution WITHOUT a prior lease creates epoch=2, attempt_index=2 and rotates shim token.
    eid_rec_fail = _seed(store, status="failed", metadata={"recoverable": True}, run_ids=("run-prev",))
    h_rf, l_rf, tok_rf = store.prepare_resume(eid_rec_fail)
    assert h_rf.status == "queued" and (l_rf.attempt_index, l_rf.fencing_epoch) == (2, 2)
    assert h_rf.metadata["parent_run_id"] == "run-prev" and "recoverable" not in h_rf.metadata
    assert store.verify_worker_token(eid_rec_fail, tok_rf) is True

    # 4. claim_next_queued excludes cancel_requested, mid-recovery, active_wait, and blocking unsafe effects
    orch_q = "queue_filter_orch"
    eid_q_canc = _seed(
        store, status="queued", orchestrator_name=orch_q, metadata={"queued_for_dispatch": 1, "cancel_requested": True}
    )
    eid_q_mid = _seed(store, status="queued", orchestrator_name=orch_q, metadata={"queued_for_dispatch": 1})
    store.acquire_lease(eid_q_mid, attempt_id="att-1", worker_node_id="n1")
    store.claim_recovery_lease(eid_q_mid, expected_fencing_epoch=1, recovery_attempt_id="rec", worker_node_id="n2")
    eid_q_wait = _seed(store, status="queued", orchestrator_name=orch_q, metadata={"queued_for_dispatch": 1})
    store.acquire_lease(eid_q_wait, attempt_id="att-1", worker_node_id="n1")
    store.open_wait(_make_wait(eid_q_wait, wait_id="w-q-block"))
    eid_q_eff = _seed(store, status="queued", orchestrator_name=orch_q, metadata={"queued_for_dispatch": 1})
    store.acquire_lease(eid_q_eff, attempt_id="att-1", worker_node_id="n1")
    store.upsert_effect(
        EffectRecord(
            effect_key=f"{eid_q_eff}:unsafe",
            execution_id=eid_q_eff,
            attempt_id="att-1",
            fencing_epoch=1,
            server_uri="mcp://s",
            tool_name="charge",
            semantics="unsafe_to_retry",
            status="started",
            request_sha256="c" * 64,
        )
    )
    eid_q_amb = _seed(store, status="queued", orchestrator_name=orch_q, metadata={"queued_for_dispatch": 1})
    store.acquire_lease(eid_q_amb, attempt_id="att-1", worker_node_id="n1")
    store.upsert_effect(
        EffectRecord(
            effect_key=f"{eid_q_amb}:amb",
            execution_id=eid_q_amb,
            attempt_id="att-1",
            fencing_epoch=1,
            server_uri="mcp://s",
            tool_name="charge",
            semantics="unsafe_to_retry",
            status="ambiguous",
            request_sha256="d" * 64,
        )
    )
    # list_reconcilable() mid-recovery LEFT JOIN surfaces queued_for_dispatch=1 rows undergoing recovery.
    assert eid_q_mid in [h.execution_id for h in store.list_reconcilable()]
    assert store.claim_next_queued(orchestrator_name=orch_q, max_concurrent=10) is None
    eid_q_ok = _seed(store, status="queued", orchestrator_name=orch_q, metadata={"queued_for_dispatch": 1})
    claimed_q = store.claim_next_queued(orchestrator_name=orch_q, max_concurrent=10)
    assert claimed_q is not None and claimed_q.execution_id == eid_q_ok
    assert eid_q_canc != claimed_q.execution_id

    # 5. heartbeat, attach_run_id_checked, append_events_batch, report_execution_status, reporter, and internal HTTP API
    eid_s = _seed(store, status="running", event_log_path=str(tmp_path / "shim.jsonl"))
    store.acquire_lease(eid_s, attempt_id="att-1", worker_node_id="n1")
    tok_s = store.mint_worker_token(eid_s, fencing_epoch=1)
    assert store.verify_worker_token(eid_s, tok_s) is True

    # Heartbeat with valid epoch updates lease TTL; stale epoch fenced; invalid lease_seconds raises RunSettingError.
    with pytest.raises(RunSettingError, match="lease_seconds"):
        store.heartbeat(eid_s, fencing_epoch=1, lease_seconds=-1.0)
    with contextlib.closing(store._connect()) as conn:
        conn.execute(
            "UPDATE provrun_worker_leases SET heartbeat_at = '2020-01-01T00:00:00Z', "
            "lease_expires_at = '2020-01-01T00:01:00Z' WHERE execution_id = ?",
            (eid_s,),
        )
    lease_before = store.get_lease(eid_s)
    assert lease_before is not None
    h_hb_ok, hb_ok, hb_reason = store.heartbeat(
        eid_s,
        external_ref=f"pid:{os.getpid()}",
        allow_host_pid_update=True,
        fencing_epoch=1,
        lease_seconds=120.0,
    )
    assert hb_ok is True and hb_reason == "ok" and h_hb_ok is not None and h_hb_ok.external_ref == f"pid:{os.getpid()}"
    lease_after = store.get_lease(eid_s)
    assert lease_after is not None
    assert lease_after.heartbeat_at > lease_before.heartbeat_at
    assert lease_after.lease_expires_at > lease_before.lease_expires_at
    _, hb_bad, hb_bad_r = store.heartbeat(eid_s, fencing_epoch=9)
    assert hb_bad is False and hb_bad_r == "fenced_epoch_mismatch"
    _, att_bad, att_bad_r = store.attach_run_id_checked(eid_s, "run-x1", fencing_epoch=9)
    assert att_bad is False and att_bad_r == "fenced_epoch_mismatch"

    # report_execution_status validation + parked routing + protected metadata stripping + blocking completion checks
    with pytest.raises(RunSettingError, match="reported status must be one of"):
        store.report_execution_status(eid_s, "running")
    with pytest.raises(RunSettingError, match="exit_code must be a 32-bit integer"):
        store.report_execution_status(eid_s, "failed", exit_code=True)
    with pytest.raises(RunSettingError, match="invalid run_id"):
        store.report_execution_status(eid_s, "failed", run_ids=["bad/id"])

    # Open active wait blocks completed via report_execution_status
    store.open_wait(_make_wait(eid_s, wait_id="w-shim-1"))
    _, rep_blk, rep_blk_r = store.report_execution_status(eid_s, "completed", fencing_epoch=1)
    assert rep_blk is False and rep_blk_r == "active_wait"
    _, rep_stale, rep_stale_r = store.report_execution_status(eid_s, "completed", fencing_epoch=9)
    assert rep_stale is False and rep_stale_r == "fenced_epoch_mismatch"
    _, rep_own, rep_own_r = store.report_execution_status(eid_s, "failed", run_ids=["run-owned"], fencing_epoch=1)
    assert rep_own is False and rep_own_r == "run_id_owned_by_other_execution"

    # Parked via report_execution_status strips protected keys and rejects parked/heartbeat/attach/append/mint.
    h_rep_park, rep_p_ok, rep_p_r = store.report_execution_status(
        eid_s,
        "waiting_human",
        fencing_epoch=1,
        metadata={"pause_reason": "need review", "note": "ok", "fencing_epoch": 999},
    )
    assert rep_p_ok is True and rep_p_r == "ok" and h_rep_park is not None and h_rep_park.status == "waiting_human"
    assert h_rep_park.metadata["fencing_epoch"] == 1 and h_rep_park.metadata["note"] == "ok"
    _, rep_p2_ok, rep_p2_r = store.report_execution_status(eid_s, "waiting_human", fencing_epoch=1)
    assert rep_p2_ok is False and rep_p2_r == "parked"
    _, rep_t_ok, rep_t_r = store.report_execution_status(eid_s, "completed", fencing_epoch=1)
    assert rep_t_ok is False and rep_t_r == "parked"
    _, hb_p, hb_pr = store.heartbeat(eid_s, fencing_epoch=1)
    assert hb_p is False and hb_pr == "parked"
    _, att_p, att_pr = store.attach_run_id_checked(eid_s, "run-p", fencing_epoch=1)
    assert att_p is False and att_pr == "parked"
    assert store.append_events_batch(eid_s, [{"seq": 1}], fencing_epoch=1) == (0, 0, "parked")
    with pytest.raises(ExecutionFencedError, match="parked execution"):
        store.mint_worker_token(eid_s)

    # SqliteExecutionReporter.append_events raises ExecutionFencedError on parked & fenced_epoch_mismatch
    reporter = SqliteExecutionReporter(store)
    with pytest.raises(ExecutionFencedError, match="parked"):
        reporter.append_events(eid_s, [{"seq": 1}])

    # Internal HTTP API POST /events returns 409 Conflict on parked (and fenced_epoch_mismatch)
    app = FastAPI()
    app.state.execution_store = store
    app.include_router(internal_executions_api_router())
    client = TestClient(app)
    resp = client.post(
        f"/api/v1/internal/executions/{eid_s}/events",
        headers={"Authorization": f"Bearer {tok_s}"},
        json={"events": [{"seq": 1, "type": "progress"}]},
    )
    assert resp.status_code == 409 and "parked" in resp.json()["detail"]

    # report_execution_status cancel on running row strips protected keys, cancels active wait, and enqueues outbox
    eid_rep_c = _seed(store, status="running")
    store.acquire_lease(eid_rep_c, attempt_id="att-1", worker_node_id="n1")
    store.open_wait(_make_wait(eid_rep_c, wait_id="w-rep-c"))
    with pytest.raises(RunSettingError, match="finite JSON"):
        store.report_execution_status(eid_rep_c, "failed", result={"bad": float("inf")}, fencing_epoch=1)
    h_rc, rc_ok, rc_r = store.report_execution_status(
        eid_rep_c,
        "cancelled",
        error="user stop",
        metadata={"keep": "yes", "cancel_requested": False, "fencing_epoch": 999},
        fencing_epoch=1,
    )
    assert rc_ok is True and rc_r == "ok" and h_rc is not None and h_rc.status == "cancelled"
    assert h_rc.metadata["keep"] == "yes" and h_rc.metadata["fencing_epoch"] == 1
    assert store.get_wait("w-rep-c").status == "cancelled"  # type: ignore[union-attr] - exists
    assert any(e.record.event_type == "execution_cancelled" for e in store.list_pending_outbox(eid_rep_c))

    # report_execution_status parked path rejects cancel_requested without finalizing cancellation
    eid_rep_pc = _seed(store, status="running")
    store.acquire_lease(eid_rep_pc, attempt_id="att-1", worker_node_id="n1")
    store.mark_cancel_requested(eid_rep_pc)
    _, rpc_ok, rpc_r = store.report_execution_status(eid_rep_pc, "paused", fencing_epoch=1)
    assert rpc_ok is False and rpc_r == "cancel_requested"
    assert store.get(eid_rep_pc).status == "running"  # type: ignore[union-attr] - exists

    # report_execution_status not_found / terminal / non-finite park JSON
    assert store.report_execution_status("exec-missing", "failed") == (None, False, "not_found")
    assert store.report_execution_status(eid_term, "failed")[1:] == (False, "terminal")
    assert eid_other_owner != eid_term


def test_stage1_orchestrators_reconcile_and_cancel_parked_and_fenced(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Both LocalProcessOrchestrator and LocalDockerOrchestrator fence reconcile() and cleanly cancel parked rows."""
    store = SqliteExecutionStore(tmp_path / "executions.db")

    # 1. LocalProcessOrchestrator: clean-lease reconcile (cancel_requested False/True), mid-recovery skip, parked cancel
    proc_orch = LocalProcessOrchestrator(store=store, work_dir=tmp_path / "proc_work")

    eid_p_fail = _seed(
        store,
        status="running",
        orchestrator_name=proc_orch.name,
        external_ref="pid:999999",
        event_log_path=str(tmp_path / "p_fail.jsonl"),
    )
    store.acquire_lease(eid_p_fail, attempt_id="att-1", worker_node_id="n1")

    eid_p_canc = _seed(
        store,
        status="running",
        orchestrator_name=proc_orch.name,
        external_ref="pid:999998",
        event_log_path=str(tmp_path / "p_canc.jsonl"),
    )
    store.acquire_lease(eid_p_canc, attempt_id="att-1", worker_node_id="n1")
    store.mark_cancel_requested(eid_p_canc)

    eid_p_mid = _seed(store, status="running", orchestrator_name=proc_orch.name, external_ref="pid:999997")
    store.acquire_lease(eid_p_mid, attempt_id="att-1", worker_node_id="n1")
    store.claim_recovery_lease(eid_p_mid, expected_fencing_epoch=1, recovery_attempt_id="rec", worker_node_id="n2")

    eid_p_dispatch_q = _seed(
        store,
        status="queued",
        orchestrator_name=proc_orch.name,
        metadata={"queued_for_dispatch": 1},
    )

    # LocalProcessOrchestrator TOCTOU: clean epoch-2 bump AND lease=None -> lease=1 both abort reconcile().
    eid_p_toctou_ep = _seed(
        store,
        status="running",
        orchestrator_name=proc_orch.name,
        external_ref="pid:999996",
        event_log_path=str(tmp_path / "p_toctou_ep.jsonl"),
    )
    store.acquire_lease(eid_p_toctou_ep, attempt_id="att-1", worker_node_id="n1")
    eid_p_toctou_nl = _seed(
        store,
        status="running",
        orchestrator_name=proc_orch.name,
        external_ref="pid:999995",
        event_log_path=str(tmp_path / "p_toctou_nl.jsonl"),
    )

    real_trans_proc = store.transition_status

    def _racing_proc_trans(eid: str, status: str, **kw: Any) -> tuple[ExecutionHandle | None, bool]:
        if eid == eid_p_toctou_ep:
            # Compete against the reconciler's recovery epoch (epoch 2 -> epoch 3) right before transition_status().
            store.claim_recovery_lease(
                eid_p_toctou_ep, expected_fencing_epoch=2, recovery_attempt_id="r-p", worker_node_id="n9"
            )
            store.mark_recovery_complete(eid_p_toctou_ep, fencing_epoch=3)
        elif eid == eid_p_toctou_nl:
            store.acquire_lease(eid_p_toctou_nl, attempt_id="att-race", worker_node_id="n9")
        return real_trans_proc(eid, status, **kw)

    monkeypatch.setattr("provrun.orchestrator._is_handle_pid_alive", lambda _h: False)
    monkeypatch.setattr(store, "transition_status", _racing_proc_trans)
    reconciled_p = asyncio.run(proc_orch.reconcile())
    monkeypatch.setattr(store, "transition_status", real_trans_proc)
    rec_p_ids = {h.execution_id: h.status for h in reconciled_p}
    assert rec_p_ids == {eid_p_fail: "failed", eid_p_canc: "cancelled", eid_p_mid: "failed"}
    mid_lease_p = store.get_lease(eid_p_mid)
    assert mid_lease_p is not None and mid_lease_p.recovered_from_epoch == mid_lease_p.fencing_epoch
    assert store.get(eid_p_dispatch_q).status == "queued"  # type: ignore[union-attr] - skipped dispatch queue
    assert store.get(eid_p_toctou_ep).status == "running"  # type: ignore[union-attr] - fenced clean epoch 3
    assert store.get_lease(eid_p_toctou_ep).fencing_epoch == 3  # type: ignore[union-attr] - lease at epoch 3
    assert not (tmp_path / "p_toctou_ep.jsonl").exists()
    assert store.get(eid_p_toctou_nl).status == "running"  # type: ignore[union-attr] - fenced require_no_lease
    assert store.get_lease(eid_p_toctou_nl).fencing_epoch == 1  # type: ignore[union-attr] - acquired epoch 1
    assert not (tmp_path / "p_toctou_nl.jsonl").exists()

    # Cancelling parked executions (both in_process paused and subprocess waiting_human) succeeds cleanly!
    eid_p_park_inproc = _seed(
        store,
        status="running",
        orchestrator_name=proc_orch.name,
        topology="in_process",
        event_log_path=str(tmp_path / "p_park_inproc.jsonl"),
    )
    store.acquire_lease(eid_p_park_inproc, attempt_id="att-1", worker_node_id="n1")
    store.park_execution(eid_p_park_inproc, reason="manual pause")
    cancelled_inproc = asyncio.run(proc_orch.cancel(eid_p_park_inproc))
    assert cancelled_inproc.status == "cancelled"

    eid_p_park_wh = _seed(
        store,
        status="running",
        orchestrator_name=proc_orch.name,
        topology="subprocess",
        event_log_path=str(tmp_path / "p_park_wh.jsonl"),
    )
    store.acquire_lease(eid_p_park_wh, attempt_id="att-1", worker_node_id="n1")
    store.open_wait(_make_wait(eid_p_park_wh, wait_id="w-p-cancel"))
    store.park_execution(eid_p_park_wh)
    cancelled_wh = asyncio.run(proc_orch.cancel(eid_p_park_wh))
    assert cancelled_wh.status == "cancelled"
    assert store.get_wait("w-p-cancel").status == "cancelled"  # type: ignore[union-attr] - cancelled wait
    assert any(
        e.record.event_type == "execution_cancelled" and e.record.fencing_epoch == 1
        for e in store.list_pending_outbox(eid_p_park_wh)
    )

    # 2. LocalDockerOrchestrator: clean-lease reconcile (cancel_requested False & True), mid-recovery skip,
    #    TOCTOU fenced transition aborts BEFORE container/network teardown, and cancel() handles parked rows!
    docker_orch = LocalDockerOrchestrator(store=store, work_dir=tmp_path / "docker_work")
    stopped_eids: list[str] = []
    removed_net_eids: list[str] = []
    monkeypatch.setattr(docker_orch, "_list_live_container_eids", lambda: set())
    monkeypatch.setattr(docker_orch, "_stop_containers_by_label", lambda eid: stopped_eids.append(eid))
    monkeypatch.setattr(docker_orch, "_remove_networks_by_label", lambda eid: removed_net_eids.append(eid))
    monkeypatch.setattr(docker_orch, "_sweep_orphan_resources", lambda **_kw: None)

    eid_d_fail = _seed(
        store,
        status="running",
        orchestrator_name=docker_orch.name,
        topology="single_container",
        event_log_path=str(tmp_path / "d_fail.jsonl"),
    )
    store.acquire_lease(eid_d_fail, attempt_id="att-1", worker_node_id="n1")

    eid_d_canc = _seed(
        store,
        status="running",
        orchestrator_name=docker_orch.name,
        topology="single_container",
        event_log_path=str(tmp_path / "d_canc.jsonl"),
    )
    store.acquire_lease(eid_d_canc, attempt_id="att-1", worker_node_id="n1")
    store.mark_cancel_requested(eid_d_canc)

    eid_d_mid = _seed(store, status="running", orchestrator_name=docker_orch.name, topology="single_container")
    store.acquire_lease(eid_d_mid, attempt_id="att-1", worker_node_id="n1")
    store.claim_recovery_lease(eid_d_mid, expected_fencing_epoch=1, recovery_attempt_id="rec", worker_node_id="n2")

    eid_d_toctou = _seed(
        store,
        status="running",
        orchestrator_name=docker_orch.name,
        topology="single_container",
        event_log_path=str(tmp_path / "d_toctou.jsonl"),
    )
    store.acquire_lease(eid_d_toctou, attempt_id="att-1", worker_node_id="n1")
    eid_d_toctou_nl = _seed(
        store,
        status="running",
        orchestrator_name=docker_orch.name,
        topology="single_container",
        event_log_path=str(tmp_path / "d_toctou_nl.jsonl"),
    )

    # Simulate TOCTOU: eid_d_toctou loses recovery CAS to a competing epoch-2 bump BEFORE container teardown,
    # and eid_d_toctou_nl acquires epoch 1 right before unleased transition_status(require_no_lease=True).
    real_claim_d = store.claim_recovery_lease
    real_trans = store.transition_status

    def _racing_claim_d(eid: str, **kw: Any):
        if eid == eid_d_toctou:
            real_claim_d(eid_d_toctou, expected_fencing_epoch=1, recovery_attempt_id="r", worker_node_id="n9")
            store.mark_recovery_complete(eid_d_toctou, fencing_epoch=2)
        return real_claim_d(eid, **kw)

    def _racing_trans(eid: str, status: str, **kw: Any) -> tuple[ExecutionHandle | None, bool]:
        if eid == eid_d_toctou_nl:
            store.acquire_lease(eid_d_toctou_nl, attempt_id="att-race", worker_node_id="n9")
        return real_trans(eid, status, **kw)

    monkeypatch.setattr(store, "claim_recovery_lease", _racing_claim_d)
    monkeypatch.setattr(store, "transition_status", _racing_trans)
    reconciled_d = asyncio.run(docker_orch.reconcile(grace_seconds=0.0))
    monkeypatch.setattr(store, "claim_recovery_lease", real_claim_d)
    monkeypatch.setattr(store, "transition_status", real_trans)
    rec_d_ids = {h.execution_id: h.status for h in reconciled_d}
    assert rec_d_ids == {eid_d_fail: "failed", eid_d_canc: "cancelled", eid_d_mid: "failed"}
    mid_lease_d = store.get_lease(eid_d_mid)
    assert mid_lease_d is not None and mid_lease_d.recovered_from_epoch == mid_lease_d.fencing_epoch
    assert store.get(eid_d_toctou).status == "running"  # type: ignore[union-attr] - fenced clean epoch 2
    assert store.get_lease(eid_d_toctou).fencing_epoch == 2  # type: ignore[union-attr] - clean epoch 2
    assert not (tmp_path / "d_toctou.jsonl").exists()
    assert store.get(eid_d_toctou_nl).status == "running"  # type: ignore[union-attr] - fenced require_no_lease
    assert store.get_lease(eid_d_toctou_nl).fencing_epoch == 1  # type: ignore[union-attr] - acquired epoch 1
    assert not (tmp_path / "d_toctou_nl.jsonl").exists()
    # Container/network teardown ran ONLY for the reconciled rows, NEVER for either fenced TOCTOU row!
    assert set(stopped_eids) == {eid_d_fail, eid_d_canc, eid_d_mid}
    assert set(removed_net_eids) == {eid_d_fail, eid_d_canc, eid_d_mid}

    # Docker cancel() cleanly cancels a parked waiting_human execution and its active wait.
    eid_d_park = _seed(
        store,
        status="running",
        orchestrator_name=docker_orch.name,
        topology="single_container",
        event_log_path=str(tmp_path / "d_park.jsonl"),
    )
    store.acquire_lease(eid_d_park, attempt_id="att-1", worker_node_id="n1")
    store.open_wait(_make_wait(eid_d_park, wait_id="w-d-cancel"))
    store.park_execution(eid_d_park)
    d_cancelled = asyncio.run(docker_orch.cancel(eid_d_park))
    assert d_cancelled.status == "cancelled"
    assert store.get_wait("w-d-cancel").status == "cancelled"  # type: ignore[union-attr] - cancelled wait

    # 3. Additional edge-case coverage: respect_cancel_requested, clean mid-recovery completion block,
    #    parked-with-recovery-lease reconcile skip, legacy store without get_lease(), and cancel TOCTOU races.
    eid_rcr = _seed(store, status="running")
    store.acquire_lease(eid_rcr, attempt_id="att-1", worker_node_id="n1")
    store.open_wait(_make_wait(eid_rcr, wait_id="w-rcr"))
    store.mark_cancel_requested(eid_rcr)
    h_rcr, ok_rcr = store.transition_status(eid_rcr, "completed", respect_cancel_requested=True)
    assert ok_rcr is True and h_rcr is not None and h_rcr.status == "cancelled"
    assert h_rcr.finished_at is not None and h_rcr.metadata.get("recoverable") is False
    assert store.get_wait("w-rcr").status == "cancelled"  # type: ignore[union-attr] - cancelled wait
    assert any(
        e.record.event_type == "execution_cancelled" and e.record.fencing_epoch == 1
        for e in store.list_pending_outbox(eid_rcr)
    )

    # Clean mid-recovery row (no waits, no unsafe effects) still blocks completed via _blocking_completion_reason.
    eid_rec_only = _seed(store, status="running")
    store.acquire_lease(eid_rec_only, attempt_id="att-1", worker_node_id="n1")
    rec_only_l, rec_only_won = store.claim_recovery_lease(
        eid_rec_only, expected_fencing_epoch=1, recovery_attempt_id="rec-only", worker_node_id="n2"
    )
    assert rec_only_won is True and rec_only_l is not None
    _, ok_rec_only = store.transition_status(
        eid_rec_only, "completed", fencing_epoch=rec_only_l.fencing_epoch, allow_recovering=True
    )
    assert ok_rec_only is False
    _, rep_rec_ok, rep_rec_reason = store.report_execution_status(
        eid_rec_only, "paused", fencing_epoch=rec_only_l.fencing_epoch
    )
    assert rep_rec_ok is False and rep_rec_reason == "recovery_in_progress"

    # Parked row with active recovery lease is returned by list_reconcilable() and finished by reconcile().
    eid_p_park_rec = _seed(store, status="running", orchestrator_name=proc_orch.name, external_ref="pid:999990")
    store.acquire_lease(eid_p_park_rec, attempt_id="att-1", worker_node_id="n1")
    store.claim_recovery_lease(eid_p_park_rec, expected_fencing_epoch=1, recovery_attempt_id="r", worker_node_id="n2")
    p_row = store.get(eid_p_park_rec)
    assert p_row is not None
    store.upsert(ExecutionHandle(**{**p_row.__dict__, "status": "paused"}))
    assert eid_p_park_rec in [h.execution_id for h in store.list_reconcilable()]
    rec_p_park = asyncio.run(proc_orch.reconcile(predicate=lambda h: h.execution_id == eid_p_park_rec))
    assert [h.execution_id for h in rec_p_park] == [eid_p_park_rec] and rec_p_park[0].status == "failed"

    eid_d_park_rec = _seed(store, status="running", orchestrator_name=docker_orch.name, topology="single_container")
    store.acquire_lease(eid_d_park_rec, attempt_id="att-1", worker_node_id="n1")
    store.claim_recovery_lease(eid_d_park_rec, expected_fencing_epoch=1, recovery_attempt_id="r", worker_node_id="n2")
    d_row = store.get(eid_d_park_rec)
    assert d_row is not None
    store.upsert(ExecutionHandle(**{**d_row.__dict__, "status": "paused"}))
    rec_d_park = asyncio.run(
        docker_orch.reconcile(predicate=lambda h: h.execution_id == eid_d_park_rec, grace_seconds=0.0)
    )
    assert [h.execution_id for h in rec_d_park] == [eid_d_park_rec] and rec_d_park[0].status == "failed"

    # Legacy ExecutionStore subclass without get_lease() falls back cleanly in both Stage 1 reconcile() methods.
    class _LegacyStoreProxy(SqliteExecutionStore):
        def get_lease(self, execution_id: str):  # type: ignore[override]
            raise NotImplementedError("legacy store")

    legacy_store = _LegacyStoreProxy(tmp_path / "legacy_exec.db")
    legacy_proc = LocalProcessOrchestrator(store=legacy_store, work_dir=tmp_path / "lproc")
    eid_lp = _seed(legacy_store, status="running", orchestrator_name=legacy_proc.name, external_ref="pid:999981")
    assert [h.execution_id for h in asyncio.run(legacy_proc.reconcile())] == [eid_lp]

    legacy_docker = LocalDockerOrchestrator(store=legacy_store, work_dir=tmp_path / "ldocker")
    monkeypatch.setattr(legacy_docker, "_list_live_container_eids", lambda: set())
    monkeypatch.setattr(legacy_docker, "_stop_containers_by_label", lambda _eid: None)
    monkeypatch.setattr(legacy_docker, "_remove_networks_by_label", lambda _eid: None)
    monkeypatch.setattr(legacy_docker, "_sweep_orphan_resources", lambda **_kw: None)
    eid_ld = _seed(legacy_store, status="running", orchestrator_name=legacy_docker.name, topology="single_container")
    assert [h.execution_id for h in asyncio.run(legacy_docker.reconcile(grace_seconds=0.0))] == [eid_ld]

    # LocalProcessOrchestrator.cancel() race: parked row transitions to terminal before cancel commits.
    eid_race_term = _seed(store, status="running", orchestrator_name=proc_orch.name)
    store.acquire_lease(eid_race_term, attempt_id="att-1", worker_node_id="n1")
    store.park_execution(eid_race_term)
    real_trans_p = store.transition_status

    def _race_park_to_term(eid: str, status: str, **kw: Any) -> tuple[ExecutionHandle | None, bool]:
        if eid == eid_race_term and kw.get("allow_from_parked"):
            t_row = store.get(eid_race_term)
            assert t_row is not None
            store.upsert(ExecutionHandle(**{**t_row.__dict__, "status": "completed"}))
        return real_trans_p(eid, status, **kw)

    monkeypatch.setattr(store, "transition_status", _race_park_to_term)
    assert asyncio.run(proc_orch.cancel(eid_race_term)).status == "completed"
    monkeypatch.setattr(store, "transition_status", real_trans_p)

    # LocalProcessOrchestrator.cancel() race: parked row resumes to running, then re-parks before final cancel retry.
    eid_race_repark = _seed(store, status="running", orchestrator_name=proc_orch.name, external_ref="pid:999982")
    store.acquire_lease(eid_race_repark, attempt_id="att-1", worker_node_id="n1")
    store.park_execution(eid_race_repark)
    race_calls = {"n": 0}

    def _race_park_resume_repark(eid: str, status: str, **kw: Any) -> tuple[ExecutionHandle | None, bool]:
        if eid == eid_race_repark:
            race_calls["n"] += 1
            if race_calls["n"] == 1:
                r_row = store.get(eid_race_repark)
                assert r_row is not None
                store.upsert(ExecutionHandle(**{**r_row.__dict__, "status": "running"}))
            elif race_calls["n"] == 2 and not kw.get("allow_from_parked"):
                r_row = store.get(eid_race_repark)
                assert r_row is not None
                store.upsert(ExecutionHandle(**{**r_row.__dict__, "status": "paused"}))
        return real_trans_p(eid, status, **kw)

    monkeypatch.setattr(store, "transition_status", _race_park_resume_repark)
    assert asyncio.run(proc_orch.cancel(eid_race_repark)).status == "cancelled"
    monkeypatch.setattr(store, "transition_status", real_trans_p)

    # LocalDockerOrchestrator.cancel() race: running row parks right before cancel's transition_status -> retry wins.
    eid_d_race = _seed(store, status="running", orchestrator_name=docker_orch.name, topology="single_container")
    store.acquire_lease(eid_d_race, attempt_id="att-1", worker_node_id="n1")
    d_race_done = {"parked": False}

    def _race_docker_park(eid: str, status: str, **kw: Any) -> tuple[ExecutionHandle | None, bool]:
        if eid == eid_d_race and not d_race_done["parked"] and not kw.get("allow_from_parked"):
            d_race_done["parked"] = True
            d_r = store.get(eid_d_race)
            assert d_r is not None
            store.upsert(ExecutionHandle(**{**d_r.__dict__, "status": "paused"}))
        return real_trans_p(eid, status, **kw)

    monkeypatch.setattr(store, "transition_status", _race_docker_park)
    assert asyncio.run(docker_orch.cancel(eid_d_race)).status == "cancelled"
    monkeypatch.setattr(store, "transition_status", real_trans_p)

    # LocalProcessOrchestrator.cancel() active task and active subprocess parked-race branches.
    async def _run_active_task_and_proc_parked_cancel() -> None:
        # Active in_process task parks into waiting_human when cancelled; cancel() still finalizes to cancelled.
        eid_task_park = _seed(
            store,
            status="running",
            orchestrator_name=proc_orch.name,
            topology="in_process",
            event_log_path=str(tmp_path / "task_park.jsonl"),
        )
        store.acquire_lease(eid_task_park, attempt_id="att-1", worker_node_id="n1")
        store.open_wait(_make_wait(eid_task_park, wait_id="w-task-park"))

        async def _parking_task() -> None:
            try:
                await asyncio.sleep(30)
            except asyncio.CancelledError:
                store.park_execution(eid_task_park, active_wait_id="w-task-park")

        task = asyncio.create_task(_parking_task())
        await asyncio.sleep(0.02)
        proc_orch._tasks[eid_task_park] = task
        cancelled_task_h = await proc_orch.cancel(eid_task_park)
        assert cancelled_task_h.status == "cancelled"
        assert store.get_wait("w-task-park").status == "cancelled"  # type: ignore[union-attr] - cancelled wait

        # Active subprocess parks into waiting_human before its waiter completes; cancel() finalizes to cancelled.
        eid_proc_park = _seed(
            store,
            status="running",
            orchestrator_name=proc_orch.name,
            topology="subprocess",
            event_log_path=str(tmp_path / "proc_park.jsonl"),
        )
        store.acquire_lease(eid_proc_park, attempt_id="att-1", worker_node_id="n1")
        store.open_wait(_make_wait(eid_proc_park, wait_id="w-proc-park"))
        proc = await asyncio.create_subprocess_exec(
            sys.executable,
            "-c",
            "import signal, sys, time; signal.signal(signal.SIGTERM, lambda *_: sys.exit(0)); time.sleep(30)",
            start_new_session=True,
        )

        async def _parking_waiter() -> None:
            await proc.wait()
            # Clear cancel_requested so park_execution simulates a park committed right before SIGTERM arrived.
            r_cur = store.get(eid_proc_park)
            assert r_cur is not None
            clean_meta = {k: v for k, v in r_cur.metadata.items() if k != "cancel_requested"}
            store.upsert(ExecutionHandle(**{**r_cur.__dict__, "metadata": clean_meta}))
            store.park_execution(eid_proc_park, active_wait_id="w-proc-park")

        waiter = asyncio.create_task(_parking_waiter())
        proc_orch._procs[eid_proc_park] = proc
        proc_orch._proc_waiters[eid_proc_park] = waiter
        cancelled_proc_h = await proc_orch.cancel(eid_proc_park)
        assert cancelled_proc_h.status == "cancelled"
        assert store.get_wait("w-proc-park").status == "cancelled"  # type: ignore[union-attr] - cancelled wait

    asyncio.run(_run_active_task_and_proc_parked_cancel())
