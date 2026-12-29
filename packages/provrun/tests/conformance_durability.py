"""Shared durability conformance suite for `ExecutionStore` implementations.

Every Stage 2+ `ExecutionStore` backend (`SqliteExecutionStore` in Stage 2,
`PostgresExecutionStore` in Stage 5) should subclass
`ExecutionStoreDurabilityConformance` to verify identical fencing, recovery,
checkpoint, effect barrier, wait inbox, steering, session, and outbox semantics.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from pathlib import Path

import pytest

from provrun import (
    CheckpointRecord,
    EffectRecord,
    ExecutionFencedError,
    ExecutionHandle,
    ExecutionStore,
    JournalBackend,
    LocalFileJournalBackend,
    SessionRecord,
    SqliteExecutionStore,
    WaitRecord,
    flush_journal_outbox,
    new_execution_id,
)


def _seed_execution(store: ExecutionStore, *, status: str = "running", execution_id: str | None = None) -> str:
    """Create and persist a minimal `ExecutionHandle` for durability conformance tests."""
    eid = execution_id or new_execution_id()
    store.upsert(
        ExecutionHandle(
            execution_id=eid,
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status=status,
            requested_by="alice",
        )
    )
    return eid


class ExecutionStoreDurabilityConformance(ABC):
    """Reusable behavioral conformance tests for durability methods on `ExecutionStore`."""

    @abstractmethod
    def make_store(self, tmp_path: Path) -> ExecutionStore:  # Fresh ExecutionStore under test
        """Create a fresh `ExecutionStore` rooted in `tmp_path`."""

    def make_journal(self, tmp_path: Path) -> JournalBackend:  # Archive JournalBackend for outbox export
        """Create a fresh `JournalBackend` for outbox drain verification."""
        return LocalFileJournalBackend(tmp_path / "journal")

    def test_lease_recovery_and_epoch_fencing(self, tmp_path: Path) -> None:
        """Leases bump epochs on recovery CAS, block stale writers, and sync execution metadata."""
        store = self.make_store(tmp_path)
        eid = _seed_execution(store, status="running")

        lease1 = store.acquire_lease(eid, attempt_id="att-1", worker_node_id="node-a", lease_seconds=30.0)
        assert lease1.attempt_index == 1
        assert lease1.fencing_epoch == 1
        assert lease1.recovered_from_epoch == 1
        assert store.get_lease(eid) == lease1
        h1 = store.get(eid)
        assert h1 is not None
        assert h1.metadata["fencing_epoch"] == 1
        assert h1.metadata["recovered_from_epoch"] == 1
        assert h1.metadata["attempt_id"] == "att-1"

        renewed = store.renew_lease(eid, fencing_epoch=1, lease_seconds=60.0)
        assert renewed.fencing_epoch == 1
        assert renewed.lease_expires_at >= lease1.lease_expires_at

        with pytest.raises(ExecutionFencedError, match="lease renewal fenced"):
            store.renew_lease(eid, fencing_epoch=2)

        # CAS recovery takeover bumps epoch while leaving recovered_from_epoch behind until sealing completes.
        rec_lease, won1 = store.claim_recovery_lease(
            eid, expected_fencing_epoch=1, recovery_attempt_id="rec-1", worker_node_id="node-b"
        )
        assert won1 is True
        assert rec_lease is not None
        assert rec_lease.fencing_epoch == 2
        assert rec_lease.recovered_from_epoch == 1
        assert rec_lease.attempt_id == "rec-1"
        h_rec = store.get(eid)
        assert h_rec is not None
        assert h_rec.metadata["fencing_epoch"] == 2
        assert h_rec.metadata["recovered_from_epoch"] == 1
        assert h_rec.metadata["attempt_id"] == "rec-1"

        # Racing reconciler with stale epoch loses CAS.
        loser_lease, won2 = store.claim_recovery_lease(
            eid, expected_fencing_epoch=1, recovery_attempt_id="rec-stale", worker_node_id="node-c"
        )
        assert won2 is False
        assert loser_lease is not None
        assert loser_lease.fencing_epoch == 2

        # Mid-recovery blocks normal checkpoint writes and lease renewals (both stale lower epoch and current epoch).
        with pytest.raises(ExecutionFencedError, match="lease renewal fenced"):
            store.renew_lease(eid, fencing_epoch=1)
        with pytest.raises(ExecutionFencedError, match="lease renewal fenced"):
            store.renew_lease(eid, fencing_epoch=2)
        cp = CheckpointRecord(
            execution_id=eid,
            attempt_id="rec-1",
            step_seq=1,
            fencing_epoch=2,
            run_id="run-1",
            backend_kind="pydantic_ai",
        )
        with pytest.raises(ExecutionFencedError, match="checkpoint write fenced"):
            store.record_checkpoint(cp)

        assert store.mark_recovery_complete(eid, fencing_epoch=1) is False
        assert store.mark_recovery_complete(eid, fencing_epoch=2) is True
        assert store.mark_recovery_complete(eid, fencing_epoch=2) is False
        # After recovery completes, stale lower epoch 1 is fenced across ALL mutating writers while epoch 2 succeeds.
        with pytest.raises(ExecutionFencedError, match="lease renewal fenced"):
            store.renew_lease(eid, fencing_epoch=1)
        with pytest.raises(ExecutionFencedError, match="checkpoint write fenced"):
            store.record_checkpoint(CheckpointRecord(**{**cp.__dict__, "fencing_epoch": 1, "step_seq": 99}))
        with pytest.raises(ExecutionFencedError, match="effect write fenced"):
            store.upsert_effect(
                EffectRecord(
                    effect_key=f"{eid}:stale-ep1",
                    execution_id=eid,
                    attempt_id="att-1",
                    fencing_epoch=1,
                    server_uri="mcp://s",
                    tool_name="t",
                    semantics="at_least_once",
                    status="planned",
                    request_sha256="f" * 64,
                )
            )
        with pytest.raises(ExecutionFencedError, match="open_wait fenced"):
            store.open_wait(
                WaitRecord(
                    wait_id=f"{eid}-stale-w",
                    execution_id=eid,
                    attempt_id="att-1",
                    fencing_epoch=1,
                    run_id="run-1",
                    step_seq=99,
                    kind="approval",
                    prompt_text="Stale wait",
                    response_schema_json='{"type": "object"}',
                    requested_by_principal_id="u:a",
                    requested_by_actor="a",
                )
            )
        with pytest.raises(ExecutionFencedError, match="drain_steer_inbox fenced"):
            store.drain_steer_inbox(eid, attempt_id="att-1", fencing_epoch=1)
        renewed_ep2 = store.renew_lease(eid, fencing_epoch=2, lease_seconds=60.0)
        assert renewed_ep2.fencing_epoch == 2
        h_done_rec = store.get(eid)
        assert h_done_rec is not None
        assert h_done_rec.metadata["fencing_epoch"] == 2
        assert h_done_rec.metadata["recovered_from_epoch"] == 2

        cp_full = CheckpointRecord(
            execution_id=eid,
            attempt_id="rec-1",
            step_seq=1,
            fencing_epoch=2,
            run_id="run-1",
            backend_kind="pydantic_ai",
            messages_sha256="1" * 64,
            messages_uri="file:///host-only/messages-1.json",
            context_view_sha256="2" * 64,
            external_session_id="ext-sess-1",
            scratch_snapshot_uri="file:///host-only/scratch-1.tar",
            workspace_snapshot_uri="file:///host-only/workspace-1.tar",
            journal_seq=7,
        )
        saved_cp = store.record_checkpoint(cp_full)
        assert saved_cp.step_seq == 1
        fetched_cp = store.get_latest_checkpoint(eid)
        assert fetched_cp == saved_cp
        assert fetched_cp is not None
        assert fetched_cp.messages_sha256 == "1" * 64
        assert fetched_cp.messages_uri == "file:///host-only/messages-1.json"
        assert fetched_cp.context_view_sha256 == "2" * 64
        assert fetched_cp.external_session_id == "ext-sess-1"
        assert fetched_cp.scratch_snapshot_uri == "file:///host-only/scratch-1.tar"
        assert fetched_cp.workspace_snapshot_uri == "file:///host-only/workspace-1.tar"
        assert fetched_cp.journal_seq == 7
        cp2 = CheckpointRecord(
            execution_id=eid,
            attempt_id="rec-1",
            step_seq=2,
            fencing_epoch=2,
            run_id="run-1",
            backend_kind="pydantic_ai",
        )
        saved_cp2 = store.record_checkpoint(cp2)
        # Re-acquire on epoch 3 with step_seq=0 to verify ordering by (fencing_epoch, step_seq).
        store.upsert(
            ExecutionHandle(
                execution_id=eid,
                kind="single_run",
                orchestrator_name="local_process",
                topology="subprocess",
                status="queued",
                requested_by="alice",
            )
        )
        lease3 = store.acquire_lease(eid, attempt_id="att-3", worker_node_id="node-a")
        assert lease3.fencing_epoch == 3
        cp3 = CheckpointRecord(
            execution_id=eid,
            attempt_id="att-3",
            step_seq=0,
            fencing_epoch=3,
            run_id="run-2",
            backend_kind="pydantic_ai",
        )
        saved_cp3 = store.record_checkpoint(cp3)
        assert store.get_latest_checkpoint(eid) == saved_cp3
        assert store.list_checkpoints(eid) == [saved_cp, saved_cp2, saved_cp3]

    def test_effect_barrier_transitions_and_crash_reconciliation(self, tmp_path: Path) -> None:
        """Effect barriers enforce frozen immutability and mark started unsafe_to_retry effects ambiguous."""
        store = self.make_store(tmp_path)
        eid = _seed_execution(store, status="running")
        store.acquire_lease(eid, attempt_id="att-1", worker_node_id="node-a")

        unsafe_eff = EffectRecord(
            effect_key=f"{eid}:unsafe:1",
            execution_id=eid,
            attempt_id="att-1",
            fencing_epoch=1,
            server_uri="mcp://org/dom/env/billing/v1",
            tool_name="charge_card",
            semantics="unsafe_to_retry",
            status="started",
            request_sha256="a" * 64,
            grant_id="grant-1",
            grant_consumed=True,
        )
        safe_eff = EffectRecord(
            effect_key=f"{eid}:safe:1",
            execution_id=eid,
            attempt_id="att-1",
            fencing_epoch=1,
            server_uri="mcp://org/dom/env/search/v1",
            tool_name="lookup",
            semantics="idempotent_with_key",
            status="started",
            request_sha256="b" * 64,
        )
        done_eff = EffectRecord(
            effect_key=f"{eid}:done:1",
            execution_id=eid,
            attempt_id="att-1",
            fencing_epoch=1,
            server_uri="mcp://org/dom/env/search/v1",
            tool_name="lookup",
            semantics="idempotent_with_key",
            status="completed",
            request_sha256="c" * 64,
            response_sha256="d" * 64,
            response_uri="file:///host-only/effects/done-1.json",
        )
        planned_eff = EffectRecord(
            effect_key=f"{eid}:planned:1",
            execution_id=eid,
            attempt_id="att-1",
            fencing_epoch=1,
            server_uri="mcp://org/dom/env/search/v1",
            tool_name="lookup",
            semantics="idempotent_with_key",
            status="planned",
            request_sha256="e" * 64,
        )
        store.upsert_effect(unsafe_eff)
        store.upsert_effect(safe_eff)
        store.upsert_effect(planned_eff)
        persisted_done = store.upsert_effect(done_eff)
        # Identical replay of a completed effect is a no-op returning the stored record; mutating response_uri fails.
        assert store.upsert_effect(done_eff) == persisted_done
        fetched_done = store.get_effect(done_eff.effect_key)
        assert fetched_done == persisted_done
        assert fetched_done is not None and fetched_done.response_uri == "file:///host-only/effects/done-1.json"
        with pytest.raises(ExecutionFencedError, match="cannot overwrite completed effect"):
            store.upsert_effect(
                EffectRecord(**{**done_eff.__dict__, "response_uri": "file:///host-only/effects/other.json"})
            )
        assert len(store.list_effects(eid)) == 4
        assert len(store.list_effects(eid, status="started")) == 2

        # Crash recovery transitions started unsafe_to_retry -> ambiguous and safe -> failed without clobbering others.
        rec_lease, won = store.claim_recovery_lease(
            eid, expected_fencing_epoch=1, recovery_attempt_id="rec-1", worker_node_id="node-b"
        )
        assert won is True and rec_lease is not None
        ambiguous, failed = store.reconcile_started_effects(eid, fencing_epoch=rec_lease.fencing_epoch)
        assert [e.effect_key for e in ambiguous] == [unsafe_eff.effect_key]
        assert ambiguous[0].status == "ambiguous"
        assert [e.effect_key for e in failed] == [safe_eff.effect_key]
        assert failed[0].status == "failed"
        stored_safe = store.get_effect(safe_eff.effect_key)
        assert stored_safe is not None
        assert stored_safe.status == "failed"
        assert stored_safe.fencing_epoch == rec_lease.fencing_epoch
        stored_done = store.get_effect(done_eff.effect_key)
        assert stored_done is not None and stored_done.status == "completed"
        stored_planned = store.get_effect(planned_eff.effect_key)
        assert stored_planned is not None and stored_planned.status == "planned"

        assert store.mark_recovery_complete(eid, fencing_epoch=rec_lease.fencing_epoch) is True
        # Normal lifecycle: planned -> started -> completed, and retrying failed safe effect -> started -> completed.
        planned_started = store.upsert_effect(
            EffectRecord(
                **{
                    **planned_eff.__dict__,
                    "attempt_id": "rec-1",
                    "fencing_epoch": rec_lease.fencing_epoch,
                    "status": "started",
                }
            )
        )
        assert planned_started.status == "started"
        planned_done = store.upsert_effect(
            EffectRecord(**{**planned_started.__dict__, "status": "completed", "response_sha256": "1" * 64})
        )
        assert store.get_effect(planned_eff.effect_key) == planned_done

        safe_retried = store.upsert_effect(
            EffectRecord(
                **{
                    **stored_safe.__dict__,
                    "attempt_id": "rec-1",
                    "fencing_epoch": rec_lease.fencing_epoch,
                    "status": "started",
                }
            )
        )
        safe_done = store.upsert_effect(
            EffectRecord(**{**safe_retried.__dict__, "status": "completed", "response_sha256": "2" * 64})
        )
        assert store.get_effect(safe_eff.effect_key) == safe_done
        # Frozen ambiguous effect allows identical replay and refuses overwrite.
        amb_rec = ambiguous[0]
        assert store.upsert_effect(amb_rec) == amb_rec
        with pytest.raises(ExecutionFencedError, match="cannot overwrite ambiguous effect"):
            store.upsert_effect(EffectRecord(**{**amb_rec.__dict__, "status": "completed"}))

        # Ambiguous effect blocks re-acquiring a new lease on a queued execution.
        store.upsert(
            ExecutionHandle(
                execution_id=eid,
                kind="single_run",
                orchestrator_name="local_process",
                topology="subprocess",
                status="queued",
                requested_by="alice",
            )
        )
        with pytest.raises(ExecutionFencedError, match="ambiguous unsafe_to_retry effect"):
            store.acquire_lease(eid, attempt_id="att-2", worker_node_id="node-a")

    def test_waits_steer_sessions_and_outbox_flush(self, tmp_path: Path) -> None:
        """Waits enforce single-active uniqueness, non-body SSE events, steering, sessions, and outbox drain."""
        store = self.make_store(tmp_path)
        journal = self.make_journal(tmp_path)
        eid = _seed_execution(store, status="running")
        store.acquire_lease(eid, attempt_id="att-1", worker_node_id="node-a")

        wait = WaitRecord(
            wait_id="wait-1",
            execution_id=eid,
            attempt_id="att-1",
            fencing_epoch=1,
            run_id="run-1",
            step_seq=2,
            wait_key="policy:approve-deploy",
            kind="approval",
            prompt_text="Approve production deploy?",
            context_json='{"secret_hint": "do-not-leak"}',
            response_schema_json='{"type": "object"}',
            ui_doc_text="# Approve deploy",
            ui_doc_ast_json='{"nodes": [{"type": "heading", "text": "Approve deploy"}]}',
            ui_hints_json='{"layout": "compact"}',
            policy_rule="require_senior_approval",
            required_roles_json='["approver"]',
            forbid_self_approval=True,
            requested_by_principal_id="user:alice",
            requested_by_actor="alice",
            deadline_at="2099-01-01T00:00:00Z",
        )
        saved_wait, ev_seq1 = store.open_wait(
            wait,
            event_payload={
                "reason": "policy_gate",
                "wait_id": "spoofed-id",
                "prompt_text": "SECRET BODY",
            },
        )
        assert ev_seq1 >= 1
        fetched_wait = store.get_wait("wait-1")
        assert fetched_wait == saved_wait
        assert fetched_wait is not None
        assert fetched_wait.forbid_self_approval is True
        assert fetched_wait.policy_rule == "require_senior_approval"
        assert fetched_wait.ui_doc_text == "# Approve deploy"
        assert fetched_wait.ui_doc_ast_json == '{"nodes": [{"type": "heading", "text": "Approve deploy"}]}'
        assert fetched_wait.ui_hints_json == '{"layout": "compact"}'
        assert store.get_active_wait(eid) == saved_wait
        assert store.get_wait_by_key(eid, "policy:approve-deploy") == saved_wait
        assert len(store.list_waits(status="active", execution_id=eid, kind="approval")) == 1

        # Second concurrent active wait on the same execution fails closed.
        wait2 = WaitRecord(
            wait_id="wait-2",
            execution_id=eid,
            attempt_id="att-1",
            fencing_epoch=1,
            run_id="run-1",
            step_seq=3,
            kind="clarification",
            prompt_text="Second wait",
            response_schema_json='{"type": "object"}',
            requested_by_principal_id="user:alice",
            requested_by_actor="alice",
        )
        with pytest.raises(ExecutionFencedError, match="cannot open wait"):
            store.open_wait(wait2)

        # Wait event never leaks prompt_text or lets caller extras override authoritative wait_id.
        events = store.list_wait_events(after_seq=0)
        assert len(events) == 1
        assert events[0].event_type == "wait_opened"
        assert events[0].payload["wait_id"] == "wait-1"
        assert events[0].payload["reason"] == "policy_gate"
        assert "prompt_text" not in events[0].payload

        # Resolving once succeeds and emits wait_resolved; second caller sees won=False.
        res1, won1, ev_seq2 = store.resolve_wait(
            "wait-1",
            status="approved",
            decision="approved",
            response_json='{"ok": true}',
            resolved_by_principal_id="user:bob",
            resolved_by_actor="bob",
            grant_id="grant-9",
            now_iso="2026-12-28T00:00:00Z",
        )
        assert won1 is True and res1 is not None and res1.status == "approved"
        assert res1.decision == "approved"
        assert res1.response_json == '{"ok": true}'
        assert res1.resolved_by_principal_id == "user:bob"
        assert res1.resolved_by_actor == "bob"
        assert res1.grant_id == "grant-9"
        assert res1.resolved_at == "2026-12-28T00:00:00.000000Z"
        assert store.get_wait("wait-1") == res1
        assert ev_seq2 is not None and ev_seq2 > ev_seq1
        resolved_events = store.list_wait_events(after_seq=ev_seq1)
        assert len(resolved_events) == 1
        assert resolved_events[0].seq == ev_seq2
        assert resolved_events[0].event_type == "wait_resolved"
        assert resolved_events[0].payload["wait_id"] == "wait-1"
        assert resolved_events[0].payload["status"] == "approved"
        assert resolved_events[0].payload["decision"] == "approved"
        assert "prompt_text" not in resolved_events[0].payload
        assert "response_json" not in resolved_events[0].payload

        # Reusing (execution_id, wait_key) after resolution fails closed and leaves events/outbox clean.
        ev_count_before = len(store.list_wait_events(after_seq=0))
        outbox_count_before = len(store.list_pending_outbox(eid))
        dup_key_wait = WaitRecord(
            wait_id="wait-dup-key",
            execution_id=eid,
            attempt_id="att-1",
            fencing_epoch=1,
            run_id="run-1",
            step_seq=4,
            wait_key="policy:approve-deploy",
            kind="approval",
            prompt_text="Duplicate key",
            response_schema_json='{"type": "object"}',
            requested_by_principal_id="user:alice",
            requested_by_actor="alice",
        )
        with pytest.raises(ExecutionFencedError, match="cannot open wait"):
            store.open_wait(dup_key_wait)
        assert len(store.list_wait_events(after_seq=0)) == ev_count_before
        assert len(store.list_pending_outbox(eid)) == outbox_count_before

        res2, won2, ev_seq3 = store.resolve_wait(
            "wait-1",
            status="rejected",
            decision="rejected",
            response_json="{}",
            resolved_by_principal_id="user:carol",
            resolved_by_actor="carol",
            now_iso="2026-12-28T00:01:00Z",
        )
        assert won2 is False and ev_seq3 is None and res2 is not None and res2.status == "approved"

        # Steering inbox preserves monotonic sequence and drains once under active fencing epoch.
        s1 = store.enqueue_steer(
            eid, steer_id="st-1", author_principal_id="user:alice", author_actor="alice", body_text="first"
        )
        s2 = store.enqueue_steer(
            eid, steer_id="st-2", author_principal_id="user:alice", author_actor="alice", body_text="second"
        )
        assert (s1.seq, s2.seq) == (1, 2)
        drained = store.drain_steer_inbox(eid, attempt_id="att-1", fencing_epoch=1)
        assert [m.steer_id for m in drained] == ["st-1", "st-2"]
        assert all(m.consumed_attempt_id == "att-1" and m.consumed_at is not None for m in drained)
        assert store.drain_steer_inbox(eid, attempt_id="att-1", fencing_epoch=1) == []

        # Session head pointer preserves scope_id, latest_checkpoint_at, and context_pack_uri across partial updates.
        sess1 = store.upsert_session(
            SessionRecord(
                session_id="sess-1",
                scope_id="project://org/dom/env/p1",
                latest_execution_id=eid,
                latest_checkpoint_at="2026-12-28T00:05:00.000000Z",
                context_pack_uri="pack://org/dom/env/ctx/v1",
            )
        )
        sess2 = store.upsert_session(SessionRecord(session_id="sess-1", latest_run_id="run-1"))
        assert sess1.scope_id == "project://org/dom/env/p1"
        assert sess2.scope_id == "project://org/dom/env/p1"
        assert sess2.latest_execution_id == eid
        assert sess2.latest_run_id == "run-1"
        assert sess2.latest_checkpoint_at == "2026-12-28T00:05:00.000000Z"
        assert sess2.context_pack_uri == "pack://org/dom/env/ctx/v1"
        assert store.get_session("sess-1") == sess2
        assert store.list_sessions(scope_id="project://org/dom/env/p1") == [sess2]

        # Transactional outbox exports wait_opened to JournalBackend idempotently.
        pending = store.list_pending_outbox(eid)
        assert len(pending) == 1
        assert pending[0].record.event_type == "wait_opened"
        assert flush_journal_outbox(store, journal, execution_id=eid) == 1
        assert store.list_pending_outbox(eid) == []
        assert flush_journal_outbox(store, journal, execution_id=eid) == 0
        archived = journal.read_since(eid, fencing_epoch=1)
        assert len(archived) == 1
        assert archived[0].event_type == "wait_opened"
        assert archived[0].payload["wait_id"] == "wait-1"

    def test_state_machine_gate_park_resume_and_transition_matrix(self, tmp_path: Path) -> None:
        """State-machine gate enforces park, resume, transition_status, and claim_next_queued invariants."""
        store = self.make_store(tmp_path)
        journal = self.make_journal(tmp_path)

        # 1. Park without active wait -> paused; idempotent repeat returns transitioned=False; strips protected keys.
        eid_pause = _seed_execution(store, status="running")
        lease_p = store.acquire_lease(eid_pause, attempt_id="att-1", worker_node_id="n1")
        parked, p_lease, p_trans = store.park_execution(
            eid_pause,
            reason="operator pause",
            metadata={"custom_note": "keep", "fencing_epoch": 999, "cancel_requested": True, "active_wait_id": "fake"},
            run_ids=["run-p1"],
            exit_code=0,
            result={"step": 2},
            fencing_epoch=lease_p.fencing_epoch,
        )
        assert p_trans is True and p_lease == lease_p
        assert parked.status == "paused"
        assert parked.finished_at is None
        assert parked.run_ids == ("run-p1",)
        assert parked.exit_code == 0
        assert parked.result == {"step": 2}
        assert parked.metadata["custom_note"] == "keep"
        assert parked.metadata["pause_reason"] == "operator pause"
        assert "parked_at" in parked.metadata
        assert parked.metadata["fencing_epoch"] == 1
        assert "cancel_requested" not in parked.metadata
        assert "active_wait_id" not in parked.metadata

        # Idempotent repeat park succeeds without transitioning; mismatched target_status/wait fails closed.
        parked_again, _, p_trans2 = store.park_execution(eid_pause, target_status="paused")
        assert p_trans2 is False and parked_again.status == "paused"
        with pytest.raises(ExecutionFencedError, match="already parked"):
            store.park_execution(eid_pause, target_status="waiting_human")

        # transition_status cannot park directly, cannot leave parked without allow_from_parked, nor complete parked.
        eid_run = _seed_execution(store, status="running")
        _, ok_direct_park = store.transition_status(eid_run, "paused")
        assert ok_direct_park is False
        _, ok_leave_no_flag = store.transition_status(eid_pause, "failed")
        assert ok_leave_no_flag is False
        _, ok_complete_parked = store.transition_status(eid_pause, "completed", allow_from_parked=True)
        assert ok_complete_parked is False

        # 2. Park with active wait -> waiting_human; resolve wait -> prepare_resume bumps epoch & rotates token.
        eid_hitl = _seed_execution(store, status="running")
        store.acquire_lease(eid_hitl, attempt_id="att-1", worker_node_id="n1")
        mint_fn = getattr(store, "mint_worker_token", None)
        verify_fn = getattr(store, "verify_worker_token", None)
        old_hitl_tok = mint_fn(eid_hitl, fencing_epoch=1) if callable(mint_fn) else None
        w_hitl = WaitRecord(
            wait_id="w-hitl-1",
            execution_id=eid_hitl,
            attempt_id="att-1",
            fencing_epoch=1,
            run_id="run-h1",
            step_seq=1,
            kind="approval",
            prompt_text="Approve deploy?",
            response_schema_json='{"type": "object"}',
            requested_by_principal_id="u:a",
            requested_by_actor="alice",
        )
        store.open_wait(w_hitl)
        # Cannot park as paused while a wait is active; cannot complete while wait is active.
        with pytest.raises(ExecutionFencedError, match="requires 'waiting_human'"):
            store.park_execution(eid_hitl, target_status="paused")
        _, ok_comp_wait = store.transition_status(eid_hitl, "completed")
        assert ok_comp_wait is False

        h_wait, _, t_wait = store.park_execution(eid_hitl, active_wait_id="w-hitl-1", run_ids=["run-h1"])
        assert t_wait is True and h_wait.status == "waiting_human" and h_wait.metadata["active_wait_id"] == "w-hitl-1"
        # Idempotent repeat with same wait_id returns transitioned=False; different wait_id or paused fails closed.
        _, _, t_wait2 = store.park_execution(eid_hitl, active_wait_id="w-hitl-1")
        assert t_wait2 is False
        with pytest.raises(ExecutionFencedError, match="already parked in status 'waiting_human'"):
            store.park_execution(eid_hitl, target_status="paused")
        with pytest.raises(ExecutionFencedError, match="already waiting on"):
            store.park_execution(eid_hitl, active_wait_id="w-other")

        # Cannot resume while wait is active.
        with pytest.raises(ExecutionFencedError, match="while wait 'w-hitl-1' is active"):
            store.prepare_resume(eid_hitl)

        store.resolve_wait(
            "w-hitl-1",
            status="approved",
            decision="approved",
            response_json='{"ok": true}',
            resolved_by_principal_id="u:b",
            resolved_by_actor="bob",
        )
        resumed_h, resumed_lease, fresh_tok = store.prepare_resume(
            eid_hitl, worker_node_id="node-2", lease_seconds=45.0
        )
        assert resumed_h.status == "queued"
        assert resumed_h.metadata["queued_for_dispatch"] == 1
        assert resumed_h.metadata["parent_run_id"] == "run-h1"
        assert "active_wait_id" not in resumed_h.metadata and "parked_at" not in resumed_h.metadata
        assert (resumed_lease.attempt_index, resumed_lease.fencing_epoch, resumed_lease.recovered_from_epoch) == (
            2,
            2,
            2,
        )
        assert isinstance(fresh_tok, str) and len(fresh_tok) >= 32
        if callable(verify_fn) and old_hitl_tok is not None:
            assert verify_fn(eid_hitl, old_hitl_tok) is False
            assert verify_fn(eid_hitl, fresh_tok) is True

        # Resumed execution is claimable by claim_next_queued().
        claimed = store.claim_next_queued(orchestrator_name="local_process", max_concurrent=10)
        assert claimed is not None and claimed.execution_id == eid_hitl and claimed.status == "running"

        # 3. Failing or cancelling a waiting_human row with allow_from_parked=True cancels active waits & emits outbox.
        eid_wh_fail = _seed_execution(store, status="running")
        store.acquire_lease(eid_wh_fail, attempt_id="att-1", worker_node_id="n1")
        store.open_wait(
            WaitRecord(
                wait_id="w-wh-fail",
                execution_id=eid_wh_fail,
                attempt_id="att-1",
                fencing_epoch=1,
                run_id="run-wf1",
                step_seq=1,
                kind="approval",
                prompt_text="Wait before fail",
                response_schema_json='{"type": "object"}',
                requested_by_principal_id="u:a",
                requested_by_actor="alice",
            )
        )
        store.park_execution(eid_wh_fail)
        failed_h, did_fail = store.transition_status(eid_wh_fail, "failed", allow_from_parked=True, error="boom")
        assert did_fail is True and failed_h is not None and failed_h.status == "failed"
        assert "active_wait_id" not in failed_h.metadata
        w_after_fail = store.get_wait("w-wh-fail")
        assert w_after_fail is not None and w_after_fail.status == "cancelled"

        # 4. Outbox drains execution_paused, execution_parked, and execution_resumed cleanly into JournalBackend.
        assert flush_journal_outbox(store, journal, execution_id=eid_hitl) >= 3
        hitl_ep1 = journal.read_since(eid_hitl, fencing_epoch=1)
        hitl_ep2 = journal.read_since(eid_hitl, fencing_epoch=2)
        assert [r.event_type for r in hitl_ep1] == ["wait_opened", "execution_parked"]
        assert [r.event_type for r in hitl_ep2] == ["execution_resumed"]


class TestSqliteExecutionStoreDurabilityConformance(ExecutionStoreDurabilityConformance):
    """Run the shared durability conformance suite against `SqliteExecutionStore`."""

    def make_store(self, tmp_path: Path) -> ExecutionStore:
        """Create a fresh `SqliteExecutionStore` in `tmp_path`."""
        return SqliteExecutionStore(tmp_path / "executions.db")
