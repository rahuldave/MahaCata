"""Stage 2 PR 2A-2b tests: durability_store dataclasses, SQLite CRUD mixin, and outbox flush."""

from __future__ import annotations

import contextlib
from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any

import pytest

from provrun import (
    CheckpointRecord,
    EffectRecord,
    ExecutionFencedError,
    ExecutionHandle,
    ExecutionStore,
    JournalOutboxEntry,
    JournalRecord,
    LocalFileJournalBackend,
    SessionRecord,
    SqliteExecutionStore,
    SteerMessage,
    WaitEventRecord,
    WaitRecord,
    WorkerLease,
    flush_journal_outbox,
    new_execution_id,
)
from provrun.durability_store import _safe_wait_event_payload
from provrun.errors import ProvrunError, RunSettingError

from .conformance_durability import (  # noqa: F401 - collect durability conformance suite in pytest
    TestSqliteExecutionStoreDurabilityConformance,
)


def _seed(
    store: SqliteExecutionStore,
    *,
    status: str = "running",
    metadata: Mapping[str, Any] | None = None,
    execution_id: str | None = None,
) -> str:
    """Persist a test execution row in `store` and return its `execution_id`."""
    eid = execution_id or new_execution_id()
    store.upsert(
        ExecutionHandle(
            execution_id=eid,
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status=status,
            requested_by="alice",
            metadata=dict(metadata or {}),
        )
    )
    return eid


def _make_wait(eid: str, **overrides: Any) -> WaitRecord:
    """Build a valid `WaitRecord` for `eid` with optional field overrides."""
    base: dict[str, Any] = {
        "wait_id": "wait-1",
        "execution_id": eid,
        "attempt_id": "att-1",
        "fencing_epoch": 1,
        "run_id": "run-1",
        "step_seq": 1,
        "kind": "approval",
        "prompt_text": "Approve action?",
        "response_schema_json": '{"type": "object"}',
        "requested_by_principal_id": "user:alice",
        "requested_by_actor": "alice",
    }
    base.update(overrides)
    return WaitRecord(**base)


def test_durability_dataclasses_validation_and_serialization() -> None:
    """All 8 durability dataclasses validate every field in __post_init__ and serialize cleanly."""
    # WorkerLease
    lease = WorkerLease(
        execution_id="exec-1",
        attempt_id=" att-1 ",
        attempt_index=1,
        worker_node_id=" node-1 ",
        fencing_epoch=2,
        recovered_from_epoch=1,
        claimed_at="2026-12-28T00:00:00Z",
        heartbeat_at="2026-12-28T00:00:01+00:00",
        lease_expires_at="2026-12-28T00:01:00z",
    )
    assert lease.attempt_id == "att-1"
    assert lease.worker_node_id == "node-1"
    assert lease.claimed_at == "2026-12-28T00:00:00.000000Z"
    assert lease.to_dict()["fencing_epoch"] == 2
    # Years < 1000 stay zero-padded to 4 digits for ISO-8601 round-tripping and SQLite ordering.
    early_lease = WorkerLease(
        execution_id="exec-1",
        attempt_id="att-1",
        attempt_index=1,
        worker_node_id="node-1",
        fencing_epoch=1,
        recovered_from_epoch=1,
        claimed_at="0099-01-01T00:00:00Z",
        heartbeat_at="0099-01-01T00:00:01Z",
        lease_expires_at="0099-01-01T00:01:00Z",
    )
    assert early_lease.claimed_at == "0099-01-01T00:00:00.000000Z"
    assert early_lease.claimed_at < lease.claimed_at
    assert WorkerLease(**early_lease.__dict__) == early_lease

    with pytest.raises(RunSettingError, match="invalid execution_id"):
        WorkerLease(
            execution_id="bad..id",
            attempt_id="a",
            attempt_index=1,
            worker_node_id="n",
            fencing_epoch=1,
            recovered_from_epoch=1,
            claimed_at="2026-12-28T00:00:00Z",
            heartbeat_at="2026-12-28T00:00:00Z",
            lease_expires_at="2026-12-28T00:00:00Z",
        )
    with pytest.raises(RunSettingError, match="recovered_from_epoch"):
        WorkerLease(
            execution_id="exec-1",
            attempt_id="a",
            attempt_index=1,
            worker_node_id="n",
            fencing_epoch=1,
            recovered_from_epoch=2,
            claimed_at="2026-12-28T00:00:00Z",
            heartbeat_at="2026-12-28T00:00:00Z",
            lease_expires_at="2026-12-28T00:00:00Z",
        )
    with pytest.raises(RunSettingError, match="must include a timezone offset"):
        WorkerLease(
            execution_id="exec-1",
            attempt_id="a",
            attempt_index=1,
            worker_node_id="n",
            fencing_epoch=1,
            recovered_from_epoch=1,
            claimed_at="2026-12-28T00:00:00",
            heartbeat_at="2026-12-28T00:00:00Z",
            lease_expires_at="2026-12-28T00:00:00Z",
        )
    with pytest.raises(RunSettingError, match="invalid claimed_at timestamp"):
        WorkerLease(
            execution_id="exec-1",
            attempt_id="a",
            attempt_index=1,
            worker_node_id="n",
            fencing_epoch=1,
            recovered_from_epoch=1,
            claimed_at="not-a-timestamp",
            heartbeat_at="2026-12-28T00:00:00Z",
            lease_expires_at="2026-12-28T00:00:00Z",
        )
    with pytest.raises(RunSettingError, match="non-empty ISO-8601 UTC timestamp"):
        WorkerLease(
            execution_id="exec-1",
            attempt_id="a",
            attempt_index=1,
            worker_node_id="n",
            fencing_epoch=1,
            recovered_from_epoch=1,
            claimed_at=" ",
            heartbeat_at="2026-12-28T00:00:00Z",
            lease_expires_at="2026-12-28T00:00:00Z",
        )
    with pytest.raises(RunSettingError, match=r"attempt_index must be an integer in \[1,"):
        WorkerLease(
            execution_id="exec-1",
            attempt_id="a",
            attempt_index=True,  # type: ignore[arg-type] - bool must not pass positive int check
            worker_node_id="n",
            fencing_epoch=1,
            recovered_from_epoch=1,
            claimed_at="2026-12-28T00:00:00Z",
            heartbeat_at="2026-12-28T00:00:00Z",
            lease_expires_at="2026-12-28T00:00:00Z",
        )

    # CheckpointRecord
    cp = CheckpointRecord(
        execution_id="exec-1", attempt_id="att-1", step_seq=0, fencing_epoch=1, run_id="run-1", backend_kind="workflow"
    )
    assert cp.to_dict()["backend_kind"] == "workflow"
    with pytest.raises(RunSettingError, match="checkpoint backend_kind"):
        CheckpointRecord(
            execution_id="exec-1", attempt_id="a", step_seq=0, fencing_epoch=1, run_id="r", backend_kind="bogus"
        )
    with pytest.raises(RunSettingError, match=r"step_seq must be an integer in \[0,"):
        CheckpointRecord(
            execution_id="exec-1", attempt_id="a", step_seq=-1, fencing_epoch=1, run_id="r", backend_kind="workflow"
        )
    with pytest.raises(RunSettingError, match="created_at must be a string"):
        CheckpointRecord(
            execution_id="exec-1",
            attempt_id="a",
            step_seq=0,
            fencing_epoch=1,
            run_id="r",
            backend_kind="workflow",
            created_at=123,  # type: ignore[arg-type] - reject non-string created_at
        )

    # EffectRecord
    eff = EffectRecord(
        effect_key="ek-1",
        execution_id="exec-1",
        attempt_id="att-1",
        fencing_epoch=1,
        server_uri="mcp://s",
        tool_name="t",
        semantics="at_least_once",
        status="planned",
        request_sha256="a" * 64,
        grant_id=" g-1 ",
    )
    assert eff.grant_id == "g-1"
    assert eff.to_dict()["tool_name"] == "t"
    with pytest.raises(RunSettingError, match="invalid effect semantics"):
        EffectRecord(
            effect_key="ek",
            execution_id="exec-1",
            attempt_id="a",
            fencing_epoch=1,
            server_uri="s",
            tool_name="t",
            semantics="bad",
            status="planned",
            request_sha256="h",
        )
    with pytest.raises(RunSettingError, match="invalid effect status"):
        EffectRecord(
            effect_key="ek",
            execution_id="exec-1",
            attempt_id="a",
            fencing_epoch=1,
            server_uri="s",
            tool_name="t",
            semantics="at_least_once",
            status="bad",
            request_sha256="h",
        )
    with pytest.raises(RunSettingError, match="grant_consumed must be a bool"):
        EffectRecord(
            effect_key="ek",
            execution_id="exec-1",
            attempt_id="a",
            fencing_epoch=1,
            server_uri="s",
            tool_name="t",
            semantics="at_least_once",
            status="planned",
            request_sha256="h",
            grant_consumed=1,  # type: ignore[arg-type] - reject int as bool
        )
    with pytest.raises(RunSettingError, match="grant_consumed=True requires a non-empty grant_id"):
        EffectRecord(
            effect_key="ek",
            execution_id="exec-1",
            attempt_id="a",
            fencing_epoch=1,
            server_uri="s",
            tool_name="t",
            semantics="unsafe_to_retry",
            status="started",
            request_sha256="h",
            grant_id=None,
            grant_consumed=True,
        )
    with pytest.raises(RunSettingError, match="grant_consumed cannot be True while effect status is 'planned'"):
        EffectRecord(
            effect_key="ek",
            execution_id="exec-1",
            attempt_id="a",
            fencing_epoch=1,
            server_uri="s",
            tool_name="t",
            semantics="unsafe_to_retry",
            status="planned",
            request_sha256="h",
            grant_id="g-1",
            grant_consumed=True,
        )
    with pytest.raises(RunSettingError, match="updated_at must be a string"):
        EffectRecord(
            effect_key="ek",
            execution_id="exec-1",
            attempt_id="a",
            fencing_epoch=1,
            server_uri="s",
            tool_name="t",
            semantics="at_least_once",
            status="planned",
            request_sha256="h",
            updated_at=99,  # type: ignore[arg-type] - reject non-string updated_at
        )

    # WaitRecord
    w = _make_wait(
        "exec-1",
        status="approved",
        wait_key="policy:k1",
        ui_doc_ast_json='{"nodes": []}',
        response_json='{"ok": true}',
        deadline_at="0099-01-01T01:00:00Z",
    )
    assert w.to_dict()["wait_key"] == "policy:k1"
    assert w.deadline_at == "0099-01-01T01:00:00.000000Z"
    assert WaitRecord(**w.__dict__) == w
    for res_field, bad_val in (
        ("resolved_by_principal_id", "u:spoof"),
        ("resolved_by_actor", "spoof"),
        ("decision", "approved"),
        ("response_json", '{"approved": true}'),
        ("grant_id", "grant-spoof"),
        ("resolved_at", "2026-12-28T00:00:00Z"),
    ):
        with pytest.raises(RunSettingError, match=f"active wait cannot have {res_field} set"):
            _make_wait("exec-1", status="active", **{res_field: bad_val})
    with pytest.raises(RunSettingError, match="attempt_id must be a non-empty string"):
        _make_wait("exec-1", attempt_id=" ")
    with pytest.raises(RunSettingError, match="invalid wait kind"):
        _make_wait("exec-1", kind="bogus")
    with pytest.raises(RunSettingError, match="invalid wait status"):
        _make_wait("exec-1", status="bogus")
    with pytest.raises(RunSettingError, match="quorum_policy='first'"):
        _make_wait("exec-1", quorum_policy="all")
    with pytest.raises(RunSettingError, match="forbid_self_approval must be a bool"):
        _make_wait("exec-1", forbid_self_approval=1)
    with pytest.raises(RunSettingError, match="must be a valid JSON string"):
        _make_wait("exec-1", response_schema_json=123)
    with pytest.raises(RunSettingError, match="must be finite JSON"):
        _make_wait("exec-1", context_json='{"x": NaN}')
    with pytest.raises(RunSettingError, match="must decode to a JSON dict"):
        _make_wait("exec-1", response_schema_json="[]")
    with pytest.raises(RunSettingError, match="required_roles_json entries must be non-empty strings"):
        _make_wait("exec-1", required_roles_json='["ok", " "]')
    with pytest.raises(RunSettingError, match="created_at must be a string"):
        _make_wait("exec-1", created_at=42)
    with pytest.raises(RunSettingError, match="created_at must be a non-empty ISO-8601 UTC timestamp"):
        _make_wait("exec-1", created_at="   ")
    with pytest.raises(RunSettingError, match="updated_at must be a non-empty ISO-8601 UTC timestamp"):
        SessionRecord(session_id="sess-1", updated_at="   ")

    # WaitEventRecord defensive copy + validation
    raw_payload: dict[str, Any] = {"nested": [1, 2]}
    we = WaitEventRecord(seq=1, wait_id="w-1", execution_id="exec-1", event_type="wait_opened", payload=raw_payload)
    raw_payload["nested"].append(99)
    assert we.payload == {"nested": [1, 2]}
    d_we = we.to_dict()
    d_we["payload"]["nested"].append(88)
    assert we.payload == {"nested": [1, 2]}
    with pytest.raises(RunSettingError, match="invalid wait event_type"):
        WaitEventRecord(seq=1, wait_id="w-1", execution_id="exec-1", event_type="bogus")
    with pytest.raises(RunSettingError, match="payload must be a mapping"):
        WaitEventRecord(
            seq=1,
            wait_id="w-1",
            execution_id="exec-1",
            event_type="wait_opened",
            payload="bad",  # type: ignore[arg-type] - reject non-mapping payload
        )
    with pytest.raises(RunSettingError, match="payload must be finite JSON"):
        WaitEventRecord(
            seq=1,
            wait_id="w-1",
            execution_id="exec-1",
            event_type="wait_opened",
            payload={"bad": float("inf")},
        )
    with pytest.raises(RunSettingError, match="created_at must be a string"):
        WaitEventRecord(
            seq=1,
            wait_id="w-1",
            execution_id="exec-1",
            event_type="wait_opened",
            created_at=1,  # type: ignore[arg-type] - reject non-string created_at
        )

    # SteerMessage
    sm = SteerMessage(
        steer_id="st-1",
        execution_id="exec-1",
        seq=1,
        author_principal_id="u:1",
        author_actor="alice",
        body_text="hi",
        created_at="2026-12-28T00:00:00Z",
        consumed_attempt_id="att-1",
        consumed_at="2026-12-28T00:00:05Z",
    )
    assert sm.to_dict()["consumed_attempt_id"] == "att-1"

    # SessionRecord
    sess = SessionRecord(session_id="sess-1", scope_id="  project://a/b/c/d  ", latest_execution_id="exec-1")
    assert sess.scope_id == "project://a/b/c/d"
    assert sess.to_dict()["session_id"] == "sess-1"
    assert SessionRecord(session_id="sess-ws", scope_id="   ").scope_id == ""
    with pytest.raises(RunSettingError, match="scope_id must be a string"):
        SessionRecord(session_id="sess-1", scope_id=123)  # type: ignore[arg-type] - reject non-string scope_id
    with pytest.raises(RunSettingError, match="updated_at must be a string"):
        SessionRecord(session_id="sess-1", updated_at=123)  # type: ignore[arg-type] - reject non-string updated_at

    # JournalOutboxEntry
    jrec = JournalRecord(execution_id="exec-1", fencing_epoch=1, seq=1, attempt_id="att-1", event_type="wait_opened")
    oe = JournalOutboxEntry(outbox_id=1, record=jrec)
    assert oe.outbox_id == 1
    with pytest.raises(RunSettingError, match="record must be a JournalRecord"):
        JournalOutboxEntry(outbox_id=1, record="bad")  # type: ignore[arg-type] - reject non-JournalRecord
    with pytest.raises(RunSettingError, match="flushed_at must be a string or None"):
        JournalOutboxEntry(outbox_id=1, record=jrec, flushed_at=123)  # type: ignore[arg-type] - reject non-str

    # _safe_wait_event_payload authoritative-key protection & input validation
    with pytest.raises(RunSettingError, match="event_payload must be a mapping or None"):
        _safe_wait_event_payload(w, "bad")  # type: ignore[arg-type] - reject non-mapping event_payload
    with pytest.raises(RunSettingError, match="event_payload must be finite JSON"):
        _safe_wait_event_payload(w, {"reason": float("nan")})
    safe_ev = _safe_wait_event_payload(
        w,
        {
            "wait_id": "spoof",
            "execution_id": "spoof",
            "status": "rejected",
            "required_roles": ["admin"],
            "prompt_text": "SECRET",
            "reason": "review",
            "surface": "web",
        },
    )
    assert safe_ev["wait_id"] == w.wait_id
    assert safe_ev["execution_id"] == w.execution_id
    assert safe_ev["status"] == "approved"
    assert safe_ev["required_roles"] == []
    assert "prompt_text" not in safe_ev
    assert safe_ev["reason"] == "review"
    assert safe_ev["surface"] == "web"


def test_sqlite_durability_fencing_edge_cases_and_outbox_chunking(tmp_path: Path) -> None:
    """Exercise all SQLite durability guardrails, read-only empty DB, effect matrix, and outbox chunking."""
    # Read-only store on missing DB returns None / [] across all getters/listers.
    ro_store = SqliteExecutionStore(tmp_path / "missing.db", create=False)
    assert ro_store.get_lease("exec-1") is None
    assert ro_store.get_latest_checkpoint("exec-1") is None
    assert ro_store.list_checkpoints("exec-1") == []
    assert ro_store.get_effect("ek-1") is None
    assert ro_store.list_effects("exec-1") == []
    assert ro_store.get_wait("w-1") is None
    assert ro_store.get_active_wait("exec-1") is None
    assert ro_store.get_wait_by_key("exec-1", "k-1") is None
    assert ro_store.list_waits() == []
    assert ro_store.list_wait_events() == []
    assert ro_store.get_session("s-1") is None
    assert ro_store.list_sessions() == []
    assert ro_store.list_pending_outbox() == []

    store = SqliteExecutionStore(tmp_path / "executions.db")

    # acquire_lease validation and rejection matrix
    with pytest.raises(RunSettingError, match="lease_seconds must be a finite non-negative number"):
        store.acquire_lease("exec-1", attempt_id="a", worker_node_id="n", lease_seconds=True)
    with pytest.raises(RunSettingError, match="lease_seconds must be a finite non-negative number"):
        store.acquire_lease("exec-1", attempt_id="a", worker_node_id="n", lease_seconds=float("nan"))
    with pytest.raises(RunSettingError, match="lease_seconds must be a finite non-negative number"):
        store.acquire_lease("exec-1", attempt_id="a", worker_node_id="n", lease_seconds=-1.0)
    with pytest.raises(ProvrunError, match="not found"):
        store.acquire_lease("exec-missing", attempt_id="a", worker_node_id="n")

    eid_term = _seed(store, status="completed")
    with pytest.raises(ExecutionFencedError, match="terminal execution"):
        store.acquire_lease(eid_term, attempt_id="a", worker_node_id="n")

    eid_parked = _seed(store, status="paused")
    with pytest.raises(ExecutionFencedError, match="parked execution"):
        store.acquire_lease(eid_parked, attempt_id="a", worker_node_id="n")

    eid_cancel = _seed(store, status="running", metadata={"cancel_requested": True})
    with pytest.raises(ExecutionFencedError, match="cancellation was requested"):
        store.acquire_lease(eid_cancel, attempt_id="a", worker_node_id="n")

    # _check_lease_epoch branches (no lease vs lease present)
    with contextlib.closing(store._connect()) as conn:
        assert store._check_lease_epoch(conn, eid_cancel, None) == (True, 0)
        assert store._check_lease_epoch(conn, eid_cancel, 1) == (False, 0)

    # Clean queued re-acquire bumps epoch/attempt_index, clears shim_token_sha256, and syncs metadata.
    eid = _seed(store, status="queued")
    l1 = store.acquire_lease(eid, attempt_id="att-1", worker_node_id="n1")
    assert (l1.attempt_index, l1.fencing_epoch) == (1, 1)
    store.mint_worker_token(eid)
    l2 = store.acquire_lease(eid, attempt_id="att-2", worker_node_id="n2")
    assert (l2.attempt_index, l2.fencing_epoch, l2.recovered_from_epoch) == (2, 2, 2)
    h_after = store.get(eid)
    assert h_after is not None
    assert h_after.metadata["recovered_from_epoch"] == 2
    assert h_after.metadata["attempt_id"] == "att-2"
    with contextlib.closing(store._connect()) as conn:
        tok = conn.execute("SELECT shim_token_sha256 FROM provrun_executions WHERE execution_id = ?", (eid,)).fetchone()
        assert tok is not None and tok["shim_token_sha256"] is None

    # Active wait blocks re-acquiring lease; running status blocks re-acquiring lease; mid-recovery blocks re-acquire.
    store.open_wait(_make_wait(eid, wait_id="w-block", fencing_epoch=2, attempt_id="att-2"))
    with pytest.raises(ExecutionFencedError, match="while wait 'w-block' is active"):
        store.acquire_lease(eid, attempt_id="att-3", worker_node_id="n1")
    store.resolve_wait(
        "w-block",
        status="cancelled",
        decision="cancelled",
        response_json="{}",
        resolved_by_principal_id="u:admin",
        resolved_by_actor="admin",
    )

    store.upsert(ExecutionHandle(**{**h_after.__dict__, "status": "running"}))
    with pytest.raises(ExecutionFencedError, match="cannot re-acquire lease"):
        store.acquire_lease(eid, attempt_id="att-3", worker_node_id="n1")

    # renew_lease rejects missing, terminal, parked, and cancel_requested executions.
    with pytest.raises(ExecutionFencedError, match="lease renewal fenced"):
        store.renew_lease("exec-missing", fencing_epoch=1)
    with pytest.raises(ExecutionFencedError, match="cannot renew lease"):
        store.renew_lease(eid_term, fencing_epoch=1)
    with pytest.raises(ExecutionFencedError, match="cannot renew lease"):
        store.renew_lease(eid_parked, fencing_epoch=1)
    with pytest.raises(ExecutionFencedError, match="cancellation was requested"):
        store.renew_lease(eid_cancel, fencing_epoch=1)

    # claim_recovery_lease: missing, terminal/parked, expected_status mismatch, mid-recovery re-claim, token revocation.
    assert store.claim_recovery_lease(
        "exec-missing", expected_fencing_epoch=1, recovery_attempt_id="r", worker_node_id="n"
    ) == (
        None,
        False,
    )
    tok_before = store.mint_worker_token(eid)
    assert store.verify_worker_token(eid, tok_before) is True

    cur_l, won = store.claim_recovery_lease(
        eid, expected_fencing_epoch=2, recovery_attempt_id="rec-skip", worker_node_id="n", expected_status="queued"
    )
    assert won is False and cur_l is not None and cur_l.fencing_epoch == 2

    rec_l, won = store.claim_recovery_lease(
        eid,
        expected_fencing_epoch=2,
        recovery_attempt_id="rec-2",
        worker_node_id="n-rec",
        expected_status=("running", "queued"),
    )
    assert won is True and rec_l is not None and rec_l.fencing_epoch == 3
    assert store.verify_worker_token(eid, tok_before) is False
    h_rec = store.get(eid)
    assert h_rec is not None
    assert h_rec.metadata["attempt_id"] == "rec-2"
    assert h_rec.metadata["fencing_epoch"] == 3
    assert h_rec.metadata["recovered_from_epoch"] == 2

    # While mid-recovery, acquire_lease is blocked; another reconciler can still take over mid-recovery!
    with pytest.raises(ExecutionFencedError, match="prior epoch recovery is unfinished"):
        store.acquire_lease(eid, attempt_id="att-x", worker_node_id="n")
    rec_l2, won2 = store.claim_recovery_lease(
        eid, expected_fencing_epoch=3, recovery_attempt_id="rec-3", worker_node_id="n-rec2", expected_status="queued"
    )
    assert won2 is True and rec_l2 is not None and rec_l2.fencing_epoch == 4
    assert store.mark_recovery_complete(eid, fencing_epoch=4) is True
    h_rec_done = store.get(eid)
    assert h_rec_done is not None
    assert h_rec_done.metadata["fencing_epoch"] == 4
    assert h_rec_done.metadata["recovered_from_epoch"] == 4

    # Parked (paused, waiting_human) and terminal executions refuse claim_recovery_lease when not mid-recovery.
    tok_park = store.mint_worker_token(eid)
    for refused_st in ("paused", "waiting_human", "completed"):
        store.upsert(ExecutionHandle(**{**(store.get(eid).__dict__), "status": refused_st}))  # type: ignore[union-attr] - eid exists
        ref_l, ref_won = store.claim_recovery_lease(
            eid, expected_fencing_epoch=4, recovery_attempt_id=f"rec-{refused_st}", worker_node_id="n"
        )
        assert ref_won is False and ref_l is not None and ref_l.fencing_epoch == 4
        if refused_st != "completed":
            assert store.verify_worker_token(eid, tok_park) is True

    # Checkpoint type check, duplicate PK, and terminal status rejection
    eid2 = _seed(store, status="running")
    store.acquire_lease(eid2, attempt_id="att-1", worker_node_id="n1")
    with pytest.raises(RunSettingError, match="checkpoint must be a CheckpointRecord"):
        store.record_checkpoint("bad")  # type: ignore[arg-type] - reject non-CheckpointRecord
    cp1 = CheckpointRecord(
        execution_id=eid2, attempt_id="att-1", step_seq=1, fencing_epoch=1, run_id="run-1", backend_kind="pydantic_ai"
    )
    store.record_checkpoint(cp1)
    with pytest.raises(ExecutionFencedError, match="cannot record checkpoint"):
        store.record_checkpoint(cp1)

    # Full _validate_effect_transition matrix + upsert_effect/reconcile_started_effects fencing
    with pytest.raises(RunSettingError, match="effect must be an EffectRecord"):
        store.upsert_effect("bad")  # type: ignore[arg-type] - reject non-EffectRecord
    with pytest.raises(RunSettingError, match="invalid effect status"):
        store.list_effects(eid2, status="bogus")

    eff_base = EffectRecord(
        effect_key="ek-matrix",
        execution_id=eid2,
        attempt_id="att-1",
        fencing_epoch=1,
        server_uri="mcp://s",
        tool_name="tool",
        semantics="unsafe_to_retry",
        status="started",
        request_sha256="a" * 64,
        grant_id="g-1",
        grant_consumed=True,
    )
    store.upsert_effect(eff_base)

    # Wrong epoch and non-recovering live/parked/terminal leases rejected by reconcile_started_effects
    with pytest.raises(ExecutionFencedError, match="effect write fenced"):
        store.upsert_effect(EffectRecord(**{**eff_base.__dict__, "fencing_epoch": 9}))
    with pytest.raises(ExecutionFencedError, match="requires active recovery lease"):
        store.reconcile_started_effects(eid2, fencing_epoch=9)
    with pytest.raises(ExecutionFencedError, match="requires active recovery lease"):
        store.reconcile_started_effects(eid2, fencing_epoch=1)

    # In-flight started unsafe_to_retry effect blocks re-acquiring a lease on a queued execution
    eid_started_block = _seed(store, status="running")
    store.acquire_lease(eid_started_block, attempt_id="att-1", worker_node_id="n1")
    store.upsert_effect(
        EffectRecord(
            effect_key=f"{eid_started_block}:unsafe",
            execution_id=eid_started_block,
            attempt_id="att-1",
            fencing_epoch=1,
            server_uri="mcp://s",
            tool_name="wire_transfer",
            semantics="unsafe_to_retry",
            status="started",
            request_sha256="a" * 64,
        )
    )
    # Non-recovering paused and terminal executions also reject reconcile_started_effects
    for non_rec_status in ("paused", "completed"):
        store.upsert(ExecutionHandle(**{**(store.get(eid_started_block).__dict__), "status": non_rec_status}))  # type: ignore[union-attr] - exists
        with pytest.raises(ExecutionFencedError, match="requires active recovery lease"):
            store.reconcile_started_effects(eid_started_block, fencing_epoch=1)
    store.upsert(ExecutionHandle(**{**(store.get(eid_started_block).__dict__), "status": "queued"}))  # type: ignore[union-attr] - exists
    with pytest.raises(ExecutionFencedError, match="started unsafe_to_retry effect"):
        store.acquire_lease(eid_started_block, attempt_id="att-2", worker_node_id="n1")

    # Cross-execution effect_key rejected
    eid3 = _seed(store, status="running")
    store.acquire_lease(eid3, attempt_id="att-1", worker_node_id="n1")
    with pytest.raises(ExecutionFencedError, match="belongs to another execution"):
        store.upsert_effect(EffectRecord(**{**eff_base.__dict__, "execution_id": eid3}))

    # Immutable identity, grant_consumed reset, grant_id mutation, attempt_id mutation after grant_consumed
    with pytest.raises(ExecutionFencedError, match="cannot mutate immutable identity"):
        store.upsert_effect(EffectRecord(**{**eff_base.__dict__, "tool_name": "other"}))
    with pytest.raises(ExecutionFencedError, match="cannot reset grant_consumed"):
        store.upsert_effect(EffectRecord(**{**eff_base.__dict__, "grant_consumed": False}))
    with pytest.raises(ExecutionFencedError, match="cannot mutate grant_id"):
        store.upsert_effect(EffectRecord(**{**eff_base.__dict__, "grant_id": "g-2"}))
    with pytest.raises(ExecutionFencedError, match="cannot mutate attempt_id after grant_consumed"):
        store.upsert_effect(EffectRecord(**{**eff_base.__dict__, "attempt_id": "att-2"}))

    # Started effect without grant_consumed: revert to planned, attempt_id, and grant_id mutation rejected
    eff_started = EffectRecord(
        effect_key="ek-started",
        execution_id=eid2,
        attempt_id="att-1",
        fencing_epoch=1,
        server_uri="mcp://s",
        tool_name="tool2",
        semantics="unsafe_to_retry",
        status="started",
        request_sha256="b" * 64,
        grant_id=None,
        grant_consumed=False,
    )
    store.upsert_effect(eff_started)
    with pytest.raises(ExecutionFencedError, match="cannot revert effect"):
        store.upsert_effect(EffectRecord(**{**eff_started.__dict__, "status": "planned"}))
    with pytest.raises(ExecutionFencedError, match="cannot mutate attempt_id on started"):
        store.upsert_effect(EffectRecord(**{**eff_started.__dict__, "attempt_id": "att-2"}))
    with pytest.raises(ExecutionFencedError, match="cannot mutate grant_id on started unsafe_to_retry"):
        store.upsert_effect(EffectRecord(**{**eff_started.__dict__, "grant_id": "g-late"}))

    # Failed unsafe_to_retry cannot be retried; completed cannot be overwritten
    store.upsert_effect(EffectRecord(**{**eff_started.__dict__, "status": "failed"}))
    with pytest.raises(ExecutionFencedError, match="cannot retry failed unsafe_to_retry"):
        store.upsert_effect(EffectRecord(**{**eff_started.__dict__, "status": "started"}))
    store.upsert_effect(EffectRecord(**{**eff_base.__dict__, "status": "completed", "response_sha256": "f" * 64}))
    with pytest.raises(ExecutionFencedError, match="cannot overwrite completed"):
        store.upsert_effect(EffectRecord(**{**eff_base.__dict__, "status": "completed", "response_sha256": "e" * 64}))

    # Wait edge cases: non-WaitRecord, non-active status, fenced epoch, overdue expiry, resolve_wait missing/bad status
    with pytest.raises(RunSettingError, match="wait must be a WaitRecord"):
        store.open_wait("bad")  # type: ignore[arg-type] - reject non-WaitRecord
    with pytest.raises(RunSettingError, match="open_wait requires status='active'"):
        store.open_wait(_make_wait(eid3, status="approved"))
    with pytest.raises(ExecutionFencedError, match="open_wait fenced"):
        store.open_wait(_make_wait(eid3, fencing_epoch=9))
    with pytest.raises(RunSettingError, match="invalid wait status"):
        store.list_waits(status="bogus")
    with pytest.raises(RunSettingError, match="invalid wait kind"):
        store.list_waits(kind="bogus")
    with pytest.raises(RunSettingError, match="invalid resolved wait status"):
        store.resolve_wait(
            "w-x",
            status="timed_out",
            decision="x",
            response_json="{}",
            resolved_by_principal_id="u",
            resolved_by_actor="a",
        )
    assert store.resolve_wait(
        "wait-missing",
        status="approved",
        decision="ok",
        response_json="{}",
        resolved_by_principal_id="u",
        resolved_by_actor="a",
    ) == (None, False, None)

    _, open_exp_seq = store.open_wait(_make_wait(eid3, wait_id="w-exp", deadline_at="2025-01-01T00:00:00Z"))
    # Additional active waits verify future-deadline, no-deadline, and other-execution isolation during expiry.
    eid_future = _seed(store, status="running")
    store.acquire_lease(eid_future, attempt_id="att-1", worker_node_id="n1")
    store.open_wait(_make_wait(eid_future, wait_id="w-future", deadline_at="2099-01-01T00:00:00Z"))
    eid_nodeadline = _seed(store, status="running")
    store.acquire_lease(eid_nodeadline, attempt_id="att-1", worker_node_id="n1")
    store.open_wait(_make_wait(eid_nodeadline, wait_id="w-none", deadline_at=None))
    eid_other_exp = _seed(store, status="running")
    store.acquire_lease(eid_other_exp, attempt_id="att-1", worker_node_id="n1")
    _, open_other_seq = store.open_wait(
        _make_wait(eid_other_exp, wait_id="w-other-exp", deadline_at="2025-01-01T00:00:00Z")
    )

    # Overdue wait cannot be resolved after deadline
    ov_w, ov_won, ov_seq = store.resolve_wait(
        "w-exp",
        status="approved",
        decision="late",
        response_json="{}",
        resolved_by_principal_id="u:b",
        resolved_by_actor="b",
        now_iso="2025-01-01T00:00:00Z",
    )
    assert ov_won is False and ov_seq is None and ov_w is not None and ov_w.status == "active"

    exp_list = store.expire_overdue_waits(now_iso="2025-01-01T00:00:01Z", execution_id=eid3)
    assert len(exp_list) == 1 and exp_list[0][0].wait_id == "w-exp" and exp_list[0][0].status == "timed_out"
    assert store.get_wait("w-future") is not None and store.get_wait("w-future").status == "active"  # type: ignore[union-attr] - exists
    assert store.get_wait("w-none") is not None and store.get_wait("w-none").status == "active"  # type: ignore[union-attr] - exists
    assert store.get_wait("w-other-exp") is not None and store.get_wait("w-other-exp").status == "active"  # type: ignore[union-attr] - exists

    exp_events = store.list_wait_events(after_seq=max(open_exp_seq, open_other_seq))
    assert len(exp_events) == 1
    assert exp_events[0].event_type == "wait_expired"
    assert exp_events[0].payload["wait_id"] == "w-exp"
    assert exp_events[0].payload["status"] == "timed_out"
    assert "prompt_text" not in exp_events[0].payload
    assert "response_json" not in exp_events[0].payload

    # Unfiltered expiry expires only the remaining overdue wait and leaves future + no-deadline active.
    exp_all = store.expire_overdue_waits(now_iso="2025-01-01T00:00:02Z")
    assert [w.wait_id for w, _ in exp_all] == ["w-other-exp"]
    assert store.get_wait("w-future").status == "active"  # type: ignore[union-attr] - exists
    assert store.get_wait("w-none").status == "active"  # type: ignore[union-attr] - exists
    assert store.expire_overdue_waits(now_iso="2025-01-01T00:00:03Z") == []

    # Terminal execution refuses approve/reject/answer on an active wait, but allows cancelled cleanup.
    # Use upsert() to simulate an orphaned active wait on a terminal row (transition_status auto-cancels waits).
    eid_term_wait = _seed(store, status="running")
    store.acquire_lease(eid_term_wait, attempt_id="att-1", worker_node_id="n1")
    store.open_wait(_make_wait(eid_term_wait, wait_id="w-term-exec"))
    term_row = store.get(eid_term_wait)
    assert term_row is not None
    store.upsert(ExecutionHandle(**{**term_row.__dict__, "status": "cancelled"}))
    for forbidden_st in ("approved", "rejected", "answered"):
        with pytest.raises(ExecutionFencedError, match="is terminal"):
            store.resolve_wait(
                "w-term-exec",
                status=forbidden_st,
                decision=forbidden_st,
                response_json="{}",
                resolved_by_principal_id="u:bob",
                resolved_by_actor="bob",
                grant_id="g-forbidden",
            )
    cancelled_w, cancel_won, cancel_seq = store.resolve_wait(
        "w-term-exec",
        status="cancelled",
        decision="execution_cancelled",
        response_json="{}",
        resolved_by_principal_id="system:orchestrator",
        resolved_by_actor="orchestrator",
    )
    assert (
        cancel_won is True and cancel_seq is not None and cancelled_w is not None and cancelled_w.status == "cancelled"
    )

    # Steer & session edge cases
    with pytest.raises(ProvrunError, match="not found"):
        store.enqueue_steer("exec-missing", steer_id="s", author_principal_id="u", author_actor="a", body_text="hi")
    with pytest.raises(ExecutionFencedError, match="cannot steer terminal"):
        store.enqueue_steer(eid_term, steer_id="s", author_principal_id="u", author_actor="a", body_text="hi")
    store.enqueue_steer(eid3, steer_id="st-dup", author_principal_id="u", author_actor="a", body_text="hi")
    with pytest.raises(ExecutionFencedError, match="cannot enqueue steer"):
        store.enqueue_steer(eid3, steer_id="st-dup", author_principal_id="u", author_actor="a", body_text="hi")
    with pytest.raises(ExecutionFencedError, match="drain_steer_inbox fenced"):
        store.drain_steer_inbox(eid3, attempt_id="att-1", fencing_epoch=9)

    # Parked execution rejects active mutations (checkpoint, effect, wait, drain)
    store.upsert(ExecutionHandle(**{**(store.get(eid3).__dict__), "status": "paused"}))  # type: ignore[union-attr] - eid3 exists
    with pytest.raises(ExecutionFencedError, match="in status 'paused'"):
        store.record_checkpoint(
            CheckpointRecord(
                execution_id=eid3, attempt_id="att-1", step_seq=1, fencing_epoch=1, run_id="r1", backend_kind="workflow"
            )
        )
    with pytest.raises(ExecutionFencedError, match="in status 'paused'"):
        store.upsert_effect(
            EffectRecord(
                effect_key="ek-parked",
                execution_id=eid3,
                attempt_id="att-1",
                fencing_epoch=1,
                server_uri="mcp://s",
                tool_name="t",
                semantics="at_least_once",
                status="planned",
                request_sha256="a" * 64,
            )
        )
    with pytest.raises(ExecutionFencedError, match="in status 'paused'"):
        store.open_wait(_make_wait(eid3, wait_id="w-parked"))
    with pytest.raises(ExecutionFencedError, match="in status 'paused'"):
        store.drain_steer_inbox(eid3, attempt_id="att-1", fencing_epoch=1)

    with pytest.raises(RunSettingError, match="session must be a SessionRecord"):
        store.upsert_session("bad")  # type: ignore[arg-type] - reject non-SessionRecord
    with pytest.raises(ProvrunError, match="cannot upsert session"):
        store.upsert_session(SessionRecord(session_id="sess-fk", latest_execution_id="exec-missing"))
    # Populated multi-row list_waits & list_sessions: mixed timezone ordering, filter exclusion, unfiltered, and limit.
    eid_w_older = _seed(store, status="running")
    store.acquire_lease(eid_w_older, attempt_id="att-1", worker_node_id="n1")
    store.open_wait(
        _make_wait(
            eid_w_older,
            wait_id="w-tz-older",
            kind="approval",
            created_at="2026-12-28T05:30:00+05:30",  # 2026-12-28T00:00:00Z
        )
    )
    eid_w_newer = _seed(store, status="running")
    store.acquire_lease(eid_w_newer, attempt_id="att-1", worker_node_id="n1")
    store.open_wait(
        _make_wait(
            eid_w_newer,
            wait_id="w-tz-newer",
            kind="form",
            created_at="2026-12-28T01:00:00Z",  # 1 hour newer than w-tz-older
        )
    )
    all_waits = store.list_waits()
    tz_ids = [w.wait_id for w in all_waits if w.wait_id in ("w-tz-older", "w-tz-newer")]
    assert tz_ids == ["w-tz-newer", "w-tz-older"]
    assert len(store.list_waits(limit=1)) == 1
    assert [w.wait_id for w in store.list_waits(execution_id=eid_w_older)] == ["w-tz-older"]
    assert [w.wait_id for w in store.list_waits(kind="form")] == ["w-tz-newer"]
    assert all(w.status == "timed_out" for w in store.list_waits(status="timed_out"))
    assert "w-tz-newer" not in [w.wait_id for w in store.list_waits(status="timed_out")]

    store.upsert_session(
        SessionRecord(
            session_id="sess-tz-older",
            scope_id="scope-a",
            app_uri="app://o/d/e/a/v1",
            updated_at="2026-12-28T05:30:00+05:30",
        )
    )
    store.upsert_session(
        SessionRecord(
            session_id="sess-tz-newer",
            scope_id="scope-b",
            app_uri="app://o/d/e/b/v1",
            updated_at="2026-12-28T01:00:00Z",
        )
    )
    all_sessions = store.list_sessions()
    tz_sess_ids = [s.session_id for s in all_sessions if s.session_id in ("sess-tz-older", "sess-tz-newer")]
    assert tz_sess_ids == ["sess-tz-newer", "sess-tz-older"]
    assert len(store.list_sessions(limit=1)) == 1
    assert [s.session_id for s in store.list_sessions(scope_id="scope-a")] == ["sess-tz-older"]
    assert [s.session_id for s in store.list_sessions(app_uri="app://o/d/e/b/v1")] == ["sess-tz-newer"]

    store.upsert_session(SessionRecord(session_id="sess-app", scope_id="s1", app_uri="app://o/d/e/a/v1"))
    # Whitespace-only scope_id preserves existing scope_id instead of overwriting it.
    sess_ws = store.upsert_session(SessionRecord(session_id="sess-app", scope_id="   ", latest_run_id="run-ws"))
    assert sess_ws.scope_id == "s1" and sess_ws.latest_run_id == "run-ws"
    assert [s.session_id for s in store.list_sessions(scope_id="s1", app_uri="app://o/d/e/a/v1")] == ["sess-app"]

    # Outbox idempotency, chunking (>500), and flush retry/no-progress guards
    with contextlib.closing(store._connect()) as conn:
        conn.execute("BEGIN IMMEDIATE")
        store._enqueue_outbox_in_tx(
            conn,
            execution_id=eid2,
            fencing_epoch=1,
            attempt_id="att-1",
            event_type="wait_opened",
            payload={"k": 1},
            idempotency_key="dup-outbox-key",
            created_at="2026-12-28T00:00:00Z",
        )
        # Duplicate idempotency_key is ignored cleanly.
        store._enqueue_outbox_in_tx(
            conn,
            execution_id=eid2,
            fencing_epoch=1,
            attempt_id="att-1",
            event_type="wait_opened",
            payload={"k": 1},
            idempotency_key="dup-outbox-key",
            created_at="2026-12-28T00:00:00Z",
        )
        # Second distinct outbox row lets chunked mark_outbox_flushed exercise real rows in BOTH chunk 1 and chunk 2,
        # and verifies non-empty domain_refs round-tripping through SQLite and flush_journal_outbox.
        store._enqueue_outbox_in_tx(
            conn,
            execution_id=eid2,
            fencing_epoch=1,
            attempt_id="att-1",
            event_type="wait_opened",
            payload={"k": 2},
            idempotency_key="chunk2-outbox-key",
            created_at="2026-12-28T00:00:01Z",
            domain_refs=("run://org/dom/env/app/run-1", "dataset://org/dom/env/ds/v1"),
        )
        conn.execute("COMMIT")

    assert store.mark_outbox_flushed([]) == 0
    with pytest.raises(RunSettingError, match=r"outbox_id must be an integer in \[1,"):
        store.mark_outbox_flushed([True])  # type: ignore[list-item] - reject bool outbox_id
    # >500 IDs places one real row in chunk 1 and one real row in chunk 2 (> index 500).
    assert len(store.list_pending_outbox()) >= 2
    eid2_pending = store.list_pending_outbox(eid2)
    assert len(eid2_pending) == 2
    assert eid2_pending[1].record.domain_refs == ("run://org/dom/env/app/run-1", "dataset://org/dom/env/ds/v1")
    refs_journal = LocalFileJournalBackend(tmp_path / "j_domain_refs")
    assert flush_journal_outbox(store, refs_journal, execution_id=eid2) == 2
    refs_archived = refs_journal.read_since(eid2, fencing_epoch=1)
    assert [r.domain_refs for r in refs_archived] == [
        (),
        ("run://org/dom/env/app/run-1", "dataset://org/dom/env/ds/v1"),
    ]
    # Re-open both rows as pending to verify chunked mark_outbox_flushed across >500 IDs.
    with contextlib.closing(store._connect()) as conn:
        conn.execute("UPDATE provrun_journal_outbox SET flushed_at = NULL WHERE execution_id = ?", (eid2,))
    chunk_ids = [eid2_pending[0].outbox_id, *range(100_000, 100_510), eid2_pending[1].outbox_id]
    assert store.mark_outbox_flushed(chunk_ids) == 2
    assert store.list_pending_outbox(eid2) == []

    # flush_journal_outbox retry on ExecutionFencedError, concurrent-zero-mark success, and no-progress failure
    journal = LocalFileJournalBackend(tmp_path / "jout")
    rec_sample = JournalRecord(
        execution_id=eid2,
        fencing_epoch=1,
        seq=1,
        attempt_id="att-1",
        event_type="wait_opened",
        idempotency_key="retry-k",
        created_at="2026-12-28T00:00:00Z",
    )

    class _StubOutboxStore:
        def __init__(self, *, mark_returns: list[int], pending_batches: list[list[JournalOutboxEntry]]) -> None:
            self._mark_returns = list(mark_returns)
            self._pending_batches = list(pending_batches)

        def list_pending_outbox(self, execution_id: str | None = None, *, limit: int = 500) -> list[JournalOutboxEntry]:
            return self._pending_batches.pop(0) if self._pending_batches else []

        def mark_outbox_flushed(self, outbox_ids: Sequence[int]) -> int:
            return self._mark_returns.pop(0) if self._mark_returns else 0

    class _FlakyJournal(LocalFileJournalBackend):
        def __init__(self, root: Path, fail_count: int) -> None:
            super().__init__(root)
            self.fail_count = fail_count

        def append_batch(
            self,
            execution_id: str,
            fencing_epoch: int,
            records: Sequence[JournalRecord],
            *,
            expected_seq: int | None = None,
            idempotency_key: str | None = None,
        ) -> int:
            if self.fail_count > 0:
                self.fail_count -= 1
                raise ExecutionFencedError("transient race")
            return super().append_batch(
                execution_id, fencing_epoch, records, expected_seq=expected_seq, idempotency_key=idempotency_key
            )

    entry1 = JournalOutboxEntry(outbox_id=10, record=rec_sample)
    # 1. Transient ExecutionFencedError succeeds on retry and persists rec_sample to journal.
    flaky_ok = _FlakyJournal(tmp_path / "j_retry_ok", fail_count=1)
    stub_ok = _StubOutboxStore(mark_returns=[1], pending_batches=[[entry1], []])
    assert flush_journal_outbox(stub_ok, flaky_ok) == 1  # type: ignore[arg-type] - minimal outbox store stub
    assert flaky_ok.fail_count == 0
    assert flaky_ok.read_since(eid2, fencing_epoch=1) == [rec_sample]

    # 2. Persistent ExecutionFencedError re-raises on 3rd attempt and writes nothing to journal.
    flaky_fail = _FlakyJournal(tmp_path / "j_retry_fail", fail_count=5)
    stub_fail = _StubOutboxStore(mark_returns=[1], pending_batches=[[entry1]])
    with pytest.raises(ExecutionFencedError, match="transient race"):
        flush_journal_outbox(stub_fail, flaky_fail)  # type: ignore[arg-type] - minimal outbox store stub
    assert flaky_fail.fail_count == 2
    assert flaky_fail.read_since(eid2, fencing_epoch=1) == []

    # 3. Benign concurrent flusher: mark returns 0, next poll is empty -> returns 0 cleanly after persisting record.
    stub_race = _StubOutboxStore(mark_returns=[0], pending_batches=[[entry1], []])
    assert flush_journal_outbox(stub_race, journal) == 0  # type: ignore[arg-type] - minimal outbox store stub
    assert journal.read_since(eid2, fencing_epoch=1) == [rec_sample]

    # 4. Buggy store returning the same outbox_id forever with 0 marked raises ProvrunError instead of looping forever.
    stub_stuck = _StubOutboxStore(mark_returns=[0, 0], pending_batches=[[entry1], [entry1]])
    with pytest.raises(ProvrunError, match="made no progress"):
        flush_journal_outbox(stub_stuck, journal)  # type: ignore[arg-type] - minimal outbox store stub

    # 5. Real SQLite + LocalFileJournalBackend crash-before-mark replay (matched is not None) and 2nd record append.
    real_journal = LocalFileJournalBackend(tmp_path / "j_real_replay")
    eid_out = _seed(store, status="running")
    store.acquire_lease(eid_out, attempt_id="att-1", worker_node_id="n1")
    store.open_wait(_make_wait(eid_out, wait_id="w-out-1"))
    assert flush_journal_outbox(store, real_journal, execution_id=eid_out) == 1
    assert [r.seq for r in real_journal.read_since(eid_out, fencing_epoch=1)] == [1]

    # Simulate crash after journal.append_batch() before mark_outbox_flushed(): reset flushed_at=NULL and re-flush.
    with contextlib.closing(store._connect()) as conn:
        conn.execute("UPDATE provrun_journal_outbox SET flushed_at = NULL WHERE execution_id = ?", (eid_out,))
    assert flush_journal_outbox(store, real_journal, execution_id=eid_out) == 1
    assert store.list_pending_outbox(eid_out) == []
    replayed = real_journal.read_since(eid_out, fencing_epoch=1)
    assert len(replayed) == 1 and replayed[0].seq == 1 and replayed[0].payload["wait_id"] == "w-out-1"

    # Resolve w-out-1, open w-out-2, then flush into the non-empty journal (matched is None).
    store.resolve_wait(
        "w-out-1",
        status="approved",
        decision="ok",
        response_json="{}",
        resolved_by_principal_id="u:b",
        resolved_by_actor="b",
    )
    store.open_wait(_make_wait(eid_out, wait_id="w-out-2"))
    assert flush_journal_outbox(store, real_journal, execution_id=eid_out) == 1
    archived_both = real_journal.read_since(eid_out, fencing_epoch=1)
    assert [r.seq for r in archived_both] == [1, 2]
    assert [r.payload["wait_id"] for r in archived_both] == ["w-out-1", "w-out-2"]


def test_execution_store_base_durability_stubs_raise_not_implemented() -> None:
    """Base `ExecutionStore` durability methods raise `NotImplementedError` on minimal Stage 1 subclasses."""

    class _MinimalStore(ExecutionStore):
        def upsert(self, handle: ExecutionHandle) -> None:
            return None

        def get(self, execution_id: str) -> ExecutionHandle | None:
            return None

        def list(
            self, *, status: str | None = None, kind: str | None = None, limit: int = 100
        ) -> list[ExecutionHandle]:
            return []

        def list_reconcilable(self) -> list[ExecutionHandle]:
            return []

        def count_running(self, *, orchestrator_name: str | None = None) -> int:
            return 0

        def find_by_run_id(self, run_id: str) -> ExecutionHandle | None:
            return None

        def attach_run_id(self, execution_id: str, run_id: str) -> ExecutionHandle | None:
            return None

        def mark_cancel_requested(self, execution_id: str) -> ExecutionHandle | None:
            return None

        def claim_next_queued(
            self,
            *,
            orchestrator_name: str,
            max_running: int,
            now_iso: str,
            exclude_execution_ids: Iterable[str] = (),
        ) -> ExecutionHandle | None:
            return None

        def transition_status(
            self,
            execution_id: str,
            status: str,
            *,
            external_ref: str | None = None,
            run_ids: Sequence[str] | None = None,
            started_at: str | None = None,
            finished_at: str | None = None,
            exit_code: int | None = None,
            result: Any = None,
            error: str | None = None,
            metadata: Mapping[str, Any] | None = None,
            expected_status: str | Iterable[str] | None = None,
            allow_from_terminal: bool = False,
        ) -> tuple[ExecutionHandle | None, bool]:
            return None, False

        def append_event(self, event_log_path: str | Path, event: Mapping[str, Any]) -> None:
            return None

        def read_events(self, event_log_path: str | Path | None, *, offset: int = 0) -> list[dict[str, Any]]:
            return []

    s = _MinimalStore()
    cp = CheckpointRecord(
        execution_id="exec-1", attempt_id="att-1", step_seq=0, fencing_epoch=1, run_id="run-1", backend_kind="workflow"
    )
    eff = EffectRecord(
        effect_key="ek",
        execution_id="exec-1",
        attempt_id="att-1",
        fencing_epoch=1,
        server_uri="s",
        tool_name="t",
        semantics="at_least_once",
        status="planned",
        request_sha256="h",
    )
    w = _make_wait("exec-1")
    sess = SessionRecord(session_id="s1")

    calls: list[tuple[str, Any]] = [
        ("acquire_lease", lambda: s.acquire_lease("exec-1", attempt_id="a", worker_node_id="n")),
        ("get_lease", lambda: s.get_lease("exec-1")),
        ("renew_lease", lambda: s.renew_lease("exec-1", fencing_epoch=1)),
        (
            "claim_recovery_lease",
            lambda: s.claim_recovery_lease(
                "exec-1", expected_fencing_epoch=1, recovery_attempt_id="r", worker_node_id="n"
            ),
        ),
        ("mark_recovery_complete", lambda: s.mark_recovery_complete("exec-1", fencing_epoch=1)),
        ("record_checkpoint", lambda: s.record_checkpoint(cp)),
        ("get_latest_checkpoint", lambda: s.get_latest_checkpoint("exec-1")),
        ("list_checkpoints", lambda: s.list_checkpoints("exec-1")),
        ("upsert_effect", lambda: s.upsert_effect(eff)),
        ("get_effect", lambda: s.get_effect("ek")),
        ("list_effects", lambda: s.list_effects("exec-1")),
        ("reconcile_started_effects", lambda: s.reconcile_started_effects("exec-1", fencing_epoch=1)),
        ("open_wait", lambda: s.open_wait(w)),
        ("get_wait", lambda: s.get_wait("w1")),
        ("get_active_wait", lambda: s.get_active_wait("exec-1")),
        ("get_wait_by_key", lambda: s.get_wait_by_key("exec-1", "k")),
        ("list_waits", lambda: s.list_waits()),
        (
            "resolve_wait",
            lambda: s.resolve_wait(
                "w1",
                status="approved",
                decision="ok",
                response_json="{}",
                resolved_by_principal_id="u",
                resolved_by_actor="a",
            ),
        ),
        ("expire_overdue_waits", lambda: s.expire_overdue_waits()),
        ("list_wait_events", lambda: s.list_wait_events()),
        (
            "enqueue_steer",
            lambda: s.enqueue_steer("exec-1", steer_id="s1", author_principal_id="u", author_actor="a", body_text="b"),
        ),
        ("drain_steer_inbox", lambda: s.drain_steer_inbox("exec-1", attempt_id="a", fencing_epoch=1)),
        ("upsert_session", lambda: s.upsert_session(sess)),
        ("get_session", lambda: s.get_session("s1")),
        ("list_sessions", lambda: s.list_sessions()),
        ("list_pending_outbox", lambda: s.list_pending_outbox()),
        ("mark_outbox_flushed", lambda: s.mark_outbox_flushed([1])),
    ]
    for name, fn in calls:
        with pytest.raises(NotImplementedError, match=f"does not implement {name}"):
            fn()
