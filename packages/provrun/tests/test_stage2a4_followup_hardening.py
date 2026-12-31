"""Tests for Stage 2 PR 2A-4: non-blocking hardening and polish across provrun and provevi."""

from __future__ import annotations

import asyncio
import contextlib
import os
import uuid
from pathlib import Path
from typing import Any

import pytest
from provevi import EvidenceEvent, ProveviError, QueryableEvidenceStore, SqliteStore
from provevi.events import now as _ev_now
from provevi.sqlite import connect as _ev_connect
from provrun import (
    ExecutionFencedError,
    ExecutionHandle,
    ExecutionPlan,
    LocalDockerOrchestrator,
    LocalFileJournalBackend,
    LocalProcessOrchestrator,
    RunContext,
    RunSettingError,
    RunSettings,
    RuntimeConfig,
    SqliteExecutionStore,
    run_agent,
)
from provrun.cli import _open_cli_orchestrator
from provrun.orchestrator import _handle_runner_parked_outcome, _seal_crashed_run_evidence
from provrun.sandbox_uv import _is_blocked_extra_env
from provrun.secrets import SecretLease, SecretsManager


def _eid(prefix: str = "exec-2a4") -> str:
    return f"{prefix}-20261229T000000Z-{uuid.uuid4().hex[:8]}"


class _MemSecrets(SecretsManager):
    """Minimal SecretsManager tracking revoked refs."""

    def __init__(self) -> None:
        self.revoked: list[str] = []

    def supports(self, ref: str) -> bool:
        return True

    def resolve(self, ref: str, *, ttl_seconds: int = 900) -> SecretLease:
        return SecretLease(ref=ref, scheme="env", env_vars={"K": "V"}, expires_at="2099-01-01T00:00:00Z")

    def revoke(self, lease: SecretLease) -> None:
        self.revoked.append(lease.ref)


def _open_run(runs_root: Path, ev_store: SqliteStore | None, run_id: str, execution_id: str) -> Path:
    from provevi import FileStore

    ev_dir = runs_root / run_id / "evidence"
    ev_dir.mkdir(parents=True, exist_ok=True)
    writer = (ev_store if ev_store is not None else FileStore(runs_root)).open_run(run_id, ev_dir)
    ev0 = EvidenceEvent(
        run_id=run_id,
        seq=0,
        time=_ev_now(),
        type="run_created",
        component="RunContext",
        actor="tester",
        refs=(f"run://acme/fin/dev/agent/exp/{run_id}",),
        data={"execution_id": execution_id, "attempt_index": 1},
        payload=None,
        confidence="observed",
        prev=None,
    )
    writer.append(ev0.line())
    writer.close()
    conn = getattr(writer, "_conn", None)
    if conn is not None:
        conn.close()
    return ev_dir


def test_orchestrator_and_docker_hardening_2a4(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify PR 2A-4 hardening across orchestrator, docker_orchestrator, cli, and sandbox_uv."""
    store = SqliteExecutionStore(tmp_path / "exec.db")
    journal = LocalFileJournalBackend(tmp_path / "journal")
    ev_store = SqliteStore(tmp_path / "ev.db")
    runs_root = tmp_path / "runs"
    runs_root.mkdir()
    secrets = _MemSecrets()
    orch = LocalProcessOrchestrator(
        store=store,
        work_dir=tmp_path / "work",
        journal=journal,
        secrets_manager=secrets,
        evidence_store=ev_store,
        runs_root=runs_root,
        control_plane_url="http://127.0.0.1:9999",
    )

    # 1. Corrupt orphan provevi_event_refs row -> _seal_crashed_run_evidence catches IntegrityError and returns False!
    r_orphan_ref = "run-20261229T000030Z-orphref1"
    ev_dir_or = _open_run(runs_root, ev_store, r_orphan_ref, "exec-or")
    with contextlib.closing(_ev_connect(ev_store.path)) as conn:
        conn.execute(
            "INSERT INTO provevi_event_refs VALUES (?, ?, ?, ?)",
            (r_orphan_ref, 1, 0, f"run://acme/fin/dev/agent/exp/{r_orphan_ref}"),
        )
        conn.commit()
    assert (
        _seal_crashed_run_evidence(
            r_orphan_ref,
            execution_id="exec-or",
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
    assert not (ev_dir_or / "manifest.json").exists()

    # 2. runs_root=None rejects provevi_runs.folder whose leaf name != run_id!
    r_bad_rf = "run-20261229T000030Z-badrf001"
    _open_run(runs_root, ev_store, r_bad_rf, "exec-badrf")
    with contextlib.closing(_ev_connect(ev_store.path)) as conn:
        conn.execute("UPDATE provevi_runs SET folder = ? WHERE run_id = ?", (str(tmp_path / "wrong_name"), r_bad_rf))
        conn.commit()
    assert (
        _seal_crashed_run_evidence(
            r_bad_rf,
            execution_id="exec-badrf",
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

    # 3. Disk-only os.open raising OSError (e.g. ELOOP TOCTOU) returns False cleanly!
    r_eloop = "run-20261229T000030Z-eloop001"
    ev_dir_el = _open_run(runs_root, None, r_eloop, "exec-eloop")
    real_open = os.open

    def _fail_events_open(path: Any, flags: int, *args: Any, **kwargs: Any) -> int:
        if Path(path) == ev_dir_el / "events.jsonl":
            raise OSError("simulated ELOOP")
        return real_open(path, flags, *args, **kwargs)

    monkeypatch.setattr(os, "open", _fail_events_open)
    assert (
        _seal_crashed_run_evidence(
            r_eloop,
            execution_id="exec-eloop",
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
    monkeypatch.setattr(os, "open", real_open)

    # 4. flush_journal_outbox() exception on cancel paths is logged (not raised) in both orchestrators + helper!
    def _boom_flush(*_a: Any, **_kw: Any) -> int:
        raise RuntimeError("transient journal error")

    eid_hc = _eid("exec-hc")
    ev_hc = tmp_path / "hc.ndjson"
    store.upsert(
        ExecutionHandle(
            execution_id=eid_hc,
            kind="single_run",
            orchestrator_name=orch.name,
            topology="in_process",
            status="running",
            run_ids=(),
            requested_by="tester",
            event_log_path=str(ev_hc),
            started_at="2026-01-01T00:00:00.000000Z",
        )
    )
    store.acquire_lease(eid_hc, attempt_id="att-1", worker_node_id="n1")
    store.mark_cancel_requested(eid_hc)
    monkeypatch.setattr("provrun.orchestrator.flush_journal_outbox", _boom_flush)
    out_hc = _handle_runner_parked_outcome(
        store=store,
        journal=journal,
        execution_id=eid_hc,
        outcome_status="paused",
        run_ids=(),
        result_json=None,
        event_log=ev_hc,
        fallback_handle=store.get(eid_hc),  # type: ignore[arg-type] - seeded above
        fencing_epoch=1,
    )
    assert out_hc.status == "cancelled"

    async def _run_async_checks() -> None:
        # LocalProcessOrchestrator.park() cancel path logs flush failure and still raises ExecutionFencedError!
        eid_pc = _eid("exec-pc")
        store.upsert(
            ExecutionHandle(
                execution_id=eid_pc,
                kind="single_run",
                orchestrator_name=orch.name,
                topology="in_process",
                status="running",
                run_ids=(),
                requested_by="tester",
                event_log_path=str(tmp_path / "pc.ndjson"),
                started_at="2026-01-01T00:00:00.000000Z",
            )
        )
        store.acquire_lease(eid_pc, attempt_id="att-1", worker_node_id="n1")
        store.mark_cancel_requested(eid_pc)
        with pytest.raises(ExecutionFencedError, match="cancel"):
            await orch.park(eid_pc, reason="cancel flush log")

        # LocalProcessOrchestrator.resume() includes ts in execution_resumed!
        monkeypatch.setattr(
            "provrun.orchestrator.flush_journal_outbox",
            __import__("provrun.durability_store", fromlist=["flush_journal_outbox"]).flush_journal_outbox,
        )
        eid_rts = _eid("exec-rts")
        ev_rts = orch.work_dir / "rts.ndjson"
        store.upsert(
            ExecutionHandle(
                execution_id=eid_rts,
                kind="single_run",
                orchestrator_name=orch.name,
                topology="in_process",
                status="running",
                run_ids=(),
                requested_by="tester",
                event_log_path=str(ev_rts),
                started_at="2026-01-01T00:00:00.000000Z",
            )
        )
        store.acquire_lease(eid_rts, attempt_id="att-1", worker_node_id="n1")
        await orch.park(eid_rts, reason="pause")
        await orch.resume(eid_rts)
        res_evs = [e for e in store.read_events(ev_rts) if e.get("type") == "execution_resumed"]
        assert len(res_evs) == 1 and isinstance(res_evs[0].get("ts"), str) and res_evs[0]["ts"].endswith("Z")

        # _sweep_orphan_control_tokens() pops _control_token_epochs alongside _control_token_files!
        eid_sw = _eid("exec-sw")
        store.upsert(
            ExecutionHandle(
                execution_id=eid_sw,
                kind="single_run",
                orchestrator_name=orch.name,
                topology="subprocess",
                status="completed",
                run_ids=(),
                requested_by="tester",
                started_at="2026-01-01T00:00:00.000000Z",
            )
        )
        tok_dir = orch.work_dir / ".control_tokens"
        tok_dir.mkdir(parents=True, exist_ok=True)
        tok_p = tok_dir / f"{eid_sw}.control.token"
        tok_p.write_text("stale", encoding="utf-8")
        orch._control_token_files[eid_sw] = tok_p
        orch._control_token_epochs[eid_sw] = 1
        orch._sweep_orphan_control_tokens(skip_ids=set())
        assert not tok_p.exists()
        assert eid_sw not in orch._control_token_files and eid_sw not in orch._control_token_epochs

        # LocalDockerOrchestrator: empty-lease submit finally preserves another caller's leases + park logs flush error!
        d_secrets = _MemSecrets()
        d_orch = LocalDockerOrchestrator(
            store=store,
            work_dir=tmp_path / "dwork",
            journal=journal,
            secrets_manager=d_secrets,
        )
        monkeypatch.setattr(d_orch, "_list_live_container_eids", lambda: set())
        monkeypatch.setattr(d_orch, "_stop_containers_by_label", lambda _e: None)
        monkeypatch.setattr(d_orch, "_remove_networks_by_label", lambda _e: None)
        monkeypatch.setattr(d_orch, "_sweep_orphan_resources", lambda **_kw: None)

        eid_demp = _eid("exec-demp")
        other_lease = SecretLease(ref="env:OTHER_CALLER", scheme="env", env_vars={"A": "1"}, expires_at="2099-01-01Z")
        ready_ev = asyncio.Event()
        go_ev = asyncio.Event()

        async def _empty_body() -> dict[str, Any]:
            ready_ev.set()
            await go_ev.wait()
            return {"ok": True}

        await d_orch.submit(
            ExecutionPlan(
                execution_id=eid_demp,
                kind="single_run",
                run_settings=RunSettings(org="acme", domain="fin", env="dev", actor="tester"),
                runtime_config=RuntimeConfig(topology="single_container", image="img@sha256:" + "a" * 64),
                requested_by="tester",
            ),
            callable_fn=_empty_body,
        )
        await ready_ev.wait()
        d_orch._leases[eid_demp] = [other_lease]
        go_ev.set()
        await d_orch.wait(eid_demp)
        assert "env:OTHER_CALLER" not in d_secrets.revoked and d_orch._leases.get(eid_demp) == [other_lease]

        eid_dpc = _eid("exec-dpc")
        store.upsert(
            ExecutionHandle(
                execution_id=eid_dpc,
                kind="single_run",
                orchestrator_name=d_orch.name,
                topology="single_container",
                status="running",
                run_ids=(),
                requested_by="tester",
                event_log_path=str(tmp_path / "dpc.ndjson"),
                started_at="2026-01-01T00:00:00.000000Z",
            )
        )
        store.acquire_lease(eid_dpc, attempt_id="att-1", worker_node_id="n1")
        store.mark_cancel_requested(eid_dpc)
        monkeypatch.setattr("provrun.docker_orchestrator.flush_journal_outbox", _boom_flush)
        with pytest.raises(ExecutionFencedError, match="cancel"):
            await d_orch.park(eid_dpc, reason="docker cancel flush log")

    asyncio.run(_run_async_checks())

    # 5. CLI _open_cli_orchestrator validates store_uri before sqlite_missing check!
    with pytest.raises(ProveviError):
        _open_cli_orchestrator(
            str(tmp_path / "exec.db"),
            f"sqlite:///{tmp_path / 'missing.db'}?mode=ro",
            None,
            with_evidence=True,
        )

    # 6. sandbox_uv._is_blocked_extra_env blocks PROVRUN_FENCING_EPOCH case-insensitively!
    assert _is_blocked_extra_env("PROVRUN_FENCING_EPOCH") is True
    assert _is_blocked_extra_env("provrun_fencing_epoch") is True


def test_context_runner_and_queryable_store_hardening_2a4(tmp_path: Path) -> None:
    """Verify RunContext.finish pause_data validation, run_agent execution_id type check, and QueryableEvidenceStore."""
    from provrun.access import StubBroker

    class _NoopResolver:
        def resolve(self, *_a: Any, **_kw: Any) -> Any:  # pragma: no cover - unused in test
            raise NotImplementedError

    ev_store = SqliteStore(tmp_path / "ctx_ev.db")
    ctx = RunContext.open(
        org="acme",
        domain="fin",
        env="dev",
        actor="tester",
        broker=StubBroker([], physical_schemes=()),
        resolver=_NoopResolver(),  # type: ignore[arg-type] - minimal stub
        runs_root=tmp_path / "ctx_runs",
        store=ev_store,
    )
    with pytest.raises(RunSettingError, match="pause_data is only allowed"):
        ctx.finish(status="completed", pause_data={"reason": "bad"})
    assert ctx.status == "open"
    with pytest.raises(RunSettingError, match="pause_data must be a mapping"):
        ctx.finish(status="paused", pause_data="not-a-dict")  # type: ignore[arg-type] - testing runtime guard
    assert ctx.status == "open"
    ctx.finish(status="paused", pause_data={"reason": "ok"})
    assert ctx.status == "paused"

    # run_agent rejects non-string execution_id cleanly with RunSettingError.
    from provrun.spec import AgentSpec

    with pytest.raises(RunSettingError, match="execution_id must be a string"):
        asyncio.run(
            run_agent(
                AgentSpec(name="a", backend="stub", model="m", instructions="hi", prompt="go"),
                catalog=None,  # type: ignore[arg-type] - rejected before catalog is touched
                org="acme",
                domain="fin",
                env="dev",
                actor="tester",
                backend=object(),  # type: ignore[arg-type] - rejected before backend is touched
                execution_id=123,  # type: ignore[arg-type] - testing runtime guard
            )
        )

    # QueryableEvidenceStore default runs_of_execution() fallback orders by (started_at, run_id) and skips blank.
    class _MemQueryable(QueryableEvidenceStore):
        def __init__(self, rows: dict[str, dict[str, Any] | None]) -> None:
            self._rows = rows

        def list_runs(self) -> list[str]:
            return list(self._rows)

        def run(self, run_id: str) -> dict[str, Any] | None:
            return self._rows.get(run_id)

    _MemQueryable.__abstractmethods__ = frozenset()
    q = _MemQueryable(
        {
            "r2": {"execution_id": "exec-1", "started_at": "2026-01-02T00:00:00Z"},
            "r1": {"execution_id": "exec-1", "started_at": "2026-01-01T00:00:00Z"},
            "r3": {"execution_id": "exec-other", "started_at": "2026-01-01T00:00:00Z"},
            "r_missing": None,
        }
    )
    assert q.runs_of_execution("exec-1") == ["r1", "r2"]
    assert q.runs_of_execution("   ") == []
    assert q.runs_of_execution(123) == []  # type: ignore[arg-type] - testing runtime guard


def test_reconcile_rejects_boolean_fencing_epoch_in_process_and_docker(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify reconcile() coerces bool fencing_epoch (True == 1) to None so live epoch-1 leases stay intact."""
    from dataclasses import replace

    store = SqliteExecutionStore(tmp_path / "bool_ep.db")
    journal = LocalFileJournalBackend(tmp_path / "journal")
    proc_secrets = _MemSecrets()
    docker_secrets = _MemSecrets()
    proc_orch = LocalProcessOrchestrator(
        store=store,
        work_dir=tmp_path / "proc_work",
        journal=journal,
        secrets_manager=proc_secrets,
    )
    docker_orch = LocalDockerOrchestrator(
        store=store,
        work_dir=tmp_path / "docker_work",
        journal=journal,
        secrets_manager=docker_secrets,
        docker_bin="/bin/true",
    )
    monkeypatch.setattr(docker_orch, "_list_live_container_eids", lambda: set())
    monkeypatch.setattr(docker_orch, "_sweep_orphan_resources", lambda **_kw: None)

    def _fake_reconcile(**kw: Any) -> ExecutionHandle:
        return replace(kw["handle"], status="failed", metadata={"fencing_epoch": True})

    monkeypatch.setattr("provrun.orchestrator._reconcile_execution_with_lease", _fake_reconcile)
    monkeypatch.setattr("provrun.docker_orchestrator._reconcile_execution_with_lease", _fake_reconcile)

    eid_proc = "exec-20261229T000040Z-boolp001"
    store.upsert(
        ExecutionHandle(
            execution_id=eid_proc,
            kind="single_run",
            orchestrator_name=proc_orch.name,
            topology="subprocess",
            status="running",
            run_ids=(),
            requested_by="tester",
            started_at="2020-01-01T00:00:00.000000Z",
            metadata={"pid": 99999999},
        )
    )
    store.acquire_lease(eid_proc, attempt_id="att-bool-p1", worker_node_id="w1", lease_seconds=60.0)
    proc_orch._leases[eid_proc] = [
        SecretLease(ref="env:PROC_LIVE", scheme="env", env_vars={"K": "V"}, expires_at="2099-01-01T00:00:00Z")
    ]
    rec_proc = asyncio.run(proc_orch.reconcile())
    assert [h.execution_id for h in rec_proc] == [eid_proc]
    assert proc_secrets.revoked == []
    assert eid_proc in proc_orch._leases

    eid_docker = "exec-20261229T000040Z-boold001"
    store.upsert(
        ExecutionHandle(
            execution_id=eid_docker,
            kind="single_run",
            orchestrator_name=docker_orch.name,
            topology="single_container",
            status="running",
            run_ids=(),
            requested_by="tester",
            started_at="2020-01-01T00:00:00.000000Z",
        )
    )
    store.acquire_lease(eid_docker, attempt_id="att-bool-d1", worker_node_id="w1", lease_seconds=60.0)
    docker_orch._leases[eid_docker] = [
        SecretLease(ref="env:DOCKER_LIVE", scheme="env", env_vars={"K": "V"}, expires_at="2099-01-01T00:00:00Z")
    ]
    rec_docker = asyncio.run(docker_orch.reconcile(grace_seconds=0.0))
    assert [h.execution_id for h in rec_docker] == [eid_docker]
    assert docker_secrets.revoked == []
    assert eid_docker in docker_orch._leases
