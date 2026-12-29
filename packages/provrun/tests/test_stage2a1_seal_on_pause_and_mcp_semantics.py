"""Stage 2 PR 2A-1 tests: provevi Schema v10 Seal-on-Pause, execution_id indexing, and MCP delivery_semantics."""

from __future__ import annotations

import asyncio
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from provcat import Catalog, ConfigError, EmptyConfig, MCP_DELIVERY_SEMANTICS, parse_mcp_manifest
from provevi import ENDINGS, SCHEMA_VERSION, FileStore, SqliteStore, build_span_waterfall, replay, verify_run
from provevi._cli_ops import _TRACE_EVENTS, _build_trace
from provevi.events import EvidenceEvent, canonical
from provevi.live import shown_at
from provevi.sqlite import MIGRATIONS, connect, migrate
from provrun import AgentSpec, RunContext, StubBroker, run_agent
from provrun.errors import RunSettingError
from provrun.evidence import EVENT_TYPES
from provrun.live import LiveFeed, _status as provrun_live_status
from provrun.resolve import Resolver, Snapshot
from provrun.spec import build_rerun_spec
from provui.auth import Principal
from provui.broker import AllowAllBroker
from provui.eval_api import _build_run_trace


class _NoopResolver(Resolver):
    def snapshot(self, grant: Any, target: Path) -> Snapshot:
        raise NotImplementedError


def test_mcp_delivery_semantics_validation_defaults_and_digest_preservation() -> None:
    """Omitting delivery_semantics keeps identical to_dict() digest; explicit values validate and default cleanly."""
    base_doc = {
        "api_version": "provcat.mcp/v1",
        "kind": "external_mcp",
        "name": "payouts-mcp",
        "url": "https://mcp.example/payouts",
        "policy": {
            "read_only": True,
            "allowed_tools": ["list_payouts"],
        },
    }
    m_ro = parse_mcp_manifest(base_doc)
    assert m_ro.policy.delivery_semantics is None
    assert m_ro.policy.effective_delivery_semantics == "idempotent_with_key"
    assert "delivery_semantics" not in m_ro.policy.to_dict()

    rw_doc = {**base_doc, "policy": {"read_only": False, "allowed_tools": ["export_payouts"]}}
    m_rw = parse_mcp_manifest(rw_doc)
    assert m_rw.policy.delivery_semantics is None
    assert m_rw.policy.effective_delivery_semantics == "unsafe_to_retry"
    assert "delivery_semantics" not in m_rw.policy.to_dict()

    for sem in MCP_DELIVERY_SEMANTICS:
        doc_sem = {**base_doc, "policy": {"read_only": False, "delivery_semantics": sem}}
        parsed = parse_mcp_manifest(doc_sem)
        assert parsed.policy.delivery_semantics == sem
        assert parsed.policy.effective_delivery_semantics == sem
        assert parsed.policy.to_dict()["delivery_semantics"] == sem

    with pytest.raises(ConfigError, match="delivery_semantics"):
        parse_mcp_manifest({**base_doc, "policy": {"delivery_semantics": "maybe_once"}})


def test_provevi_schema_v10_migration_run_paused_and_execution_id(tmp_path: Path) -> None:
    """Schema v9 -> v10 migration backfills execution_id, and run_paused verifies in FileStore and SqliteStore."""
    assert SCHEMA_VERSION == 10
    assert "run_paused" in ENDINGS

    db_path = tmp_path / "evidence.db"
    conn = connect(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE")
        for v in range(1, 10):
            for st in MIGRATIONS[v]:
                st(conn) if callable(st) else conn.execute(st)
            conn.execute("INSERT OR REPLACE INTO provevi_meta VALUES ('schema_version', ?)", (str(v),))
        ev_created = EvidenceEvent(
            run_id="run-v9-mig",
            seq=0,
            time="2026-12-24T00:00:00.000000Z",
            type="run_created",
            component="RunContext",
            actor="alice",
            refs=("run://acme/ops/dev/default/default/run-v9-mig",),
            data={"org": "acme", "domain": "ops", "env": "dev", "mode": "lenient", "execution_id": "exec-mig-1"},
            payload=None,
            confidence="observed",
            prev=None,
        )
        conn.execute(
            "INSERT INTO provevi_runs (run_id, status, started_at, folder) VALUES (?, 'open', ?, ?)",
            ("run-v9-mig", ev_created.time, str(tmp_path / "runs" / "run-v9-mig" / "evidence")),
        )
        conn.execute(
            "INSERT INTO provevi_events VALUES (?, 0, ?, ?, 'run_created', 'RunContext', 'alice', ?, NULL, "
            "'observed', NULL, NULL, NULL)",
            ("run-v9-mig", ev_created.line(), ev_created.time, canonical(ev_created.data)),
        )
        conn.execute("COMMIT")
        assert migrate(conn, db_path) == 10
        row = conn.execute("SELECT execution_id FROM provevi_runs WHERE run_id = 'run-v9-mig'").fetchone()
        assert row is not None and row[0] == "exec-mig-1"
    finally:
        conn.close()

    runs_root = tmp_path / "runs"
    store = SqliteStore(tmp_path / "ev2.db", create=True)
    ctx = RunContext.open(
        org="acme",
        domain="ops",
        env="dev",
        actor="alice",
        broker=StubBroker([], physical_schemes=()),
        resolver=_NoopResolver(),
        runs_root=runs_root,
        store=store,
        trace={"trace_id": "a" * 32, "span_id": "b" * 16},
        data={"execution_id": "exec-pause-1", "attempt_index": 1},
    )
    bundle = ctx.finish(status="paused", pause_data={"wait_id": "wait-abc", "fencing_epoch": 1})
    assert ctx.status == "paused"
    assert bundle.folder == runs_root / ctx.run_id

    chk = verify_run(bundle.folder, store=store)
    assert chk.ok, chk.problems
    chk_fs = verify_run(bundle.folder, store=FileStore(runs_root))
    assert chk_fs.ok, chk_fs.problems
    stored = store.run(ctx.run_id)
    assert stored is not None
    assert stored["status"] == "paused"
    assert stored["execution_id"] == "exec-pause-1"
    assert store.runs_of_execution("exec-pause-1") == [ctx.run_id]
    assert store.runs_of_execution("") == []

    # Multi-run runs_of_execution ordering (started_at ASC, run_id ASC) and filtering
    ctx_b = RunContext.open(
        org="acme",
        domain="ops",
        env="dev",
        actor="alice",
        broker=StubBroker([], physical_schemes=()),
        resolver=_NoopResolver(),
        runs_root=runs_root,
        store=store,
        data={"execution_id": "exec-pause-1", "attempt_index": 2},
    )
    ctx_b.finish(status="completed")
    ctx_other = RunContext.open(
        org="acme",
        domain="ops",
        env="dev",
        actor="alice",
        broker=StubBroker([], physical_schemes=()),
        resolver=_NoopResolver(),
        runs_root=runs_root,
        store=store,
        data={"execution_id": "exec-other-1", "attempt_index": 1},
    )
    ctx_other.finish(status="completed")
    assert store.runs_of_execution("exec-pause-1") == [ctx.run_id, ctx_b.run_id]
    assert store.runs_of_execution("exec-other-1") == [ctx_other.run_id]

    # Tamper detection on provevi_runs.execution_id via SqliteRecord.problems()
    t_conn = connect(store.path)
    try:
        t_conn.execute("UPDATE provevi_runs SET execution_id = 'exec-tampered' WHERE run_id = ?", (ctx_b.run_id,))
        t_conn.commit()
    finally:
        t_conn.close()
    tamper_problems = store.read_run(ctx_b.run_id).problems()
    assert any("execution_id" in p for p in tamper_problems)

    replayed = list(replay(store, ctx.run_id, level="names", runs_root=runs_root))
    assert replayed[-1]["type"] == "done"
    assert replayed[-1]["status"] == "paused"
    assert replayed[0]["data"]["execution_id"] == "exec-pause-1"
    assert replayed[0]["data"]["attempt_index"] == 1
    assert replayed[1]["data"]["fencing_epoch"] == 1

    # Bool and non-int attempt_index/fencing_epoch are excluded below bodies (names & usage)
    bad_ev = EvidenceEvent(
        run_id=ctx.run_id,
        seq=0,
        time="2026-12-24T00:00:00Z",
        type="run_created",
        component="RunContext",
        actor="alice",
        refs=(),
        data={"attempt_index": True, "fencing_epoch": "2", "execution_id": "exec-pause-1"},
        payload=None,
        confidence="observed",
        prev=None,
    )
    for lvl in ("names", "usage"):
        shown_bad = shown_at(bad_ev, lvl)
        assert shown_bad is not None
        assert "attempt_index" not in shown_bad["data"]
        assert "fencing_epoch" not in shown_bad["data"]
        assert shown_bad["data"]["execution_id"] == "exec-pause-1"

    ev_objs = [EvidenceEvent.from_line(ln) for ln in store.read_run(ctx.run_id).lines()]
    spans, _ = build_span_waterfall(ev_objs, has_bodies=False)
    assert len(spans) == 1 and spans[0]["status"] == "paused"

    # mlflow_copy maps run_paused to FINISHED with non-error root span
    mlflow = pytest.importorskip("mlflow")
    from provevi.mlflow_copy import copy_run
    from provevi.telemetry import TelemetryPolicy

    ml_policy = TelemetryPolicy.from_dict(
        {"version": 1, "destinations": {"own": {"kind": "mlflow", "receives": "names"}}}
    )
    ml_res = copy_run(store, ctx.run_id, ml_policy, environ={})
    ml_client = mlflow.MlflowClient(tracking_uri=f"sqlite:///{store.path}")
    ml_run = ml_client.get_run(ml_res.mlflow_run_id)
    assert ml_run.info.status == "FINISHED"
    assert ml_res.trace_id is not None
    ml_trace = ml_client.get_trace(ml_res.trace_id)
    root_span = next(s for s in ml_trace.data.spans if s.parent_id is None)
    assert root_span.status.status_code.name != "ERROR"


def test_run_context_finish_validation_live_status_and_runner_attempt_linkage(tmp_path: Path) -> None:
    """Validate RunContext.finish(status=...), provrun.live._status, and runner execution_id/attempt_index linkage."""
    ev_store = SqliteStore(tmp_path / "ev_misc.db", create=True)
    ctx = RunContext.open(
        org="acme",
        domain="ops",
        env="dev",
        actor="alice",
        broker=StubBroker([], physical_schemes=()),
        resolver=_NoopResolver(),
        runs_root=tmp_path / "runs",
        store=ev_store,
    )
    with pytest.raises(RunSettingError, match="finish status must be"):
        ctx.finish(status="bogus")
    with pytest.raises(RunSettingError, match="cannot be combined with error"):
        ctx.finish(status="paused", error=ValueError("nope"))
    ctx.finish(status="paused")

    pause_ev = EvidenceEvent(
        run_id=ctx.run_id,
        seq=1,
        time="2026-12-24T00:00:00Z",
        type="run_paused",
        component="RunContext",
        actor="alice",
        refs=(),
        data={},
        payload=None,
        confidence="observed",
        prev=None,
    )
    assert provrun_live_status(pause_ev) == "paused"

    async def _check_live_feed() -> None:
        feed = LiveFeed(level="names", loop=asyncio.get_running_loop())
        feed._event(pause_ev.line())
        assert feed.ending == "paused"

    asyncio.run(_check_live_feed())

    agent = AgentSpec(
        name="a", backend="litellm", model="openai/gpt-4o-mini", prompt="hi", settings={"mock_response": "ok"}
    )
    cat = Catalog.open(EmptyConfig())
    with pytest.raises(RunSettingError, match="attempt_index"):
        asyncio.run(
            run_agent(
                agent,
                catalog=cat,
                org="acme",
                domain="ops",
                env="dev",
                actor="alice",
                runs_root=tmp_path / "runs",
                store=ev_store,
                execution_id="exec-r1",
                attempt_index=0,
            )
        )
    with pytest.raises(RunSettingError, match="attempt_index"):
        asyncio.run(
            run_agent(
                agent,
                catalog=cat,
                org="acme",
                domain="ops",
                env="dev",
                actor="alice",
                runs_root=tmp_path / "runs",
                store=ev_store,
                attempt_index=0,
            )
        )
    with pytest.raises(RunSettingError, match="attempt_index"):
        asyncio.run(
            run_agent(
                agent,
                catalog=cat,
                org="acme",
                domain="ops",
                env="dev",
                actor="alice",
                runs_root=tmp_path / "runs",
                store=ev_store,
                execution_id="exec-r1",
                attempt_index=True,
            )
        )
    with pytest.raises(RunSettingError, match="attempt_index"):
        asyncio.run(
            run_agent(
                agent,
                catalog=cat,
                org="acme",
                domain="ops",
                env="dev",
                actor="alice",
                runs_root=tmp_path / "runs",
                store=ev_store,
                attempt_index=True,
            )
        )
    out_att1 = asyncio.run(
        run_agent(
            agent,
            catalog=cat,
            org="acme",
            domain="ops",
            env="dev",
            actor="alice",
            runs_root=tmp_path / "runs",
            store=ev_store,
            execution_id="exec-linked-1",
        )
    )
    assert out_att1.status == "completed"
    assert ev_store.runs_of_execution("exec-linked-1") == [out_att1.run_id]
    ev1_created = EvidenceEvent.from_line(ev_store.read_run(out_att1.run_id).lines()[0])
    assert ev1_created.data["execution_id"] == "exec-linked-1"
    assert ev1_created.data["attempt_index"] == 1

    out_att1_retry = asyncio.run(
        run_agent(
            agent,
            catalog=cat,
            org="acme",
            domain="ops",
            env="dev",
            actor="alice",
            runs_root=tmp_path / "runs",
            store=ev_store,
            execution_id="exec-linked-1",
            attempt_index=2,
        )
    )
    assert out_att1_retry.status == "completed"
    assert ev_store.runs_of_execution("exec-linked-1") == [out_att1.run_id, out_att1_retry.run_id]
    ev1_retry_created = EvidenceEvent.from_line(ev_store.read_run(out_att1_retry.run_id).lines()[0])
    assert ev1_retry_created.data["execution_id"] == "exec-linked-1"
    assert ev1_retry_created.data["attempt_index"] == 2

    out_att2 = asyncio.run(
        run_agent(
            agent,
            catalog=cat,
            org="acme",
            domain="ops",
            env="dev",
            actor="alice",
            runs_root=tmp_path / "runs",
            store=ev_store,
            attempt_index=2,
        )
    )
    assert out_att2.status == "completed"
    ev2_created = EvidenceEvent.from_line(ev_store.read_run(out_att2.run_id).lines()[0])
    assert "execution_id" not in ev2_created.data
    assert ev2_created.data["attempt_index"] == 2


def test_paused_trace_rerun_spec_recovery_events_and_failed_without_error(tmp_path: Path) -> None:
    """Cover build_rerun_spec on run_paused, CLI/UI trace events, recovery EVENT_TYPES, and finish(status='failed')."""
    assert {"attempt_recovered", "unsafe_effect_ambiguous"}.issubset(EVENT_TYPES)
    assert {"run_paused", "attempt_recovered", "unsafe_effect_ambiguous"}.issubset(_TRACE_EVENTS)

    runs_root = tmp_path / "runs"
    store = SqliteStore(tmp_path / "ev_trace.db", create=True)
    ctx_paused = RunContext.open(
        org="acme",
        domain="ops",
        env="dev",
        actor="alice",
        broker=StubBroker([], physical_schemes=()),
        resolver=_NoopResolver(),
        runs_root=runs_root,
        store=store,
        data={
            "execution_id": "exec-trace-1",
            "attempt_index": 2,
            "spec": {
                "name": "a",
                "backend": "litellm",
                "model": "openai/gpt-4o-mini",
                "prompt": "hi",
            },
        },
    )
    ctx_paused.recorder.emit(
        "attempt_recovered",
        "LocalProcessOrchestrator",
        refs=[ctx_paused.run_uri],
        data={"from_epoch": 1, "to_epoch": 2},
    )
    ctx_paused.recorder.emit(
        "unsafe_effect_ambiguous",
        "LocalProcessOrchestrator",
        refs=[ctx_paused.run_uri],
        data={"effect_id": "eff-1", "delivery_semantics": "unsafe_to_retry"},
    )
    paused_bundle = ctx_paused.finish(
        status="paused",
        pause_data={"wait_id": "wait-trace-1", "bundle": "s3://acme-bundles/paused-run"},
    )
    assert verify_run(paused_bundle.folder, store=store).ok

    # build_rerun_spec preserves bundle URI from run_paused when row bundle_uri is absent (FileStore has row=None).
    rerun = build_rerun_spec(FileStore(runs_root), ctx_paused.run_id)
    assert rerun["run"]["bundle_scheme"] == "s3"

    # CLI _build_trace includes attempt_recovered, unsafe_effect_ambiguous, and run_paused spans.
    ev_objs = [EvidenceEvent.from_line(ln) for ln in store.read_run(ctx_paused.run_id).lines()]
    cli_trace = _build_trace(ctx_paused.run_id, ev_objs, store.run(ctx_paused.run_id))
    cli_types = {s["type"] for s in cli_trace["spans"]}
    assert {"run_created", "attempt_recovered", "unsafe_effect_ambiguous", "run_paused"}.issubset(cli_types)

    # provui _build_run_trace includes run_paused span.
    req = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(broker=AllowAllBroker(), mlflow_tracking_uri=None)))
    principal = Principal(id="alice", actor="alice", display_name="Alice", org="acme", roles=("researcher",))
    ui_trace = _build_run_trace(
        req,  # type: ignore[arg-type]
        principal,
        store,
        runs_root,
        ctx_paused.run_id,
        include_messages=False,
        catalog=Catalog.open(EmptyConfig()),
    )
    assert any(s["type"] == "run_paused" for s in ui_trace["spans"])

    # RunContext.finish(status="failed") without an error argument emits default 'run failed' error.
    ctx_fail = RunContext.open(
        org="acme",
        domain="ops",
        env="dev",
        actor="alice",
        broker=StubBroker([], physical_schemes=()),
        resolver=_NoopResolver(),
        runs_root=runs_root,
        store=store,
    )
    fail_bundle = ctx_fail.finish(status="failed")
    assert ctx_fail.status == "failed"
    assert verify_run(fail_bundle.folder, store=store).ok
    fail_events = [EvidenceEvent.from_line(ln) for ln in store.read_run(ctx_fail.run_id).lines()]
    assert fail_events[-1].type == "run_failed"
    assert fail_events[-1].data["error"] == "run failed"
