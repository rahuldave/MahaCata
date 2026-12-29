"""Tests for Spec 1 Section 9 interface leak fixes in provrun."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Mapping
from pathlib import Path
from typing import Any

import pytest

from provcat import Catalog
from provevi import SqliteStore
from provrun import (
    AgentSpec,
    DagRunExecutor,
    ExecutionHandle,
    ExecutionOutcome,
    ExecutionPlan,
    ExecutionStore,
    InputSpec,
    LocalBindStager,
    LocalProcessOrchestrator,
    Orchestrator,
    RunSettingError,
    RunSettings,
    RuntimeConfig,
    SqliteExecutionStore,
    Stager,
    SweepQuestion,
    SweepSetup,
    SweepSpec,
    run_agent,
    run_sweep,
)
from provrun.orchestrator import _UNSET, TERMINAL_EXECUTION_STATUSES
from provrun.runner import _valid_run_id


class InMemoryExecutionStore(ExecutionStore):
    """Minimal non-SQLite ExecutionStore verifying the ExecutionStore ABC contract."""

    def __init__(self) -> None:
        self._handles: dict[str, ExecutionHandle] = {}
        self._events: dict[str, list[dict[str, Any]]] = {}

    def upsert(self, handle: ExecutionHandle, *, preserve_terminal: bool = False) -> ExecutionHandle:
        existing = self._handles.get(handle.execution_id)
        if preserve_terminal and existing is not None and existing.status in TERMINAL_EXECUTION_STATUSES:
            return existing
        self._handles[handle.execution_id] = handle
        return handle

    def get(self, execution_id: str) -> ExecutionHandle | None:
        return self._handles.get(execution_id)

    def list(self, *, status: str | None = None, kind: str | None = None, limit: int = 100) -> list[ExecutionHandle]:
        items = list(self._handles.values())
        if status is not None:
            items = [h for h in items if h.status == status]
        if kind is not None:
            items = [h for h in items if h.kind == kind]
        return items[:limit]

    def list_reconcilable(self, *, limit: int = 500) -> list[ExecutionHandle]:
        return [h for h in self._handles.values() if h.status not in TERMINAL_EXECUTION_STATUSES][:limit]

    def count_running(self, *, orchestrator_name: str | None = None) -> int:
        return sum(
            1
            for h in self._handles.values()
            if h.status == "running" and (orchestrator_name is None or h.orchestrator_name == orchestrator_name)
        )

    def find_by_run_id(self, run_id: str, *, kinds: Iterable[str] | None = None) -> ExecutionHandle | None:
        allowed = set(kinds) if kinds is not None else None
        for h in reversed(list(self._handles.values())):
            if run_id in h.run_ids and (allowed is None or h.kind in allowed):
                return h
        return None

    def attach_run_id(self, execution_id: str, run_id: str) -> ExecutionHandle | None:
        cur = self._handles.get(execution_id)
        if cur is None:
            return None
        rids = tuple(dict.fromkeys((*cur.run_ids, run_id)))
        updated = ExecutionHandle(**{**cur.__dict__, "run_ids": rids})
        self._handles[execution_id] = updated
        return updated

    def mark_cancel_requested(self, execution_id: str) -> ExecutionHandle | None:
        cur = self._handles.get(execution_id)
        if cur is None:
            return None
        meta = {**dict(cur.metadata), "cancel_requested": True}
        updated = ExecutionHandle(**{**cur.__dict__, "metadata": meta})
        self._handles[execution_id] = updated
        return updated

    def claim_next_queued(self, *, orchestrator_name: str, max_concurrent: int) -> ExecutionHandle | None:
        if self.count_running(orchestrator_name=orchestrator_name) >= max_concurrent:
            return None
        for h in self._handles.values():
            if h.status == "queued" and h.orchestrator_name == orchestrator_name:
                updated = ExecutionHandle(**{**h.__dict__, "status": "running"})
                self._handles[h.execution_id] = updated
                return updated
        return None

    def transition_status(
        self,
        execution_id: str,
        status: str,
        *,
        run_ids: tuple[str, ...] | list[str] | None = None,
        external_ref: str | None = None,
        event_log_path: str | None = None,
        log_path: str | None = None,
        started_at: str | None = None,
        finished_at: str | None = None,
        exit_code: int | None = None,
        result: Any = _UNSET,
        error: str | None = None,
        metadata: Mapping[str, Any] | None = None,
        expected_status: str | Iterable[str] | None = None,
        allow_from_terminal: bool = False,
    ) -> tuple[ExecutionHandle | None, bool]:
        cur = self._handles.get(execution_id)
        if cur is None:
            return None, False
        if not allow_from_terminal and cur.status in TERMINAL_EXECUTION_STATUSES:
            return cur, False
        merged_meta = {**dict(cur.metadata), **(dict(metadata) if metadata else {})}
        updated = ExecutionHandle(
            execution_id=cur.execution_id,
            kind=cur.kind,
            orchestrator_name=cur.orchestrator_name,
            topology=cur.topology,
            status=status,
            run_ids=tuple(run_ids) if run_ids is not None else cur.run_ids,
            external_ref=external_ref if external_ref is not None else cur.external_ref,
            requested_by=cur.requested_by,
            event_log_path=event_log_path if event_log_path is not None else cur.event_log_path,
            log_path=log_path if log_path is not None else cur.log_path,
            started_at=started_at if started_at is not None else cur.started_at,
            finished_at=finished_at if finished_at is not None else cur.finished_at,
            exit_code=exit_code if exit_code is not None else cur.exit_code,
            result=cur.result if result is _UNSET else result,
            error=error if error is not None else cur.error,
            metadata=merged_meta,
        )
        self._handles[execution_id] = updated
        return updated, True

    def append_event(self, event_log_path: str | Path, event: Mapping[str, Any]) -> None:
        self._events.setdefault(str(event_log_path), []).append(dict(event))

    def read_events(self, event_log_path: str | Path | None, *, offset: int = 0) -> list[dict[str, Any]]:
        if not event_log_path:
            return []
        return list(self._events.get(str(event_log_path), [])[offset:])


class _MinimalOrchestrator(Orchestrator):
    """Minimal Orchestrator subclass testing default ABC hooks."""

    name = "minimal"

    async def submit(self, plan: ExecutionPlan, *, callable_fn: Callable[[], Awaitable[Any]] | None = None):
        raise NotImplementedError

    async def status(self, handle_or_id: ExecutionHandle | str) -> ExecutionHandle:
        raise NotImplementedError

    async def list_executions(self, *, status=None, kind=None, limit=100) -> list[ExecutionHandle]:
        return []

    async def stream_events(self, handle_or_id: ExecutionHandle | str) -> AsyncIterator[dict[str, Any]]:
        if False:  # pragma: no cover
            yield {}

    async def cancel(self, handle_or_id: ExecutionHandle | str) -> ExecutionHandle:
        raise NotImplementedError

    async def wait(self, handle_or_id: ExecutionHandle | str) -> ExecutionOutcome:
        raise NotImplementedError

    async def reconcile(self, *, predicate=None, skip_ids=()) -> list[ExecutionHandle]:
        return []

    async def park(self, handle_or_id, *, reason: str, wait_id: str | None = None) -> ExecutionHandle:
        raise NotImplementedError

    async def resume(self, handle_or_id) -> ExecutionHandle:
        raise NotImplementedError


def test_execution_store_abc_and_orchestrator_defaults(tmp_path: Path) -> None:
    """ExecutionStore(ABC) works without SQLite; LocalProcessOrchestrator uses storage_dir/db_path cleanly."""
    with pytest.raises(TypeError):
        ExecutionStore()  # type: ignore[abstract]

    mem = InMemoryExecutionStore()
    assert mem.storage_dir() is None
    assert mem.db_path() is None
    mem.append_event("mem://ev", {"type": "ping"})
    events, next_off = mem.read_events_with_offset("mem://ev", offset=0)
    assert events == [{"type": "ping"}]
    assert next_off == 1

    # LocalProcessOrchestrator accepts non-SQLite store for in_process and rejects subprocess cleanly
    orch = LocalProcessOrchestrator(mem, environ={"PROVEVI_EXECUTIONS_DB": str(tmp_path / "runs" / "executions.db")})
    assert orch.storage_roots() == (orch.work_dir,)
    assert orch.work_dir == (tmp_path / "runs" / "executions").resolve()

    plan_inproc = ExecutionPlan(
        kind="single_run",
        run_settings=RunSettings(org="acme", domain="fin", env="dev", actor="alice"),
        runtime_config=RuntimeConfig(topology="in_process"),
    )

    async def _run() -> None:
        h = await orch.submit(plan_inproc, callable_fn=lambda: asyncio.sleep(0, result={"ok": True}))
        out = await orch.wait(h)
        assert out.handle.status == "completed"
        assert out.result == {"ok": True}
        streamed = [ev async for ev in orch.stream_events(h)]
        assert any(ev["type"] == "execution_completed" for ev in streamed)

        plan_sub = ExecutionPlan(
            kind="single_run",
            run_settings=RunSettings(org="acme", domain="fin", env="dev", actor="alice"),
            runtime_config=RuntimeConfig(topology="subprocess"),
            payload={"run_file": {}},
        )
        with pytest.raises(RunSettingError, match="requires a local ExecutionStore with db_path"):
            await orch.submit(plan_sub)

    asyncio.run(_run())

    # SqliteExecutionStore exposes storage_dir() and db_path()
    sq = SqliteExecutionStore(tmp_path / "db" / "executions.db")
    assert sq.db_path() == (tmp_path / "db" / "executions.db").resolve()
    assert sq.storage_dir() == (tmp_path / "db").resolve()

    # Orchestrator ABC default methods
    minimal = _MinimalOrchestrator()
    assert minimal.release_leases("exec-1") is None
    assert minimal.storage_roots() == ()
    with pytest.raises(NotImplementedError, match="cannot spawn local workers"):
        minimal.launch_claimed(
            ExecutionHandle(
                execution_id="exec-20260101T000000Z-11111111",
                kind="single_run",
                orchestrator_name="minimal",
                topology="subprocess",
            ),
            cmd=["true"],
            log_path=tmp_path / "w.log",
            event_log_path=tmp_path / "s.jsonl",
        )


def test_stager_abc_stage_skills_and_reserved_names(tmp_path: Path) -> None:
    """run_agent invokes Stager.stage_skills() polymorphically, and _request.json/_paged are reserved input names."""
    data_root = tmp_path / "data"
    skills_root = tmp_path / "skills"
    cat = Catalog(
        {
            "stores": {
                "d": {"driver": "file", "root": str(data_root)},
                "s": {"driver": "file", "root": str(skills_root)},
            },
            "schemes": {
                "dataset": {
                    "parts": ["org", "domain", "env"],
                    "rest": "path",
                    "target": "d:///{org}/{domain}/{env}/{path}",
                },
                "skill": {
                    "parts": ["org", "domain", "env"],
                    "rest": "path",
                    "target": "s:///{org}/{domain}/{env}/{path}",
                },
            },
        },
        cache_root=tmp_path / "cache",
    )
    cat.put("dataset://acme/fin/dev/doc.txt", b"hello")
    cat.put("skill://acme/fin/dev/check/SKILL.md", b"# Check\n")

    called_custom_stage_skills: list[str] = []

    class CustomSkillStager(Stager):
        def stage(self, ctx, inputs):
            return LocalBindStager().stage(ctx, inputs)

        def stage_skills(self, ctx, run, skills):
            called_custom_stage_skills.extend(name for name, _ in skills)
            return super().stage_skills(ctx, run, skills)

    class OkBackend:
        async def run(self, ctx, agent, run):
            mounts = CustomSkillStager().mount_specs(run)
            assert any(target == "/skills" and ro for _, target, ro in mounts)
            (run.output_dir / "response.txt").write_text("done", encoding="utf-8")
            return None

    agent = AgentSpec(
        name="a1",
        backend="litellm",
        model="openai/gpt-4o-mini",
        prompt="hi",
        inputs=[InputSpec("dataset://acme/fin/dev/doc.txt", name="doc.txt")],
        skills=["skill://acme/fin/dev/check"],
    )
    out = asyncio.run(
        run_agent(
            agent,
            catalog=cat,
            org="acme",
            domain="fin",
            env="dev",
            actor="alice",
            runs_root=tmp_path / "runs",
            stager=CustomSkillStager(),
            backend=OkBackend(),
        )
    )
    assert out.status == "completed", out.error
    assert called_custom_stage_skills == ["check"]

    # Reserved input names (_request.json and _paged, case-insensitively) are rejected
    for reserved in ("_request.json", "_REQUEST.JSON", "_paged", "_Paged"):
        bad_agent = AgentSpec(
            name="a_bad",
            backend="litellm",
            model="openai/gpt-4o-mini",
            prompt="hi",
            inputs=[InputSpec("dataset://acme/fin/dev/doc.txt", name=reserved)],
        )
        bad_out = asyncio.run(
            run_agent(
                bad_agent,
                catalog=cat,
                org="acme",
                domain="fin",
                env="dev",
                actor="alice",
                runs_root=tmp_path / "runs",
                backend=OkBackend(),
            )
        )
        assert bad_out.status == "failed"
        assert isinstance(bad_out.error, ValueError)
        assert "reserved" in str(bad_out.error)


def test_run_id_arbitrary_depth_and_runtime_metadata(tmp_path: Path) -> None:
    """_RUN_ID accepts arbitrary nesting depth <= 128 chars, and run_agent stamps runtime/code_pin/image_digest."""
    deep_id = "run-20260101T000000Z-0a1b2c3d.s1.q1.sub1.leaf2"
    assert _valid_run_id(deep_id) is True
    assert _valid_run_id("run-20260101T000000Z-0a1b2c3d." + "a" * 120) is False
    assert _valid_run_id("run-20260101T000000Z-0a1b2c3d..q1") is False

    cat = Catalog({}, cache_root=tmp_path / "cache")
    store = SqliteStore(tmp_path / "evidence.db")
    agent = AgentSpec(
        name="meta-agent",
        backend="litellm",
        model="openai/gpt-4o-mini",
        prompt="hello",
        settings={"mock_response": "world"},
    )

    with pytest.raises(RunSettingError, match="runtime must be a non-empty string"):
        asyncio.run(
            run_agent(
                agent,
                catalog=cat,
                org="acme",
                domain="fin",
                env="dev",
                actor="alice",
                runs_root=tmp_path / "runs",
                store=store,
                runtime="   ",
            )
        )

    out = asyncio.run(
        run_agent(
            agent,
            catalog=cat,
            org="acme",
            domain="fin",
            env="dev",
            actor="alice",
            runs_root=tmp_path / "runs",
            store=store,
            run_id=deep_id,
            runtime="bwrap",
            code_pin="code+pkg://acme/fin/dev/pkg?at=commit:abc1234",
            image_digest="ghcr.io/acme/worker@sha256:" + "0" * 64,
        )
    )
    assert out.status == "completed", out.error
    rec = store.read_run(deep_id)
    created = next(json.loads(line) for line in rec.lines() if json.loads(line)["type"] == "run_created")
    assert created["data"]["runtime"] == "bwrap"
    assert created["data"]["code_pin"] == "code+pkg://acme/fin/dev/pkg?at=commit:abc1234"
    assert created["data"]["image_digest"] == "ghcr.io/acme/worker@sha256:" + "0" * 64


def test_dag_executor_submits_via_orchestrator_and_gap_fills_on_runtime_keys(tmp_path: Path) -> None:
    """DagRunExecutor schedules cells via Orchestrator.submit() and keys gap-fill on runtime, code_pin, image_digest."""
    cat = Catalog({}, cache_root=tmp_path / "cache")
    ev_store = SqliteStore(tmp_path / "evidence.db")
    exec_store = SqliteExecutionStore(tmp_path / "executions.db")
    orch = LocalProcessOrchestrator(exec_store, work_dir=tmp_path / "exec_work")

    submitted_plans: list[ExecutionPlan] = []
    real_submit = orch.submit

    async def spy_submit(plan: ExecutionPlan, *, callable_fn=None) -> ExecutionHandle:
        submitted_plans.append(plan)
        return await real_submit(plan, callable_fn=callable_fn)

    orch.submit = spy_submit  # type: ignore[method-assign]

    spec = SweepSpec(
        settings=RunSettings(org="acme", domain="fin", env="dev", actor="alice"),
        setups=(SweepSetup(name="s1", backend="litellm", model="openai/gpt-4o-mini"),),
        questions=(
            SweepQuestion(id="q1", prompt="Say hi", mock_response="hi-1"),
            SweepQuestion(id="q2", prompt="Say bye", depends_on=("q1",), mock_response="bye-2"),
        ),
        skip_existing=True,
    )

    with pytest.raises(RunSettingError, match="orchestrator must be an Orchestrator"):
        DagRunExecutor(spec, orchestrator="bad")  # type: ignore[arg-type]
    with pytest.raises(RunSettingError, match="runtime_config must be a RuntimeConfig"):
        DagRunExecutor(spec, runtime_config="bad")  # type: ignore[arg-type]

    res1 = asyncio.run(
        run_sweep(
            spec,
            catalog=cat,
            runs_root=tmp_path / "runs",
            store=ev_store,
            orchestrator=orch,
            runtime_config=RuntimeConfig(topology="in_process"),
            runtime="bwrap",
            code_pin="code+pkg://acme/fin/dev/app?at=commit:1111111",
            image_digest="img@sha256:" + "1" * 64,
        )
    )
    assert res1.completed == 2 and res1.executed == 2 and res1.skipped == 0
    assert len(submitted_plans) == 2
    assert submitted_plans[0].nodes[0].node_id == "s1:q1"
    assert submitted_plans[1].nodes[0].node_id == "s1:q2"

    # Identical runtime/code_pin/image_digest reuses both cells (0 new submissions)
    submitted_plans.clear()
    res2 = asyncio.run(
        run_sweep(
            spec,
            catalog=cat,
            runs_root=tmp_path / "runs",
            store=ev_store,
            orchestrator=orch,
            runtime="bwrap",
            code_pin="code+pkg://acme/fin/dev/app?at=commit:1111111",
            image_digest="img@sha256:" + "1" * 64,
        )
    )
    assert res2.skipped == 2 and res2.executed == 0
    assert submitted_plans == []

    # Changing runtime, code_pin, or image_digest (including back to None — R1 MF-6) invalidates gap-fill
    for overrides in (
        {
            "runtime": "single_container",
            "code_pin": "code+pkg://acme/fin/dev/app?at=commit:1111111",
            "image_digest": "img@sha256:" + "1" * 64,
        },
        {
            "runtime": "bwrap",
            "code_pin": "code+pkg://acme/fin/dev/app?at=commit:2222222",
            "image_digest": "img@sha256:" + "1" * 64,
        },
        {
            "runtime": "bwrap",
            "code_pin": "code+pkg://acme/fin/dev/app?at=commit:1111111",
            "image_digest": "img@sha256:" + "2" * 64,
        },
        {
            "runtime": None,
            "code_pin": None,
            "image_digest": None,
        },
    ):
        res_changed = asyncio.run(
            run_sweep(
                spec,
                catalog=cat,
                runs_root=tmp_path / "runs",
                store=ev_store,
                orchestrator=orch,
                **overrides,
            )
        )
        assert res_changed.executed == 2 and res_changed.skipped == 0

    # Custom Orchestrator returning a serialized RunOutcome dict succeeds cleanly (R1 MF-5)
    class DictOutcomeOrch(_MinimalOrchestrator):
        name = "dict_orch"

        async def submit(self, plan: ExecutionPlan, *, callable_fn=None) -> ExecutionHandle:
            assert callable_fn is not None
            out = await callable_fn()
            return ExecutionHandle(
                execution_id=plan.execution_id,
                kind=plan.kind,
                orchestrator_name=self.name,
                topology="remote",
                status="completed",
                run_ids=(out.run_id,),
                result=out.to_dict(),
            )

        async def wait(self, handle_or_id: ExecutionHandle | str) -> ExecutionOutcome:
            assert isinstance(handle_or_id, ExecutionHandle)
            return ExecutionOutcome(handle=handle_or_id, result=handle_or_id.result, error=None)

    spec_one = SweepSpec(
        settings=RunSettings(org="acme", domain="fin", env="dev", actor="alice"),
        setups=(SweepSetup(name="s1", backend="litellm", model="openai/gpt-4o-mini"),),
        questions=(SweepQuestion(id="q1", prompt="Say hi", mock_response="hi-1"),),
        skip_existing=False,
    )
    # Also exercise config_source.uri, profile_pin, and experiment branches in cell_payload
    from types import SimpleNamespace
    from provevi import Experiment, write_experiment, write_profile

    meta_root = tmp_path / "meta_store"
    meta_cat = Catalog(
        {
            "stores": {"m": {"driver": "file", "root": str(meta_root)}},
            "schemes": {
                "profile": {
                    "parts": ["org", "domain", "env"],
                    "rest": "path",
                    "target": "m:///profiles/{org}/{domain}/{env}/{path}",
                },
                "experiment": {
                    "parts": ["org", "domain", "env", "project"],
                    "rest": "path",
                    "target": "m:///experiments/{org}/{domain}/{env}/{project}/{path}",
                },
            },
        },
        cache_root=tmp_path / "meta_cache",
    )
    prof_pin, _ = write_profile(
        meta_cat,
        "profile://acme/fin/dev/base",
        {"execution": {"allowed_topologies": ["in_process", "remote"]}},
    )
    exp_pin = write_experiment(
        meta_cat,
        "experiment://acme/fin/dev/default/exp1",
        Experiment(kind="agent-eval", description="test", project="project://acme/fin/dev/default"),
        "init",
    ).pin
    meta_cat.config_source = SimpleNamespace(uri="etcd://127.0.0.1:2379/provcat")  # type: ignore[assignment]
    spec_meta = SweepSpec(
        settings=RunSettings(org="acme", domain="fin", env="dev", actor="alice", profile_pin=prof_pin),
        setups=(SweepSetup(name="s1", backend="litellm", model="openai/gpt-4o-mini"),),
        questions=(SweepQuestion(id="q1", prompt="Say hi", mock_response="hi-1"),),
        experiment=exp_pin,
        skip_existing=False,
    )
    res_dict = asyncio.run(
        run_sweep(
            spec_meta,
            catalog=meta_cat,
            runs_root=tmp_path / "runs",
            store=ev_store,
            orchestrator=DictOutcomeOrch(),
        )
    )
    assert res_dict.completed == 1 and res_dict.failed == 0

    # Subprocess topology via real LocalProcessOrchestrator executes cells out-of-process (R1 MF-5)
    import yaml
    from provcat import YamlConfig

    store_root = tmp_path / "sub_store"
    store_root.mkdir()
    cfg_path = tmp_path / "sub_catalog.yaml"
    cfg_path.write_text(
        yaml.safe_dump(
            {
                "stores": {"local": {"driver": "file", "root": str(store_root)}},
                "schemes": {
                    "run": {
                        "parts": ["org", "domain", "env", "project", "experiment", "run_id"],
                        "rest": "path",
                        "target": "local:///runs/{org}/{domain}/{env}/{project}/{experiment}/{run_id}/{path}",
                    },
                },
                "cache": {"root": str(tmp_path / "sub_cache")},
            }
        ),
        encoding="utf-8",
    )
    sub_cat = Catalog.open(YamlConfig(cfg_path))
    sub_ev = SqliteStore(tmp_path / "sub_evidence.db")
    sub_exec = SqliteExecutionStore(tmp_path / "sub_executions.db")
    sub_orch = LocalProcessOrchestrator(sub_exec, work_dir=tmp_path / "sub_exec_work")
    sub_spec = SweepSpec(
        settings=RunSettings(
            org="acme",
            domain="fin",
            env="dev",
            actor="alice",
            allow=["data://acme/fin/dev/a.txt"],
            bundle_scheme="run",
        ),
        setups=(SweepSetup(name="s1", backend="litellm", model="openai/gpt-4o-mini"),),
        questions=(
            SweepQuestion(id="q1", prompt="Say hi", mock_response="sub-hi-1"),
            SweepQuestion(id="q2", prompt="Say bye", depends_on=("q1",), mock_response="sub-bye-2"),
        ),
        skip_existing=False,
        telemetry={"destinations": {}},
    )
    res_sub = asyncio.run(
        run_sweep(
            sub_spec,
            catalog=sub_cat,
            runs_root=tmp_path / "sub_runs",
            store=sub_ev,
            orchestrator=sub_orch,
            runtime_config=RuntimeConfig(topology="subprocess"),
            runtime="subprocess",
            code_pin="code+pkg://acme/fin/dev/app?at=commit:aaaaaaa",
            image_digest="img@sha256:" + "a" * 64,
        )
    )
    assert res_sub.completed == 2 and res_sub.failed == 0
    sub_q1_rec = sub_ev.read_run(res_sub.cells[0].run_id)
    sub_q1_created = next(json.loads(line) for line in sub_q1_rec.lines() if json.loads(line)["type"] == "run_created")
    assert sub_q1_created["data"]["runtime"] == "subprocess"
    assert sub_q1_created["data"]["code_pin"] == "code+pkg://acme/fin/dev/app?at=commit:aaaaaaa"

    # Real LocalProcessOrchestrator cancellation propagates CancelledError instead of swallowing it (R1 MF-4)
    real_exec = SqliteExecutionStore(tmp_path / "cancel_exec.db")
    real_orch = LocalProcessOrchestrator(real_exec, work_dir=tmp_path / "cancel_work")

    async def _cancel_real_inproc() -> None:
        orig_execute = SingleRunExecutor.execute

        async def slow_execute(self_exec):
            await asyncio.sleep(10)
            return await orig_execute(self_exec)  # pragma: no cover

        from unittest.mock import patch

        with patch.object(SingleRunExecutor, "execute", slow_execute):
            task = asyncio.create_task(
                run_sweep(
                    spec,
                    catalog=cat,
                    runs_root=tmp_path / "cancel_runs",
                    store=ev_store,
                    orchestrator=real_orch,
                    skip_existing=False,
                )
            )
            await asyncio.sleep(0.1)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

    from provrun import SingleRunExecutor

    asyncio.run(_cancel_real_inproc())
    cancelled_handles = real_exec.list(status="cancelled")
    assert len(cancelled_handles) == 1

    # Real LocalProcessOrchestrator subprocess wait() propagates CancelledError without killing watcher prematurely
    async def _cancel_real_subproc() -> None:
        sub_c_exec = SqliteExecutionStore(tmp_path / "cancel_sub_exec.db")
        sub_c_orch = LocalProcessOrchestrator(sub_c_exec, work_dir=tmp_path / "cancel_sub_work")
        plan = ExecutionPlan(
            kind="single_run",
            run_settings=RunSettings(org="acme", domain="fin", env="dev", actor="alice"),
            runtime_config=RuntimeConfig(topology="subprocess"),
            payload={"run_file": {}},
        )
        import sys
        from unittest.mock import patch

        real_create_sub = asyncio.create_subprocess_exec

        async def sleep_sub(*_args, **kwargs):
            return await real_create_sub(sys.executable, "-c", "import time; time.sleep(10)", **kwargs)

        with patch.object(asyncio, "create_subprocess_exec", sleep_sub):
            h = await sub_c_orch.submit(plan)
        wait_task = asyncio.create_task(sub_c_orch.wait(h))
        await asyncio.sleep(0.1)
        wait_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await wait_task
        cancelled_h = await sub_c_orch.cancel(h)
        assert cancelled_h.status == "cancelled"

    asyncio.run(_cancel_real_subproc())

    # Orchestrator returning a failed ExecutionOutcome without RunOutcome yields a failed SweepCellResult
    class FailingOrch(_MinimalOrchestrator):
        name = "failing"

        async def submit(self, plan: ExecutionPlan, *, callable_fn=None) -> ExecutionHandle:
            return ExecutionHandle(
                execution_id=plan.execution_id,
                kind=plan.kind,
                orchestrator_name=self.name,
                topology="in_process",
                status="failed",
                error="boom before run",
            )

        async def wait(self, handle_or_id: ExecutionHandle | str) -> ExecutionOutcome:
            assert isinstance(handle_or_id, ExecutionHandle)
            return ExecutionOutcome(handle=handle_or_id, result=None, error="boom before run")

    res_fail = asyncio.run(
        run_sweep(spec_one, catalog=cat, runs_root=tmp_path / "runs", store=ev_store, orchestrator=FailingOrch())
    )
    assert res_fail.failed == 1
    assert res_fail.cells[0].error == "boom before run"

    # Wavefront cancellation cancels in-flight orchestrator handle cleanly
    cancelled_ids: list[str] = []

    class CancellingOrch(_MinimalOrchestrator):
        name = "cancelling"

        async def submit(self, plan: ExecutionPlan, *, callable_fn=None) -> ExecutionHandle:
            return ExecutionHandle(
                execution_id=plan.execution_id,
                kind=plan.kind,
                orchestrator_name=self.name,
                topology="in_process",
                status="running",
            )

        async def wait(self, handle_or_id: ExecutionHandle | str) -> ExecutionOutcome:
            await asyncio.sleep(10)
            raise AssertionError("unreachable")

        async def cancel(self, handle_or_id: ExecutionHandle | str) -> ExecutionHandle:
            assert isinstance(handle_or_id, ExecutionHandle)
            cancelled_ids.append(handle_or_id.execution_id)
            return ExecutionHandle(**{**handle_or_id.__dict__, "status": "cancelled"})

    async def _run_and_cancel() -> None:
        task = asyncio.create_task(
            run_sweep(spec_one, catalog=cat, runs_root=tmp_path / "runs", store=ev_store, orchestrator=CancellingOrch())
        )
        await asyncio.sleep(0.05)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(_run_and_cancel())
    assert len(cancelled_ids) == 1
