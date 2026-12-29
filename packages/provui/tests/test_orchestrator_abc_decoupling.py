"""Tests proving provui.jobs.JobSupervisor works with any Orchestrator and ExecutionStore ABC."""

from __future__ import annotations

import subprocess
import sys
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Mapping
from pathlib import Path
from typing import Any

from provrun.orchestrator import (
    ExecutionHandle,
    ExecutionOutcome,
    ExecutionPlan,
    ExecutionStore,
    Orchestrator,
    RuntimeConfig,
    SqliteExecutionStore,
)
from provui.jobs import JobSupervisor


class _CustomOrchestrator(Orchestrator):
    """Non-LocalProcessOrchestrator implementing the Orchestrator ABC contract."""

    name = "custom_orch"

    def __init__(self, store: ExecutionStore, root: Path) -> None:
        self.store = store
        self.root = root
        self.launched: list[str] = []
        self.released: list[str] = []
        self.reconcile_calls: list[tuple[Any, tuple[str, ...]]] = []

    async def submit(self, plan: ExecutionPlan, *, callable_fn: Callable[[], Awaitable[Any]] | None = None):
        raise NotImplementedError

    async def status(self, handle_or_id: ExecutionHandle | str) -> ExecutionHandle:
        raise NotImplementedError

    async def list_executions(self, *, status=None, kind=None, limit=100) -> list[ExecutionHandle]:
        return self.store.list(status=status, kind=kind, limit=limit)

    async def stream_events(self, handle_or_id: ExecutionHandle | str) -> AsyncIterator[dict[str, Any]]:
        if False:  # pragma: no cover
            yield {}

    async def cancel(self, handle_or_id: ExecutionHandle | str) -> ExecutionHandle:
        raise NotImplementedError

    async def wait(self, handle_or_id: ExecutionHandle | str) -> ExecutionOutcome:
        raise NotImplementedError

    async def reconcile(
        self,
        *,
        predicate: Callable[[ExecutionHandle], bool] | None = None,
        skip_ids: Iterable[str] = (),
    ) -> list[ExecutionHandle]:
        self.reconcile_calls.append((predicate, tuple(skip_ids)))
        return []

    async def park(
        self,
        handle_or_id: ExecutionHandle | str,
        *,
        reason: str,
        wait_id: str | None = None,
    ) -> ExecutionHandle:
        raise NotImplementedError

    async def resume(self, handle_or_id: ExecutionHandle | str) -> ExecutionHandle:
        raise NotImplementedError

    def release_leases(self, execution_id: str) -> None:
        self.released.append(execution_id)

    def storage_roots(self) -> tuple[Path, ...]:
        return (self.root,)

    def launch_claimed(
        self,
        handle: ExecutionHandle,
        *,
        cmd: list[str],
        runtime_config: RuntimeConfig | None = None,
        log_path: Path,
        event_log_path: Path,
        extra_metadata: Mapping[str, Any] | None = None,
    ) -> tuple[subprocess.Popen[bytes], ExecutionHandle | None, bool]:
        self.launched.append(handle.execution_id)
        proc = subprocess.Popen([sys.executable, "-c", "pass"])
        updated, transitioned = self.store.transition_status(
            handle.execution_id,
            "running",
            external_ref=f"pid:{proc.pid}",
            event_log_path=str(event_log_path),
            log_path=str(log_path),
            metadata=extra_metadata,
        )
        return proc, updated, transitioned


class _NoLaunchOrchestrator(_CustomOrchestrator):
    """Orchestrator subclass inheriting default NotImplementedError launch_claimed()."""

    name = "no_launch"

    launch_claimed = Orchestrator.launch_claimed  # type: ignore[assignment]


class _RemoteLikeStore(SqliteExecutionStore):
    """ExecutionStore pretending to have no local filesystem path."""

    def storage_dir(self) -> Path | None:
        return None

    def db_path(self) -> Path | None:
        return None


def test_job_supervisor_decoupled_from_local_process_orchestrator(tmp_path: Path) -> None:
    """JobSupervisor delegates spawn, lease release, storage_roots and reconcile through Orchestrator ABC."""
    exec_store = SqliteExecutionStore(tmp_path / "executions.db")
    orch_root = tmp_path / "custom_orch_root"
    orch_root.mkdir()
    orch = _CustomOrchestrator(exec_store, orch_root)

    sup = JobSupervisor(
        exec_store,
        work_dir=tmp_path / "work",
        evidence_db=tmp_path / "ev.db",
        runs_root=tmp_path / "runs",
        orchestrator=orch,
    )
    assert orch_root.resolve() in sup.allowed_log_roots()

    # Reconcile passes predicate and skip_ids through Orchestrator ABC
    pred = lambda _h: True  # noqa: E731
    assert sup.reconcile(allow_execution=pred) == []
    assert orch.reconcile_calls and orch.reconcile_calls[-1][0] is pred

    # Launch claimed works without being a LocalProcessOrchestrator
    handle = sup.enqueue_run(
        actor="alice@acme.example",
        run_file_dict={"run": {"org": "acme", "domain": "fin", "env": "dev", "actor": "alice@acme.example"}},
        dispatch_now=True,
    )
    assert handle.execution_id in orch.launched
    sup.shutdown()
    assert handle.execution_id in orch.released

    # Orchestrator inheriting default NotImplementedError launch_claimed fails cleanly
    no_launch = _NoLaunchOrchestrator(exec_store, orch_root)
    sup_nl = JobSupervisor(
        exec_store,
        work_dir=tmp_path / "work_nl",
        evidence_db=tmp_path / "ev.db",
        runs_root=tmp_path / "runs",
        orchestrator=no_launch,
    )
    h_nl = sup_nl.enqueue_run(
        actor="alice@acme.example",
        run_file_dict={"run": {"org": "acme", "domain": "fin", "env": "dev", "actor": "alice@acme.example"}},
        dispatch_now=True,
    )
    final_nl = exec_store.get(h_nl.execution_id)
    assert final_nl is not None and final_nl.status == "failed"
    assert "cannot spawn local workers" in str(final_nl.error)

    # Non-local ExecutionStore (db_path() is None) omits store dir from allowed_log_roots and fails worker cmd cleanly
    remote_store = _RemoteLikeStore(tmp_path / "remote_like.db")
    sup_remote = JobSupervisor(
        remote_store,
        work_dir=tmp_path / "work_remote",
        evidence_db=tmp_path / "ev.db",
        runs_root=tmp_path / "runs",
        orchestrator=_CustomOrchestrator(remote_store, orch_root),
    )
    assert tmp_path.resolve() not in sup_remote.allowed_log_roots()
    h_rem = sup_remote.enqueue_run(
        actor="alice@acme.example",
        run_file_dict={"run": {"org": "acme", "domain": "fin", "env": "dev", "actor": "alice@acme.example"}},
        dispatch_now=True,
    )
    final_rem = remote_store.get(h_rem.execution_id)
    assert final_rem is not None and final_rem.status == "failed"
    assert "does not expose a local database path" in str(final_rem.error)
