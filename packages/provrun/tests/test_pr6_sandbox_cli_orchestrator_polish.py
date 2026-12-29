"""Regression tests for PR 6: provrun sandbox, CLI, code_pkg, workflow, executors, orchestrator, staging polish."""

from __future__ import annotations

import asyncio
import os
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from provevi import ProveviError
from provrun import AgentSpec
from provrun.backends.workflow import WorkflowBackend, WorkflowResult
from provrun.cli import _dry_run_preflight, main as provr_main
from provrun.code_pkg import ContainerRuntime
from provrun.errors import ProvrunError, RunSettingError
from provrun.executors import DagRunExecutor, _extract_dict_score
from provrun.orchestrator import (
    ExecutionHandle,
    LocalProcessOrchestrator,
    SqliteExecutionStore,
    _extract_run_ids,
)
from provrun.sandbox_uv import _python_prefix_binds, ensure_uv_venv
from provrun.spec import RunFile, RunSettings
from provrun.staging_transport import StagingEntry, StagingFileRef
from provrun.sweep import SweepQuestion, SweepSetup, SweepSpec
from provrun.tools import ToolRegistry


def test_cli_code_dir_missing_or_corrupt_yaml_raises_run_setting_error(tmp_path: Path) -> None:
    """Both _dry_run_preflight and cmd_run reject missing or corrupt --code-dir/code.yaml with RunSettingError."""
    from provcat import Catalog

    cat = Catalog({})
    rf = RunFile(
        settings=RunSettings(org="acme", domain="fin", env="dev", actor="tester"),
        agent=AgentSpec(name="demo", backend="workflow", model="demo", prompt="hi"),
    )
    empty_dir = tmp_path / "empty_code"
    empty_dir.mkdir()
    with pytest.raises(RunSettingError, match="does not contain a code.yaml"):
        _dry_run_preflight(
            rf,
            catalog=cat,
            store=None,
            store_uri=None,
            mode="lenient",
            bundle_scheme=None,
            app=None,
            project=None,
            profile_pin=None,
            code_dir=str(empty_dir),
        )

    bad_dir = tmp_path / "bad_code"
    bad_dir.mkdir()
    (bad_dir / "code.yaml").write_bytes(b"\xff\xfe: [broken")
    with pytest.raises(RunSettingError, match="invalid code.yaml"):
        _dry_run_preflight(
            rf,
            catalog=cat,
            store=None,
            store_uri=None,
            mode="lenient",
            bundle_scheme=None,
            app=None,
            project=None,
            profile_pin=None,
            code_dir=str(bad_dir),
        )

    # Also cover cmd_run non-isolated --code-dir invalid code.yaml path
    run_yaml = tmp_path / "run.yaml"
    run_yaml.write_text(
        "run:\n"
        "  org: acme\n"
        "  domain: fin\n"
        "  env: dev\n"
        "  actor: tester\n"
        "agent:\n"
        "  name: demo\n"
        "  backend: workflow\n"
        "  model: demo\n"
        "  prompt: hi\n",
        encoding="utf-8",
    )
    rc = provr_main(["run", str(run_yaml), "--code-dir", str(bad_dir)])
    assert rc == 1


def test_sandbox_uv_ready_marker_sha_check_and_relative_symlink_loop_normpath(tmp_path: Path) -> None:
    """ensure_uv_venv verifies .provrun-ready SHA matches actual_sha; _python_prefix_binds normalizes '..' loops."""
    # 1. Corrupt/mismatched .provrun-ready is replaced via tombstone rename when uv sync succeeds
    proj = tmp_path / "proj"
    proj.mkdir()
    lock = proj / "uv.lock"
    lock.write_text("version = 1\n", encoding="utf-8")
    import hashlib

    sha = hashlib.sha256(lock.read_bytes()).hexdigest()
    from provrun.sandbox_uv import _python_abi_tag

    abi = _python_abi_tag(None)
    cache = tmp_path / "venv_cache"
    venv_dir = cache / f"{abi}-{sha}"
    (venv_dir / "bin").mkdir(parents=True)
    (venv_dir / "bin" / "python").write_text("#!/bin/sh\n", encoding="utf-8")
    (venv_dir / "stale.flag").write_text("old", encoding="utf-8")
    (venv_dir / ".provrun-ready").write_text("wrong-sha\n", encoding="utf-8")

    fake_uv = tmp_path / "fake_uv.sh"
    fake_uv.write_text(
        "#!/bin/sh\n"
        'mkdir -p "$UV_PROJECT_ENVIRONMENT/bin"\n'
        'printf "#!/bin/sh\\n" > "$UV_PROJECT_ENVIRONMENT/bin/python"\n'
        'printf "fresh" > "$UV_PROJECT_ENVIRONMENT/fresh.flag"\n',
        encoding="utf-8",
    )
    fake_uv.chmod(0o755)
    got_dir = ensure_uv_venv(proj, cache_root=cache, uv_bin=str(fake_uv))
    assert got_dir == venv_dir
    assert (venv_dir / ".provrun-ready").read_text(encoding="utf-8").strip() == sha
    assert (venv_dir / "fresh.flag").is_file()
    assert not (venv_dir / "stale.flag").exists()

    # Matching .provrun-ready hits cache cleanly without running uv
    assert ensure_uv_venv(proj, cache_root=cache, uv_bin="/nonexistent/uv-bin-missing") == venv_dir

    # Non-UTF-8 corrupt .provrun-ready does not crash and rebuilds cleanly
    (venv_dir / ".provrun-ready").write_bytes(b"\xff\xfe\xfd")
    assert ensure_uv_venv(proj, cache_root=cache, uv_bin=str(fake_uv)) == venv_dir
    assert (venv_dir / ".provrun-ready").read_text(encoding="utf-8").strip() == sha

    # Cold cache miss (no existing venv_dir) populates cleanly
    cold_cache = tmp_path / "cold_venv_cache"
    cold_dir = ensure_uv_venv(proj, cache_root=cold_cache, uv_bin=str(fake_uv))
    assert (cold_dir / ".provrun-ready").read_text(encoding="utf-8").strip() == sha

    # Two concurrent workers racing on a stale venv_dir serialize under flock without deleting the winner's venv
    from concurrent.futures import ThreadPoolExecutor

    race_cache = tmp_path / "race_venv_cache"
    race_venv = race_cache / f"{abi}-{sha}"
    (race_venv / "bin").mkdir(parents=True)
    (race_venv / "bin" / "python").write_text("#!/bin/sh\n", encoding="utf-8")
    (race_venv / ".provrun-ready").write_text("stale-sha\n", encoding="utf-8")
    slow_uv = tmp_path / "slow_uv.sh"
    slow_uv.write_text(
        "#!/bin/sh\n"
        "sleep 0.05\n"
        'mkdir -p "$UV_PROJECT_ENVIRONMENT/bin"\n'
        'printf "#!/bin/sh\\n" > "$UV_PROJECT_ENVIRONMENT/bin/python"\n'
        'printf "ok" > "$UV_PROJECT_ENVIRONMENT/valid.flag"\n',
        encoding="utf-8",
    )
    slow_uv.chmod(0o755)
    with ThreadPoolExecutor(max_workers=2) as pool:
        futs = [pool.submit(ensure_uv_venv, proj, cache_root=race_cache, uv_bin=str(slow_uv)) for _ in range(2)]
        res_dirs = [f.result() for f in futs]
    assert res_dirs == [race_venv, race_venv]
    assert (race_venv / "valid.flag").is_file()
    assert (race_venv / ".provrun-ready").read_text(encoding="utf-8").strip() == sha

    # Unreadable .provrun-ready fails marker check and runs uv sync
    (venv_dir / ".provrun-ready").chmod(0o000)
    try:
        if os.geteuid() != 0:
            with pytest.raises((ProvrunError, FileNotFoundError)):
                ensure_uv_venv(proj, cache_root=cache, uv_bin="/nonexistent/uv-bin-missing")
    finally:
        (venv_dir / ".provrun-ready").chmod(0o644)

    # 2. _python_prefix_binds detects relative `..` symlink loops via inode without breaking symlinked parents
    sub_a = tmp_path / "a" / "bin"
    sub_b = tmp_path / "b" / "bin"
    sub_a.mkdir(parents=True)
    sub_b.mkdir(parents=True)
    link_a = sub_a / "python"
    link_b = sub_b / "python"
    os.symlink("../../b/bin/python", link_a)
    os.symlink("../../a/bin/python", link_b)
    with pytest.raises(ProvrunError, match="symlink loop"):
        _python_prefix_binds(link_a)

    # Symlinked parent dir + relative '..' resolves per POSIX (not lexical normpath)
    versions = tmp_path / "opt" / "versions"
    real_py = versions / "real" / "bin"
    real_py.mkdir(parents=True)
    (real_py / "python").write_text("#!/bin/sh\n", encoding="utf-8")
    alias_target = versions / "3.13" / "bin"
    alias_target.mkdir(parents=True)
    os.symlink("../../real/bin/python", alias_target / "python")
    py_alias = tmp_path / "opt" / "py-alias"
    os.symlink(versions / "3.13", py_alias)
    binds = _python_prefix_binds(py_alias / "bin" / "python")
    assert str((versions / "real").resolve()) in binds


def test_code_pkg_user_tools_folder_staging_collision_and_workflow_nan_cleanup(tmp_path: Path) -> None:
    """Cover ContainerRuntime user, ToolRegistry missing dir, StagingEntry collision, and workflow NaN cleanup."""
    # 1. ContainerRuntime rejects blank/non-numeric/non-str user on raw OCI, while image:// blank inherits None
    for bad_user in ("", "   ", "root", 1000):
        with pytest.raises(RunSettingError, match="runtime.container.user"):
            ContainerRuntime(image="ghcr.io/acme/app:1.0", entrypoint=("python", "main.py"), user=bad_user)  # type: ignore[arg-type]
    assert (
        ContainerRuntime(image="image://acme/fin/dev/worker", entrypoint=("python", "main.py"), user="   ").user is None
    )
    assert ContainerRuntime(image="ghcr.io/acme/app:1.0", entrypoint=("python", "main.py"), user="1000:1000").user == (
        "1000:1000"
    )

    # 2. ToolRegistry.load_folder rejects non-existent folder
    reg = ToolRegistry()
    with pytest.raises(ValueError, match="does not exist or is not a directory"):
        reg.load_folder(tmp_path / "missing_tools_dir")

    # 3. StagingEntry rejects file-vs-directory prefix collision
    with pytest.raises(ValueError, match="file/directory collision"):
        StagingEntry(
            name="inp",
            role="input",
            uri="data://acme/fin/dev/folder",
            pinned_uri="data://acme/fin/dev/folder?at=version:1",
            kind="folder",
            digest="a" * 64,
            files=(
                StagingFileRef(rel_path="a", sha256="1" * 64, size=1, presigned_url="https://example.test/1"),
                StagingFileRef(rel_path="a/b", sha256="2" * 64, size=1, presigned_url="https://example.test/2"),
            ),
        )

    # 4. WorkflowBackend unlinks stale response.json when allow_nan=False fails with output_schema=None
    out_dir = tmp_path / "wf_out"
    out_dir.mkdir()
    stale = out_dir / "response.json"
    stale.write_text('{"stale": true}', encoding="utf-8")

    def _nan_wf(_ctx: Any) -> WorkflowResult:
        return WorkflowResult(text="ok", data={"bad": float("nan")})

    backend = WorkflowBackend(workflows={"nan_wf": _nan_wf})
    agent = AgentSpec(name="nan_a", backend="workflow", model="nan_wf", prompt="hi")
    ctx = SimpleNamespace(
        run_id="r_nan",
        org="acme",
        domain="fin",
        env="dev",
        actor="tester",
        recorder=SimpleNamespace(
            step=lambda *_a, **_k: _noop_ctx(),
            emit=lambda *_a, **_k: None,
            write_payload=lambda *_a, **_k: "0" * 64,
        ),
        broker=SimpleNamespace(),
    )
    run = SimpleNamespace(
        run_id="r_nan",
        output_dir=out_dir,
        input_dir=tmp_path / "in",
        scratch_dir=tmp_path / "sc",
        skills_dir=tmp_path / "sk",
        workspace_dir=tmp_path / "ws",
        paged_dir=None,
        context_packs_dir=None,
        inputs=(),
        env={},
        code_dir=None,
        code_manifest=None,
        runtime="in_process",
        resolved_image=None,
        runtime_inventory=None,
    )
    with pytest.raises(ValueError):
        asyncio.run(backend.execute(ctx, agent, run))  # type: ignore[arg-type]
    assert not stale.exists()


class _noop_ctx:
    def __enter__(self) -> Any:
        return SimpleNamespace(data={})

    def __exit__(self, *_a: Any) -> None:
        return None


def test_executors_dict_score_acceptable_policy_mapping_and_tools_dir(tmp_path: Path) -> None:
    """Cover _extract_dict_score acceptable bool check and DagRunExecutor Mapping policy + tools_dir forwarding."""
    # 1. _extract_dict_score validates acceptable as bool even when score/value is present
    with pytest.raises(ProveviError, match="acceptable must be a bool"):
        _extract_dict_score({"score": 1.0, "acceptable": "yes"}, "crit")
    assert _extract_dict_score({"score": 0.9, "acceptable": True}, "crit") == 0.9
    assert _extract_dict_score({"acceptable": True}, "crit") == 1.0

    # 2. DagRunExecutor stores resolved tools_dir and serializes Mapping policy in orchestrated cell_payload
    from provrun.orchestrator import ExecutionOutcome, Orchestrator

    captured_plans: list[Any] = []

    class _CaptureOrch(Orchestrator):
        name = "capture"

        async def submit(self, plan: Any, **_kw: Any) -> ExecutionHandle:
            captured_plans.append(plan)
            return ExecutionHandle(
                execution_id=plan.execution_id,
                kind=plan.kind,
                orchestrator_name=self.name,
                topology="subprocess",
                status="completed",
                run_ids=(plan.payload["run_id"],),
                requested_by="tester",
            )

        async def status(self, handle_or_id: Any) -> ExecutionHandle:  # pragma: no cover
            raise NotImplementedError

        async def cancel(self, handle_or_id: Any) -> ExecutionHandle:  # pragma: no cover
            raise NotImplementedError

        async def wait(self, handle_or_id: Any) -> ExecutionOutcome:
            return ExecutionOutcome(
                handle=handle_or_id, result={"status": "completed", "run_id": handle_or_id.run_ids[0]}
            )

        async def reconcile(self, **_kw: Any) -> list[ExecutionHandle]:  # pragma: no cover
            return []

        async def park(
            self, handle_or_id: Any, *, reason: str, wait_id: str | None = None
        ) -> ExecutionHandle:  # pragma: no cover
            raise NotImplementedError

        async def resume(self, handle_or_id: Any) -> ExecutionHandle:  # pragma: no cover
            raise NotImplementedError

        async def list_executions(self, **_kw: Any) -> list[ExecutionHandle]:  # pragma: no cover
            return []

        async def stream_events(self, *_a: Any, **_kw: Any) -> Any:  # pragma: no cover
            if False:
                yield {}

    tools_dir = tmp_path / "my_tools"
    tools_dir.mkdir()
    spec = SweepSpec(
        settings=RunSettings(org="acme", domain="fin", env="dev", actor="tester"),
        setups=(SweepSetup(name="s1", backend="mock", model="mock"),),
        questions=(SweepQuestion(id="q1", prompt="hi"),),
    )
    from provcat import Catalog

    cat = Catalog({"stores": {"loc": {"driver": "file", "root": str(tmp_path)}}})
    dag_exec = DagRunExecutor(
        spec,
        catalog=cat,
        runs_root=tmp_path / "runs",
        policy={"version": 1, "libraries": {}, "destinations": {}, "hosts": []},
        orchestrator=_CaptureOrch(),
        tools_dir=tools_dir,
    )
    asyncio.run(dag_exec.execute())
    assert len(captured_plans) == 1
    cp = captured_plans[0].payload
    assert cp["policy"]["version"] == 1
    assert cp["tools_dir"] == str(tools_dir.resolve())

    # 3. DagRunExecutor checks project:// URI scheme when project_record is derived from app://
    from provevi import AppManifest, ProjectManifest, write_app, write_profile, write_project
    from provcat import YamlConfig
    import yaml

    cfg_p = tmp_path / "p_provcat.yaml"
    p_root = tmp_path / "p_root"
    p_root.mkdir()
    cfg_p.write_text(
        yaml.safe_dump(
            {
                "stores": {"loc": {"driver": "file", "root": str(p_root)}},
                "schemes": {
                    "profile": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "loc:///profiles/{org}/{domain}/{env}/{path}",
                    },
                    "experiment": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "loc:///exps/{org}/{domain}/{env}/{path}",
                    },
                },
            }
        ),
        encoding="utf-8",
    )
    src = YamlConfig(cfg_p, writable=True)
    cat_p = Catalog(src.load())
    prof_pin, _ = write_profile(
        cat_p,
        "profile://acme/fin/dev/no-proj",
        {"access": {"denied_schemes": ["project"]}},
    )
    write_project(
        src,
        "project://acme/fin/dev/demo",
        ProjectManifest(kind="agent", description="d", default_experiment="experiment://acme/fin/dev/demo/base"),
    )
    write_app(
        src,
        "app://acme/fin/dev/demo/web",
        AppManifest(name="web", description="d", profile_pin=prof_pin, surfaces=("web",)),
    )
    cat_p = Catalog.open(src)
    dag_denied = DagRunExecutor(
        spec,
        catalog=cat_p,
        runs_root=tmp_path / "runs_p",
        app="app://acme/fin/dev/demo/web",
        surface="web",
    )
    with pytest.raises(RunSettingError, match="project"):
        asyncio.run(dag_denied.execute())


def test_orchestrator_readonly_uri_rowid_tiebreaker_sweep_ids_and_lease_revocation(tmp_path: Path) -> None:
    """Cover Path.as_uri() readonly SQLite, rowid DESC tie-breaker, SweepResult dict IDs, wait() and lease finally."""
    # 1. Readonly SQLite path with '#' / space in directory name via Path.as_uri()
    tricky_dir = tmp_path / "dir #1 with space"
    tricky_dir.mkdir()
    db_path = tricky_dir / "executions.db"
    store_rw = SqliteExecutionStore(db_path, create=True)
    h1 = ExecutionHandle(
        execution_id="exec-20261222T000001Z-00000001",
        kind="single_run",
        orchestrator_name="local-process",
        topology="subprocess",
        status="completed",
        run_ids=("r_shared",),
        requested_by="alice",
    )
    h2 = ExecutionHandle(
        execution_id="exec-20261222T000001Z-00000002",
        kind="single_run",
        orchestrator_name="local-process",
        topology="subprocess",
        status="completed",
        run_ids=("r_shared",),
        requested_by="alice",
    )
    store_rw.upsert(h1)
    store_rw.upsert(h2)
    import sqlite3

    with sqlite3.connect(db_path) as conn:
        conn.execute("UPDATE provrun_executions SET updated_at = '2026-12-22T00:00:01Z'")
        conn.commit()
    store_ro = SqliteExecutionStore(db_path, create=False)
    found = store_ro.find_by_run_id("r_shared")
    assert found is not None and found.execution_id == h2.execution_id

    # 2. _extract_run_ids handles SweepResult.to_dict() shape (dag_run_id + cells)
    sweep_dict = {"dag_run_id": "dag-1", "cells": [{"run_id": "c-1"}, {"run_id": "c-2"}, {"run_id": "c-1"}]}
    assert _extract_run_ids(sweep_dict) == ("dag-1", "c-1", "c-2")

    # 3. LocalProcessOrchestrator.wait() for in_process task does NOT fall into cross-process polling loop
    orch = LocalProcessOrchestrator(store_rw, work_dir=tmp_path / "orch_work")
    eid = "exec-20261222T000002Z-aaaaaaaa"
    h_in = ExecutionHandle(
        execution_id=eid,
        kind="single_run",
        orchestrator_name=orch.name,
        topology="in_process",
        status="completed",
        run_ids=("r_in",),
        requested_by="alice",
    )
    store_rw.upsert(h_in)

    async def _run_wait_in_process() -> Any:
        done_task = asyncio.create_task(asyncio.sleep(0))
        orch._tasks[eid] = done_task
        orch._results[eid] = {"ok": True}
        return await orch.wait(eid)

    out = asyncio.run(_run_wait_in_process())
    assert out.result == {"ok": True}

    # 4. cancel() still revokes leases in finally when append_event raises
    eid_q = "exec-20261222T000003Z-bbbbbbbb"
    h_q = ExecutionHandle(
        execution_id=eid_q,
        kind="single_run",
        orchestrator_name=orch.name,
        topology="subprocess",
        status="queued",
        run_ids=(),
        requested_by="alice",
        event_log_path=str(tmp_path / "ev.jsonl"),
    )
    store_rw.upsert(h_q)
    revoked: list[str] = []
    orch._revoke_leases = lambda ex_id: revoked.append(ex_id)  # type: ignore[method-assign]
    orig_append = store_rw.append_event
    store_rw.append_event = lambda *_a, **_k: (_ for _ in ()).throw(OSError("disk full"))  # type: ignore[method-assign]
    try:
        with pytest.raises(OSError, match="disk full"):
            asyncio.run(orch.cancel(eid_q))
        assert revoked == [eid_q]
    finally:
        store_rw.append_event = orig_append  # type: ignore[method-assign]

    # 5. submit() immediate-cancel branch escalates SIGKILL on TimeoutError and revokes leases in finally
    from provrun.orchestrator import DagNodePlan, ExecutionPlan, RuntimeConfig

    plan_imm = ExecutionPlan(
        kind="single_run",
        run_settings=RunSettings(org="acme", domain="fin", env="dev", actor="alice"),
        nodes=(DagNodePlan(node_id="n1", setup_name="s1", question_id="q1"),),
        runtime_config=RuntimeConfig(topology="subprocess"),
        requested_by="alice",
        payload={"run_file": {}},
    )
    revoked_imm: list[str] = []
    orig_release_slot = orch._release_attempt_slot

    def _track_release_slot(slot: Any) -> None:
        revoked_imm.append(slot.execution_id)
        orig_release_slot(slot)

    orch._release_attempt_slot = _track_release_slot  # type: ignore[method-assign] - test spy for slot release

    class _FakeSlowProc:
        pid = 999999

        def __init__(self) -> None:
            self.calls = 0

        async def communicate(self) -> tuple[bytes, bytes]:
            self.calls += 1
            if self.calls == 1:
                raise asyncio.TimeoutError()
            return b"", b""

    async def _run_immediate_cancel() -> ExecutionHandle:
        orig_spawn = asyncio.create_subprocess_exec
        orig_transition = store_rw.transition_status

        async def _fake_spawn(*_a: Any, **_kw: Any) -> Any:
            return _FakeSlowProc()

        def _cancelled_transition(ex_id: str, *_a: Any, **_kw: Any) -> tuple[ExecutionHandle, bool]:
            h_c = ExecutionHandle(
                execution_id=ex_id,
                kind="single_run",
                orchestrator_name=orch.name,
                topology="subprocess",
                status="cancelled",
                run_ids=(),
                requested_by="alice",
            )
            return h_c, False

        asyncio.create_subprocess_exec = _fake_spawn  # type: ignore[assignment]
        store_rw.transition_status = _cancelled_transition  # type: ignore[method-assign]
        try:
            return await orch.submit(plan_imm)
        finally:
            asyncio.create_subprocess_exec = orig_spawn  # type: ignore[assignment]
            store_rw.transition_status = orig_transition  # type: ignore[method-assign]

    h_imm = asyncio.run(_run_immediate_cancel())
    assert h_imm.status == "cancelled"
    assert revoked_imm == [plan_imm.execution_id]
