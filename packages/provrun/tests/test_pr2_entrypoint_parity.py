"""PR 2 entrypoint parity tests for provrun destinations, models, runner, sweep, executors, and CLI."""

from __future__ import annotations

import asyncio
import json
import os
import sys
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
import yaml
from provcat import Catalog, NodeBlobCache
from provevi import ProveviError, SqliteStore, TelemetryPolicy
from provrun import (
    AgentManifest,
    AgentSpec,
    InputSpec,
    LocalEnvSecretsManager,
    RunFile,
    RunSettings,
    RuntimeConfig,
    SweepSpec,
    parse_agent_manifest,
    run_file_sync,
)
from provrun.runner import preflight_isolated_sweep
from provrun.backends.litellm import LiteLLMBackend
from provrun.cli import main as provr_main
from provrun.destinations import _copy_in_process
from provrun.errors import RunFileError, RunSettingError
from provrun.executors import DagRunExecutor
from provrun.orchestrator_worker import run_worker_payload
from provrun.sweep import lint_sweep_spec, run_judge_pass_sync, run_sweep_sync


def _make_catalog(tmp_path: Path) -> tuple[Catalog, Path]:
    """Create a rooted local catalog with schemes for all provcat/provrun asset types."""
    root = tmp_path / "catroot"
    root.mkdir()
    cfg = {
        "stores": {"local": {"driver": "file", "root": str(root)}},
        "schemes": {
            s: {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": f"local:///{s}/{{org}}/{{domain}}/{{env}}/{{path}}",
                "pass_selector": True,
            }
            for s in (
                "data",
                "prompt",
                "skill",
                "model",
                "agent",
                "profile",
                "mcp",
                "project",
                "app",
                "experiment",
                "run",
            )
        },
    }
    cfg_path = tmp_path / "provcat.yaml"
    cfg_path.write_text(yaml.safe_dump(cfg), encoding="utf-8")
    return Catalog(cfg, cache=NodeBlobCache(tmp_path / "nc")), cfg_path


def _pin_logical(cat: Catalog, logical_uri: str, msg: str = "init") -> str:
    """Commit logical_uri and return a logical URI carrying the commit selector."""
    committed = str(cat.commit(logical_uri, msg))
    _, _, qs = committed.partition("?")
    return f"{logical_uri}?{qs}" if qs else logical_uri


def _seed_default_experiment(cat: Catalog, tmp_path: Path) -> str:
    """Create and commit the default experiment so provr run/sweep finds it."""
    exp_f = tmp_path / "experiment.yaml"
    exp_f.write_text(
        yaml.safe_dump({"kind": "agent-eval", "project": "project://acme/risk/dev/default", "description": "default"}),
        encoding="utf-8",
    )
    cat.put("experiment://acme/risk/dev/default/default/experiment.yaml", exp_f)
    return _pin_logical(cat, "experiment://acme/risk/dev/default/default")


def test_destinations_copy_in_process_requires_sqlite_uri(tmp_path: Path) -> None:
    """_copy_in_process must refuse non-sqlite store_uri even when store_path is set."""

    class _FakePgStore:
        def storage_path(self) -> Path:
            return tmp_path / "ev.db"

        def storage_uri(self) -> str:
            return "postgresql://host/db"

    res = _copy_in_process(
        "run-1",
        _FakePgStore(),
        tmp_path,
        TelemetryPolicy.from_dict({"version": 1, "destinations": {}}, source="t"),
        {},
    )
    assert "error" in res and "file and sqlite stores" in res["error"]


def test_litellm_backend_refuses_mcp_and_provcat_ro(tmp_path: Path) -> None:
    """LiteLLMBackend fails fast when mcp_servers or provcat_ro_prefixes are configured."""
    from types import SimpleNamespace

    backend = LiteLLMBackend()
    dummy_ctx = SimpleNamespace(run_id="r-1", emit=lambda *a, **k: None)
    agent_mcp = AgentSpec(
        name="a",
        backend="litellm",
        model="openai/gpt-4o-mini",
        prompt="hi",
        settings={"mock_response": "hi"},
        mcp_servers=["mcp://acme/risk/dev/tools"],
    )
    with pytest.raises(RunSettingError, match="does not support mcp_servers"):
        asyncio.run(backend.execute(dummy_ctx, agent_mcp, None))  # type: ignore[arg-type]

    agent_ro = AgentSpec(
        name="a",
        backend="litellm",
        model="openai/gpt-4o-mini",
        prompt="hi",
        settings={"mock_response": "hi"},
        provcat_ro_prefixes=["data://acme/risk/dev/docs"],
    )
    with pytest.raises(RunSettingError, match="does not support mcp_servers"):
        asyncio.run(backend.execute(dummy_ctx, agent_ro, None))  # type: ignore[arg-type]


def test_agent_manifest_mcp_and_provcat_ro_roundtrip_and_validation() -> None:
    """AgentManifest parses, validates, and serializes mcp_servers and provcat_ro_prefixes."""
    raw = yaml.safe_dump(
        {
            "version": 1,
            "name": "researcher",
            "model": "openai/gpt-4o-mini",
            "mcp_servers": ["mcp://acme/risk/dev/tools"],
            "provcat_ro_prefixes": ["data://acme/risk/dev/docs"],
        }
    ).encode("utf-8")
    m = parse_agent_manifest(raw, uri="agent://acme/risk/dev/researcher")
    assert isinstance(m, AgentManifest)
    assert m.mcp_servers == ("mcp://acme/risk/dev/tools",)
    assert m.provcat_ro_prefixes == ("data://acme/risk/dev/docs",)
    as_dict = m.to_dict()
    assert as_dict["mcp_servers"] == ["mcp://acme/risk/dev/tools"]
    assert as_dict["provcat_ro_prefixes"] == ["data://acme/risk/dev/docs"]

    for bad_key in ("mcp_servers", "provcat_ro_prefixes"):
        bad_non_list = yaml.safe_dump({"version": 1, "name": "x", "model": "m", bad_key: "not-a-list"}).encode("utf-8")
        with pytest.raises(RunSettingError, match=bad_key):
            parse_agent_manifest(bad_non_list, uri="agent://acme/risk/dev/x")
        bad_elem = yaml.safe_dump({"version": 1, "name": "x", "model": "m", bad_key: [""]}).encode("utf-8")
        with pytest.raises(RunSettingError, match=bad_key):
            parse_agent_manifest(bad_elem, uri="agent://acme/risk/dev/x")


def test_runner_canonical_profile_pin_settings_runtime_stage_names_and_socket_clamp(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify runner canonical profile_pin compare, runtime checks, stage validation, and socket clamp."""
    cat, _ = _make_catalog(tmp_path)
    store = SqliteStore(tmp_path / "ev.db")

    # Write a profile restricting allowed_runtimes to ["bwrap"]
    prof_file = tmp_path / "profile.yaml"
    prof_file.write_text(
        yaml.safe_dump({"execution": {"allowed_runtimes": ["bwrap"]}}),
        encoding="utf-8",
    )
    cat.put("profile://acme/risk/dev/strict-rt/profile.yaml", prof_file)
    prof_pin = _pin_logical(cat, "profile://acme/risk/dev/strict-rt")
    _seed_default_experiment(cat, tmp_path)

    # Canonical profile_pin compare accepts trailing slash / equivalent form
    from provevi.profiles import compile_profile_policy, read_profile_chain

    compiled = compile_profile_policy(read_profile_chain(cat, prof_pin), profile_pin=prof_pin)
    rf_ok = RunFile(
        settings=RunSettings(org="acme", domain="risk", env="dev", actor="tester", profile_pin=prof_pin),
        agent=AgentSpec(
            name="a",
            backend="litellm",
            model="openai/gpt-4o-mini",
            prompt="hello",
            settings={"mock_response": "ok"},
        ),
    )
    # Trailing slash before ?at= is canonicalized identically
    base_p, _, qs_p = prof_pin.partition("?")
    alt_pin = f"{base_p}/?{qs_p}" if qs_p else f"{base_p}/"
    rec = run_file_sync(
        rf_ok,
        catalog=cat,
        store=store,
        runs_root=tmp_path / "runs",
        profile=compiled,
        profile_pin=alt_pin,
        runtime="bwrap",
    )
    assert rec.status == "completed"

    # Mismatched settings runtime is rejected by profile even when no code_manifest is present
    rf_bad_rt = RunFile(
        settings=RunSettings(org="acme", domain="risk", env="dev", actor="tester", profile_pin=prof_pin),
        agent=AgentSpec(
            name="a",
            backend="litellm",
            model="openai/gpt-4o-mini",
            prompt="hello",
            settings={"runtime": "none", "mock_response": "ok"},
        ),
    )
    with pytest.raises(RunSettingError, match="runtime"):
        run_file_sync(
            rf_bad_rt,
            catalog=cat,
            store=store,
            runs_root=tmp_path / "runs",
            profile=compiled,
            profile_pin=prof_pin,
        )

    # Custom stager still validates stage names before invoking stager.stage() / stager.stage_skills()
    data_f = tmp_path / "doc.txt"
    data_f.write_text("hi", encoding="utf-8")
    cat.put("data://acme/risk/dev/doc.txt", data_f)

    class _DummyStager:
        def stage(self, *args: Any, **kwargs: Any) -> Any:
            raise AssertionError("stage should not be called for invalid stage name")

        def stage_skills(self, *args: Any, **kwargs: Any) -> Any:
            raise AssertionError("stage_skills should not be called for invalid skill name")

    rf_bad_stage = RunFile(
        settings=RunSettings(org="acme", domain="risk", env="dev", actor="tester"),
        agent=AgentSpec(
            name="a",
            backend="litellm",
            model="openai/gpt-4o-mini",
            prompt="hello",
            settings={"mock_response": "ok"},
            inputs=[InputSpec(uri="data://acme/risk/dev/doc.txt", name="../escape.txt")],
        ),
    )
    rec_bad = run_file_sync(
        rf_bad_stage,
        catalog=cat,
        store=store,
        runs_root=tmp_path / "runs",
        stager=_DummyStager(),  # type: ignore[arg-type]
    )
    assert rec_bad.status == "failed"

    # Long run_id (>64 chars) clamps gw_exec_id and OSError on /tmp socket dir falls back cleanly
    skill_f = tmp_path / "SKILL.md"
    skill_f.write_text("# skill", encoding="utf-8")
    cat.put("skill://acme/risk/dev/s1/SKILL.md", skill_f)

    mcp_f = tmp_path / "mcp.yaml"
    mcp_f.write_text(
        yaml.safe_dump(
            {
                "version": 1,
                "name": "ro",
                "transport": "streamable_http",
                "endpoint": "https://127.0.0.1:9999/mcp",
                "tools": [{"name": "ping"}],
            }
        ),
        encoding="utf-8",
    )
    cat.put("mcp://acme/risk/dev/ro/mcp.yaml", mcp_f)

    import provrun.runner as runner_mod

    orig_mkdtemp = runner_mod.tempfile.mkdtemp

    def _fail_tmp_once(*args: Any, **kwargs: Any) -> str:
        if kwargs.get("dir") == "/tmp":
            raise OSError("simulated /tmp unavailable")
        return orig_mkdtemp(*args, **kwargs)

    monkeypatch.setattr(runner_mod.tempfile, "mkdtemp", _fail_tmp_once)

    class _NoopBackend:
        name = "noop"

        async def run(self, ctx: Any, agent: Any, run: Any) -> Any:
            from provrun.backends import RunResult

            assert run.broker_socket_path is not None
            return RunResult("done", 0.0)

    rf_gw = RunFile(
        settings=RunSettings(org="acme", domain="risk", env="dev", actor="tester"),
        agent=AgentSpec(
            name="a",
            backend="noop",
            model="openai/gpt-4o-mini",
            prompt="hello",
            provcat_ro_prefixes=["data://acme/risk/dev"],
        ),
    )
    long_run_id = "run-20261215T000000Z-0a1b2c3d." + "a" * 50
    rec_gw = run_file_sync(
        rf_gw,
        catalog=cat,
        store=store,
        runs_root=tmp_path / "runs",
        backend=_NoopBackend(),
        run_id=long_run_id,
    )
    assert rec_gw.status == "completed", repr(rec_gw.error)


def test_sweep_setup_lint_preflight_dag_and_judge_parity(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify SweepSetup mcp/provcat_ro/runtime, preflight_isolated_sweep, DagRunExecutor, and JudgeExecutor parity."""
    cat, cfg_path = _make_catalog(tmp_path)
    store = SqliteStore(tmp_path / "ev.db")

    # Seed data + profile + agent manifest with mcp_servers & provcat_ro_prefixes
    doc_f = tmp_path / "doc.txt"
    doc_f.write_text("revenue 42M", encoding="utf-8")
    cat.put("data://acme/risk/dev/docs/doc.txt", doc_f)

    prof_f = tmp_path / "profile.yaml"
    prof_f.write_text(
        yaml.safe_dump(
            {
                "surfaces": {"allowed_surface_types": ["cli"], "external_facing_allowed": False},
                "execution": {"allowed_runtimes": ["bwrap"]},
            }
        ),
        encoding="utf-8",
    )
    cat.put("profile://acme/risk/dev/p1/profile.yaml", prof_f)
    prof_pin = _pin_logical(cat, "profile://acme/risk/dev/p1")
    _seed_default_experiment(cat, tmp_path)

    agent_f = tmp_path / "agent.yaml"
    agent_f.write_text(
        yaml.safe_dump(
            {
                "version": 1,
                "name": "analyst",
                "model": "openai/gpt-4o-mini",
                "system_prompt": "Be accurate.",
                "provcat_ro_prefixes": ["data://acme/risk/dev/docs"],
            }
        ),
        encoding="utf-8",
    )
    cat.put("agent://acme/risk/dev/analyst/agent.yaml", agent_f)

    sweep_doc = {
        "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "tester"},
        "setups": [
            {
                "name": "s1",
                "backend": "litellm",
                "model": "openai/gpt-4o-mini",
                "runtime": "bwrap",
                "mcp_servers": [],
                "provcat_ro_prefixes": [],
            }
        ],
        "questions": [{"id": "q1", "prompt": "What is revenue?", "mock_response": "revenue 42M"}],
    }
    lint = lint_sweep_spec(sweep_doc, catalog=cat)
    assert lint.ok
    spec = SweepSpec.from_dict(sweep_doc)
    assert spec.setups[0].runtime == "bwrap"

    # Bad SweepSetup field types fail cleanly
    for bad_field in ("mcp_servers", "provcat_ro_prefixes"):
        bad_doc = {
            "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "tester"},
            "setups": [{"name": "s", "backend": "litellm", "model": "m", bad_field: "bad"}],
            "questions": [{"id": "q1", "prompt": "p"}],
        }
        with pytest.raises(RunFileError, match=bad_field):
            SweepSpec.from_dict(bad_doc)
    bad_rt_doc = {
        "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "tester"},
        "setups": [{"name": "s", "backend": "litellm", "model": "m", "runtime": 123}],
        "questions": [{"id": "q1", "prompt": "p"}],
    }
    with pytest.raises(RunFileError, match="runtime"):
        SweepSpec.from_dict(bad_rt_doc)

    # preflight_isolated_sweep enforces surface & external_facing across setups
    pf_ok = preflight_isolated_sweep(cat, spec, profile_pin=prof_pin, surface="cli", external_facing=False)
    assert pf_ok.profile_pin == prof_pin
    assert pf_ok.runtime == "bwrap"
    with pytest.raises(ProveviError, match="external"):
        preflight_isolated_sweep(cat, spec, profile_pin=prof_pin, surface="cli", external_facing=True)

    # Agent-backed setup inherits provcat_ro_prefixes in preflight_isolated_sweep
    agent_sweep = SweepSpec.from_dict(
        {
            "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "tester"},
            "setups": [{"name": "a1", "agent": "agent://acme/risk/dev/analyst"}],
            "questions": [{"id": "q1", "prompt": "check"}],
        }
    )
    pf_agent = preflight_isolated_sweep(cat, agent_sweep)
    assert pf_agent.network_mode == "none"

    # DagRunExecutor: topology="subprocess" must not leak into eff_runtime; coordinator records metadata.
    pol = TelemetryPolicy.from_dict({"version": 1, "destinations": {}}, source="test")
    dag_exec = DagRunExecutor(
        spec,
        catalog=cat,
        store=store,
        runs_root=tmp_path / "runs",
        profile_pin=prof_pin,
        surface="cli",
        external_facing=False,
        session_id="sess-pr2-dag",
        policy=pol,
        secrets_manager=LocalEnvSecretsManager(),
        runtime_config=RuntimeConfig(topology="subprocess"),
        allow_http_loopback=True,
        node_cache=tmp_path / "nc",
    )
    dag_res = dag_exec.execute_sync()
    assert len(dag_res.cells) == 1
    assert dag_res.cells[0].status == "completed"
    dag_row = store.run(dag_res.dag_run_id)
    assert dag_row is not None
    assert dag_row.get("session_id") == "sess-pr2-dag"
    # Verify run_created on DAG coordinator contains surface, session_id, profile_sha256, telemetry
    dag_events = [json.loads(line) for line in store.read_run(dag_res.dag_run_id).lines()]
    created_data = next(e["data"] for e in dag_events if e["type"] == "run_created")
    assert created_data["surface"] == "cli"
    assert created_data["session_id"] == "sess-pr2-dag"
    assert created_data["profile_sha256"]
    assert "telemetry" in created_data

    # Verify child cell run got session_id too
    cell_rid = dag_res.cells[0].run_id
    assert cell_rid is not None
    assert store.run(cell_rid)["session_id"] == "sess-pr2-dag"

    # JudgeExecutor & run_judge_pass_sync forward all 12 governance/telemetry/runtime kwargs
    j_spec = AgentSpec(
        name="judge-acc",
        backend="litellm",
        model="openai/gpt-4o-mini",
        prompt="grade",
        settings={"mock_response": '{"score": 0.9, "rationale": "matches 42M"}'},
    )
    j_rows = run_judge_pass_sync(
        store,
        run_ids=[cell_rid],
        metric_name="accuracy",
        rubric="Score accuracy",
        judge_spec=j_spec,
        catalog=cat,
        runs_root=tmp_path / "runs",
        mode="lenient",
        policy=pol,
        profile_pin=prof_pin,
        surface="cli",
        external_facing=False,
        runtime="bwrap",
        session_id="sess-pr2-judge",
        allow_http_loopback=True,
        secrets_manager=LocalEnvSecretsManager(),
    )
    assert len(j_rows) == 1
    judge_rid = j_rows[0]["metadata"]["judge_run_id"]
    assert store.run(judge_rid)["session_id"] == "sess-pr2-judge"

    # run_sweep_sync forwards session_id, allow_http_loopback, node_cache cleanly
    sw_res = run_sweep_sync(
        spec,
        catalog=cat,
        store=store,
        runs_root=tmp_path / "runs",
        profile_pin=prof_pin,
        surface="cli",
        session_id="sess-pr2-sw",
        allow_http_loopback=True,
        node_cache=tmp_path / "nc",
    )
    assert len(sw_res.cells) == 1
    assert sw_res.cells[0].status == "completed"

    # orchestrator_worker forwards new kwargs into DagRunExecutor
    captured: dict[str, Any] = {}

    class _FakeDagExec:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            captured.update(kwargs)

        def execute_sync(self) -> Any:
            return type(
                "_R",
                (),
                {
                    "dag_run_id": "dag-1",
                    "cells": [],
                    "succeeded": 0,
                    "failed": 0,
                    "skipped_dependency": 0,
                    "to_dict": lambda self: {"dag_run_id": "dag-1", "cells": [], "succeeded": 0, "failed": 0},
                },
            )()

    from provrun.orchestrator import ExecutionHandle, SqliteExecutionStore

    exec_db = tmp_path / "ow_exec.db"
    ex_store = SqliteExecutionStore(exec_db)
    ex_store.upsert(
        ExecutionHandle(
            execution_id="exec-ow-1",
            kind="dag_sweep",
            orchestrator_name="local_process",
            topology="subprocess",
            requested_by="tester",
            status="running",
        )
    )
    payload_path = tmp_path / "worker_payload.json"
    payload_path.write_text(
        json.dumps(
            {
                "execution_id": "exec-ow-1",
                "executions_db": str(exec_db),
                "event_log_path": str(tmp_path / "ow_events.jsonl"),
                "result_path": str(tmp_path / "ow_result.json"),
                "kind": "dag_sweep",
                "catalog_config": str(cfg_path),
                "store_uri": f"sqlite:///{tmp_path / 'ev.db'}",
                "runs_root": str(tmp_path / "runs"),
                "payload": {
                    "sweep_doc": sweep_doc,
                    "runtime": "bwrap",
                    "session_id": "sess-ow",
                    "allow_http_loopback": True,
                    "node_cache": str(tmp_path / "nc"),
                },
            }
        ),
        encoding="utf-8",
    )
    with patch("provrun.orchestrator_worker.DagRunExecutor", _FakeDagExec):
        assert run_worker_payload(payload_path) == 0
    assert captured["runtime"] == "bwrap"
    assert captured["session_id"] == "sess-ow"
    assert captured["allow_http_loopback"] is True
    assert captured["node_cache"] == str(tmp_path / "nc")


def test_provr_cli_run_dry_run_sweep_and_judge_parity(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify provr run (--dry-run, --session-id, --external-facing), provr sweep, and provr judge flags."""
    monkeypatch.setenv("XDG_DATA_HOME", str(tmp_path / "xdg"))
    cat, cfg_path = _make_catalog(tmp_path)
    db_path = tmp_path / "ev.db"
    db_uri = f"sqlite:///{db_path}"
    runs_root = tmp_path / "runs"
    nc_dir = tmp_path / "nc"

    prof_f = tmp_path / "profile.yaml"
    prof_f.write_text(
        yaml.safe_dump(
            {
                "surfaces": {"allowed_surface_types": ["cli"], "external_facing_allowed": False},
            }
        ),
        encoding="utf-8",
    )
    cat.put("profile://acme/risk/dev/cli-p/profile.yaml", prof_f)
    prof_pin = _pin_logical(cat, "profile://acme/risk/dev/cli-p")
    _seed_default_experiment(cat, tmp_path)

    run_yaml = tmp_path / "run.yaml"
    run_yaml.write_text(
        yaml.safe_dump(
            {
                "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "tester"},
                "agent": {"name": "a", "backend": "litellm", "model": "openai/gpt-4o-mini", "prompt": "hi"},
            }
        ),
        encoding="utf-8",
    )

    # --dry-run rejects external_facing when profile forbids it
    rc_bad = provr_main(
        [
            "run",
            str(run_yaml),
            "--config",
            str(cfg_path),
            "--store",
            db_uri,
            "--profile-pin",
            prof_pin,
            "--surface",
            "cli",
            "--external-facing",
            "--dry-run",
        ]
    )
    assert rc_bad != 0
    capsys.readouterr()

    # --dry-run succeeds with allowed surface
    rc_ok = provr_main(
        [
            "run",
            str(run_yaml),
            "--config",
            str(cfg_path),
            "--store",
            db_uri,
            "--profile-pin",
            prof_pin,
            "--surface",
            "cli",
            "--dry-run",
        ]
    )
    assert rc_ok == 0
    assert json.loads(capsys.readouterr().out)["dry_run"] is True

    # In-process provr run with --session-id
    rc_run = provr_main(
        [
            "--runs",
            str(runs_root),
            "--store",
            db_uri,
            "run",
            str(run_yaml),
            "--config",
            str(cfg_path),
            "--node-cache",
            str(nc_dir),
            "--profile-pin",
            prof_pin,
            "--surface",
            "cli",
            "--session-id",
            "sess-cli-run",
            "--mock-response",
            "answer 42",
        ]
    )
    assert rc_run == 0
    capsys.readouterr()
    store = SqliteStore(db_path)
    rids = store.runs_of_session("sess-cli-run")
    assert len(rids) == 1
    rid = rids[0]

    # provr sweep with --node-cache, --surface, --session-id, --allow-loopback-mcp
    sweep_yaml = tmp_path / "sweep.yaml"
    sweep_yaml.write_text(
        yaml.safe_dump(
            {
                "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "tester"},
                "setups": [{"name": "s1", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
                "questions": [{"id": "q1", "prompt": "hi", "mock_response": "ok"}],
            }
        ),
        encoding="utf-8",
    )
    rc_sw = provr_main(
        [
            "--runs",
            str(runs_root),
            "--store",
            db_uri,
            "sweep",
            str(sweep_yaml),
            "--config",
            str(cfg_path),
            "--node-cache",
            str(nc_dir),
            "--profile-pin",
            prof_pin,
            "--surface",
            "cli",
            "--session-id",
            "sess-cli-sw",
            "--allow-loopback-mcp",
        ]
    )
    assert rc_sw == 0
    capsys.readouterr()
    assert len(store.runs_of_session("sess-cli-sw")) >= 1

    # provr sweep --isolated preflight catches external-facing violation before spawning
    rc_sw_iso_bad = provr_main(
        [
            "--runs",
            str(runs_root),
            "--store",
            db_uri,
            "sweep",
            str(sweep_yaml),
            "--config",
            str(cfg_path),
            "--profile-pin",
            prof_pin,
            "--surface",
            "cli",
            "--external-facing",
            "--isolated",
        ]
    )
    assert rc_sw_iso_bad != 0
    capsys.readouterr()

    # provr judge with all new governance/runtime/session/node-cache flags
    rc_j = provr_main(
        [
            "--runs",
            str(runs_root),
            "--store",
            db_uri,
            "judge",
            rid,
            "--config",
            str(cfg_path),
            "--node-cache",
            str(nc_dir),
            "--metric",
            "m1",
            "--rubric",
            "Check answer",
            "--model",
            "openai/gpt-4o-mini",
            "--mock-response",
            '{"score": 1.0, "rationale": "ok"}',
            "--mode",
            "lenient",
            "--profile-pin",
            prof_pin,
            "--surface",
            "cli",
            "--session-id",
            "sess-cli-j",
            "--allow-loopback-mcp",
        ]
    )
    assert rc_j == 0
    capsys.readouterr()
    assert len(store.runs_of_session("sess-cli-j")) == 1


def test_pr2_r1_regressions_and_edge_branches(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """Cover R1 MUST-FIX 7 (entries: profile dry-run), MUST-FIX 8 (runtime validation), and edge branches."""
    from provrun.runner import _normalize_runtime_name, preflight_isolated_run

    # MF-8: _normalize_runtime_name rejects invalid/blank values and conflicts with agent.settings['runtime']
    assert _normalize_runtime_name("docker") == "single_container"
    assert _normalize_runtime_name("subprocess") == "subprocess"
    for bad_rt in ("", "   ", "bogus-rt", 123):
        with pytest.raises(RunSettingError):
            _normalize_runtime_name(bad_rt)  # type: ignore[arg-type]

    cat, cfg_path = _make_catalog(tmp_path)
    _seed_default_experiment(cat, tmp_path)
    rf_conflict = RunFile(
        settings=RunSettings(org="acme", domain="risk", env="dev", actor="tester"),
        agent=AgentSpec(
            name="a",
            backend="litellm",
            model="openai/gpt-4o-mini",
            prompt="hi",
            settings={"runtime": "bwrap", "mock_response": "ok"},
        ),
    )
    with pytest.raises(RunSettingError, match="conflicts"):
        preflight_isolated_run(cat, rf_conflict, runtime="none")
    with pytest.raises(RunSettingError, match="conflicts"):
        run_file_sync(rf_conflict, catalog=cat, runs_root=tmp_path / "runs", runtime="none")

    # MF-7: provr run --dry-run enforces profile even when catalog has a custom Resolver without .specs
    from provrun.cli import _dry_run_preflight

    prof_dir_f = tmp_path / "entry_profile.yaml"
    prof_dir_f.write_text(
        yaml.safe_dump({"surfaces": {"allowed_surface_types": ["cli"], "external_facing_allowed": False}}),
        encoding="utf-8",
    )
    cat.put("profile://acme/risk/dev/custom-res/profile.yaml", prof_dir_f)
    cat.commit("profile://acme/risk/dev/custom-res", "init")

    class _NoSpecsResolver:
        def __init__(self, inner: Any) -> None:
            self._inner = inner

        def handles(self, scheme: str) -> bool:
            return self._inner.handles(scheme)

        def resolve(self, uri: Any) -> Any:
            return self._inner.resolve(uri)

    orig_resolver = cat.resolver
    cat.resolver = _NoSpecsResolver(orig_resolver)  # type: ignore[assignment]
    try:
        rf_custom_prof = RunFile(
            settings=RunSettings(
                org="acme",
                domain="risk",
                env="dev",
                actor="tester",
                profile_pin="profile://acme/risk/dev/custom-res",
            ),
            agent=AgentSpec(name="a", backend="litellm", model="openai/gpt-4o-mini", prompt="hi"),
        )
        pf_kw: dict[str, Any] = {
            "catalog": cat,
            "store": None,
            "store_uri": None,
            "mode": None,
            "bundle_scheme": None,
            "app": None,
            "project": None,
            "profile_pin": None,
        }
        with pytest.raises(ProveviError, match="surface"):
            _dry_run_preflight(rf_custom_prof, surface="web", **pf_kw)
        ok_dry = _dry_run_preflight(rf_custom_prof, surface="cli", **pf_kw)
        assert ok_dry["ok"] is True
    finally:
        cat.resolver = orig_resolver

    # models.py validation branches for mcp_servers & provcat_ro_prefixes
    for bad_payload, match in (
        ({"version": 1, "name": "a", "model": "m", "mcp_servers": ["not a uri"]}, "mcp_servers"),
        ({"version": 1, "name": "a", "model": "m", "mcp_servers": ["data://acme/r/dev/x"]}, "mcp://"),
        ({"version": 1, "name": "a", "model": "m", "provcat_ro_prefixes": ["not a uri"]}, "provcat_ro_prefixes"),
        ({"version": 1, "name": "a", "model": "m", "provcat_ro_prefixes": ["file:///etc"]}, "file://"),
        ({"version": 1, "name": "a", "model": "m", "provcat_ro_prefixes": ["s3://b/k?at=commit:1"]}, "selector"),
    ):
        with pytest.raises(RunSettingError, match=match):
            parse_agent_manifest(yaml.safe_dump(bad_payload).encode("utf-8"), uri="agent://acme/risk/dev/a")

    # sweep.py: invalid SweepSetup runtime raises RunFileError; lint_sweep_spec validates mcp_servers
    with pytest.raises(RunFileError, match="runtime"):
        SweepSpec.from_dict(
            {
                "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "tester"},
                "setups": [{"name": "s1", "backend": "workflow", "model": "workflow:ok", "runtime": "bogus"}],
                "questions": [{"id": "q1", "prompt": "hi"}],
            }
        )
    lint_bad_mcp = lint_sweep_spec(
        {
            "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "tester"},
            "setups": [
                {
                    "name": "s1",
                    "backend": "workflow",
                    "model": "workflow:ok",
                    "mcp_servers": ["mcp://acme/risk/dev/ok", "mcp://bad"],
                }
            ],
            "questions": [{"id": "q1", "prompt": "hi"}],
        },
        catalog=cat,
    )
    assert not lint_bad_mcp.ok

    # preflight_isolated_sweep resolves model:// when setup.backend is omitted (via agent:// manifest)
    mod_f = tmp_path / "model.yaml"
    mod_f.write_text(
        yaml.safe_dump(
            {
                "version": 1,
                "name": "mini",
                "backend": "litellm",
                "provider": "openai",
                "pinned_model_id": "gpt-4o-mini-2024-07-18",
            }
        ),
        encoding="utf-8",
    )
    cat.put("model://acme/risk/dev/mini/model.yaml", mod_f)
    ag_m = tmp_path / "ag_mini.yaml"
    ag_m.write_text(
        yaml.safe_dump({"version": 1, "name": "ag-mini", "model": "model://acme/risk/dev/mini"}),
        encoding="utf-8",
    )
    cat.put("agent://acme/risk/dev/ag-mini/agent.yaml", ag_m)
    sw_model_uri = SweepSpec.from_dict(
        {
            "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "tester"},
            "setups": [{"name": "s1", "agent": "agent://acme/risk/dev/ag-mini"}],
            "questions": [{"id": "q1", "prompt": "hi"}],
        }
    )
    pf_m = preflight_isolated_sweep(cat, sw_model_uri)
    assert pf_m.network_mode == "none"

    # DagRunExecutor validation branches for session_id and allow_http_loopback
    valid_spec = SweepSpec.from_dict(
        {
            "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "tester"},
            "setups": [{"name": "s1", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
            "questions": [{"id": "q1", "prompt": "hi", "mock_response": "ok"}],
        }
    )
    with pytest.raises(RunSettingError, match="session_id"):
        DagRunExecutor(valid_spec, catalog=cat, session_id="   ")
    with pytest.raises(RunSettingError, match="allow_http_loopback"):
        DagRunExecutor(valid_spec, catalog=cat, allow_http_loopback="yes")  # type: ignore[arg-type]

    # cli.py: --dry-run with --runtime sets eff_runtime; provr run --external-facing forwards flag
    run_y = tmp_path / "rt_run.yaml"
    run_y.write_text(
        yaml.safe_dump(
            {
                "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "tester"},
                "agent": {"name": "a", "backend": "litellm", "model": "openai/gpt-4o-mini", "prompt": "hi"},
            }
        ),
        encoding="utf-8",
    )
    assert provr_main(["run", str(run_y), "--config", str(cfg_path), "--runtime", "bwrap", "--dry-run"]) == 0
    capsys.readouterr()
    assert (
        provr_main(
            [
                "--runs",
                str(tmp_path / "ext_runs"),
                "run",
                str(run_y),
                "--config",
                str(cfg_path),
                "--external-facing",
                "--mock-response",
                "ok",
            ]
        )
        == 0
    )
    capsys.readouterr()

    # executors.py: JudgeExecutor._single_run_common_kwargs covers bundle_scheme, telemetry, app, project
    from provrun.executors import RubricJudge

    rj = RubricJudge(
        SqliteStore(tmp_path / "jkw.db"),
        run_ids=["run-20261215T000000Z-11111111"],
        metric_name="m",
        rubric="r",
        judge_spec=AgentSpec(name="j", backend="litellm", model="openai/gpt-4o-mini", prompt="p"),
        bundle_scheme="run",
        telemetry={"destinations": {}},
        app="app://acme/risk/dev/p/a",
        project="project://acme/risk/dev/p",
    )
    jkw = rj._single_run_common_kwargs()
    assert jkw["bundle_scheme"] == "run" and jkw["telemetry"] == {"destinations": {}}
    assert jkw["app"] == "app://acme/risk/dev/p/a" and jkw["project"] == "project://acme/risk/dev/p"

    # runner.py: AF_UNIX socket path byte-length guard
    import provrun.mcp_gateway as mg_mod

    rf_sock = RunFile(
        settings=RunSettings(org="acme", domain="risk", env="dev", actor="tester"),
        agent=AgentSpec(
            name="a",
            backend="litellm",
            model="openai/gpt-4o-mini",
            prompt="hi",
            provcat_ro_prefixes=["data://acme/risk/dev"],
        ),
    )
    orig_lim = mg_mod._MAX_UNIX_SOCKET_BYTES
    mg_mod._MAX_UNIX_SOCKET_BYTES = 5
    try:
        out_sock = run_file_sync(rf_sock, catalog=cat, runs_root=tmp_path / "sock_runs")
        assert out_sock.status == "failed" and "AF_UNIX" in str(out_sock.error)
    finally:
        mg_mod._MAX_UNIX_SOCKET_BYTES = orig_lim

    # R3 MF-1: offline --mock-response against model:// with unset credential_ref works across CLI modes,
    # and non-isolated vs --isolated selector parity holds when no profile/app is set.
    cred_model_f = tmp_path / "cred_model.yaml"
    cred_model_f.write_text(
        yaml.safe_dump(
            {
                "version": 1,
                "name": "cred-mini",
                "backend": "litellm",
                "provider": "openai",
                "pinned_model_id": "gpt-4o-mini-2024-07-18",
                "endpoint": {"credential_ref": "env:PROVRUN_TEST_UNSET_MOCK_KEY_XYZ"},
            }
        ),
        encoding="utf-8",
    )
    cat.put("model://acme/risk/dev/cred-mini/model.yaml", cred_model_f)
    cat.commit("model://acme/risk/dev/cred-mini", "init")
    sel_doc = tmp_path / "sel_doc.txt"
    sel_doc.write_text("selector payload", encoding="utf-8")
    cat.put("data://acme/risk/dev/sel_folder/sel_doc.txt", sel_doc)
    folder_pin = _pin_logical(cat, "data://acme/risk/dev/sel_folder")
    sel_pin = f"data://acme/risk/dev/sel_folder/sel_doc.txt?{folder_pin.partition('?')[2]}"

    mock_db_uri = f"sqlite:///{tmp_path / 'mock_parity.db'}"
    mock_runs = tmp_path / "mock_runs"
    mock_run_yaml = tmp_path / "mock_cred_run.yaml"
    mock_run_yaml.write_text(
        yaml.safe_dump(
            {
                "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "tester"},
                "agent": {
                    "name": "a",
                    "backend": "litellm",
                    "model": "model://acme/risk/dev/cred-mini",
                    "prompt": "hi",
                    "inputs": [sel_pin],
                },
            }
        ),
        encoding="utf-8",
    )
    for iso_flag in ([], ["--isolated"]):
        rc_m = provr_main(
            [
                "--runs",
                str(mock_runs),
                "--store",
                mock_db_uri,
                "run",
                str(mock_run_yaml),
                "--config",
                str(cfg_path),
                "--mock-response",
                "offline mock ok",
                *iso_flag,
            ]
        )
        assert rc_m == 0
        capsys.readouterr()

    mock_sweep_yaml = tmp_path / "mock_cred_sweep.yaml"
    mock_sweep_yaml.write_text(
        yaml.safe_dump(
            {
                "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "tester"},
                "setups": [
                    {"name": "s1", "backend": "litellm", "model": "model://acme/risk/dev/cred-mini"},
                ],
                "questions": [
                    {"id": "q1", "prompt": "hi", "inputs": [sel_pin], "mock_response": "sweep mock ok"},
                ],
            }
        ),
        encoding="utf-8",
    )
    for iso_flag in ([], ["--isolated"]):
        rc_msw = provr_main(
            [
                "--runs",
                str(mock_runs),
                "--store",
                mock_db_uri,
                "sweep",
                str(mock_sweep_yaml),
                "--config",
                str(cfg_path),
                "--no-skip-existing",
                *iso_flag,
            ]
        )
        assert rc_msw == 0
        capsys.readouterr()

    mock_store = SqliteStore(tmp_path / "mock_parity.db")
    target_rid = [r for r in mock_store.list_runs() if (mock_store.run(r) or {}).get("run_kind") == "agent"][0]
    rc_mj = provr_main(
        [
            "--runs",
            str(mock_runs),
            "--store",
            mock_db_uri,
            "judge",
            target_rid,
            "--config",
            str(cfg_path),
            "--metric",
            "mock_m",
            "--rubric",
            "check",
            "--model",
            "model://acme/risk/dev/cred-mini",
            "--mock-response",
            '{"score": 1.0, "rationale": "offline ok"}',
        ]
    )
    assert rc_mj == 0
    capsys.readouterr()

    # Post-redesign R5 regression: offline litellm mock cell succeeds even when secrets_manager
    # is active (e.g., mixed sweep with worker_secrets_manager / default_secrets_manager),
    # while preflight_isolated_sweep still leases credentials for live non-mock setups.
    sw_mixed_backend = SweepSpec.from_dict(
        {
            "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "tester"},
            "setups": [
                {"name": "s_litellm", "backend": "litellm", "model": "model://acme/risk/dev/cred-mini"},
                {"name": "s_pai", "backend": "pydantic-ai", "model": "model://acme/risk/dev/cred-mini"},
            ],
            "questions": [{"id": "q1", "prompt": "hi", "mock_response": "ok"}],
        }
    )
    pf_mixed = preflight_isolated_sweep(cat, sw_mixed_backend)
    assert "env:PROVRUN_TEST_UNSET_MOCK_KEY_XYZ" in pf_mixed.credential_refs

    sw_pure_mock = SweepSpec.from_dict(
        {
            "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "tester"},
            "setups": [{"name": "s_litellm", "backend": "litellm", "model": "model://acme/risk/dev/cred-mini"}],
            "questions": [{"id": "q1", "prompt": "hi", "mock_response": "ok"}],
        }
    )
    pf_pure_mock = preflight_isolated_sweep(cat, sw_pure_mock)
    assert pf_pure_mock.credential_refs == ()
    # Even with an active SecretsManager (as in a mixed sweep worker), the offline mock cell succeeds!
    res_mock_with_sm = run_sweep_sync(
        sw_pure_mock,
        catalog=cat,
        store=mock_store,
        runs_root=mock_runs,
        secrets_manager=LocalEnvSecretsManager(restrict_to_preleased=True),
        skip_existing=False,
    )
    assert res_mock_with_sm.completed == 1 and res_mock_with_sm.failed == 0

    # Post-redesign R1 MF-1: caller-supplied ResourceBroker(profile=pol) still enforces authorize_model
    # on offline mock_response runs (fail closed when secrets_manager is absent).
    from provevi.profiles import ProfilePolicy
    from provrun.access import ResourceBroker

    pol_only = ProfilePolicy()
    broker_with_prof = ResourceBroker(
        ["model://acme/risk/dev/cred-mini", "experiment://acme/risk/dev/default/default"],
        physical_schemes=cat.stores.keys(),
        profile=pol_only,
        secrets_manager=None,
    )
    rf_broker_prof = RunFile(
        settings=RunSettings(org="acme", domain="risk", env="dev", actor="tester"),
        agent=AgentSpec(
            name="a",
            backend="litellm",
            model="model://acme/risk/dev/cred-mini",
            prompt="hi",
            settings={"mock_response": "ok"},
        ),
    )
    out_bp = run_file_sync(rf_broker_prof, catalog=cat, runs_root=mock_runs, broker=broker_with_prof)
    assert out_bp.status == "failed"

    # Post-redesign R1 MF-2: provr judge with --backend pydantic-ai (or agentic --tools) + --mock-response
    # still attaches default_secrets_manager() for model:// runs.
    seen_j_sm: list[Any] = []

    async def _capture_judge(*args: Any, **kwargs: Any) -> list[dict[str, Any]]:
        seen_j_sm.append(kwargs.get("secrets_manager"))
        return []

    with patch("provrun.sweep.run_judge_pass", side_effect=_capture_judge):
        rc_j_pai = provr_main(
            [
                "--runs",
                str(mock_runs),
                "--store",
                mock_db_uri,
                "judge",
                target_rid,
                "--config",
                str(cfg_path),
                "--metric",
                "m_pai",
                "--rubric",
                "check",
                "--backend",
                "pydantic-ai",
                "--model",
                "model://acme/risk/dev/cred-mini",
                "--mock-response",
                "ignored-by-pydantic-ai",
            ]
        )
    assert rc_j_pai == 0
    assert seen_j_sm and seen_j_sm[0] is not None
    capsys.readouterr()

    # Post-redesign R3 MF-1: DagRunExecutor with TelemetryPolicy + active SecretsManager still lets
    # ungoverned offline mock cells succeed, and orchestrator_worker skips worker_secrets_manager()
    # for ungoverned offline mock single_run even when PROVRUN_LEASED_REFS is populated.
    from provrun.orchestrator_worker import run_worker_payload

    res_mock_with_pol = run_sweep_sync(
        sw_pure_mock,
        catalog=cat,
        store=mock_store,
        runs_root=mock_runs,
        policy=TelemetryPolicy.from_dict({"version": 1, "destinations": {}}, source="test"),
        secrets_manager=LocalEnvSecretsManager(restrict_to_preleased=True),
        skip_existing=False,
    )
    assert res_mock_with_pol.completed == 1 and res_mock_with_pol.failed == 0

    from provrun.orchestrator import ExecutionHandle, SqliteExecutionStore

    w_dir = tmp_path / "r3_worker_mock"
    w_dir.mkdir()
    w_db = w_dir / "execs.db"
    SqliteExecutionStore(w_db).upsert(
        ExecutionHandle(
            execution_id="exec-r3-mock-1",
            orchestrator_name="local_process",
            kind="single_run",
            status="queued",
            topology="local_process",
        )
    )
    w_ev = w_dir / "events.jsonl"
    w_payload = w_dir / "payload.json"
    w_result = w_dir / "result.json"
    w_payload.write_text(
        json.dumps(
            {
                "kind": "single_run",
                "execution_id": "exec-r3-mock-1",
                "executions_db": str(w_db),
                "event_log_path": str(w_ev),
                "result_path": str(w_result),
                "payload": {
                    "catalog_config": str(cfg_path),
                    "runs_root": str(mock_runs),
                    "evidence_store": mock_db_uri,
                    "run_file": {
                        "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "tester"},
                        "agent": {
                            "name": "a",
                            "backend": "litellm",
                            "model": "model://acme/risk/dev/cred-mini",
                            "prompt": "hi",
                            "settings": {"mock_response": "worker mock ok"},
                        },
                    },
                },
            }
        ),
        encoding="utf-8",
    )
    with patch.dict(os.environ, {"PROVRUN_LEASED_REFS": "env:OTHER_KEY"}):
        w_rc = run_worker_payload(w_payload)
    assert w_rc == 0
    assert json.loads(w_result.read_text(encoding="utf-8"))["status"] == "completed"

    # Post-redesign R3 MF-2: DagRunExecutor gap-fill (skip_existing=True) respects code_dirty and
    # code_tree_sha256: editing local code_dir invalidates reuse, and a clean sweep never reuses
    # a prior dirty code_dir run.
    dirty_pkg = tmp_path / "dirty_sweep_pkg"
    dirty_pkg.mkdir()
    (dirty_pkg / "code.yaml").write_text(
        yaml.safe_dump(
            {
                "api_version": "provrun.code/v1",
                "kind": "workflow",
                "name": "dirty-sweep-w",
                "source": {"repo": "code+pkg://acme/risk/dev/dirty-sweep-w", "commit": "a" * 40, "lockfile": ""},
                "runtime": {"local_uv": {"entrypoint": [sys.executable, "worker.py"], "sandbox": "none"}},
            }
        ),
        encoding="utf-8",
    )
    (dirty_pkg / "worker.py").write_text(
        "import os; from pathlib import Path\n"
        '(Path(os.environ["PROVRUN_OUTPUT_DIR"]) / "response.txt").write_text("v1", encoding="utf-8")\n',
        encoding="utf-8",
    )
    sw_dirty = SweepSpec.from_dict(
        {
            "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "tester"},
            "setups": [{"name": "s1", "backend": "workflow", "model": "workflow:local", "runtime": "none"}],
            "questions": [{"id": "q1", "prompt": "hi"}],
        }
    )
    dirty_db = SqliteStore(tmp_path / "dirty_gap.db")
    dirty_runs = tmp_path / "dirty_runs"
    r_d1 = run_sweep_sync(
        sw_dirty, catalog=cat, store=dirty_db, runs_root=dirty_runs, code_dir=dirty_pkg, skip_existing=True
    )
    assert r_d1.completed == 1 and r_d1.skipped == 0
    assert Path(r_d1.cells[0].output_path or "").read_text(encoding="utf-8").strip() == "v1"

    # Unchanged code_dir reuses the cached run.
    r_d1_reuse = run_sweep_sync(
        sw_dirty, catalog=cat, store=dirty_db, runs_root=dirty_runs, code_dir=dirty_pkg, skip_existing=True
    )
    assert r_d1_reuse.completed == 1 and r_d1_reuse.skipped == 1

    # Editing code_dir invalidates gap-fill and produces the new output "v2".
    (dirty_pkg / "worker.py").write_text(
        "import os; from pathlib import Path\n"
        '(Path(os.environ["PROVRUN_OUTPUT_DIR"]) / "response.txt").write_text("v2", encoding="utf-8")\n',
        encoding="utf-8",
    )
    r_d2 = run_sweep_sync(
        sw_dirty, catalog=cat, store=dirty_db, runs_root=dirty_runs, code_dir=dirty_pkg, skip_existing=True
    )
    assert r_d2.completed == 1 and r_d2.skipped == 0
    assert Path(r_d2.cells[0].output_path or "").read_text(encoding="utf-8").strip() == "v2"

    # Clean lookup (expected_code_dirty=False) never reuses a dirty code_dir run.
    from provrun.sweep import _find_existing_cell_run

    dirty_row = dirty_db.run(r_d2.cells[0].run_id or "")
    assert dirty_row is not None
    assert (
        _find_existing_cell_run(
            dirty_db,
            agent_id=str(dirty_row["agent_id"]),
            spec_hash=str(dirty_row["spec_sha256"]),
            experiment=f"experiment://{dirty_row['experiment_id']}",
            app=None,
            mode=str(dirty_row["mode"]),
            bundle_scheme=None,
            parent_run=None,
            prompt="hi",
            expected_inputs=(),
            expected_runtime="none",
            expected_code_dirty=False,
        )
        is None
    )
