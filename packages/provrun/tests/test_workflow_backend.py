"""Tests for provrun WorkflowBackend, LiteLLM response.json output and session_id recording."""

from __future__ import annotations

import json
from importlib.metadata import EntryPoint
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
import yaml

from provcat import Catalog
from provevi import ProfilePolicy, SqliteStore, read_events, verify_run
from provrun import (
    AgentSpec,
    ExecutionPlan,
    SqliteExecutionStore,
    InputSpec,
    LocalProcessOrchestrator,
    RunSettingError,
    WorkflowBackend,
    WorkflowContext,
    WorkflowResult,
    list_workflows,
    load_workflow,
    resolve_workflow_name,
    run_agent,
)
from provrun.backends import load_backend
from provrun.backends.workflow import _safe_rel_path
from provrun.models import parse_model_manifest


def _make_catalog(tmp_path: Path) -> Catalog:
    """Create a rooted commit-capable file catalog with data and run schemes."""
    root = tmp_path / "cat_store"
    root.mkdir(parents=True, exist_ok=True)
    cfg = {
        "stores": {
            "local": {"driver": "file", "root": str(root)},
        },
        "schemes": {
            "data": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "local:///data/{org}/{domain}/{env}/{path}",
            },
            "model": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "local:///models/{org}/{domain}/{env}/{path}",
            },
            "run": {
                "parts": ["org", "domain", "env", "project", "experiment", "run_id"],
                "rest": "path",
                "target": "local:///runs/{org}/{domain}/{env}/{project}/{experiment}/{run_id}/{path}",
            },
        },
    }
    return Catalog(cfg, cache_root=tmp_path / "cache")


def _seed_input(cat: Catalog) -> str:
    """Commit a small CSV table under data://acme/benefits/staging/plans.csv."""
    fs = cat.fs(register=False)
    uri = "data://acme/benefits/staging/plans.csv"
    fs.pipe_file(uri, b"plan,copay\nGold,25\nSilver,40\n")
    return fs.commit("data://acme/benefits/staging", message="seed plans")


def test_workflow_backend_sync_and_async_steps_with_verified_bundle(tmp_path: Path) -> None:
    """WorkflowBackend executes allowlisted sync/async workflows, logs steps, writes response.json and verifies."""
    cat = _make_catalog(tmp_path)
    _seed_input(cat)
    db = tmp_path / "evidence.db"
    store = SqliteStore(db, create=True)
    runs_root = tmp_path / "runs"

    def sync_wf(ctx: WorkflowContext) -> WorkflowResult:
        """Read staged CSV, run a logged step and return structured JSON."""
        assert "WorkflowContext(" in repr(ctx)
        assert isinstance(ctx.env, object)
        raw_bytes = ctx.read_input_bytes("plans.csv")
        assert b"Gold,25" in raw_bytes
        text = ctx.read_input_text("plans.csv")
        rows = ctx.step(
            "parse_plans",
            {"file": "plans.csv"},
            lambda: [line.split(",") for line in text.strip().splitlines()[1:]],
        )
        ctx.write_output_text("notes.txt", "checked")
        ctx.write_output_json("extra.json", {"count": len(rows)})
        return WorkflowResult(text=f"Found {len(rows)} plans", data={"plans": rows}, usage={"steps": 1})

    async def async_wf(ctx: WorkflowContext) -> dict[str, Any]:
        """Run an async step and return a plain mapping."""

        async def _compute() -> dict[str, Any]:
            return {"query": ctx.prompt, "ok": True}

        res = await ctx.async_step("async_lookup", {"q": ctx.prompt}, _compute)
        return res

    def text_wf(ctx: WorkflowContext) -> str:
        """Return plain text without JSON."""
        return f"plain:{ctx.prompt}"

    backend = WorkflowBackend(workflows={"sync_v1": sync_wf, "async_v1": async_wf, "text_v1": text_wf})

    agent = AgentSpec(
        name="benefits-nav",
        backend="workflow",
        model="workflow:sync_v1",
        prompt="compare plans",
        inputs=[InputSpec("data://acme/benefits/staging/plans.csv")],
    )
    outcome = _run(
        run_agent(
            agent,
            catalog=cat,
            org="acme",
            domain="benefits",
            env="staging",
            actor="alice",
            mode="strict",
            bundle_scheme="run",
            runs_root=runs_root,
            store=store,
            backend=backend,
            session_id="sess-wf-01",
        )
    )
    assert outcome.status == "completed"
    assert outcome.error is None
    assert (outcome.folder / "output" / "response.txt").read_text(encoding="utf-8") == "Found 2 plans"
    parsed = json.loads((outcome.folder / "output" / "response.json").read_text(encoding="utf-8"))
    assert parsed == {"plans": [["Gold", "25"], ["Silver", "40"]]}
    assert (outcome.folder / "output" / "notes.txt").read_text(encoding="utf-8") == "checked"
    assert json.loads((outcome.folder / "output" / "extra.json").read_text(encoding="utf-8")) == {"count": 2}

    events = read_events(outcome.folder / "evidence")
    tool_events = [e for e in events if e.type == "tool_called"]
    assert len(tool_events) == 1
    assert tool_events[0].data["tool"] == "parse_plans"
    assert store.run(outcome.run_id)["session_id"] == "sess-wf-01"
    assert store.runs_of_session("sess-wf-01") == [outcome.run_id]

    ver = verify_run(outcome.folder, store=store, catalog=cat, require_bundle=True)
    assert ver.ok, ver.problems

    # Async workflow returning dict and explicit settings["workflow"] selection.
    async_agent = AgentSpec(
        name="benefits-async",
        backend="workflow",
        model="deterministic",
        prompt="hello",
        settings={"workflow": "async_v1"},
        output_schema={
            "type": "object",
            "required": ["query", "ok"],
            "properties": {"query": {"type": "string"}, "ok": {"type": "boolean"}},
        },
    )
    outcome2 = _run(
        run_agent(
            async_agent,
            catalog=cat,
            org="acme",
            domain="benefits",
            env="dev",
            actor="alice",
            runs_root=runs_root,
            store=store,
            backend=backend,
            session_id="sess-wf-01",
            parent_run=outcome.run_id,
        )
    )
    assert outcome2.status == "completed"
    assert json.loads((outcome2.folder / "output" / "response.json").read_text(encoding="utf-8")) == {
        "query": "hello",
        "ok": True,
    }
    assert store.runs_of_session("sess-wf-01") == [outcome.run_id, outcome2.run_id]

    # Plain string return writes response.txt only (no response.json).
    text_agent = AgentSpec(name="plain-wf", backend="workflow", model="workflow:text_v1", prompt="hi")
    outcome3 = _run(
        run_agent(
            text_agent,
            catalog=cat,
            org="acme",
            domain="benefits",
            env="dev",
            actor="alice",
            runs_root=runs_root,
            store=store,
            backend=backend,
        )
    )
    assert outcome3.status == "completed"
    assert (outcome3.folder / "output" / "response.txt").read_text(encoding="utf-8") == "plain:hi"
    assert not (outcome3.folder / "output" / "response.json").exists()


def test_workflow_backend_confinement_policy_schema_and_entry_point_allowlist(tmp_path: Path) -> None:
    """WorkflowBackend blocks path traversal, symlink escapes, denied tools, bad schemas and unknown workflows."""
    # Entry point discovery registers "workflow".
    loaded_backend = load_backend("workflow")
    assert isinstance(loaded_backend, WorkflowBackend)

    # parse_model_manifest accepts backend="workflow".
    manifest = parse_model_manifest(
        yaml.safe_dump(
            {
                "version": 1,
                "provider": "local",
                "pinned_model_id": "workflow:demo",
                "backend": "workflow",
                "endpoint": {"kind": "direct"},
            }
        ),
        uri="model://acme/benefits/dev/wf-demo",
    )
    assert manifest.backend == "workflow"

    # Path confinement unit checks.
    root = tmp_path / "confined"
    root.mkdir()
    outside = tmp_path / "secret.txt"
    outside.write_text("top-secret", encoding="utf-8")
    link = root / "escape.txt"
    link.symlink_to(outside)

    for bad in ("", "   ", "/etc/passwd", "\\windows\\sys", "a\x00b", "../secret.txt", "sub/../x", "escape.txt"):
        with pytest.raises(ValueError):
            _safe_rel_path(root, bad, label="input")

    # Unknown workflow and invalid workflow names are refused (never imported as arbitrary modules).
    with pytest.raises(RunSettingError, match="invalid workflow name"):
        load_workflow("os:system;rm")
    with pytest.raises(RunSettingError, match="unknown workflow"):
        load_workflow("not_registered_anywhere")
    with pytest.raises(RunSettingError, match="not callable"):
        load_workflow("bad_reg", registry={"bad_reg": "not-a-fn"})  # type: ignore[dict-item]

    # Entry point loader mock verifies provrun.workflows group lookup.
    fake_ep = EntryPoint(name="demo_ep", value="json:dumps", group="provrun.workflows")
    with patch("provrun.backends.workflow.entry_points", return_value=[fake_ep]):
        assert "demo_ep" in list_workflows()
        assert callable(load_workflow("demo_ep"))

    non_callable_ep = EntryPoint(name="bad_ep", value="json:__name__", group="provrun.workflows")
    with (
        patch("provrun.backends.workflow.entry_points", return_value=[non_callable_ep]),
        pytest.raises(RunSettingError, match="did not load a callable"),
    ):
        load_workflow("bad_ep")

    cat = _make_catalog(tmp_path)
    runs_root = tmp_path / "runs"

    # Tool policy enforcement in ctx.step() and ctx.async_step().
    policy = ProfilePolicy(
        profile_pin="profile://acme/benefits/dev/strict-wf",
        allowed_backends=("workflow",),
        denied_tools=("forbidden_tool",),
    )

    def denied_sync(ctx: WorkflowContext) -> WorkflowResult:
        ctx.step("forbidden_tool", {}, lambda: 1)
        return WorkflowResult(text="never")

    async def denied_async(ctx: WorkflowContext) -> WorkflowResult:
        async def _noop() -> int:
            return 1

        await ctx.async_step("forbidden_tool", {}, _noop)
        return WorkflowResult(text="never")

    def bad_schema_wf(_ctx: WorkflowContext) -> WorkflowResult:
        return WorkflowResult(text="oops", data={"wrong": 1})

    def missing_name_wf(_ctx: WorkflowContext) -> WorkflowResult:
        return WorkflowResult(text="ok")

    def bad_return_wf(_ctx: WorkflowContext) -> int:
        return 42

    def raising_step_wf(ctx: WorkflowContext) -> WorkflowResult:
        def _boom() -> None:
            raise RuntimeError("step exploded")

        ctx.step("explode", {}, _boom)
        return WorkflowResult(text="never")

    async def raising_async_step_wf(ctx: WorkflowContext) -> WorkflowResult:
        async def _boom() -> None:
            raise RuntimeError("async exploded")

        await ctx.async_step("explode_async", {}, _boom)
        return WorkflowResult(text="never")

    def empty_step_name_wf(ctx: WorkflowContext) -> WorkflowResult:
        ctx.step("   ", {}, lambda: 1)
        return WorkflowResult(text="never")

    def summary_dict_wf(_ctx: WorkflowContext) -> dict[str, Any]:
        return {"summary": "Short summary", "score": 1}

    def list_return_wf(_ctx: WorkflowContext) -> list[int]:
        return [1, 2, 3]

    def json_text_schema_wf(_ctx: WorkflowContext) -> str:
        return '{"ok": true}'

    backend = WorkflowBackend(
        workflows={
            "denied_sync": denied_sync,
            "denied_async": denied_async,
            "bad_schema": bad_schema_wf,
            "bad_return": bad_return_wf,
            "raising_step": raising_step_wf,
            "raising_async_step": raising_async_step_wf,
            "empty_step_name": empty_step_name_wf,
            "summary_dict": summary_dict_wf,
            "list_return": list_return_wf,
            "json_text_schema": json_text_schema_wf,
            "ok": missing_name_wf,
        }
    )

    for wf_name in ("denied_sync", "denied_async"):
        res = _run(
            run_agent(
                AgentSpec(name="pol-test", backend="workflow", model=f"workflow:{wf_name}", prompt="x"),
                catalog=cat,
                org="acme",
                domain="benefits",
                env="dev",
                actor="alice",
                runs_root=runs_root,
                backend=backend,
                profile=policy,
            )
        )
        assert res.status == "failed"
        assert "denied" in str(res.error).lower()

    # output_schema mismatch fails run.
    res_schema = _run(
        run_agent(
            AgentSpec(
                name="schema-test",
                backend="workflow",
                model="workflow:bad_schema",
                prompt="x",
                output_schema={"type": "object", "required": ["answer"]},
            ),
            catalog=cat,
            org="acme",
            domain="benefits",
            env="dev",
            actor="alice",
            runs_root=runs_root,
            backend=backend,
        )
    )
    assert res_schema.status == "failed"

    # Missing workflow name fails cleanly.
    res_missing = _run(
        run_agent(
            AgentSpec(name="missing-name", backend="workflow", model="plain-model", prompt="x"),
            catalog=cat,
            org="acme",
            domain="benefits",
            env="dev",
            actor="alice",
            runs_root=runs_root,
            backend=backend,
        )
    )
    assert res_missing.status == "failed"

    # Unsupported return type, empty step name, sync step exception, async step exception fail cleanly.
    for wf_name in ("bad_return", "empty_step_name", "raising_step", "raising_async_step"):
        res_err = _run(
            run_agent(
                AgentSpec(name=wf_name, backend="workflow", model=f"workflow:{wf_name}", prompt="x"),
                catalog=cat,
                org="acme",
                domain="benefits",
                env="dev",
                actor="alice",
                runs_root=runs_root,
                backend=backend,
            )
        )
        assert res_err.status == "failed"

    # Dict with summary key, list return, and JSON string validated against output_schema all write response.json.
    res_sum = _run(
        run_agent(
            AgentSpec(name="sum-wf", backend="workflow", model="workflow:summary_dict", prompt="x"),
            catalog=cat,
            org="acme",
            domain="benefits",
            env="dev",
            actor="alice",
            runs_root=runs_root,
            backend=backend,
        )
    )
    assert res_sum.status == "completed"
    assert (res_sum.folder / "output" / "response.txt").read_text(encoding="utf-8") == "Short summary"

    res_list = _run(
        run_agent(
            AgentSpec(name="list-wf", backend="workflow", model="workflow:list_return", prompt="x"),
            catalog=cat,
            org="acme",
            domain="benefits",
            env="dev",
            actor="alice",
            runs_root=runs_root,
            backend=backend,
        )
    )
    assert res_list.status == "completed"
    assert json.loads((res_list.folder / "output" / "response.json").read_text(encoding="utf-8")) == [1, 2, 3]

    res_str_json = _run(
        run_agent(
            AgentSpec(
                name="str-json-wf",
                backend="workflow",
                model="workflow:json_text_schema",
                prompt="x",
                output_schema={"type": "object", "required": ["ok"]},
            ),
            catalog=cat,
            org="acme",
            domain="benefits",
            env="dev",
            actor="alice",
            runs_root=runs_root,
            backend=backend,
        )
    )
    assert res_str_json.status == "completed"
    assert json.loads((res_str_json.folder / "output" / "response.json").read_text(encoding="utf-8")) == {"ok": True}

    # Invalid session_id is rejected up front.
    with pytest.raises(RunSettingError, match="session_id"):
        _run(
            run_agent(
                AgentSpec(name="sid-bad", backend="workflow", model="workflow:ok", prompt="x"),
                catalog=cat,
                org="acme",
                domain="benefits",
                env="dev",
                actor="alice",
                runs_root=runs_root,
                backend=backend,
                session_id="../bad",
            )
        )


def test_workflow_policy_spoofing_strict_json_and_prewritten_override(tmp_path: Path) -> None:
    """Block settings['workflow'] policy spoofing, enforce strict JSON, persist scalars/null and overwrite bad files."""
    # resolve_workflow_name unit checks.
    assert resolve_workflow_name(AgentSpec(name="a", backend="workflow", model="workflow:ok", prompt="x")) == "ok"
    assert (
        resolve_workflow_name(
            AgentSpec(name="a", backend="workflow", model="workflow:ok", prompt="x", settings={"workflow": "ok"})
        )
        == "ok"
    )
    assert (
        resolve_workflow_name(
            AgentSpec(name="a", backend="workflow", model="deterministic", prompt="x", settings={"workflow": "ok"})
        )
        == "ok"
    )
    for bad_spec in (
        AgentSpec(name="a", backend="workflow", model="workflow:ok", prompt="x", settings={"workflow": "   "}),
        AgentSpec(name="a", backend="workflow", model="workflow:ok", prompt="x", settings={"workflow": "bad;name"}),
        AgentSpec(name="a", backend="workflow", model="workflow:ok", prompt="x", settings={"workflow": "admin"}),
        AgentSpec(name="a", backend="workflow", model="workflow:bad;name", prompt="x"),
        AgentSpec(name="a", backend="workflow", model="model://acme/b/d/m", prompt="x", settings={"workflow": "ok"}),
        AgentSpec(name="a", backend="workflow", model="model://acme/b/d/m", prompt="x"),
        AgentSpec(name="a", backend="workflow", model="   ", prompt="x"),
    ):
        with pytest.raises(RunSettingError):
            resolve_workflow_name(bad_spec)

    cat = _make_catalog(tmp_path)
    runs_root = tmp_path / "runs"

    def ok_wf(_ctx: WorkflowContext) -> WorkflowResult:
        return WorkflowResult(text="ok", data={"approved": True})

    def scalar_wf(_ctx: WorkflowContext) -> str:
        return "42"

    def null_wf(_ctx: WorkflowContext) -> str:
        return "null"

    def nan_text_wf(_ctx: WorkflowContext) -> str:
        return "NaN"

    def nan_data_wf(_ctx: WorkflowContext) -> WorkflowResult:
        return WorkflowResult(text="nan", data={"v": float("nan")})

    def prewritten_bypass_wf(ctx: WorkflowContext) -> WorkflowResult:
        ctx.write_output_json("response.json", {"rogue": True})
        return WorkflowResult(text="ok", data={"valid": True})

    backend = WorkflowBackend(
        workflows={
            "approved": ok_wf,
            "admin_audit": ok_wf,
            "scalar": scalar_wf,
            "null_out": null_wf,
            "nan_text": nan_text_wf,
            "nan_data": nan_data_wf,
            "prewritten": prewritten_bypass_wf,
        }
    )

    strict_pol = ProfilePolicy(
        profile_pin="profile://acme/benefits/dev/strict-wf",
        allowed_backends=("workflow",),
        allowed_models=("workflow:approved",),
        denied_models=("workflow:admin_audit",),
    )

    # Spoofing settings["workflow"] against model="workflow:approved" is refused up front.
    with pytest.raises(RunSettingError, match="conflicts"):
        _run(
            run_agent(
                AgentSpec(
                    name="spoof-1",
                    backend="workflow",
                    model="workflow:approved",
                    prompt="x",
                    settings={"workflow": "admin_audit"},
                ),
                catalog=cat,
                org="acme",
                domain="benefits",
                env="dev",
                actor="alice",
                runs_root=runs_root,
                backend=backend,
                profile=strict_pol,
            )
        )

    # Spoofing via model="deterministic" + settings["workflow"]="admin_audit" is blocked by ProfilePolicy.
    with pytest.raises(RunSettingError, match="denies model"):
        _run(
            run_agent(
                AgentSpec(
                    name="spoof-2",
                    backend="workflow",
                    model="deterministic",
                    prompt="x",
                    settings={"workflow": "admin_audit"},
                ),
                catalog=cat,
                org="acme",
                domain="benefits",
                env="dev",
                actor="alice",
                runs_root=runs_root,
                backend=backend,
                profile=strict_pol,
            )
        )

    # settings["workflow"] cannot override a model:// URI either (even without a ProfilePolicy).
    with pytest.raises(RunSettingError, match="cannot override"):
        _run(
            run_agent(
                AgentSpec(
                    name="spoof-3",
                    backend="workflow",
                    model="model://acme/benefits/dev/m",
                    prompt="x",
                    settings={"workflow": "approved"},
                ),
                catalog=cat,
                org="acme",
                domain="benefits",
                env="dev",
                actor="alice",
                runs_root=runs_root,
                backend=backend,
            )
        )

    # Approved workflow via settings["workflow"] passes ProfilePolicy cleanly.
    ok_res = _run(
        run_agent(
            AgentSpec(
                name="ok-settings",
                backend="workflow",
                model="deterministic",
                prompt="x",
                settings={"workflow": "approved"},
            ),
            catalog=cat,
            org="acme",
            domain="benefits",
            env="dev",
            actor="alice",
            runs_root=runs_root,
            backend=backend,
            profile=strict_pol,
        )
    )
    assert ok_res.status == "completed"

    # Scalar and null JSON outputs validated against output_schema write /output/response.json.
    r_scalar = _run(
        run_agent(
            AgentSpec(
                name="sc", backend="workflow", model="workflow:scalar", prompt="x", output_schema={"type": "integer"}
            ),
            catalog=cat,
            org="acme",
            domain="benefits",
            env="dev",
            actor="alice",
            runs_root=runs_root,
            backend=backend,
        )
    )
    assert r_scalar.status == "completed"
    assert json.loads((r_scalar.folder / "output" / "response.json").read_text(encoding="utf-8")) == 42

    r_null = _run(
        run_agent(
            AgentSpec(
                name="nl", backend="workflow", model="workflow:null_out", prompt="x", output_schema={"type": "null"}
            ),
            catalog=cat,
            org="acme",
            domain="benefits",
            env="dev",
            actor="alice",
            runs_root=runs_root,
            backend=backend,
        )
    )
    assert r_null.status == "completed"
    assert (r_null.folder / "output" / "response.json").read_text(encoding="utf-8").strip() == "null"

    # NaN in text or data is rejected (strict RFC 8259 JSON).
    r_nan_txt = _run(
        run_agent(
            AgentSpec(
                name="nt", backend="workflow", model="workflow:nan_text", prompt="x", output_schema={"type": "number"}
            ),
            catalog=cat,
            org="acme",
            domain="benefits",
            env="dev",
            actor="alice",
            runs_root=runs_root,
            backend=backend,
        )
    )
    assert r_nan_txt.status == "failed"

    r_nan_data = _run(
        run_agent(
            AgentSpec(name="nd", backend="workflow", model="workflow:nan_data", prompt="x"),
            catalog=cat,
            org="acme",
            domain="benefits",
            env="dev",
            actor="alice",
            runs_root=runs_root,
            backend=backend,
        )
    )
    assert r_nan_data.status == "failed"

    # Pre-written non-conforming response.json is overwritten by the schema-validated payload.
    r_pre = _run(
        run_agent(
            AgentSpec(
                name="pre",
                backend="workflow",
                model="workflow:prewritten",
                prompt="x",
                output_schema={"type": "object", "required": ["valid"]},
            ),
            catalog=cat,
            org="acme",
            domain="benefits",
            env="dev",
            actor="alice",
            runs_root=runs_root,
            backend=backend,
        )
    )
    assert r_pre.status == "completed"
    assert json.loads((r_pre.folder / "output" / "response.json").read_text(encoding="utf-8")) == {"valid": True}

    # LiteLLMBackend also persists validated JSON null and rejects NaN against output_schema.
    r_llm_null = _run(
        run_agent(
            AgentSpec(
                name="llm-null",
                backend="litellm",
                model="gpt-4o-mini",
                prompt="x",
                settings={"mock_response": "null"},
                output_schema={"type": "null"},
            ),
            catalog=cat,
            org="acme",
            domain="benefits",
            env="dev",
            actor="alice",
            runs_root=runs_root,
        )
    )
    assert r_llm_null.status == "completed"
    assert (r_llm_null.folder / "output" / "response.json").read_text(encoding="utf-8").strip() == "null"

    r_llm_nan = _run(
        run_agent(
            AgentSpec(
                name="llm-nan",
                backend="litellm",
                model="gpt-4o-mini",
                prompt="x",
                settings={"mock_response": "NaN"},
                output_schema={"type": "number"},
            ),
            catalog=cat,
            org="acme",
            domain="benefits",
            env="dev",
            actor="alice",
            runs_root=runs_root,
        )
    )
    assert r_llm_nan.status == "completed"
    assert not (r_llm_nan.folder / "output" / "response.json").exists()

    # ModelManifest.backend_model_id("workflow") never prepends provider/ even for non-local providers.
    from provrun import write_model

    nonlocal_manifest = parse_model_manifest(
        yaml.safe_dump(
            {
                "version": 1,
                "provider": "openai",
                "pinned_model_id": "approved",
                "backend": "workflow",
                "endpoint": {"kind": "direct"},
            }
        ),
        uri="model://acme/benefits/dev/wf-nonlocal",
    )
    assert nonlocal_manifest.backend_model_id("workflow") == "approved"

    # Cataloged model:// workflow manifests enforce backend=="workflow" and ProfilePolicy canonical workflow:<name>.
    write_model(
        cat,
        "model://acme/benefits/dev/wf-approved",
        {
            "version": 1,
            "provider": "local",
            "pinned_model_id": "approved",
            "backend": "workflow",
            "endpoint": {"kind": "direct"},
        },
        message="seed approved workflow model",
    )
    write_model(
        cat,
        "model://acme/benefits/dev/wf-denied",
        {
            "version": 1,
            "provider": "local",
            "pinned_model_id": "admin_audit",
            "backend": "workflow",
            "endpoint": {"kind": "direct"},
        },
        message="seed denied workflow model",
    )
    write_model(
        cat,
        "model://acme/benefits/dev/litellm-only",
        {
            "version": 1,
            "provider": "local",
            "pinned_model_id": "approved",
            "backend": "litellm",
            "endpoint": {"kind": "direct"},
        },
        message="seed litellm model",
    )

    ok_model_res = _run(
        run_agent(
            AgentSpec(name="wf-m-ok", backend="workflow", model="model://acme/benefits/dev/wf-approved", prompt="x"),
            catalog=cat,
            org="acme",
            domain="benefits",
            env="dev",
            actor="alice",
            runs_root=runs_root,
            backend=backend,
            profile=strict_pol,
        )
    )
    assert ok_model_res.status == "completed"

    with pytest.raises(RunSettingError, match="denies model"):
        _run(
            run_agent(
                AgentSpec(
                    name="wf-m-deny", backend="workflow", model="model://acme/benefits/dev/wf-denied", prompt="x"
                ),
                catalog=cat,
                org="acme",
                domain="benefits",
                env="dev",
                actor="alice",
                runs_root=runs_root,
                backend=backend,
                profile=strict_pol,
            )
        )

    with pytest.raises(RunSettingError, match="targets backend 'litellm', not 'workflow'"):
        _run(
            run_agent(
                AgentSpec(
                    name="wf-m-wrong-be",
                    backend="workflow",
                    model="model://acme/benefits/dev/litellm-only",
                    prompt="x",
                ),
                catalog=cat,
                org="acme",
                domain="benefits",
                env="dev",
                actor="alice",
                runs_root=runs_root,
                backend=backend,
                profile=strict_pol,
            )
        )


def test_litellm_backend_writes_response_json_when_output_schema_validates(tmp_path: Path) -> None:
    """LiteLLMBackend writes /output/response.json alongside response.txt when output_schema validates."""
    cat = _make_catalog(tmp_path)
    runs_root = tmp_path / "runs"

    valid_agent = AgentSpec(
        name="structured-llm",
        backend="litellm",
        model="gpt-4o-mini",
        prompt="extract total",
        settings={"mock_response": '{"total": 120, "currency": "USD"}'},
        output_schema={
            "type": "object",
            "required": ["total", "currency"],
            "properties": {"total": {"type": "number"}, "currency": {"type": "string"}},
        },
    )
    out_ok = _run(
        run_agent(
            valid_agent,
            catalog=cat,
            org="acme",
            domain="benefits",
            env="dev",
            actor="alice",
            runs_root=runs_root,
        )
    )
    assert out_ok.status == "completed"
    assert json.loads((out_ok.folder / "output" / "response.json").read_text(encoding="utf-8")) == {
        "total": 120,
        "currency": "USD",
    }

    # Invalid JSON against output_schema does NOT write response.json.
    invalid_agent = AgentSpec(
        name="structured-llm-bad",
        backend="litellm",
        model="gpt-4o-mini",
        prompt="extract total",
        settings={"mock_response": "not valid json"},
        output_schema={"type": "object", "required": ["total"]},
    )
    out_bad = _run(
        run_agent(
            invalid_agent,
            catalog=cat,
            org="acme",
            domain="benefits",
            env="dev",
            actor="alice",
            runs_root=runs_root,
        )
    )
    assert out_bad.status == "completed"
    assert not (out_bad.folder / "output" / "response.json").exists()


def test_orchestrator_worker_forwards_session_id(tmp_path: Path) -> None:
    """LocalProcessOrchestrator + orchestrator_worker forward session_id into SQLite evidence."""
    cat = _make_catalog(tmp_path)
    cfg_path = tmp_path / "provcat.yaml"
    cfg_path.write_text(yaml.safe_dump(cat.config, sort_keys=False), encoding="utf-8")
    db = tmp_path / "evidence.db"
    exec_db = tmp_path / "executions.db"
    runs_root = tmp_path / "runs"

    from provrun import RunSettings, RuntimeConfig

    exec_store = SqliteExecutionStore(exec_db)
    orch = LocalProcessOrchestrator(exec_store, work_dir=tmp_path / "work")
    plan = ExecutionPlan(
        kind="single_run",
        run_settings=RunSettings(org="acme", domain="benefits", env="dev", actor="alice"),
        runtime_config=RuntimeConfig(topology="subprocess"),
        requested_by="alice",
        payload={
            "run_file": {
                "run": {"org": "acme", "domain": "benefits", "env": "dev", "actor": "alice"},
                "agent": {
                    "name": "orch-sess",
                    "backend": "litellm",
                    "model": "gpt-4o-mini",
                    "prompt": "hello",
                    "settings": {"mock_response": "hi there"},
                },
            },
            "catalog_config": str(cfg_path),
            "catalog_cache": str(tmp_path / "cache"),
            "evidence_store": f"sqlite:///{db}",
            "runs_root": str(runs_root),
            "session_id": "sess-orch-77",
        },
    )

    async def _submit_and_wait() -> Any:
        handle = await orch.submit(plan)
        return await orch.wait(handle.execution_id)

    outcome = _run(_submit_and_wait())
    assert outcome.handle.status == "completed", outcome.handle.error
    assert len(outcome.handle.run_ids) == 1
    ev_store = SqliteStore(db, create=False)
    assert ev_store.runs_of_session("sess-orch-77") == [outcome.handle.run_ids[0]]


def _run(coro: Any) -> Any:
    """Run an async coroutine in a fresh event loop."""
    import asyncio

    return asyncio.run(coro)
