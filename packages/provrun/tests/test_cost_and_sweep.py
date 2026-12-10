"""Tests for provrun offline cost accounting, output_schema, cartesian DAG sweeps and judge passes."""

from __future__ import annotations

import asyncio
import json
import sys
import types
from pathlib import Path
from types import SimpleNamespace

import pytest
from moto.server import ThreadedMotoServer

from provcat import Catalog
from provevi import ProveviError, SqliteStore, verify_run
from provrun import (
    AgentSpec,
    RunFileError,
    RunSettingError,
    SweepQuestion,
    SweepSetup,
    SweepSpec,
    estimate_call_cost,
    extract_usage_details,
    lookup_model_prices,
    run_agent,
    run_judge_pass,
    run_sweep_sync,
    topological_questions,
)
from provrun.backends.litellm import LiteLLMBackend
from provrun.cli import main as provr_main
from provrun.sweep import (
    _find_existing_cell_run,
    _parse_judge_score,
    _resolve_run_folder,
    _run_cost_usd,
    _safe_response_path,
)


def test_offline_cost_and_usage_extraction(monkeypatch: pytest.MonkeyPatch) -> None:
    # Extract LiteLLM-style nested usage
    litellm_usage = SimpleNamespace(
        prompt_tokens=1000,
        completion_tokens=200,
        prompt_tokens_details=SimpleNamespace(cached_tokens=400),
        completion_tokens_details=SimpleNamespace(reasoning_tokens=50),
    )
    assert extract_usage_details(litellm_usage) == {
        "input_tokens": 1000,
        "output_tokens": 200,
        "cached_tokens": 400,
        "reasoning_tokens": 50,
    }

    # Extract PydanticAI-style usage mapping/object (including output_reasoning_tokens)
    pai_usage = {
        "input_tokens": 500,
        "output_tokens": 100,
        "cache_read_tokens": 200,
        "output_reasoning_tokens": 45,
    }
    assert extract_usage_details(pai_usage) == {
        "input_tokens": 500,
        "output_tokens": 100,
        "cached_tokens": 200,
        "reasoning_tokens": 45,
    }
    assert extract_usage_details(None) == {
        "input_tokens": 0,
        "output_tokens": 0,
        "cached_tokens": 0,
        "reasoning_tokens": 0,
    }
    assert extract_usage_details({"prompt_tokens": True, "completion_tokens": -5}) == {
        "input_tokens": 0,
        "output_tokens": 0,
        "cached_tokens": 0,
        "reasoning_tokens": 0,
    }

    # Bundled price lookup with provider prefixes & custom override
    assert lookup_model_prices("") is None
    assert lookup_model_prices("unknown/nonexistent-model-xyz") is None
    bundled = lookup_model_prices("openai/gpt-4o-mini")
    assert bundled is not None and bundled["input"] == 0.15
    custom = lookup_model_prices("custom/m1", custom_prices={"m1": {"input": 1.0, "output": 2.0, "cached_input": 0.5}})
    assert custom == {"input": 1.0, "output": 2.0, "cached_input": 0.5}
    # Invalid custom_prices (bool, NaN, negative) are rejected cleanly
    assert lookup_model_prices("bad-custom", custom_prices={"bad-custom": {"input": True, "output": 1.0}}) is None
    assert lookup_model_prices("bad-nan", custom_prices={"bad-nan": {"input": float("nan"), "output": 1.0}}) is None
    assert lookup_model_prices("bad-neg", custom_prices={"bad-neg": {"input": -1.0, "output": 1.0}}) is None

    # Loaded litellm.model_cost is consulted only when litellm is already in sys.modules
    fake_litellm = types.ModuleType("litellm")
    fake_litellm.model_cost = {
        "my-special-model": {
            "input_cost_per_token": 0.000002,
            "output_cost_per_token": 0.000008,
            "cache_read_input_token_cost": 0.0000005,
        },
        "bad-entry": {"input_cost_per_token": True, "output_cost_per_token": 1.0},
        "missing-fields": {"input_cost_per_token": 0.001},
    }
    monkeypatch.setitem(sys.modules, "litellm", fake_litellm)
    lm_prices = lookup_model_prices("provider/my-special-model")
    assert lm_prices == {"input": 2.0, "output": 8.0, "cached_input": 0.5}
    assert lookup_model_prices("bad-entry") is None
    assert lookup_model_prices("missing-fields") is None
    monkeypatch.undo()

    # Offline cost estimation & cache savings (reasoning_tokens are NOT double-billed!)
    c = estimate_call_cost("openai/gpt-4o-mini", input_tokens=1_000_000, output_tokens=500_000, cached_tokens=400_000)
    # uncached 600k @ 0.15 + cached 400k @ 0.075 + output 500k @ 0.60 = 0.09 + 0.03 + 0.30 = 0.42
    assert c["cost_usd"] == pytest.approx(0.42)
    assert c["saved_cache_cost_usd"] == pytest.approx(0.03)
    # Reasoning tokens are a subset of output_tokens: 400k normal + 600k reasoning on o3-mini (@4.40) = $4.40, NOT $7.04
    c_reas = estimate_call_cost("o3-mini", input_tokens=0, output_tokens=1_000_000, reasoning_tokens=600_000)
    assert c_reas["cost_usd"] == pytest.approx(4.40)
    assert estimate_call_cost("unknown-model", input_tokens=100, output_tokens=100) == {}


def test_agent_spec_output_schema_and_litellm_cost_recording(tmp_path: Path) -> None:
    # AgentSpec omits output_schema from to_dict when None to preserve spec_sha256 compatibility.
    base = AgentSpec(name="a", backend="litellm", model="openai/gpt-4o-mini", prompt="hi")
    assert "output_schema" not in base.to_dict()
    with pytest.raises(TypeError, match="output_schema"):
        AgentSpec(name="a", backend="litellm", model="openai/gpt-4o-mini", prompt="hi", output_schema="bad")  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="output_schema"):
        AgentSpec.from_dict({"name": "a", "backend": "litellm", "model": "m", "prompt": "p", "output_schema": 123})

    schema = {"type": "object", "properties": {"answer": {"type": "string"}}, "required": ["answer"]}
    seen_kwargs: list[dict] = []

    async def _fake_acompletion(**kwargs):
        seen_kwargs.append(kwargs)
        # 1st call: valid JSON matching schema; 2nd call: valid JSON violating required field; 3rd call: invalid JSON
        content = '{"answer": "42"}' if len(seen_kwargs) == 1 else ("{}" if len(seen_kwargs) == 2 else "not-json")
        return SimpleNamespace(
            choices=[SimpleNamespace(message=SimpleNamespace(content=content), finish_reason="stop")],
            usage=SimpleNamespace(
                prompt_tokens=1000,
                completion_tokens=200,
                prompt_tokens_details=SimpleNamespace(cached_tokens=250),
                completion_tokens_details=SimpleNamespace(reasoning_tokens=40),
            ),
        )

    store = SqliteStore(tmp_path / "ev.db")
    spec = AgentSpec.from_dict(
        {
            "name": "structured-agent",
            "backend": "litellm",
            "model": "openai/gpt-4o-mini",
            "prompt": "Return JSON.",
            "output_schema": schema,
        }
    )
    assert spec.to_dict()["output_schema"] == schema

    out_ok = asyncio.run(
        run_agent(
            spec,
            catalog=Catalog({}),
            runs_root=tmp_path / "runs",
            org="acme",
            domain="demo",
            env="dev",
            actor="alice@example.com",
            store=store,
            backend=LiteLLMBackend(completion=_fake_acompletion),
        )
    )
    assert out_ok.status == "completed"
    assert seen_kwargs[0]["response_format"]["type"] == "json_schema"
    ev_ok = next(
        json.loads(line)["data"]
        for line in store.read_run(out_ok.run_id).lines()
        if json.loads(line)["type"] == "model_called"
    )
    assert ev_ok["output_schema_valid"] is True
    assert ev_ok["cached_tokens"] == 250 and ev_ok["reasoning_tokens"] == 40
    assert ev_ok["cost_usd"] > 0 and ev_ok["saved_cache_cost_usd"] > 0

    out_bad = asyncio.run(
        run_agent(
            spec,
            catalog=Catalog({}),
            runs_root=tmp_path / "runs",
            org="acme",
            domain="demo",
            env="dev",
            actor="alice@example.com",
            store=store,
            backend=LiteLLMBackend(completion=_fake_acompletion),
        )
    )
    ev_bad = next(
        json.loads(line)["data"]
        for line in store.read_run(out_bad.run_id).lines()
        if json.loads(line)["type"] == "model_called"
    )
    # Valid JSON "{}" still fails JSON Schema validation because required "answer" is missing!
    assert ev_bad["output_schema_valid"] is False

    out_notjson = asyncio.run(
        run_agent(
            spec,
            catalog=Catalog({}),
            runs_root=tmp_path / "runs",
            org="acme",
            domain="demo",
            env="dev",
            actor="alice@example.com",
            store=store,
            backend=LiteLLMBackend(completion=_fake_acompletion),
        )
    )
    ev_notjson = next(
        json.loads(line)["data"]
        for line in store.read_run(out_notjson.run_id).lines()
        if json.loads(line)["type"] == "model_called"
    )
    assert ev_notjson["output_schema_valid"] is False


def test_pydantic_ai_cost_recording(tmp_path: Path) -> None:
    from pydantic_ai.models.function import FunctionModel
    from pydantic_ai.messages import ModelResponse, TextPart
    from pydantic_ai.usage import RequestUsage
    from provrun.backends.pydantic_ai import PydanticAIBackend

    def _fn(_messages, _info):
        return ModelResponse(
            parts=[TextPart("pydantic answer")],
            usage=RequestUsage(
                input_tokens=800, output_tokens=150, cache_read_tokens=200, details={"reasoning_tokens": 30}
            ),
            model_name="gpt-4o-mini",
        )

    store = SqliteStore(tmp_path / "ev.db")
    spec = AgentSpec(name="pai-agent", backend="pydantic-ai", model="openai:gpt-4o-mini", prompt="Say hi.")
    out = asyncio.run(
        run_agent(
            spec,
            catalog=Catalog({}),
            runs_root=tmp_path / "runs",
            org="acme",
            domain="demo",
            env="dev",
            actor="alice@example.com",
            store=store,
            backend=PydanticAIBackend(model=FunctionModel(_fn, model_name="gpt-4o-mini")),
        )
    )
    assert out.status == "completed"
    ev = next(
        json.loads(line)["data"]
        for line in store.read_run(out.run_id).lines()
        if json.loads(line)["type"] == "model_called"
    )
    assert ev["cached_tokens"] == 200 and ev["reasoning_tokens"] == 30 and ev["cost_usd"] > 0


def test_sweep_spec_validation_and_topological_sort(tmp_path: Path) -> None:
    q1 = SweepQuestion(id="q1", prompt="First")
    q2 = SweepQuestion(id="q2", prompt="Second", depends_on=("q1",))
    assert [q.id for q in topological_questions([q2, q1])] == ["q1", "q2"]

    with pytest.raises(RunFileError, match="id"):
        SweepQuestion(id="bad id!", prompt="x")
    with pytest.raises(RunFileError, match="non-empty prompt"):
        SweepQuestion(id="q1", prompt="   ")
    with pytest.raises(RunFileError, match="output_schema"):
        SweepQuestion(id="q1", prompt="p", output_schema="bad")  # type: ignore[arg-type]
    with pytest.raises(RunFileError, match="setup name"):
        SweepSetup(name="bad name!", backend="litellm", model="m")
    with pytest.raises(RunFileError, match="credential"):
        SweepSetup(name="s1", backend="litellm", model="m", settings={"api_key": "secret"})

    with pytest.raises(RunFileError, match="duplicated"):
        topological_questions([q1, q1])
    with pytest.raises(RunFileError, match="itself"):
        topological_questions([SweepQuestion(id="a", prompt="p", depends_on=("a",))])
    with pytest.raises(RunFileError, match="unknown question"):
        topological_questions([SweepQuestion(id="a", prompt="p", depends_on=("missing",))])
    with pytest.raises(RunFileError, match="cycle"):
        topological_questions(
            [
                SweepQuestion(id="a", prompt="p", depends_on=("b",)),
                SweepQuestion(id="b", prompt="p", depends_on=("a",)),
            ]
        )

    # SweepSpec.from_dict error cases
    with pytest.raises(RunFileError, match="mapping"):
        SweepSpec.from_dict([])
    with pytest.raises(RunFileError, match="unknown sections"):
        SweepSpec.from_dict({"bogus": 1})
    with pytest.raises(RunFileError, match="run must be a mapping"):
        SweepSpec.from_dict({"run": "bad"})
    with pytest.raises(RunFileError, match="models must be a list"):
        SweepSpec.from_dict({"run": {"org": "a", "domain": "d", "env": "dev", "actor": "u"}, "models": "bad"})
    base_run = {"org": "a", "domain": "d", "env": "dev", "actor": "u"}
    with pytest.raises(RunFileError, match="non-empty list"):
        SweepSpec.from_dict({"run": base_run, "setups": [], "questions": []})
    with pytest.raises(RunFileError, match="mapping"):
        SweepSpec.from_dict({"run": base_run, "setups": ["bad"], "questions": []})
    with pytest.raises(RunFileError, match="unknown keys"):
        SweepSpec.from_dict({"run": base_run, "setups": [{"name": "s", "backend": "litellm", "model": "m", "x": 1}]})
    with pytest.raises(RunFileError, match="string name"):
        SweepSpec.from_dict({"run": base_run, "setups": [{"backend": "litellm", "model": "m"}]})
    with pytest.raises(RunFileError, match="string backend"):
        SweepSpec.from_dict({"run": base_run, "setups": [{"name": "s", "model": "m"}]})
    with pytest.raises(RunFileError, match="both model and models"):
        SweepSpec.from_dict(
            {"run": base_run, "setups": [{"name": "s", "backend": "litellm", "model": "m", "models": ["m"]}]}
        )
    with pytest.raises(RunFileError, match="non-empty list of strings"):
        SweepSpec.from_dict({"run": base_run, "setups": [{"name": "s", "backend": "litellm", "models": []}]})
    with pytest.raises(RunFileError, match="non-empty string"):
        SweepSpec.from_dict({"run": base_run, "setups": [{"name": "s", "backend": "litellm", "model": ""}]})
    with pytest.raises(RunFileError, match="must specify model"):
        SweepSpec.from_dict({"run": base_run, "setups": [{"name": "s", "backend": "litellm"}]})
    with pytest.raises(RunFileError, match="tools must be a list"):
        SweepSpec.from_dict(
            {"run": base_run, "setups": [{"name": "s", "backend": "litellm", "model": "m", "tools": "x"}]}
        )
    with pytest.raises(RunFileError, match="settings and limits"):
        SweepSpec.from_dict(
            {"run": base_run, "setups": [{"name": "s", "backend": "litellm", "model": "m", "settings": []}]}
        )
    with pytest.raises(RunFileError, match="stream must be"):
        SweepSpec.from_dict(
            {"run": base_run, "setups": [{"name": "s", "backend": "litellm", "model": "m", "stream": "yes"}]}
        )
    with pytest.raises(RunFileError, match="duplicate expanded"):
        SweepSpec.from_dict(
            {
                "run": base_run,
                "setups": [
                    {"name": "s", "backend": "litellm", "model": "m"},
                    {"name": "s", "backend": "litellm", "model": "m"},
                ],
            }
        )
    valid_setup = [{"name": "s", "backend": "litellm", "model": "m"}]
    with pytest.raises(RunFileError, match="questions must be"):
        SweepSpec.from_dict({"run": base_run, "setups": valid_setup, "questions": []})
    with pytest.raises(RunFileError, match="mapping"):
        SweepSpec.from_dict({"run": base_run, "setups": valid_setup, "questions": ["bad"]})
    with pytest.raises(RunFileError, match="unknown keys"):
        SweepSpec.from_dict(
            {"run": base_run, "setups": valid_setup, "questions": [{"id": "q1", "prompt": "p", "bad": 1}]}
        )
    with pytest.raises(RunFileError, match="inputs must be a list"):
        SweepSpec.from_dict(
            {"run": base_run, "setups": valid_setup, "questions": [{"id": "q1", "prompt": "p", "inputs": "x"}]}
        )
    with pytest.raises(RunFileError, match="inputs"):
        SweepSpec.from_dict(
            {"run": base_run, "setups": valid_setup, "questions": [{"id": "q1", "prompt": "p", "inputs": [123]}]}
        )
    with pytest.raises(RunFileError, match="depends_on"):
        SweepSpec.from_dict(
            {"run": base_run, "setups": valid_setup, "questions": [{"id": "q1", "prompt": "p", "depends_on": "q0"}]}
        )
    valid_q = [{"id": "q1", "prompt": "p"}]
    with pytest.raises(RunFileError, match="experiment://"):
        SweepSpec.from_dict({"run": base_run, "setups": valid_setup, "questions": valid_q, "experiment": "bad"})
    with pytest.raises(RunFileError, match="app://"):
        SweepSpec.from_dict({"run": base_run, "setups": valid_setup, "questions": valid_q, "app": "bad"})
    with pytest.raises(RunFileError, match="telemetry"):
        SweepSpec.from_dict({"run": base_run, "setups": valid_setup, "questions": valid_q, "telemetry": "bad"})
    with pytest.raises(RunFileError, match="skip_existing"):
        SweepSpec.from_dict({"run": base_run, "setups": valid_setup, "questions": valid_q, "skip_existing": "yes"})

    # SweepSpec.load missing & invalid YAML
    with pytest.raises(RunFileError, match="cannot read"):
        SweepSpec.load(tmp_path / "missing.yaml")
    bad_yaml = tmp_path / "bad.yaml"
    bad_yaml.write_text("a: 1\na: 2\n", encoding="utf-8")
    with pytest.raises(RunFileError, match="invalid YAML"):
        SweepSpec.load(bad_yaml)

    # Top-level models cartesian expansion with valid 5-segment experiment and 5-segment app URIs
    expanded = SweepSpec.from_dict(
        {
            "run": base_run,
            "experiment": "experiment://a/d/dev/my-proj/qa",
            "app": "app://a/d/dev/my-proj/my-app",
            "models": ["openai/gpt-4o-mini", "anthropic/claude-sonnet-4"],
            "setups": [{"name": "base", "backend": "litellm"}],
            "questions": valid_q,
        }
    )
    assert [s.name for s in expanded.setups] == ["base-openai-gpt-4o-mini", "base-anthropic-claude-sonnet-4"]
    assert expanded.experiment == "experiment://a/d/dev/my-proj/qa" and expanded.app == "app://a/d/dev/my-proj/my-app"


def test_sweep_dag_gap_fill_judge_and_cli_end_to_end(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys) -> None:
    server = ThreadedMotoServer(ip_address="127.0.0.1", port=0)
    server.start()
    try:
        import boto3

        host, port = server.get_host_and_port()
        endpoint = f"http://{host}:{port}"
        monkeypatch.setenv("AWS_ACCESS_KEY_ID", "demo")
        monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "demo")
        monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
        s3 = boto3.client(
            "s3", endpoint_url=endpoint, aws_access_key_id="demo", aws_secret_access_key="demo", region_name="us-east-1"
        )
        s3.create_bucket(Bucket="acme-sweep-runs")
        s3.put_bucket_versioning(Bucket="acme-sweep-runs", VersioningConfiguration={"Status": "Enabled"})

        cfg_doc = {
            "stores": {"s3-demo": {"driver": "s3", "endpoint_url": endpoint}},
            "schemes": {
                "run": {
                    "parts": ["org", "domain", "env"],
                    "rest": "path",
                    "target": "s3-demo://acme-sweep-runs/main/{domain}/{env}/{path}",
                }
            },
        }
        cfg_file = tmp_path / "provcat.yaml"
        import yaml

        cfg_file.write_text(yaml.safe_dump(cfg_doc), encoding="utf-8")
        cat = Catalog(cfg_doc, cache_root=tmp_path / "cache")
        store = SqliteStore(tmp_path / "evidence.db")
        runs_root = tmp_path / "runs"

        # 1. Cartesian sweep with depends_on DAG staged via committed S3 bundle URI!
        sweep_doc = {
            "run": {
                "org": "acme",
                "domain": "eval",
                "env": "dev",
                "actor": "alice@example.com",
                "bundle_scheme": "run",
                "store": f"sqlite:///{tmp_path / 'evidence.db'}",
            },
            "setups": [
                {
                    "name": "qa",
                    "backend": "litellm",
                    "models": ["openai/gpt-4o-mini", "anthropic/claude-3-5-haiku"],
                    "instructions": "Answer concisely.",
                }
            ],
            "questions": [
                {"id": "q1", "prompt": "Extract Q4 revenue.", "mock_response": "Q4 revenue was $45M."},
                {
                    "id": "q2",
                    "prompt": "Verify the extracted figure.",
                    "depends_on": ["q1"],
                    "mock_response": "Verified: $45M matches the prior extraction.",
                },
            ],
        }
        spec = SweepSpec.from_dict(sweep_doc)
        seen_cells: list[str] = []
        res1 = run_sweep_sync(
            spec,
            catalog=cat,
            runs_root=runs_root,
            store=store,
            on_cell=lambda c: seen_cells.append(f"{c.setup}:{c.question}:{c.skipped}"),
        )
        assert res1.completed == 4 and res1.executed == 4 and res1.skipped == 0 and res1.failed == 0
        assert res1.dag_run_id is not None and len(seen_cells) == 4 and res1.total_cost_usd >= 0.0
        dag_row = store.run(res1.dag_run_id)
        assert dag_row is not None and dag_row["run_kind"] == "dag"
        assert verify_run(runs_root / res1.dag_run_id, catalog=cat, store=store, require_bundle=True).ok is True
        q2_cell = next(c for c in res1.cells if c.question == "q2")
        q1_cell = next(c for c in res1.cells if c.question == "q1" and c.setup == q2_cell.setup)
        assert q2_cell.parent_run == res1.dag_run_id and q2_cell.depends_on_runs == (q1_cell.run_id,)
        assert q2_cell.pinned_bundle is not None
        assert set(store.child_runs(res1.dag_run_id)) == {c.run_id for c in res1.cells}
        # Verify q2 staged q1's pinned bundle response.txt and verifies cleanly!
        q2_inputs = store.inputs(q2_cell.run_id)
        assert any("output/response.txt" in inp["uri"] for inp in q2_inputs)
        assert verify_run(runs_root / q2_cell.run_id, catalog=cat, store=store, require_bundle=True).ok is True

        # 2. Re-running the same sweep reuses all 4 completed cells via idempotent gap-fill!
        gap_events: list[str] = []
        res2 = run_sweep_sync(
            spec,
            catalog=cat,
            runs_root=runs_root,
            store=store,
            on_cell=lambda c: gap_events.append(c.question),
        )
        assert res2.completed == 4 and res2.executed == 0 and res2.skipped == 4 and len(gap_events) == 4
        assert [c.run_id for c in res2.cells] == [c.run_id for c in res1.cells]

        # Helper edge cases for gap-fill, runs_root confinement, default catalog/store & cost extraction
        assert _run_cost_usd(None, q1_cell.run_id) is None
        q1_spec_hash = store.run(q1_cell.run_id)["spec_sha256"]
        q1_agent = f"acme/eval/dev/{q1_cell.setup}"
        # Every mismatch dimension prevents false-positive gap-fill reuse:
        assert (
            _find_existing_cell_run(
                store,
                agent_id=q1_agent,
                spec_hash=q1_spec_hash,
                experiment="experiment://acme/eval/dev/other",
                app=None,
                mode="lenient",
                bundle_scheme="run",
                parent_run=None,
                prompt="Extract Q4 revenue.",
                expected_inputs=(),
            )
            is None
        )
        assert (
            _find_existing_cell_run(
                store,
                agent_id=q1_agent,
                spec_hash=q1_spec_hash,
                experiment=None,
                app="app://acme/eval/dev/other",
                mode="lenient",
                bundle_scheme="run",
                parent_run=None,
                prompt="Extract Q4 revenue.",
                expected_inputs=(),
            )
            is None
        )
        assert (
            _find_existing_cell_run(
                store,
                agent_id=q1_agent,
                spec_hash=q1_spec_hash,
                experiment=None,
                app=None,
                mode="strict",
                bundle_scheme="run",
                parent_run=None,
                prompt="Extract Q4 revenue.",
                expected_inputs=(),
            )
            is None
        )
        assert (
            _find_existing_cell_run(
                store,
                agent_id=q1_agent,
                spec_hash=q1_spec_hash,
                experiment=None,
                app=None,
                mode="lenient",
                bundle_scheme="run",
                parent_run="run-other",
                prompt="Extract Q4 revenue.",
                expected_inputs=(),
            )
            is None
        )
        assert (
            _find_existing_cell_run(
                store,
                agent_id=q1_agent,
                spec_hash=q1_spec_hash,
                experiment=None,
                app=None,
                mode="lenient",
                bundle_scheme="alt",
                parent_run=None,
                prompt="Extract Q4 revenue.",
                expected_inputs=(),
            )
            is None
        )
        assert (
            _find_existing_cell_run(
                store,
                agent_id=q1_agent,
                spec_hash=q1_spec_hash,
                experiment=None,
                app=None,
                mode="lenient",
                bundle_scheme="run",
                parent_run=None,
                prompt="Extract Q4 revenue.",
                expected_inputs=(("data://acme/other", "/input/other"),),
            )
            is None
        )
        # _resolve_run_folder rejects tampered folder outside runs_root when confine_to_root=True
        other_root = tmp_path / "other-runs"
        other_root.mkdir()
        assert _resolve_run_folder(store, q1_cell.run_id, other_root, confine_to_root=True) is None
        assert _resolve_run_folder(store, q1_cell.run_id, other_root, confine_to_root=False) is not None
        assert _resolve_run_folder(store, "run-missing", other_root, confine_to_root=False) is None

        # run_sweep works with catalog=None and store=None (opening spec.settings.store automatically!)
        auto_spec = SweepSpec.from_dict(
            {
                "run": {
                    "org": "acme",
                    "domain": "eval",
                    "env": "dev",
                    "actor": "alice@example.com",
                    "store": f"sqlite:///{tmp_path / 'auto.db'}",
                },
                "setups": [{"name": "auto-s", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
                "questions": [{"id": "aq1", "prompt": "Auto", "mock_response": "auto ok"}],
            }
        )
        res_auto1 = run_sweep_sync(auto_spec, runs_root=runs_root)
        res_auto2 = run_sweep_sync(auto_spec, runs_root=runs_root)
        assert res_auto1.executed == 1 and res_auto2.skipped == 1

        # Strict mode gap-fill checks manifest completeness; pinned experiment mismatch & app fallback work cleanly.
        strict_spec = SweepSpec.from_dict(
            {
                "run": {"org": "acme", "domain": "eval", "env": "dev", "actor": "alice@example.com"},
                "setups": [{"name": "strict-s", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
                "questions": [{"id": "sq1", "prompt": "Strict", "mock_response": "strict ok"}],
            }
        )
        res_st1 = run_sweep_sync(strict_spec, catalog=Catalog({}), runs_root=runs_root, store=store, mode="strict")
        res_st2 = run_sweep_sync(strict_spec, catalog=Catalog({}), runs_root=runs_root, store=store, mode="strict")
        assert res_st1.executed == 1 and res_st2.skipped == 1
        st_rid = res_st1.cells[0].run_id
        assert st_rid is not None
        st_spec_hash = store.run(st_rid)["spec_sha256"]
        orig_st_read = store.read_run

        class _ManifestRec:
            def __init__(self, raw):
                self._raw = raw

            def manifest_bytes(self):
                return self._raw

            def lines(self):
                return orig_st_read(st_rid).lines()

        # Incomplete manifest rejected in strict mode; unsealed / corrupt / non-dict manifests rejected in every mode.
        with monkeypatch.context() as mp:
            mp.setattr(store, "read_run", lambda _rid: _ManifestRec(b'{"complete": false}'))
            assert (
                _find_existing_cell_run(
                    store,
                    agent_id="acme/eval/dev/strict-s",
                    spec_hash=st_spec_hash,
                    experiment=None,
                    app=None,
                    mode="strict",
                    bundle_scheme=None,
                    parent_run=None,
                    prompt="Strict",
                    expected_inputs=(),
                )
                is None
            )
        orig_q1_read = store.read_run
        for bad_raw in (None, b"{bad", b"[]"):
            with monkeypatch.context() as mp:
                mp.setattr(
                    store,
                    "read_run",
                    lambda _rid, _raw=bad_raw: type(
                        "_BadRec",
                        (),
                        {
                            "manifest_bytes": staticmethod(lambda _r=_raw: _r),
                            "lines": staticmethod(lambda: orig_q1_read(q1_cell.run_id).lines()),
                        },
                    )(),
                )
                assert (
                    _find_existing_cell_run(
                        store,
                        agent_id=q1_agent,
                        spec_hash=q1_spec_hash,
                        experiment=None,
                        app=None,
                        mode="lenient",
                        bundle_scheme="run",
                        parent_run=None,
                        prompt="Extract Q4 revenue.",
                        expected_inputs=(),
                    )
                    is None
                )

        # Pinned experiment mismatch rejects reuse even when experiment_id matches
        orig_store_run = store.run
        with monkeypatch.context() as mp:
            mp.setattr(
                store,
                "run",
                lambda rid: {
                    **(orig_store_run(rid) or {}),
                    "experiment_id": "acme/eval/dev/qa",
                    "experiment_pin": "experiment://acme/eval/dev/qa?at=commit:1111111",
                },
            )
            assert (
                _find_existing_cell_run(
                    store,
                    agent_id="acme/eval/dev/strict-s",
                    spec_hash=st_spec_hash,
                    experiment="experiment://acme/eval/dev/qa?at=commit:2222222",
                    app=None,
                    mode="strict",
                    bundle_scheme=None,
                    parent_run=None,
                    prompt="Strict",
                    expected_inputs=(),
                )
                is None
            )

        # Unregistered 5-segment app in run_sweep falls back on default_experiment lookup, then raises RunSettingError.
        app_spec = SweepSpec.from_dict(
            {
                "run": {"org": "acme", "domain": "eval", "env": "dev", "actor": "alice@example.com"},
                "app": "app://acme/eval/dev/missing-proj/missing-app",
                "setups": [{"name": "app-s", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
                "questions": [{"id": "ap1", "prompt": "App", "mock_response": "app ok"}],
                "skip_existing": False,
            }
        )
        with pytest.raises(RunSettingError, match="missing-proj|missing-app"):
            run_sweep_sync(app_spec, catalog=Catalog({}), runs_root=runs_root, store=store)

        orig_read_run = store.read_run

        class _CorruptRec:
            def manifest_bytes(self):
                return b'{"complete": true}'

            def lines(self):
                return ["{bad-json", *orig_read_run(q1_cell.run_id).lines()]

        with monkeypatch.context() as mp:
            mp.setattr(store, "read_run", lambda _rid: _CorruptRec())
            assert _run_cost_usd(store, q1_cell.run_id) is not None
            assert (
                _find_existing_cell_run(
                    store,
                    agent_id=q1_agent,
                    spec_hash=q1_spec_hash,
                    experiment=None,
                    app=None,
                    mode="lenient",
                    bundle_scheme="run",
                    parent_run=None,
                    prompt="Extract Q4 revenue.",
                    expected_inputs=(),
                )
                is not None
            )

        # 3. Local dev file fallback for depends_on without bundle_scheme, plus non-dev skipped_dependency & failure.
        local_spec = SweepSpec.from_dict(
            {
                "run": {"org": "acme", "domain": "eval", "env": "dev", "actor": "alice@example.com"},
                "setups": [{"name": "local", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
                "questions": [
                    {"id": "step1", "prompt": "Step 1", "mock_response": "step1 output"},
                    {"id": "step2", "prompt": "Step 2", "depends_on": ["step1"], "mock_response": "step2 output"},
                ],
                "skip_existing": False,
            }
        )
        res_local = run_sweep_sync(local_spec, catalog=Catalog({}), runs_root=runs_root, store=store)
        assert res_local.completed == 2 and res_local.executed == 2

        # Upstream missing bundle outside dev -> skipped_dependency
        prod_spec = SweepSpec.from_dict(
            {
                "run": {"org": "acme", "domain": "eval", "env": "prod", "actor": "alice@example.com"},
                "setups": [{"name": "prod-s", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
                "questions": [
                    {"id": "p1", "prompt": "P1", "mock_response": "p1 out"},
                    {"id": "p2", "prompt": "P2", "depends_on": ["p1"], "mock_response": "p2 out"},
                ],
                "skip_existing": False,
            }
        )
        res_prod = run_sweep_sync(prod_spec, catalog=Catalog({}), runs_root=runs_root, store=store, mode="lenient")
        assert res_prod.completed == 1 and res_prod.skipped_dependency == 1

        # Upstream run fails -> downstream skipped_dependency
        fail_spec = SweepSpec.from_dict(
            {
                "run": {"org": "acme", "domain": "eval", "env": "dev", "actor": "alice@example.com"},
                "setups": [
                    {"name": "fail-s", "backend": "litellm", "model": "openai/gpt-4o-mini", "tools": ["grep_file"]}
                ],
                "questions": [
                    {"id": "f1", "prompt": "F1"},
                    {"id": "f2", "prompt": "F2", "depends_on": ["f1"]},
                ],
                "skip_existing": False,
            }
        )
        fail_events: list[str] = []
        res_fail = run_sweep_sync(
            fail_spec,
            catalog=Catalog({}),
            runs_root=runs_root,
            store=store,
            on_cell=lambda c: fail_events.append(c.status),
        )
        assert res_fail.failed == 1 and res_fail.skipped_dependency == 1 and "skipped_dependency" in fail_events
        # Gap-fill ignores failed runs cleanly
        failed_rid = res_fail.cells[0].run_id
        assert failed_rid is not None
        assert (
            _find_existing_cell_run(
                store,
                agent_id="acme/eval/dev/fail-s",
                spec_hash=store.run(failed_rid)["spec_sha256"],
                experiment=None,
                app=None,
                mode="lenient",
                bundle_scheme=None,
                parent_run=None,
                prompt="F1",
                expected_inputs=(),
            )
            is None
        )
        # Gap-fill refuses unbundled completed run when bundle_scheme is set
        local_rid = res_local.cells[0].run_id
        assert local_rid is not None
        assert (
            _find_existing_cell_run(
                store,
                agent_id="acme/eval/dev/local",
                spec_hash=store.run(local_rid)["spec_sha256"],
                experiment=None,
                app=None,
                mode="lenient",
                bundle_scheme="run",
                parent_run=None,
                prompt="Step 1",
                expected_inputs=(),
            )
            is None
        )
        # Judge pass refuses a run with no readable output/response.txt
        with pytest.raises(ProveviError, match="no readable output/response.txt"):
            asyncio.run(run_judge_pass(store, run_ids=[failed_rid], metric_name="m", evaluator=lambda t, r: (1, None)))

        # 4. run_judge_pass: deterministic code evaluator AND LLM judge run!
        target_ids = [c.run_id for c in res1.cells if c.run_id is not None]
        code_asmts = asyncio.run(
            run_judge_pass(
                store,
                run_ids=target_ids[:2],
                metric_name="has_45m",
                rubric="Must mention $45M",
                evaluator=lambda txt, _row: ("$45M" in txt, "contains figure"),
            )
        )
        assert len(code_asmts) == 2 and all(a["source"] == "code" and a["value"] is True for a in code_asmts)

        llm_judge = AgentSpec(
            name="rubric-judge",
            backend="litellm",
            model="openai/gpt-4o-mini",
            prompt="Grade the candidate answer.",
            settings={"mock_response": '{"score": 0.95, "rationale": "accurate and concise"}'},
        )
        judge_asmts = asyncio.run(
            run_judge_pass(
                store,
                run_ids=[target_ids[0]],
                metric_name="quality",
                rubric="Score 0 to 1",
                judge_spec=llm_judge,
                catalog=cat,
                runs_root=runs_root,
            )
        )
        assert len(judge_asmts) == 1 and judge_asmts[0]["source"] == "judge" and judge_asmts[0]["value"] == 0.95
        assert "judge_run_id" in judge_asmts[0]["metadata"]

        # Judge helper & error branches
        assert _parse_judge_score('{"score": 1, "rationale": "ok"}') == (1, "ok")
        assert _parse_judge_score("42") == (42, None)
        assert _parse_judge_score("plain text") == ("plain text", None)
        assert _safe_response_path(None) is None
        bad_dir = tmp_path / "no-out"
        bad_dir.mkdir()
        assert _safe_response_path(bad_dir) is None
        (bad_dir / "output").mkdir()
        assert _safe_response_path(bad_dir) is None

        with pytest.raises(ProveviError, match="exactly one"):
            asyncio.run(run_judge_pass(store, run_ids=target_ids[:1], metric_name="m"))
        with pytest.raises(ProveviError, match="metric_name"):
            asyncio.run(run_judge_pass(store, run_ids=target_ids[:1], metric_name="", evaluator=lambda t, r: (1, None)))
        with pytest.raises(ProveviError, match="no run"):
            asyncio.run(
                run_judge_pass(store, run_ids=["run-missing"], metric_name="m", evaluator=lambda t, r: (1, None))
            )

        bad_judge = AgentSpec(
            name="bad-judge",
            backend="litellm",
            model="openai/gpt-4o-mini",
            prompt="Grade.",
            tools=["grep_file"],
        )
        with pytest.raises(ProveviError, match="failed"):
            asyncio.run(
                run_judge_pass(
                    store,
                    run_ids=[target_ids[0]],
                    metric_name="q",
                    judge_spec=bad_judge,
                    catalog=cat,
                    runs_root=runs_root,
                )
            )

        # 5. provr sweep CLI subcommand (reuses gap-fill + --no-skip-existing + exit 1 on failure)
        sweep_file = tmp_path / "sweep.yaml"
        sweep_file.write_text(yaml.safe_dump(sweep_doc), encoding="utf-8")
        capsys.readouterr()
        rc = provr_main(
            [
                "--runs",
                str(runs_root),
                "--store",
                f"sqlite:///{tmp_path / 'evidence.db'}",
                "sweep",
                str(sweep_file),
                "--config",
                str(cfg_file),
            ]
        )
        assert rc == 0
        parsed_cli = json.loads(capsys.readouterr().out)
        assert parsed_cli["skipped"] == 4 and parsed_cli["completed"] == 4

        rc_noskip = provr_main(
            [
                "--runs",
                str(runs_root),
                "sweep",
                str(sweep_file),
                "--config",
                str(cfg_file),
                "--no-skip-existing",
            ]
        )
        assert rc_noskip == 0
        parsed_noskip = json.loads(capsys.readouterr().out)
        assert parsed_noskip["executed"] == 4 and parsed_noskip["skipped"] == 0

        # 6. provr judge CLI subcommand (--contains, --regex, --model, --experiment, error paths) + on_assessment
        from provrun import run_judge_pass_sync

        seen_asmts: list[str] = []
        sync_res = run_judge_pass_sync(
            store,
            run_ids=[target_ids[0]],
            metric_name="sync_check",
            evaluator=lambda txt, _r: (1.0 if "45M" in txt else 0.0, "sync ok"),
            runs_root=runs_root,
            on_assessment=lambda a: seen_asmts.append(a["id"]),
        )
        assert len(sync_res) == 1 and seen_asmts == [sync_res[0]["id"]]

        db_uri = f"sqlite:///{tmp_path / 'evidence.db'}"
        capsys.readouterr()
        assert (
            provr_main(
                [
                    "--runs",
                    str(runs_root),
                    "--store",
                    db_uri,
                    "judge",
                    target_ids[0],
                    "--metric",
                    "cli_contains",
                    "--contains",
                    "45M",
                    "--rubric",
                    "Must cite 45M",
                ]
            )
            == 0
        )
        j_out = json.loads(capsys.readouterr().out)
        assert j_out["count"] == 1 and j_out["assessments"][0]["value"] == 1.0

        assert (
            provr_main(
                [
                    "--runs",
                    str(runs_root),
                    "--store",
                    db_uri,
                    "judge",
                    target_ids[0],
                    "--metric",
                    "cli_regex",
                    "--regex",
                    r"\$45M",
                ]
            )
            == 0
        )
        r_out = json.loads(capsys.readouterr().out)
        assert r_out["count"] == 1 and r_out["assessments"][0]["value"] == 1.0

        assert (
            provr_main(
                [
                    "--runs",
                    str(runs_root),
                    "--store",
                    db_uri,
                    "judge",
                    target_ids[0],
                    "--metric",
                    "cli_llm",
                    "--model",
                    "openai/gpt-4o-mini",
                    "--mock-response",
                    '{"score": 0.95, "rationale": "solid"}',
                    "--config",
                    str(cfg_file),
                ]
            )
            == 0
        )
        l_out = json.loads(capsys.readouterr().out)
        assert l_out["count"] == 1 and l_out["assessments"][0]["source"] == "judge"

        # --experiment lookup + error branches (missing --store, file store, bad regex, no targets)
        assert (
            provr_main(
                [
                    "--runs",
                    str(runs_root),
                    "--store",
                    db_uri,
                    "judge",
                    "--experiment",
                    "experiment://acme/eval/dev/missing",
                    "--metric",
                    "m",
                    "--contains",
                    "x",
                ]
            )
            == 1
        )
        assert provr_main(["--runs", str(runs_root), "judge", target_ids[0], "--metric", "m", "--contains", "x"]) == 1
        assert (
            provr_main(
                [
                    "--runs",
                    str(runs_root),
                    "--store",
                    "file",
                    "judge",
                    target_ids[0],
                    "--metric",
                    "m",
                    "--contains",
                    "x",
                ]
            )
            == 1
        )
        assert (
            provr_main(
                [
                    "--runs",
                    str(runs_root),
                    "--store",
                    db_uri,
                    "judge",
                    target_ids[0],
                    "--metric",
                    "m",
                    "--regex",
                    "[invalid",
                ]
            )
            == 1
        )
        # --experiment with real runs resolves completed runs cleanly
        exp_store = SqliteStore(tmp_path / "exp_judge.db")
        exp_spec = SweepSpec.from_dict(
            {
                "run": {"org": "acme", "domain": "eval", "env": "dev", "actor": "alice@example.com"},
                "setups": [{"name": "ej", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
                "questions": [{"id": "q1", "prompt": "Q", "mock_response": "has 45M"}],
            }
        )
        er = run_sweep_sync(exp_spec, catalog=Catalog({}), runs_root=runs_root, store=exp_store)
        er_rid = er.cells[0].run_id
        assert er_rid is not None
        exp_store._execute_write(
            [("UPDATE provevi_runs SET experiment_id = ? WHERE run_id = ?", ("acme/eval/dev/ex", er_rid))]
        )
        capsys.readouterr()
        assert (
            provr_main(
                [
                    "--runs",
                    str(runs_root),
                    "--store",
                    f"sqlite:///{tmp_path / 'exp_judge.db'}",
                    "judge",
                    "--experiment",
                    "experiment://acme/eval/dev/ex",
                    "--metric",
                    "exp_m",
                    "--contains",
                    "45M",
                ]
            )
            == 0
        )
        ej_out = json.loads(capsys.readouterr().out)
        assert ej_out["count"] == 1
    finally:
        server.stop()
