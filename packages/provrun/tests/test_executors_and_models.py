"""Tests for Phase 5C-1 provrun executors, model:// and agent:// manifests, skill staging, UTF-8 sniffing and lint."""

from __future__ import annotations

import asyncio
import json
import shutil
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml
from moto.server import ThreadedMotoServer

from provcat import Catalog
from provevi import ProveviError, SqliteStore
from provrun import (
    AgentSpec,
    CodeJudge,
    DagRunExecutor,
    ModelResolver,
    RubricJudge,
    RunFile,
    RunSettingError,
    SingleRunExecutor,
    SweepSpec,
    lint_sweep_spec,
    make_child_run_id,
    run_agent,
)
from provrun.backends.litellm import LiteLLMBackend, _is_utf8_text, build_messages
from provrun.spec import RunSpec, StagedInput


def _moto_catalog(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, include_experiment: bool = False):
    server = ThreadedMotoServer(ip_address="127.0.0.1", port=0)
    server.start()
    import boto3

    host, port = server.get_host_and_port()
    endpoint = f"http://{host}:{port}"
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "demo")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "demo")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    s3 = boto3.client(
        "s3", endpoint_url=endpoint, aws_access_key_id="demo", aws_secret_access_key="demo", region_name="us-east-1"
    )
    s3.create_bucket(Bucket="acme-cat")
    s3.put_bucket_versioning(Bucket="acme-cat", VersioningConfiguration={"Status": "Enabled"})
    local_root = tmp_path / "local_store"
    local_root.mkdir()
    cfg = {
        "stores": {
            "s3-demo": {"driver": "s3", "endpoint_url": endpoint},
            "local-fs": {"driver": "file", "root": str(local_root)},
        },
        "schemes": {
            "model": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "s3-demo://acme-cat/models/{org}/{domain}/{env}/{path}",
            },
            "agent": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "s3-demo://acme-cat/agents/{org}/{domain}/{env}/{path}",
            },
            "prompt": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "s3-demo://acme-cat/prompts/{org}/{domain}/{env}/{path}",
            },
            "skill": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "s3-demo://acme-cat/skills/{org}/{domain}/{env}/{path}",
            },
            "run": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "s3-demo://acme-cat/runs/{org}/{domain}/{env}/{path}",
            },
            "dataset": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "s3-demo://acme-cat/datasets/{org}/{domain}/{env}/{path}",
            },
            **(
                {
                    "experiment": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "s3-demo://acme-cat/experiments/{org}/{domain}/{env}/{path}",
                    }
                }
                if include_experiment
                else {}
            ),
            "localmodel": {
                "parts": ["name"],
                "rest": "path",
                "target": "local-fs:///models/{name}/{path}",
            },
        },
    }
    return server, Catalog(cfg, cache_root=tmp_path / "cache"), local_root


def test_make_child_run_id_and_utf8_sniffing(tmp_path: Path) -> None:
    from provrun.runner import _valid_run_id

    parent = "run-20261207T000000Z-abcdef01"
    short = make_child_run_id(parent, "setup.v1", "q.1/a")
    assert short.startswith(f"{parent}.setup-v1.q-1-a-")
    assert _valid_run_id(short) and len(short) <= 128 and ".." not in short

    # MF-4: Distinct raw setup/node names with identical normalized slugs must not collide,
    # and dotted parent_run_id still yields a valid child ID <= 128 chars.
    assert make_child_run_id(parent, "s", "q.1") != make_child_run_id(parent, "s", "q-1")
    assert make_child_run_id(parent, "s", "Q1") != make_child_run_id(parent, "s", "q1")
    nested_child = make_child_run_id(short, "s2", "q2")
    assert _valid_run_id(nested_child) and len(nested_child) <= 128
    with pytest.raises(ValueError, match="valid run ID"):
        make_child_run_id("bad-parent", "s", "q")

    # AgentSpec skills validation errors (constructor & from_dict)
    with pytest.raises(TypeError, match="skills must be a list"):
        AgentSpec(name="a", backend="litellm", model="openai/gpt-4o-mini", prompt="hi", skills="skill://x")  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="skills must be a list"):
        AgentSpec.from_dict(
            {"name": "a", "backend": "litellm", "model": "openai/gpt-4o-mini", "prompt": "hi", "skills": 123}
        )

    # Long setup/node names truncate deterministically <= 128 chars with hash suffix
    long_id_1 = make_child_run_id(parent, "a" * 80, "b" * 80)
    long_id_2 = make_child_run_id(parent, "a" * 80, "b" * 79 + "c")
    assert _valid_run_id(long_id_1) and _valid_run_id(long_id_2)
    assert len(long_id_1) <= 128 and len(long_id_2) <= 128
    assert long_id_1 != long_id_2 and ".." not in long_id_1

    # UTF-8 text sniffing for extensionless files vs binary files
    readme = tmp_path / "README"
    readme.write_text("Hello world from extensionless README!\n", encoding="utf-8")
    bin_file = tmp_path / "BLOB"
    bin_file.write_bytes(b"\x00\x01\xff\xfe")
    invalid_utf8 = tmp_path / "RAW"
    invalid_utf8.write_bytes(b"\xff\xfe\xfd")
    assert _is_utf8_text(readme) is True
    assert _is_utf8_text(bin_file) is False
    assert _is_utf8_text(invalid_utf8) is False
    assert _is_utf8_text(tmp_path / "missing") is False

    spec = AgentSpec(name="a", backend="litellm", model="openai/gpt-4o-mini", prompt="Summarize")
    run_spec = RunSpec(
        run_id=parent,
        inputs=[
            StagedInput(
                "README", "dataset://a/b/c/README", "dataset://a/b/c/README", "0" * 64, "file", readme, "/input/README"
            ),
            StagedInput(
                "BLOB", "dataset://a/b/c/BLOB", "dataset://a/b/c/BLOB", "1" * 64, "file", bin_file, "/input/BLOB"
            ),
        ],
        input_dir=tmp_path,
        output_dir=tmp_path,
        scratch_dir=tmp_path,
    )
    msgs = build_messages(spec, run_spec)
    content = msgs[0]["content"]
    assert content[0]["type"] == "text" and "Hello world" in content[0]["text"]
    assert content[1]["type"] == "file"


def test_model_agent_prompt_skill_resolution_and_executors(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    server, cat, local_root = _moto_catalog(tmp_path, monkeypatch)
    try:
        fs = cat.fs(register=False)

        # Register a valid model:// manifest with custom offline pricing
        model_doc = {
            "uri": "model://acme/eval/dev/anthropic/claude-haiku-4-5",
            "provider": "anthropic",
            "pinned_model_id": "claude-haiku-4-5-20251001",
            "backend": "litellm",
            "endpoint": {"kind": "direct", "credential_ref": "env:ANTHROPIC_API_KEY"},
            "limits": {"max_context_tokens": 200000, "max_output_tokens": 8192},
            "pricing_usd_per_1m": {"input": 10.0, "cached_input": 1.0, "output": 20.0},
            "policy": {"allowed_envs": ["dev", "staging"], "data_classification_max": "confidential"},
        }
        with fs.transaction(
            commit_folder="model://acme/eval/dev/anthropic/claude-haiku-4-5", message="register haiku"
        ) as m_txn:
            with fs.open("model://acme/eval/dev/anthropic/claude-haiku-4-5/model.yaml", "wb") as f:
                f.write(yaml.safe_dump(model_doc).encode("utf-8"))
        pinned_model = m_txn.committed_uri
        assert pinned_model is not None

        # Register prompt:// and skill:// and agent:// manifests
        with fs.transaction(commit_folder="prompt://acme/eval/dev/system", message="add prompts") as p_txn:
            with fs.open("prompt://acme/eval/dev/system/analyst.md", "wb") as f:
                f.write(b"You are a financial analyst.")
            with fs.open("prompt://acme/eval/dev/system/q1.md", "wb") as f:
                f.write(b"Extract revenue.")
        assert p_txn.committed_uri is not None
        sys_prompt_uri = f"prompt://acme/eval/dev/system/analyst.md?at={p_txn.committed_uri.split('?at=')[1]}"
        usr_prompt_uri = f"prompt://acme/eval/dev/system/q1.md?at={p_txn.committed_uri.split('?at=')[1]}"

        with fs.transaction(commit_folder="skill://acme/eval/dev/verify-num", message="add skill") as sk_txn:
            with fs.open("skill://acme/eval/dev/verify-num/SKILL.md", "wb") as f:
                f.write(b"# Numerical verification\nDouble check every sum.\n")
        pinned_skill = sk_txn.committed_uri
        assert pinned_skill is not None

        agent_doc = {
            "uri": "agent://acme/eval/dev/filing-analyst",
            "model": pinned_model,
            "system_prompt": sys_prompt_uri,
            "skills": [pinned_skill],
            "tools": [],
            "limits": {"max_steps": 5},
        }
        with fs.transaction(commit_folder="agent://acme/eval/dev/filing-analyst", message="register agent") as a_txn:
            with fs.open("agent://acme/eval/dev/filing-analyst/agent.yaml", "wb") as f:
                f.write(yaml.safe_dump(agent_doc).encode("utf-8"))
        pinned_agent = a_txn.committed_uri
        assert pinned_agent is not None

        resolver = ModelResolver()
        m_man = resolver.resolve_model(cat, pinned_model, env="dev", mode="strict")
        assert m_man is not None and m_man.backend_model_id("litellm") == "anthropic/claude-haiku-4-5-20251001"
        assert m_man.backend_model_id("pydantic-ai") == "anthropic:claude-haiku-4-5-20251001"
        a_man = resolver.resolve_agent(cat, pinned_agent, env="dev", mode="strict")
        assert a_man.skills == (pinned_skill,)

        # Validation failures on ModelResolver
        with pytest.raises(RunSettingError, match="not allowed in env 'prod'"):
            resolver.resolve_model(cat, pinned_model, env="prod", mode="strict")
        with pytest.raises(RunSettingError, match="registered pinned model://"):
            resolver.resolve_model(cat, "openai/gpt-4o-mini", env="dev", mode="strict")
        assert resolver.resolve_model(cat, "openai/gpt-4o-mini", env="dev", mode="lenient") is None
        with pytest.raises(RunSettingError, match="non-empty string"):
            resolver.resolve_model(cat, "", env="dev")
        with pytest.raises(RunSettingError, match="cannot pin model"):
            resolver.resolve_model(cat, "model://acme/eval/dev/missing/x", env="dev")

        # Raw secret in credential_ref is refused
        bad_secret = dict(model_doc, endpoint={"kind": "direct", "credential_ref": "sk-live-secret-123"})
        with fs.open("model://acme/eval/dev/bad/secret/model.yaml", "wb") as f:
            f.write(yaml.safe_dump(bad_secret).encode("utf-8"))
        bad_pin = fs.commit("model://acme/eval/dev/bad/secret", "bad secret")
        with pytest.raises(RunSettingError, match="never a raw secret"):
            resolver.resolve_model(cat, bad_pin, env="dev")

        # Unversioned file store rejected in strict mode
        local_m = local_root / "models" / "m1"
        local_m.mkdir(parents=True)
        (local_m / "model.yaml").write_text(yaml.safe_dump(model_doc), encoding="utf-8")
        local_cat = Catalog(
            {
                "stores": {"local-fs": {"driver": "file", "root": str(local_root)}},
                "schemes": {"model": {"parts": ["name"], "rest": "path", "target": "local-fs:///models/{name}/{path}"}},
            },
            cache_root=tmp_path / "lcache",
        )
        with pytest.raises(RunSettingError, match="unversioned file store"):
            resolver.resolve_model(local_cat, "model://m1", env="dev", mode="strict")

        # Execute via SingleRunExecutor with model://, prompt://, custom offline pricing, and bundle commit
        async def _fake_completion(**kwargs):
            assert kwargs["model"] == "anthropic/claude-haiku-4-5-20251001"
            return SimpleNamespace(
                choices=[SimpleNamespace(message=SimpleNamespace(content="Revenue was $99M."), finish_reason="stop")],
                usage=SimpleNamespace(prompt_tokens=1000, completion_tokens=500),
            )

        store = SqliteStore(tmp_path / "ev.db")
        runs_root = tmp_path / "runs"
        spec = AgentSpec(
            name="registered-agent",
            backend="litellm",
            model=pinned_model,
            instructions=sys_prompt_uri,
            prompt=usr_prompt_uri,
            skills=[pinned_skill],
        )
        outcome = SingleRunExecutor(
            spec,
            catalog=cat,
            runs_root=runs_root,
            org="acme",
            domain="eval",
            env="dev",
            actor="alice@example.com",
            bundle_scheme="run",
            store=store,
            backend=LiteLLMBackend(completion=_fake_completion),
        ).execute_sync()
        assert outcome.status == "completed" and outcome.bundle.pinned is not None

        # Verify model_pinned, prompt_pinned, instructions_pinned, and custom pricing (10/1M in + 20/1M out = $0.02)!
        ev_created = json.loads(store.read_run(outcome.run_id).lines()[0])["data"]
        assert ev_created["model_pinned"] == pinned_model
        assert ev_created["prompt_pinned"] == usr_prompt_uri
        assert ev_created["instructions_pinned"] == sys_prompt_uri
        mc_data = next(
            json.loads(line)["data"]
            for line in store.read_run(outcome.run_id).lines()
            if json.loads(line)["type"] == "model_called"
        )
        assert mc_data["cost_usd"] == pytest.approx(0.02, rel=1e-6)

        # SingleRunExecutor with RunFile too
        rf = RunFile.from_dict(
            {
                "run": {"org": "acme", "domain": "eval", "env": "dev", "actor": "alice@example.com"},
                "agent": {
                    "name": "rf-agent",
                    "backend": "litellm",
                    "model": "openai/gpt-4o-mini",
                    "prompt": "Hi",
                    "settings": {"mock_response": "hello"},
                },
            }
        )
        rf_out = SingleRunExecutor(rf, catalog=cat, runs_root=runs_root, store=store).execute_sync()
        assert rf_out.status == "completed"

        # PydanticAI skill staging mount test
        from pydantic_ai.messages import ModelResponse, TextPart
        from pydantic_ai.models.function import FunctionModel
        from pydantic_ai.usage import RequestUsage
        from provrun.backends.pydantic_ai import PydanticAIBackend

        def _pai_fn(messages, _info):
            return ModelResponse(parts=[TextPart("used skill")], usage=RequestUsage(input_tokens=10, output_tokens=5))

        pai_spec = AgentSpec(
            name="pai-skilled",
            backend="pydantic-ai",
            model=pinned_model,
            prompt="Check numbers.",
            skills=[pinned_skill],
        )
        pai_out = asyncio.run(
            run_agent(
                pai_spec,
                catalog=cat,
                runs_root=runs_root,
                org="acme",
                domain="eval",
                env="dev",
                actor="alice@example.com",
                store=store,
                backend=PydanticAIBackend(model=FunctionModel(_pai_fn, model_name="claude-haiku-4-5-20251001")),
            )
        )
        assert pai_out.status == "completed"
        assert (pai_out.folder / "skills" / "verify-num" / "SKILL.md").is_file()

        # Catalog-first CodeJudge & RubricJudge AFTER deleting local runs_root!
        for p in sorted(runs_root.rglob("*"), reverse=True):
            try:
                p.chmod(0o700 if p.is_dir() else 0o600)
            except OSError:
                pass
        shutil.rmtree(runs_root)
        assert not (runs_root / outcome.run_id).exists()
        code_asmts = CodeJudge(
            store,
            run_ids=[outcome.run_id],
            metric_name="has_99m",
            rubric="Check $99M",
            evaluator=lambda text, _row: ("$99M" in text, "matched $99M"),
            catalog=cat,
            runs_root=runs_root,
        ).execute_sync()
        assert len(code_asmts) == 1 and code_asmts[0]["value"] is True

        rubric_asmts = RubricJudge(
            store,
            run_ids=[outcome.run_id],
            metric_name="llm_score",
            rubric="Score 0-1",
            judge_spec=AgentSpec(
                name="j",
                backend="litellm",
                model="openai/gpt-4o-mini",
                prompt="Grade:",
                settings={"mock_response": '{"score": 0.95, "rationale": "accurate"}'},
            ),
            catalog=cat,
            runs_root=runs_root,
        ).execute_sync()
        assert len(rubric_asmts) == 1 and rubric_asmts[0]["value"] == 0.95

        # DagRunExecutor + rejecting CodeJudge on DAG coordinator run
        sweep_doc = {
            "run": {
                "org": "acme",
                "domain": "eval",
                "env": "dev",
                "actor": "alice@example.com",
                "bundle_scheme": "run",
            },
            "setups": [{"name": "s1", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
            "questions": [
                {"id": "q1", "prompt": "p1", "mock_response": "r1"},
                {"id": "q2", "prompt": "p2", "depends_on": ["q1"], "mock_response": "r2"},
            ],
        }
        dag_res = DagRunExecutor(
            SweepSpec.from_dict(sweep_doc), catalog=cat, runs_root=runs_root, store=store
        ).execute_sync()
        assert dag_res.dag_run_id is not None and dag_res.completed == 2
        with pytest.raises(ProveviError, match="DAG coordinator"):
            CodeJudge(
                store,
                run_ids=[dag_res.dag_run_id],
                metric_name="m",
                evaluator=lambda _t, _r: (1, None),
                catalog=cat,
            ).execute_sync()

        # lint_sweep_spec() checks YAML syntax, schema, catalog resolution, and bare-model warning
        ok_lint = lint_sweep_spec(yaml.safe_dump(sweep_doc), catalog=cat)
        assert ok_lint.ok is True and any(i.severity == "warning" for i in ok_lint.issues)
        assert ok_lint.to_dict()["ok"] is True

        bad_yaml_lint = lint_sweep_spec("a: [unclosed", catalog=cat)
        assert bad_yaml_lint.ok is False and bad_yaml_lint.issues[0].severity == "error"

        bad_schema_lint = lint_sweep_spec({"run": {}}, catalog=cat)
        assert bad_schema_lint.ok is False

        bad_refs_doc = {
            **sweep_doc,
            "experiment": "experiment://acme/eval/dev/proj/e1",
            "setups": [{"name": "s1", "backend": "litellm", "model": "model://acme/eval/dev/missing/m"}],
            "questions": [{"id": "q1", "prompt": "p1", "inputs": ["bogus://x/y"]}],
        }
        bad_refs_lint = lint_sweep_spec(bad_refs_doc, catalog=cat)
        assert bad_refs_lint.ok is False and len(bad_refs_lint.issues) == 3

        # runner.py run_id / run_kind / depends_on_runs validation checks
        with pytest.raises(RunSettingError, match="run_id"):
            asyncio.run(
                run_agent(rf.agent, catalog=cat, org="acme", domain="eval", env="dev", actor="u", run_id="bad..id")
            )
        with pytest.raises(RunSettingError, match="run_kind"):
            asyncio.run(
                run_agent(rf.agent, catalog=cat, org="acme", domain="eval", env="dev", actor="u", run_kind="bogus")
            )
        with pytest.raises(RunSettingError, match="depends_on_runs"):
            asyncio.run(
                run_agent(
                    rf.agent, catalog=cat, org="acme", domain="eval", env="dev", actor="u", depends_on_runs=["bad"]
                )
            )

        # Cover ModelManifest / AgentManifest / prompt:// validation branches
        from provrun.models import ModelEndpoint, ModelManifest

        assert ModelEndpoint.from_dict(None, "m").kind == "direct"
        with pytest.raises(RunSettingError, match="endpoint must be a mapping"):
            ModelEndpoint.from_dict("bad", "m")
        with pytest.raises(RunSettingError, match="endpoint.kind"):
            ModelEndpoint.from_dict({"kind": "bogus"}, "m")
        with pytest.raises(RunSettingError, match="credential_ref"):
            ModelEndpoint.from_dict({"kind": "direct", "credential_ref": ""}, "m")

        m_local = ModelManifest(uri="model://x", provider="local", pinned_model_id="llama3")
        assert m_local.backend_model_id("litellm") == "llama3" and m_local.custom_price_table("litellm") is None
        m_colon = ModelManifest(uri="model://x", provider="openai", pinned_model_id="openai:gpt-4o")
        assert m_colon.backend_model_id("pydantic-ai") == "openai:gpt-4o"

        def _commit_yaml(prefix: str, fname: str, payload: bytes) -> str:
            with fs.open(f"{prefix}/{fname}", "wb") as fh:
                fh.write(payload)
            return fs.commit(prefix, f"commit {prefix}")

        # Direct file (non-folder) model.yaml + missing model.yaml + bad YAML/fields
        p_direct = _commit_yaml("model://acme/eval/dev/v/direct", "model.yaml", yaml.safe_dump(model_doc).encode())
        direct_file_pin = f"model://acme/eval/dev/v/direct/model.yaml?at={p_direct.split('?at=')[1]}"
        assert resolver.resolve_model(cat, direct_file_pin, env="dev") is not None

        p_nomodel = _commit_yaml("model://acme/eval/dev/v/nomodel", "other.txt", b"x")
        with pytest.raises(RunSettingError, match="missing model.yaml"):
            resolver.resolve_model(cat, p_nomodel, env="dev")
        p_badyaml = _commit_yaml("model://acme/eval/dev/v/badyaml", "model.yaml", b"a: [")
        with pytest.raises(RunSettingError, match="invalid model.yaml"):
            resolver.resolve_model(cat, p_badyaml, env="dev")
        for slug, doc_obj, match in (
            ("notmap", ["list"], "must be a mapping"),
            ("badprov", {**model_doc, "provider": "bogus"}, "provider must be one"),
            ("nopid", {**model_doc, "pinned_model_id": ""}, "pinned_model_id"),
            ("badlim", {**model_doc, "limits": "bad"}, "limits must be"),
            ("badpmap", {**model_doc, "pricing_usd_per_1m": "bad"}, "pricing_usd_per_1m must be"),
            ("badpval", {**model_doc, "pricing_usd_per_1m": {"input": -1}}, "non-negative number"),
            ("badpol", {**model_doc, "policy": "bad"}, "policy must be"),
            ("badenvs", {**model_doc, "policy": {"allowed_envs": "dev"}}, "allowed_envs"),
        ):
            p_bad = _commit_yaml(f"model://acme/eval/dev/v/{slug}", "model.yaml", yaml.safe_dump(doc_obj).encode())
            with pytest.raises(RunSettingError, match=match):
                resolver.resolve_model(cat, p_bad, env="dev")

        # Agent manifest & prompt error branches
        with pytest.raises(RunSettingError, match="must start with agent://"):
            resolver.resolve_agent(cat, "bad://x", env="dev")
        with pytest.raises(RunSettingError, match="cannot pin agent"):
            resolver.resolve_agent(cat, "agent://acme/eval/dev/missing", env="dev")
        p_abady = _commit_yaml("agent://acme/eval/dev/v/badyaml", "agent.yaml", b"a: [")
        with pytest.raises(RunSettingError, match="invalid agent.yaml"):
            resolver.resolve_agent(cat, p_abady, env="dev")
        for slug, doc_obj, match in (
            ("notmap", ["list"], "must be a mapping"),
            ("nomodel", {"uri": "agent://x"}, "model must be"),
            ("badskills", {"model": "openai/gpt-4o-mini", "skills": "x"}, "skills must be"),
            ("badtools", {"model": "openai/gpt-4o-mini", "tools": "x"}, "tools must be"),
            ("badschema", {"model": "openai/gpt-4o-mini", "output_schema": "x"}, "output_schema"),
            ("badlim", {"model": "openai/gpt-4o-mini", "limits": "x"}, "limits must be"),
            ("badsys", {"model": "openai/gpt-4o-mini", "system_prompt": 123}, "system_prompt"),
        ):
            p_abad = _commit_yaml(f"agent://acme/eval/dev/v/{slug}", "agent.yaml", yaml.safe_dump(doc_obj).encode())
            with pytest.raises(RunSettingError, match=match):
                resolver.resolve_agent(cat, p_abad, env="dev")

        with pytest.raises(RunSettingError, match="must start with prompt://"):
            resolver.resolve_prompt(cat, "bad://x")
        with pytest.raises(RunSettingError, match="cannot pin prompt"):
            resolver.resolve_prompt(cat, "prompt://acme/eval/dev/missing.md")
        p_bin = _commit_yaml("prompt://acme/eval/dev/binp", "bad.md", b"\xff\xfe")
        with pytest.raises(RunSettingError, match="cannot read prompt"):
            resolver.resolve_prompt(cat, f"prompt://acme/eval/dev/binp/bad.md?at={p_bin.split('?at=')[1]}")
    finally:
        server.stop()


def test_dag_coordinator_verifies_with_experiment_and_gapfill_respects_moving_pins(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """MF-3 & MF-5: DAG coordinator passes verify_run(), and moving asset updates bust gap-fill."""
    from provevi import Experiment, verify_run, write_experiment

    server, cat, _ = _moto_catalog(tmp_path, monkeypatch, include_experiment=True)
    try:
        fs = cat.fs(register=False)

        # Seed experiment + moving prompt:// + moving dataset:// input
        exp_uri = "experiment://acme/eval/dev/proj/e1"
        write_experiment(
            cat,
            exp_uri,
            Experiment(
                kind="agent-eval",
                description="v1",
                inputs=("dataset://acme/eval/dev/doc/file.txt",),
                metrics=("accuracy",),
            ),
            "seed exp",
        )
        with fs.transaction(commit_folder="prompt://acme/eval/dev/p", message="prompt v1"):
            fs.pipe("prompt://acme/eval/dev/p/q.md", b"Summarize version 1.")
        fs.pipe("dataset://acme/eval/dev/doc/file.txt", b"data v1")

        store = SqliteStore(tmp_path / "ev.db")
        runs_root = tmp_path / "runs"
        spec = SweepSpec.from_dict(
            {
                "experiment": exp_uri,
                "run": {
                    "org": "acme",
                    "domain": "eval",
                    "env": "dev",
                    "actor": "alice@example.com",
                    "bundle_scheme": "run",
                },
                "setups": [{"name": "s1", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
                "questions": [
                    {
                        "id": "q1",
                        "prompt": "prompt://acme/eval/dev/p/q.md",
                        "inputs": ["dataset://acme/eval/dev/doc/file.txt"],
                        "mock_response": "ok",
                    }
                ],
            },
            where="test",
        )
        r1 = DagRunExecutor(spec, catalog=cat, store=store, runs_root=runs_root, mode="lenient").execute_sync()
        assert r1.dag_run_id is not None and r1.executed == 1

        # MF-3: Coordinator run with experiment must pass provevi.verify_run() cleanly!
        coord_dir = runs_root / r1.dag_run_id
        chk = verify_run(coord_dir, catalog=cat, store=store, require_bundle=True)
        assert chk.ok is True, chk.problems

        # Second sweep with unchanged catalog assets reuses the cell
        r2 = DagRunExecutor(spec, catalog=cat, store=store, runs_root=runs_root, mode="lenient").execute_sync()
        assert r2.skipped == 1 and r2.executed == 0

        # MF-5: Updating the moving dataset input or prompt:// busts gap-fill and re-executes!
        fs.pipe("dataset://acme/eval/dev/doc/file.txt", b"data v2")
        r3 = DagRunExecutor(spec, catalog=cat, store=store, runs_root=runs_root, mode="lenient").execute_sync()
        assert r3.executed == 1 and r3.skipped == 0

        with fs.transaction(commit_folder="prompt://acme/eval/dev/p", message="prompt v2"):
            fs.pipe("prompt://acme/eval/dev/p/q.md", b"Summarize version 2.")
        r4 = DagRunExecutor(spec, catalog=cat, store=store, runs_root=runs_root, mode="lenient").execute_sync()
        assert r4.executed == 1 and r4.skipped == 0

        # MF-R2-2: Unversioned local file:// store edits must also bust gap-fill via content digests!
        local_root = tmp_path / "unver_local"
        (local_root / "inputs").mkdir(parents=True)
        (local_root / "prompts").mkdir(parents=True)
        (local_root / "inputs" / "a.txt").write_text("file v1", encoding="utf-8")
        (local_root / "prompts" / "q.md").write_text("Prompt v1", encoding="utf-8")
        local_cat = Catalog(
            {
                "stores": {"loc": {"driver": "file", "root": str(local_root)}},
                "schemes": {
                    "dataset": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "loc:///inputs/{path}",
                    },
                    "prompt": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "loc:///prompts/{path}",
                    },
                },
            },
            cache_root=tmp_path / "local_cache",
        )
        local_store = SqliteStore(tmp_path / "local_ev.db")
        local_runs = tmp_path / "local_runs"
        local_spec = SweepSpec.from_dict(
            {
                "run": {"org": "acme", "domain": "eval", "env": "dev", "actor": "alice@example.com"},
                "setups": [{"name": "loc1", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
                "questions": [
                    {
                        "id": "q1",
                        "prompt": "prompt://acme/eval/dev/q.md",
                        "inputs": ["dataset://acme/eval/dev/a.txt"],
                        "mock_response": "ok",
                    }
                ],
            },
            where="test-local",
        )
        lr1 = DagRunExecutor(
            local_spec, catalog=local_cat, store=local_store, runs_root=local_runs, mode="lenient"
        ).execute_sync()
        assert lr1.executed == 1 and lr1.skipped == 0
        lr2 = DagRunExecutor(
            local_spec, catalog=local_cat, store=local_store, runs_root=local_runs, mode="lenient"
        ).execute_sync()
        assert lr2.executed == 0 and lr2.skipped == 1
        (local_root / "inputs" / "a.txt").write_text("file v2 CHANGED", encoding="utf-8")
        lr3 = DagRunExecutor(
            local_spec, catalog=local_cat, store=local_store, runs_root=local_runs, mode="lenient"
        ).execute_sync()
        assert lr3.executed == 1 and lr3.skipped == 0
        (local_root / "prompts" / "q.md").write_text("Prompt v2 CHANGED", encoding="utf-8")
        lr4 = DagRunExecutor(
            local_spec, catalog=local_cat, store=local_store, runs_root=local_runs, mode="lenient"
        ).execute_sync()
        assert lr4.executed == 1 and lr4.skipped == 0

        # Cover ModelResolver edge branches: _check_credential_ref(None), strict unpinned, missing file manifest
        from provrun.models import _check_credential_ref, _check_strict_pin, _read_manifest_bytes
        from provrun.sweep import _find_existing_cell_run

        assert _check_credential_ref(None, "test") is None
        with pytest.raises(RunSettingError, match="requires a pinned commit"):
            _check_strict_pin(cat, "model://acme/eval/dev/a/b", "model://acme/eval/dev/a/b", "strict", "test")
        with pytest.raises(RunSettingError, match="cannot read manifest"):
            _read_manifest_bytes(cat, "model://acme/eval/dev/missing/manifest.yaml", "model.yaml")

        # Cover runner run_kind != "agent" + app default_experiment inheritance in DagRunExecutor
        from provevi.sqlite import spec_sha256

        proj_uri = "project://acme/eval/dev/proj"
        cat.config.setdefault("projects", {})[proj_uri] = {
            "kind": "agent",
            "description": "d",
            "default_experiment": exp_uri,
        }
        # Seed a model:// and prompt:// instructions for gap-fill branch coverage
        with fs.transaction(commit_folder="model://acme/eval/dev/openai/mini", message="m1"):
            fs.pipe(
                "model://acme/eval/dev/openai/mini/model.yaml",
                yaml.safe_dump(
                    {
                        "provider": "openai",
                        "pinned_model_id": "gpt-4o-mini",
                        "pricing_usd_per_1m": {"input": 0.1, "output": 0.2},
                    }
                ).encode(),
            )
        with fs.transaction(commit_folder="prompt://acme/eval/dev/sys", message="i1"):
            fs.pipe("prompt://acme/eval/dev/sys/inst.md", b"System v1.")

        dag_out = SingleRunExecutor(
            AgentSpec(
                name="dag-a",
                backend="litellm",
                model="openai/gpt-4o-mini",
                prompt="p",
                settings={"mock_response": "ok"},
            ),
            catalog=cat,
            org="acme",
            domain="eval",
            env="dev",
            actor="alice@example.com",
            store=store,
            runs_root=runs_root,
            mode="lenient",
            experiment=exp_uri,
            run_kind="dag",
        ).execute_sync()
        assert store.run(dag_out.run_id)["run_kind"] == "dag"

        app_spec = SweepSpec.from_dict(
            {
                "project": proj_uri,
                "run": {
                    "org": "acme",
                    "domain": "eval",
                    "env": "dev",
                    "actor": "alice@example.com",
                    "bundle_scheme": "run",
                },
                "setups": [
                    {
                        "name": "app-s",
                        "backend": "litellm",
                        "model": "model://acme/eval/dev/openai/mini",
                        "instructions": "prompt://acme/eval/dev/sys/inst.md",
                    }
                ],
                "questions": [{"id": "q1", "prompt": "prompt://acme/eval/dev/p/q.md", "mock_response": "ok"}],
            },
            where="test-app",
        )
        ar1 = DagRunExecutor(app_spec, catalog=cat, store=store, runs_root=runs_root, mode="lenient").execute_sync()
        assert ar1.executed == 1
        ar2 = DagRunExecutor(app_spec, catalog=cat, store=store, runs_root=runs_root, mode="lenient").execute_sync()
        assert ar2.skipped == 1

        # Update model://, instructions prompt://, and experiment -> each busts gap-fill!
        with fs.transaction(commit_folder="model://acme/eval/dev/openai/mini", message="m2"):
            fs.pipe(
                "model://acme/eval/dev/openai/mini/model.yaml",
                yaml.safe_dump(
                    {
                        "provider": "openai",
                        "pinned_model_id": "gpt-4o-mini",
                        "pricing_usd_per_1m": {"input": 0.15, "output": 0.25},
                    }
                ).encode(),
            )
        assert (
            DagRunExecutor(app_spec, catalog=cat, store=store, runs_root=runs_root, mode="lenient")
            .execute_sync()
            .executed
            == 1
        )

        with fs.transaction(commit_folder="prompt://acme/eval/dev/sys", message="i2"):
            fs.pipe("prompt://acme/eval/dev/sys/inst.md", b"System v2.")
        assert (
            DagRunExecutor(app_spec, catalog=cat, store=store, runs_root=runs_root, mode="lenient")
            .execute_sync()
            .executed
            == 1
        )

        write_experiment(
            cat,
            exp_uri,
            Experiment(
                kind="agent-eval",
                description="v2",
                inputs=("dataset://acme/eval/dev/doc/file.txt",),
                metrics=("accuracy",),
            ),
            "update exp",
        )
        assert (
            DagRunExecutor(app_spec, catalog=cat, store=store, runs_root=runs_root, mode="lenient")
            .execute_sync()
            .executed
            == 1
        )

        # Error fallbacks in _find_existing_cell_run when catalog assets fail to resolve
        bad_spec = AgentSpec(
            name="app-s",
            backend="litellm",
            model="model://acme/eval/dev/openai/missing",
            prompt="prompt://acme/eval/dev/p/missing.md",
            instructions="prompt://acme/eval/dev/sys/missing.md",
        )
        kw_base = dict(
            agent_id="acme/eval/dev/app-s",
            spec_hash=spec_sha256(bad_spec.to_dict()),
            experiment=None,
            app=None,
            mode="lenient",
            bundle_scheme=None,
            parent_run=None,
            prompt="hi",
            expected_inputs=(),
            catalog=cat,
            env="dev",
        )
        assert (
            _find_existing_cell_run(store, **{**kw_base, "experiment": "experiment://acme/eval/dev/proj/missing"})
            is None
        )
        assert (
            _find_existing_cell_run(
                store,
                **{**kw_base, "expected_inputs": (("dataset://acme/eval/dev/missing.txt", "/input/missing.txt"),)},
            )
            is None
        )
        assert _find_existing_cell_run(store, **{**kw_base, "agent_spec": bad_spec}) is None
        assert (
            _find_existing_cell_run(
                store,
                **{
                    **kw_base,
                    "agent_spec": AgentSpec(
                        name="app-s",
                        backend="litellm",
                        model="openai/gpt-4o-mini",
                        prompt="prompt://acme/eval/dev/p/missing.md",
                    ),
                },
            )
            is None
        )
        assert (
            _find_existing_cell_run(
                store,
                **{
                    **kw_base,
                    "agent_spec": AgentSpec(
                        name="app-s",
                        backend="litellm",
                        model="openai/gpt-4o-mini",
                        prompt="hi",
                        instructions="prompt://acme/eval/dev/sys/missing.md",
                    ),
                },
            )
            is None
        )
        # Cover prompt mismatch (line 625) & exp_sha256 mismatch (line 580) on matching spec_hash
        from provevi import read_experiment as _read_exp

        r1_row = store.run(r1.cells[0].run_id)
        assert r1_row is not None
        s1_hash = str(r1_row["spec_sha256"])
        assert (
            _find_existing_cell_run(
                store,
                agent_id="acme/eval/dev/s1",
                spec_hash=s1_hash,
                experiment=exp_uri,
                app=None,
                mode="lenient",
                bundle_scheme="run",
                parent_run=None,
                prompt="different-prompt",
                expected_inputs=(("dataset://acme/eval/dev/doc/file.txt", "/input/file.txt"),),
                catalog=None,
            )
            is None
        )
        from dataclasses import replace as _dc_replace

        orig_pe = _read_exp(cat, exp_uri)
        r1_pin = r1_row["experiment_pin"]
        with monkeypatch.context() as mp:
            mp.setattr("provevi.read_experiment", lambda _c, _u: _dc_replace(orig_pe, pin=r1_pin, sha256="0" * 64))
            assert (
                _find_existing_cell_run(
                    store,
                    agent_id="acme/eval/dev/s1",
                    spec_hash=s1_hash,
                    experiment=exp_uri,
                    app=None,
                    mode="lenient",
                    bundle_scheme="run",
                    parent_run=None,
                    prompt="prompt://acme/eval/dev/p/q.md",
                    expected_inputs=(("dataset://acme/eval/dev/doc/file.txt", "/input/file.txt"),),
                    catalog=cat,
                )
                is None
            )
    finally:
        server.stop()
