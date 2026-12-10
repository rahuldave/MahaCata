"""Tests for Phase 5C-2 provrun additions: project:// runs/sweeps and extended judges."""

from __future__ import annotations

import json
from pathlib import Path

import boto3
import pytest
import yaml
from moto import mock_aws

from provcat import Catalog, YamlConfig
from provevi import (
    Experiment,
    ProjectManifest,
    ProveviError,
    SqliteStore,
    write_experiment,
    write_profile,
    write_project,
)
from provrun import (
    AgentSpec,
    AgenticJudge,
    EloJudge,
    ReferenceJudge,
    RunFile,
    RunFileError,
    RunSettingError,
    SweepSpec,
    lint_sweep_spec,
    run_file_sync,
    run_sweep_sync,
)
from provrun.cli import main as provr_main
from provrun.executors import _parse_pairwise_vote, _token_f1


@pytest.fixture
def s3_catalog(monkeypatch, tmp_path: Path):
    """Create a writable catalog with versioned mocked S3 experiments plus local answer/run stores."""
    for k, v in {"AWS_ACCESS_KEY_ID": "x", "AWS_SECRET_ACCESS_KEY": "x", "AWS_DEFAULT_REGION": "us-east-1"}.items():
        monkeypatch.setenv(k, v)
    data_root = tmp_path / "store"
    data_root.mkdir(parents=True, exist_ok=True)
    with mock_aws():
        s3 = boto3.client("s3")
        s3.create_bucket(Bucket="exps")
        s3.put_bucket_versioning(Bucket="exps", VersioningConfiguration={"Status": "Enabled"})
        cfg_path = tmp_path / "catalog.yaml"
        cfg_path.write_text(
            yaml.safe_dump(
                {
                    "stores": {
                        "local": {"driver": "file", "root": str(data_root)},
                    },
                    "schemes": {
                        "experiment": {
                            "parts": ["org", "domain", "env", "project", "name"],
                            "rest": "path",
                            "target": "s3://exps/{ref}/{org}/{domain}/{env}/{project}/{name}/{path}",
                            "ref": "main",
                        },
                        "profile": {
                            "parts": ["org", "domain", "env", "name"],
                            "rest": "path",
                            "target": "s3://exps/{ref}/profiles/{org}/{domain}/{env}/{name}/{path}",
                            "ref": "main",
                        },
                        "answer": {
                            "parts": ["org", "domain", "env"],
                            "rest": "path",
                            "target": "local:///answers/{org}/{domain}/{env}/{path}",
                        },
                        "run": {
                            "parts": ["org", "domain", "env", "project", "experiment", "run_id"],
                            "rest": "path",
                            "target": "local:///runs/{org}/{domain}/{env}/{project}/{experiment}/{run_id}/{path}",
                        },
                    },
                    "cache": {"root": str(tmp_path / "cache")},
                }
            ),
            encoding="utf-8",
        )
        src = YamlConfig(cfg_path, writable=True)
        yield Catalog.open(src), cfg_path


def test_project_run_sweep_lint_and_cli(tmp_path: Path, s3_catalog):
    """RunFile, SweepSpec, lint_sweep_spec, run_agent, DagRunExecutor, and provr CLI support project://."""
    cat, cfg_path = s3_catalog
    runs_dir = tmp_path / "runs"
    store_path = tmp_path / "evidence.db"
    store = SqliteStore(store_path, create=True)

    proj_uri = "project://acme/risk/dev/revenue-qa"
    other_proj = "project://acme/risk/dev/other-proj"
    exp_uri = "experiment://acme/risk/dev/revenue-qa/baseline"
    other_exp = "experiment://acme/risk/dev/other-proj/exp"

    write_experiment(
        cat,
        exp_uri,
        Experiment("agent-eval", "Baseline", (), ("accuracy",), project=proj_uri, type="qa"),
        "exp v1",
    )
    write_experiment(
        cat,
        other_exp,
        Experiment("agent-eval", "Other", (), ("accuracy",), project=other_proj, type="qa"),
        "other v1",
    )
    write_project(
        cat,
        proj_uri,
        ProjectManifest(kind="agent", description="Revenue QA project", default_experiment=exp_uri),
    )
    write_project(cat, other_proj, ProjectManifest(kind="agent", description="Other project"))

    # RunFile validation for invalid project URIs.
    with pytest.raises(RunFileError, match="starts with project://"):
        RunFile.from_dict(
            {
                "project": "app://acme/risk/dev/wrong",
                "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
                "agent": {"name": "a", "backend": "litellm", "model": "openai/gpt-4o-mini", "prompt": "hi"},
            }
        )

    # Valid RunFile with project + optional user-facing app instance + profile_pin.
    rf = RunFile.from_dict(
        {
            "project": proj_uri,
            "app": "app://acme/risk/dev/revenue-qa/chat-web",
            "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
            "agent": {
                "name": "qa-bot",
                "backend": "litellm",
                "model": "openai/gpt-4o-mini",
                "prompt": "What is revenue?",
                "settings": {"mock_response": "Revenue is 42M USD."},
            },
        }
    )
    from provevi import verify_run

    prof_pin, _ = write_profile(
        cat,
        "profile://acme/risk/dev/standard",
        {"authority": {"default_level": "L1_DRAFT"}},
        message="init profile",
    )

    out = run_file_sync(
        rf,
        catalog=cat,
        runs_root=runs_dir,
        store=store,
        profile_pin=prof_pin,
    )
    assert out.status == "completed"
    vr = verify_run(out.folder, catalog=cat, store=store)
    assert vr.ok, vr.problems
    row = store.run(out.run_id)
    assert row is not None
    assert row["project_uri"] == proj_uri
    assert row["app_uri"] == "app://acme/risk/dev/revenue-qa/chat-web"
    assert row["profile_pin"] == prof_pin
    assert row["experiment_id"] == "acme/risk/dev/revenue-qa/baseline"

    # Error when project does not exist or experiment belongs to a different project.
    with pytest.raises(RunSettingError, match="cannot read the project"):
        run_file_sync(rf, catalog=cat, runs_root=runs_dir, store=store, project="project://acme/risk/dev/missing")
    with pytest.raises(RunSettingError, match="belongs to project"):
        run_file_sync(rf, catalog=cat, runs_root=runs_dir, store=store, experiment=other_exp)

    # SweepSpec project validation, lint_sweep_spec, and gap-fill.
    base_sweep_doc = {
        "project": proj_uri,
        "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
        "setups": [
            {
                "name": "s1",
                "backend": "litellm",
                "model": "openai/gpt-4o-mini",
            }
        ],
        "questions": [
            {"id": "q1", "prompt": "What is revenue?", "mock_response": "Revenue is 42M USD."},
        ],
    }
    with pytest.raises(RunFileError, match="project must be a project:// URI"):
        SweepSpec.from_dict({**base_sweep_doc, "project": "bad://x/y/z/w"})

    lint_ok = lint_sweep_spec(base_sweep_doc, catalog=cat)
    assert lint_ok.ok is True
    lint_bad = lint_sweep_spec({**base_sweep_doc, "project": "project://acme/risk/dev/missing"}, catalog=cat)
    assert lint_bad.ok is False
    assert any(i.path == "project" for i in lint_bad.issues)

    spec = SweepSpec.from_dict(base_sweep_doc)
    res1 = run_sweep_sync(spec, catalog=cat, runs_root=runs_dir, store=store)
    assert res1.completed == 1 and res1.executed == 1
    res2 = run_sweep_sync(spec, catalog=cat, runs_root=runs_dir, store=store)
    assert res2.completed == 1 and res2.skipped == 1

    # CLI --project on provr run and provr sweep.
    rf_path = tmp_path / "run.yaml"
    rf_path.write_text(
        yaml.safe_dump(
            {
                "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
                "agent": {
                    "name": "cli-bot",
                    "backend": "litellm",
                    "model": "openai/gpt-4o-mini",
                    "prompt": "Hello",
                    "settings": {"mock_response": "Hi there"},
                },
            }
        ),
        encoding="utf-8",
    )
    rc = provr_main(
        [
            "--runs",
            str(runs_dir),
            "--store",
            f"sqlite:///{store_path}",
            "run",
            str(rf_path),
            "--config",
            str(cfg_path),
            "--project",
            proj_uri,
        ]
    )
    assert rc == 0

    sw_path = tmp_path / "sweep.yaml"
    sw_path.write_text(yaml.safe_dump(base_sweep_doc), encoding="utf-8")
    rc2 = provr_main(
        [
            "--runs",
            str(runs_dir),
            "--store",
            f"sqlite:///{store_path}",
            "sweep",
            str(sw_path),
            "--config",
            str(cfg_path),
            "--project",
            proj_uri,
        ]
    )
    assert rc2 == 0


def test_extended_judges_reference_agentic_and_elo(tmp_path: Path, s3_catalog):
    """ReferenceJudge, AgenticJudge, and EloJudge score runs and record evidence + Elo ratings."""
    cat, _ = s3_catalog
    runs_dir = tmp_path / "runs"
    store = SqliteStore(tmp_path / "evidence.db", create=True)

    # Helper unit checks for _token_f1 and _parse_pairwise_vote.
    assert _token_f1("", "")[0] == 1.0
    assert _token_f1("hello", "")[0] == 0.0
    assert _token_f1("alpha beta", "gamma delta")[0] == 0.0
    f1, ov, rn, cn = _token_f1("revenue was 42 million", "revenue is 42 million")
    assert ov == 3 and rn == 4 and cn == 4 and 0.7 < f1 < 0.8
    assert _parse_pairwise_vote('{"winner": "a", "rationale": "better"}') == ("a", "better")
    assert _parse_pairwise_vote("b") == ("b", None)
    assert _parse_pairwise_vote("tie") == ("tie", None)
    with pytest.raises(ProveviError, match="invalid winner"):
        _parse_pairwise_vote('{"winner": "neither"}')

    # Write a cataloged reference answer.
    ans_dir = tmp_path / "store" / "answers" / "acme" / "risk" / "dev" / "qa"
    ans_dir.mkdir(parents=True, exist_ok=True)
    (ans_dir / "q1.txt").write_text("Revenue reached 42 million USD in Q4.", encoding="utf-8")
    ans_uri = "answer://acme/risk/dev/qa/q1.txt"

    # Seed a committed experiment required by the experiment-configured catalog.
    exp_uri = "experiment://acme/risk/dev/qa/eval"
    write_experiment(cat, exp_uri, Experiment("agent-eval", "QA judge eval", (), ("ref_f1",)), "seed judge exp")

    # Run two candidate runs (with catalog bundle committed so AgenticJudge can stage pinned_bundle).
    def _run_cand(name: str, response: str) -> str:
        rf = RunFile.from_dict(
            {
                "experiment": exp_uri,
                "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice", "bundle_scheme": "run"},
                "agent": {
                    "name": name,
                    "backend": "litellm",
                    "model": "openai/gpt-4o-mini",
                    "prompt": "State Q4 revenue.",
                    "settings": {"mock_response": response},
                },
            }
        )
        res = run_file_sync(rf, catalog=cat, runs_root=runs_dir, store=store)
        assert res.status == "completed"
        return res.run_id

    run_a = _run_cand("cand-a", "Revenue reached 42 million USD in Q4.")
    run_b = _run_cand("cand-b", "Unknown value.")

    # ReferenceJudge validation.
    with pytest.raises(ProveviError, match="exactly one of reference_uri or reference_text"):
        ReferenceJudge(store, run_ids=[run_a], metric_name="ref_f1")

    # 1a. ReferenceJudge deterministic token F1 against catalog answer:// URI.
    seen_ref: list[dict] = []
    ref_code = ReferenceJudge(
        store,
        run_ids=[run_a, run_b],
        metric_name="ref_f1",
        rubric="Match gold Q4 answer",
        reference_uri=ans_uri,
        catalog=cat,
        runs_root=runs_dir,
        on_assessment=seen_ref.append,
    ).execute_sync()
    assert len(ref_code) == 2 and len(seen_ref) == 2
    assert ref_code[0]["value"] == 1.0
    assert ref_code[0]["metadata"]["reference_uri"] == ans_uri
    assert ref_code[0]["metadata"]["judge_mode"] == "reference"
    assert ref_code[1]["value"] == 0.0

    # 1b. ReferenceJudge LLM mode with inline reference_text.
    llm_ref_spec = AgentSpec(
        name="ref-llm",
        backend="litellm",
        model="openai/gpt-4o-mini",
        prompt="Compare candidate against reference.",
        settings={"mock_response": json.dumps({"score": 0.95, "rationale": "Exact match"})},
    )
    ref_llm = ReferenceJudge(
        store,
        run_ids=[run_a],
        metric_name="ref_llm",
        rubric="Semantic equivalence",
        reference_text="Revenue reached 42 million USD in Q4.",
        judge_spec=llm_ref_spec,
        catalog=cat,
        runs_root=runs_dir,
    ).execute_sync()
    assert len(ref_llm) == 1
    assert ref_llm[0]["source"] == "judge"
    assert ref_llm[0]["value"] == 0.95
    assert "judge_run_id" in ref_llm[0]["metadata"]

    # ReferenceJudge LLM failure raises ProveviError.
    failing_spec = AgentSpec(
        name="fail-judge",
        backend="litellm",
        model="openai/gpt-4o-mini",
        prompt="Fail",
        settings={"mock_error": "boom"},
    )
    with pytest.raises(ProveviError, match="reference judge run"):
        ReferenceJudge(
            store,
            run_ids=[run_a],
            metric_name="ref_fail",
            reference_text="42",
            judge_spec=failing_spec,
            catalog=cat,
            runs_root=runs_dir,
        ).execute_sync()

    # 2. AgenticJudge (with staged candidate bundle + failing case).
    agentic_spec = AgentSpec(
        name="agentic-judge",
        backend="litellm",
        model="openai/gpt-4o-mini",
        prompt="Audit the candidate bundle.",
        tools=[],
        settings={"mock_response": json.dumps({"score": 0.9, "rationale": "Verified"})},
    )
    seen_ag: list[dict] = []
    ag_res = AgenticJudge(
        store,
        run_ids=[run_a],
        metric_name="agentic_audit",
        rubric="Verify groundedness",
        judge_spec=agentic_spec,
        stage_candidate_bundle=False,
        catalog=cat,
        runs_root=runs_dir,
        on_assessment=seen_ag.append,
    ).execute_sync()
    assert len(ag_res) == 1 and len(seen_ag) == 1
    assert ag_res[0]["metadata"]["judge_mode"] == "agentic"
    assert ag_res[0]["metadata"]["tools"] == []
    assert ag_res[0]["metadata"]["tool_calls"] == 0

    # Exercise AgenticJudge pinned_bundle staging + tool_called & corrupt-line counting
    orig_run = store.run
    orig_read_run = store.read_run

    def _run_with_bundle(rid: str):
        r = orig_run(rid)
        return {**r, "pinned_bundle": ans_uri} if r and rid == run_a else r

    class _StubLog:
        def lines(self):
            return ["not-json", '{"type": "tool_called"}']

    store.run = _run_with_bundle  # type: ignore[method-assign]
    store.read_run = lambda _rid: _StubLog()  # type: ignore[method-assign]
    try:
        ag_staged = AgenticJudge(
            store,
            run_ids=[run_a],
            metric_name="agentic_staged",
            rubric="Check bundle",
            judge_spec=agentic_spec,
            stage_candidate_bundle=True,
            catalog=cat,
            runs_root=runs_dir,
        ).execute_sync()
        assert ag_staged[0]["metadata"]["tool_calls"] == 1
    finally:
        store.run = orig_run  # type: ignore[method-assign]
        store.read_run = orig_read_run  # type: ignore[method-assign]

    with pytest.raises(ProveviError, match="agentic judge run"):
        AgenticJudge(
            store,
            run_ids=[run_a],
            metric_name="agentic_fail",
            judge_spec=failing_spec,
            stage_candidate_bundle=False,
            catalog=cat,
            runs_root=runs_dir,
        ).execute_sync()

    # 3. EloJudge validation, deterministic comparator, and LLM pairwise mode.
    with pytest.raises(ProveviError, match="exactly one of comparator or judge_spec"):
        EloJudge(store, run_ids=[run_a, run_b], metric_name="quality")
    with pytest.raises(ProveviError, match="at least two runs"):
        EloJudge(
            store,
            run_ids=[run_a],
            metric_name="quality",
            comparator=lambda a, b, _ra, _rb: ("a", "longer"),
        ).execute_sync()

    seen_votes: list[dict] = []
    elo_code = EloJudge(
        store,
        run_ids=[run_a, run_b],
        metric_name="quality_code",
        comparator=lambda a, b, _ra, _rb: ("a" if len(a) > len(b) else "b", "more complete"),
        catalog=cat,
        runs_root=runs_dir,
        on_assessment=seen_votes.append,
    ).execute_sync()
    assert len(elo_code["votes"]) == 1 and len(seen_votes) == 1
    assert elo_code["votes"][0]["winner"] == "a"
    assert elo_code["ratings"][0]["player"].endswith("/cand-a")

    elo_llm_spec = AgentSpec(
        name="elo-llm",
        backend="litellm",
        model="openai/gpt-4o-mini",
        prompt="Pick the better answer.",
        settings={"mock_response": json.dumps({"winner": "a", "rationale": "Exact revenue figure"})},
    )
    elo_llm = EloJudge(
        store,
        run_ids=[run_a, run_b],
        pairs=[(run_a, run_b)],
        metric_name="quality_llm",
        rubric="Prefer factual precision",
        judge_spec=elo_llm_spec,
        catalog=cat,
        runs_root=runs_dir,
    ).execute_sync()
    assert len(elo_llm["votes"]) == 1
    assert elo_llm["votes"][0]["winner"] == "a"

    with pytest.raises(ProveviError, match="pairwise judge run"):
        EloJudge(
            store,
            run_ids=[run_a, run_b],
            metric_name="quality_fail",
            judge_spec=failing_spec,
            catalog=cat,
            runs_root=runs_dir,
        ).execute_sync()
