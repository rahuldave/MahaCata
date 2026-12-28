"""Tests for provevi v4 evaluation schema, assessments, pairwise Elo, summary rollups and MLflow cost copy."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest

import provevi
from provevi import (
    EvidenceEvent,
    ProveviError,
    RunNotFound,
    SCHEMA_VERSION,
    SqliteStore,
    TelemetryPolicy,
    cohens_kappa,
    compute_elo,
    numeric_score,
    parse_assessment_value,
    percentile,
    shown_at,
    verify_run,
)
from provevi.mlflow_copy import copy_run


def _write_cost_run(
    store: SqliteStore,
    runs_root: Path,
    run_id: str,
    *,
    org: str = "acme",
    domain: str = "risk",
    env: str = "dev",
    actor: str = "alice@example.com",
    agent: str = "analyst",
    model: str = "openai/gpt-4o-mini",
    experiment: str | None = "experiment://acme/risk/dev/qa",
    app: str | None = "app://acme/risk/dev/suite",
    parent_run: str | None = None,
    status: str = "completed",
    started_at: str = "2026-12-06T00:00:00.000000Z",
    ended_at: str = "2026-12-06T00:00:01.500000Z",
    input_tokens: int = 1000,
    output_tokens: int = 200,
    cached_tokens: int = 400,
    reasoning_tokens: int = 50,
    cost_usd: float = 0.00024,
    saved_cache_cost_usd: float = 0.00003,
) -> tuple[Path, str]:
    """Write a valid sealed run with model_called cost/cache/reasoning fields into store."""
    folder = runs_root / run_id
    ev_dir = folder / "evidence"
    out_dir = folder / "output"
    ev_dir.mkdir(parents=True, exist_ok=True)
    out_dir.mkdir(parents=True, exist_ok=True)
    resp = out_dir / "response.txt"
    resp.write_text(f"answer from {agent}", encoding="utf-8")

    writer = store.open_run(run_id, ev_dir)
    prev = None
    seq = 0

    def emit(ev_type: str, time_s: str, data: dict, *, refs: tuple[str, ...] = (), component: str = "RunContext"):
        nonlocal prev, seq
        ev = EvidenceEvent(
            run_id=run_id,
            seq=seq,
            time=time_s,
            type=ev_type,
            component=component,
            actor=actor,
            refs=refs,
            data=data,
            prev=prev,
        )
        line = ev.line()
        writer.append(line)
        prev = provevi.sha256_bytes(line.encode())
        seq += 1
        return ev

    trace_hex = provevi.sha256_bytes(f"trace:{run_id}".encode())[:32]
    root_hex = provevi.sha256_bytes(f"root:{run_id}".encode())[:16]
    span_id = provevi.sha256_bytes(f"model:{run_id}".encode())[:16]

    created_data: dict = {
        "org": org,
        "domain": domain,
        "env": env,
        "agent": agent,
        "mode": "lenient",
        "trace_id": trace_hex,
        "span_id": root_hex,
        "spec": {
            "name": agent,
            "backend": "litellm",
            "model": model,
            "prompt": "Summarize revenue.",
            "instructions": "Be concise.",
            "inputs": [],
            "tools": [],
            "settings": {},
            "limits": {},
            "stream": False,
        },
    }
    if experiment:
        created_data["experiment"] = experiment
        created_data["experiment_pin"] = f"{experiment}?at=commit:abc1234"
        created_data["experiment_sha256"] = "e" * 64
    if app:
        created_data["app"] = app
        created_data["app_sha256"] = "a" * 64
    if parent_run:
        created_data["parent_run"] = parent_run

    emit("run_created", started_at, created_data)
    emit(
        "model_called",
        "2026-12-06T00:00:00.800000Z",
        {
            "trace_id": trace_hex,
            "span_id": span_id,
            "parent_span_id": root_hex,
            "started_at": "2026-12-06T00:00:00.200000Z",
            "model": model,
            "input_tokens": input_tokens,
            "output_tokens": output_tokens,
            "cached_tokens": cached_tokens,
            "reasoning_tokens": reasoning_tokens,
            "cost_usd": cost_usd,
            "saved_cache_cost_usd": saved_cache_cost_usd,
            "finish_reason": "stop",
        },
        component="LiteLLMBackend",
    )
    out_bytes = resp.read_bytes()
    emit(
        "output_artifact_created",
        "2026-12-06T00:00:01.000000Z",
        {"path": "/output/response.txt", "size": len(out_bytes), "sha256": provevi.sha256_bytes(out_bytes)},
        refs=(f"run://{org}/{domain}/{env}/{run_id}/output/response.txt",),
    )
    end_type = f"run_{status}" if status in ("completed", "failed", "cancelled") else "run_completed"
    emit(end_type, ended_at, {"trace_id": trace_hex, "span_id": root_hex})
    writer.seal({"run_id": run_id, "events": seq, "last": prev, "mode": "lenient", "complete": True, "payloads": []})
    return folder, span_id


def test_evals_statistics_helpers() -> None:
    assert parse_assessment_value(None) is None
    assert parse_assessment_value("0.85") == 0.85
    assert parse_assessment_value("not-json") == "not-json"

    assert numeric_score(True) == 1.0
    assert numeric_score(False) == 0.0
    assert numeric_score(4, scale_min=1.0, scale_max=5.0) == 0.75
    assert numeric_score(2.0, scale_min=1.0, scale_max=1.0) == 1.0
    assert numeric_score(float("nan")) is None
    assert numeric_score("PASS") == 1.0
    assert numeric_score("no") == 0.0
    assert numeric_score("0.4") == 0.4
    assert numeric_score("unknown") is None
    assert numeric_score({"a": 1}) is None

    assert percentile([], 50.0) is None
    assert percentile([42.0], 95.0) == 42.0
    assert percentile([10.0, 20.0, 30.0, 40.0], 50.0) == 25.0
    assert percentile([10.0, 20.0, 30.0, 40.0], 0.0) == 10.0
    assert percentile([10.0, 20.0, 30.0, 40.0], 100.0) == 40.0

    assert cohens_kappa([])["kappa"] is None
    assert cohens_kappa([("pass", "pass"), ("pass", "pass")])["kappa"] == 1.0
    # Degenerate zero-denominator with non-perfect agreement returns 0.0
    assert cohens_kappa([("a", "b")])["kappa"] == 0.0
    k_res = cohens_kappa([("pass", "pass"), ("pass", "pass"), ("fail", "fail"), ("pass", "fail")])
    assert k_res["n"] == 4 and 0.0 < k_res["kappa"] < 1.0
    assert k_res["confusion_matrix"]["pass"]["fail"] == 1

    elo = compute_elo(
        [
            {"player_a": "m1", "player_b": "m2", "winner": "a"},
            {"player_a": "m1", "player_b": "m2", "winner": "b"},
            {"player_a": "m1", "player_b": "m2", "winner": "tie"},
            {"player_a": "m1", "player_b": "m2", "winner": "both_bad"},
            {"player_a": "m1", "player_b": "m1", "winner": "a"},  # ignored
            {"player_a": "m1", "player_b": "m2", "winner": "invalid"},  # ignored
        ]
    )
    assert len(elo) == 2 and all(r["matches"] == 4 for r in elo)
    assert sum(r["both_bad"] for r in elo) == 2


def test_sqlite_v4_assessments_pairwise_elo_summary_and_mlflow(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    db_path = tmp_path / "evidence.db"
    runs_root = tmp_path / "runs"
    store = SqliteStore(db_path)
    assert SCHEMA_VERSION == 10

    # Empty store summary & elo return clean defaults.
    empty_sum = store.summary()
    assert empty_sum["total_runs"] == 0 and empty_sum["by_group"] == []
    assert store.elo_ratings() == []

    f1, s1 = _write_cost_run(
        store,
        runs_root,
        "run-20261206T000001Z-aaaaaaaa",
        agent="setup-fast",
        model="openai/gpt-4o-mini",
        started_at="2026-12-06T00:00:00.000000Z",
        ended_at="2026-12-06T00:00:01.000000Z",
        cost_usd=0.0002,
        saved_cache_cost_usd=0.00005,
    )
    f2, _s2 = _write_cost_run(
        store,
        runs_root,
        "run-20261206T000002Z-bbbbbbbb",
        agent="setup-strong",
        model="anthropic/claude-sonnet-4",
        parent_run="run-20261206T000001Z-aaaaaaaa",
        started_at="2026-12-06T00:00:02.000000Z",
        ended_at="2026-12-06T00:00:04.000000Z",
        cost_usd=0.005,
        saved_cache_cost_usd=0.0004,
    )
    _f3, _s3 = _write_cost_run(
        store,
        runs_root,
        "run-20261206T000003Z-cccccccc",
        agent="setup-strong",
        model="anthropic/claude-sonnet-4",
        status="failed",
        started_at="2026-12-06T00:00:05.000000Z",
        ended_at="bad-timestamp",
        cost_usd=0.001,
    )

    assert store.child_runs("run-20261206T000001Z-aaaaaaaa") == ["run-20261206T000002Z-bbbbbbbb"]

    # Record run and span assessments with and without metadata, plus validation checks.
    a1 = store.record_assessment(
        target_kind="run",
        target_id="run-20261206T000001Z-aaaaaaaa",
        name="accuracy",
        value=0.8,
        rationale="mostly right",
        source="human",
        created_by="alice@example.com",
        metadata={"scale_min": 0.0, "scale_max": 1.0},
    )
    store.record_assessment(
        target_kind="run",
        target_id="run-20261206T000001Z-aaaaaaaa",
        name="accuracy",
        value=0.8,
        rationale="judge agrees",
        source="judge",
        created_by="gpt-4o",
        metadata={"judge_run_id": "run-judge-1", "scale_min": 0.0, "scale_max": 1.0},
    )
    store.record_assessment(
        target_kind="run",
        target_id="run-20261206T000002Z-bbbbbbbb",
        name="accuracy",
        value=5,
        source="human",
        created_by="alice@example.com",
        metadata={"scale_min": 1.0, "scale_max": 5.0},
    )
    store.record_assessment(
        target_kind="run",
        target_id="run-20261206T000002Z-bbbbbbbb",
        name="accuracy",
        value=4,
        source="judge",
        created_by="gpt-4o",
        metadata={"scale_min": 1.0, "scale_max": 5.0},
    )
    a_span = store.record_assessment(
        target_kind="span",
        target_id=s1,
        name="grounded",
        value=True,
        source="code",
        created_by="rule-check",
    )
    assert a1["id"].startswith("asmt-") and a_span["metadata"] == {}

    # Query filters
    assert len(store.assessments(run_id="run-20261206T000001Z-aaaaaaaa")) == 3
    assert len(store.assessments(target_kind="span", target_id=s1, name="grounded", source="code")) == 1
    assert len(store.assessments(experiment="experiment://acme/risk/dev/qa")) == 5

    # Delete assessment
    assert store.delete_assessment(a_span["id"]) is True
    assert store.delete_assessment("asmt-missing") is False

    # Reject non-finite float values in assessment value or metadata
    with pytest.raises(ProveviError, match="non-finite"):
        store.record_assessment(
            target_kind="run", target_id="run-20261206T000001Z-aaaaaaaa", name="m", value=float("nan")
        )
    with pytest.raises(ProveviError, match="non-finite"):
        store.record_assessment(
            target_kind="run", target_id="run-20261206T000001Z-aaaaaaaa", name="m", value=[float("inf")]
        )
    with pytest.raises(ProveviError, match="non-finite"):
        store.record_assessment(
            target_kind="run",
            target_id="run-20261206T000001Z-aaaaaaaa",
            name="m",
            value=1.0,
            metadata={"bad": float("nan")},
        )

    # Record None-valued assessment (skipped in agreement), bool/string equivalence & bool scale bound
    store.record_assessment(
        target_kind="run",
        target_id="run-20261206T000001Z-aaaaaaaa",
        name="nullable_metric",
        value=None,
        source="human",
    )
    store.record_assessment(
        target_kind="run",
        target_id="run-20261206T000001Z-aaaaaaaa",
        name="bool_metric",
        value=True,
        source="human",
        metadata={"scale_min": False, "scale_max": True},
    )
    store.record_assessment(
        target_kind="run",
        target_id="run-20261206T000001Z-aaaaaaaa",
        name="bool_metric",
        value="TRUE",
        source="judge",
    )
    store.record_assessment(
        target_kind="run",
        target_id="run-20261206T000002Z-bbbbbbbb",
        name="bool_metric",
        value="pass",
        source="human",
    )
    store.record_assessment(
        target_kind="run",
        target_id="run-20261206T000002Z-bbbbbbbb",
        name="bool_metric",
        value="pass",
        source="judge",
    )

    # Validation errors on record_assessment
    with pytest.raises(ProveviError, match="target_kind"):
        store.record_assessment(target_kind="other", target_id="r1", name="m", value=1)
    with pytest.raises(ProveviError, match="target_id"):
        store.record_assessment(target_kind="run", target_id="", name="m", value=1)
    with pytest.raises(ProveviError, match="assessment name"):
        store.record_assessment(target_kind="run", target_id="r1", name="", value=1)
    with pytest.raises(ProveviError, match="source"):
        store.record_assessment(target_kind="run", target_id="r1", name="m", value=1, source="bogus")
    with pytest.raises(ProveviError, match="metadata"):
        store.record_assessment(target_kind="run", target_id="r1", name="m", value=1, metadata="bad")  # type: ignore[arg-type]
    with pytest.raises(RunNotFound):
        store.record_assessment(target_kind="run", target_id="run-missing", name="m", value=1)
    with pytest.raises(ProveviError, match="no span"):
        store.record_assessment(target_kind="span", target_id="span-missing", name="m", value=1)

    # Pairwise votes & Elo ratings
    v1 = store.record_pairwise(
        question_key="q1",
        run_a="run-20261206T000001Z-aaaaaaaa",
        run_b="run-20261206T000002Z-bbbbbbbb",
        winner="b",
        rationale="clearer citations",
        created_by="alice@example.com",
    )
    assert v1["id"].startswith("pair-") and v1["experiment_id"] == "acme/risk/dev/qa"
    assert (
        len(store.pairwise_votes(experiment="experiment://acme/risk/dev/qa", question_key="q1", run_id=v1["run_a"]))
        == 1
    )

    elo_agent = store.elo_ratings(experiment="experiment://acme/risk/dev/qa", group_by="agent")
    assert elo_agent[0]["player"] == "acme/risk/dev/setup-strong" and elo_agent[0]["rating"] > 1500.0
    elo_model = store.elo_ratings(group_by="model")
    assert elo_model[0]["player"] == "anthropic/claude-sonnet-4"
    elo_run = store.elo_ratings(group_by="run")
    assert elo_run[0]["player"] == "run-20261206T000002Z-bbbbbbbb"

    with pytest.raises(ProveviError, match="group_by"):
        store.elo_ratings(group_by="invalid")
    with pytest.raises(ProveviError, match="question_key"):
        store.record_pairwise(question_key="", run_a=v1["run_a"], run_b=v1["run_b"], winner="a")
    with pytest.raises(ProveviError, match="winner"):
        store.record_pairwise(question_key="q1", run_a=v1["run_a"], run_b=v1["run_b"], winner="nope")
    with pytest.raises(ProveviError, match="distinct"):
        store.record_pairwise(question_key="q1", run_a=v1["run_a"], run_b=v1["run_a"], winner="a")
    with pytest.raises(RunNotFound):
        store.record_pairwise(question_key="q1", run_a="run-missing", run_b=v1["run_b"], winner="a")
    with pytest.raises(RunNotFound):
        store.record_pairwise(question_key="q1", run_a=v1["run_a"], run_b="run-missing", winner="a")

    # Summary rollups with filters, cost, tokens, latency p50/p95 and Cohen's kappa
    # Also verify tz-naive started_at / tz-aware ended_at does not crash _duration_ms.
    _f_naive, _ = _write_cost_run(
        store,
        runs_root,
        "run-20261206T000005Z-eeeeeeee",
        agent="setup-fast",
        started_at="2026-12-06T00:00:00.000000",
        ended_at="2026-12-06T00:00:01.000000Z",
        cost_usd=0.0,
        saved_cache_cost_usd=0.0,
        cached_tokens=0,
        reasoning_tokens=0,
    )
    summ = store.summary(
        org="acme",
        domain="risk",
        env="dev",
        app="app://acme/risk/dev/suite",
        experiment="experiment://acme/risk/dev/qa",
        actor="alice@example.com",
    )
    assert summ["total_runs"] == 4
    assert summ["status_counts"] == {"completed": 3, "failed": 1}
    assert summ["tokens"]["cached_tokens"] == 1200 and summ["tokens"]["reasoning_tokens"] == 150
    assert summ["cost"]["total_cost_usd"] == pytest.approx(0.0062)
    assert summ["latency_ms"]["count"] == 3 and summ["latency_ms"]["p50"] == 1000.0
    assert len(summ["by_group"]) == 2
    assert summ["agreement"]["accuracy"]["n"] == 2
    assert summ["agreement"]["bool_metric"]["kappa"] == 1.0
    assert "nullable_metric" not in summ["agreement"]

    # Immutable run evidence still verifies cleanly after assessments & pairwise writes!
    assert provevi.verify(f1 / "evidence", "run-20261206T000001Z-aaaaaaaa") == []
    assert provevi.verify(store.read_run("run-20261206T000001Z-aaaaaaaa"), "run-20261206T000001Z-aaaaaaaa") == []
    assert provevi.verify_outputs(f1) == []
    f_plain, _ = _write_cost_run(
        store,
        runs_root,
        "run-20261206T000004Z-dddddddd",
        agent="setup-plain",
        experiment=None,
        app=None,
        started_at="2026-12-06T00:00:00.000000",
        ended_at="2026-12-06T00:00:02.000000",
    )
    store.record_assessment(target_kind="run", target_id="run-20261206T000004Z-dddddddd", name="ok", value=True)
    assert verify_run(f_plain, store=store).ok is True
    # Cover naive timestamps and missing ended_at in summary latency calculation.
    store._execute_write(
        [("UPDATE provevi_runs SET ended_at = NULL WHERE run_id = ?", ("run-20261206T000003Z-cccccccc",))]
    )
    summ_all = store.summary(org="acme")
    assert summ_all["latency_ms"]["count"] == 4

    # Read-only store refuses writes cleanly.
    ro = SqliteStore(db_path, create=False)
    with pytest.raises(ProveviError, match="read-only"):
        ro.record_assessment(target_kind="run", target_id=v1["run_a"], name="x", value=1)

    # _execute_write surfaces sqlite connect/write errors as ProveviError and re-raises non-sqlite errors.
    with pytest.raises(ProveviError, match="cannot write"):
        store._execute_write([("INSERT INTO nonexistent_table VALUES (?)", (1,))])
    with pytest.raises(TypeError):
        store._execute_write([(123, ())])  # type: ignore[list-item]
    with monkeypatch.context() as mp:
        mp.setattr("provevi.sqlite.connect", lambda _p: (_ for _ in ()).throw(sqlite3.OperationalError("locked")))
        with pytest.raises(ProveviError, match="cannot open"):
            store._execute_write([("SELECT 1", ())])

    # live.shown_at exposes cost/cache/reasoning at usage & bodies, hides at names, and preserves usage JSON strings.
    model_ev = next(
        EvidenceEvent.from_line(line)
        for line in store.read_run(v1["run_a"]).lines()
        if json.loads(line)["type"] == "model_called"
    )
    at_names = shown_at(model_ev, "names")
    at_usage = shown_at(model_ev, "usage")
    assert at_names is not None and "cost_usd" not in at_names["data"] and "cached_tokens" not in at_names["data"]
    assert at_usage is not None and at_usage["data"]["cost_usd"] == 0.0002 and at_usage["data"]["cached_tokens"] == 400
    span_ev = EvidenceEvent(
        run_id="r1",
        seq=1,
        time="2026-12-06T00:00:00Z",
        type="span_recorded",
        component="otel",
        actor="a",
        data={
            "name": "chat",
            "attributes": {
                "mlflow.llm.cost": '{"total_cost": 0.001}',
                "gen_ai.usage.cost": {"total_cost": 0.002},
                "gen_ai.usage.secret_dict": {"sk-12345678901234567890": 1},
                "gen_ai.usage.secret_url": '{"https://user:pw@host/x": 1}',
                "gen_ai.usage.secret_key": '{"sk-12345678901234567890": 1}',
                "gen_ai.usage.secret_path": '{"/etc/passwd": 1}',
                "gen_ai.usage.bad_nan_str": '{"cost": NaN}',
                "gen_ai.usage.bad_nan_dict": {"cost": float("nan")},
                "gen_ai.usage.bad_inf_dict": {"cost": float("inf")},
            },
        },
    )
    span_usage = shown_at(span_ev, "usage")
    assert span_usage is not None
    assert span_usage["data"]["attributes"] == {
        "mlflow.llm.cost": '{"total_cost": 0.001}',
        "gen_ai.usage.cost": {"total_cost": 0.002},
    }
    nan_model_ev = EvidenceEvent(
        run_id="r1",
        seq=2,
        time="2026-12-06T00:00:00Z",
        type="model_called",
        component="llm",
        actor="a",
        data={"model": "openai/gpt-4o-mini", "cost_usd": float("nan"), "input_tokens": 5},
    )
    nan_usage = shown_at(nan_model_ev, "usage")
    assert nan_usage is not None and "cost_usd" not in nan_usage["data"] and nan_usage["data"]["input_tokens"] == 5

    # mlflow_copy logs cost_usd (mlflow.llm.cost dict), saved_cache_cost_usd, cached_tokens, reasoning_tokens at usage
    # AND maps source="judge" to LLM_JUDGE without double-encoding llm_cost!
    ml_uri = f"sqlite:///{tmp_path / 'mlflow.db'}"
    pol = TelemetryPolicy.from_dict(
        {"version": 1, "destinations": {"ml": {"kind": "mlflow", "endpoint": ml_uri, "receives": "usage"}}}
    )
    copied = copy_run(store, v1["run_a"], pol, environ={"MLFLOW_TRACKING_URI": ml_uri}, folder=f1 / "evidence")
    assert copied.mlflow_run_id and copied.spans >= 2 and copied.assessments >= 2

    import mlflow

    ml_client = mlflow.MlflowClient(tracking_uri=ml_uri)
    trace = ml_client.get_trace(copied.trace_id)
    assert trace is not None
    cost_spans = [s for s in trace.data.spans if s.attributes.get("mlflow.llm.cost") is not None]
    assert len(cost_spans) == 1 and cost_spans[0].attributes["mlflow.llm.cost"] == {"total_cost": 0.0002}
    judge_asmts = [a for a in trace.info.assessments if a.source.source_type == "LLM_JUDGE"]
    assert len(judge_asmts) >= 1

    # Re-open SQLite DB directly to confirm metrics & spans.total_cost were persisted in MLflow.
    ml_conn = sqlite3.connect(str(tmp_path / "mlflow.db"))
    try:
        metric_keys = {
            r[0] for r in ml_conn.execute("SELECT key FROM metrics WHERE run_uuid = ?", (copied.mlflow_run_id,))
        }
        span_costs = [
            r[0]
            for r in ml_conn.execute("SELECT total_cost FROM spans WHERE trace_id = ?", (copied.trace_id,))
            if r[0] is not None
        ]
    finally:
        ml_conn.close()
    assert {"cost_usd", "saved_cache_cost_usd", "cached_tokens", "reasoning_tokens"} <= metric_keys
    assert span_costs == [pytest.approx(0.0002)]


def test_prove_eval_cli_commands(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    from provevi.cli import main as prove_main

    db_path = tmp_path / "cli_evals.db"
    db_uri = f"sqlite:///{db_path}"
    runs_root = tmp_path / "runs"
    store = SqliteStore(db_path)
    _write_cost_run(store, runs_root, "run-20261206T000010Z-11111111", agent="setup-a", model="openai/gpt-4o-mini")
    _write_cost_run(
        store, runs_root, "run-20261206T000011Z-22222222", agent="setup-b", model="anthropic/claude-sonnet-4"
    )

    # assess add (text + JSON) & list (text + JSON) & delete (text + JSON + missing)
    assert (
        prove_main(
            [
                "--store",
                db_uri,
                "assess",
                "add",
                "run-20261206T000010Z-11111111",
                "--name",
                "accuracy",
                "--value",
                "0.9",
                "--scale-min",
                "0",
                "--scale-max",
                "1",
                "--rubric",
                "exact match",
                "--rationale",
                "good",
                "--created-by",
                "alice@example.com",
                "--json",
            ]
        )
        == 0
    )
    a1 = json.loads(capsys.readouterr().out)
    assert a1["value"] == 0.9 and a1["metadata"]["rubric"] == "exact match"

    assert (
        prove_main(
            [
                "--store",
                db_uri,
                "assess",
                "add",
                "run-20261206T000010Z-11111111",
                "--name",
                "accuracy",
                "--value",
                "0.9",
                "--source",
                "judge",
                "--created-by",
                "gpt-4o",
            ]
        )
        == 0
    )
    assert "accuracy=0.9" in capsys.readouterr().out

    assert prove_main(["--store", db_uri, "assess", "list", "--run", "run-20261206T000010Z-11111111"]) == 0
    assert "accuracy=0.9" in capsys.readouterr().out
    assert prove_main(["--store", db_uri, "assess", "list", "--json"]) == 0
    assert len(json.loads(capsys.readouterr().out)) == 2

    # pairwise add (text + JSON) & list (text + JSON)
    assert (
        prove_main(
            [
                "--store",
                db_uri,
                "pairwise",
                "add",
                "run-20261206T000010Z-11111111",
                "run-20261206T000011Z-22222222",
                "--winner",
                "a",
                "--experiment",
                "experiment://acme/risk/dev/qa",
                "--question",
                "q1",
                "--rationale",
                "clearer",
                "--created-by",
                "alice@example.com",
                "--json",
            ]
        )
        == 0
    )
    v1 = json.loads(capsys.readouterr().out)
    assert v1["winner"] == "a"

    assert (
        prove_main(
            [
                "--store",
                db_uri,
                "pairwise",
                "add",
                "run-20261206T000010Z-11111111",
                "run-20261206T000011Z-22222222",
                "--winner",
                "tie",
                "--question",
                "q2",
            ]
        )
        == 0
    )
    assert "winner=tie" in capsys.readouterr().out

    assert prove_main(["--store", db_uri, "pairwise", "list"]) == 0
    assert "q=q1" in capsys.readouterr().out
    assert prove_main(["--store", db_uri, "pairwise", "list", "--json"]) == 0
    assert len(json.loads(capsys.readouterr().out)) == 2

    # elo (text + JSON)
    assert prove_main(["--store", db_uri, "elo", "--group-by", "agent"]) == 0
    assert "rating=" in capsys.readouterr().out
    assert prove_main(["--store", db_uri, "elo", "--group-by", "model", "--json"]) == 0
    assert len(json.loads(capsys.readouterr().out)) == 2

    # summary (text + JSON)
    assert prove_main(["--store", db_uri, "summary", "--org", "acme"]) == 0
    out_sum = capsys.readouterr().out
    assert "runs: 2" in out_sum and "agreement accuracy:" in out_sum
    assert prove_main(["--store", db_uri, "summary", "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["total_runs"] == 2

    # assess delete (JSON + text + missing error + missing --store + file store error)
    assert prove_main(["--store", db_uri, "assess", "delete", a1["id"], "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["deleted"] is True
    rem = store.assessments()[0]["id"]
    assert prove_main(["--store", db_uri, "assess", "delete", rem]) == 0
    assert f"deleted {rem}" in capsys.readouterr().out
    assert prove_main(["--store", db_uri, "assess", "delete", "asmt-missing"]) == 1
    assert prove_main(["assess", "add", "run-20261206T000010Z-11111111", "--name", "m", "--value", "1"]) == 1
    assert (
        prove_main(["--store", "file", "assess", "add", "run-20261206T000010Z-11111111", "--name", "m", "--value", "1"])
        == 1
    )


def test_sqlite_v5_dag_run_kind_depends_on_and_v4_migration(tmp_path: Path) -> None:
    import sqlite3

    from provevi import sha256_bytes
    from provevi.sqlite import MIGRATIONS, connect, schema_version

    # Build a v4 database directly and verify automatic migration to v5
    db_path = tmp_path / "v4.db"
    conn = connect(db_path)
    for v in (1, 2, 3, 4):
        for stmt in MIGRATIONS[v]:
            stmt(conn) if callable(stmt) else conn.execute(stmt)
        conn.execute("INSERT OR REPLACE INTO provevi_meta VALUES ('schema_version', ?)", (str(v),))
    dag_ev = EvidenceEvent(
        run_id="run-20261207T000000Z-dddddddd",
        seq=0,
        time="2026-12-07T00:00:00.000000Z",
        type="run_created",
        component="provrun",
        actor="alice@example.com",
        data={"org": "acme", "domain": "risk", "env": "dev", "agent": "dag-coord", "run_kind": "dag"},
    )
    conn.execute(
        "INSERT INTO provevi_runs (run_id, org, domain, env, actor, status, started_at, folder) "
        "VALUES (?, 'acme', 'risk', 'dev', 'alice@example.com', 'completed', ?, ?)",
        (dag_ev.run_id, dag_ev.time, str(tmp_path / "dag" / "evidence")),
    )
    conn.execute(
        "INSERT INTO provevi_events VALUES (?, 0, ?, ?, 'run_created', 'provrun', 'alice@example.com', "
        "?, NULL, 'high', NULL, NULL, NULL)",
        (dag_ev.run_id, dag_ev.line(), dag_ev.time, json.dumps(dag_ev.data)),
    )
    # Also insert one corrupt line to cover migration tolerance
    conn.execute(
        "INSERT INTO provevi_events VALUES ('run-corrupt', 0, 'not-json', ?, 'run_created', 'provrun', "
        "'a', '{}', NULL, 'high', NULL, NULL, NULL)",
        (dag_ev.time,),
    )
    conn.close()

    store = SqliteStore(db_path)
    assert schema_version(sqlite3.connect(db_path)) == SCHEMA_VERSION
    dag_row = store.run("run-20261207T000000Z-dddddddd")
    assert dag_row is not None and dag_row["run_kind"] == "dag" and dag_row["depends_on_runs"] == []

    # Now write a fresh DAG coordinator run + two leaf child runs with depends_on_runs
    runs_root = tmp_path / "runs"
    dag_id = "run-20261207T000001Z-00000001"
    dag_ev_dir = runs_root / dag_id / "evidence"
    w_dag = store.open_run(dag_id, dag_ev_dir)
    e0 = EvidenceEvent(
        run_id=dag_id,
        seq=0,
        time="2026-12-07T00:00:01.000000Z",
        type="run_created",
        component="provrun",
        actor="alice@example.com",
        data={
            "org": "acme",
            "domain": "risk",
            "env": "dev",
            "agent": "sweep-dag",
            "run_kind": "dag",
            "spec": {"name": "sweep-dag", "backend": "dag", "model": "dag"},
        },
    )
    e1 = EvidenceEvent(
        run_id=dag_id,
        seq=1,
        time="2026-12-07T00:00:05.000000Z",
        type="run_completed",
        component="provrun",
        actor="alice@example.com",
        prev=sha256_bytes(e0.line().encode()),
    )
    w_dag.append(e0.line())
    w_dag.append(e1.line())
    w_dag.seal(
        {"run_id": dag_id, "events": 2, "last": sha256_bytes(e1.line().encode()), "payloads": [], "complete": True}
    )

    child1 = f"{dag_id}.fast.q1"
    child2 = f"{dag_id}.fast.q2"
    _write_cost_run(store, runs_root, child1, agent="fast", parent_run=dag_id)

    c2_dir = runs_root / child2 / "evidence"
    w_c2 = store.open_run(child2, c2_dir)
    c0 = EvidenceEvent(
        run_id=child2,
        seq=0,
        time="2026-12-07T00:00:03.000000Z",
        type="run_created",
        component="provrun",
        actor="alice@example.com",
        data={
            "org": "acme",
            "domain": "risk",
            "env": "dev",
            "agent": "fast",
            "parent_run": dag_id,
            "run_kind": "agent",
            "depends_on_runs": [child1],
            "spec": {"name": "fast", "backend": "litellm", "model": "openai/gpt-4o-mini"},
        },
    )
    c1 = EvidenceEvent(
        run_id=child2,
        seq=1,
        time="2026-12-07T00:00:04.000000Z",
        type="run_completed",
        component="provrun",
        actor="alice@example.com",
        prev=sha256_bytes(c0.line().encode()),
    )
    w_c2.append(c0.line())
    w_c2.append(c1.line())
    w_c2.seal(
        {"run_id": child2, "events": 2, "last": sha256_bytes(c1.line().encode()), "payloads": [], "complete": True}
    )

    assert store.child_runs(dag_id) == [child1, child2]
    row_c2 = store.run(child2)
    assert row_c2 is not None and row_c2["run_kind"] == "agent" and row_c2["depends_on_runs"] == [child1]
    assert verify_run(runs_root / dag_id, store=store).ok
    assert verify_run(runs_root / child2, store=store).ok

    # DAG coordinator runs stay excluded from summary() and refused in record_pairwise()
    summary = store.summary(org="acme")
    assert summary["total_runs"] == 2
    with pytest.raises(ProveviError, match="DAG coordinator"):
        store.record_pairwise(question_key="q1", run_a=dag_id, run_b=child1, winner="a")
    with pytest.raises(ProveviError, match="DAG coordinator"):
        store.record_pairwise(question_key="q1", run_a=child1, run_b=dag_id, winner="b")


def test_catalog_first_bundle_read_and_verify_without_local_runs_root(tmp_path: Path) -> None:
    import shutil

    from provcat import Catalog
    from provcat.stores import register_driver
    from provcat.stores.objects import ObjectStore
    from provevi import EvidenceError, read_bundle_file, sha256_bytes

    @register_driver
    class InMemObjStore(ObjectStore):
        driver = "provevi_memobj"
        buckets: dict = {}

        def __init__(self, *a, **kw):
            super().__init__(*a, **kw)
            self.n = 0

        def locate(self, uri):
            if uri.selector is not None:
                self._selector(uri)
            return uri.authority, uri.path

        def _current(self, bucket):
            return {k: v[-1] for k, v in self.buckets.get(bucket, {}).items() if v[-1][1] is not None}

        def _head(self, uri, bucket, key):
            cur = self._current(bucket).get(key)
            if cur is None:
                from provcat import NotFound

                raise NotFound(f"{uri}: missing")
            return len(cur[1]), cur[0]

        def _pages(self, uri, bucket, prefix, delimiter, limit=None):
            folders, objs = set(), []
            for k, (vid, data) in sorted(self._current(bucket).items()):
                if not k.startswith(prefix):
                    continue
                rest = k[len(prefix) :]
                if delimiter and "/" in rest:
                    folders.add(prefix + rest.split("/")[0] + "/")
                else:
                    objs.append((k, len(data), vid))
            yield sorted(folders), objs

        def _get(self, uri, bucket, key, out):
            _, vid = self._head(uri, bucket, key)
            out.write(self._current(bucket)[key][1])
            return vid

        def _put(self, uri, bucket, key, src):
            self.n += 1
            vid = f"v{self.n}"
            self.buckets.setdefault(bucket, {}).setdefault(key, []).append((vid, src.read_bytes()))
            return vid

        def _delete(self, uri, bucket, key):
            self._head(uri, bucket, key)
            self.n += 1
            self.buckets[bucket][key].append((f"v{self.n}", None))

        def _version_of(self, uri, bucket, key):
            return self._head(uri, bucket, key)[1]

        def _history(self, uri, bucket, prefix):
            out = []
            for k, vers in self.buckets.get(bucket, {}).items():
                if k.startswith(prefix):
                    for i, (vid, data) in enumerate(vers):
                        out.append((k, vid, None if data is None else len(data), i == len(vers) - 1))
            return out

        def _head_version(self, uri, bucket, key, version):
            for vid, data in self.buckets.get(bucket, {}).get(key, []):
                if vid == version and data is not None:
                    return len(data)
            from provcat import NotFound

            raise NotFound(f"{uri}: missing version")

        def _get_version(self, uri, bucket, key, version, out):
            for vid, data in self.buckets.get(bucket, {}).get(key, []):
                if vid == version and data is not None:
                    out.write(data)
                    return
            from provcat import NotFound

            raise NotFound(f"{uri}: missing version")

        def _create(self, uri, bucket, key, src):
            from provcat.stores.objects import Exists

            if key in self._current(bucket):
                raise Exists(f"{uri}: exists")
            self._put(uri, bucket, key, src)

    InMemObjStore.buckets = {}
    cat = Catalog(
        {
            "stores": {"obj": {"driver": "provevi_memobj"}},
            "schemes": {
                "run": {
                    "parts": ["org", "domain", "env", "run_id"],
                    "rest": "path",
                    "target": "obj://runs/{org}/{domain}/{env}/{run_id}/{path}",
                }
            },
        },
        cache_root=tmp_path / "cache",
    )

    db_path = tmp_path / "evidence.db"
    runs_root = tmp_path / "runs"
    store = SqliteStore(db_path)
    run_id = "run-20261207T000010Z-cafebabe"
    run_dir = runs_root / run_id
    out_dir = run_dir / "output"
    out_dir.mkdir(parents=True)
    resp_bytes = b"# Answer\nRevenue grew 14%.\n"
    (out_dir / "response.txt").write_bytes(resp_bytes)
    resp_sha = sha256_bytes(resp_bytes)

    writer = store.open_run(run_id, run_dir / "evidence")
    p_sha = writer.put_payload(b'{"prompt": "hi"}')
    ev0 = EvidenceEvent(
        run_id=run_id,
        seq=0,
        time="2026-12-07T00:00:10.000000Z",
        type="run_created",
        component="provrun",
        actor="alice@example.com",
        data={"org": "acme", "domain": "risk", "env": "dev", "agent": "analyst"},
        payload=p_sha,
    )
    ev1 = EvidenceEvent(
        run_id=run_id,
        seq=1,
        time="2026-12-07T00:00:11.000000Z",
        type="output_artifact_created",
        component="provrun",
        actor="alice@example.com",
        data={"sha256": resp_sha, "size": len(resp_bytes)},
        refs=[f"run://acme/risk/dev/{run_id}/output/response.txt"],
        prev=sha256_bytes(ev0.line().encode()),
    )
    ev2 = EvidenceEvent(
        run_id=run_id,
        seq=2,
        time="2026-12-07T00:00:12.000000Z",
        type="run_completed",
        component="provrun",
        actor="alice@example.com",
        prev=sha256_bytes(ev1.line().encode()),
    )
    for ev in (ev0, ev1, ev2):
        writer.append(ev.line())
    writer.seal(
        {
            "run_id": run_id,
            "events": 3,
            "last": sha256_bytes(ev2.line().encode()),
            "payloads": [p_sha],
            "complete": True,
        }
    )

    bundle_uri = f"run://acme/risk/dev/{run_id}"
    fs = cat.fs(register=False)
    fs.put(run_dir, bundle_uri, recursive=True)
    pinned_bundle = fs.commit(bundle_uri, "seal run")
    writer.record_bundle(bundle_uri, pinned_bundle)

    # Delete local runs_root completely so verification MUST use catalog.fs()
    shutil.rmtree(runs_root)
    assert not run_dir.exists()

    assert read_bundle_file(cat, pinned_bundle, "output/response.txt") == resp_bytes
    assert read_bundle_file(cat, pinned_bundle, "output/missing.txt") is None
    with pytest.raises(EvidenceError, match="must not be empty"):
        read_bundle_file(cat, pinned_bundle, "")
    with pytest.raises(EvidenceError, match="invalid relative"):
        read_bundle_file(cat, pinned_bundle, "../secret")
    with pytest.raises(EvidenceError, match="invalid bundle URI"):
        read_bundle_file(cat, "not-a-uri", "output/response.txt")

    # Verify using store's recorded pinned_bundle + catalog callable
    res = verify_run(run_dir, catalog=lambda: cat, store=store, require_bundle=True)
    assert res.ok, res.problems
    assert res.pinned == pinned_bundle

    # Mismatched bundle URI vs store.pinned_bundle is flagged
    other_pinned = (
        fs.commit(bundle_uri + "/sub", "other")
        if False
        else pinned_bundle[:-1] + ("0" if pinned_bundle[-1] != "0" else "1")
    )
    bad_fetch = verify_run(run_dir, catalog=cat, bundle=other_pinned, store=store, require_bundle=True)
    assert not bad_fetch.ok

    # Unpinned or invalid bundle URI is rejected cleanly without raising
    unpinned_chk = verify_run(run_dir, catalog=cat, bundle=bundle_uri, require_bundle=True)
    assert not unpinned_chk.ok and "not pinned" in unpinned_chk.problems[0]
    bad_uri_chk = verify_run(run_dir, catalog=cat, bundle="not-a-uri", require_bundle=True)
    assert not bad_uri_chk.ok and "not a catalog URI" in bad_uri_chk.problems[0]

    # Store pinned_bundle mismatch when fetching another valid commit
    other_dir = tmp_path / "other"
    other_dir.mkdir()
    fs.put(tmp_path / "evidence.db", f"{bundle_uri}/extra.bin")
    pinned2 = fs.commit(bundle_uri, "second commit")
    # Update store to point to pinned2 while verifying pinned_bundle (valid evidence, different pin)
    store.open_run  # ensure store stays valid
    conn = sqlite3.connect(db_path)
    conn.execute("UPDATE provevi_runs SET pinned_bundle = ? WHERE run_id = ?", (pinned2, run_id))
    conn.commit()
    conn.close()
    mismatch_chk = verify_run(run_dir, catalog=cat, bundle=pinned_bundle, store=store, require_bundle=True)
    assert not mismatch_chk.ok and any("differs from the verified bundle" in p for p in mismatch_chk.problems)


def test_run_model_name_elo_ratings_from_votes_and_summarize_eval_runs(tmp_path: Path) -> None:
    from provevi import (
        elo_ratings_from_votes,
        run_model_name,
        summarize_eval_runs,
    )

    store = SqliteStore(tmp_path / "helpers.db")
    runs_root = tmp_path / "runs"

    # Empty rows returns zeroed summary structure.
    empty = summarize_eval_runs(store, [])
    assert empty["total_runs"] == 0 and empty["by_group"] == [] and empty["agreement"] == {}

    # 1. Run with model in run_created.spec.model
    rid_spec = "run-20261209T000001Z-11111111"
    _write_cost_run(
        store,
        runs_root,
        rid_spec,
        agent="alpha",
        model="openai/gpt-4o-mini",
        started_at="2026-12-09T00:00:00.000000Z",
        ended_at="2026-12-09T00:00:01.000000Z",
        cost_usd=0.002,
        saved_cache_cost_usd=0.0005,
    )
    assert run_model_name(store, rid_spec) == "openai/gpt-4o-mini"

    # 2. Run with no spec.model, falling back to model_called.model
    rid_mc = "run-20261209T000002Z-22222222"
    w_mc = store.open_run(rid_mc, runs_root / rid_mc / "evidence")
    e0_mc = EvidenceEvent(
        rid_mc,
        0,
        "2026-12-09T00:00:00.000000",
        "run_created",
        "RunContext",
        "alice@example.com",
        data={
            "org": "acme",
            "domain": "risk",
            "env": "dev",
            "agent": "beta",
            "experiment": "experiment://acme/risk/dev/qa",
            "experiment_pin": "experiment://acme/risk/dev/qa?at=commit:abc1234",
            "experiment_sha256": "e" * 64,
            "spec": {"name": "beta"},
        },
    )
    e1_mc = EvidenceEvent(
        rid_mc,
        1,
        "2026-12-09T00:00:00.500000",
        "model_called",
        "LiteLLMBackend",
        "alice@example.com",
        data={
            "model": "anthropic/claude-3-5-haiku",
            "input_tokens": 100,
            "output_tokens": 50,
            "cached_tokens": 20,
            "reasoning_tokens": 10,
            "cost_usd": 0.001,
            "saved_cache_cost_usd": 0.0001,
        },
        prev=provevi.sha256_bytes(e0_mc.line().encode()),
    )
    e2_mc = EvidenceEvent(
        rid_mc,
        2,
        "2026-12-09T00:00:02.000000",
        "run_failed",
        "RunContext",
        "alice@example.com",
        data={"error": "boom"},
        prev=provevi.sha256_bytes(e1_mc.line().encode()),
    )
    for ev in (e0_mc, e1_mc, e2_mc):
        w_mc.append(ev.line())
    w_mc.seal(
        {
            "run_id": rid_mc,
            "events": 3,
            "last": provevi.sha256_bytes(e2_mc.line().encode()),
            "complete": True,
            "payloads": [],
        }
    )
    assert run_model_name(store, rid_mc) == "anthropic/claude-3-5-haiku"

    # 3. Open run with neither spec.model nor model_called -> "unknown" and status="open"
    rid_open = "run-20261209T000003Z-33333333"
    w_open = store.open_run(rid_open, runs_root / rid_open / "evidence")
    e0_open = EvidenceEvent(
        rid_open,
        0,
        "2026-12-09T00:00:00.000000Z",
        "run_created",
        "RunContext",
        "alice@example.com",
        data={"org": "acme", "domain": "risk", "env": "dev", "agent": "gamma"},
    )
    w_open.append(e0_open.line())
    assert run_model_name(store, rid_open) == "unknown"

    # 4. Excluded run for verifying summarize_eval_runs skips assessments outside allowed_ids
    rid_excl = "run-20261209T000004Z-44444444"
    _write_cost_run(store, runs_root, rid_excl, agent="other", model="openai/gpt-4o")
    store.record_assessment(target_kind="run", target_id=rid_excl, name="accuracy", value=1.0, source="human")

    # Assessments on included runs covering bool/numeric/string/None values and invalid scale bounds
    store.record_assessment(
        target_kind="run",
        target_id=rid_spec,
        name="accuracy",
        value=1.0,
        source="human",
        metadata={"scale_min": False, "scale_max": "bad"},
    )
    store.record_assessment(
        target_kind="run",
        target_id=rid_spec,
        name="accuracy",
        value=1.0,
        source="judge",
        metadata={"scale_min": 0.0, "scale_max": 1.0},
    )
    store.record_assessment(target_kind="run", target_id=rid_spec, name="ok_flag", value=False, source="human")
    store.record_assessment(target_kind="run", target_id=rid_spec, name="ok_flag", value="FALSE", source="judge")
    store.record_assessment(target_kind="run", target_id=rid_mc, name="ok_flag", value="pass", source="human")
    store.record_assessment(target_kind="run", target_id=rid_mc, name="ok_flag", value="pass", source="judge")
    store.record_assessment(target_kind="run", target_id=rid_mc, name="note", value=None, source="human")

    rows = [r for r in (store.run(rid_spec), store.run(rid_mc), store.run(rid_open)) if r is not None]
    summ = summarize_eval_runs(store, rows)
    assert summ["total_runs"] == 3
    assert summ["status_counts"] == {"completed": 1, "failed": 1, "open": 1}
    assert summ["tokens"] == {
        "input_tokens": 1100,
        "output_tokens": 250,
        "cached_tokens": 420,
        "reasoning_tokens": 60,
    }
    assert summ["cost"]["total_cost_usd"] == pytest.approx(0.003)
    assert summ["cost"]["saved_cache_cost_usd"] == pytest.approx(0.0006)
    assert summ["latency_ms"]["count"] == 2
    assert summ["agreement"]["accuracy"]["kappa"] == 1.0
    assert summ["agreement"]["ok_flag"]["kappa"] == 1.0

    # Custom model_resolver works in both summarize_eval_runs and elo_ratings_from_votes
    custom_summ = summarize_eval_runs(store, rows[:1], model_resolver=lambda _s, _rid: "custom/model")
    assert custom_summ["by_group"][0]["model"] == "custom/model"

    votes = [
        {"run_a": rid_spec, "run_b": rid_mc, "winner": "a"},
        {"run_a": rid_spec, "run_b": rid_mc, "winner": "tie"},
    ]
    by_agent = elo_ratings_from_votes(store, votes, group_by="agent")
    assert by_agent[0]["player"] == "acme/risk/dev/alpha"
    by_model = elo_ratings_from_votes(store, votes, group_by="model")
    assert by_model[0]["player"] == "openai/gpt-4o-mini"
    by_run = elo_ratings_from_votes(store, votes, group_by="run")
    assert by_run[0]["player"] == rid_spec
    by_custom = elo_ratings_from_votes(
        store,
        votes,
        group_by="model",
        model_resolver=lambda _s, rid: "m-a" if rid == rid_spec else "m-b",
    )
    assert by_custom[0]["player"] == "m-a"
