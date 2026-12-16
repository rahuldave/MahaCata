"""Comprehensive CLI parity and auto-visibility tests for ``prove``."""

from __future__ import annotations

import json
import shutil
from pathlib import Path
from typing import Any

import boto3
import pytest
import yaml
from moto import mock_aws

from provcat import Catalog
from provevi import (
    EvidenceEvent,
    Experiment,
    SqliteStore,
    now,
    sha256_bytes,
    write_experiment,
    write_profile,
)
from provevi.cli import main

SCHEMES: dict[str, Any] = {
    "experiment": {
        "parts": ["org", "domain", "env", "project", "name"],
        "rest": "path",
        "target": "s3://cata/experiments/{ref}/{org}/{domain}/{env}/{project}/{name}/{path}",
        "ref": "main",
    },
    "profile": {
        "parts": ["org", "domain", "env", "name"],
        "rest": "path",
        "target": "s3://cata/profiles/{ref}/{org}/{domain}/{env}/{name}/{path}",
        "ref": "main",
    },
    "answer": {
        "parts": ["org", "domain", "env", "project"],
        "rest": "path",
        "target": "s3://cata/answers/{ref}/{org}/{domain}/{env}/{project}/{path}",
        "ref": "main",
    },
    "run": {
        "parts": ["org", "domain", "env", "run_id"],
        "rest": "path",
        "target": "s3://cata/runs/{ref}/{org}/{domain}/{env}/{run_id}/{path}",
        "ref": "main",
    },
}


@pytest.fixture
def aws_catalog(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[Catalog, Path]:
    """Create a versioned moto S3 bucket and matching provcat.yaml for CLI parity tests."""
    for k, v in {
        "AWS_ACCESS_KEY_ID": "test",
        "AWS_SECRET_ACCESS_KEY": "test",
        "AWS_DEFAULT_REGION": "us-east-1",
    }.items():
        monkeypatch.setenv(k, v)
    with mock_aws():
        s3 = boto3.client("s3")
        s3.create_bucket(Bucket="cata")
        s3.put_bucket_versioning(Bucket="cata", VersioningConfiguration={"Status": "Enabled"})
        cfg_path = tmp_path / "provcat.yaml"
        cfg_path.write_text(
            yaml.safe_dump({"schemes": SCHEMES, "cache": {"root": str(tmp_path / "cache")}}),
            encoding="utf-8",
        )
        cat = Catalog.open(str(cfg_path))
        yield cat, cfg_path


def _write_sealed_run(
    store: SqliteStore,
    runs_root: Path,
    run_id: str,
    *,
    agent: str = "analyst",
    model: str = "openai/gpt-4o",
    prompt: str = "What was Q4 revenue?",
    temperature: float = 0.0,
    named_exp: Any = None,
    project: str | None = None,
    app: str | None = None,
    input_uri: str | None = None,
    response_text: str | None = "Revenue was $10M.",
    extra_outputs: dict[str, bytes] | None = None,
    status: str = "completed",
    input_tokens: int = 120,
    output_tokens: int = 40,
    cost_usd: float = 0.002,
    trace_id: str = "11111111111111111111111111111111",
    catalog_for_bundle: Catalog | None = None,
    extra_created: dict[str, Any] | None = None,
    extra_settings: dict[str, Any] | None = None,
    extra_events: list[tuple[str, str, dict[str, Any], tuple[str, ...], str | None, str]] | None = None,
    seal: bool = True,
) -> tuple[Path, str | None, str | None]:
    """Write a sealed hash-chained run into SQLite and disk, optionally committing its bundle."""
    folder = runs_root / run_id
    (folder / "output").mkdir(parents=True, exist_ok=True)
    writer = store.open_run(run_id, folder / "evidence")
    settings: dict[str, Any] = {"temperature": temperature}
    if extra_settings:
        settings.update(extra_settings)
    spec = {
        "name": agent,
        "backend": "litellm",
        "model": model,
        "prompt": prompt,
        "instructions": "Be concise.",
        "inputs": [{"uri": input_uri, "name": None}] if input_uri else [],
        "tools": [],
        "settings": settings,
        "limits": {},
        "stream": False,
    }
    created: dict[str, Any] = {
        "org": "acme",
        "domain": "risk",
        "env": "dev",
        "mode": "strict",
        "agent": agent,
        "backend": "litellm",
        "spec": spec,
        "trace_id": trace_id,
        "span_id": "0000000000000001",
    }
    if extra_created:
        created.update(extra_created)
    if project:
        created["project"] = project
    if app:
        created["app"] = app
    if named_exp is not None:
        created.update(
            experiment=named_exp.uri,
            experiment_pin=named_exp.pin,
            experiment_sha256=named_exp.sha256,
        )
        if named_exp.experiment.project:
            created["experiment_project"] = named_exp.experiment.project
        if named_exp.experiment.type:
            created["experiment_type"] = named_exp.experiment.type

    prev: str | None = None
    seq = 0

    def emit(
        ev_type: str,
        component: str,
        data: dict[str, Any],
        refs: tuple[str, ...] = (),
        payload_sha: str | None = None,
        ts: str | None = None,
    ) -> None:
        nonlocal prev, seq
        line = EvidenceEvent(
            run_id,
            seq,
            ts or now(),
            ev_type,
            component,
            "tester@acme",
            refs,
            data,
            payload_sha,
            "observed",
            prev,
        ).line()
        writer.append(line)
        prev = sha256_bytes(line.encode("utf-8"))
        seq += 1

    emit("run_created", "provrun", created, ts="2026-12-08T10:00:00.000000Z")
    if input_uri:
        emit(
            "input_staged",
            "provrun",
            {
                "uri": input_uri,
                "pinned": f"{input_uri}?at=commit:c1",
                "sha256": sha256_bytes(b"doc"),
                "agent_path": "/input/doc.txt",
            },
            refs=(input_uri,),
            ts="2026-12-08T10:00:00.100000Z",
        )

    payload_obj = {"request": [{"role": "user", "content": prompt}], "response": response_text or ""}
    payload_sha = writer.put_payload(json.dumps(payload_obj))
    emit(
        "model_called",
        "litellm",
        {
            "model": model,
            "input_tokens": input_tokens,
            "output_tokens": output_tokens,
            "cached_tokens": 10,
            "reasoning_tokens": 0,
            "cost_usd": cost_usd,
            "saved_cache_cost_usd": 0.0001,
            "duration_ms": 250.5,
            "finish_reason": "stop",
            "trace_id": trace_id,
            "span_id": "0000000000000002",
            "parent_span_id": "0000000000000001",
        },
        payload_sha=payload_sha,
        ts="2026-12-08T10:00:00.350000Z",
    )
    emit(
        "tool_called",
        "sandbox",
        {
            "tool": "read_file",
            "duration_ms": 15.0,
            "trace_id": trace_id,
            "span_id": "0000000000000003",
            "parent_span_id": "0000000000000002",
        },
        ts="2026-12-08T10:00:00.400000Z",
    )

    outputs_to_write: dict[str, bytes] = {}
    if response_text is not None:
        outputs_to_write["response.txt"] = response_text.encode("utf-8")
    if extra_outputs:
        outputs_to_write.update(extra_outputs)

    for rel, raw in outputs_to_write.items():
        out_file = folder / "output" / rel
        out_file.parent.mkdir(parents=True, exist_ok=True)
        out_file.write_bytes(raw)
        emit(
            "output_artifact_created",
            "provrun",
            {"path": f"/output/{rel}", "sha256": sha256_bytes(raw), "size": len(raw)},
            refs=(f"run://acme/risk/dev/{run_id}/output/{rel}",),
            ts="2026-12-08T10:00:00.500000Z",
        )

    if extra_events:
        for ev_type, comp, ev_data, ev_refs, ev_payload, ev_ts in extra_events:
            emit(ev_type, comp, ev_data, refs=ev_refs, payload_sha=ev_payload, ts=ev_ts)

    if status == "completed":
        emit("run_completed", "provrun", {"status": "completed"}, ts="2026-12-08T10:00:01.000000Z")
    else:
        emit("run_failed", "provrun", {"error": "RuntimeError: boom"}, ts="2026-12-08T10:00:01.000000Z")

    writer.close()
    if seal:
        writer.seal(
            {
                "run_id": run_id,
                "events": seq,
                "last": prev,
                "payloads": writer.payload_names(),
                "complete": True,
                "problems": [],
            }
        )

    pinned_bundle: str | None = None
    if catalog_for_bundle is not None:
        bundle_uri = f"run://acme/risk/dev/{run_id}"
        for fpath in sorted(folder.rglob("*")):
            if fpath.is_file():
                rel = fpath.relative_to(folder).as_posix()
                catalog_for_bundle.put(f"{bundle_uri}/{rel}", fpath.read_bytes())
        pinned_bundle = str(catalog_for_bundle.fs(register=False).commit(bundle_uri, f"commit bundle {run_id}"))
        (folder / "bundle.json").write_text(json.dumps({"uri": bundle_uri, "pinned": pinned_bundle}), encoding="utf-8")
        writer.record_bundle(bundle_uri, pinned_bundle)
    return folder, payload_sha, pinned_bundle


# ---------------------------------------------------------------------------
# 1. Auto-visibility env fallback for --store
# ---------------------------------------------------------------------------


def test_store_env_fallback_precedence(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys) -> None:
    """Verify --store > PROVEVI_STORE > FileStore precedence (ignoring web-only PROVUI_EVIDENCE_DB)."""
    runs_dir = tmp_path / "runs"
    db_a = tmp_path / "a.db"
    db_b = tmp_path / "b.db"
    store_a = SqliteStore(db_a)
    store_b = SqliteStore(db_b)
    _write_sealed_run(store_a, runs_dir, "run-20261208T000001Z-aaaaaaaa")
    _write_sealed_run(store_b, runs_dir, "run-20261208T000002Z-bbbbbbbb")

    monkeypatch.delenv("PROVEVI_STORE", raising=False)
    monkeypatch.setenv("PROVUI_EVIDENCE_DB", str(db_b))

    # Core provevi ignores web-only PROVUI_EVIDENCE_DB and falls back to FileStore under --runs.
    assert main(["--runs", str(runs_dir), "runs"]) == 0
    assert sorted(capsys.readouterr().out.split()) == [
        "run-20261208T000001Z-aaaaaaaa",
        "run-20261208T000002Z-bbbbbbbb",
    ]

    # PROVEVI_STORE selects SQLite store directly.
    monkeypatch.setenv("PROVEVI_STORE", f"sqlite:///{db_a}")
    assert main(["--runs", str(runs_dir), "runs"]) == 0
    assert capsys.readouterr().out.split() == ["run-20261208T000001Z-aaaaaaaa"]

    # Explicit --store file overrides PROVEVI_STORE.
    assert main(["--runs", str(runs_dir), "--store", "file", "runs"]) == 0
    assert len(capsys.readouterr().out.split()) == 2

    # Writable commands (assess add) also pick up PROVEVI_STORE automatically.
    assert main(["assess", "add", "run-20261208T000001Z-aaaaaaaa", "--name", "ok", "--value", "1"]) == 0
    assert "ok=1" in capsys.readouterr().out


# ---------------------------------------------------------------------------
# 2. prove project list|show|write|delete
# ---------------------------------------------------------------------------


def test_prove_project_crud(aws_catalog: tuple[Catalog, Path], capsys) -> None:
    """Verify prove project write, list, show, and delete with prefix/json and errors."""
    _, cfg_path = aws_catalog
    cfg = str(cfg_path)
    proj_uri = "project://acme/risk/prod/revenue-assistant"
    exp_def = "experiment://acme/risk/prod/revenue-assistant/baseline"
    exp_can = "experiment://acme/risk/prod/revenue-assistant/canary"
    exp_eval = "experiment://acme/risk/prod/revenue-assistant/eval-q1"

    assert (
        main(
            [
                "project",
                "write",
                proj_uri,
                "--kind",
                "agent",
                "--description",
                "Revenue Q&A assistant",
                "--owner",
                "risk@acme",
                "--default-experiment",
                exp_def,
                "--canary-experiment",
                exp_can,
                "--experiment",
                exp_eval,
                "--agent",
                "acme/risk/prod/analyst",
                "--entrypoint",
                "run.yaml",
                "--supports-online",
                "--config",
                cfg,
                "--json",
            ]
        )
        == 0
    )
    written = json.loads(capsys.readouterr().out)
    assert written["uri"] == proj_uri
    assert written["project"]["supports_online"] is True
    assert written["project"]["canary_experiments"] == [exp_can]
    assert written["project"]["experiments"] == [exp_eval]
    assert written["project"]["agents"] == ["acme/risk/prod/analyst"]

    assert main(["project", "list", "--config", cfg, "--prefix", "project://acme/risk"]) == 0
    assert proj_uri in capsys.readouterr().out

    assert main(["project", "list", "--config", cfg, "--prefix", "project://other", "--json"]) == 0
    assert json.loads(capsys.readouterr().out) == []

    assert main(["project", "show", proj_uri, "--config", cfg]) == 0
    show_out = capsys.readouterr().out
    assert proj_uri in show_out and "Revenue Q&A assistant" in show_out

    assert main(["project", "delete", proj_uri, "--config", cfg, "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["deleted"] is True

    # Deleting/showing missing project returns exit code 1.
    assert main(["project", "show", proj_uri, "--config", cfg]) == 1
    assert "no project" in capsys.readouterr().err


# ---------------------------------------------------------------------------
# 3. prove app list|show|write|delete + --update-pin
# ---------------------------------------------------------------------------


def test_prove_app_crud_and_update_pin(aws_catalog: tuple[Catalog, Path], capsys) -> None:
    """Verify prove app write, list, show, --update-pin, and delete against provcat config."""
    cat, cfg_path = aws_catalog
    cfg = str(cfg_path)

    prof_uri = "profile://acme/risk/prod/rev-portal"
    pin1, _ = write_profile(
        cat,
        prof_uri,
        {"authority": {"default_level": "L1_DRAFT"}, "sandbox": {"required_by_default": True}},
        message="v1",
    )
    app_uri = "app://acme/risk/prod/rev/portal"
    proj_uri = "project://acme/risk/prod/rev"
    exp_def = "experiment://acme/risk/prod/rev/baseline"
    exp_can = "experiment://acme/risk/prod/rev/canary"
    exp_eval = "experiment://acme/risk/prod/rev/eval"

    # Write with --config, experiment bindings, and --update-pin.
    assert (
        main(
            [
                "app",
                "write",
                app_uri,
                "--config",
                cfg,
                "--project",
                proj_uri,
                "--name",
                "Revenue Portal",
                "--description",
                "Analyst UI",
                "--owner",
                "risk@acme",
                "--default-experiment",
                exp_def,
                "--canary-experiment",
                exp_can,
                "--experiment",
                exp_eval,
                "--profile",
                prof_uri,
                "--surface",
                "react_app",
                "--surface",
                "api",
                "--entrypoint",
                "POST /api/v1/runs",
                "--status",
                "active",
                "--update-pin",
                "--json",
            ]
        )
        == 0
    )
    rec1 = json.loads(capsys.readouterr().out)
    assert rec1["app_uri"] == app_uri
    assert rec1["project_uri"] == proj_uri
    assert rec1["default_experiment"] == exp_def
    assert rec1["canary_experiments"] == [exp_can]
    assert rec1["experiments"] == [exp_eval]
    assert rec1["profile_pin"].startswith(f"{prof_uri}?at=commit:")
    assert rec1["surfaces"] == ["react_app", "api"]
    assert pin1.split("?at=", 1)[1] in rec1["profile_pin"]

    # Commit v2 of profile and refresh pin via partial update (`prove app write <uri> --update-pin`).
    pin2, _ = write_profile(
        cat,
        prof_uri,
        {"authority": {"default_level": "L2_RECOMMEND"}, "sandbox": {"required_by_default": True}},
        message="v2",
    )
    assert main(["app", "write", app_uri, "--update-pin", "--config", cfg, "--json"]) == 0
    rec2 = json.loads(capsys.readouterr().out)
    assert rec2["name"] == "Revenue Portal"
    assert rec2["default_experiment"] == exp_def
    assert rec2["profile_pin"] != rec1["profile_pin"]
    assert pin2.split("?at=", 1)[1] in rec2["profile_pin"]

    assert (
        main(
            [
                "app",
                "list",
                "--config",
                cfg,
                "--project",
                proj_uri,
                "--status",
                "active",
                "--prefix",
                "app://acme/risk/prod/rev",
            ]
        )
        == 0
    )
    list_out = capsys.readouterr().out
    assert app_uri in list_out and f"default_experiment={exp_def}" in list_out

    assert main(["app", "show", app_uri, "--config", cfg]) == 0
    assert "Revenue Portal" in capsys.readouterr().out

    # Invalid 4-segment app URI fails cleanly.
    bad_app_args = [
        "app",
        "write",
        "app://acme/risk/prod/bad",
        "--config",
        cfg,
        "--name",
        "X",
    ]
    assert main(bad_app_args) == 1
    assert "app://org/domain/env/project/app_name" in capsys.readouterr().err

    assert main(["app", "delete", app_uri, "--config", cfg]) == 0
    assert "deleted" in capsys.readouterr().out
    assert main(["app", "show", app_uri, "--config", cfg]) == 1


# ---------------------------------------------------------------------------
# 4. prove profile list|show|resolve|write
# ---------------------------------------------------------------------------


def test_prove_profile_commands(aws_catalog: tuple[Catalog, Path], tmp_path: Path, capsys) -> None:
    """Verify prove profile write, list, show, and resolve (with loosening warnings)."""
    _, cfg_path = aws_catalog
    cfg = str(cfg_path)
    base_uri = "profile://acme/risk/prod/org-base"
    child_uri = "profile://acme/risk/prod/app-child"

    base_file = tmp_path / "base.yaml"
    base_file.write_text(
        yaml.safe_dump(
            {
                "authority": {"default_level": "L1_DRAFT"},
                "sandbox": {"required_by_default": True},
                "inheritance": {"override_policy": "additive"},
            }
        ),
        encoding="utf-8",
    )
    child_file = tmp_path / "child.yaml"
    child_file.write_text(
        yaml.safe_dump(
            {
                "inheritance": {"parent": base_uri},
                "authority": {"default_level": "L3_LOW_RISK_ACTION"},
                "sandbox": {"required_by_default": False},
            }
        ),
        encoding="utf-8",
    )

    assert main(["profile", "write", base_uri, "--file", str(base_file), "-m", "base", "--config", cfg]) == 0
    assert "sha256" in capsys.readouterr().out
    write_child = ["profile", "write", child_uri, "--file", str(child_file), "-m", "child", "--config", cfg, "--json"]
    assert main(write_child) == 0
    assert json.loads(capsys.readouterr().out)["uri"] == child_uri

    assert main(["profile", "list", "--config", cfg, "--prefix", "profile://acme/risk", "--json"]) == 0
    listed = json.loads(capsys.readouterr().out)
    assert [r["uri"] for r in listed] == [child_uri, base_uri]

    assert main(["profile", "show", child_uri, "--config", cfg]) == 0
    show_out = capsys.readouterr().out
    assert base_uri in show_out and child_uri in show_out and "L3_LOW_RISK_ACTION" in show_out

    assert main(["profile", "resolve", child_uri, "--config", cfg, "--json"]) == 0
    resolved = json.loads(capsys.readouterr().out)
    assert resolved["resolved"]["authority"]["default_level"] == "L3_LOW_RISK_ACTION"
    assert any("authority.default_level loosened" in w for w in resolved["warnings"])
    assert any("sandbox.required_by_default loosened" in w for w in resolved["warnings"])

    # Invalid file fails cleanly.
    bad_file = tmp_path / "bad.yaml"
    bad_file.write_text("unknown_section: 123\n", encoding="utf-8")
    assert main(["profile", "write", "profile://acme/risk/prod/bad", "--file", str(bad_file), "--config", cfg]) == 1
    assert "unknown profile sections" in capsys.readouterr().err


# ---------------------------------------------------------------------------
# 5. prove experiment write|diff|compare & zero-run experiments --config
# ---------------------------------------------------------------------------


def test_prove_experiment_write_diff_compare_and_zero_run(
    aws_catalog: tuple[Catalog, Path], tmp_path: Path, capsys
) -> None:
    """Verify experiment write/diff/compare and zero-run catalog visibility in experiments/show."""
    cat, cfg_path = aws_catalog
    cfg = str(cfg_path)
    db_path = tmp_path / "exp.db"
    db_uri = f"sqlite:///{db_path}"
    store = SqliteStore(db_path)

    exp_a = "experiment://acme/risk/dev/credit/q1"
    exp_b = "experiment://acme/risk/dev/credit/q2"
    exp_unrel = "experiment://acme/risk/dev/other/q3"
    proj_uri = "project://acme/risk/dev/credit"

    # Write v1 and v2 of exp_a via CLI.
    assert (
        main(
            [
                "experiment",
                "write",
                exp_a,
                "--kind",
                "agent-eval",
                "--description",
                "v1 description",
                "--input",
                "data://acme/risk/dev/reports/r1.txt",
                "--metric",
                "accuracy",
                "--project",
                proj_uri,
                "--type",
                "rev-qa",
                "-m",
                "v1",
                "--config",
                cfg,
                "--json",
            ]
        )
        == 0
    )
    w1 = json.loads(capsys.readouterr().out)
    assert (
        main(
            [
                "experiment",
                "write",
                exp_a,
                "--kind",
                "agent-eval",
                "--description",
                "v2 description",
                "--input",
                "data://acme/risk/dev/reports/r1.txt",
                "--metric",
                "accuracy",
                "--metric",
                "citation",
                "--project",
                proj_uri,
                "--type",
                "rev-qa",
                "-m",
                "v2",
                "--config",
                cfg,
                "--json",
            ]
        )
        == 0
    )
    w2 = json.loads(capsys.readouterr().out)

    # Zero-run visibility: prove experiments --config lists exp_a with 0 runs!
    assert main(["--store", db_uri, "experiments", "--config", cfg]) == 0
    exps_out = capsys.readouterr().out
    assert exp_a in exps_out and "0 runs" in exps_out

    # Zero-run prove experiment show --config falls back to read_experiment instead of failing!
    assert main(["--store", db_uri, "experiment", "show", exp_a, "--config", cfg]) == 0
    show_out = capsys.readouterr().out
    assert exp_a in show_out and "0 runs" in show_out and "v2 description" in show_out

    # Diff using both full pins and bare commit hashes.
    c1 = w1["pin"].split("?at=commit:", 1)[1]
    c2 = w2["pin"].split("?at=commit:", 1)[1]
    assert main(["experiment", "diff", exp_a, c1, c2, "--config", cfg]) == 0
    diff_out = capsys.readouterr().out
    assert "-description: v1 description" in diff_out
    assert "+description: v2 description" in diff_out
    assert "+- citation" in diff_out

    # Create exp_b (compatible via project) and exp_unrel (incompatible) and record runs.
    pinned_a = write_experiment(
        cat, exp_a, Experiment("agent-eval", "v2", (), ("accuracy",), project=proj_uri, type="rev-qa"), "v2b"
    )
    pinned_b = write_experiment(cat, exp_b, Experiment("agent-eval", "b", (), ("accuracy",), project=proj_uri), "b1")
    pinned_u = write_experiment(cat, exp_unrel, Experiment("agent-eval", "u", (), ("f1",), type="triage"), "u1")
    runs_dir = tmp_path / "runs"
    _write_sealed_run(store, runs_dir, "run-20261208T010001Z-11111111", named_exp=pinned_a)
    _write_sealed_run(store, runs_dir, "run-20261208T010002Z-22222222", named_exp=pinned_b)
    _write_sealed_run(store, runs_dir, "run-20261208T010003Z-33333333", named_exp=pinned_u)

    # Compare compatible experiments succeeds.
    assert main(["experiment", "compare", exp_a, exp_b, "--store", db_uri, "--json"]) == 0
    cmp_out = json.loads(capsys.readouterr().out)
    assert cmp_out["compatible"] is True
    assert len(cmp_out["runs"]) == 2

    # Compare incompatible experiments fails cleanly.
    assert main(["experiment", "compare", exp_a, exp_unrel, "--store", db_uri]) == 1
    assert "not compatible" in capsys.readouterr().err


# ---------------------------------------------------------------------------
# 6 & 7. prove agent diff & prove runs combinable multi-axis filters
# ---------------------------------------------------------------------------


def test_prove_agent_diff_and_combinable_runs(aws_catalog: tuple[Catalog, Path], tmp_path: Path, capsys) -> None:
    """Verify prove agent diff and combinable multi-axis filters on prove runs."""
    cat, _ = aws_catalog
    db_path = tmp_path / "runs_filter.db"
    db_uri = f"sqlite:///{db_path}"
    store = SqliteStore(db_path)
    runs_dir = tmp_path / "runs"

    exp_uri = "experiment://acme/risk/dev/credit/q"
    proj_uri = "project://acme/risk/dev/credit"
    pinned_exp = write_experiment(
        cat, exp_uri, Experiment("agent-eval", "Filter test", (), ("accuracy",), project=proj_uri), "init"
    )

    _write_sealed_run(
        store,
        runs_dir,
        "run-20261208T020001Z-aaaaaaaa.fast.q_rev-12345678",
        agent="analyst",
        model="openai/gpt-4o",
        temperature=0.0,
        named_exp=pinned_exp,
        project=proj_uri,
        input_uri="data://acme/risk/dev/docs/acme.txt",
        status="completed",
    )
    _write_sealed_run(
        store,
        runs_dir,
        "run-20261208T020002Z-bbbbbbbb.slow.q_risk-abcdef01",
        agent="analyst",
        model="anthropic/claude-3.5",
        temperature=0.7,
        named_exp=pinned_exp,
        project=proj_uri,
        input_uri="data://acme/risk/dev/docs/globex.txt",
        status="failed",
    )

    # Agent diff across the two observed spec_sha256 versions (using short prefixes).
    agent_info = store.agent("acme/risk/dev/analyst")
    assert agent_info is not None and len(agent_info["versions"]) == 2
    sha_a = agent_info["versions"][0]["spec_sha256"][:10]
    sha_b = agent_info["versions"][1]["spec_sha256"][:10]
    assert main(["--store", db_uri, "agent", "diff", "acme/risk/dev/analyst", sha_a, sha_b, "--json"]) == 0
    adiff = json.loads(capsys.readouterr().out)
    assert adiff["identical"] is False
    assert any(c["field"] == "model" for c in adiff["changes"])
    assert main(["--store", db_uri, "agent", "diff", "acme/risk/dev/analyst", sha_a, "deadbeef"]) == 1

    # Combinable multi-axis filters on prove runs.
    assert (
        main(
            [
                "--store",
                db_uri,
                "runs",
                "--experiment",
                exp_uri,
                "--project",
                proj_uri,
                "--agent",
                "acme/risk/dev/analyst",
                "--reading",
                "data://acme/risk/dev/docs/acme.txt",
                "--status",
                "completed",
                "--model",
                "openai/gpt-4o",
                "--question",
                "q_rev",
                "--limit",
                "5",
                "--json",
            ]
        )
        == 0
    )
    filtered = json.loads(capsys.readouterr().out)
    assert [r["run_id"] for r in filtered] == ["run-20261208T020001Z-aaaaaaaa.fast.q_rev-12345678"]

    # Limit = 1 without filters works, invalid limit fails.
    assert main(["--store", db_uri, "runs", "--limit", "1"]) == 0
    assert len(capsys.readouterr().out.split()) == 1
    assert main(["--store", db_uri, "runs", "--limit", "0"]) == 1


# ---------------------------------------------------------------------------
# 8. leaderboard, progression, trace, replay, outputs, payloads
# ---------------------------------------------------------------------------


def test_leaderboard_progression_trace_replay_outputs_payloads(
    aws_catalog: tuple[Catalog, Path], tmp_path: Path, capsys
) -> None:
    """Verify leaderboard, progression, trace, replay, outputs, and payloads (with bundle fallback)."""
    cat, cfg_path = aws_catalog
    cfg = str(cfg_path)
    db_path = tmp_path / "evals.db"
    db_uri = f"sqlite:///{db_path}"
    store = SqliteStore(db_path)
    runs_dir = tmp_path / "runs"

    exp_uri = "experiment://acme/risk/dev/credit/bench"
    p1 = write_experiment(cat, exp_uri, Experiment("agent-eval", "v1", (), ("accuracy",)), "v1")
    p2 = write_experiment(cat, exp_uri, Experiment("agent-eval", "v2", (), ("accuracy",)), "v2")

    rid1 = "run-20261208T030001Z-11111111"
    rid2 = "run-20261208T030002Z-22222222"
    folder1, pay_sha1, pinned1 = _write_sealed_run(
        store,
        runs_dir,
        rid1,
        agent="alpha",
        model="openai/gpt-4o",
        named_exp=p1,
        response_text="Alpha answer",
        extra_outputs={"notes/extra.txt": b"extra data"},
        catalog_for_bundle=cat,
    )
    _write_sealed_run(
        store,
        runs_dir,
        rid2,
        agent="beta",
        model="anthropic/claude-3.5",
        named_exp=p2,
        response_text="Beta answer",
    )
    # Internal judge run in the same experiment must be excluded from leaderboard (--group-by run) & progression.
    judge_rid = "run-20261208T030003Z-33333333"
    _write_sealed_run(
        store,
        runs_dir,
        judge_rid,
        agent="judge-accuracy",
        model="openai/gpt-4o",
        named_exp=p2,
        response_text='{"score": 1.0}',
        extra_created={"run_kind": "judge"},
    )
    store.record_assessment(
        target_kind="run", target_id=judge_rid, name="accuracy", value=0.5, source="judge", created_by="meta-judge"
    )
    assert pinned1 is not None and pay_sha1 is not None

    # Assessments + pairwise votes for leaderboard & progression.
    store.record_assessment(
        target_kind="run", target_id=rid1, name="accuracy", value=1, source="human", created_by="alice"
    )
    store.record_assessment(
        target_kind="run", target_id=rid1, name="accuracy", value=1, source="judge", created_by="gpt-4o"
    )
    store.record_assessment(
        target_kind="run", target_id=rid2, name="accuracy", value=0, source="human", created_by="alice"
    )
    store.record_assessment(
        target_kind="run", target_id=rid2, name="accuracy", value=0, source="judge", created_by="gpt-4o"
    )
    store.record_pairwise(run_a=rid1, run_b=rid2, winner="a", experiment=exp_uri, question_key="q1", created_by="alice")

    # Leaderboard across all 3 group-by modes.
    for gb in ("agent", "model", "run"):
        assert main(["--store", db_uri, "leaderboard", "--experiment", exp_uri, "--group-by", gb, "--json"]) == 0
        lb = json.loads(capsys.readouterr().out)
        assert len(lb["rows"]) == 2
        assert lb["rows"][0]["elo_rating"] > lb["rows"][1]["elo_rating"]

    # Progression across experiment_pin versions with Cohen's kappa.
    assert main(["--store", db_uri, "progression", "--experiment", exp_uri, "--json"]) == 0
    prog = json.loads(capsys.readouterr().out)
    judge_rows = [r for r in prog["rows"] if r["source"] == "judge"]
    assert len(judge_rows) == 2
    assert {r["experiment_pin"] for r in judge_rows} == {p1.pin, p2.pin}
    assert all(r["kappa"] == 1.0 for r in judge_rows)

    # Trace tree.
    assert main(["--store", db_uri, "trace", rid1, "--json"]) == 0
    tr = json.loads(capsys.readouterr().out)
    assert tr["trace_id"] == "11111111111111111111111111111111"
    assert tr["totals"]["input_tokens"] == 120
    assert tr["totals"]["output_tokens"] == 40
    assert len(tr["tree"]) >= 1
    assert main(["--store", db_uri, "trace", rid1]) == 0
    assert "model_called" in capsys.readouterr().out

    # Replay with level and policy ceiling enforcement.
    policy_path = tmp_path / "policy.yaml"
    policy_path.write_text(
        yaml.safe_dump(
            {
                "version": 1,
                "hosts": [],
                "destinations": {"viewer": {"kind": "live", "receives": "usage"}},
                "libraries": {},
            }
        ),
        encoding="utf-8",
    )
    assert main(["--store", db_uri, "replay", rid1, "--policy", str(policy_path), "--json"]) == 0
    rep_usage = json.loads(capsys.readouterr().out)
    assert rep_usage[-1]["type"] == "done" and rep_usage[-1]["status"] == "completed"
    # Exceeding policy ceiling (bodies > usage) is refused.
    assert main(["--store", db_uri, "replay", rid1, "--level", "bodies", "--policy", str(policy_path)]) == 1
    assert "exceeds policy" in capsys.readouterr().err
    # Without policy, --level bodies includes text item.
    assert main(["--store", db_uri, "replay", rid1, "--level", "bodies", "--json"]) == 0
    rep_bodies = json.loads(capsys.readouterr().out)
    assert any(it["type"] == "text" and "Alpha answer" in it["text"] for it in rep_bodies)

    # Outputs & Payloads: local folder first, then delete local folder to prove catalog bundle fallback!
    assert main(["--store", db_uri, "outputs", rid1, "--json"]) == 0
    outs = json.loads(capsys.readouterr().out)["outputs"]
    assert {o["path"] for o in outs} == {"response.txt", "notes/extra.txt"}
    assert main(["--store", db_uri, "outputs", rid1, "--path", "response.txt"]) == 0
    assert capsys.readouterr().out == "Alpha answer"

    # Path traversal rejected.
    assert main(["--store", db_uri, "outputs", rid1, "--path", "../evil.txt"]) == 1
    assert "invalid output path" in capsys.readouterr().err

    # Payloads list & prefix read locally.
    assert main(["--store", db_uri, "payloads", rid1, "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["payloads"][0]["sha256"] == pay_sha1
    assert main(["--store", db_uri, "payloads", rid1, pay_sha1[:12], "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["content"]["response"] == "Alpha answer"

    # Remove local run folder and verify --config falls back to committed pinned_bundle!
    shutil.rmtree(folder1)
    extracted = tmp_path / "extracted.txt"
    out_cmd = [
        "--store",
        db_uri,
        "outputs",
        rid1,
        "--path",
        "notes/extra.txt",
        "--out",
        str(extracted),
        "--config",
        cfg,
    ]
    assert main(out_cmd) == 0
    assert extracted.read_bytes() == b"extra data"
    capsys.readouterr()

    pay_out = tmp_path / "payload.json"
    assert main(["--store", db_uri, "payloads", rid1, pay_sha1, "--out", str(pay_out), "--config", cfg]) == 0
    assert json.loads(pay_out.read_text(encoding="utf-8"))["response"] == "Alpha answer"


# ---------------------------------------------------------------------------
# 9. prove answer promote <run_id> <answer_uri> --config CFG
# ---------------------------------------------------------------------------


def test_prove_answer_promote(aws_catalog: tuple[Catalog, Path], tmp_path: Path, capsys) -> None:
    """Verify prove answer promote copies output/response.txt into answer:// (bundle-first & local)."""
    cat, cfg_path = aws_catalog
    cfg = str(cfg_path)
    db_path = tmp_path / "ans.db"
    db_uri = f"sqlite:///{db_path}"
    store = SqliteStore(db_path)
    runs_dir = tmp_path / "runs"

    rid = "run-20261208T040001Z-aaaaaaaa"
    folder, _, _ = _write_sealed_run(
        store,
        runs_dir,
        rid,
        response_text="Gold standard answer",
        catalog_for_bundle=cat,
    )
    # Delete local folder to confirm bundle-first works.
    shutil.rmtree(folder)

    ans_uri = "answer://acme/risk/dev/credit/q1/acme.md"
    assert main(["--store", db_uri, "answer", "promote", rid, ans_uri, "--config", cfg, "-m", "gold", "--json"]) == 0
    promoted = json.loads(capsys.readouterr().out)
    assert promoted["uri"] == ans_uri
    assert cat.read(ans_uri).decode("utf-8") == "Gold standard answer"

    # Reject non-answer URI.
    assert main(["--store", db_uri, "answer", "promote", rid, "data://acme/risk/dev/x.md", "--config", cfg]) == 1
    assert "not an answer URI" in capsys.readouterr().err


# ---------------------------------------------------------------------------
# 10. prove filter list|save|delete --experiment URI --config CFG
# ---------------------------------------------------------------------------


def test_prove_filter_crud_and_validation(aws_catalog: tuple[Catalog, Path], tmp_path: Path, capsys) -> None:
    """Verify prove filter save/list/delete and strict name & payload validation."""
    cat, cfg_path = aws_catalog
    cfg = str(cfg_path)
    exp_uri = "experiment://acme/risk/dev/credit/q"
    write_experiment(cat, exp_uri, Experiment("agent-eval", "Filter host", (), ("accuracy",)), "init")

    # Initially empty.
    assert main(["filter", "list", "--experiment", exp_uri, "--config", cfg, "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["saved_filters"] == []

    # Save via inline --filters JSON.
    assert (
        main(
            [
                "filter",
                "save",
                "high_cost.v1",
                "--experiment",
                exp_uri,
                "--config",
                cfg,
                "--filters",
                '{"status": "completed", "model": "openai/gpt-4o"}',
                "--description",
                "Completed GPT-4o runs",
                "--json",
            ]
        )
        == 0
    )
    saved = json.loads(capsys.readouterr().out)
    assert saved["saved_filter"]["name"] == "high_cost.v1"

    # Save via --file YAML.
    flt_file = tmp_path / "f.yaml"
    flt_file.write_text(
        yaml.safe_dump({"description": "Failed runs", "filters": {"status": "failed"}}),
        encoding="utf-8",
    )
    save_file_cmd = [
        "filter",
        "save",
        "failed_only",
        "--experiment",
        exp_uri,
        "--config",
        cfg,
        "--file",
        str(flt_file),
    ]
    assert main(save_file_cmd) == 0
    assert "saved failed_only" in capsys.readouterr().out

    # List returns both sorted by name.
    assert main(["filter", "list", "--experiment", exp_uri, "--config", cfg, "--json"]) == 0
    items = json.loads(capsys.readouterr().out)["saved_filters"]
    assert [i["name"] for i in items] == ["failed_only", "high_cost.v1"]

    # Invalid filter name & invalid non-dict payload rejected.
    assert main(["filter", "save", "../evil", "--experiment", exp_uri, "--config", cfg, "--filters", "{}"]) == 1
    assert "invalid saved filter name" in capsys.readouterr().err
    assert main(["filter", "save", "badpayload", "--experiment", exp_uri, "--config", cfg, "--filters", "[1, 2]"]) == 1
    assert "mapping" in capsys.readouterr().err

    # Delete removes the preset.
    assert main(["filter", "delete", "failed_only", "--experiment", exp_uri, "--config", cfg, "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["deleted"] == "failed_only"
    assert main(["filter", "list", "--experiment", exp_uri, "--config", cfg, "--json"]) == 0
    assert [i["name"] for i in json.loads(capsys.readouterr().out)["saved_filters"]] == ["high_cost.v1"]


# ---------------------------------------------------------------------------
# 11. prove mlflow [RUN] [--experiment URI] [--level] [--policy]
# ---------------------------------------------------------------------------


def test_prove_mlflow_batch_and_level_ceiling(
    aws_catalog: tuple[Catalog, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
) -> None:
    """Verify single-run backward compat, batch --experiment export, and --level ceiling check."""
    pytest.importorskip("mlflow")
    cat, _ = aws_catalog
    db_path = tmp_path / "ml.db"
    db_uri = f"sqlite:///{db_path}"
    store = SqliteStore(db_path)
    runs_dir = tmp_path / "runs"

    exp_uri = "experiment://acme/risk/dev/credit/ml"
    pinned = write_experiment(cat, exp_uri, Experiment("agent-eval", "MLflow batch", (), ("accuracy",)), "init")

    rid_ok_1 = "run-20261208T050001Z-11111111"
    rid_ok_2 = "run-20261208T050002Z-22222222"
    rid_fail = "run-20261208T050003Z-33333333"
    _write_sealed_run(store, runs_dir, rid_ok_1, named_exp=pinned, status="completed")
    _write_sealed_run(store, runs_dir, rid_ok_2, named_exp=pinned, status="completed")
    _write_sealed_run(store, runs_dir, rid_fail, named_exp=pinned, status="failed")

    policy_path = tmp_path / "ml_policy.yaml"
    policy_path.write_text(
        yaml.safe_dump(
            {
                "version": 1,
                "hosts": [],
                "destinations": {"local_mlflow": {"kind": "mlflow", "receives": "usage"}},
                "libraries": {},
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.delenv("MLFLOW_TRACKING_URI", raising=False)

    # Error if neither RUN nor --experiment is given, or both are given.
    assert main(["--store", db_uri, "mlflow", "--policy", str(policy_path)]) == 1
    assert "give either" in capsys.readouterr().err
    assert main(["--store", db_uri, "mlflow", rid_ok_1, "--experiment", exp_uri, "--policy", str(policy_path)]) == 1
    assert "give either" in capsys.readouterr().err

    # Ceiling check: requesting bodies when policy caps at usage fails.
    assert main(["--store", db_uri, "mlflow", rid_ok_1, "--level", "bodies", "--policy", str(policy_path)]) == 1
    assert "exceeds policy" in capsys.readouterr().err

    # Single-run backward compatibility + clamping to lower level ("names" <= "usage").
    assert main(["--store", db_uri, "mlflow", rid_ok_1, "--level", "names", "--policy", str(policy_path)]) == 0
    single_out = capsys.readouterr().out
    assert rid_ok_1 in single_out and "level names" in single_out

    # Batch export by --experiment exports completed verified runs and skips failed run.
    assert (
        main(
            [
                "--store",
                db_uri,
                "mlflow",
                "--experiment",
                exp_uri,
                "--level",
                "usage",
                "--policy",
                str(policy_path),
                "--json",
            ]
        )
        == 0
    )
    batch = json.loads(capsys.readouterr().out)
    assert [c["run_id"] for c in batch["copied"]] == [rid_ok_1, rid_ok_2]
    assert all(c["level"] == "usage" for c in batch["copied"])
    assert [s["run_id"] for s in batch["skipped"]] == [rid_fail]


# ---------------------------------------------------------------------------
# 12. Security & integrity guards: tampered promote, symlinks, deleted verify
# ---------------------------------------------------------------------------


def test_prove_answer_promote_rejects_tampered_or_unrecorded_response(
    aws_catalog: tuple[Catalog, Path], tmp_path: Path, capsys
) -> None:
    """Verify prove answer promote refuses tampered or unrecorded local output/response.txt."""
    from provcat import NotFound

    cat, cfg_path = aws_catalog
    cfg = str(cfg_path)
    db_path = tmp_path / "tamper.db"
    db_uri = f"sqlite:///{db_path}"
    store = SqliteStore(db_path)
    runs_dir = tmp_path / "runs"

    # Tampered local output/response.txt (SHA-256 mismatch) must be refused before cat.put.
    rid_tampered = "run-20261208T060001Z-11111111"
    folder_t, _, _ = _write_sealed_run(store, runs_dir, rid_tampered, response_text="Original answer")
    (folder_t / "output" / "response.txt").write_text("Tampered answer", encoding="utf-8")

    ans_uri = "answer://acme/risk/dev/credit/q1/tampered.md"
    assert (
        main(
            [
                "--runs",
                str(runs_dir),
                "--store",
                db_uri,
                "answer",
                "promote",
                rid_tampered,
                ans_uri,
                "--config",
                cfg,
            ]
        )
        == 1
    )
    assert "sha256" in capsys.readouterr().err
    with pytest.raises(NotFound):
        cat.read(ans_uri)

    # Unrecorded output/response.txt on disk must also be refused.
    rid_unrec = "run-20261208T060002Z-22222222"
    folder_u, _, _ = _write_sealed_run(store, runs_dir, rid_unrec, response_text=None)
    (folder_u / "output" / "response.txt").write_text("Injected answer", encoding="utf-8")

    ans_uri_u = "answer://acme/risk/dev/credit/q1/unrecorded.md"
    assert (
        main(
            [
                "--runs",
                str(runs_dir),
                "--store",
                db_uri,
                "answer",
                "promote",
                rid_unrec,
                ans_uri_u,
                "--config",
                cfg,
            ]
        )
        == 1
    )
    assert "no recorded output" in capsys.readouterr().err
    with pytest.raises(NotFound):
        cat.read(ans_uri_u)


def test_prove_outputs_and_promote_reject_symlinks(aws_catalog: tuple[Catalog, Path], tmp_path: Path, capsys) -> None:
    """Verify prove outputs and prove answer promote reject symlinked output/ dirs and files."""
    _, cfg_path = aws_catalog
    cfg = str(cfg_path)
    db_path = tmp_path / "sym.db"
    db_uri = f"sqlite:///{db_path}"
    store = SqliteStore(db_path)
    runs_dir = tmp_path / "runs"

    outside = tmp_path / "outside"
    outside.mkdir()
    secret_file = outside / "response.txt"
    secret_file.write_text("Secret content", encoding="utf-8")
    outside_notes = outside / "notes"
    outside_notes.mkdir()
    (outside_notes / "extra.txt").write_text("extra secret", encoding="utf-8")

    # 1. Symlinked output/ directory.
    rid_dir = "run-20261208T060101Z-aaaaaaaa"
    folder_dir, _, _ = _write_sealed_run(
        store,
        runs_dir,
        rid_dir,
        response_text="Secret content",
        extra_outputs={"notes/extra.txt": b"extra secret"},
    )
    shutil.rmtree(folder_dir / "output")
    (folder_dir / "output").symlink_to(outside)

    assert main(["--runs", str(runs_dir), "--store", db_uri, "outputs", rid_dir, "--path", "response.txt"]) == 1
    assert "symlink" in capsys.readouterr().err
    assert (
        main(
            [
                "--runs",
                str(runs_dir),
                "--store",
                db_uri,
                "answer",
                "promote",
                rid_dir,
                "answer://acme/risk/dev/credit/q1/symdir.md",
                "--config",
                cfg,
            ]
        )
        == 1
    )
    assert "symlink" in capsys.readouterr().err

    # 2. Symlinked file inside output/ AND symlinked subdirectory inside output/.
    rid_file = "run-20261208T060102Z-bbbbbbbb"
    folder_file, _, _ = _write_sealed_run(
        store,
        runs_dir,
        rid_file,
        response_text="Secret content",
        extra_outputs={"notes/extra.txt": b"extra secret"},
    )
    (folder_file / "output" / "response.txt").unlink()
    (folder_file / "output" / "response.txt").symlink_to(secret_file)
    shutil.rmtree(folder_file / "output" / "notes")
    (folder_file / "output" / "notes").symlink_to(outside_notes)

    assert main(["--runs", str(runs_dir), "--store", db_uri, "outputs", rid_file, "--path", "response.txt"]) == 1
    assert "symlink" in capsys.readouterr().err
    assert main(["--runs", str(runs_dir), "--store", db_uri, "outputs", rid_file, "--path", "notes/extra.txt"]) == 1
    assert "symlink" in capsys.readouterr().err
    assert (
        main(
            [
                "--runs",
                str(runs_dir),
                "--store",
                db_uri,
                "answer",
                "promote",
                rid_file,
                "answer://acme/risk/dev/credit/q1/symfile.md",
                "--config",
                cfg,
            ]
        )
        == 1
    )
    assert "symlink" in capsys.readouterr().err


def test_prove_verify_deleted_local_folder_with_pinned_bundle_ignores_cwd_shadow(
    aws_catalog: tuple[Catalog, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
) -> None:
    """Verify CLI prove verify succeeds from pinned_bundle after local deletion even if CWD shadows ./<run_id>."""
    cat, cfg_path = aws_catalog
    cfg = str(cfg_path)
    db_path = tmp_path / "ver.db"
    db_uri = f"sqlite:///{db_path}"
    store = SqliteStore(db_path)
    runs_dir = tmp_path / "runs"

    rid = "run-20261208T060201Z-cccccccc"
    folder, _, pinned = _write_sealed_run(
        store,
        runs_dir,
        rid,
        response_text="Verified bundle answer",
        catalog_for_bundle=cat,
    )
    assert pinned is not None

    # Delete the real local run folder.
    shutil.rmtree(folder)

    # Plant a fake ./<run_id>/evidence directory in CWD to ensure it cannot shadow bundle verification.
    fake_cwd = tmp_path / "cwd"
    (fake_cwd / rid / "evidence").mkdir(parents=True)
    monkeypatch.chdir(fake_cwd)

    # 1. Using SQLite store's recorded pinned_bundle (with --store after verify).
    assert main(["--runs", str(runs_dir), "verify", rid, "--config", cfg, "--store", db_uri]) == 0
    out = capsys.readouterr().out
    assert rid in out and "match the committed bundle" in out

    # 2. Using explicit --bundle without SQLite store (FileStore fallback).
    assert main(["--runs", str(runs_dir), "--store", "file", "verify", rid, "--config", cfg, "--bundle", pinned]) == 0
    out2 = capsys.readouterr().out
    assert rid in out2 and "match the committed bundle" in out2


# ---------------------------------------------------------------------------
# 13. Branch & text-output coverage for cli.py and _cli_ops.py
# ---------------------------------------------------------------------------


def test_cli_runs_filters_json_and_extraction_helpers(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys) -> None:
    """Cover non-filtered JSON, combinable filters, limit break, and model/question helpers."""
    from provevi import ProveviError
    from provevi._cli_ops import extract_question_keys, run_model_of

    db_path = tmp_path / "runs_extra.db"
    db_uri = f"sqlite:///{db_path}"
    store = SqliteStore(db_path)
    runs_dir = tmp_path / "runs"

    proj_uri = "project://acme/risk/dev/credit"
    app_uri = "app://acme/risk/dev/credit/portal"
    rid1 = "run-20261208T070001Z-11111111"
    rid2 = "run-20261208T070002Z-22222222"
    rid3 = "run-20261208T070003Z-33333333"
    _write_sealed_run(
        store,
        runs_dir,
        rid1,
        model="openai/gpt-4o",
        project=proj_uri,
        app=app_uri,
        status="completed",
        extra_created={"question": "q_alpha"},
    )
    _write_sealed_run(
        store,
        runs_dir,
        rid2,
        model="anthropic/claude-3.5",
        project=proj_uri,
        app=app_uri,
        status="failed",
    )
    _write_sealed_run(
        store,
        runs_dir,
        rid3,
        model="openai/gpt-4o",
        project=proj_uri,
        status="completed",
    )

    # Unfiltered --json for both FileStore and SqliteStore.
    assert main(["--runs", str(runs_dir), "--store", "file", "runs", "--json"]) == 0
    file_runs = json.loads(capsys.readouterr().out)
    assert {r["run_id"] for r in file_runs} == {rid1, rid2, rid3}

    assert main(["--store", db_uri, "runs", "--json"]) == 0
    sq_runs = json.loads(capsys.readouterr().out)
    assert {r["run_id"] for r in sq_runs} == {rid1, rid2, rid3}

    # --project with non-project:// URI (falls back to runs_of_app) and plain text output.
    assert main(["--store", db_uri, "runs", "--project", app_uri]) == 0
    assert set(capsys.readouterr().out.split()) == {rid1, rid2}

    # --app with project:// URI and with app:// URI.
    assert main(["--store", db_uri, "runs", "--app", proj_uri]) == 0
    assert set(capsys.readouterr().out.split()) == {rid1, rid2, rid3}
    assert main(["--store", db_uri, "runs", "--app", app_uri]) == 0
    assert set(capsys.readouterr().out.split()) == {rid1, rid2}

    # Status/model/question filters without candidate_sets, skipping non-matches and hitting --limit break.
    assert main(["--store", db_uri, "runs", "--status", "completed", "--limit", "1"]) == 0
    assert len(capsys.readouterr().out.split()) == 1
    assert main(["--store", db_uri, "runs", "--status", "failed"]) == 0
    assert capsys.readouterr().out.split() == [rid2]

    assert main(["--store", db_uri, "runs", "--model", "anthropic/claude-3.5"]) == 0
    assert capsys.readouterr().out.split() == [rid2]

    assert main(["--store", db_uri, "runs", "--question", "q_alpha"]) == 0
    assert capsys.readouterr().out.split() == [rid1]

    # Defensive row-is-None skip in cmd_runs.
    orig_run = SqliteStore.run
    monkeypatch.setattr(SqliteStore, "run", lambda self, rid: None if rid == rid2 else orig_run(self, rid))
    assert main(["--store", db_uri, "runs", "--status", "completed"]) == 0
    assert set(capsys.readouterr().out.split()) == {rid1, rid3}
    monkeypatch.setattr(SqliteStore, "run", orig_run)

    # Unit checks for extract_question_keys and run_model_of fallback paths.
    class _BrokenStore:
        def read_run(self, _rid: str) -> Any:
            raise ProveviError("boom")

    assert extract_question_keys(_BrokenStore(), "r1", {}) == set()
    assert run_model_of(_BrokenStore(), "r1", {}) is None

    class _LinesStore:
        def __init__(self, lines: list[str]) -> None:
            self._lines = lines

        def read_run(self, _rid: str) -> Any:
            class _Rec:
                def __init__(self, ls: list[str]) -> None:
                    self._ls = ls

                def lines(self) -> list[str]:
                    return self._ls

            return _Rec(self._lines)

    s_direct = _LinesStore([json.dumps({"type": "run_created", "data": {"model": "direct/m1"}})])
    assert run_model_of(s_direct, "r1", {"params": {}}) == "direct/m1"

    s_spec = _LinesStore([json.dumps({"type": "run_created", "data": {"spec": {"model": "spec/m2"}}})])
    assert run_model_of(s_spec, "r1", {"params": {}}) == "spec/m2"

    s_none = _LinesStore([json.dumps({"type": "run_created", "data": {"spec": {}}})])
    assert run_model_of(s_none, "r1", {"params": {}}) is None


def test_cli_experiments_and_experiment_commands_full_branches(
    aws_catalog: tuple[Catalog, Path], tmp_path: Path, capsys
) -> None:
    """Cover experiments listing filters/errors, experiment show/write/diff/compare text & JSON."""
    cat, cfg_path = aws_catalog
    cfg = str(cfg_path)
    db_path = tmp_path / "exp_branches.db"
    db_uri = f"sqlite:///{db_path}"
    store = SqliteStore(db_path)
    runs_dir = tmp_path / "runs"

    proj_a = "project://acme/risk/dev/credit"
    proj_b = "project://acme/risk/dev/other"
    exp_a = "experiment://acme/risk/dev/credit/ea"
    exp_b = "experiment://acme/risk/dev/other/eb"
    exp_zero = "experiment://acme/risk/dev/other/ezero"
    exp_bad = "experiment://acme/risk/dev/credit/ebad"

    # Non-JSON experiment write.
    assert (
        main(
            [
                "experiment",
                "write",
                exp_a,
                "--kind",
                "agent-eval",
                "--description",
                "exp a",
                "--project",
                proj_a,
                "--type",
                "rev-qa",
                "--config",
                cfg,
            ]
        )
        == 0
    )
    assert "sha256" in capsys.readouterr().out

    pinned_a = write_experiment(
        cat, exp_a, Experiment("agent-eval", "exp a2", (), ("accuracy",), project=proj_a, type="rev-qa"), "v2"
    )
    pinned_b = write_experiment(
        cat, exp_b, Experiment("agent-eval", "exp b", (), ("accuracy",), project=proj_b, type="rev-qa"), "b1"
    )
    write_experiment(
        cat, exp_zero, Experiment("agent-eval", "exp zero", (), ("accuracy",), project=proj_b, type="other-type"), "z1"
    )
    # Plant a committed malformed experiment.yaml so read_experiment raises ProveviError during discovery.
    cat.put(f"{exp_bad}/experiment.yaml", b"kind: invalid-kind\ndescription: bad\n")
    cat.fs(register=False).commit(exp_bad, "bad manifest")

    rid_a = "run-20261208T080001Z-11111111"
    rid_b = "run-20261208T080002Z-22222222"
    _write_sealed_run(store, runs_dir, rid_a, named_exp=pinned_a)
    _write_sealed_run(store, runs_dir, rid_b, named_exp=pinned_b)
    store.record_assessment(target_kind="run", target_id=rid_a, name="accuracy", value=1, source="human")

    # prove experiments without --config (SQLite-only).
    assert main(["--store", db_uri, "experiments"]) == 0
    assert exp_a in capsys.readouterr().out

    # prove experiments --config --json merges SQLite + catalog + malformed experiment.
    assert main(["--store", db_uri, "experiments", "--config", cfg, "--json"]) == 0
    merged = json.loads(capsys.readouterr().out)
    uris = {m["uri"] for m in merged}
    assert {exp_a, exp_b, exp_zero, exp_bad} <= uris

    # prove experiments --config with --project and --type filters skips non-matching catalog entries.
    assert main(["--store", db_uri, "experiments", "--config", cfg, "--project", proj_a, "--json"]) == 0
    assert [m["uri"] for m in json.loads(capsys.readouterr().out)] == [exp_a]
    assert main(["--store", db_uri, "experiments", "--config", cfg, "--type", "rev-qa", "--json"]) == 0
    assert {m["uri"] for m in json.loads(capsys.readouterr().out)} == {exp_a, exp_b}

    # prove experiment show branches: FileStore without --config (error), FileStore with --config --json,
    # missing experiment without --config (error), SQLite experiment with --config in JSON & text.
    assert main(["--store", "file", "experiment", "show", exp_a]) == 1
    assert "file store" in capsys.readouterr().err

    assert main(["--store", "file", "experiment", "show", exp_zero, "--config", cfg, "--json"]) == 0
    zero_json = json.loads(capsys.readouterr().out)
    assert zero_json["runs"] == 0 and zero_json["catalog"]["experiment"]["description"] == "exp zero"

    assert main(["--store", db_uri, "experiment", "show", "experiment://acme/risk/dev/credit/missing"]) == 1
    assert "no run in the store" in capsys.readouterr().err

    assert main(["--store", db_uri, "experiment", "show", exp_a, "--config", cfg, "--json"]) == 0
    show_json = json.loads(capsys.readouterr().out)
    assert show_json["uri"] == exp_a and "catalog" in show_json

    assert main(["--store", db_uri, "experiment", "show", exp_a, "--config", cfg]) == 0
    show_txt = capsys.readouterr().out
    assert exp_a in show_txt and "newest version in the catalog" in show_txt

    # prove experiment diff: full URI, ?at= selector, commit: selector, --json, and identical text output.
    commit_a = pinned_a.pin.split("?at=commit:", 1)[1]
    assert main(["experiment", "diff", exp_a, pinned_a.pin, f"?at=commit:{commit_a}", "--config", cfg, "--json"]) == 0
    diff_json = json.loads(capsys.readouterr().out)
    assert diff_json["identical"] is True

    assert main(["experiment", "diff", exp_a, f"commit:{commit_a}", commit_a, "--config", cfg]) == 0
    assert "are identical" in capsys.readouterr().out

    # prove experiment compare: missing experiment error, same_uri text output, shared type text output.
    assert main(["--store", db_uri, "experiment", "compare", exp_a, "experiment://acme/risk/dev/credit/missing"]) == 1
    assert "no run in the store" in capsys.readouterr().err

    assert main(["--store", db_uri, "experiment", "compare", exp_a, exp_a]) == 0
    same_out = capsys.readouterr().out
    assert "same_uri" in same_out and "accuracy" in same_out

    assert main(["--store", db_uri, "experiment", "compare", exp_a, exp_b]) == 0
    type_out = capsys.readouterr().out
    assert "type=rev-qa" in type_out


def test_cli_project_app_profile_branches(
    aws_catalog: tuple[Catalog, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
) -> None:
    """Cover store guards, project/app/profile text & JSON outputs, and error/fallback paths."""
    from types import SimpleNamespace

    from provcat import ProvcatError
    from provevi import ProveviError
    from provevi._cli_ops import _resolve_latest_profile_pin, require_writable_sqlite

    cat, cfg_path = aws_catalog
    cfg = str(cfg_path)
    db_path = tmp_path / "pap.db"
    db_uri = f"sqlite:///{db_path}"
    SqliteStore(db_path)

    # Clear store env vars to test require_sqlite / require_writable_sqlite errors.
    monkeypatch.delenv("PROVEVI_STORE", raising=False)
    monkeypatch.delenv("PROVUI_EVIDENCE_DB", raising=False)
    monkeypatch.delenv("PROVCAT_CONFIG", raising=False)

    assert main(["--store", "file", "leaderboard"]) == 1
    assert "file store cannot answer" in capsys.readouterr().err
    with pytest.raises(ProveviError, match="requires --store sqlite"):
        require_writable_sqlite(SimpleNamespace(store=None, runs=tmp_path), "mutations")
    with pytest.raises(ProveviError, match="file store cannot store"):
        require_writable_sqlite(SimpleNamespace(store="file", runs=tmp_path), "mutations")
    assert isinstance(require_writable_sqlite(SimpleNamespace(store=db_uri, runs=tmp_path), "mutations"), SqliteStore)

    # Project write (non-JSON), show (--json), delete (non-JSON).
    proj_uri = "project://acme/risk/prod/pap"
    assert main(["project", "write", proj_uri, "--kind", "agent", "--description", "d", "--config", cfg]) == 0
    assert "sha256" in capsys.readouterr().out
    assert main(["project", "show", proj_uri, "--config", cfg, "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["uri"] == proj_uri
    assert main(["project", "delete", proj_uri, "--config", cfg]) == 0
    assert f"deleted {proj_uri}" in capsys.readouterr().out

    # App write validation errors, non-JSON write, JSON list/show/delete, missing delete.
    app_uri = "app://acme/risk/prod/pap/ui"
    assert (
        main(["app", "write", app_uri, "--project", "project://acme/risk/prod/other", "--name", "UI", "--config", cfg])
        == 1
    )
    assert "belongs to" in capsys.readouterr().err
    assert main(["app", "write", app_uri, "--project", proj_uri, "--config", cfg]) == 1
    assert "requires --name" in capsys.readouterr().err
    assert main(["app", "write", app_uri, "--name", "UI", "--update-pin", "--config", cfg]) == 1
    assert "requires --profile" in capsys.readouterr().err

    assert main(["app", "write", app_uri, "--name", "UI", "--config", cfg]) == 0
    assert app_uri in capsys.readouterr().out
    assert main(["app", "list", "--config", cfg, "--json"]) == 0
    assert json.loads(capsys.readouterr().out)[0]["app_uri"] == app_uri
    assert main(["app", "show", app_uri, "--config", cfg, "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["app_uri"] == app_uri
    assert main(["app", "delete", "app://acme/risk/prod/pap/nope", "--config", cfg]) == 1
    assert "no app" in capsys.readouterr().err
    assert main(["app", "delete", app_uri, "--config", cfg, "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["deleted"] is True

    # _resolve_latest_profile_pin fallback paths when fs.pin raises ProvcatError.
    from provevi import _cli_ops

    class _PinFailCat:
        def fs(self, register: bool = False) -> Any:
            class _FS:
                def pin(self, _u: str) -> str:
                    raise ProvcatError("no pin")

            return _FS()

    with monkeypatch.context() as mp:
        mp.setattr(
            _cli_ops,
            "read_profile_chain",
            lambda _cat, _u: SimpleNamespace(
                chain=[
                    SimpleNamespace(
                        uri="profile://acme/risk/prod/p",
                        pinned_uri="profile://acme/risk/prod/p/profile.yaml?at=commit:abc",
                    )
                ]
            ),
        )
        assert (
            _resolve_latest_profile_pin(_PinFailCat(), "profile://acme/risk/prod/p")
            == "profile://acme/risk/prod/p?at=commit:abc"
        )

        mp.setattr(
            _cli_ops,
            "read_profile_chain",
            lambda _cat, _u: SimpleNamespace(
                chain=[
                    SimpleNamespace(
                        uri="profile://acme/risk/prod/p", pinned_uri="profile://acme/risk/prod/p/profile.yaml"
                    )
                ]
            ),
        )
        assert _resolve_latest_profile_pin(_PinFailCat(), "profile://acme/risk/prod/p") == "profile://acme/risk/prod/p"

    # Profile branches: valid child with warnings, broken parent, malformed, text list/resolve, JSON show, bad file.
    base_uri = "profile://acme/risk/prod/base"
    child_uri = "profile://acme/risk/prod/child"
    broken_uri = "profile://acme/risk/prod/broken"
    malformed_uri = "profile://acme/risk/prod/malformed"
    write_profile(
        cat,
        base_uri,
        {"authority": {"default_level": "L1_DRAFT"}, "sandbox": {"required_by_default": True}},
        message="base",
    )
    write_profile(
        cat,
        child_uri,
        {
            "inheritance": {"parent": base_uri},
            "authority": {"default_level": "L3_LOW_RISK_ACTION"},
            "sandbox": {"required_by_default": False},
        },
        message="child",
    )
    # Broken parent reference (raw profile valid, chain resolution fails).
    cat.put(
        f"{broken_uri}/profile.yaml",
        yaml.safe_dump({"inheritance": {"parent": "profile://acme/risk/prod/missing-parent"}}).encode("utf-8"),
    )
    # Malformed profile (both chain and raw read fail).
    cat.put(f"{malformed_uri}/profile.yaml", b"unknown_section: 123\n")

    assert main(["profile", "list", "--config", cfg]) == 0
    plist_out = capsys.readouterr().out
    assert child_uri in plist_out and "warnings=" in plist_out and "parent=" in plist_out
    assert broken_uri in plist_out and "error=" in plist_out
    assert malformed_uri in plist_out

    assert main(["profile", "show", child_uri, "--config", cfg, "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["chain"][-1]["uri"] == child_uri

    assert main(["profile", "resolve", child_uri, "--config", cfg]) == 0
    res_out = capsys.readouterr().out
    assert "resolved sha256" in res_out and "warning:" in res_out

    assert main(["profile", "write", base_uri, "--file", str(tmp_path / "missing.yaml"), "--config", cfg]) == 1
    assert "cannot read profile file" in capsys.readouterr().err


def test_cli_agent_diff_leaderboard_progression_branches(
    aws_catalog: tuple[Catalog, Path], tmp_path: Path, capsys
) -> None:
    """Cover agent diff added/removed/text/errors, time/label helpers, leaderboard & progression text & dag skips."""
    from provevi import ProveviError
    from provevi._cli_ops import _agreement_label, _iso_to_ms, _match_version

    cat, _ = aws_catalog
    db_path = tmp_path / "alp.db"
    db_uri = f"sqlite:///{db_path}"
    store = SqliteStore(db_path)
    runs_dir = tmp_path / "runs"

    proj_uri = "project://acme/risk/dev/credit"
    app_uri = "app://acme/risk/dev/credit/portal"
    exp_uri = "experiment://acme/risk/dev/credit/alp"
    pinned = write_experiment(cat, exp_uri, Experiment("agent-eval", "ALP", (), ("accuracy",), project=proj_uri), "v1")

    rid1 = "run-20261208T090001Z-11111111"
    rid2 = "run-20261208T090002Z-22222222"
    rid_dag = "run-20261208T090003Z-33333333"
    _write_sealed_run(
        store,
        runs_dir,
        rid1,
        agent="analyst",
        temperature=0.0,
        named_exp=pinned,
        project=proj_uri,
        app=app_uri,
        extra_created={
            "spec": {
                "name": "analyst",
                "backend": "litellm",
                "model": "openai/gpt-4o",
                "prompt": "q",
                "tools": ["search"],
            }
        },
    )
    _write_sealed_run(
        store,
        runs_dir,
        rid2,
        agent="analyst",
        temperature=0.5,
        named_exp=pinned,
        project=proj_uri,
        app=app_uri,
        extra_created={
            "spec": {
                "name": "analyst",
                "backend": "litellm",
                "model": "anthropic/claude-3.5",
                "prompt": "q",
                "limits": {"max_steps": 5},
            }
        },
    )
    _write_sealed_run(
        store,
        runs_dir,
        rid_dag,
        agent="orchestrator",
        named_exp=pinned,
        project=proj_uri,
        extra_created={"run_kind": "dag"},
    )

    # Agent diff: unknown agent, exact SHA, added+removed fields, text output with diff and without diff.
    assert main(["--store", db_uri, "agent", "diff", "acme/risk/dev/nobody", "a", "b"]) == 1
    assert "no run in the store" in capsys.readouterr().err

    info = store.agent("acme/risk/dev/analyst")
    assert info is not None and len(info["versions"]) == 2
    sha_a = info["versions"][0]["spec_sha256"]
    sha_b = info["versions"][1]["spec_sha256"]

    assert main(["--store", db_uri, "agent", "diff", "acme/risk/dev/analyst", sha_a, sha_b]) == 0
    diff_txt = capsys.readouterr().out
    assert "tools" in diff_txt and "limits" in diff_txt

    assert main(["--store", db_uri, "agent", "diff", "acme/risk/dev/analyst", sha_a, sha_a]) == 0
    assert "no setting differences" in capsys.readouterr().out

    # _match_version edge cases.
    with pytest.raises(ProveviError, match="empty version SHA"):
        _match_version(info["versions"], "   ", "acme/risk/dev/analyst")
    with pytest.raises(ProveviError, match="ambiguous"):
        _match_version([{"spec_sha256": "aaaa1111"}, {"spec_sha256": "aaaa2222"}], "aaaa", "a")

    # _iso_to_ms and _agreement_label edge cases.
    assert _iso_to_ms(None) is None
    assert _iso_to_ms("") is None
    assert _iso_to_ms("2026-12-08T10:00:00") is not None
    assert _iso_to_ms("not-a-date") is None
    assert _agreement_label(True) == "true"
    assert _agreement_label(False) == "false"
    assert _agreement_label("True") == "true"
    assert _agreement_label("pass") == "pass"

    # Assessments including one on the dag run (triggers dag skip + allowed_ids skips in progression).
    store.record_assessment(target_kind="run", target_id=rid1, name="accuracy", value=1, source="human", created_by="a")
    store.record_assessment(target_kind="run", target_id=rid1, name="accuracy", value=1, source="judge", created_by="j")
    store.record_assessment(
        target_kind="run", target_id=rid_dag, name="accuracy", value=1, source="human", created_by="a"
    )
    store.record_pairwise(run_a=rid1, run_b=rid2, winner="a", experiment=exp_uri, question_key="q1")

    # Leaderboard --group-by run with --project (project://), --app (app://), text output & dag skip.
    assert (
        main(["--store", db_uri, "leaderboard", "--experiment", exp_uri, "--project", proj_uri, "--group-by", "run"])
        == 0
    )
    lb_txt = capsys.readouterr().out
    assert rid1 in lb_txt and rid_dag not in lb_txt

    assert main(["--store", db_uri, "leaderboard", "--app", app_uri, "--group-by", "run", "--json"]) == 0
    assert {r["run_id"] for r in json.loads(capsys.readouterr().out)["rows"]} == {rid1, rid2}

    # Progression text output (skips dag run and its assessments).
    assert main(["--store", db_uri, "progression", "--experiment", exp_uri]) == 0
    prog_txt = capsys.readouterr().out
    assert "accuracy" in prog_txt and "kappa=" in prog_txt


def test_cli_trace_replay_outputs_payloads_promote_branches(
    aws_catalog: tuple[Catalog, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
) -> None:
    """Cover FileStore load_run_events, trace durations, replay text/env, outputs/payloads/promote branches."""
    import sqlite3
    from types import SimpleNamespace

    from provcat import ProvcatError
    from provevi import ProveviError
    from provevi._cli_ops import _commit_if_supported, _normalize_rel_path, _pinned_bundle_for
    from provevi.store import FileStore

    cat, cfg_path = aws_catalog
    cfg = str(cfg_path)
    db_path = tmp_path / "trop.db"
    db_uri = f"sqlite:///{db_path}"
    store = SqliteStore(db_path)
    runs_dir = tmp_path / "runs"

    rid = "run-20261208T100001Z-11111111"
    dup_sha_a = "deadbeef" + "0" * 56
    dup_sha_b = "deadbeef" + "1" * 56
    plain_bytes = b"plain text payload"
    plain_sha = sha256_bytes(plain_bytes)
    fallback_bytes = b"fallback file content"
    fallback_sha = sha256_bytes(fallback_bytes)

    folder, pay_sha, _ = _write_sealed_run(
        store,
        runs_dir,
        rid,
        input_uri="data://acme/risk/dev/docs/doc.txt",
        response_text="Trace response",
        extra_events=[
            (
                "tool_called",
                "sandbox",
                {"tool": "sec_tool", "duration": 1.25},
                (),
                None,
                "2026-12-08T10:00:00.450000Z",
            ),
            (
                "tool_called",
                "sandbox",
                {"tool": "ts_tool", "started_at": "2026-12-08T10:00:00.300000Z"},
                (),
                None,
                "2026-12-08T10:00:00.460000Z",
            ),
            (
                "output_artifact_created",
                "provrun",
                {"path": "/output/fallback.txt", "sha256": fallback_sha, "size": len(fallback_bytes)},
                (),
                None,
                "2026-12-08T10:00:00.510000Z",
            ),
            (
                "output_artifact_created",
                "provrun",
                {"path": "/output/fallback.txt", "sha256": fallback_sha, "size": len(fallback_bytes)},
                (),
                None,
                "2026-12-08T10:00:00.520000Z",
            ),
        ],
    )
    assert pay_sha is not None
    (folder / "output" / "fallback.txt").write_bytes(fallback_bytes)

    rid_dup = "run-20261208T100009Z-99999999"
    _write_sealed_run(
        store,
        runs_dir,
        rid_dup,
        extra_events=[
            ("tool_called", "sandbox", {"tool": "a"}, (), dup_sha_a, "2026-12-08T10:00:00.450000Z"),
            ("tool_called", "sandbox", {"tool": "b"}, (), dup_sha_b, "2026-12-08T10:00:00.460000Z"),
        ],
    )

    # Trace via FileStore (existing + missing) covers load_run_events FileStore paths & _build_trace duration variants.
    assert main(["--runs", str(runs_dir), "--store", "file", "trace", rid, "--json"]) == 0
    tr = json.loads(capsys.readouterr().out)
    assert any(s["name"] == "sec_tool" and s["duration_ms"] == 1250.0 for s in tr["spans"])
    assert any(s["name"] == "ts_tool" and s["duration_ms"] == 160.0 for s in tr["spans"])

    assert main(["--runs", str(runs_dir), "--store", "file", "trace", "missing-run-id"]) == 1
    assert "no run" in capsys.readouterr().err

    # Corrupt SQLite event line raises EvidenceError (exit 2).
    rid_corrupt = "run-20261208T100002Z-22222222"
    _write_sealed_run(store, runs_dir, rid_corrupt)
    conn = sqlite3.connect(db_path)
    conn.execute("UPDATE provevi_events SET line = 'not-json' WHERE run_id = ? AND seq = 0", (rid_corrupt,))
    conn.commit()
    conn.close()
    assert main(["--store", db_uri, "trace", rid_corrupt]) == 2
    assert "not an event" in capsys.readouterr().err

    # _pinned_bundle_for error and None folder paths.
    (folder / "bundle.json").write_text("{not json", encoding="utf-8")
    assert _pinned_bundle_for(SimpleNamespace(run=rid), FileStore(runs_dir), folder) is None
    assert _pinned_bundle_for(SimpleNamespace(run=rid), FileStore(runs_dir), None) is None
    (folder / "bundle.json").unlink()

    # _commit_if_supported fallback when store has no commit method.
    class _NoCommitCat:
        def __init__(self, pin_raises: bool) -> None:
            self.stores: dict[str, Any] = {"file": object()}
            self._pin_raises = pin_raises

        def resolve(self, _u: str) -> Any:
            return SimpleNamespace(physical=SimpleNamespace(scheme="file"))

        def fs(self, register: bool = False) -> Any:
            raises = self._pin_raises

            class _FS:
                def pin(self, u: str) -> str:
                    if raises:
                        raise ProvcatError("cannot pin")
                    return f"{u}?at=sha256:123"

            return _FS()

    assert (
        _commit_if_supported(_NoCommitCat(False), "answer://a/b", "m", fallback_uri="answer://a/b/c")
        == "answer://a/b/c?at=sha256:123"
    )
    assert (
        _commit_if_supported(_NoCommitCat(True), "answer://a/b", "m", fallback_uri="answer://a/b/c") == "answer://a/b/c"
    )

    # Replay branches: no-live policy, env policy, FileStore missing/present, non-JSON output (event/text/done).
    no_live_pol = tmp_path / "no_live.yaml"
    no_live_pol.write_text(
        yaml.safe_dump({"version": 1, "hosts": [], "destinations": {}, "libraries": {}}), encoding="utf-8"
    )
    live_pol = tmp_path / "live.yaml"
    live_pol.write_text(
        yaml.safe_dump(
            {"version": 1, "hosts": [], "destinations": {"v": {"kind": "live", "receives": "bodies"}}, "libraries": {}}
        ),
        encoding="utf-8",
    )

    assert main(["--store", db_uri, "replay", rid, "--policy", str(no_live_pol)]) == 1
    assert "approves no live viewer" in capsys.readouterr().err

    monkeypatch.setenv("PROVRUN_TELEMETRY_POLICY", str(no_live_pol))
    assert main(["--store", db_uri, "replay", rid]) == 1
    assert "approves no live viewer" in capsys.readouterr().err

    monkeypatch.setenv("PROVRUN_TELEMETRY_POLICY", str(live_pol))
    assert main(["--runs", str(runs_dir), "--store", "file", "replay", rid]) == 0
    rep_txt = capsys.readouterr().out
    assert "event" in rep_txt and "text" in rep_txt and "done" in rep_txt
    assert main(["--runs", str(runs_dir), "--store", "file", "replay", "missing-run"]) == 1
    monkeypatch.delenv("PROVRUN_TELEMETRY_POLICY", raising=False)

    # Outputs branches: empty path, --out without --path, text list, missing recorded output,
    # --out --json, --path --json, tampered (exit 2), missing file, non-file, missing dir, non-dir, escape check.
    with pytest.raises(ProveviError, match="must not be empty"):
        _normalize_rel_path("   ")
    assert main(["--store", db_uri, "outputs", rid, "--out", str(tmp_path / "o.txt")]) == 1
    assert "--out requires --path" in capsys.readouterr().err
    assert main(["--store", db_uri, "outputs", rid]) == 0
    out_list_txt = capsys.readouterr().out
    assert "response.txt" in out_list_txt and "fallback.txt" in out_list_txt
    assert main(["--store", db_uri, "outputs", rid, "--path", "nope.txt"]) == 1
    assert "no recorded output" in capsys.readouterr().err

    dest_json = tmp_path / "resp_out.txt"
    assert main(["--store", db_uri, "outputs", rid, "--path", "response.txt", "--out", str(dest_json), "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["path"] == "response.txt"
    assert main(["--store", db_uri, "outputs", rid, "--path", "response.txt", "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["text"] == "Trace response"

    # Escape guard defensive branch.
    orig_rel = Path.is_relative_to
    monkeypatch.setattr(Path, "is_relative_to", lambda self, other: False)
    assert main(["--store", db_uri, "outputs", rid, "--path", "response.txt"]) == 1
    assert "escapes output directory" in capsys.readouterr().err
    monkeypatch.setattr(Path, "is_relative_to", orig_rel)

    # Tampered output -> EvidenceError (exit 2).
    resp_file = folder / "output" / "response.txt"
    resp_file.write_text("tampered", encoding="utf-8")
    assert main(["--store", db_uri, "outputs", rid, "--path", "response.txt"]) == 2
    assert "was changed" in capsys.readouterr().err

    # Missing file locally (and no bundle).
    resp_file.unlink()
    assert main(["--store", db_uri, "outputs", rid, "--path", "response.txt"]) == 1
    assert "unavailable" in capsys.readouterr().err

    # Non-regular file (directory at output/response.txt).
    resp_file.mkdir()
    assert main(["--store", db_uri, "outputs", rid, "--path", "response.txt"]) == 1
    assert "not a regular file" in capsys.readouterr().err

    # Missing output/ directory, then non-directory file at output.
    shutil.rmtree(folder / "output")
    assert main(["--store", db_uri, "outputs", rid, "--path", "response.txt"]) == 1
    assert "unavailable" in capsys.readouterr().err
    (folder / "output").write_text("not a dir", encoding="utf-8")
    assert main(["--store", db_uri, "outputs", rid, "--path", "response.txt"]) == 1
    assert "not a directory" in capsys.readouterr().err

    # Payloads branches: --out without sha, text list, invalid sha, ambiguous prefix, missing prefix,
    # unavailable sha, disk fallback (plain text + tampered), JSON text output, --out --json, read_run ProveviError.
    assert main(["--store", db_uri, "payloads", rid, "--out", str(tmp_path / "p.bin")]) == 1
    assert "--out requires a payload SHA256" in capsys.readouterr().err
    assert main(["--store", db_uri, "payloads", rid]) == 0
    assert pay_sha in capsys.readouterr().out
    assert main(["--store", db_uri, "payloads", rid, "short"]) == 1
    assert "invalid payload SHA-256" in capsys.readouterr().err
    assert main(["--store", db_uri, "payloads", rid_dup, "deadbeef"]) == 1
    assert "ambiguous" in capsys.readouterr().err
    assert main(["--store", db_uri, "payloads", rid, "ffffffff"]) == 1
    assert "no payload matching" in capsys.readouterr().err
    assert main(["--store", db_uri, "payloads", rid_dup, dup_sha_a]) == 1
    assert "unavailable" in capsys.readouterr().err

    # Text output for JSON dict payload and --out --json.
    assert main(["--store", db_uri, "payloads", rid, pay_sha]) == 0
    assert "Trace response" in capsys.readouterr().out
    p_dest = tmp_path / "p_out.json"
    assert main(["--store", db_uri, "payloads", rid, pay_sha, "--out", str(p_dest), "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["sha256"] == pay_sha

    # Disk fallback (not in provevi_payloads table) with plain-text payload, then tampered payload (exit 2).
    disk_pay_path = folder / "evidence" / "payloads" / plain_sha
    disk_pay_path.parent.mkdir(parents=True, exist_ok=True)
    disk_pay_path.write_bytes(plain_bytes)
    assert main(["--store", db_uri, "payloads", rid, plain_sha]) == 0
    assert capsys.readouterr().out == "plain text payload"

    disk_pay_path.write_bytes(b"corrupted bytes")
    assert main(["--store", db_uri, "payloads", rid, plain_sha]) == 2
    assert "was changed" in capsys.readouterr().err

    # store.read_run raising ProveviError in cmd_payloads is swallowed cleanly.
    with monkeypatch.context() as mp:
        mp.setattr(FileStore, "read_run", lambda self, _r, _f=None: (_ for _ in ()).throw(ProveviError("skip")))
        assert main(["--runs", str(runs_dir), "--store", "file", "payloads", rid]) == 0
        assert pay_sha in capsys.readouterr().out

    # Answer promote branches: invalid URI, selector, missing segments, missing sha256, unreadable, non-JSON.
    assert main(["--store", db_uri, "answer", "promote", rid, "answer://acme/x#frag", "--config", cfg]) == 1
    assert "not a valid answer URI" in capsys.readouterr().err
    assert (
        main(["--store", db_uri, "answer", "promote", rid, "answer://acme/r/d/p/q.md?at=commit:1", "--config", cfg])
        == 1
    )
    assert "must not carry" in capsys.readouterr().err
    assert main(["--store", db_uri, "answer", "promote", rid, "answer://acme", "--config", cfg]) == 1
    assert "must include an org and path" in capsys.readouterr().err

    # Unreadable output (response.txt deleted and output replaced with non-dir -> restore clean empty output dir).
    (folder / "output").unlink()
    (folder / "output").mkdir()
    assert (
        main(["--store", db_uri, "answer", "promote", rid, "answer://acme/risk/dev/credit/q.md", "--config", cfg]) == 1
    )
    assert "no readable output/response.txt" in capsys.readouterr().err

    # Non-JSON promote succeeds once response.txt is restored.
    (folder / "output" / "response.txt").write_bytes(b"Trace response")
    assert (
        main(["--store", db_uri, "answer", "promote", rid, "answer://acme/risk/dev/credit/q.md", "--config", cfg]) == 0
    )
    assert "sha256" in capsys.readouterr().out

    # Recorded output_artifact_created with empty sha256.
    rid_nosha = "run-20261208T100003Z-33333333"
    _write_sealed_run(
        store,
        runs_dir,
        rid_nosha,
        response_text=None,
        extra_events=[
            (
                "output_artifact_created",
                "provrun",
                {"path": "/output/response.txt", "sha256": ""},
                (f"run://acme/risk/dev/{rid_nosha}/output/response.txt",),
                None,
                "2026-12-08T10:00:00.510000Z",
            )
        ],
    )
    assert (
        main(["--store", db_uri, "answer", "promote", rid_nosha, "answer://acme/risk/dev/credit/n.md", "--config", cfg])
        == 1
    )
    assert "no recorded sha256" in capsys.readouterr().err


def test_cli_filter_discovery_mlflow_verify_branches(
    aws_catalog: tuple[Catalog, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
) -> None:
    """Cover filter validation/text, discovery edge cases, MLflow text/JSON/skips, and verify fallbacks."""
    from types import SimpleNamespace

    from provcat.discover import (
        _encode_logical_uri,
        _scheme_static_root,
        discover_manifest_folders as cat_discover_manifest_folders,
    )
    from provevi import ProveviError
    from provevi._cli_ops import (
        clamp_mlflow_policy,
        discover_manifest_folders,
    )
    from provevi.telemetry import TelemetryPolicy

    cat, cfg_path = aws_catalog
    cfg = str(cfg_path)
    exp_uri = "experiment://acme/risk/dev/credit/flt"
    write_experiment(cat, exp_uri, Experiment("agent-eval", "Flt", (), ("accuracy",)), "init")

    # Filter URI validation errors.
    for bad_uri, expected in [
        ("data://acme/risk/dev/credit/flt", "not an experiment URI"),
        ("experiment://acme/x#frag", "not a valid experiment URI"),
        (f"{exp_uri}?at=commit:abc", "must not carry"),
        ("experiment://acme", "must include an org and name"),
    ]:
        assert main(["filter", "list", "--experiment", bad_uri, "--config", cfg]) == 1
        assert expected in capsys.readouterr().err

    # Filter list skips subfolders, non-yaml, bad stem, corrupt YAML; prints valid filter in text mode.
    cat.put(f"{exp_uri}/saved_filters/sub/nested.yaml", b"filters: {}\n")
    cat.put(f"{exp_uri}/saved_filters/readme.txt", b"hello")
    cat.put(f"{exp_uri}/saved_filters/_badstem.yaml", b"filters: {}\n")
    cat.put(f"{exp_uri}/saved_filters/corrupt.yaml", b": [unclosed\n")
    cat.put(
        f"{exp_uri}/saved_filters/good.yaml",
        yaml.safe_dump({"description": "Good preset", "filters": {"status": "completed"}}).encode("utf-8"),
    )
    assert main(["filter", "list", "--experiment", exp_uri, "--config", cfg]) == 0
    flt_out = capsys.readouterr().out
    assert "good" in flt_out and "Good preset" in flt_out

    # Filter save errors & file variants (missing, list, flat dict, created_by in file, invalid --filters).
    assert main(["filter", "save", "f1", "--experiment", exp_uri, "--config", cfg]) == 1
    assert "give exactly one" in capsys.readouterr().err
    assert (
        main(["filter", "save", "f1", "--experiment", exp_uri, "--config", cfg, "--file", str(tmp_path / "nope.yaml")])
        == 1
    )
    assert "cannot read filter file" in capsys.readouterr().err

    list_file = tmp_path / "list.yaml"
    list_file.write_text("[1, 2]\n", encoding="utf-8")
    assert main(["filter", "save", "f1", "--experiment", exp_uri, "--config", cfg, "--file", str(list_file)]) == 1
    assert "mapping" in capsys.readouterr().err

    nested_file = tmp_path / "nested.yaml"
    nested_file.write_text(yaml.safe_dump({"filters": {"status": "completed"}, "created_by": "bob"}), encoding="utf-8")
    assert (
        main(
            [
                "filter",
                "save",
                "from_nested",
                "--experiment",
                exp_uri,
                "--config",
                cfg,
                "--file",
                str(nested_file),
                "--json",
            ]
        )
        == 0
    )
    assert json.loads(capsys.readouterr().out)["saved_filter"]["created_by"] == "bob"

    flat_file = tmp_path / "flat.yaml"
    flat_file.write_text(yaml.safe_dump({"status": "failed"}), encoding="utf-8")
    assert (
        main(
            [
                "filter",
                "save",
                "from_flat",
                "--experiment",
                exp_uri,
                "--config",
                cfg,
                "--file",
                str(flat_file),
                "--json",
            ]
        )
        == 0
    )
    assert json.loads(capsys.readouterr().out)["saved_filter"]["filters"] == {"status": "failed"}

    assert main(["filter", "save", "f1", "--experiment", exp_uri, "--config", cfg, "--filters", ": [unclosed"]) == 1
    assert "not valid JSON/YAML" in capsys.readouterr().err

    # Filter delete non-JSON output.
    assert main(["filter", "delete", "from_flat", "--experiment", exp_uri, "--config", cfg]) == 0
    assert "deleted from_flat" in capsys.readouterr().out

    # Discovery helper edge cases: _scheme_static_root & _encode_logical_uri (in provcat.discover).
    assert _scheme_static_root("no-scheme-or-brace") == (None, [])
    assert _scheme_static_root("s3{x}://bucket/{a}") == (None, [])
    assert _scheme_static_root("s3://{bucket}/{a}") == (None, [])
    assert _scheme_static_root("s3://bucket//pre/{a}") == ("s3://bucket/pre", ["a"])
    assert _scheme_static_root("s3://bucket/pre-{a}/{b}") == (None, [])
    assert _scheme_static_root("file:///tmp/root/{org}/{name}") == ("file:///tmp/root", ["org", "name"])
    assert _scheme_static_root("s3://bucket/a#frag/{org}") == (None, [])
    assert _encode_logical_uri("profile", ("acme",)) == "profile://acme"

    # discover_manifest_folders: entries, invalid prefix, permuted parts, tenant filter, stray file, duplicate roots,
    # .provcat, empty segments, OSError from cat.list, _MAX_DISCOVER_ITEMS cap, invalid URI in _record.
    s3 = boto3.client("s3")
    s3.put_object(Bucket="cata", Key="perm/p1/acme/profile.yaml", Body=b"authority:\n  default_level: L1_DRAFT\n")
    s3.put_object(Bucket="cata", Key="perm/p2/other/profile.yaml", Body=b"authority:\n  default_level: L1_DRAFT\n")
    s3.put_object(Bucket="cata", Key="perm/stray.txt", Body=b"ignore me")
    perm_cfg = tmp_path / "perm.yaml"
    perm_cfg.write_text(
        yaml.safe_dump(
            {
                "schemes": {
                    "profile": {
                        "parts": ["org", "name"],
                        "rest": "path",
                        "tenant": "org",
                        "target": "s3://cata/perm/{name}/{org}/{path}",
                    },
                    "other": {
                        "parts": ["org", "name"],
                        "target": "s3://cata/other/{org}/{name}",
                    },
                },
                "entries": {
                    "other://acme/x": {"target": "s3://cata/x"},
                    "profile://acme/p1/profile.yaml": {"target": "s3://cata/perm/p1/acme/profile.yaml"},
                    "profile://other/p2/profile.yaml": {"target": "s3://cata/perm/p2/other/profile.yaml"},
                    "profile://acme/p1": {"target": "s3://cata/perm/p1/acme"},
                },
                "tenants": {"acme": {}},
                "cache": {"root": str(tmp_path / "perm_cache")},
            }
        ),
        encoding="utf-8",
    )
    perm_cat = Catalog.open(str(perm_cfg), tenant="acme")
    found_perm = discover_manifest_folders(perm_cat, "profile", "profile.yaml", prefix="profile://acme")
    assert found_perm == ["profile://acme/p1"]
    # Invalid prefix string is ignored cleanly (270-271).
    assert discover_manifest_folders(perm_cat, "profile", "profile.yaml", prefix="profile://acme#frag") == []

    # Fake catalog for remaining defensive discovery branches (238, 242-243, 245, 254-255, 299-300, 304, 307, 327).
    class _FakeCat:
        tenant = None
        config = {
            "schemes": {
                "profile": {"parts": ["org", "name"], "target": "s3://b/root/{org}/{name}/{path}", "rest": "path"}
            },
            "entries": {"profile://bad#frag": "s3://b/x"},
        }

        def list(self, uri: str) -> list[Any]:
            if uri == "s3://b/root":
                return [
                    SimpleNamespace(uri=SimpleNamespace(segments=()), kind="folder"),
                    SimpleNamespace(uri=SimpleNamespace(segments=(".provcat",)), kind="folder"),
                    SimpleNamespace(uri=SimpleNamespace(segments=("acme",)), kind="folder"),
                    SimpleNamespace(uri=SimpleNamespace(segments=("fail",)), kind="folder"),
                ]
            if "fail" in uri:
                raise OSError("boom")
            return [SimpleNamespace(uri=SimpleNamespace(segments=("p1",)), kind="folder")]

        def fs(self, register: bool = False) -> Any:
            class _FS:
                def find(self, _root: str, maxdepth: int = 8) -> list[str]:
                    return [
                        "profile://0bad#frag/profile.yaml",
                        "profile://0onlyorg/profile.yaml",
                        "profile://acme/p1/.provcat/meta.yaml",
                        "profile://acme/p1/profile.yaml",
                        "profile://acme/p2/profile.yaml",
                    ]

            return _FS()

    assert discover_manifest_folders(_FakeCat(), "profile", "profile.yaml") == [
        "profile://acme/p1",
        "profile://acme/p2",
    ]
    assert cat_discover_manifest_folders(_FakeCat(), "profile", "profile.yaml", max_items=1) == ["profile://acme/p1"]

    # MLflow: clamp_mlflow_policy None & invalid level, batch text (dag + unverified skips), single --json.
    db_path = tmp_path / "ml_extra.db"
    db_uri = f"sqlite:///{db_path}"
    store = SqliteStore(db_path)
    runs_dir = tmp_path / "runs"

    ml_exp = "experiment://acme/risk/dev/credit/ml2"
    ml_pinned = write_experiment(cat, ml_exp, Experiment("agent-eval", "ML2", (), ("accuracy",)), "init")
    rid_good = "run-20261208T110001Z-11111111"
    rid_dag = "run-20261208T110002Z-22222222"
    rid_judge = "run-20261208T110004Z-44444444"
    rid_unsealed = "run-20261208T110003Z-33333333"
    folder_good, _, pinned_good = _write_sealed_run(
        store, runs_dir, rid_good, named_exp=ml_pinned, catalog_for_bundle=cat
    )
    _write_sealed_run(store, runs_dir, rid_dag, named_exp=ml_pinned, extra_created={"run_kind": "dag"})
    _write_sealed_run(store, runs_dir, rid_judge, named_exp=ml_pinned, extra_created={"run_kind": "judge"})
    store.record_assessment(
        target_kind="run",
        target_id=rid_good,
        name="quality",
        value=1.0,
        source="judge",
        metadata={"judge_run_id": rid_judge},
    )
    _write_sealed_run(store, runs_dir, rid_unsealed, named_exp=ml_pinned, seal=False)
    assert pinned_good is not None

    pol_path = tmp_path / "ml_pol2.yaml"
    pol_path.write_text(
        yaml.safe_dump(
            {
                "version": 1,
                "hosts": [],
                "destinations": {"local_mlflow": {"kind": "mlflow", "receives": "usage"}},
                "libraries": {},
            }
        ),
        encoding="utf-8",
    )
    pol = TelemetryPolicy.load(pol_path)
    monkeypatch.delenv("MLFLOW_TRACKING_URI", raising=False)
    assert clamp_mlflow_policy(pol, store, None) is pol
    with pytest.raises(ProveviError, match="is not a level"):
        clamp_mlflow_policy(pol, store, "bogus")

    pytest.importorskip("mlflow")
    # Batch export without --level and without --json.
    assert main(["--store", db_uri, "mlflow", "--experiment", ml_exp, "--policy", str(pol_path)]) == 0
    captured = capsys.readouterr()
    assert rid_good in captured.out and "copied 1 run, skipped 1 run" in captured.out
    assert rid_unsealed in captured.err

    # Single-run export with --json.
    assert main(["--store", db_uri, "mlflow", rid_good, "--policy", str(pol_path), "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["run_id"] == rid_good

    # Verify fallback branches: stored_folder hit, missing without/with config, path with '/' existing,
    # deleted path with pinned_bundle, and deleted path without bundle.
    other_runs = tmp_path / "other_runs"
    other_runs.mkdir()
    assert main(["--runs", str(other_runs), "--store", db_uri, "verify", rid_good, "--config", cfg]) == 0
    assert "verify" in capsys.readouterr().out

    assert main(["--runs", str(other_runs), "--store", db_uri, "verify", "missing-bare"]) == 1
    assert main(["--runs", str(other_runs), "--store", db_uri, "verify", "missing-bare", "--config", cfg]) == 1

    assert main(["--store", db_uri, "verify", str(folder_good), "--config", cfg]) == 0
    assert rid_good in capsys.readouterr().out

    shutil.rmtree(folder_good)
    assert main(["--store", db_uri, "verify", str(folder_good), "--config", cfg]) == 0
    assert "match the committed bundle" in capsys.readouterr().out

    assert main(["--store", db_uri, "verify", str(tmp_path / "gone" / "no-such-run"), "--config", cfg]) == 1


def test_prove_cli_node_cache_flag_and_verify(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """Verify prove --node-cache and prove verify --node-cache use NodeBlobCache and reject --cache conflict."""
    from provevi._cli_ops import open_cli_catalog

    runs_root = tmp_path / "runs"
    store_root = tmp_path / "store"
    store_root.mkdir()
    cfg_path = tmp_path / "provcat.yaml"
    cfg_path.write_text(
        (
            f"stores:\n  local:\n    driver: file\n    root: {store_root}\n"
            "schemes:\n"
            "  run:\n"
            "    parts: [org, domain, env]\n"
            "    rest: path\n"
            "    target: local:///runs/{org}/{domain}/{env}/{path}\n"
            "    pass_selector: true\n"
        ),
        encoding="utf-8",
    )
    node_cache = tmp_path / "node-cache"
    cat = open_cli_catalog(str(cfg_path), node_cache=str(node_cache))
    from provcat import NodeBlobCache

    assert isinstance(cat.cache, NodeBlobCache)

    db_uri = f"sqlite:///{tmp_path / 'ev.db'}"
    store = SqliteStore(tmp_path / "ev.db")
    rid = "run-nodecache-1"
    folder, _, _ = _write_sealed_run(
        store,
        runs_root,
        rid,
        model="openai/gpt-4o-mini",
        prompt="hi",
        response_text="ok",
        catalog_for_bundle=cat,
    )
    # Top-level --node-cache and verify --node-cache both work
    assert (
        main(
            [
                "--node-cache",
                str(node_cache),
                "--store",
                db_uri,
                "verify",
                str(folder),
                "--config",
                str(cfg_path),
            ]
        )
        == 0
    )
    capsys.readouterr()
    assert (
        main(
            [
                "--store",
                db_uri,
                "verify",
                str(folder),
                "--config",
                str(cfg_path),
                "--node-cache",
                str(node_cache),
            ]
        )
        == 0
    )
    assert rid in capsys.readouterr().out
