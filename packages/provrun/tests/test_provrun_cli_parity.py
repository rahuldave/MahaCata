"""Comprehensive CLI parity and auto-visibility tests for ``provr``."""

from __future__ import annotations

import json
from pathlib import Path

import boto3
import pytest
import yaml
from moto import mock_aws

from provcat import Catalog, YamlConfig
from provevi import AppManifest, Experiment, ProjectManifest, SqliteStore, write_app, write_experiment, write_project
from provrun import RunFile, RunFileError
from provrun.cli import _resolve_store_uri, main as provr_main


@pytest.fixture
def workspace(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Build a self-contained catalog + SQLite workspace with all logical schemes configured."""
    monkeypatch.delenv("PROVEVI_STORE", raising=False)
    monkeypatch.delenv("PROVUI_EVIDENCE_DB", raising=False)
    for k, v in {"AWS_ACCESS_KEY_ID": "x", "AWS_SECRET_ACCESS_KEY": "x", "AWS_DEFAULT_REGION": "us-east-1"}.items():
        monkeypatch.setenv(k, v)

    root = tmp_path / "store"
    for sub in ("data", "models", "agents", "prompts", "skills", "answers", "profiles", "runs"):
        (root / sub).mkdir(parents=True, exist_ok=True)

    with mock_aws():
        s3 = boto3.client("s3")
        s3.create_bucket(Bucket="exps")
        s3.put_bucket_versioning(Bucket="exps", VersioningConfiguration={"Status": "Enabled"})

        cfg_path = tmp_path / "provcat.yaml"
        cfg_doc = {
            "stores": {
                "local": {"driver": "file", "root": str(root)},
            },
            "schemes": {
                "data": {
                    "parts": ["org", "domain", "env"],
                    "rest": "path",
                    "target": "local:///data/{org}/{domain}/{env}/{path}",
                    "tenant": "org",
                },
                "model": {
                    "parts": ["org", "domain", "env"],
                    "rest": "path",
                    "target": "local:///models/{org}/{domain}/{env}/{path}",
                    "tenant": "org",
                },
                "agent": {
                    "parts": ["org", "domain", "env"],
                    "rest": "path",
                    "target": "local:///agents/{org}/{domain}/{env}/{path}",
                    "tenant": "org",
                },
                "prompt": {
                    "parts": ["org", "domain", "env"],
                    "rest": "path",
                    "target": "local:///prompts/{org}/{domain}/{env}/{path}",
                    "tenant": "org",
                },
                "skill": {
                    "parts": ["org", "domain", "env"],
                    "rest": "path",
                    "target": "local:///skills/{org}/{domain}/{env}/{path}",
                    "tenant": "org",
                },
                "answer": {
                    "parts": ["org", "domain", "env"],
                    "rest": "path",
                    "target": "local:///answers/{org}/{domain}/{env}/{path}",
                    "tenant": "org",
                },
                "experiment": {
                    "parts": ["org", "domain", "env", "project", "name"],
                    "rest": "path",
                    "target": "s3://exps/{ref}/{org}/{domain}/{env}/{project}/{name}/{path}",
                    "ref": "main",
                    "tenant": "org",
                },
                "profile": {
                    "parts": ["org", "domain", "env"],
                    "rest": "path",
                    "target": "s3://exps/{ref}/profiles/{org}/{domain}/{env}/{path}",
                    "ref": "main",
                    "tenant": "org",
                },
                "run": {
                    "parts": ["org", "domain", "env", "run_id"],
                    "rest": "path",
                    "target": "local:///runs/{org}/{domain}/{env}/{run_id}/{path}",
                    "tenant": "org",
                },
            },
            "cache": {"root": str(tmp_path / "cache")},
        }
        cfg_path.write_text(yaml.safe_dump(cfg_doc, sort_keys=False), encoding="utf-8")
        cat = Catalog.open(YamlConfig(cfg_path, writable=True))

        # Seed sample data, prompt, skill, profile, project, legacy app and experiment.
        cat.put("data://acme/finance/dev/reports/acme_report.txt", b"Acme Q4 revenue was $42.5M (+12% YoY).\n")
        cat.put("prompt://acme/finance/dev/sys.txt", b"You are a precise financial analyst.")
        cat.put("prompt://acme/finance/dev/q_rev.txt", b"Extract Q4 revenue from /input/acme_report.txt.")
        cat.put("skill://acme/finance/dev/verify-math/SKILL.md", b"# Verify Math\nDouble-check totals.\n")
        from provevi import write_profile

        prof_pin_uri, _ = write_profile(
            cat,
            "profile://acme/finance/dev/standard",
            {"authority": {"default_level": "L1_DRAFT"}},
            message="init profile",
        )

        proj_uri = "project://acme/finance/dev/finqa"
        exp_uri = "experiment://acme/finance/dev/finqa/baseline"
        write_experiment(
            cat,
            exp_uri,
            Experiment("agent-eval", "Financial QA baseline", (), ("accuracy",), project=proj_uri, type="qa"),
            "init exp",
        )
        write_project(
            cat,
            proj_uri,
            ProjectManifest(kind="agent", description="Finance QA project", default_experiment=exp_uri),
        )
        other_proj_uri = "project://acme/finance/dev/other-finqa"
        write_project(
            cat,
            other_proj_uri,
            ProjectManifest(kind="agent", description="Secondary finance project"),
        )
        default_proj_uri = "project://acme/finance/dev/default"
        default_exp_uri = "experiment://acme/finance/dev/default/default"
        write_experiment(
            cat,
            default_exp_uri,
            Experiment("agent-eval", "Default finance experiment", (), ("accuracy",), project=default_proj_uri),
            "init default exp",
        )
        write_project(
            cat,
            default_proj_uri,
            ProjectManifest(kind="agent", description="Default finance project", default_experiment=default_exp_uri),
        )

        db_path = tmp_path / "evidence.db"
        runs_dir = tmp_path / "runs"
        yield {
            "tmp": tmp_path,
            "cfg": cfg_path,
            "cat": cat,
            "db": db_path,
            "db_uri": f"sqlite:///{db_path}",
            "runs": runs_dir,
            "project": proj_uri,
            "experiment": exp_uri,
            "other_project": other_proj_uri,
            "profile_pin": prof_pin_uri,
        }


def _write_run_yaml(path: Path, **overrides) -> Path:
    """Write a minimal valid run.yaml with optional overrides."""
    doc = {
        "run": {"org": "acme", "domain": "finance", "env": "dev", "actor": "analyst@acme.example"},
        "agent": {
            "name": "fin-bot",
            "backend": "litellm",
            "model": "openai/gpt-4o-mini",
            "prompt": "What was Q4 revenue?",
            "inputs": ["data://acme/finance/dev/reports/acme_report.txt"],
            "settings": {"mock_response": "Acme Q4 revenue was $42.5M."},
        },
    }
    for k, v in overrides.items():
        if k == "run":
            doc["run"].update(v)
        elif k == "agent":
            doc["agent"].update(v)
        else:
            doc[k] = v
    path.write_text(yaml.safe_dump(doc, sort_keys=False), encoding="utf-8")
    return path


def test_store_uri_env_fallback_and_auto_visibility(
    workspace: dict, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Verify _resolve_store_uri precedence and automatic SQLite persistence via PROVEVI_STORE."""
    assert _resolve_store_uri(None, None) is None
    # Core provrun ignores web-only PROVUI_EVIDENCE_DB.
    monkeypatch.setenv("PROVUI_EVIDENCE_DB", str(workspace["db"]))
    assert _resolve_store_uri(None, None) is None
    assert _resolve_store_uri(None, "sqlite:///from_yaml.db") == "sqlite:///from_yaml.db"
    assert _resolve_store_uri("sqlite:///explicit.db", "sqlite:///from_yaml.db") == "sqlite:///explicit.db"

    monkeypatch.setenv("PROVEVI_STORE", f"sqlite:///{workspace['db']}")
    assert _resolve_store_uri(None, None) == f"sqlite:///{workspace['db']}"

    # provr run without --store automatically writes to PROVEVI_STORE
    rf = _write_run_yaml(workspace["tmp"] / "env_run.yaml")
    rc = provr_main(["--runs", str(workspace["runs"]), "run", str(rf), "--config", str(workspace["cfg"])])
    assert rc == 0
    rid = json.loads(capsys.readouterr().out)["run_id"]

    store = SqliteStore(workspace["db"], create=False)
    assert store.run(rid) is not None

    # provr judge without --store uses PROVEVI_STORE automatically
    rc_j = provr_main(["--runs", str(workspace["runs"]), "judge", rid, "--metric", "has_rev", "--contains", "42.5M"])
    assert rc_j == 0
    j_out = json.loads(capsys.readouterr().out)
    assert j_out["count"] == 1 and j_out["assessments"][0]["value"] == 1.0

    # provr rerun-spec without --store reads from PROVEVI_STORE automatically
    rc_rr = provr_main(["--runs", str(workspace["runs"]), "rerun-spec", rid, "--json"])
    assert rc_rr == 0
    rr_out = json.loads(capsys.readouterr().out)
    assert rr_out["run_id"] == rid


def test_five_segment_app_without_project_and_legacy_four_segment(
    workspace: dict, capsys: pytest.CaptureFixture[str]
) -> None:
    """5-segment --app derives/validates parent project://; legacy 4-segment app:// still works."""
    rf = _write_run_yaml(workspace["tmp"] / "app_run.yaml")
    five_seg_app = "app://acme/finance/dev/finqa/web-chat"

    # 1. 5-segment --app without --project derives project://acme/finance/dev/finqa
    rc = provr_main(
        [
            "--runs",
            str(workspace["runs"]),
            "--store",
            workspace["db_uri"],
            "run",
            str(rf),
            "--config",
            str(workspace["cfg"]),
            "--app",
            five_seg_app,
        ]
    )
    assert rc == 0
    rid = json.loads(capsys.readouterr().out)["run_id"]
    store = SqliteStore(workspace["db"], create=False)
    row = store.run(rid)
    assert row is not None
    assert row["project_uri"] == workspace["project"]
    assert row["app_uri"] == five_seg_app
    assert row["experiment_id"] == "acme/finance/dev/finqa/baseline"

    # 2. Config-registered app in provcat records project_uri, app_uri, and app_sha256
    store_rw = SqliteStore(workspace["db"], create=True)
    reg_app = "app://acme/finance/dev/finqa/portal"
    app_rec = write_app(
        workspace["cat"],
        reg_app,
        AppManifest(
            name="Finance Portal",
            owner="fin@acme.example",
        ),
    )
    rc_reg = provr_main(
        [
            "--runs",
            str(workspace["runs"]),
            "--store",
            workspace["db_uri"],
            "run",
            str(rf),
            "--config",
            str(workspace["cfg"]),
            "--app",
            reg_app,
        ]
    )
    assert rc_reg == 0
    rid_reg = json.loads(capsys.readouterr().out)["run_id"]
    row_reg = store_rw.run(rid_reg)
    assert row_reg is not None
    assert row_reg["project_uri"] == workspace["project"]
    assert row_reg["app_uri"] == reg_app
    created_reg = json.loads(next(iter(store_rw.read_run(rid_reg).lines())))["data"]
    assert created_reg["app_sha256"] == app_rec.sha256

    # 3. Missing derived parent project fails cleanly with exit 1
    rc_bad = provr_main(
        [
            "--runs",
            str(workspace["runs"]),
            "--store",
            workspace["db_uri"],
            "run",
            str(rf),
            "--config",
            str(workspace["cfg"]),
            "--app",
            "app://acme/finance/dev/nonexistent/web-chat",
        ]
    )
    assert rc_bad == 1
    assert "cannot read the project" in capsys.readouterr().err

    # 4. Legacy 4-segment app://org/domain/env/name is rejected cleanly
    rc_leg = provr_main(
        [
            "--runs",
            str(workspace["runs"]),
            "--store",
            workspace["db_uri"],
            "run",
            str(rf),
            "--config",
            str(workspace["cfg"]),
            "--app",
            "app://acme/finance/dev/legacy-finqa",
        ]
    )
    assert rc_leg == 1
    assert "app://org/domain/env/project/app_name" in capsys.readouterr().err


def test_profile_pin_mock_response_and_dry_run(workspace: dict, capsys: pytest.CaptureFixture[str]) -> None:
    """Verify --profile-pin end-to-end (YAML + run + sweep), --mock-response, and --dry-run."""
    prof_pin = workspace["profile_pin"]

    # RunSettings validates profile_pin scheme
    with pytest.raises(RunFileError, match="profile_pin must start with profile://"):
        RunFile.from_dict(
            {
                "run": {"org": "acme", "domain": "finance", "env": "dev", "actor": "a", "profile_pin": "bad://x"},
                "agent": {"name": "a", "backend": "litellm", "model": "openai/gpt-4o-mini", "prompt": "hi"},
            }
        )

    # 1. --dry-run resolves pins and prints preflight summary without creating run folders
    rf_dry = _write_run_yaml(
        workspace["tmp"] / "dry_run.yaml",
        run={"profile_pin": "profile://acme/finance/dev/standard"},
        project=workspace["project"],
        agent={
            "prompt": "prompt://acme/finance/dev/q_rev.txt",
            "instructions": "prompt://acme/finance/dev/sys.txt",
            "skills": ["skill://acme/finance/dev/verify-math"],
            "settings": {},
        },
    )
    rc_dry = provr_main(
        [
            "--runs",
            str(workspace["runs"]),
            "--store",
            workspace["db_uri"],
            "run",
            str(rf_dry),
            "--config",
            str(workspace["cfg"]),
            "--dry-run",
        ]
    )
    assert rc_dry == 0
    dry_out = json.loads(capsys.readouterr().out)
    assert dry_out["dry_run"] is True and dry_out["ok"] is True
    assert dry_out["run"]["project"] == workspace["project"]
    assert dry_out["run"]["experiment"] == workspace["experiment"]
    assert dry_out["run"]["profile_pin"].startswith("profile://acme/finance/dev/standard")
    assert len(dry_out["agent"]["inputs"]) == 1
    assert len(dry_out["agent"]["skills"]) == 1
    assert not workspace["runs"].exists()

    # --dry-run fails cleanly when an input does not exist
    rf_missing = _write_run_yaml(
        workspace["tmp"] / "dry_missing.yaml",
        agent={"inputs": ["data://acme/finance/dev/reports/does_not_exist.txt"]},
    )
    assert provr_main(["run", str(rf_missing), "--config", str(workspace["cfg"]), "--dry-run"]) == 1
    capsys.readouterr()

    # 2. --mock-response + --profile-pin on provr run
    rf_mock = _write_run_yaml(workspace["tmp"] / "mock_run.yaml", agent={"settings": {}})
    rc_run = provr_main(
        [
            "--runs",
            str(workspace["runs"]),
            "--store",
            workspace["db_uri"],
            "run",
            str(rf_mock),
            "--config",
            str(workspace["cfg"]),
            "--mock-response",
            "Overridden offline answer: $42.5M",
            "--profile-pin",
            prof_pin,
        ]
    )
    assert rc_run == 0
    run_out = json.loads(capsys.readouterr().out)
    resp_text = (Path(run_out["folder"]) / "output" / "response.txt").read_text(encoding="utf-8")
    assert "Overridden offline answer: $42.5M" in resp_text
    store = SqliteStore(workspace["db"], create=False)
    row = store.run(run_out["run_id"])
    assert row is not None and row["profile_pin"] == prof_pin

    # 3. --profile-pin on provr sweep binds both coordinator and cell runs
    sw_path = workspace["tmp"] / "prof_sweep.yaml"
    sw_path.write_text(
        yaml.safe_dump(
            {
                "project": workspace["project"],
                "run": {"org": "acme", "domain": "finance", "env": "dev", "actor": "analyst@acme.example"},
                "setups": [{"name": "s1", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
                "questions": [{"id": "q1", "prompt": "Q?", "mock_response": "A."}],
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    rc_sw = provr_main(
        [
            "--runs",
            str(workspace["runs"]),
            "--store",
            workspace["db_uri"],
            "sweep",
            str(sw_path),
            "--config",
            str(workspace["cfg"]),
            "--profile-pin",
            prof_pin,
        ]
    )
    assert rc_sw == 0
    sw_out = json.loads(capsys.readouterr().out)
    dag_row = store.run(sw_out["dag_run_id"])
    cell_row = store.run(sw_out["cells"][0]["run_id"])
    assert dag_row is not None and dag_row["profile_pin"] == prof_pin
    assert cell_row is not None and cell_row["profile_pin"] == prof_pin


def test_model_and_agent_manifest_cli_crud(workspace: dict, capsys: pytest.CaptureFixture[str]) -> None:
    """Verify provr model list|show|write and provr agent list|show|write with YAML & inline flags."""
    cfg = str(workspace["cfg"])
    m_uri_1 = "model://acme/finance/dev/openai/gpt-4o-mini"
    m_uri_2 = "model://acme/finance/dev/local/qwen-7b"

    # 1. model write via inline flags
    rc_m1 = provr_main(
        [
            "model",
            "write",
            m_uri_1,
            "--config",
            cfg,
            "--provider",
            "openai",
            "--pinned-model-id",
            "gpt-4o-mini-2024-07-18",
            "--backend",
            "litellm",
            "--endpoint-kind",
            "direct",
            "--credential-ref",
            "env:OPENAI_API_KEY",
            "--allowed-env",
            "dev",
            "--allowed-env",
            "prod",
            "--json",
        ]
    )
    assert rc_m1 == 0
    m1_res = json.loads(capsys.readouterr().out)
    assert m1_res["uri"] == m_uri_1 and m1_res["sha256"]

    # 2. model write via --file + inline override
    m_file = workspace["tmp"] / "local_model.yaml"
    m_file.write_text(
        yaml.safe_dump(
            {
                "provider": "local",
                "pinned_model_id": "qwen2.5-7b-instruct",
                "backend": "litellm",
                "endpoint": {"kind": "openai_compatible", "base_url": "http://localhost:11434/v1"},
            }
        ),
        encoding="utf-8",
    )
    rc_m2 = provr_main(["model", "write", m_uri_2, "--file", str(m_file), "-m", "add local", "--config", cfg])
    assert rc_m2 == 0
    assert "sha256=" in capsys.readouterr().out

    # Invalid raw secret in credential_ref is rejected
    rc_bad_m = provr_main(
        [
            "model",
            "write",
            "model://acme/finance/dev/openai/bad",
            "--config",
            cfg,
            "--provider",
            "openai",
            "--pinned-model-id",
            "gpt-4o",
            "--credential-ref",
            "sk-raw-secret",
        ]
    )
    assert rc_bad_m == 1
    capsys.readouterr()

    # 3. model list & show (JSON and text)
    assert provr_main(["model", "list", "--config", cfg, "--json"]) == 0
    listed_m = json.loads(capsys.readouterr().out)
    assert listed_m["count"] == 2
    assert {m["uri"] for m in listed_m["models"]} == {m_uri_1, m_uri_2}

    assert provr_main(["model", "list", "--config", cfg]) == 0
    assert m_uri_1 in capsys.readouterr().out

    assert provr_main(["model", "show", m_uri_1, "--config", cfg, "--json"]) == 0
    shown_m = json.loads(capsys.readouterr().out)
    assert shown_m["pinned_model_id"] == "gpt-4o-mini-2024-07-18"
    assert shown_m["policy"]["allowed_envs"] == ["dev", "prod"]

    assert provr_main(["model", "show", m_uri_1, "--config", cfg]) == 0
    assert "gpt-4o-mini-2024-07-18" in capsys.readouterr().out

    # 4. agent write (inline & --file), list, show
    a_uri_1 = "agent://acme/finance/dev/analyst"
    a_uri_2 = "agent://acme/finance/dev/reviewer"
    rc_a1 = provr_main(
        [
            "agent",
            "write",
            a_uri_1,
            "--config",
            cfg,
            "--model",
            m_uri_1,
            "--system-prompt",
            "prompt://acme/finance/dev/sys.txt",
            "--skill",
            "skill://acme/finance/dev/verify-math",
            "--tool",
            "read_file",
            "--tool",
            "grep_file",
            "--json",
        ]
    )
    assert rc_a1 == 0
    assert json.loads(capsys.readouterr().out)["uri"] == a_uri_1

    a_file = workspace["tmp"] / "reviewer.yaml"
    a_file.write_text(
        yaml.safe_dump({"model": m_uri_2, "system_prompt": "Review carefully.", "tools": ["read_file"]}),
        encoding="utf-8",
    )
    assert provr_main(["agent", "write", a_uri_2, "--file", str(a_file), "--config", cfg]) == 0
    capsys.readouterr()

    assert provr_main(["agent", "list", "--config", cfg, "--json"]) == 0
    listed_a = json.loads(capsys.readouterr().out)
    assert listed_a["count"] == 2
    assert {a["uri"] for a in listed_a["agents"]} == {a_uri_1, a_uri_2}

    assert provr_main(["agent", "list", "--config", cfg]) == 0
    assert a_uri_1 in capsys.readouterr().out

    assert provr_main(["agent", "show", a_uri_1, "--config", cfg, "--json"]) == 0
    shown_a = json.loads(capsys.readouterr().out)
    assert shown_a["model"] == m_uri_1
    assert shown_a["tools"] == ["read_file", "grep_file"]
    assert shown_a["skills"] == ["skill://acme/finance/dev/verify-math"]


def test_lint_and_dag_subcommands(workspace: dict, capsys: pytest.CaptureFixture[str]) -> None:
    """Verify provr lint and provr dag (mermaid, text, json) including root/dependent/standalone classes."""
    sweep_file = workspace["tmp"] / "dag_sweep.yaml"
    sweep_doc = {
        "project": workspace["project"],
        "run": {"org": "acme", "domain": "finance", "env": "dev", "actor": "analyst@acme.example"},
        "setups": [{"name": "base", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
        "questions": [
            {
                "id": "company_overview",
                "prompt": "Summarize company.",
                "inputs": ["data://acme/finance/dev/reports/acme_report.txt"],
            },
            {
                "id": "revenue_analysis",
                "prompt": "Analyze revenue using overview.",
                "depends_on": ["company_overview"],
            },
            {
                "id": "strategic_outlook",
                "prompt": "Synthesize outlook.",
                "depends_on": ["company_overview", "revenue_analysis"],
            },
            {
                "id": "standalone_check",
                "prompt": "Independent compliance check.",
            },
        ],
    }
    sweep_file.write_text(yaml.safe_dump(sweep_doc, sort_keys=False), encoding="utf-8")

    # 1. provr lint valid (text & JSON, with --config)
    assert provr_main(["lint", str(sweep_file), "--config", str(workspace["cfg"])]) == 0
    assert "ok" in capsys.readouterr().out
    assert provr_main(["lint", str(sweep_file), "--config", str(workspace["cfg"]), "--json"]) == 0
    lint_j = json.loads(capsys.readouterr().out)
    assert lint_j["ok"] is True

    # 2. provr lint invalid (missing project in catalog) exits 1
    bad_sweep = workspace["tmp"] / "bad_sweep.yaml"
    bad_sweep.write_text(
        yaml.safe_dump({**sweep_doc, "project": "project://acme/finance/dev/missing"}, sort_keys=False),
        encoding="utf-8",
    )
    assert provr_main(["lint", str(bad_sweep), "--config", str(workspace["cfg"]), "--json"]) == 1
    bad_j = json.loads(capsys.readouterr().out)
    assert bad_j["ok"] is False and any(i["path"] == "project" for i in bad_j["issues"])

    # 3. provr dag --format mermaid|text|json
    assert provr_main(["dag", str(sweep_file), "--format", "mermaid"]) == 0
    mermaid = capsys.readouterr().out
    assert mermaid.startswith("flowchart TD\n")
    assert "company_overview --> revenue_analysis" in mermaid
    assert "revenue_analysis --> strategic_outlook" in mermaid
    assert "classDef root " in mermaid
    assert "classDef dependent " in mermaid
    assert "classDef standalone " in mermaid
    assert "class company_overview root" in mermaid
    assert "class revenue_analysis,strategic_outlook dependent" in mermaid
    assert "class standalone_check standalone" in mermaid

    assert provr_main(["dag", str(sweep_file), "--format", "text"]) == 0
    text_dag = capsys.readouterr().out
    assert "1. company_overview (root)" in text_dag
    assert "standalone_check (standalone)" in text_dag

    assert provr_main(["dag", str(sweep_file), "--format", "json"]) == 0
    json_dag = json.loads(capsys.readouterr().out)
    assert json_dag["order"] == ["company_overview", "revenue_analysis", "strategic_outlook", "standalone_check"]
    assert len(json_dag["edges"]) == 3
    kinds = {n["id"]: n["kind"] for n in json_dag["nodes"]}
    assert kinds == {
        "company_overview": "root",
        "revenue_analysis": "dependent",
        "strategic_outlook": "dependent",
        "standalone_check": "standalone",
    }


def test_rerun_spec_sqlite_file_store_and_reexecute(workspace: dict, capsys: pytest.CaptureFixture[str]) -> None:
    """provr rerun-spec emits valid run.yaml from SQLite or FileStore that re-executes via provr run."""
    prof_pin = workspace["profile_pin"]
    rf = _write_run_yaml(
        workspace["tmp"] / "orig.yaml",
        project=workspace["project"],
        app="app://acme/finance/dev/finqa/web-chat",
        agent={"skills": ["skill://acme/finance/dev/verify-math"]},
    )
    rc = provr_main(
        [
            "run",
            str(rf),
            "--runs",
            str(workspace["runs"]),
            "--store",
            workspace["db_uri"],
            "--config",
            str(workspace["cfg"]),
            "--profile-pin",
            prof_pin,
        ]
    )
    assert rc == 0
    orig_rid = json.loads(capsys.readouterr().out)["run_id"]

    # Export YAML from SQLite store (subcommand-level --store flag)
    rc_rr = provr_main(["rerun-spec", orig_rid, "--store", workspace["db_uri"], "--runs", str(workspace["runs"])])
    assert rc_rr == 0
    emitted_yaml = capsys.readouterr().out
    parsed_rf = RunFile.from_yaml(emitted_yaml)
    assert parsed_rf.project == workspace["project"]
    assert parsed_rf.app == "app://acme/finance/dev/finqa/web-chat"
    assert parsed_rf.settings.profile_pin == prof_pin
    assert parsed_rf.agent.skills == ["skill://acme/finance/dev/verify-math"]
    assert all("/skills/" not in inp.uri for inp in parsed_rf.agent.inputs)

    # Re-execute emitted run.yaml directly with provr run
    re_path = workspace["tmp"] / "reconstructed.yaml"
    re_path.write_text(emitted_yaml, encoding="utf-8")
    rc_re = provr_main(
        [
            "run",
            str(re_path),
            "--runs",
            str(workspace["runs"]),
            "--store",
            workspace["db_uri"],
            "--config",
            str(workspace["cfg"]),
        ]
    )
    assert rc_re == 0
    assert json.loads(capsys.readouterr().out)["status"] == "completed"

    # Also works from plain FileStore folder without SQLite
    file_runs = workspace["tmp"] / "file_runs"
    rc_f = provr_main(["run", str(rf), "--runs", str(file_runs), "--config", str(workspace["cfg"])])
    assert rc_f == 0
    file_rid = json.loads(capsys.readouterr().out)["run_id"]
    rc_frr = provr_main(["rerun-spec", file_rid, "--runs", str(file_runs), "--json"])
    assert rc_frr == 0
    frr_out = json.loads(capsys.readouterr().out)
    assert frr_out["run_id"] == file_rid
    assert frr_out["run_file"]["agent"]["name"] == "fin-bot"


def test_judge_code_file_reference_agentic_and_elo_cli(
    workspace: dict, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Exercise all new provr judge CLI modes: --code-file (structured & simple), reference, agentic, elo."""
    cat = workspace["cat"]
    cfg = str(workspace["cfg"])
    db_uri = workspace["db_uri"]
    runs_dir = str(workspace["runs"])

    # Seed cataloged reference answers under answer://acme/finance/dev/finqa/
    cat.put(
        "answer://acme/finance/dev/finqa/revenue_analysis/acme_report.md",
        b"Acme Q4 revenue reached $42.5M (+12% YoY).",
    )
    cat.put(
        "answer://acme/finance/dev/finqa/overview.txt",
        b"Acme Corp is a diversified widgets manufacturer.",
    )

    # Execute a 2-setup x 1-question sweep to produce candidate runs with dotted run IDs & inputs
    sw_path = workspace["tmp"] / "eval_sweep.yaml"
    sw_path.write_text(
        yaml.safe_dump(
            {
                "project": workspace["project"],
                "run": {
                    "org": "acme",
                    "domain": "finance",
                    "env": "dev",
                    "actor": "analyst@acme.example",
                    "bundle_scheme": "run",
                },
                "setups": [
                    {
                        "name": "precise-bot",
                        "backend": "litellm",
                        "model": "openai/gpt-4o-mini",
                        "settings": {"mock_response": "Acme Q4 revenue reached $42.5M (+12% YoY)."},
                    },
                    {
                        "name": "vague-bot",
                        "backend": "litellm",
                        "model": "openai/gpt-4o-mini",
                        "settings": {"mock_response": "Revenue increased modestly."},
                    },
                ],
                "questions": [
                    {
                        "id": "revenue_analysis",
                        "prompt": "Report Acme Q4 revenue.",
                        "inputs": ["data://acme/finance/dev/reports/acme_report.txt"],
                    },
                ],
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    rc_sw = provr_main(["sweep", str(sw_path), "--runs", runs_dir, "--store", db_uri, "--config", cfg])
    assert rc_sw == 0
    sw_res = json.loads(capsys.readouterr().out)
    rid_a = sw_res["cells"][0]["run_id"]
    rid_b = sw_res["cells"][1]["run_id"]

    # 1a. --code-file with structured judge(...) returning multi-criterion eval_criteria
    ep_judge = workspace["tmp"] / "precision_checker.py"
    ep_judge.write_text(
        "def judge(*, response, question, file, context, reference_answer, trace, eval_criteria, config):\n"
        "    assert question == 'revenue_analysis'\n"
        "    assert file == 'acme_report.txt'\n"
        "    assert reference_answer and '42.5M' in reference_answer\n"
        "    assert isinstance(trace, list) and len(trace) > 0\n"
        "    has_num = '42.5M' in response\n"
        "    has_yoy = '12%' in response\n"
        "    score = (1.0 if has_num else 0.0) * 0.5 + (1.0 if has_yoy else 0.0) * 0.5\n"
        "    return {\n"
        "        'score': score,\n"
        "        'rationale': f'num={has_num}, yoy={has_yoy}',\n"
        "        'eval_criteria': {\n"
        "            'numeric_precision': 1.0 if has_num else 0.0,\n"
        "            'yoy_growth_match': {'score': 1.0 if has_yoy else 0.0, 'rationale': 'checked YoY'},\n"
        "        },\n"
        "    }\n",
        encoding="utf-8",
    )
    rc_ep = provr_main(
        [
            "judge",
            rid_a,
            rid_b,
            "--runs",
            runs_dir,
            "--store",
            db_uri,
            "--config",
            cfg,
            "--metric",
            "precision_overall",
            "--code-file",
            str(ep_judge),
            "--answers-prefix",
            "answer://acme/finance/dev/finqa",
        ]
    )
    assert rc_ep == 0
    ep_out = json.loads(capsys.readouterr().out)
    # 2 runs x 2 sub-criteria = 4 assessments (no redundant aggregate precision_overall double-counting)
    assert ep_out["count"] == 4
    by_target_metric = {(a["target_id"], a["name"]): a["value"] for a in ep_out["assessments"]}
    assert (rid_a, "precision_overall") not in by_target_metric
    assert (rid_b, "precision_overall") not in by_target_metric
    assert by_target_metric[(rid_a, "numeric_precision")] == 1.0
    assert by_target_metric[(rid_a, "yoy_growth_match")] == 1.0
    assert by_target_metric[(rid_b, "numeric_precision")] == 0.0
    assert by_target_metric[(rid_b, "yoy_growth_match")] == 0.0
    assert all(a["metadata"]["parent_metric"] == "precision_overall" for a in ep_out["assessments"])

    # 1b. --code-file with simple evaluate(text, row) function
    simple_judge = workspace["tmp"] / "simple_eval.py"
    simple_judge.write_text(
        "def evaluate(text, row):\n    return (1.0 if 'revenue' in text.lower() else 0.0, 'checked keyword')\n",
        encoding="utf-8",
    )
    rc_sm = provr_main(
        [
            "judge",
            rid_a,
            "--runs",
            runs_dir,
            "--store",
            db_uri,
            "--metric",
            "mentions_revenue",
            "--code-file",
            str(simple_judge),
        ]
    )
    assert rc_sm == 0
    sm_out = json.loads(capsys.readouterr().out)
    assert sm_out["count"] == 1 and sm_out["assessments"][0]["value"] == 1.0

    # 2a. --kind reference with --answers-prefix (deterministic token F1)
    rc_ref = provr_main(
        [
            "judge",
            rid_a,
            rid_b,
            "--runs",
            runs_dir,
            "--store",
            db_uri,
            "--config",
            cfg,
            "--kind",
            "reference",
            "--metric",
            "ref_f1",
            "--answers-prefix",
            "answer://acme/finance/dev/finqa",
        ]
    )
    assert rc_ref == 0
    ref_out = json.loads(capsys.readouterr().out)
    assert ref_out["kind"] == "reference" and ref_out["count"] == 2
    assert ref_out["assessments"][0]["value"] == 1.0
    assert ref_out["assessments"][1]["value"] < 0.5

    # 2b. --kind reference with --reference-text and LLM --model
    rc_ref_llm = provr_main(
        [
            "judge",
            rid_a,
            "--runs",
            runs_dir,
            "--store",
            db_uri,
            "--config",
            cfg,
            "--kind",
            "reference",
            "--metric",
            "ref_llm",
            "--reference-text",
            "Acme Q4 revenue reached $42.5M.",
            "--model",
            "openai/gpt-4o-mini",
            "--mock-response",
            '{"score": 0.98, "rationale": "Exact match"}',
        ]
    )
    assert rc_ref_llm == 0
    ref_llm_out = json.loads(capsys.readouterr().out)
    assert ref_llm_out["assessments"][0]["source"] == "judge"
    assert ref_llm_out["assessments"][0]["value"] == 0.98

    # 3a. --kind agentic with --tools defaults to pydantic-ai backend (scripted FunctionModel with real tool call)
    from pydantic_ai.messages import ModelResponse, TextPart, ToolCallPart
    from pydantic_ai.models.function import FunctionModel

    from provrun.backends import load_backend as real_load_backend
    from provrun.backends.pydantic_ai import PydanticAIBackend

    def _agentic_fn(messages, _info):
        """Invoke add_note once and then return a JSON score."""
        n = sum(1 for m in messages if isinstance(m, ModelResponse))
        if n == 0:
            return ModelResponse(
                parts=[ToolCallPart("add_note", {"text": "verified revenue", "refs": []}, tool_call_id="c0")]
            )
        return ModelResponse(parts=[TextPart('{"score": 0.94, "rationale": "Audited with tools"}')])

    def _patched_load_backend(name: str):
        """Inject scripted FunctionModel for pydantic-ai during offline agentic judge CLI test."""
        if name == "pydantic-ai":
            return PydanticAIBackend(model=FunctionModel(_agentic_fn))
        return real_load_backend(name)

    with monkeypatch.context() as mp:
        mp.setattr("provrun.runner.load_backend", _patched_load_backend)
        rc_ag_tools = provr_main(
            [
                "judge",
                rid_a,
                "--runs",
                runs_dir,
                "--store",
                db_uri,
                "--config",
                cfg,
                "--kind",
                "agentic",
                "--metric",
                "agentic_tools_audit",
                "--model",
                "test",
                "--tools",
                "grep_file,add_note",
            ]
        )
    assert rc_ag_tools == 0
    ag_tools_out = json.loads(capsys.readouterr().out)
    assert ag_tools_out["kind"] == "agentic" and ag_tools_out["count"] == 1
    assert ag_tools_out["assessments"][0]["metadata"]["judge_mode"] == "agentic"
    assert ag_tools_out["assessments"][0]["metadata"]["tools"] == ["grep_file", "add_note"]
    assert ag_tools_out["assessments"][0]["metadata"]["tool_calls"] == 1
    assert ag_tools_out["assessments"][0]["value"] == 0.94

    # 3b. --kind agentic with --backend litellm and --mock-response
    rc_ag = provr_main(
        [
            "judge",
            rid_a,
            "--runs",
            runs_dir,
            "--store",
            db_uri,
            "--config",
            cfg,
            "--kind",
            "agentic",
            "--metric",
            "agentic_grounded",
            "--model",
            "openai/gpt-4o-mini",
            "--backend",
            "litellm",
            "--no-stage-bundle",
            "--mock-response",
            '{"score": 0.92, "rationale": "Verified in bundle"}',
        ]
    )
    assert rc_ag == 0
    ag_out = json.loads(capsys.readouterr().out)
    assert ag_out["kind"] == "agentic" and ag_out["count"] == 1
    assert ag_out["assessments"][0]["metadata"]["judge_mode"] == "agentic"
    assert ag_out["assessments"][0]["value"] == 0.92

    # 4. --kind elo with --model and --question records pairwise vote & computes Elo ratings
    rc_elo = provr_main(
        [
            "judge",
            rid_a,
            rid_b,
            "--runs",
            runs_dir,
            "--store",
            db_uri,
            "--config",
            cfg,
            "--kind",
            "elo",
            "--question",
            "revenue_analysis",
            "--model",
            "openai/gpt-4o-mini",
            "--mock-response",
            '{"winner": "a", "rationale": "Includes exact $42.5M figure"}',
        ]
    )
    assert rc_elo == 0
    elo_out = json.loads(capsys.readouterr().out)
    assert elo_out["kind"] == "elo" and elo_out["question"] == "revenue_analysis"
    assert elo_out["count"] == 1 and elo_out["votes"][0]["winner"] == "a"
    assert len(elo_out["ratings"]) == 2
    assert elo_out["ratings"][0]["player"].endswith("/precise-bot")

    # --experiment skips DAG coordinator runs automatically
    rc_exp = provr_main(
        [
            "judge",
            "--experiment",
            workspace["experiment"],
            "--runs",
            runs_dir,
            "--store",
            db_uri,
            "--metric",
            "exp_check",
            "--contains",
            "revenue",
        ]
    )
    assert rc_exp == 0
    exp_out = json.loads(capsys.readouterr().out)
    assert exp_out["count"] == 2

    # --experiment also skips runs referenced by assessment metadata.judge_run_id (even with legacy run_kind='agent')
    store = SqliteStore(workspace["db"], create=True)
    store.record_assessment(
        target_kind="run",
        target_id=rid_a,
        name="legacy_judge_link",
        value=1.0,
        source="judge",
        metadata={"judge_run_id": rid_b},
    )
    rc_exp2 = provr_main(
        [
            "judge",
            "--experiment",
            workspace["experiment"],
            "--runs",
            runs_dir,
            "--store",
            db_uri,
            "--metric",
            "exp_check_legacy",
            "--contains",
            "revenue",
        ]
    )
    assert rc_exp2 == 0
    exp_out2 = json.loads(capsys.readouterr().out)
    assert exp_out2["count"] == 1 and exp_out2["assessments"][0]["target_id"] == rid_a


def test_project_app_validation_dag_fail_fast_and_gap_fill_isolation(
    workspace: dict, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Verify 5-seg app/project validation, DagRunExecutor fail-fast, and app/profile_pin gap-fill isolation."""
    from provrun import DagRunExecutor, RunSettingError
    from provrun.runner import _resolve_project_and_app
    from provrun.sweep import SweepSpec, _find_existing_cell_run

    cat = workspace["cat"]
    store = SqliteStore(workspace["db"], create=True)
    proj = workspace["project"]
    runs_dir = workspace["runs"]

    # 1. Mismatched 5-seg --app vs --project refused
    with pytest.raises(RunSettingError, match="belongs to project"):
        _resolve_project_and_app(cat, proj, "app://acme/finance/dev/otherproj/web-chat")

    # Reserved app name refused
    with pytest.raises(RunSettingError, match="reserved"):
        _resolve_project_and_app(cat, proj, "app://acme/finance/dev/finqa/runs")

    # Selector-carrying, non-app://, or non-5-segment --app with --project refused
    with pytest.raises(RunSettingError, match="selector"):
        _resolve_project_and_app(cat, proj, "app://acme/finance/dev/finqa/web-chat?at=commit:abc")
    with pytest.raises(RunSettingError, match="app://"):
        _resolve_project_and_app(cat, proj, "project://acme/finance/dev/finqa")
    with pytest.raises(RunSettingError, match="app://org/domain/env/project/app_name"):
        _resolve_project_and_app(cat, proj, "app://evil/other/prod/wrong")
    with pytest.raises(RunSettingError, match="app://org/domain/env/project/app_name"):
        _resolve_project_and_app(cat, proj, "app://acme/short")

    # 2. DagRunExecutor fails fast on invalid/mismatched --app WITHOUT creating a coordinator row
    before_runs = store.list_runs()
    bad_sweep = SweepSpec.from_dict(
        {
            "project": proj,
            "app": "app://acme/finance/dev/otherproj/web-chat",
            "run": {
                "org": "acme",
                "domain": "finance",
                "env": "dev",
                "actor": "analyst@acme.example",
            },
            "setups": [
                {
                    "name": "bot-a",
                    "backend": "litellm",
                    "model": "openai/gpt-4o-mini",
                    "settings": {"mock_response": "ok"},
                }
            ],
            "questions": [{"id": "q1", "prompt": "Hello"}],
        }
    )
    with pytest.raises(RunSettingError, match="belongs to project"):
        DagRunExecutor(bad_sweep, catalog=cat, runs_root=runs_dir, store=store).execute_sync()
    assert len(store.list_runs()) == len(before_runs)

    # 3. _find_existing_cell_run & DagRunExecutor do NOT collide across app_uri or pinned vs unpinned profile_pin
    prof_pin = cat.fs(register=False).pin("profile://acme/finance/dev/standard/profile.yaml")
    base_sweep_dict = {
        "project": proj,
        "run": {
            "org": "acme",
            "domain": "finance",
            "env": "dev",
            "actor": "analyst@acme.example",
        },
        "setups": [
            {
                "name": "iso-bot",
                "backend": "litellm",
                "model": "openai/gpt-4o-mini",
                "settings": {"mock_response": "isolated answer"},
            }
        ],
        "questions": [{"id": "q_iso", "prompt": "Check isolation"}],
        "skip_existing": True,
    }
    app_a = "app://acme/finance/dev/finqa/web-chat"
    app_b = "app://acme/finance/dev/finqa/slack-bot"

    res_a1 = DagRunExecutor(
        SweepSpec.from_dict(base_sweep_dict),
        catalog=cat,
        runs_root=runs_dir,
        store=store,
        app=app_a,
    ).execute_sync()
    assert res_a1.executed == 1 and res_a1.skipped == 0
    rid_a1 = res_a1.cells[0].run_id
    assert rid_a1 is not None

    # Same app, unpinned -> reuses rid_a1
    res_a2 = DagRunExecutor(
        SweepSpec.from_dict(base_sweep_dict),
        catalog=cat,
        runs_root=runs_dir,
        store=store,
        app=app_a,
    ).execute_sync()
    assert res_a2.executed == 0 and res_a2.skipped == 1 and res_a2.cells[0].run_id == rid_a1

    # Different app under same project -> must NOT reuse rid_a1
    res_b1 = DagRunExecutor(
        SweepSpec.from_dict(base_sweep_dict),
        catalog=cat,
        runs_root=runs_dir,
        store=store,
        app=app_b,
    ).execute_sync()
    assert res_b1.executed == 1 and res_b1.skipped == 0 and res_b1.cells[0].run_id != rid_a1

    # Same app, now pinned with profile_pin -> must NOT reuse unpinned rid_a1
    res_a_pinned = DagRunExecutor(
        SweepSpec.from_dict(base_sweep_dict),
        catalog=cat,
        runs_root=runs_dir,
        store=store,
        app=app_a,
        profile_pin=prof_pin,
    ).execute_sync()
    assert res_a_pinned.executed == 1 and res_a_pinned.skipped == 0
    rid_a_pinned = res_a_pinned.cells[0].run_id
    assert rid_a_pinned != rid_a1

    # Direct _find_existing_cell_run checks: pinned vs unpinned and cross-app isolation
    row_pinned = store.run(rid_a_pinned)
    assert row_pinned is not None
    common_kw = dict(
        agent_id=row_pinned["agent_id"],
        spec_hash=row_pinned["spec_sha256"],
        experiment=workspace["experiment"],
        project=proj,
        mode="lenient",
        bundle_scheme=None,
        parent_run=None,
        prompt="Check isolation",
        expected_inputs=(),
        catalog=cat,
        env="dev",
    )
    # Pinned query matches pinned run, not unpinned
    found_pinned = _find_existing_cell_run(store, app=app_a, profile_pin=prof_pin, **common_kw)
    assert found_pinned is not None and found_pinned["run_id"] == rid_a_pinned
    # Unpinned query matches unpinned run, not pinned
    found_unpinned = _find_existing_cell_run(store, app=app_a, profile_pin=None, **common_kw)
    assert found_unpinned is not None and found_unpinned["run_id"] == rid_a1
    # Project-only (app=None) must NOT match app_a or app_b runs
    assert _find_existing_cell_run(store, app=None, profile_pin=None, **common_kw) is None
    # Different app with same profile_pin must NOT match app_a pinned run
    assert _find_existing_cell_run(store, app=app_b, profile_pin=prof_pin, **common_kw) is None
    # Different profile_pin must NOT match
    assert (
        _find_existing_cell_run(store, app=app_a, profile_pin="profile://acme/finance/dev/other/p.yaml", **common_kw)
        is None
    )

    # CLI check: mismatched --app vs --project exits 1 cleanly
    rf_path = workspace["tmp"] / "mismatch_run.yaml"
    rf_path.write_text(
        yaml.safe_dump(
            {
                "run": {"org": "acme", "domain": "finance", "env": "dev", "actor": "a@acme.example"},
                "agent": {
                    "name": "m-bot",
                    "backend": "litellm",
                    "model": "openai/gpt-4o-mini",
                    "prompt": "Hi",
                    "settings": {"mock_response": "hello"},
                },
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    rc_bad = provr_main(
        [
            "run",
            str(rf_path),
            "--runs",
            str(runs_dir),
            "--store",
            workspace["db_uri"],
            "--config",
            str(workspace["cfg"]),
            "--project",
            proj,
            "--app",
            "app://acme/finance/dev/wrongproj/web-chat",
        ]
    )
    assert rc_bad == 1
    assert "belongs to project" in capsys.readouterr().err


def test_code_judge_validation_and_missing_reference_handling(
    workspace: dict, capsys: pytest.CaptureFixture[str]
) -> None:
    """Verify CodeJudge validation, no double-counting, atomic per-run checks, and clean missing-ref errors."""
    from provevi import ProveviError
    from provrun import CodeJudge

    store = SqliteStore(workspace["db"], create=True)
    cfg = str(workspace["cfg"])
    db_uri = workspace["db_uri"]
    runs_dir = str(workspace["runs"])

    # Create one candidate run
    rf_path = workspace["tmp"] / "cj_run.yaml"
    rf_path.write_text(
        yaml.safe_dump(
            {
                "project": workspace["project"],
                "run": {
                    "org": "acme",
                    "domain": "finance",
                    "env": "dev",
                    "actor": "analyst@acme.example",
                    "bundle_scheme": "run",
                },
                "agent": {
                    "name": "cj-bot",
                    "backend": "litellm",
                    "model": "openai/gpt-4o-mini",
                    "prompt": "Say 42",
                    "settings": {"mock_response": "The answer is 42."},
                },
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    assert provr_main(["run", str(rf_path), "--runs", runs_dir, "--store", db_uri, "--config", cfg]) == 0
    rid = json.loads(capsys.readouterr().out)["run_id"]

    # 1. eval_criteria records ONLY sub-criteria (no aggregate double-count) with primary metadata
    res_ec = CodeJudge(
        store,
        run_ids=[rid],
        metric_name="overall_grade",
        evaluator=lambda _t, _r: {
            "acceptable": True,
            "explanation": "all criteria passed",
            "eval_criteria": {
                "clarity": {"acceptable": True, "explanation": "clear"},
                "accuracy": 0.9,
            },
        },
        catalog=workspace["cat"],
        runs_root=workspace["runs"],
    ).execute_sync()
    assert [a["name"] for a in res_ec] == ["clarity", "accuracy"]
    assert res_ec[0]["value"] == 1.0
    assert res_ec[0]["metadata"]["parent_metric"] == "overall_grade"
    assert res_ec[0]["metadata"]["acceptable"] is True
    assert res_ec[0]["metadata"]["explanation"] == "all criteria passed"

    # 2. Whitespace-padded collision " my_metric " is stripped before checking collision with metric_name
    res_col = CodeJudge(
        store,
        run_ids=[rid],
        metric_name="my_metric",
        evaluator=lambda _t, _r: {
            "score": 0.75,
            "eval_criteria": {
                " my_metric ": 0.75,
                "sub_check": 1.0,
            },
        },
        catalog=workspace["cat"],
        runs_root=workspace["runs"],
    ).execute_sync()
    assert [a["name"] for a in res_col] == ["sub_check"]

    # 3. acceptable-only dict without eval_criteria maps True->1.0 and False->0.0 (never passes raw dict)
    res_acc_t = CodeJudge(
        store,
        run_ids=[rid],
        metric_name="acc_pass",
        evaluator=lambda _t, _r: {"acceptable": True, "explanation": "good"},
        catalog=workspace["cat"],
        runs_root=workspace["runs"],
    ).execute_sync()
    assert len(res_acc_t) == 1 and res_acc_t[0]["value"] == 1.0 and res_acc_t[0]["rationale"] == "good"

    res_acc_f = CodeJudge(
        store,
        run_ids=[rid],
        metric_name="acc_fail",
        evaluator=lambda _t, _r: {"acceptable": False},
        catalog=workspace["cat"],
        runs_root=workspace["runs"],
    ).execute_sync()
    assert len(res_acc_f) == 1 and res_acc_f[0]["value"] == 0.0

    # Dict with no score/value/acceptable/eval_criteria raises ProveviError (never passes raw dict)
    count_before = len(store.assessments(target_id=rid))
    with pytest.raises(ProveviError, match="must include"):
        CodeJudge(
            store,
            run_ids=[rid],
            metric_name="bad_dict",
            evaluator=lambda _t, _r: {"explanation": "missing score"},
            catalog=workspace["cat"],
            runs_root=workspace["runs"],
        ).execute_sync()
    assert len(store.assessments(target_id=rid)) == count_before

    # 4. Bad 1-tuple and 4-tuple raise ProveviError without partial writes
    for bad_ret in [(0.5,), (0.5, "ok", {}, "extra")]:
        with pytest.raises(ProveviError, match="2 or 3 elements"):
            CodeJudge(
                store,
                run_ids=[rid],
                metric_name="bad_tuple",
                evaluator=lambda _t, _r, br=bad_ret: br,
                catalog=workspace["cat"],
                runs_root=workspace["runs"],
            ).execute_sync()
    assert len(store.assessments(target_id=rid)) == count_before

    # 5. Invalid criterion raises ProveviError BEFORE writing any rows (no partial writes for that run)
    with pytest.raises(ProveviError):
        CodeJudge(
            store,
            run_ids=[rid],
            metric_name="atomic_check",
            evaluator=lambda _t, _r: {
                "eval_criteria": {
                    "should_not_persist": 1.0,
                    "broken_crit": {"no_score_here": True},
                }
            },
            catalog=workspace["cat"],
            runs_root=workspace["runs"],
        ).execute_sync()
    assert len(store.assessments(target_id=rid)) == count_before
    assert not any(a["name"] == "should_not_persist" for a in store.assessments(target_id=rid))

    # 6. Missing --reference-uri exits 1 cleanly (both --kind reference and --code-file)
    rc_missing_ref = provr_main(
        [
            "judge",
            rid,
            "--runs",
            runs_dir,
            "--store",
            db_uri,
            "--config",
            cfg,
            "--kind",
            "reference",
            "--metric",
            "ref_missing",
            "--reference-uri",
            "answer://acme/finance/dev/does_not_exist.txt",
        ]
    )
    assert rc_missing_ref == 1
    assert "cannot read reference answer" in capsys.readouterr().err

    jfile = workspace["tmp"] / "needs_ref_judge.py"
    jfile.write_text("def judge(*, response, reference_answer):\n    return {'acceptable': bool(reference_answer)}\n")
    rc_code_missing_ref = provr_main(
        [
            "judge",
            rid,
            "--runs",
            runs_dir,
            "--store",
            db_uri,
            "--config",
            cfg,
            "--metric",
            "code_ref_missing",
            "--code-file",
            str(jfile),
            "--reference-uri",
            "answer://acme/finance/dev/does_not_exist.txt",
        ]
    )
    assert rc_code_missing_ref == 1
    assert "cannot read reference answer" in capsys.readouterr().err

    # Missing / unmatched --answers-prefix with --code-file exits 1 cleanly (never silently ref_answer=None)
    rc_code_missing_prefix = provr_main(
        [
            "judge",
            rid,
            "--runs",
            runs_dir,
            "--store",
            db_uri,
            "--config",
            cfg,
            "--metric",
            "code_prefix_missing",
            "--code-file",
            str(jfile),
            "--answers-prefix",
            "answer://acme/finance/dev/no_such_dir",
        ]
    )
    assert rc_code_missing_prefix == 1
    assert capsys.readouterr().err.strip()


def test_dry_run_does_not_create_nonexistent_sqlite_file(workspace: dict, capsys: pytest.CaptureFixture[str]) -> None:
    """provr run --dry-run --store sqlite:///nonexistent.db must NOT create the SQLite file on disk."""
    rf_path = workspace["tmp"] / "dry_run_no_db.yaml"
    rf_path.write_text(
        yaml.safe_dump(
            {
                "project": workspace["project"],
                "run": {
                    "org": "acme",
                    "domain": "finance",
                    "env": "dev",
                    "actor": "analyst@acme.example",
                },
                "agent": {
                    "name": "dry-bot",
                    "backend": "litellm",
                    "model": "openai/gpt-4o-mini",
                    "prompt": "Hello",
                },
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    missing_db = workspace["tmp"] / "never_created" / "nonexistent.db"
    assert not missing_db.exists()
    rc = provr_main(
        [
            "run",
            str(rf_path),
            "--dry-run",
            "--store",
            f"sqlite:///{missing_db}",
            "--config",
            str(workspace["cfg"]),
        ]
    )
    assert rc == 0
    out = json.loads(capsys.readouterr().out)
    assert out["dry_run"] is True and out["ok"] is True
    assert not missing_db.exists()
    assert not missing_db.parent.exists()


def test_cli_dry_run_lint_and_manifest_edge_cases(
    workspace: dict, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Cover edge cases in _resolve_store_uri, _dry_run_preflight, cmd_run, cmd_lint, cmd_model and cmd_agent."""
    from dataclasses import replace

    from provrun import RunSettingError
    from provrun.cli import _dry_run_preflight
    from provrun.spec import InputSpec

    # _resolve_store_uri preserves explicit URI forms in PROVEVI_STORE
    monkeypatch.setenv("PROVEVI_STORE", "sqlite:///already.db")
    assert _resolve_store_uri(None, None) == "sqlite:///already.db"
    monkeypatch.setenv("PROVEVI_STORE", "file")
    assert _resolve_store_uri(None, None) == "file"
    monkeypatch.delenv("PROVEVI_STORE")

    cat = workspace["cat"]
    cfg = str(workspace["cfg"])
    rf_path = _write_run_yaml(workspace["tmp"] / "edge_dry.yaml")
    rf = RunFile.load(rf_path)

    # _dry_run_preflight: unknown backend
    rf_bad_backend = replace(rf, agent=replace(rf.agent, backend="no-such-backend"))
    with pytest.raises(RunSettingError):
        _dry_run_preflight(
            rf_bad_backend,
            catalog=cat,
            store=None,
            store_uri=None,
            mode=None,
            bundle_scheme=None,
            app=None,
            project=None,
            profile_pin=None,
        )

    # _dry_run_preflight: pinned_read input mode refused
    rf_pinned_read = replace(
        rf,
        agent=replace(
            rf.agent, inputs=[InputSpec("data://acme/finance/dev/reports/acme_report.txt", mode="pinned_read")]
        ),
    )
    with pytest.raises(RunSettingError, match="pinned_read"):
        _dry_run_preflight(
            rf_pinned_read,
            catalog=cat,
            store=None,
            store_uri=None,
            mode=None,
            bundle_scheme=None,
            app=None,
            project=None,
            profile_pin=None,
        )

    # _dry_run_preflight: missing experiment cannot be pinned
    rf_bad_exp = replace(rf, experiment="experiment://acme/finance/dev/finqa/missing")
    with pytest.raises(RunSettingError, match="cannot pin the experiment"):
        _dry_run_preflight(
            rf_bad_exp,
            catalog=cat,
            store=None,
            store_uri=None,
            mode=None,
            bundle_scheme=None,
            app=None,
            project=None,
            profile_pin=None,
        )

    # _dry_run_preflight: experiment owned by project conflicts with another project
    rf_exp_conflict = replace(rf, experiment=workspace["experiment"])
    with pytest.raises(RunSettingError, match="belongs to project"):
        _dry_run_preflight(
            rf_exp_conflict,
            catalog=cat,
            store=None,
            store_uri=None,
            mode=None,
            bundle_scheme=None,
            app=None,
            project=workspace["other_project"],
            profile_pin=None,
        )

    # _dry_run_preflight: bad profile_pin scheme and unpinnable profile
    with pytest.raises(RunSettingError, match="profile_pin must start with profile://"):
        _dry_run_preflight(
            rf,
            catalog=cat,
            store=None,
            store_uri=None,
            mode=None,
            bundle_scheme=None,
            app=None,
            project=None,
            profile_pin="bad://x",
        )
    with pytest.raises(RunSettingError, match="cannot pin profile"):
        _dry_run_preflight(
            rf,
            catalog=cat,
            store=None,
            store_uri=None,
            mode=None,
            bundle_scheme=None,
            app=None,
            project=None,
            profile_pin="profile://acme/missing_parts",
        )

    # cmd_run --dry-run with existing SQLite store and with non-SQLite store ("file")
    SqliteStore(workspace["db"], create=True)
    assert provr_main(["run", str(rf_path), "--dry-run", "--store", workspace["db_uri"], "--config", cfg]) == 0
    capsys.readouterr()
    assert provr_main(["run", str(rf_path), "--dry-run", "--store", "file", "--config", cfg]) == 0
    capsys.readouterr()

    # cmd_lint: missing sweep file exits 1; clean sweep without warnings prints "ok: no issues"
    assert provr_main(["lint", str(workspace["tmp"] / "does_not_exist.yaml")]) == 1
    assert "cannot read sweep file" in capsys.readouterr().err

    clean_sweep = workspace["tmp"] / "clean_lint.yaml"
    clean_sweep.write_text(
        yaml.safe_dump(
            {
                "run": {"org": "acme", "domain": "finance", "env": "dev", "actor": "a@acme.example"},
                "setups": [{"name": "s1", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
                "questions": [{"id": "q1", "prompt": "Hi"}],
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    assert provr_main(["lint", str(clean_sweep)]) == 0
    assert "ok: no issues" in capsys.readouterr().out

    # cmd_model write: unreadable file, non-mapping file, and --base-url flag
    assert (
        provr_main(
            [
                "model",
                "write",
                "model://acme/finance/dev/m1",
                "--file",
                str(workspace["tmp"] / "nope.yaml"),
                "--config",
                cfg,
            ]
        )
        == 1
    )
    assert "cannot read model file" in capsys.readouterr().err

    list_yaml = workspace["tmp"] / "not_a_map.yaml"
    list_yaml.write_text("- item1\n- item2\n", encoding="utf-8")
    assert provr_main(["model", "write", "model://acme/finance/dev/m1", "--file", str(list_yaml), "--config", cfg]) == 1
    assert "model.yaml must be a mapping" in capsys.readouterr().err

    assert (
        provr_main(
            [
                "model",
                "write",
                "model://acme/finance/dev/local/ollama",
                "--config",
                cfg,
                "--provider",
                "local",
                "--pinned-model-id",
                "llama3",
                "--endpoint-kind",
                "openai_compatible",
                "--base-url",
                "http://localhost:11434/v1",
            ]
        )
        == 0
    )
    capsys.readouterr()

    # cmd_agent write: unreadable file, non-mapping file; cmd_agent show in plain YAML mode
    assert (
        provr_main(
            [
                "agent",
                "write",
                "agent://acme/finance/dev/a1",
                "--file",
                str(workspace["tmp"] / "nope.yaml"),
                "--config",
                cfg,
            ]
        )
        == 1
    )
    assert "cannot read agent file" in capsys.readouterr().err

    assert provr_main(["agent", "write", "agent://acme/finance/dev/a1", "--file", str(list_yaml), "--config", cfg]) == 1
    assert "agent.yaml must be a mapping" in capsys.readouterr().err

    assert (
        provr_main(
            [
                "agent",
                "write",
                "agent://acme/finance/dev/yaml-agent",
                "--config",
                cfg,
                "--model",
                "model://acme/finance/dev/local/ollama",
            ]
        )
        == 0
    )
    capsys.readouterr()
    assert provr_main(["agent", "show", "agent://acme/finance/dev/yaml-agent", "--config", cfg]) == 0
    assert "model: model://acme/finance/dev/local/ollama" in capsys.readouterr().out


def test_rerun_spec_edge_cases(workspace: dict, capsys: pytest.CaptureFixture[str]) -> None:
    """Cover cmd_rerun_spec error paths and FileStore fallback branches."""
    from provevi import EvidenceEvent

    SqliteStore(workspace["db"], create=True)
    db_uri = workspace["db_uri"]
    runs_dir = workspace["runs"]
    cfg = str(workspace["cfg"])

    # 1. Missing run in SQLite store
    assert provr_main(["rerun-spec", "run-20260101T000000Z-deadbeef", "--store", db_uri, "--runs", str(runs_dir)]) == 1
    assert "no run" in capsys.readouterr().err

    # 2. DAG coordinator run in SQLite store is refused
    sw_path = workspace["tmp"] / "dag_rr.yaml"
    sw_path.write_text(
        yaml.safe_dump(
            {
                "run": {"org": "acme", "domain": "finance", "env": "dev", "actor": "a@acme.example"},
                "setups": [{"name": "s1", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
                "questions": [{"id": "q1", "prompt": "Hi", "mock_response": "ok"}],
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    assert provr_main(["sweep", str(sw_path), "--runs", str(runs_dir), "--store", db_uri, "--config", cfg]) == 0
    dag_id = json.loads(capsys.readouterr().out)["dag_run_id"]
    assert provr_main(["rerun-spec", dag_id, "--store", db_uri, "--runs", str(runs_dir)]) == 1
    assert "DAG coordinator run" in capsys.readouterr().err

    # Helper to create synthetic FileStore run folders
    fs_runs = workspace["tmp"] / "synth_runs"

    def _make_ev_folder(rid: str, lines: list[str]) -> None:
        ev_dir = fs_runs / rid / "evidence"
        ev_dir.mkdir(parents=True, exist_ok=True)
        (ev_dir / "events.jsonl").write_text("\n".join(lines) + "\n", encoding="utf-8")

    def _ev_json(
        seq: int, ev_type: str, data: dict, refs: list[str] | None = None, actor: str = "a@acme.example"
    ) -> str:
        return EvidenceEvent(
            run_id="run-20260101T000000Z-00000001",
            seq=seq,
            time="2026-01-01T00:00:00Z",
            type=ev_type,
            component="provrun",
            actor=actor,
            refs=list(refs or []),
            data=data,
        ).line()

    # 3. FileStore run with no run_created event
    _make_ev_folder("run-20260101T000000Z-aaaa0001", ["{not-valid-json"])
    assert provr_main(["rerun-spec", "run-20260101T000000Z-aaaa0001", "--runs", str(fs_runs)]) == 1
    assert "no run_created event" in capsys.readouterr().err

    # 4. FileStore DAG coordinator run
    _make_ev_folder(
        "run-20260101T000000Z-aaaa0002",
        [_ev_json(1, "run_created", {"run_kind": "dag", "org": "acme", "domain": "finance", "env": "dev"})],
    )
    assert provr_main(["rerun-spec", "run-20260101T000000Z-aaaa0002", "--runs", str(fs_runs)]) == 1
    assert "DAG coordinator run" in capsys.readouterr().err

    # 5. FileStore rich run: bad JSON line, empty-refs input_staged, spec.inputs fallback (dict + str),
    # output_schema, non-file bundle_uri, project=app://..., and raw experiment ID
    base_spec = {
        "name": "synth",
        "backend": "litellm",
        "model": "openai/gpt-4o-mini",
        "prompt": "Hello",
        "inputs": [
            {"uri": "data://acme/finance/dev/a.txt", "name": "a.txt"},
            "data://acme/finance/dev/b.txt",
        ],
        "output_schema": {"type": "object", "properties": {"ans": {"type": "string"}}},
    }
    _make_ev_folder(
        "run-20260101T000000Z-aaaa0003",
        [
            "not-json-line",
            _ev_json(
                1,
                "run_created",
                {
                    "org": "acme",
                    "domain": "finance",
                    "env": "dev",
                    "project": "project://acme/finance/dev/finqa",
                    "experiment": "acme/finance/dev/finqa/baseline",
                    "spec": base_spec,
                },
            ),
            _ev_json(2, "input_staged", {"agent_path": "/input/empty.txt"}, refs=[]),
            _ev_json(3, "run_completed", {"bundle": "run://acme/finance/dev/run-20260101T000000Z-aaaa0003"}),
        ],
    )
    assert provr_main(["rerun-spec", "run-20260101T000000Z-aaaa0003", "--runs", str(fs_runs), "--json"]) == 0
    rr3 = json.loads(capsys.readouterr().out)["run_file"]
    assert rr3["run"]["bundle_scheme"] == "run"
    assert rr3["project"] == "project://acme/finance/dev/finqa"
    assert rr3["experiment"] == "experiment://acme/finance/dev/finqa/baseline"
    assert rr3["agent"]["output_schema"]["type"] == "object"
    assert len(rr3["agent"]["inputs"]) == 2

    # 6. FileStore d["app_instance"]-only branch
    _make_ev_folder(
        "run-20260101T000000Z-aaaa0004",
        [
            _ev_json(
                1,
                "run_created",
                {
                    "org": "acme",
                    "domain": "finance",
                    "env": "dev",
                    "app_instance": "app://acme/finance/dev/finqa/portal",
                    "spec": {**base_spec, "inputs": []},
                },
            )
        ],
    )
    assert provr_main(["rerun-spec", "run-20260101T000000Z-aaaa0004", "--runs", str(fs_runs), "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["run_file"]["app"] == "app://acme/finance/dev/finqa/portal"

    _make_ev_folder(
        "run-20260101T000000Z-aaaa0005",
        [
            _ev_json(
                1,
                "run_created",
                {
                    "org": "acme",
                    "domain": "finance",
                    "env": "dev",
                    "app_instance": "app://acme/finance/dev/finqa/web-chat",
                    "spec": {**base_spec, "inputs": []},
                },
            )
        ],
    )
    assert provr_main(["rerun-spec", "run-20260101T000000Z-aaaa0005", "--runs", str(fs_runs), "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["run_file"]["app"] == "app://acme/finance/dev/finqa/web-chat"


def test_judge_cli_helpers_and_validation_edge_cases(
    workspace: dict, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Cover _extract_run_question_and_inputs, answer matching, code-judge loaders and cmd_judge branches."""
    from types import SimpleNamespace

    from provevi import ProveviError
    from provrun.cli import (
        _build_code_file_evaluator,
        _extract_run_question_and_inputs,
        _infer_judge_kind,
        _load_code_judge_module,
        _resolve_answer_uri_from_prefix,
    )

    cat = workspace["cat"]
    cfg = str(workspace["cfg"])
    db_uri = workspace["db_uri"]
    runs_dir = str(workspace["runs"])

    # 1. _extract_run_question_and_inputs: input without agent_path falls back to uri; invalid JSON lines skipped
    class _FakeRecord:
        def lines(self):
            return ["{bad-json", json.dumps({"type": "run_created", "data": {"spec": {"prompt": "P"}}})]

    class _FakeStore:
        def inputs(self, _rid):
            return [{"agent_path": None, "uri": "data://acme/finance/dev/doc_a.txt?at=commit:1"}]

        def read_run(self, _rid):
            return _FakeRecord()

    q_id, inps, spec_d, trace = _extract_run_question_and_inputs(_FakeStore(), "run-20260101T000000Z-12345678.s1.q1")
    assert q_id == "q1"
    assert inps == ["doc_a.txt"]
    assert spec_d == {"prompt": "P"}
    assert len(trace) == 1

    # 2. _resolve_answer_uri_from_prefix: cached_files=None (success & error) and all 5 matching tiers + miss
    cat.put("answer://acme/finance/dev/refset/q_only.md", b"answer for q_only")
    cat.put("answer://acme/finance/dev/refset/q_dir/answer.md", b"answer in dir")
    cat.put("answer://acme/finance/dev/refset/doc_stem.txt", b"answer for doc_stem")
    cat.put("answer://acme/finance/dev/refset/run_20260101t000000z_11223344.txt", b"answer for run")

    prefix = "answer://acme/finance/dev/refset"
    # cached_files=None success path (tier 2: <question>.*)
    assert _resolve_answer_uri_from_prefix(cat, prefix, run_id="r1", question_id="q_only", input_names=[]).endswith(
        "/q_only.md"
    )
    # cached_files=None error path (unknown scheme triggers ProvcatError)
    with pytest.raises(ProveviError, match="cannot list answers"):
        _resolve_answer_uri_from_prefix(cat, "nosuchscheme://acme/x", run_id="r1", question_id="q1", input_names=[])
    # prefix itself in cached_files hits empty segs continue; tier 2 <question>/answer.*
    files = [
        prefix,
        f"{prefix}/q_dir/answer.md",
        f"{prefix}/doc_stem.txt",
        f"{prefix}/run_20260101t000000z_11223344.txt",
    ]
    assert (
        _resolve_answer_uri_from_prefix(
            cat, prefix, run_id="r1", question_id="q_dir", input_names=[], cached_files=files
        )
        == f"{prefix}/q_dir/answer.md"
    )
    # tier 3: <input_stem>.*
    assert (
        _resolve_answer_uri_from_prefix(
            cat, prefix, run_id="r1", question_id=None, input_names=["doc_stem.pdf"], cached_files=files
        )
        == f"{prefix}/doc_stem.txt"
    )
    # tier 4: <run_id>.*
    assert (
        _resolve_answer_uri_from_prefix(
            cat,
            prefix,
            run_id="run-20260101T000000Z-11223344",
            question_id=None,
            input_names=[],
            cached_files=files,
        )
        == f"{prefix}/run_20260101t000000z_11223344.txt"
    )
    # tier 5: single unambiguous file when q_norm is None
    assert (
        _resolve_answer_uri_from_prefix(
            cat, prefix, run_id="r_other", question_id=None, input_names=[], cached_files=[f"{prefix}/only.txt"]
        )
        == f"{prefix}/only.txt"
    )
    # unmatched raises ProveviError
    with pytest.raises(ProveviError, match="no matching reference answer"):
        _resolve_answer_uri_from_prefix(
            cat, prefix, run_id="r_none", question_id="missing_q", input_names=[], cached_files=files
        )

    # 3. _load_code_judge_module error paths
    with pytest.raises(ProveviError, match="not found"):
        _load_code_judge_module(workspace["tmp"] / "missing_judge.py")

    txt_file = workspace["tmp"] / "not_python.txt"
    txt_file.write_text("hello", encoding="utf-8")
    with pytest.raises(ProveviError, match="cannot load Python module"):
        _load_code_judge_module(txt_file)

    boom_py = workspace["tmp"] / "boom_judge.py"
    boom_py.write_text("raise RuntimeError('import boom')\n", encoding="utf-8")
    with pytest.raises(ProveviError, match="error loading code judge"):
        _load_code_judge_module(boom_py)

    empty_py = workspace["tmp"] / "empty_judge.py"
    empty_py.write_text("X = 1\n", encoding="utf-8")
    with pytest.raises(ProveviError, match="expected callable"):
        _build_code_file_evaluator(
            str(empty_py), store=_FakeStore(), metric_name="m", rubric="", scale_min=0.0, scale_max=1.0
        )

    # 4. _build_code_file_evaluator: valid reference_uri, bad answers_prefix, scalar judge/evaluate, fs.open error
    scalar_j = workspace["tmp"] / "scalar_judge.py"
    scalar_j.write_text(
        "def judge(*, response, reference_answer):\n    return 0.75 if reference_answer else 0.0\n", encoding="utf-8"
    )
    ev_ref = _build_code_file_evaluator(
        str(scalar_j),
        store=_FakeStore(),
        metric_name="m",
        rubric="",
        scale_min=0.0,
        scale_max=1.0,
        reference_uri=f"{prefix}/q_only.md",
        catalog=cat,
    )
    assert ev_ref("resp", {"run_id": "run-20260101T000000Z-12345678.s1.q1"}) == (0.75, None)

    with pytest.raises(ProveviError, match="cannot list reference answers"):
        _build_code_file_evaluator(
            str(scalar_j),
            store=_FakeStore(),
            metric_name="m",
            rubric="",
            scale_min=0.0,
            scale_max=1.0,
            answers_prefix="nosuchscheme://acme/x",
            catalog=cat,
        )

    # Simulate answer file disappearing between prefix scan and fs.open
    cat.put("answer://acme/finance/dev/ephemeral/q1.txt", b"temp")
    ev_eph = _build_code_file_evaluator(
        str(scalar_j),
        store=_FakeStore(),
        metric_name="m",
        rubric="",
        scale_min=0.0,
        scale_max=1.0,
        answers_prefix="answer://acme/finance/dev/ephemeral",
        catalog=cat,
    )
    eph_path = workspace["tmp"] / "store" / "answers" / "acme" / "finance" / "dev" / "ephemeral" / "q1.txt"
    eph_path.unlink()
    with pytest.raises(ProveviError, match="cannot read reference answer"):
        ev_eph("resp", {"run_id": "run-20260101T000000Z-12345678.s1.q1"})

    scalar_e = workspace["tmp"] / "scalar_eval.py"
    scalar_e.write_text("def evaluate(text, row):\n    return 0.5\n", encoding="utf-8")
    ev_simple = _build_code_file_evaluator(
        str(scalar_e), store=_FakeStore(), metric_name="m", rubric="", scale_min=0.0, scale_max=1.0
    )
    assert ev_simple("resp", {}) == (0.5, None)

    # 5. _infer_judge_kind: reference inference & missing flags error
    ref_args = SimpleNamespace(
        kind=None,
        contains=None,
        regex=None,
        code_file=None,
        reference_uri=None,
        reference_text="gold",
        answers_prefix=None,
        model=None,
    )
    assert _infer_judge_kind(ref_args) == "reference"
    empty_args = SimpleNamespace(
        kind=None,
        contains=None,
        regex=None,
        code_file=None,
        reference_uri=None,
        reference_text=None,
        answers_prefix=None,
        model=None,
    )
    with pytest.raises(ProveviError, match="provr judge requires"):
        _infer_judge_kind(empty_args)

    # 6. Create 3 candidate runs (two equal length, one longer) to test cmd_judge validation & Elo branches
    rids: list[str] = []
    for idx, resp in enumerate(["short", "short", "a much longer response"]):
        rfp = _write_run_yaml(
            workspace["tmp"] / f"j_edge_{idx}.yaml",
            agent={"name": f"bot-{idx}", "settings": {"mock_response": resp}},
        )
        assert provr_main(["run", str(rfp), "--runs", runs_dir, "--store", db_uri, "--config", cfg]) == 0
        rids.append(json.loads(capsys.readouterr().out)["run_id"])

    # Missing --metric for non-elo
    assert provr_main(["judge", rids[0], "--runs", runs_dir, "--store", db_uri, "--contains", "short"]) == 1
    assert "requires --metric" in capsys.readouterr().err

    # Missing --question and --metric for elo
    assert provr_main(["judge", rids[0], rids[1], "--runs", runs_dir, "--store", db_uri, "--kind", "elo"]) == 1
    assert "requires --question or --metric" in capsys.readouterr().err

    # Elo with --code-file missing compare()
    assert (
        provr_main(
            [
                "judge",
                rids[0],
                rids[1],
                "--runs",
                runs_dir,
                "--store",
                db_uri,
                "--kind",
                "elo",
                "--question",
                "q_elo",
                "--code-file",
                str(empty_py),
            ]
        )
        == 1
    )
    assert "callable compare" in capsys.readouterr().err

    # Elo with valid --code-file comparator
    cmp_py = workspace["tmp"] / "elo_cmp.py"
    cmp_py.write_text("def compare(a, b, ra, rb):\n    return ('b', 'prefer b')\n", encoding="utf-8")
    assert (
        provr_main(
            [
                "judge",
                rids[0],
                rids[1],
                "--runs",
                runs_dir,
                "--store",
                db_uri,
                "--kind",
                "elo",
                "--question",
                "q_elo_code",
                "--code-file",
                str(cmp_py),
            ]
        )
        == 0
    )
    assert json.loads(capsys.readouterr().out)["votes"][0]["winner"] == "b"

    # Elo default _len_cmp (covers tie on equal length AND winner on unequal length)
    assert (
        provr_main(
            [
                "judge",
                rids[0],
                rids[1],
                rids[2],
                "--runs",
                runs_dir,
                "--store",
                db_uri,
                "--kind",
                "elo",
                "--question",
                "q_elo_len",
            ]
        )
        == 0
    )
    elo_len_votes = json.loads(capsys.readouterr().out)["votes"]
    assert any(v["winner"] == "tie" for v in elo_len_votes)
    assert any(v["winner"] in ("a", "b") for v in elo_len_votes)

    # Reference judge with ref_sources != 1 and with bad --answers-prefix
    assert (
        provr_main(["judge", rids[0], "--runs", runs_dir, "--store", db_uri, "--kind", "reference", "--metric", "m"])
        == 1
    )
    assert "requires exactly one of" in capsys.readouterr().err

    assert (
        provr_main(
            [
                "judge",
                rids[0],
                "--runs",
                runs_dir,
                "--store",
                db_uri,
                "--config",
                cfg,
                "--kind",
                "reference",
                "--metric",
                "m",
                "--answers-prefix",
                "nosuchscheme://acme/x",
            ]
        )
        == 1
    )
    assert "cannot list answers" in capsys.readouterr().err

    # Agentic missing --model
    assert (
        provr_main(["judge", rids[0], "--runs", runs_dir, "--store", db_uri, "--kind", "agentic", "--metric", "m"]) == 1
    )
    assert "requires --model" in capsys.readouterr().err

    # Code with code_modes != 1
    assert provr_main(["judge", rids[0], "--runs", runs_dir, "--store", db_uri, "--kind", "code", "--metric", "m"]) == 1
    assert "requires exactly one of" in capsys.readouterr().err

    # Rubric missing --model
    assert (
        provr_main(["judge", rids[0], "--runs", runs_dir, "--store", db_uri, "--kind", "rubric", "--metric", "m"]) == 1
    )
    assert "requires --model" in capsys.readouterr().err


def test_code_judge_executor_edge_cases(workspace: dict, capsys: pytest.CaptureFixture[str]) -> None:
    """Cover remaining CodeJudge validation, 3-tuple and collision branches in executors.py."""
    from provevi import ProveviError
    from provrun import CodeJudge
    from provrun.executors import _extract_dict_score, _validate_assessment_value

    # _validate_assessment_value & _extract_dict_score edge cases
    assert _validate_assessment_value("pass", "lbl") == "pass"
    with pytest.raises(ProveviError, match="finite number"):
        _validate_assessment_value(float("nan"), "s")
    with pytest.raises(ProveviError, match="finite number, bool, or non-empty label"):
        _validate_assessment_value("   ", "s")
    with pytest.raises(ProveviError, match="must be a bool"):
        _extract_dict_score({"acceptable": "yes"}, "c")

    # Seed one run to execute CodeJudge against
    rf_path = _write_run_yaml(workspace["tmp"] / "exec_edge.yaml")
    assert (
        provr_main(
            [
                "run",
                str(rf_path),
                "--runs",
                str(workspace["runs"]),
                "--store",
                workspace["db_uri"],
                "--config",
                str(workspace["cfg"]),
            ]
        )
        == 0
    )
    rid = json.loads(capsys.readouterr().out)["run_id"]
    store = SqliteStore(workspace["db"], create=True)

    def _run_cj(evaluator, metric="m_edge"):
        return CodeJudge(
            store,
            run_ids=[rid],
            metric_name=metric,
            evaluator=evaluator,
            catalog=workspace["cat"],
            runs_root=workspace["runs"],
        ).execute_sync()

    # Blank metric_name rejected (both in __init__ and defensively in execute())
    with pytest.raises(ProveviError, match="metric_name must be a non-empty string"):
        _run_cj(lambda _t, _r: (1.0, "ok"), metric="   ")
    cj_blank = CodeJudge(
        store,
        run_ids=[rid],
        metric_name="valid_tmp",
        evaluator=lambda _t, _r: (1.0, "ok"),
        catalog=workspace["cat"],
        runs_root=workspace["runs"],
    )
    cj_blank.metric_name = "   "
    with pytest.raises(ProveviError, match="metric_name must be a non-empty string"):
        cj_blank.execute_sync()

    # Dict validation errors: non-dict eval_criteria, non-bool acceptable
    with pytest.raises(ProveviError, match="eval_criteria must be a dict"):
        _run_cj(lambda _t, _r: {"score": 1.0, "eval_criteria": ["bad"]})
    with pytest.raises(ProveviError, match="'acceptable' must be a bool"):
        _run_cj(lambda _t, _r: {"acceptable": "yes"})

    # Dict using "value" key
    res_val = _run_cj(lambda _t, _r: {"value": 0.85, "rationale": "from value"}, metric="m_val")
    assert res_val[0]["value"] == 0.85

    # 3-tuple forms: bad third, bad eval_criteria, bad acceptable, valid eval_criteria+acceptable, plain dict third
    with pytest.raises(ProveviError, match="3-tuple third element must be a dict"):
        _run_cj(lambda _t, _r: (0.9, "ok", "not-a-dict"))
    with pytest.raises(ProveviError, match="eval_criteria must be a dict"):
        _run_cj(lambda _t, _r: (0.9, "ok", {"eval_criteria": 123}))
    with pytest.raises(ProveviError, match="'acceptable' must be a bool"):
        _run_cj(lambda _t, _r: (0.9, "ok", {"eval_criteria": {"c1": 1.0}, "acceptable": "nope"}))

    res_t3a = _run_cj(
        lambda _t, _r: (0.9, "top rat", {"eval_criteria": {"c_a": {"score": 0.8}}, "acceptable": True}), metric="m_t3a"
    )
    assert res_t3a[0]["name"] == "c_a"
    assert res_t3a[0]["rationale"] == "top rat"
    assert res_t3a[0]["metadata"]["acceptable"] is True

    res_t3b = _run_cj(lambda _t, _r: (0.9, "ok", {"c_b": 0.7}), metric="m_t3b")
    assert res_t3b[0]["name"] == "c_b" and res_t3b[0]["value"] == 0.7

    # Non-dict / non-tuple return
    with pytest.raises(ProveviError, match="must return a dict or a 2/3-tuple"):
        _run_cj(lambda _t, _r: 0.5)

    # Blank criterion key and duplicate criterion after stripping
    with pytest.raises(ProveviError, match="non-empty strings"):
        _run_cj(lambda _t, _r: {"eval_criteria": {"  ": 1.0}})
    with pytest.raises(ProveviError, match="duplicate criterion"):
        _run_cj(lambda _t, _r: {"eval_criteria": {"dup": 1.0, " dup ": 0.5}})

    # Only criterion collides with metric_name (no primary_score) -> falls back to collided value/rationale
    res_col_only = _run_cj(
        lambda _t, _r: {"eval_criteria": {"only_col": {"score": 0.65, "rationale": "from col"}}},
        metric="only_col",
    )
    assert len(res_col_only) == 1
    assert res_col_only[0]["name"] == "only_col"
    assert res_col_only[0]["value"] == 0.65
    assert res_col_only[0]["rationale"] == "from col"


def test_models_discovery_and_read_edge_cases(workspace: dict, monkeypatch: pytest.MonkeyPatch) -> None:
    """Cover _scheme_static_root, _discover_manifest_folders, read_model/agent and list_models/agents edge cases."""
    from types import SimpleNamespace

    from provcat import ProvcatError, parse
    from provcat.discover import _scheme_static_root
    from provrun import RunSettingError
    from provrun.models import (
        _discover_manifest_folders,
        list_agents,
        list_models,
        read_agent,
        read_model,
        write_agent,
        write_model,
    )

    # 1. _scheme_static_root branches
    assert _scheme_static_root("s3://bucket/{ref}/models/{org}/{path}", default_ref="main", rest_name="path") == (
        "s3://bucket/main/models",
        ["org"],
    )
    assert _scheme_static_root("local:///static/no_placeholder") == ("local:///static/no_placeholder", [])
    assert _scheme_static_root("{sch}://host/{org}/{path}") == (None, [])
    assert _scheme_static_root("s3://{bucket}/{org}/{path}") == (None, [])
    assert _scheme_static_root("local:///prefix/bad-{org}/{path}") == (None, [])
    assert _scheme_static_root("123://host/{org}/{path}") == (None, [])

    # 2. read_model / read_agent invalid prefix & pin failure
    cat = workspace["cat"]
    with pytest.raises(RunSettingError, match="model://"):
        read_model(cat, "http://bad")
    with pytest.raises(RunSettingError, match="agent://"):
        read_agent(cat, "http://bad")
    with pytest.raises(RunSettingError, match="cannot pin model"):
        read_model(cat, "model://acme/missing_parts")
    with pytest.raises(RunSettingError, match="cannot pin agent"):
        read_agent(cat, "agent://acme/missing_parts")

    # 3. list_models / list_agents skip malformed manifests; tenant filtering & stray files/.provcat skipped
    write_model(
        cat,
        "model://acme/finance/dev/valid-m",
        {"provider": "openai", "pinned_model_id": "gpt-4o-mini"},
    )
    write_model(
        cat,
        "model://otherorg/finance/dev/other-m",
        {"provider": "openai", "pinned_model_id": "gpt-4o-mini"},
    )
    cat.put("model://acme/finance/dev/broken-m/model.yaml", b"not: [valid: model")
    write_agent(cat, "agent://acme/finance/dev/valid-a", {"model": "openai/gpt-4o-mini"})
    cat.put("agent://acme/finance/dev/broken-a/agent.yaml", b"not: [valid: agent")

    # Stray file at depth < 3 and .provcat dirs at scheme root and inside leaf root
    models_root = workspace["tmp"] / "store" / "models"
    (models_root / "README.txt").write_text("stray", encoding="utf-8")
    (models_root / ".provcat").mkdir(parents=True, exist_ok=True)
    (models_root / "acme" / "finance" / "dev" / ".provcat").mkdir(parents=True, exist_ok=True)
    (models_root / "acme" / "finance" / "dev" / ".provcat" / "meta.json").write_text("{}", encoding="utf-8")

    # Tenant-scoped catalog -> skips otherorg
    with monkeypatch.context() as mp:
        mp.setattr(cat, "tenant", "acme")
        models = list_models(cat)
        assert [m.uri for m in models] == ["model://acme/finance/dev/valid-m"]
        agents = list_agents(cat)
        assert [a.uri for a in agents] == ["agent://acme/finance/dev/valid-a"]

    # 4. _discover_manifest_folders: explicit entries, dup root, scan cap, list/find errors, empty segments
    with monkeypatch.context() as mp:
        mp.setattr(
            cat.resolver,
            "entries",
            {
                ("other", "x", "y"): None,
                ("model", "only_auth", "model.yaml"): None,
                ("model", "bad_uri_sentinel", "seg", "model.yaml"): None,
                ("model", "acme", "finance", "dev", "valid-m", "model.yaml"): None,
                ("model", "acme", "finance", "dev"): None,
                ("model", "missing_root", "finance", "dev"): None,
            },
            raising=False,
        )
        # Also inject a UriError inside _record by patching parse for one sentinel string,
        # plus an empty-segments child, a failing catalog.list call, and a /.provcat/ path from fs.find.
        real_list = cat.list
        real_fs_fn = cat.fs

        def _wrapped_list(uri: object):
            u_str = str(uri)
            if u_str.endswith("/otherorg"):
                raise OSError("simulated list error")
            res = list(real_list(uri))
            if u_str.rstrip("/").endswith("/models"):
                res.insert(0, SimpleNamespace(uri=parse("local://"), kind="folder"))
            return res

        class _WrappedFS:
            def __init__(self, inner):
                self._inner = inner

            def find(self, root_uri: str, maxdepth: int = 8):
                if "missing_root" in root_uri:
                    raise ProvcatError("missing root")
                return [*self._inner.find(root_uri, maxdepth=maxdepth), f"{root_uri}/.provcat/meta.json"]

        mp.setattr(cat, "list", _wrapped_list)
        mp.setattr(cat, "fs", lambda register=False: _WrappedFS(real_fs_fn(register=register)))
        real_parse = parse

        def _wrapped_parse(uri: str):
            if "bad_uri_sentinel" in uri:
                return real_parse("model://acme/x?bad=1")
            return real_parse(uri)

        mp.setattr("provrun.models.parse", _wrapped_parse)
        discovered = _discover_manifest_folders(cat, "model", "model.yaml")
        assert "model://acme/finance/dev/valid-m" in discovered

    # _MAX_MANIFEST_SCAN limit triggers both early return in _record (2 manifests in 1 root) and break in root loop
    write_model(
        cat,
        "model://acme/finance/dev/valid-m2",
        {"provider": "openai", "pinned_model_id": "gpt-4o-mini"},
    )
    write_model(
        cat,
        "model://acme/finance/prod/prod-m",
        {"provider": "openai", "pinned_model_id": "gpt-4o-mini"},
    )
    write_model(
        cat,
        "model://acme/finance/prod/prod-m2",
        {"provider": "openai", "pinned_model_id": "gpt-4o-mini"},
    )
    with monkeypatch.context() as mp:
        mp.setattr(cat, "tenant", "acme")
        mp.setattr("provrun.models._MAX_MANIFEST_SCAN", 1)
        capped = _discover_manifest_folders(cat, "model", "model.yaml")
        assert len(capped) == 1


def test_runner_and_sweep_edge_cases(workspace: dict) -> None:
    """Cover remaining runner.py and sweep.py edge-case branches."""
    import asyncio

    from provrun import AgentSpec, RunSettingError, run_agent
    from provrun.runner import _resolve_project_and_app
    from provrun.sweep import SweepSpec, _find_existing_cell_run, _mermaid_node_id, format_sweep_dag_mermaid

    cat = workspace["cat"]
    store = SqliteStore(workspace["db"], create=True)
    proj = workspace["project"]
    agent = AgentSpec(name="edge", backend="litellm", model="openai/gpt-4o-mini", prompt="hi")

    # 1. runner.py: profile_pin validation (bad scheme & UriError)
    run_kw = dict(
        catalog=cat, org="acme", domain="finance", env="dev", actor="a@acme.example", runs_root=workspace["runs"]
    )
    with pytest.raises(RunSettingError, match="profile_pin must start with profile://"):
        asyncio.run(run_agent(agent, profile_pin="bad://x", **run_kw))
    with pytest.raises(RunSettingError, match="profile_pin is not a valid URI"):
        asyncio.run(run_agent(agent, profile_pin="profile://acme/x?bad=1", **run_kw))

    # 2. runner._resolve_project_and_app: UriError and empty segments with project; UriError & ?at= without project
    with pytest.raises(RunSettingError, match="cannot read the app"):
        _resolve_project_and_app(cat, proj, "app://acme/x?bad=1")
    with pytest.raises(RunSettingError, match="must match app://"):
        _resolve_project_and_app(cat, proj, "app://only_org")
    with pytest.raises(RunSettingError, match="cannot read the app"):
        _resolve_project_and_app(cat, None, "not a valid uri")
    with pytest.raises(RunSettingError, match="selector"):
        _resolve_project_and_app(cat, None, "app://acme/finance/dev/finqa/web?at=commit:abc")

    # 3. sweep.py: _mermaid_node_id digit prefix & duplicate sanitized ID collision
    assert _mermaid_node_id("1_intro") == "q_1_intro"
    spec = SweepSpec.from_dict(
        {
            "run": {"org": "acme", "domain": "finance", "env": "dev", "actor": "a@acme.example"},
            "setups": [{"name": "s1", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
            "questions": [
                {"id": "1_intro", "prompt": "Start"},
                {"id": "q-1", "prompt": "First"},
                {"id": "q_1", "prompt": "Second"},
            ],
        }
    )
    mermaid = format_sweep_dag_mermaid(spec)
    assert 'q_1_intro["1_intro"]' in mermaid
    assert 'q_1["q-1"]' in mermaid
    assert 'q_1_2["q_1"]' in mermaid

    # 4. sweep._find_existing_cell_run: project=None with registered 5-seg app, unregistered 5-seg app, and bad URI
    reg_app = "app://acme/finance/dev/finqa/portal"
    write_app(cat, reg_app, AppManifest(name="Portal", owner="a@acme.example"))
    common_kw = dict(
        agent_id="bot",
        spec_hash="deadbeef",
        experiment=None,
        mode="lenient",
        bundle_scheme=None,
        parent_run=None,
        prompt="hi",
        expected_inputs=(),
        project=None,
    )
    assert _find_existing_cell_run(store, app=reg_app, **common_kw) is None
    assert _find_existing_cell_run(store, app="app://acme/finance/dev/finqa/unreg", **common_kw) is None
    assert _find_existing_cell_run(store, app="not a valid uri", **common_kw) is None


def test_provr_judge_requires_store_without_env(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """provr judge fails clearly when neither --store nor PROVEVI_STORE is set."""
    monkeypatch.delenv("PROVEVI_STORE", raising=False)
    rc = provr_main(["judge", "run-123", "--metric", "accuracy", "--contains", "ok"])
    assert rc == 1
    assert "PROVEVI_STORE" in capsys.readouterr().err
