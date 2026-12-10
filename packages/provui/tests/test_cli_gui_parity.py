"""End-to-end CLI-to-GUI parity and auto-visibility regression suite.

Verifies the auditing oracle across all four CLIs (``provc``, ``prove``,
``provr``, ``provu``): every entity, run, assessment, vote, asset, filter and
user created or updated via CLI appears automatically through the live
``provui`` HTTP API without restarting the server.
"""

from __future__ import annotations

import json
import os
import shutil
import stat
from pathlib import Path
from typing import Any

import boto3
import pytest
import yaml
from fastapi.testclient import TestClient
from moto import mock_aws

from provcat import YamlConfig
from provcat.cli import main as provc_main
from provevi import SqliteStore
from provevi.cli import main as prove_main
from provrun.cli import main as provr_main
from provui import PasswordFileAuthProvider, add_user, create_app
from provui.cli import main as provu_main

SECRET = "cli-gui-parity-secret-0123456789abcdef"


def _run_cli(fn, argv: list[str], capsys: pytest.CaptureFixture[str]) -> str:
    """Invoke a CLI entrypoint, assert exit code 0, and return stdout."""
    rc = fn(argv)
    captured = capsys.readouterr()
    assert rc == 0, f"{fn.__module__} {argv} failed (rc={rc}): stderr={captured.err!r} stdout={captured.out!r}"
    return captured.out


def test_cli_to_gui_autovisibility_end_to_end(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Every provc/prove/provr/provu CLI write shows up automatically in a running provui app."""
    for key, val in {
        "AWS_ACCESS_KEY_ID": "test",
        "AWS_SECRET_ACCESS_KEY": "test",
        "AWS_DEFAULT_REGION": "us-east-1",
    }.items():
        monkeypatch.setenv(key, val)

    evidence_db = tmp_path / "evidence.db"
    runs_root = tmp_path / "runs"
    runs_root.mkdir()
    # Set ONLY core PROVEVI_STORE to verify automatic CLI -> GUI store alignment without --store.
    monkeypatch.delenv("PROVUI_EVIDENCE_DB", raising=False)
    monkeypatch.setenv("PROVEVI_STORE", f"sqlite:///{evidence_db}")

    users_file = tmp_path / "users.yaml"
    rec = add_user(
        users_file,
        user_id="alice",
        actor="alice@acme.com",
        display_name="Alice",
        org="acme",
        roles=["researcher", "systems", "compliance", "executive", "user"],
        password="secret",
    )
    provider = PasswordFileAuthProvider(users_file, SECRET)
    token = provider.issue_bearer_token(rec.principal)
    headers = {"Authorization": f"Bearer {token}"}

    with mock_aws():
        s3 = boto3.client("s3")
        s3.create_bucket(Bucket="parity")
        s3.put_bucket_versioning(Bucket="parity", VersioningConfiguration={"Status": "Enabled"})

        cfg_path = tmp_path / "provcat.yaml"
        cfg_doc: dict[str, Any] = {
            "schemes": {
                "data": {
                    "parts": ["org", "domain", "env"],
                    "rest": "path",
                    "target": "s3://parity/data/{ref}/{org}/{domain}/{env}/{path}",
                    "ref": "main",
                    "tenant": "org",
                },
                "model": {
                    "parts": ["org", "domain", "env"],
                    "rest": "path",
                    "target": "s3://parity/models/{ref}/{org}/{domain}/{env}/{path}",
                    "ref": "main",
                    "tenant": "org",
                },
                "agent": {
                    "parts": ["org", "domain", "env"],
                    "rest": "path",
                    "target": "s3://parity/agents/{ref}/{org}/{domain}/{env}/{path}",
                    "ref": "main",
                    "tenant": "org",
                },
                "profile": {
                    "parts": ["org", "domain", "env", "name"],
                    "rest": "path",
                    "target": "s3://parity/profiles/{ref}/{org}/{domain}/{env}/{name}/{path}",
                    "ref": "main",
                    "tenant": "org",
                },
                "prompt": {
                    "parts": ["org", "domain", "env"],
                    "rest": "path",
                    "target": "s3://parity/prompts/{ref}/{org}/{domain}/{env}/{path}",
                    "ref": "main",
                    "tenant": "org",
                },
                "answer": {
                    "parts": ["org", "domain", "env", "project"],
                    "rest": "path",
                    "target": "s3://parity/answers/{ref}/{org}/{domain}/{env}/{project}/{path}",
                    "ref": "main",
                    "tenant": "org",
                },
                "experiment": {
                    "parts": ["org", "domain", "env", "project", "name"],
                    "rest": "path",
                    "target": "s3://parity/experiments/{ref}/{domain}/{env}/{project}/{name}/{path}",
                    "ref": "main",
                    "tenant": "org",
                },
                "run": {
                    "parts": ["org", "domain", "env", "run_id"],
                    "rest": "path",
                    "target": "s3://parity/runs/{ref}/{org}/{domain}/{env}/{run_id}/{path}",
                    "ref": "main",
                    "tenant": "org",
                },
            },
            "cache": {"root": str(tmp_path / "cache")},
        }
        cfg_path.write_text(yaml.safe_dump(cfg_doc, sort_keys=False), encoding="utf-8")

        # Start ONE live provui app BEFORE any CLI writes happen (never restarted!).
        store = SqliteStore(evidence_db, create=True)
        app = create_app(
            auth_provider=provider,
            catalog_source=YamlConfig(cfg_path, writable=True),
            evidence_store=store,
        )

        with TestClient(app) as client:
            # 1. provc config set + put + commit -> auto-visible in /catalog/config & /catalog/items.
            report_file = tmp_path / "acme_annual_report.txt"
            report_file.write_text("Acme Widgets 2025 revenue was $142.3M.\n", encoding="utf-8")
            prompt_file = tmp_path / "analyst.txt"
            prompt_file.write_text("Extract exact revenue figures.", encoding="utf-8")

            _run_cli(
                provc_main,
                [
                    "--config",
                    str(cfg_path),
                    "config",
                    "set",
                    "entry",
                    "data://acme/finance/dev/reports",
                    json.dumps({"target": "s3://parity/data/{ref}/acme/finance/dev/reports/{path}", "ref": "main"}),
                ],
                capsys,
            )
            _run_cli(
                provc_main,
                ["--config", str(cfg_path), "put", "data://acme/finance/dev/reports/acme.txt", str(report_file)],
                capsys,
            )
            _run_cli(
                provc_main,
                ["--config", str(cfg_path), "commit", "data://acme/finance/dev/reports", "-m", "add report"],
                capsys,
            )
            _run_cli(
                provc_main,
                ["--config", str(cfg_path), "put", "prompt://acme/finance/dev/analyst.txt", str(prompt_file)],
                capsys,
            )
            _run_cli(
                provc_main,
                ["--config", str(cfg_path), "commit", "prompt://acme/finance/dev", "-m", "add prompt"],
                capsys,
            )

            r_cfg = client.get("/api/v1/catalog/config", headers=headers)
            assert r_cfg.status_code == 200
            assert any(e["prefix"] == "data://acme/finance/dev/reports" for e in r_cfg.json()["entries"])

            # 2. prove project write -> auto-visible in GET /api/v1/projects.
            proj_uri = "project://acme/finance/dev/finqa"
            _run_cli(
                prove_main,
                [
                    "project",
                    "write",
                    proj_uri,
                    "--kind",
                    "eval",
                    "--description",
                    "Financial analysis workbench",
                    "--owner",
                    "alice@acme.com",
                    "--config",
                    str(cfg_path),
                ],
                capsys,
            )
            r_projs = client.get("/api/v1/projects", headers=headers)
            assert r_projs.status_code == 200
            assert any(p["uri"] == proj_uri for p in r_projs.json()["projects"])

            # 3. prove profile write -> auto-visible in GET /api/v1/profiles.
            profile_yaml = tmp_path / "profile.yaml"
            profile_yaml.write_text(
                yaml.safe_dump(
                    {
                        "api_version": "mahacata.ai/v1",
                        "kind": "GovernanceProfile",
                        "metadata": {"name": "standard", "status": "active", "owner": "alice@acme.com"},
                        "authority": {"default_level": "L1_DRAFT"},
                    },
                    sort_keys=False,
                ),
                encoding="utf-8",
            )
            profile_uri = "profile://acme/finance/dev/standard"
            prof_out = _run_cli(
                prove_main,
                [
                    "profile",
                    "write",
                    profile_uri,
                    "--file",
                    str(profile_yaml),
                    "-m",
                    "init profile",
                    "--config",
                    str(cfg_path),
                    "--json",
                ],
                capsys,
            )
            profile_pin = json.loads(prof_out)["pinned"]
            r_profs = client.get("/api/v1/profiles", headers=headers)
            assert r_profs.status_code == 200
            assert any(p["uri"] == profile_uri for p in r_profs.json()["profiles"])

            # 4. prove app write --update-pin (NO --store flag) -> auto-visible in GET /api/v1/projects/apps.
            app_uri = "app://acme/finance/dev/finqa/portal"
            exp_uri = "experiment://acme/finance/dev/finqa/q1"
            _run_cli(
                prove_main,
                [
                    "app",
                    "write",
                    app_uri,
                    "--project",
                    proj_uri,
                    "--name",
                    "FinQA Portal",
                    "--description",
                    "Annual report portal",
                    "--owner",
                    "alice@acme.com",
                    "--default-experiment",
                    exp_uri,
                    "--profile",
                    profile_uri,
                    "--update-pin",
                    "--config",
                    str(cfg_path),
                ],
                capsys,
            )
            r_apps = client.get("/api/v1/projects/apps", headers=headers)
            assert r_apps.status_code == 200
            matched_apps = [a for a in r_apps.json()["apps"] if a["app_uri"] == app_uri]
            assert len(matched_apps) == 1
            assert matched_apps[0]["profile_pin"]
            assert matched_apps[0]["default_experiment"] == exp_uri

            # 5. provr model write & provr agent write -> auto-visible in /models & /agents/manifests.
            model_uri = "model://acme/finance/dev/openai/gpt4o"
            _run_cli(
                provr_main,
                [
                    "model",
                    "write",
                    model_uri,
                    "--provider",
                    "openai",
                    "--pinned-model-id",
                    "gpt-4o",
                    "--backend",
                    "litellm",
                    "-m",
                    "register gpt4o",
                    "--config",
                    str(cfg_path),
                ],
                capsys,
            )
            r_models = client.get("/api/v1/models", headers=headers)
            assert r_models.status_code == 200
            assert any(m["uri"] == model_uri for m in r_models.json()["models"])

            agent_uri = "agent://acme/finance/dev/analyst"
            _run_cli(
                provr_main,
                [
                    "agent",
                    "write",
                    agent_uri,
                    "--model",
                    model_uri,
                    "--system-prompt",
                    "prompt://acme/finance/dev/analyst.txt",
                    "-m",
                    "register analyst",
                    "--config",
                    str(cfg_path),
                ],
                capsys,
            )
            r_agents = client.get("/api/v1/agents/manifests", headers=headers)
            assert r_agents.status_code == 200
            assert any(a["uri"] == agent_uri for a in r_agents.json()["agents"])

            # 6. prove experiment write (ZERO RUNS + omitted {org} in scheme!) -> auto-visible in /experiments & /show!
            exp_uri = "experiment://acme/finance/dev/finqa/q1"
            _run_cli(
                prove_main,
                [
                    "experiment",
                    "write",
                    exp_uri,
                    "--kind",
                    "agent-eval",
                    "--description",
                    "Extract Q1 revenue accurately",
                    "--metric",
                    "precision",
                    "--project",
                    proj_uri,
                    "--type",
                    "finqa",
                    "-m",
                    "create experiment",
                    "--config",
                    str(cfg_path),
                ],
                capsys,
            )
            r_exps = client.get("/api/v1/experiments", headers=headers)
            assert r_exps.status_code == 200
            exp_rows = [e for e in r_exps.json()["experiments"] if e["uri"] == exp_uri]
            assert len(exp_rows) == 1
            assert exp_rows[0]["runs"] == 0

            r_exp_show = client.get("/api/v1/experiments/show", params={"uri": exp_uri}, headers=headers)
            assert r_exp_show.status_code == 200
            assert r_exp_show.json()["experiment"]["manifest"]["description"] == "Extract Q1 revenue accurately"

            # 7. provr run (NO --store, 5-seg --app WITHOUT --project, --profile-pin, --mock-response) -> auto-visible!
            run_yaml = tmp_path / "run.yaml"
            run_yaml.write_text(
                yaml.safe_dump(
                    {
                        "run": {
                            "org": "acme",
                            "domain": "finance",
                            "env": "dev",
                            "actor": "alice@acme.com",
                            "bundle_scheme": "run",
                        },
                        "agent": {
                            "name": "analyst-single",
                            "backend": "litellm",
                            "model": "openai/gpt-4o",
                            "prompt": "What was Acme revenue?",
                            "inputs": ["data://acme/finance/dev/reports/acme.txt"],
                        },
                    },
                    sort_keys=False,
                ),
                encoding="utf-8",
            )
            run_out = _run_cli(
                provr_main,
                [
                    "--runs",
                    str(runs_root),
                    "run",
                    str(run_yaml),
                    "--config",
                    str(cfg_path),
                    "--mode",
                    "lenient",
                    "--app",
                    app_uri,
                    "--profile-pin",
                    profile_pin,
                    "--mock-response",
                    "Acme Widgets reported $142.3M in 2025 revenue.",
                ],
                capsys,
            )
            single_run_id = json.loads(run_out)["run_id"]

            r_runs = client.get("/api/v1/runs", headers=headers)
            assert r_runs.status_code == 200
            assert any(r["run_id"] == single_run_id for r in r_runs.json()["runs"])

            # Delete local run folder and verify /api/v1/evidence/runs/{id}/verify STILL succeeds via pinned_bundle!
            run_dir = runs_root / single_run_id
            for root_p, dirs, files in os.walk(run_dir):
                os.chmod(root_p, stat.S_IRWXU)
                for d in dirs:
                    os.chmod(Path(root_p) / d, stat.S_IRWXU)
                for f in files:
                    os.chmod(Path(root_p) / f, stat.S_IRWXU)
            shutil.rmtree(run_dir)
            r_verify = client.post(f"/api/v1/evidence/runs/{single_run_id}/verify", headers=headers)
            assert r_verify.status_code == 200
            assert r_verify.json()["ok"] is True
            assert client.post(f"/api/v1/runs/{single_run_id}/verify", headers=headers).status_code == 404

            # Verify bound run appears on GET /api/v1/profiles/show!
            r_prof_show = client.get("/api/v1/profiles/show", params={"uri": profile_uri}, headers=headers)
            assert r_prof_show.status_code == 200
            assert any(r["run_id"] == single_run_id for r in r_prof_show.json()["runs"])
            assert any(a["app_uri"] == app_uri for a in r_prof_show.json()["bound_apps"])

            # 8. provr sweep + provr judge --code-file + prove assess (span) + pairwise + answer promote + filter save
            sweep_yaml = tmp_path / "sweep.yaml"
            sweep_yaml.write_text(
                yaml.safe_dump(
                    {
                        "run": {
                            "org": "acme",
                            "domain": "finance",
                            "env": "dev",
                            "actor": "alice@acme.com",
                            "bundle_scheme": "run",
                        },
                        "project": proj_uri,
                        "experiment": exp_uri,
                        "setups": [
                            {"name": "setup-a", "agent": agent_uri},
                            {"name": "setup-b", "backend": "litellm", "model": "openai/gpt-4o-mini"},
                        ],
                        "questions": [
                            {
                                "id": "revenue_analysis",
                                "prompt": "Extract Acme 2025 revenue.",
                                "inputs": ["data://acme/finance/dev/reports/acme.txt"],
                                "mock_response": "Acme 2025 revenue was $142.3M.",
                            },
                        ],
                    },
                    sort_keys=False,
                ),
                encoding="utf-8",
            )
            sweep_out = _run_cli(
                provr_main,
                ["--runs", str(runs_root), "sweep", str(sweep_yaml), "--config", str(cfg_path), "--mode", "lenient"],
                capsys,
            )
            cells = json.loads(sweep_out)["cells"]
            run_a, run_b = cells[0]["run_id"], cells[1]["run_id"]

            code_judge = tmp_path / "precision_checker.py"
            code_judge.write_text(
                "def judge(*, response, question, file, context, reference_answer,\n"
                "          trace=None, eval_criteria=None, config=None):\n"
                "    ok = '$142.3M' in response\n"
                "    return {\n"
                "        'acceptable': ok,\n"
                "        'explanation': 'exact match' if ok else 'missing',\n"
                "        'eval_criteria': {\n"
                "            'has_exact_figures': {'value': ok, 'explanation': 'checked'},\n"
                "        },\n"
                "    }\n",
                encoding="utf-8",
            )
            _run_cli(
                provr_main,
                [
                    "--runs",
                    str(runs_root),
                    "judge",
                    "--experiment",
                    exp_uri,
                    "--metric",
                    "precision",
                    "--code-file",
                    str(code_judge),
                    "--config",
                    str(cfg_path),
                ],
                capsys,
            )

            # Record a span-level human assessment on a real span from run_a (discovered via prove trace)
            # and verify GET /api/v1/evals/assessments attaches parent run_id!
            trace_out = _run_cli(prove_main, ["trace", run_a, "--json"], capsys)
            trace_doc = json.loads(trace_out)
            spans = trace_doc.get("spans") or []
            if spans:
                span_id = spans[0]["span_id"]
                _run_cli(
                    prove_main,
                    [
                        "assess",
                        "add",
                        span_id,
                        "--target-kind",
                        "span",
                        "--name",
                        "grounded",
                        "--value",
                        "1",
                        "--source",
                        "human",
                        "--created-by",
                        "alice@acme.com",
                    ],
                    capsys,
                )
            else:
                span_id = None
            _run_cli(
                prove_main,
                [
                    "pairwise",
                    "add",
                    run_a,
                    run_b,
                    "--question",
                    "revenue_analysis",
                    "--winner",
                    "a",
                    "--experiment",
                    exp_uri,
                    "--created-by",
                    "alice@acme.com",
                ],
                capsys,
            )
            _run_cli(
                prove_main,
                [
                    "--runs",
                    str(runs_root),
                    "answer",
                    "promote",
                    run_a,
                    "answer://acme/finance/dev/finqa/revenue_analysis/acme.md",
                    "--config",
                    str(cfg_path),
                    "-m",
                    "promote gold answer",
                ],
                capsys,
            )
            _run_cli(
                prove_main,
                [
                    "filter",
                    "save",
                    "exact-only",
                    "--experiment",
                    exp_uri,
                    "--config",
                    str(cfg_path),
                    "--filters",
                    json.dumps({"status": "completed"}),
                ],
                capsys,
            )

            r_eval_runs = client.get("/api/v1/evals/runs", params={"experiment": exp_uri}, headers=headers)
            assert r_eval_runs.status_code == 200
            eval_run_ids = {r["run_id"] for r in r_eval_runs.json()["runs"]}
            assert {run_a, run_b}.issubset(eval_run_ids)

            r_asmt = client.get("/api/v1/evals/assessments", params={"experiment": exp_uri}, headers=headers)
            assert r_asmt.status_code == 200
            asmt_rows = r_asmt.json()["assessments"]
            metric_names = {a["name"] for a in asmt_rows}
            assert "has_exact_figures" in metric_names
            assert "precision" not in metric_names
            if span_id is not None:
                span_asmts = [a for a in asmt_rows if a["target_kind"] == "span" and a["target_id"] == span_id]
                assert len(span_asmts) == 1
                assert span_asmts[0]["run_id"] == run_a

            r_elo = client.get("/api/v1/evals/elo", params={"experiment": exp_uri}, headers=headers)
            assert r_elo.status_code == 200
            assert len(r_elo.json()["ratings"]) >= 2

            r_filters = client.get("/api/v1/evals/saved-filters", params={"experiment": exp_uri}, headers=headers)
            assert r_filters.status_code == 200
            assert any(f["name"] == "exact-only" for f in r_filters.json()["saved_filters"])
            assert r_filters.json()["warnings"] == []

            r_ans = client.get(
                "/api/v1/evals/assets",
                params={"uri": "answer://acme/finance/dev/finqa/revenue_analysis/acme.md"},
                headers=headers,
            )
            assert r_ans.status_code == 200
            assert "$142.3M" in r_ans.json()["content"]

            # 9. provu user add / update / delete -> reflected automatically in POST /auth/login!
            _run_cli(
                provu_main,
                [
                    "user",
                    "add",
                    "--file",
                    str(users_file),
                    "--id",
                    "bob",
                    "--actor",
                    "bob@acme.com",
                    "--name",
                    "Bob",
                    "--org",
                    "acme",
                    "--roles",
                    "user",
                    "--password",
                    "bob-pass",
                ],
                capsys,
            )
            r_login_bob = client.post("/auth/login", json={"username": "bob", "password": "bob-pass"})
            assert r_login_bob.status_code == 200
            assert r_login_bob.json()["principal"]["roles"] == ["user"]

            _run_cli(
                provu_main,
                [
                    "user",
                    "update",
                    "--file",
                    str(users_file),
                    "--id",
                    "bob",
                    "--roles",
                    "researcher,user",
                ],
                capsys,
            )
            r_login_bob2 = client.post("/auth/login", json={"username": "bob", "password": "bob-pass"})
            assert r_login_bob2.status_code == 200
            assert set(r_login_bob2.json()["principal"]["roles"]) == {"researcher", "user"}

            _run_cli(provu_main, ["user", "delete", "--file", str(users_file), "--id", "bob"], capsys)
            r_login_bob3 = client.post("/auth/login", json={"username": "bob", "password": "bob-pass"})
            assert r_login_bob3.status_code == 401
