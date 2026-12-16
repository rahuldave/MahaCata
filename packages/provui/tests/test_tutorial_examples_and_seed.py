"""Tests for financial analysis tutorials, custom executors and provu seed-demo --profile tutorial."""

from __future__ import annotations

import asyncio
import importlib.util
import json
from pathlib import Path
from types import SimpleNamespace

import boto3
import pytest
import yaml
from fastapi.testclient import TestClient
from moto import mock_aws
from moto.server import ThreadedMotoServer

from examples.custom_executors.csv_retriever import CsvRetrieverExecutor, format_csv_text
from examples.custom_executors.summary_executor import SummaryExecutor
from examples.financial_analysis.judges.precision_checker import (
    evaluate,
    evaluate_precision,
    infer_report_key,
    make_precision_evaluator,
)
from provcat import Catalog, YamlConfig
from provevi import SqliteStore, verify_run
from provrun import SweepSpec, build_sweep_dag, format_sweep_dag_mermaid, lint_sweep_spec, run_sweep_sync
from provrun.cli import main as provr_main
from provrun.tools import ToolRegistry
from provui.app import create_app
from provui.auth import PasswordFileAuthProvider, add_user
from provui.broker import AllowAllBroker
from provui.cli import main as provu_main
from provui.demo import seed_demo
from provui.errors import ProvuiError

REPO_ROOT = Path(__file__).resolve().parents[3]
FIN_ROOT = REPO_ROOT / "examples" / "financial_analysis"
EXEC_ROOT = REPO_ROOT / "examples" / "custom_executors"
SECRET = "tutorial-profile-test-secret-0123456789"


def _load_calculator_module():
    """Import examples/financial_analysis/skills/financial-calculator/calculator.py directly."""
    calc_path = FIN_ROOT / "skills" / "financial-calculator" / "calculator.py"
    spec = importlib.util.spec_from_file_location("test_fin_calc_mod", calc_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_financial_calculator_script_and_tool_registry(capsys) -> None:
    """calculator.py and ToolRegistry financial_calculator compute ratios and reject invalid/zero inputs."""
    calc = _load_calculator_module()

    ratios = calc.compute_ratios(
        revenue=142.3,
        cogs=89.4,
        net_income=15.8,
        operating_income=21.7,
        prior_revenue=127.1,
        total_assets=200.0,
    )
    assert ratios == {
        "gross_margin_pct": 37.2,
        "net_margin_pct": 11.1,
        "operating_margin_pct": 15.2,
        "yoy_growth_pct": 12.0,
        "return_on_assets_pct": 7.9,
    }
    # Zero denominators, NaN/None inputs, and overflowed non-finite ratios never emit inf/NaN.
    assert calc.compute_ratios(revenue=0.0, cogs=10.0, prior_revenue=0.0, total_assets=0.0) == {}
    assert calc.compute_ratios(revenue=float("nan"), cogs=10.0) == {}
    assert calc.compute_ratios(revenue=1e-308, cogs=-1e308) == {}

    # CLI happy and error paths.
    rc_ok = calc.main(["--revenue", "142.3", "--cogs", "89.4", "--prior_revenue", "127.1"])
    assert rc_ok == 0
    out_ok = json.loads(capsys.readouterr().out)
    assert out_ok["gross_margin_pct"] == 37.2
    assert out_ok["yoy_growth_pct"] == 12.0

    rc_err = calc.main(["--revenue", "0"])
    assert rc_err == 1
    out_err = json.loads(capsys.readouterr().out)
    assert "error" in out_err

    # ToolRegistry loads financial_calculator cleanly and logs note_added into ctx.deps.run.recorder.
    reg = ToolRegistry(folders=[FIN_ROOT / "tools"])
    tools = reg.get(["financial_calculator"])
    assert len(tools) == 1
    recorded: list[tuple] = []

    class _FakeRecorder:
        def emit(self, ev_type, component, *, refs=None, data=None):
            recorded.append((ev_type, component, refs, data))

    fake_ctx = SimpleNamespace(deps=SimpleNamespace(run=SimpleNamespace(recorder=_FakeRecorder())))
    tool_out = json.loads(
        asyncio.run(tools[0].fn(fake_ctx, revenue=287.6, cogs=143.8, operating_income=45.4, prior_revenue=268.8))
    )
    assert tool_out["gross_margin_pct"] == 50.0
    assert tool_out["operating_margin_pct"] == 15.8
    assert tool_out["yoy_growth_pct"] == 7.0
    assert len(recorded) == 1 and recorded[0][0] == "note_added"

    err_out = json.loads(asyncio.run(tools[0].fn(fake_ctx, revenue=0.0)))
    assert "error" in err_out


def test_precision_checker_judge_and_tutorial_manifests() -> None:
    """precision_checker scores Acme/Globex precision & efficiency, and all 4 tutorial manifests lint cleanly."""
    acme_ok = evaluate_precision("Acme reported $142.28M audited revenue.", "acme_annual_report")
    assert acme_ok["has_exact_figures"] is True
    assert acme_ok["word_efficiency"] == "Concise"

    globex_mod = evaluate_precision("Globex revenue was $287.6 million. " + "word " * 250, "globex_annual_report")
    assert globex_mod["has_exact_figures"] is True
    assert globex_mod["word_efficiency"] == "Moderate"

    verbose_miss = evaluate_precision("Revenue grew strongly. " + "detail " * 420, "acme_annual_report")
    assert verbose_miss["has_exact_figures"] is False
    assert verbose_miss["word_efficiency"] == "Verbose"

    unknown_rep = evaluate_precision("$142.3M", "other_report")
    assert unknown_rep["has_exact_figures"] is False
    assert "Unknown report key" in unknown_rep["explanation"]

    assert infer_report_key("Globex Corporation reported strong results") == "globex_annual_report"
    assert infer_report_key("Acme Widgets overview") == "acme_annual_report"
    assert infer_report_key("Acme and Globex comparison") == "both"
    assert infer_report_key("superacme and myglobexCorp") is None
    assert evaluate("Acme reported $142.28M revenue.", {})[0] == 1.0
    assert (
        infer_report_key("Generic report", {"run_id": "run-1", "experiment_id": "experiment://acme/fin/dev/p/e"})
        is None
    )
    assert infer_report_key("Generic report", {"report_key": "globex_annual_report"}) == "globex_annual_report"

    # Multi-company ("both") precision check requires BOTH Acme and Globex exact revenue figures.
    both_ok = evaluate_precision("Acme had $142.3M and Globex had $287.64M.", "both")
    assert both_ok["has_exact_figures"] is True
    both_miss_acme = evaluate_precision("Acme had ~$140M and Globex had $287.6M.", "both")
    assert both_miss_acme["has_exact_figures"] is False
    assert "Acme" in both_miss_acme["explanation"]
    both_miss_globex = evaluate_precision("Acme had $142.28M and Globex had ~$290M.", "both")
    assert both_miss_globex["has_exact_figures"] is False
    assert "Globex" in both_miss_globex["explanation"]

    ev_fn = make_precision_evaluator()
    score, rationale = ev_fn("Globex FY2025 revenue was $287.64M.", {"experiment_id": "experiment://acme/fin/dev/p/e"})
    assert score == 1.0
    assert "Globex" in rationale
    score_both_fail, _ = ev_fn("Acme reported $142.3M while Globex reported ~$290M.", {})
    assert score_both_fail == 0.0
    score0, _ = ev_fn("Revenue was around $140M.", {"report_key": "acme_annual_report"})
    assert score0 == 0.0

    # Verify documented provr lint and provr dag CLI commands work on Tutorial 1.
    tut1_path = str(FIN_ROOT / "manifests" / "tutorial1_dag_sweep.yaml")
    assert provr_main(["lint", tut1_path]) == 0
    assert provr_main(["dag", tut1_path, "--format", "mermaid"]) == 0

    manifests = sorted((FIN_ROOT / "manifests").glob("tutorial*.yaml"))
    assert len(manifests) == 4
    for mf in manifests:
        text = mf.read_text(encoding="utf-8")
        lint_res = lint_sweep_spec(text, catalog=None)
        assert lint_res.ok, f"{mf.name} failed lint: {lint_res.issues}"
        spec = SweepSpec.from_dict(yaml.safe_load(text), where=mf.name)
        dag = build_sweep_dag(spec)
        mermaid = format_sweep_dag_mermaid(spec)
        assert mermaid.startswith("flowchart TD")
        if mf.name != "tutorial0_quickstart.yaml":
            assert dag["order"] == [
                "company_overview",
                "revenue_analysis",
                "product_segments",
                "strategic_outlook",
            ]
            assert {"from": "company_overview", "to": "revenue_analysis"} in dag["edges"]
            assert {"from": "revenue_analysis", "to": "strategic_outlook"} in dag["edges"]
            assert {"from": "product_segments", "to": "strategic_outlook"} in dag["edges"]


def test_custom_executors_csv_retriever_and_summary_executor(monkeypatch, tmp_path: Path) -> None:
    """CsvRetrieverExecutor and SummaryExecutor run end to end with provcat lineage and verified evidence."""
    for k, v in {"AWS_ACCESS_KEY_ID": "x", "AWS_SECRET_ACCESS_KEY": "x", "AWS_DEFAULT_REGION": "us-east-1"}.items():
        monkeypatch.setenv(k, v)
    csv_text = (EXEC_ROOT / "sample_metrics.csv").read_text(encoding="utf-8")
    md_out = format_csv_text(csv_text, fmt="markdown", max_rows=2)
    assert "| Acme Widgets" in md_out and "Globex Corporation" not in md_out
    json_out = json.loads(format_csv_text(csv_text, fmt="json", max_rows=1))
    assert len(json_out) == 1 and json_out[0]["company"] == "Acme Widgets"
    plain_out = format_csv_text(csv_text, fmt="plain")
    assert "company\tsegment" in plain_out
    assert format_csv_text("col1,col2\n") == "(empty CSV file)"

    # RFC 4180 edge cases: UTF-8 BOM, pipes/newlines/tabs in cells, and ragged extra columns.
    tricky_csv = '\ufeffname,note\n"Acme | Widgets","Line 1\nLine 2\tTab",extra_val\n'
    tricky_md = format_csv_text(tricky_csv, fmt="markdown")
    assert "\ufeff" not in tricky_md
    assert r"Acme \| Widgets" in tricky_md
    assert "Line 1 Line 2" in tricky_md
    assert "extra_1" in tricky_md and "extra_val" in tricky_md
    tricky_json = json.loads(format_csv_text(tricky_csv, fmt="json"))
    assert "name" in tricky_json[0] and tricky_json[0]["extra_1"] == "extra_val"
    assert None not in tricky_json[0]
    tricky_plain = format_csv_text(tricky_csv, fmt="plain")
    assert tricky_plain.count("\n") == 1
    assert "Line 1 Line 2 Tab" in tricky_plain

    # Header collision: existing extra_1 header is preserved and ragged values use extra_2.
    collision_csv = "name,extra_1\nAcme,keep_me,ragged_val\n"
    collision_json = json.loads(format_csv_text(collision_csv, fmt="json"))
    assert collision_json == [{"name": "Acme", "extra_1": "keep_me", "extra_2": "ragged_val"}]

    with pytest.raises(ValueError, match="unsupported CSV format"):
        format_csv_text(csv_text, fmt="xml")
    with pytest.raises(ValueError, match="max_rows"):
        format_csv_text(csv_text, max_rows=0)

    runs_root = tmp_path / "runs"
    db_path = tmp_path / "evidence.db"
    cfg_path = tmp_path / "provcat.yaml"

    with mock_aws():
        s3 = boto3.client("s3")
        for bkt in ("exec-data", "exec-runs"):
            s3.create_bucket(Bucket=bkt)
            s3.put_bucket_versioning(Bucket=bkt, VersioningConfiguration={"Status": "Enabled"})

        cfg_path.write_text(
            yaml.safe_dump(
                {
                    "stores": {"s3-exec": {"driver": "s3"}},
                    "schemes": {
                        "data": {
                            "parts": ["org", "domain", "env"],
                            "rest": "path",
                            "target": "s3-exec://exec-data/{ref}/{org}/{domain}/{env}/{path}",
                            "ref": "main",
                        },
                        "run": {
                            "parts": ["org", "domain", "env"],
                            "rest": "path",
                            "target": "s3-exec://exec-runs/{ref}/{org}/{domain}/{env}/{path}",
                            "ref": "main",
                        },
                    },
                }
            ),
            encoding="utf-8",
        )
        cat = Catalog(YamlConfig(cfg_path).load())
        csv_uri = "data://acme/finance/dev/metrics/sample_metrics.csv"
        report_uri = "data://acme/finance/dev/reports/acme_annual_report.txt"
        cat.put(csv_uri, csv_text.encode("utf-8"))
        cat.commit("data://acme/finance/dev/metrics", "Seed sample metrics CSV")
        cat.put(report_uri, (FIN_ROOT / "data" / "acme_annual_report.txt").read_bytes())
        cat.commit("data://acme/finance/dev/reports", "Seed Acme report")
        store = SqliteStore(db_path)

        # Run CsvRetrieverExecutor
        csv_exec = CsvRetrieverExecutor(
            catalog=cat,
            csv_uri=csv_uri,
            prompt="Which Acme segment had the highest operating margin?",
            model="openai/gpt-4o-mini",
            org="acme",
            domain="finance",
            env="dev",
            actor="analyst@acme.example",
            runs_root=runs_root,
            fmt="markdown",
            max_rows=3,
            store=store,
            bundle_scheme="run",
            mock_response="Custom Solutions led Acme with a 22.7% operating margin.",
        )
        csv_out = csv_exec.execute_sync()
        assert csv_out.status == "completed"
        assert verify_run(csv_out.folder, catalog=cat, store=store, require_bundle=True).ok

        # Run SummaryExecutor (two-step linked parent_run with include_original + dependency_response)
        sum_exec = SummaryExecutor(
            catalog=cat,
            input_uri=report_uri,
            prompt="State Acme FY2025 total revenue and top growth segment.",
            model="anthropic/claude-sonnet-4",
            summary_model="openai/gpt-4o-mini",
            org="acme",
            domain="finance",
            env="dev",
            actor="analyst@acme.example",
            runs_root=runs_root,
            include_original=True,
            dependency_response="Prior overview confirmed Acme Widgets HQ in Springfield, IL.",
            store=store,
            bundle_scheme="run",
            summary_mock_response="Summary: Acme FY2025 revenue $142.3M ($142.28M audited); Custom Solutions +28% YoY.",
            answer_mock_response=(
                "Acme FY2025 total revenue was $142.3M ($142.28M audited) led by Custom Solutions (+28%)."
            ),
        )
        sum_res = sum_exec.execute_sync()
        assert sum_res.summary_outcome.status == "completed"
        assert sum_res.answer_outcome is not None and sum_res.answer_outcome.status == "completed"
        assert "Summary: Acme FY2025" in sum_res.summary_text
        ans_row = store.run(sum_res.answer_outcome.run_id)
        assert ans_row is not None and ans_row["parent_run"] == sum_res.summary_outcome.run_id
        assert verify_run(sum_res.summary_outcome.folder, catalog=cat, store=store, require_bundle=True).ok
        assert verify_run(sum_res.answer_outcome.folder, catalog=cat, store=store, require_bundle=True).ok

        # SummaryExecutor stops cleanly if Step 1 fails (e.g. missing catalog input URI).
        bad_exec = SummaryExecutor(
            catalog=cat,
            input_uri="data://acme/finance/dev/reports/does_not_exist.txt",
            prompt="Summarize.",
            model="openai/gpt-4o-mini",
            org="acme",
            domain="finance",
            env="dev",
            actor="analyst@acme.example",
            runs_root=runs_root,
            summary_mock_response="unused",
        )
        bad_res = bad_exec.execute_sync()
        assert bad_res.summary_outcome.status != "completed"
        assert bad_res.answer_outcome is None

        # CsvRetrieverExecutor falls back cleanly on unversioned file:// URI and accepts pre-pinned URIs.
        plain_csv = tmp_path / "plain.csv"
        plain_csv.write_text("col\nval\n", encoding="utf-8")
        unver_cfg = tmp_path / "unver.yaml"
        unver_cfg.write_text(yaml.safe_dump({"stores": {"file": {"driver": "file"}}}), encoding="utf-8")
        unver_cat = Catalog(YamlConfig(unver_cfg).load())
        unver_out = CsvRetrieverExecutor(
            catalog=unver_cat,
            csv_uri=f"file://{plain_csv}",
            prompt="Read col.",
            model="openai/gpt-4o-mini",
            org="acme",
            domain="finance",
            env="dev",
            actor="analyst@acme.example",
            runs_root=runs_root,
            mock_response="val",
        ).execute_sync()
        assert unver_out.status == "completed"
        # MF-5 (R1): pre-selected logical URI keeps logical data:// scheme with pinned selector (never physical URI)
        # and StoreError from catalog.pin falls back cleanly to original URI.
        pre_selected_uri = f"{csv_uri}?at=branch:main"
        pre_pinned_out = CsvRetrieverExecutor(
            catalog=cat,
            csv_uri=pre_selected_uri,
            prompt="Read pinned.",
            model="openai/gpt-4o-mini",
            org="acme",
            domain="finance",
            env="dev",
            actor="analyst@acme.example",
            runs_root=runs_root,
            store=store,
            mock_response="ok",
        ).execute_sync()
        assert pre_pinned_out.status == "completed"
        assert store.runs_reading(csv_uri)  # Logical data:// lineage preserved!
        from provcat import StoreError

        orig_pin = cat.pin
        monkeypatch.setattr(cat, "pin", lambda _u: (_ for _ in ()).throw(StoreError("unpinnable")))
        fallback_out = CsvRetrieverExecutor(
            catalog=cat,
            csv_uri=csv_uri,
            prompt="Fallback pin.",
            model="openai/gpt-4o-mini",
            org="acme",
            domain="finance",
            env="dev",
            actor="analyst@acme.example",
            runs_root=runs_root,
            mock_response="ok",
        ).execute_sync()
        assert fallback_out.status == "completed"
        monkeypatch.setattr(cat, "pin", orig_pin)

        # SummaryExecutor rejects symlinked output/response.txt and handles missing response.txt.
        import examples.custom_executors.summary_executor as sum_mod

        fake_run_dir = tmp_path / "sym_summary_run"
        (fake_run_dir / "output").mkdir(parents=True)
        outside_secret = tmp_path / "outside.txt"
        outside_secret.write_text("SECRET", encoding="utf-8")
        (fake_run_dir / "output" / "response.txt").symlink_to(outside_secret)

        async def _fake_sym_run(*_a, **_k):
            """Return a fake completed RunOutcome whose output/response.txt is a symlink."""
            return SimpleNamespace(status="completed", folder=fake_run_dir, bundle=None, run_id="r-sym")

        monkeypatch.setattr(sum_mod, "run_agent", _fake_sym_run)
        with pytest.raises(ValueError, match="symlink"):
            SummaryExecutor(
                catalog=cat,
                input_uri=report_uri,
                prompt="Q",
                model="openai/gpt-4o-mini",
                org="acme",
                domain="finance",
                env="dev",
                actor="analyst@acme.example",
                runs_root=runs_root,
            ).execute_sync()

        # Directory at response.txt (non-file) raises ValueError; missing response.txt yields empty summary.
        (fake_run_dir / "output" / "response.txt").unlink()
        (fake_run_dir / "output" / "response.txt").mkdir()
        with pytest.raises(ValueError, match="escapes"):
            SummaryExecutor(
                catalog=cat,
                input_uri=report_uri,
                prompt="Q",
                model="openai/gpt-4o-mini",
                org="acme",
                domain="finance",
                env="dev",
                actor="analyst@acme.example",
                runs_root=runs_root,
            ).execute_sync()
        (fake_run_dir / "output" / "response.txt").rmdir()
        missing_res = SummaryExecutor(
            catalog=cat,
            input_uri=report_uri,
            prompt="Q",
            model="openai/gpt-4o-mini",
            org="acme",
            domain="finance",
            env="dev",
            actor="analyst@acme.example",
            runs_root=runs_root,
        ).execute_sync()
        assert missing_res.summary_text == ""
        monkeypatch.undo()


def test_seed_demo_tutorial_profile_and_workbench_api(monkeypatch, tmp_path: Path) -> None:
    """provu seed-demo --profile tutorial seeds reports, skills, prompts, answers, 4-node DAG and judges."""
    for k, v in {
        "AWS_ACCESS_KEY_ID": "demo",
        "AWS_SECRET_ACCESS_KEY": "demo",
        "AWS_DEFAULT_REGION": "us-east-1",
    }.items():
        monkeypatch.setenv(k, v)
    with pytest.raises(ProvuiError, match="unsupported seed profile"):
        seed_demo(tmp_path / "bad", s3_endpoint="http://127.0.0.1:5055", profile="unknown")

    server = ThreadedMotoServer(ip_address="127.0.0.1", port=0)
    server.start()
    try:
        _, port = server._server.server_address
        endpoint = f"http://127.0.0.1:{port}"
        ws = tmp_path / "tutorial-ws"

        rc = provu_main(["seed-demo", "--dir", str(ws), "--s3-endpoint", endpoint, "--profile", "tutorial"])
        assert rc == 0

        cfg_path = ws / "provcat.yaml"
        db_path = ws / "evidence.db"
        assert cfg_path.is_file() and db_path.is_file()

        users_file = tmp_path / "users.yaml"
        add_user(
            users_file,
            user_id="alice",
            actor="alice@acme.local",
            password="secret-password",
            display_name="Alice",
            org="acme",
            roles=["researcher"],
        )
        app = create_app(
            auth_provider=PasswordFileAuthProvider(users_file, session_secret=SECRET, secure_cookie=False),
            broker=AllowAllBroker(),
            catalog_source=YamlConfig(cfg_path),
            evidence_store=SqliteStore(db_path),
        )
        client = TestClient(app)
        assert client.post("/auth/login", json={"username": "alice", "password": "secret-password"}).status_code == 200

        tut_exp = "experiment://acme/finance/dev/annual-report-analysis/tutorial-dag"
        cfg_resp = client.get("/api/v1/evals/config", params={"experiment": tut_exp})
        assert cfg_resp.status_code == 200, cfg_resp.text
        dag = cfg_resp.json()["dag"]
        assert dag is not None
        assert dag["order"] == ["company_overview", "revenue_analysis", "product_segments", "strategic_outlook"]
        assert "revenue_analysis --> strategic_outlook" in dag["mermaid"]
        assert "product_segments --> strategic_outlook" in dag["mermaid"]

        runs_resp = client.get("/api/v1/evals/runs", params={"experiment": tut_exp})
        assert runs_resp.status_code == 200, runs_resp.text
        runs = runs_resp.json()["runs"]
        assert len(runs) == 8
        assert all("has_exact_figures" in r["scores"] and "accuracy" in r["scores"] for r in runs)
        assert any("reference_f1" in r["scores"] for r in runs)

        # Verify tutorial runs are linked to the Annual Report Analyst Workbench app and have real Judge Traces.
        all_runs_resp = client.get("/api/v1/runs", params={"experiment": tut_exp, "include_internal": "false"})
        assert all_runs_resp.status_code == 200
        tut_run_rows = all_runs_resp.json()["runs"]
        assert len(tut_run_rows) == 8
        assert all(r["app_uri"] == "app://acme/finance/dev/annual-report-analysis/workbench" for r in tut_run_rows)

        jt_resp = client.get(f"/api/v1/evals/runs/{runs[0]['run_id']}/judge-trace")
        assert jt_resp.status_code == 200, jt_resp.text
        jt_rows = jt_resp.json()["judge_traces"]
        assert len(jt_rows) >= 1 and jt_rows[0]["run_id"]

        # Verify Elo pairwise comparisons and Elo leaderboard are populated from real EloJudge runs.
        pw_resp = client.get("/api/v1/evals/pairwise", params={"experiment": tut_exp})
        assert pw_resp.status_code == 200
        assert len(pw_resp.json()["votes"]) >= 1
        assert len(pw_resp.json()["elo"]) >= 1

        # Verify rooted local files:// store has a real .provcat/ commit.
        seeded_cat_check = Catalog(YamlConfig(cfg_path).load())
        assert seeded_cat_check.read("files://acme/local/dev/notes/workspace-guide.md")
        assert len(seeded_cat_check.log("files://acme/local/dev/notes")) >= 1

        # Verify scoped prompt://, skill:// and answer:// assets are readable via /api/v1/evals/assets.
        for asset_uri in (
            "prompt://acme/finance/dev/annual-report-analysis/tutorial-dag/system/agent_analyst_skilled_v2.txt",
            "skill://acme/finance/dev/annual-report-analysis/tutorial-dag/financial-calculator/SKILL.md",
            "answer://acme/finance/dev/annual-report-analysis/tutorial-dag/revenue_analysis/acme_annual_report.txt",
        ):
            ar = client.get("/api/v1/evals/assets", params={"uri": asset_uri})
            assert ar.status_code == 200, f"{asset_uri}: {ar.text}"
            assert ar.json()["content"].strip()

        # Verify all three tutorial agent:// manifests appear in /api/v1/agents/manifests.
        ags = client.get("/api/v1/agents/manifests")
        assert ags.status_code == 200
        ag_uris = {a["uri"] for a in ags.json()["agents"]}
        assert {
            "agent://acme/finance/dev/analyst-v1",
            "agent://acme/finance/dev/analyst-v2",
            "agent://acme/finance/dev/analyst-skilled-pydantic",
        } <= ag_uris

        # Verify Tutorial 0 and Tutorial 1 manifests execute cleanly against the seeded tutorial catalog.
        seeded_cat = Catalog(YamlConfig(cfg_path).load())
        seeded_store = SqliteStore(db_path)
        for mf_name in ("tutorial0_quickstart.yaml", "tutorial1_dag_sweep.yaml"):
            mf_spec = SweepSpec.from_dict(
                yaml.safe_load((FIN_ROOT / "manifests" / mf_name).read_text(encoding="utf-8")),
                where=mf_name,
            )
            mf_res = run_sweep_sync(mf_spec, catalog=seeded_cat, runs_root=ws / "runs", store=seeded_store)
            assert mf_res.failed == 0 and mf_res.completed == len(mf_spec.setups) * len(mf_spec.questions)

        # Verify --env staging --profile tutorial works cleanly (strict pinning on tutorial runs).
        ws_staging = tmp_path / "tutorial-staging-ws"
        rc_stg = provu_main(
            [
                "seed-demo",
                "--dir",
                str(ws_staging),
                "--s3-endpoint",
                endpoint,
                "--env",
                "staging",
                "--profile",
                "tutorial",
            ]
        )
        assert rc_stg == 0
    finally:
        server.stop()
