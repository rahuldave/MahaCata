"""Reproducible from-scratch demo workspace bootstrap for provui."""

from __future__ import annotations

import asyncio
import importlib.util
import os
import shutil
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import boto3
import yaml

from provcat import Catalog, YamlConfig
from provevi import (
    AppManifest,
    Experiment,
    ProjectManifest,
    SqliteStore,
    verify_run,
    write_app,
    write_experiment,
    write_profile,
    write_project,
)
from provrun import (
    AgentSpec,
    EloJudge,
    InputSpec,
    LocalEnvSecretsManager,
    ReferenceJudge,
    RubricJudge,
    SweepSpec,
    run_agent,
    run_judge_pass_sync,
    run_sweep_sync,
    write_agent,
    write_model,
)

from .errors import ProvuiError
from .tours import list_tours, tour_project_uri, tour_to_project_manifest

__all__ = ["seed_demo"]

_TOUR_EXPERIMENTS: dict[str, tuple[str, str, str]] = {
    "provrun-tutorial": (
        "provrun-tutorial/tutorial",
        "tutorial",
        "Step-by-step provrun walkthrough verifying pinned snapshots and evidence chains.",
    ),
    "provevi-tutorial": (
        "provevi-tutorial/tutorial",
        "tutorial",
        "Step-by-step provevi walkthrough covering SQLite queries, verification and experiments.",
    ),
    "provcat": (
        "provcat/tour",
        "tour",
        "End-to-end provcat catalog tour over versioned data commits and stages.",
    ),
}


def _rmtree_readonly(path: Path) -> None:
    """Remove a directory tree that may contain read-only (0555/0444) staged run inputs without following symlinks."""
    if path.is_symlink():
        path.unlink()
        return
    for root_dir, dir_names, file_names in os.walk(path, followlinks=False):
        root_p = Path(root_dir)
        if root_p.is_symlink():  # pragma: no cover - defensive guard
            continue
        os.chmod(root_p, 0o700)
        for d in dir_names:
            dp = root_p / d
            if not dp.is_symlink():
                os.chmod(dp, 0o700)
        for f in file_names:
            fp = root_p / f
            if not fp.is_symlink():
                os.chmod(fp, 0o600)
    shutil.rmtree(path)


def _ensure_versioned_bucket(client: Any, bucket: str) -> None:
    """Create a versioned S3 bucket if missing and enable object versioning."""
    existing = {b["Name"] for b in client.list_buckets().get("Buckets", [])}
    if bucket not in existing:
        client.create_bucket(Bucket=bucket)
    client.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={"Status": "Enabled"})


def _find_tutorial_assets_dir() -> Path:
    """Locate examples/financial_analysis containing synthetic reports, prompts, skills and reference answers."""
    for base in (Path.cwd(), Path(__file__).resolve().parent):
        for candidate in (base, *base.parents):
            assets = candidate / "examples" / "financial_analysis"
            if (assets / "data" / "acme_annual_report.txt").is_file():
                return assets
    raise ProvuiError("could not locate examples/financial_analysis assets directory")  # pragma: no cover


def _load_precision_evaluator(assets_dir: Path, report_key: str) -> Any:
    """Load make_precision_evaluator(report_key) from examples/financial_analysis/judges/precision_checker.py."""
    judge_path = assets_dir / "judges" / "precision_checker.py"
    spec = importlib.util.spec_from_file_location("mahacata_tutorial_precision_checker", judge_path)
    if spec is None or spec.loader is None:  # pragma: no cover - defensive import guard
        raise ProvuiError(f"cannot load precision_checker at {judge_path}")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.make_precision_evaluator(report_key)


def seed_demo(
    target_dir: Path,  # Output folder receiving provcat.yaml, cache/, runs/ and evidence.db
    *,
    s3_endpoint: str,  # Versioned S3 endpoint URL (for example http://127.0.0.1:5055 for moto_server)
    org: str = "acme",  # Organization segment used in demo URIs
    env: str = "dev",  # Environment segment used in demo URIs
    profile: str = "default",  # Seed profile: "default", "workbench" or "tutorial"
    environ: Mapping[str, str] | None = None,  # Optional env override for AWS credentials
) -> dict[str, Any]:  # Summary with catalog path, evidence DB path, apps, experiments and verified runs
    """Bootstrap a complete MahaCata demo workspace from scratch with real verified runs.

    Creates versioned S3 buckets at ``s3_endpoint`` and writes a clean ``provcat.yaml``
    with data, experiment and run schemes plus config-backed ``apps``. When
    ``profile="workbench"``, it also adds multi-backend stores (rooted file, lakeFS,
    read-only GitHub and Hugging Face entries), a depends_on DAG sweep, human and
    judge assessments and blind pairwise A/B votes. When ``profile="tutorial"``, it
    seeds the Financial Analysis Tutorials (Acme and Globex annual reports, prompts,
    skills, reference answers, ``model://`` and ``agent://`` manifests, a 4-question
    diamond DAG sweep, precision-checker code judge scores and pairwise votes).
    """
    if not s3_endpoint.strip():
        raise ProvuiError("s3_endpoint is required to seed a versioned demo workspace")
    if profile not in {"default", "workbench", "tutorial"}:
        raise ProvuiError(f"unsupported seed profile {profile!r}; expected 'default', 'workbench' or 'tutorial'")
    root = Path(target_dir).resolve()
    root.mkdir(parents=True, exist_ok=True)

    # Set deterministic demo AWS credentials only when unset so local moto_server works.
    env_map = dict(os.environ if environ is None else environ)
    aws_key = env_map.get("AWS_ACCESS_KEY_ID") or "demo"
    aws_secret = env_map.get("AWS_SECRET_ACCESS_KEY") or "demo"
    aws_region = env_map.get("AWS_DEFAULT_REGION") or "us-east-1"
    prev_aws = {k: os.environ.get(k) for k in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_DEFAULT_REGION")}
    os.environ["AWS_ACCESS_KEY_ID"] = aws_key
    os.environ["AWS_SECRET_ACCESS_KEY"] = aws_secret
    os.environ["AWS_DEFAULT_REGION"] = aws_region

    try:
        s3 = boto3.client(
            "s3",
            endpoint_url=s3_endpoint,
            aws_access_key_id=aws_key,
            aws_secret_access_key=aws_secret,
            region_name=aws_region,
        )
        data_bucket = f"{org}-demo-data"
        exp_bucket = f"{org}-demo-exps"
        run_bucket = f"{org}-demo-runs"
        profile_bucket = f"{org}-demo-profiles"
        model_bucket = f"{org}-demo-models"
        agent_bucket = f"{org}-demo-agents"
        buckets = [data_bucket, exp_bucket, run_bucket, profile_bucket, model_bucket, agent_bucket]
        prompt_bucket = f"{org}-demo-prompts"
        skill_bucket = f"{org}-demo-skills"
        answer_bucket = f"{org}-demo-answers"
        buckets.extend([prompt_bucket, skill_bucket, answer_bucket])
        for bucket in buckets:
            _ensure_versioned_bucket(s3, bucket)

        cache_root = root / "cache"
        runs_root = root / "runs"
        if runs_root.is_symlink() or runs_root.exists():
            _rmtree_readonly(runs_root)
        runs_root.mkdir(parents=True, exist_ok=True)
        local_notes_dir = root / "local_notes"
        if local_notes_dir.exists():
            shutil.rmtree(local_notes_dir)
        local_notes_dir.mkdir(parents=True, exist_ok=True)
        db_path = root / "evidence.db"
        cfg_path = root / "provcat.yaml"
        if db_path.exists():
            db_path.unlink()
        for suffix in ("-wal", "-shm"):
            side = Path(f"{db_path}{suffix}")
            if side.exists():
                side.unlink()

        base_cfg: dict[str, Any] = {
            "stores": {
                "s3-demo": {
                    "driver": "s3",
                    "endpoint_url": s3_endpoint,
                },
                "local-notes": {
                    "driver": "file",
                    "root": str(local_notes_dir),
                    "versioned": True,
                },
            },
            "schemes": {
                "data": {
                    "parts": ["org", "domain", "env"],
                    "rest": "path",
                    "target": f"s3-demo://{data_bucket}/{{ref}}/{{domain}}/{{env}}/{{path}}",
                    "ref": "main",
                    "tenant": "org",
                },
                "experiment": {
                    "parts": ["org", "domain", "env", "project", "name"],
                    "rest": "path",
                    "target": f"s3-demo://{exp_bucket}/{{ref}}/{{domain}}/{{env}}/{{project}}/{{name}}/{{path}}",
                    "ref": "main",
                    "tenant": "org",
                },
                "run": {
                    "parts": ["org", "domain", "env", "project", "experiment", "run_id"],
                    "rest": "path",
                    "target": f"s3-demo://{run_bucket}/{{ref}}/{{domain}}/{{env}}/{{project}}/{{experiment}}/{{run_id}}/{{path}}",
                    "ref": "main",
                    "tenant": "org",
                },
                "profile": {
                    "parts": ["org", "domain", "env"],
                    "rest": "path",
                    "target": f"s3-demo://{profile_bucket}/{{ref}}/{{org}}/{{domain}}/{{env}}/{{path}}",
                    "ref": "main",
                    "tenant": "org",
                },
                "model": {
                    "parts": ["org", "domain", "env"],
                    "rest": "path",
                    "target": f"s3-demo://{model_bucket}/{{ref}}/{{org}}/{{domain}}/{{env}}/{{path}}",
                    "ref": "main",
                    "tenant": "org",
                },
                "agent": {
                    "parts": ["org", "domain", "env"],
                    "rest": "path",
                    "target": f"s3-demo://{agent_bucket}/{{ref}}/{{org}}/{{domain}}/{{env}}/{{path}}",
                    "ref": "main",
                    "tenant": "org",
                },
                "files": {
                    "parts": ["org", "domain", "env"],
                    "rest": "path",
                    "target": "local-notes:///{org}/{domain}/{env}/{path}",
                    "tenant": "org",
                },
                "prompt": {
                    "parts": ["org", "domain", "env"],
                    "rest": "path",
                    "target": f"s3-demo://{prompt_bucket}/{{ref}}/{{org}}/{{domain}}/{{env}}/{{path}}",
                    "ref": "main",
                    "tenant": "org",
                },
                "skill": {
                    "parts": ["org", "domain", "env"],
                    "rest": "path",
                    "target": f"s3-demo://{skill_bucket}/{{ref}}/{{org}}/{{domain}}/{{env}}/{{path}}",
                    "ref": "main",
                    "tenant": "org",
                },
                "answer": {
                    "parts": ["org", "domain", "env"],
                    "rest": "path",
                    "target": f"s3-demo://{answer_bucket}/{{ref}}/{{org}}/{{domain}}/{{env}}/{{path}}",
                    "ref": "main",
                    "tenant": "org",
                },
            },
            "entries": {
                f"data://{org}/demo/{env}": {
                    "target": f"s3-demo://{data_bucket}/main/demo/{env}",
                },
                f"files://{org}/local/{env}/notes": {
                    "target": f"local-notes:///{org}/local/{env}/notes",
                },
            },
            "stages": {
                f"data://{org}/demo/{env}/reports/revenue-q4.txt": {
                    "prod": "branch:main",
                }
            },
            "cache": {"root": str(cache_root)},
        }
        if profile == "workbench":
            rubrics_dir = root / "rubrics"
            rubrics_dir.mkdir(parents=True, exist_ok=True)
            (rubrics_dir / "accuracy.md").write_text(
                "# Accuracy Rubric\n\nScore 1.0 when both Q4 revenue ($45M) and operating margin (19%) are cited.\n",
                encoding="utf-8",
            )
            (rubrics_dir / "grounded.md").write_text(
                "# Groundedness Rubric\n\nScore true when every numeric claim matches the staged source filing.\n",
                encoding="utf-8",
            )
            base_cfg["stores"].update(
                {
                    "local-rubrics": {"driver": "file", "root": str(rubrics_dir)},
                    "lakefs-demo": {"driver": "lakefs", "endpoint_url": "http://127.0.0.1:8001"},
                    "github-public": {"driver": "github"},
                    "hf-public": {"driver": "hf"},
                }
            )
            base_cfg["schemes"]["rubric"] = {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "local-rubrics:///{path}",
            }
            base_cfg["entries"].update(
                {
                    f"rubric://{org}/eval/{env}/accuracy.md": {"target": "local-rubrics:///accuracy.md"},
                    f"rubric://{org}/eval/{env}/grounded.md": {"target": "local-rubrics:///grounded.md"},
                    f"data://{org}/lake/{env}": {"target": f"lakefs-demo://{org}-lake/main/evals"},
                    "data://public/github/dev/docs": {"target": "github-public://rahuldave/MahaCata/main/docs"},
                    "data://public/hf/dev/benchmarks": {
                        "target": "hf-public://datasets/mahacata-synthetic/eval-sample"
                    },
                }
            )
        if profile == "tutorial":
            base_cfg["entries"][f"data://{org}/finance/{env}"] = {
                "target": f"s3-demo://{data_bucket}/main/finance/{env}",
            }
        cfg_path.write_text(yaml.safe_dump(base_cfg, sort_keys=False), encoding="utf-8")
        source = YamlConfig(cfg_path, writable=True)
        cat = Catalog.open(source, cache_root=cache_root)

        # 1. Commit real versioned datasets (S3 + rooted LocalStore with .provcat/ commits).
        local_notes_folder = f"files://{org}/local/{env}/notes"
        cat.put(
            f"{local_notes_folder}/workspace-guide.md",
            b"# Local Workspace Guide\n\nRooted LocalStore commits store snapshots under .provcat/.\n",
        )
        cat.commit(local_notes_folder, "Initial rooted LocalStore commit")

        # Seed baseline project-scoped prompt, skill and answer so ScopedAssetsPanel is populated in all profiles.
        rev_prompt_folder = f"prompt://{org}/risk/{env}/revenue-assistant/system"
        cat.put(
            f"{rev_prompt_folder}/analyst.md",
            b"Answer quarterly revenue questions concisely using only staged filings with exact figures.\n",
        )
        cat.commit(rev_prompt_folder, "Seed baseline revenue-assistant system prompt")
        rev_skill_folder = f"skill://{org}/risk/{env}/revenue-assistant/filing-check"
        cat.put(
            f"{rev_skill_folder}/SKILL.md",
            b"---\nname: filing-check\n---\nVerify every dollar and margin figure against the restated filing.\n",
        )
        cat.commit(rev_skill_folder, "Seed baseline revenue-assistant skill")
        rev_answer_folder = f"answer://{org}/risk/{env}/revenue-assistant/q1"
        cat.put(
            f"{rev_answer_folder}/revenue-q4.txt",
            b"Restated Q4 2025 revenue was $45M with a 19% operating margin.\n",
        )
        cat.commit(rev_answer_folder, "Seed baseline revenue-assistant reference answer")

        report_uri = f"data://{org}/demo/{env}/reports/revenue-q4.txt"
        reports_folder = f"data://{org}/demo/{env}/reports"
        cat.put(report_uri, b"Revenue in Q4 2025 was 42 million.\nOperating margin was 18%.\n")
        report_v1_pin = str(cat.commit(reports_folder, "Initial Q4 revenue report"))
        cat.put(report_uri, b"Revenue in Q4 2025 was 45 million after restatement.\nOperating margin was 19%.\n")
        cat.commit(reports_folder, "Restated Q4 revenue report")

        eval_uri = f"data://{org}/demo/{env}/evals/revenue-questions.csv"
        evals_folder = f"data://{org}/demo/{env}/evals"
        cat.put(
            eval_uri,
            b"id,question,expected\nq1,What was Q4 revenue?,45 million\nq2,What was operating margin?,19%\n",
        )
        cat.commit(evals_folder, "Seed revenue eval benchmark")

        # 1b. Commit sample base and child governance profiles (profile://).
        base_profile_uri = f"profile://{org}/platform/{env}/enterprise-base"
        child_profile_uri = f"profile://{org}/risk/{env}/revenue-portal"
        base_profile_pin, _ = write_profile(
            cat,
            base_profile_uri,
            {
                "api_version": "mahacata.profile/v0.1",
                "kind": "ApplicationProfile",
                "metadata": {"name": "enterprise-base", "lifecycle_status": "base_profile"},
                "inheritance": {"parent": None, "override_policy": "additive"},
                "surfaces": {"allowed_surface_types": ["react_app", "api"], "external_facing_allowed": False},
                "authority": {"default_level": "L1_DRAFT"},
                "access": {"access_broker_required": True, "ambient_credentials_allowed": False},
                "sandbox": {"required_by_default": True},
                "evidence": {"bundle_required": True},
            },
            message="Seed enterprise base profile",
        )
        child_profile_pin, _ = write_profile(
            cat,
            child_profile_uri,
            {
                "api_version": "mahacata.profile/v0.1",
                "kind": "ApplicationProfile",
                "metadata": {"name": "revenue-portal", "lifecycle_status": "draft"},
                "inheritance": {"parent": base_profile_pin},
                "authority": {"default_level": "L1_DRAFT"},
                "telemetry": {"level": "usage"},
            },
            message="Seed revenue portal child profile",
        )
        profiles_created = [base_profile_uri, child_profile_uri]

        # 1c. Commit sample model:// and agent:// catalog manifests.
        gpt_model_uri = f"model://{org}/eval/{env}/openai/gpt-4o-mini"
        claude_model_uri = f"model://{org}/eval/{env}/anthropic/claude-haiku-4-5"
        gpt_model_pin, _ = write_model(
            cat,
            gpt_model_uri,
            {
                "provider": "openai",
                "pinned_model_id": "gpt-4o-mini-2024-07-18",
                "backend": "litellm",
                "endpoint": {"kind": "direct", "credential_ref": "env:OPENAI_API_KEY"},
                "limits": {"max_context_tokens": 128000, "max_output_tokens": 16384},
                "pricing_usd_per_1m": {"input": 0.15, "cached_input": 0.075, "output": 0.60},
                "policy": {"allowed_envs": [env, "staging"], "data_classification_max": "confidential"},
            },
            message="Seed OpenAI GPT-4o mini model manifest",
        )
        write_model(
            cat,
            claude_model_uri,
            {
                "provider": "anthropic",
                "pinned_model_id": "claude-haiku-4-5-20251001",
                "backend": "litellm",
                "endpoint": {"kind": "direct", "credential_ref": "env:ANTHROPIC_API_KEY"},
                "limits": {"max_context_tokens": 200000, "max_output_tokens": 8192},
                "pricing_usd_per_1m": {"input": 1.0, "cached_input": 0.1, "output": 5.0},
                "policy": {"allowed_envs": [env, "staging", "prod"], "data_classification_max": "restricted"},
            },
            message="Seed Anthropic Claude Haiku 4.5 model manifest",
        )
        models_created = [gpt_model_uri, claude_model_uri]

        analyst_agent_uri = f"agent://{org}/risk/{env}/revenue-analyst"
        write_agent(
            cat,
            analyst_agent_uri,
            {
                "model": gpt_model_pin,
                "system_prompt": "Summarize quarterly financial filings concisely with exact citations.",
                "skills": [],
                "tools": ["read_filing"],
                "limits": {"max_turns": 6, "max_tokens": 4096},
            },
            message="Seed revenue-analyst agent manifest",
        )
        agents_created = [analyst_agent_uri]

        # 2. Register config-backed projects (credit-qa + revenue-assistant + built-in tours).
        credit_project_uri = f"project://{org}/risk/{env}/credit-qa"
        credit_exp_uri = f"experiment://{org}/risk/{env}/credit-qa/baseline"
        projects_registered: list[str] = []
        write_project(
            cat,
            credit_project_uri,
            ProjectManifest(
                kind="agent",
                description="Credit Q&A project workspace over quarterly filings.",
                owner="risk-ml@example.com",
                default_experiment=credit_exp_uri,
                experiments=(credit_exp_uri,),
                agents=(analyst_agent_uri,),
                entrypoint="packages/provrun/examples/file-run.yaml",
                supports_online=False,
            ),
        )
        projects_registered.append(credit_project_uri)

        rev_project_uri = f"project://{org}/risk/{env}/revenue-assistant"
        base_exp_uri = f"experiment://{org}/risk/{env}/revenue-assistant/baseline"
        canary_exp_uri = f"experiment://{org}/risk/{env}/revenue-assistant/canary-v2"
        eval_exp_uri = f"experiment://{org}/risk/{env}/revenue-assistant/offline-eval"

        write_project(
            cat,
            rev_project_uri,
            ProjectManifest(
                kind="agent",
                description="Revenue Q&A assistant over quarterly filings.",
                owner="risk-ml@example.com",
                default_experiment=base_exp_uri,
                canary_experiments=(canary_exp_uri,),
                experiments=(eval_exp_uri,),
                agents=(analyst_agent_uri, f"{org}/risk/{env}/revenue-agent"),
                entrypoint="packages/provrun/examples/file-run.yaml",
                supports_online=False,
            ),
        )
        projects_registered.append(rev_project_uri)

        tour_exp_links: list[tuple[str, str, str, str]] = []
        for entry in list_tours():
            t_uri = tour_project_uri(entry, org=org, domain="tours", env=env)
            base_manifest = tour_to_project_manifest(entry, owner=org)
            default_exp: str | None = None
            if entry.id in _TOUR_EXPERIMENTS:
                exp_tail, exp_type, exp_desc = _TOUR_EXPERIMENTS[entry.id]
                default_exp = f"experiment://{org}/tours/{env}/{exp_tail}"
                tour_exp_links.append((t_uri, default_exp, exp_type, exp_desc))
            write_project(
                cat,
                t_uri,
                ProjectManifest(
                    kind=base_manifest.kind,
                    description=base_manifest.description,
                    owner=base_manifest.owner,
                    default_experiment=default_exp,
                    canary_experiments=(),
                    experiments=(default_exp,) if default_exp else (),
                    agents=base_manifest.agents,
                    entrypoint=base_manifest.entrypoint,
                    supports_online=base_manifest.supports_online,
                ),
            )
            projects_registered.append(t_uri)

        # 3. Commit real experiment.yaml manifests (project, baseline, canary, standalone, tutorial/tour).
        experiments_created: list[str] = []
        write_experiment(
            cat,
            credit_exp_uri,
            Experiment(
                kind="agent-eval",
                description="Project-scoped baseline credit Q&A experiment.",
                inputs=(report_uri,),
                metrics=("accuracy", "citation_match"),
                project=credit_project_uri,
                type="revenue-qa",
            ),
            "Project baseline credit experiment v1",
        )
        experiments_created.append(credit_exp_uri)

        write_experiment(
            cat,
            base_exp_uri,
            Experiment(
                kind="agent-eval",
                description="Steady-state baseline revenue Q&A prompt.",
                inputs=(report_uri,),
                metrics=("accuracy", "citation_match"),
                project=rev_project_uri,
                type="revenue-qa",
            ),
            "Baseline revenue experiment v1",
        )
        experiments_created.append(base_exp_uri)

        write_experiment(
            cat,
            canary_exp_uri,
            Experiment(
                kind="agent-eval",
                description="Canary v2 prompt with explicit restatement check.",
                inputs=(report_uri,),
                metrics=("accuracy", "citation_match"),
                project=rev_project_uri,
                type="revenue-qa",
            ),
            "Canary v2 revenue experiment",
        )
        experiments_created.append(canary_exp_uri)

        write_experiment(
            cat,
            eval_exp_uri,
            Experiment(
                kind="agent-eval",
                description="Offline revenue benchmark inside revenue-assistant.",
                inputs=(eval_uri, report_uri),
                metrics=("accuracy",),
                project=rev_project_uri,
                type="revenue-qa",
            ),
            "Offline revenue eval",
        )
        experiments_created.append(eval_exp_uri)

        for t_proj_uri, t_exp_uri, t_type, t_desc in tour_exp_links:
            write_experiment(
                cat,
                t_exp_uri,
                Experiment(
                    kind="agent-eval",
                    description=t_desc,
                    inputs=(report_uri,),
                    metrics=("verified",),
                    project=t_proj_uri,
                    type=t_type,
                ),
                f"Seed {t_type} experiment for {t_proj_uri}",
            )
            experiments_created.append(t_exp_uri)

        # 4. Register config-backed 5-segment apps and run real provrun executions into SQLite.
        store = SqliteStore(db_path)
        portal_app_uri = f"app://{org}/risk/{env}/credit-qa/portal"
        write_app(
            cat,
            portal_app_uri,
            AppManifest(
                name="Credit Q&A Portal",
                description="Draft analyst workbench serving credit-qa answers.",
                owner="risk-ml@example.com",
                status="draft",
                surfaces=("react_app", "api"),
                entrypoints=("POST /api/v1/runs",),
                default_experiment=credit_exp_uri,
                profile_uri=child_profile_uri,
                profile_pin=child_profile_pin,
            ),
        )
        user_apps_created = [portal_app_uri]
        v1_report_pinned = f"{report_uri}?at={report_v1_pin.split('?at=', 1)[1]}"

        run_plan: list[dict[str, Any]] = [
            # Baseline project run 1 (inherits default_experiment automatically, pinned to v1 report).
            {
                "name": "revenue-agent",
                "domain": "risk",
                "project": rev_project_uri,
                "experiment": None,
                "inputs": [v1_report_pinned],
                "allow": [v1_report_pinned],
                "prompt": "Summarize Q4 2025 revenue.",
                "mock": "Q4 2025 revenue was 42 million with an 18% operating margin.",
            },
            # Baseline project run 2 (inherits default_experiment automatically, latest restated report).
            {
                "name": "revenue-agent",
                "domain": "risk",
                "project": rev_project_uri,
                "experiment": None,
                "inputs": [report_uri],
                "allow": [],
                "prompt": "Summarize Q4 2025 revenue after restatement.",
                "mock": "After restatement, Q4 2025 revenue was 45 million (19% margin).",
            },
            # Canary deploy run (explicit canary experiment under same project).
            {
                "name": "revenue-agent-v2",
                "domain": "risk",
                "project": rev_project_uri,
                "experiment": canary_exp_uri,
                "inputs": [report_uri],
                "allow": [],
                "prompt": "Summarize restated Q4 2025 revenue and cite exact figures.",
                "mock": "Restated Q4 2025 revenue: $45M; operating margin: 19% (per revenue-q4.txt).",
            },
            # Standalone experiment run (no project, same type=revenue-qa for cross-experiment comparison).
            {
                "name": "revenue-eval-harness",
                "domain": "risk",
                "project": None,
                "experiment": eval_exp_uri,
                "inputs": [eval_uri, report_uri],
                "allow": [],
                "prompt": "Evaluate revenue answers against benchmark questions.",
                "mock": "Benchmark score: 2/2 exact matches (accuracy=1.0).",
            },
        ]

        # Add real tutorial and tour runs (inheriting each tour project's default_experiment).
        for t_proj_uri, _t_exp_uri, t_type, t_desc in tour_exp_links:
            slug = t_proj_uri.rsplit("/", 1)[-1]
            run_plan.append(
                {
                    "name": f"{slug}-runner",
                    "domain": "tours",
                    "project": t_proj_uri,
                    "experiment": None,
                    "inputs": [report_uri],
                    "allow": [],
                    "prompt": f"Run {t_type} verification check: {t_desc}",
                    "mock": f"Completed {slug} {t_type} run against pinned Q4 report.",
                }
            )

        run_ids: list[str] = []
        for item in run_plan:
            spec = AgentSpec(
                name=item["name"],
                backend="litellm",
                model="openai/gpt-4o-mini",
                instructions="Answer concisely using only the staged inputs.",
                prompt=item["prompt"],
                inputs=tuple(InputSpec(uri) for uri in item["inputs"]),
                settings={"mock_response": item["mock"]},
            )
            outcome = asyncio.run(
                run_agent(
                    spec,
                    catalog=cat,
                    runs_root=runs_root,
                    org=org,
                    domain=item["domain"],
                    env=env,
                    actor="demo@example.com",
                    mode="lenient",
                    store=store,
                    project=item["project"],
                    experiment=item["experiment"],
                    allow=item["allow"],
                    bundle_scheme="run",
                )
            )
            if outcome.status != "completed":
                raise ProvuiError(f"demo run {item['name']} failed: {outcome.error}")
            chk = verify_run(outcome.folder, catalog=cat, store=store, require_bundle=True)
            if not chk.ok:
                raise ProvuiError(f"seeded run {outcome.run_id} failed verification: {chk.problems}")
            run_ids.append(outcome.run_id)

        assessments_created = 0
        pairwise_created = 0
        if profile == "workbench":
            wb_project_uri = f"project://{org}/eval/{env}/filing-workbench"
            wb_exp_uri = f"experiment://{org}/eval/{env}/filing-workbench/dag-benchmark"
            alt_org = "beacon" if org == "acme" else f"{org}-labs"
            alt_project_uri = f"project://{alt_org}/eval/{env}/filing"
            alt_exp_uri = f"experiment://{alt_org}/eval/{env}/filing/cross-org-check"
            rubric_uri = f"rubric://{org}/eval/{env}/accuracy.md"

            write_project(
                cat,
                wb_project_uri,
                ProjectManifest(
                    kind="agent",
                    description="Multi-model filing extraction and verification benchmark workbench.",
                    owner="alice@acme.example",
                    default_experiment=wb_exp_uri,
                    canary_experiments=(),
                    experiments=(wb_exp_uri,),
                    agents=(
                        f"{org}/eval/{env}/extractor-mini",
                        f"{org}/eval/{env}/extractor-sonnet",
                        f"{org}/eval/{env}/extractor-gpt4o",
                    ),
                    entrypoint="packages/provrun/examples/file-run.yaml",
                    supports_online=False,
                ),
            )
            projects_registered.append(wb_project_uri)

            write_experiment(
                cat,
                wb_exp_uri,
                Experiment(
                    kind="agent-eval",
                    description="Two-step depends_on DAG sweep comparing three models on Q4 filing extraction.",
                    inputs=(report_uri, rubric_uri),
                    metrics=("accuracy", "grounded", "contains_45m"),
                    project=wb_project_uri,
                    type="filing-dag",
                ),
                "Seed Phase 5 workbench DAG benchmark",
            )
            experiments_created.append(wb_exp_uri)

            alt_report_uri = f"data://{alt_org}/demo/{env}/reports/revenue-q4.txt"
            alt_reports_folder = f"data://{alt_org}/demo/{env}/reports"
            cat.put(
                alt_report_uri,
                b"Beacon Q4 2025 restated revenue was 45 million.\nOperating margin was 19%.\n",
            )
            cat.commit(alt_reports_folder, "Seed secondary org Q4 report")

            write_project(
                cat,
                alt_project_uri,
                ProjectManifest(
                    kind="eval",
                    description="Secondary synthetic org project for cross-org executive rollups.",
                    owner="alice@acme.example",
                    default_experiment=alt_exp_uri,
                    experiments=(alt_exp_uri,),
                ),
            )
            projects_registered.append(alt_project_uri)

            write_experiment(
                cat,
                alt_exp_uri,
                Experiment(
                    kind="agent-eval",
                    description="Secondary synthetic org experiment for cross-org executive rollups.",
                    inputs=(alt_report_uri,),
                    metrics=("accuracy",),
                    project=alt_project_uri,
                    type="filing-dag",
                ),
                "Seed secondary org benchmark",
            )
            experiments_created.append(alt_exp_uri)

            # Execute a real 3-setup x 2-question depends_on DAG sweep via run_sweep_sync().
            sweep_spec = SweepSpec.from_dict(
                {
                    "run": {
                        "org": org,
                        "domain": "eval",
                        "env": env,
                        "actor": "alice@acme.example",
                        "bundle_scheme": "run",
                    },
                    "project": wb_project_uri,
                    "experiment": wb_exp_uri,
                    "setups": [
                        {
                            "name": "extractor-mini",
                            "backend": "litellm",
                            "model": "openai/gpt-4o-mini",
                            "instructions": "Extract revenue and operating margin concisely.",
                        },
                        {
                            "name": "extractor-sonnet",
                            "backend": "litellm",
                            "model": "anthropic/claude-sonnet-4",
                            "instructions": "Extract revenue and margin with explicit restatement citation.",
                        },
                        {
                            "name": "extractor-gpt4o",
                            "backend": "litellm",
                            "model": "openai/gpt-4o",
                            "instructions": "Extract structured revenue figures and verify against source.",
                        },
                    ],
                    "questions": [
                        {
                            "id": "extract-metrics",
                            "prompt": "Extract restated Q4 2025 revenue and operating margin from the filing.",
                            "inputs": [report_uri, rubric_uri],
                            "mock_response": "Restated Q4 2025 revenue was $45M with a 19% operating margin.",
                        },
                        {
                            "id": "verify-summary",
                            "prompt": "Verify the extracted Q4 figures and produce a two-line audit summary.",
                            "depends_on": ["extract-metrics"],
                            "mock_response": "Verified against filing: Q4 revenue is $45M and operating margin is 19%.",
                        },
                    ],
                }
            )
            sweep_res = run_sweep_sync(sweep_spec, catalog=cat, runs_root=runs_root, store=store)
            sweep_rids: list[str] = []
            for cell in sweep_res.cells:
                if cell.status != "completed" or cell.run_id is None:  # pragma: no cover - defensive mock guard
                    raise ProvuiError(f"workbench sweep cell {cell.setup}/{cell.question} failed: {cell.error}")
                sweep_rids.append(cell.run_id)
                run_ids.append(cell.run_id)

            # Add one secondary-researcher / secondary-org run so multi-org & multi-actor filters shine.
            alt_outcome = asyncio.run(
                run_agent(
                    AgentSpec(
                        name="beacon-auditor",
                        backend="litellm",
                        model="openai/gpt-4o-mini",
                        instructions="Audit filing figures concisely.",
                        prompt="Confirm Q4 revenue and operating margin.",
                        inputs=(InputSpec(alt_report_uri),),
                        settings={"mock_response": "Confirmed Q4 revenue $45M and 19% margin."},
                    ),
                    catalog=cat,
                    runs_root=runs_root,
                    org=alt_org,
                    domain="eval",
                    env=env,
                    actor="carol@beacon.example",
                    store=store,
                    experiment=alt_exp_uri,
                    bundle_scheme="run",
                )
            )
            if alt_outcome.status != "completed":  # pragma: no cover - defensive mock guard
                raise ProvuiError(f"workbench secondary org run failed: {alt_outcome.error}")
            run_ids.append(alt_outcome.run_id)

            # Record deterministic rule assessments via run_judge_pass_sync (source="code").
            code_asmts = run_judge_pass_sync(
                store,
                run_ids=sweep_rids,
                metric_name="contains_45m",
                rubric="Check whether restated $45M figure appears in response.",
                evaluator=lambda txt, _r: (1.0 if "45m" in txt.lower() else 0.0, "checked $45M citation"),
                runs_root=runs_root,
                actor="rule-checker@acme.example",
            )
            assessments_created += len(code_asmts)

            # Record human reviews + real RubricJudge child runs (populating Judge Traces & non-trivial kappa).
            human_scores = [0.8, 0.9, 1.0, 1.0, 0.9, 0.8]
            judge_scores = [0.8, 0.7, 1.0, 1.0, 0.9, 0.6]
            human_grounded = [True, True, True, True, False, True]
            judge_grounded = [True, False, True, True, False, True]
            for idx, rid in enumerate(sweep_rids):
                store.record_assessment(
                    target_kind="run",
                    target_id=rid,
                    name="accuracy",
                    value=human_scores[idx],
                    rationale="Human review of extracted figures and citations.",
                    source="human",
                    created_by="bob@acme.example",
                    metadata={"scale_min": 0.0, "scale_max": 1.0, "rubric": rubric_uri},
                )
                RubricJudge(
                    store,
                    run_ids=[rid],
                    metric_name="accuracy",
                    rubric="Score 0.0 to 1.0 on exact Q4 revenue ($45M) and operating margin (19%) citations.",
                    judge_spec=AgentSpec(
                        name="accuracy-judge",
                        backend="litellm",
                        model="openai/gpt-4o",
                        prompt="Grade extracted filing figures against accuracy rubric.",
                        settings={
                            "mock_response": (
                                f'{{"score": {judge_scores[idx]}, '
                                f'"rationale": "Automated judge grading against {rubric_uri}."}}'
                            )
                        },
                    ),
                    catalog=cat,
                    runs_root=runs_root,
                    actor="openai/gpt-4o",
                ).execute_sync()
                store.record_assessment(
                    target_kind="run",
                    target_id=rid,
                    name="grounded",
                    value=human_grounded[idx],
                    rationale="Checked claim alignment with source filing.",
                    source="human",
                    created_by="bob@acme.example",
                )
                RubricJudge(
                    store,
                    run_ids=[rid],
                    metric_name="grounded",
                    rubric="Verify every numeric claim matches the staged source filing.",
                    judge_spec=AgentSpec(
                        name="groundedness-judge",
                        backend="litellm",
                        model="openai/gpt-4o",
                        prompt="Verify groundedness against source filing.",
                        settings={
                            "mock_response": (
                                f'{{"score": {"true" if judge_grounded[idx] else "false"}, '
                                '"rationale": "Automated groundedness check."}'
                            )
                        },
                    ),
                    catalog=cat,
                    runs_root=runs_root,
                    actor="openai/gpt-4o",
                ).execute_sync()
                assessments_created += 4

            # Record blind pairwise votes across setups while leaving pairs open for live Arena voting!
            extract_cells = [c for c in sweep_res.cells if c.question == "extract-metrics" and c.run_id]
            verify_cells = [c for c in sweep_res.cells if c.question == "verify-summary" and c.run_id]
            if len(extract_cells) >= 3 and len(verify_cells) >= 3:
                pairs = [
                    (extract_cells[0].run_id, extract_cells[1].run_id, "b", "extract-metrics", "Stronger citation."),
                    (extract_cells[1].run_id, extract_cells[2].run_id, "a", "extract-metrics", "Cleaner summary."),
                    (verify_cells[0].run_id, verify_cells[2].run_id, "b", "verify-summary", "More complete audit."),
                    (verify_cells[1].run_id, verify_cells[2].run_id, "tie", "verify-summary", "Equally accurate."),
                ]
                for ra, rb, winner, qk, rat in pairs:
                    assert ra is not None and rb is not None
                    store.record_pairwise(
                        run_a=ra,
                        run_b=rb,
                        winner=winner,
                        experiment=wb_exp_uri,
                        question_key=qk,
                        rationale=rat,
                        created_by="bob@acme.example",
                    )
                    pairwise_created += 1

            # Verify every workbench run AFTER assessments and pairwise votes are written!
            wb_verify_rids = [*sweep_rids, alt_outcome.run_id]
            if sweep_res.dag_run_id:
                wb_verify_rids.append(sweep_res.dag_run_id)
            for rid in wb_verify_rids:
                chk = verify_run(runs_root / rid, catalog=cat, store=store, require_bundle=True)
                if not chk.ok:  # pragma: no cover - defensive verification guard
                    raise ProvuiError(f"workbench run {rid} failed verification: {chk.problems}")

        if profile == "tutorial":
            assets_dir = _find_tutorial_assets_dir()
            tut_project_uri = f"project://{org}/finance/{env}/annual-report-analysis"
            tut_exp_uri = f"experiment://{org}/finance/{env}/annual-report-analysis/tutorial-dag"
            tut_app_uri = f"app://{org}/finance/{env}/annual-report-analysis/workbench"
            tut_scope_tail = "annual-report-analysis/tutorial-dag"

            # Commit Acme and Globex FY2025 annual reports into versioned data:// storage.
            fin_reports_folder = f"data://{org}/finance/{env}/reports"
            acme_report_uri = f"{fin_reports_folder}/acme_annual_report.txt"
            globex_report_uri = f"{fin_reports_folder}/globex_annual_report.txt"
            cat.put(acme_report_uri, (assets_dir / "data" / "acme_annual_report.txt").read_bytes())
            cat.put(globex_report_uri, (assets_dir / "data" / "globex_annual_report.txt").read_bytes())
            fin_reports_pin = str(cat.commit(fin_reports_folder, "Seed Acme and Globex FY2025 annual reports"))
            fin_reports_sel = fin_reports_pin.split("?at=", 1)[1]
            acme_report_pin = f"{acme_report_uri}?at={fin_reports_sel}"
            globex_report_pin = f"{globex_report_uri}?at={fin_reports_sel}"

            # Commit scoped prompts (system/ and user/) so Eval Workbench Prompts tab renders them.
            prompt_sys_folder = f"prompt://{org}/finance/{env}/{tut_scope_tail}/system"
            for p_file in sorted((assets_dir / "prompts" / "system").glob("*.txt")):
                cat.put(f"{prompt_sys_folder}/{p_file.name}", p_file.read_bytes())
            prompt_sys_pin = str(cat.commit(prompt_sys_folder, "Seed financial analysis tutorial system prompts"))
            prompt_sys_sel = prompt_sys_pin.split("?at=", 1)[1]

            prompt_user_folder = f"prompt://{org}/finance/{env}/{tut_scope_tail}/user"
            for q_file in sorted((assets_dir / "prompts" / "questions").glob("*.txt")):
                cat.put(f"{prompt_user_folder}/{q_file.name}", q_file.read_bytes())
            cat.commit(prompt_user_folder, "Seed financial analysis tutorial question prompts")

            # Commit scoped skills (numerical-verification and financial-calculator).
            nv_skill_folder = f"skill://{org}/finance/{env}/{tut_scope_tail}/numerical-verification"
            cat.put(
                f"{nv_skill_folder}/SKILL.md",
                (assets_dir / "skills" / "numerical-verification" / "SKILL.md").read_bytes(),
            )
            nv_skill_commit = str(cat.commit(nv_skill_folder, "Seed numerical-verification skill"))
            nv_skill_pin = f"{nv_skill_folder}?at={nv_skill_commit.split('?at=', 1)[1]}"

            fc_skill_folder = f"skill://{org}/finance/{env}/{tut_scope_tail}/financial-calculator"
            cat.put(
                f"{fc_skill_folder}/SKILL.md",
                (assets_dir / "skills" / "financial-calculator" / "SKILL.md").read_bytes(),
            )
            cat.put(
                f"{fc_skill_folder}/calculator.py",
                (assets_dir / "skills" / "financial-calculator" / "calculator.py").read_bytes(),
            )
            fc_skill_commit = str(cat.commit(fc_skill_folder, "Seed financial-calculator skill"))
            fc_skill_pin = f"{fc_skill_folder}?at={fc_skill_commit.split('?at=', 1)[1]}"

            # Also commit project-scoped copies of key prompts and skills so Project asset tabs are populated.
            proj_prompt_folder = f"prompt://{org}/finance/{env}/annual-report-analysis/system"
            for p_file in sorted((assets_dir / "prompts" / "system").glob("*.txt")):
                cat.put(f"{proj_prompt_folder}/{p_file.name}", p_file.read_bytes())
            cat.commit(proj_prompt_folder, "Seed project-scoped financial analysis system prompts")
            proj_skill_folder = f"skill://{org}/finance/{env}/annual-report-analysis/numerical-verification"
            cat.put(
                f"{proj_skill_folder}/SKILL.md",
                (assets_dir / "skills" / "numerical-verification" / "SKILL.md").read_bytes(),
            )
            cat.commit(proj_skill_folder, "Seed project-scoped numerical-verification skill")

            # Commit all 8 manual reference answers under answer://.
            ans_root = f"answer://{org}/finance/{env}/{tut_scope_tail}"
            for q_dir in sorted((assets_dir / "reference_answers").iterdir()):
                if q_dir.is_dir():
                    q_folder = f"{ans_root}/{q_dir.name}"
                    for ans_file in sorted(q_dir.glob("*.txt")):
                        cat.put(f"{q_folder}/{ans_file.name}", ans_file.read_bytes())
                    cat.commit(q_folder, f"Seed reference answers for {q_dir.name}")

            # Commit finance model:// and agent:// manifests.
            fin_gpt_uri = f"model://{org}/finance/{env}/openai/gpt-4o-mini"
            fin_sonnet_uri = f"model://{org}/finance/{env}/anthropic/claude-sonnet-4"
            fin_gpt_pin, _ = write_model(
                cat,
                fin_gpt_uri,
                {
                    "provider": "openai",
                    "pinned_model_id": "gpt-4o-mini-2024-07-18",
                    "backend": "litellm",
                    "endpoint": {"kind": "direct", "credential_ref": "env:OPENAI_API_KEY"},
                    "limits": {"max_context_tokens": 128000, "max_output_tokens": 16384},
                    "pricing_usd_per_1m": {"input": 0.15, "cached_input": 0.075, "output": 0.60},
                    "policy": {"allowed_envs": [env, "staging"], "data_classification_max": "confidential"},
                },
                message="Seed finance GPT-4o mini model manifest",
            )
            fin_sonnet_pin, _ = write_model(
                cat,
                fin_sonnet_uri,
                {
                    "provider": "anthropic",
                    "pinned_model_id": "claude-sonnet-4-20250514",
                    "backend": "litellm",
                    "endpoint": {"kind": "direct", "credential_ref": "env:ANTHROPIC_API_KEY"},
                    "limits": {"max_context_tokens": 200000, "max_output_tokens": 8192},
                    "pricing_usd_per_1m": {"input": 3.0, "cached_input": 0.3, "output": 15.0},
                    "policy": {"allowed_envs": [env, "staging", "prod"], "data_classification_max": "restricted"},
                },
                message="Seed finance Claude Sonnet 4 model manifest",
            )
            models_created.extend([fin_gpt_uri, fin_sonnet_uri])

            analyst_v1_uri = f"agent://{org}/finance/{env}/analyst-v1"
            analyst_v2_uri = f"agent://{org}/finance/{env}/analyst-v2"
            analyst_skilled_uri = f"agent://{org}/finance/{env}/analyst-skilled-pydantic"
            analyst_v1_pin, _ = write_agent(
                cat,
                analyst_v1_uri,
                {
                    "model": fin_gpt_pin,
                    "system_prompt": f"{prompt_sys_folder}/analyst.txt?at={prompt_sys_sel}",
                    "skills": [],
                    "tools": [],
                    "limits": {"max_turns": 4, "max_tokens": 2048},
                },
                message="Seed baseline financial analyst agent v1",
            )
            analyst_v2_pin, _ = write_agent(
                cat,
                analyst_v2_uri,
                {
                    "model": fin_sonnet_pin,
                    "system_prompt": f"{prompt_sys_folder}/agent_analyst_skilled_v2.txt?at={prompt_sys_sel}",
                    "skills": [nv_skill_pin, fc_skill_pin],
                    "tools": [],
                    "limits": {"max_turns": 6, "max_tokens": 4096},
                },
                message="Seed precision-optimized financial analyst agent v2",
            )
            write_agent(
                cat,
                analyst_skilled_uri,
                {
                    "model": fin_sonnet_pin,
                    "system_prompt": f"{prompt_sys_folder}/agent_analyst_skilled_v2.txt?at={prompt_sys_sel}",
                    "skills": [nv_skill_pin, fc_skill_pin],
                    "tools": ["grep_file", "add_note", "financial_calculator"],
                    "limits": {"max_turns": 8, "max_tokens": 4096},
                },
                message="Seed skilled PydanticAI financial analyst agent",
            )
            agents_created.extend([analyst_v1_uri, analyst_v2_uri, analyst_skilled_uri])

            tut0_exp_uri = f"experiment://{org}/finance/{env}/annual-report-analysis/tutorial0-quickstart"
            tut1_exp_uri = f"experiment://{org}/finance/{env}/annual-report-analysis/tutorial1-dag-sweep"
            tut2_exp_uri = f"experiment://{org}/finance/{env}/annual-report-analysis/tutorial2-skilled-agents"

            write_project(
                cat,
                tut_project_uri,
                ProjectManifest(
                    kind="agent",
                    description="Financial analysis tutorials (0-3) over Acme and Globex FY2025 annual reports.",
                    owner="finance-eval@example.com",
                    default_experiment=tut_exp_uri,
                    experiments=(tut0_exp_uri, tut1_exp_uri, tut2_exp_uri, tut_exp_uri),
                    agents=(analyst_v1_uri, analyst_v2_uri, analyst_skilled_uri),
                    entrypoint="examples/financial_analysis/manifests/tutorial3_evaluation.yaml",
                    supports_online=True,
                ),
            )
            projects_registered.append(tut_project_uri)

            write_app(
                cat,
                tut_app_uri,
                AppManifest(
                    name="Annual Report Analyst Workbench",
                    description="Tutorial evaluation workbench analyzing Acme and Globex FY2025 annual reports.",
                    owner="finance-eval@example.com",
                    status="active",
                    surfaces=("react_app", "cli"),
                    entrypoints=("examples/financial_analysis/manifests/tutorial3_evaluation.yaml",),
                    default_experiment=tut_exp_uri,
                    experiments=(tut0_exp_uri, tut1_exp_uri, tut2_exp_uri, tut_exp_uri),
                    profile_uri=child_profile_uri,
                    profile_pin=child_profile_pin,
                ),
            )
            user_apps_created.append(tut_app_uri)

            for stage_uri, stage_desc in (
                (tut0_exp_uri, "Tutorial 0 quickstart analyzing Acme FY2025 annual report."),
                (tut1_exp_uri, "Tutorial 1 four-question diamond DAG comparing two models on Acme."),
                (tut2_exp_uri, "Tutorial 2 live PydanticAI skilled agents with financial_calculator tool."),
            ):
                write_experiment(
                    cat,
                    stage_uri,
                    Experiment(
                        kind="agent-eval",
                        description=stage_desc,
                        inputs=(acme_report_uri,),
                        metrics=("has_exact_figures", "accuracy"),
                        project=tut_project_uri,
                        type="tutorial",
                    ),
                    f"Seed {stage_uri.rsplit('/', 1)[-1]} experiment",
                )
                experiments_created.append(stage_uri)

            write_experiment(
                cat,
                tut_exp_uri,
                Experiment(
                    kind="agent-eval",
                    description="4-question diamond DAG tutorial analyzing Acme and Globex FY2025 annual reports.",
                    inputs=(acme_report_uri, globex_report_uri),
                    metrics=("has_exact_figures", "accuracy"),
                    project=tut_project_uri,
                    type="tutorial",
                ),
                "Seed financial analysis tutorial experiment",
            )
            experiments_created.append(tut_exp_uri)

            tut_sweep_doc: dict[str, Any] = {
                "run": {
                    "org": org,
                    "domain": "finance",
                    "env": env,
                    "actor": "analyst@acme.example",
                    "bundle_scheme": "run",
                },
                "project": tut_project_uri,
                "app": tut_app_uri,
                "experiment": tut_exp_uri,
                "setups": [
                    {"name": "analyst-v1", "agent": analyst_v1_pin, "backend": "litellm"},
                    {"name": "analyst-v2", "agent": analyst_v2_pin, "backend": "litellm"},
                ],
                "questions": [
                    {
                        "id": "company_overview",
                        "prompt": (assets_dir / "prompts" / "questions" / "company_overview.txt")
                        .read_text(encoding="utf-8")
                        .strip(),
                        "inputs": [acme_report_pin, globex_report_pin],
                        "mock_response": (
                            "Acme Widgets Incorporated (Delaware, HQ Springfield, IL; 1,847 staff; subsidiary "
                            "Acme Digital Solutions; CEO Sarah Mitchell, CFO James Rodriguez) reported $142.3M "
                            "revenue. Globex Corporation (Nevada, HQ Cypress Creek, CA; 2,156 staff; subsidiary "
                            "Globex Defense Systems; CEO Marcus Chen, CFO Diana Patel) reported $287.6M revenue."
                        ),
                    },
                    {
                        "id": "revenue_analysis",
                        "prompt": (assets_dir / "prompts" / "questions" / "revenue_analysis.txt")
                        .read_text(encoding="utf-8")
                        .strip(),
                        "depends_on": ["company_overview"],
                        "inputs": [acme_report_pin, globex_report_pin],
                        "mock_response": (
                            "Acme FY2025 revenue was $142.3M (audited restated figure $142.28M per Footnote 1), "
                            "up 12.0% from $127.1M, with 37.2% gross margin ($52.9M), 15.3% operating margin "
                            "($21.7M) and 11.1% net margin ($15.8M). Globex FY2025 revenue was $287.6M "
                            "($287.64M audited per Footnote 1), up 7.0% from $268.8M, with 50.0% gross margin."
                        ),
                    },
                    {
                        "id": "product_segments",
                        "prompt": (assets_dir / "prompts" / "questions" / "product_segments.txt")
                        .read_text(encoding="utf-8")
                        .strip(),
                        "inputs": [acme_report_pin, globex_report_pin],
                        "mock_response": (
                            "Acme segments ($142.3M total): Industrial Widgets $78.5M (55.2%, 18.4% margin), "
                            "Consumer Widgets $41.2M (29.0%, 11.2% margin), and Custom Solutions $22.6M "
                            "(15.9%, 22.7% margin, +28% YoY, including $8.3M from subsidiary Acme Digital Solutions). "
                            "Globex divisions ($287.6M total): Enterprise Software $115.0M, Cybersecurity $74.8M, "
                            "Government Services $63.3M (including $41.2M from Globex Defense Systems) and R&D $34.5M."
                        ),
                    },
                    {
                        "id": "strategic_outlook",
                        "prompt": (assets_dir / "prompts" / "questions" / "strategic_outlook.txt")
                        .read_text(encoding="utf-8")
                        .strip(),
                        "depends_on": ["revenue_analysis", "product_segments"],
                        "inputs": [acme_report_pin, globex_report_pin],
                        "mock_response": (
                            "Acme ($142.3M revenue, $142.28M audited, +12.0% YoY) pairs #2 industrial share (18%) "
                            "with fast-growing Custom Solutions (22.7% margin, +28% YoY) and the $28M Precision "
                            "Parts acquisition, balancing 94% North American concentration and 62% COGS steel/aluminum "
                            "exposure. Globex ($287.6M, +7.0% YoY) combines 18% Cybersecurity growth and 38.7% R&D "
                            "margins with $47M new federal awards against 22% appropriations risk."
                        ),
                    },
                ],
            }
            cat.put(f"{tut_exp_uri}/sweep.yaml", yaml.safe_dump(tut_sweep_doc, sort_keys=False).encode("utf-8"))
            cat.commit(tut_exp_uri, "Commit 4-question diamond DAG sweep.yaml")

            tut_sweep_spec = SweepSpec.from_dict(tut_sweep_doc, where="tutorial-dag")
            tut_secrets = LocalEnvSecretsManager(
                {"OPENAI_API_KEY": "demo-mock-key", "ANTHROPIC_API_KEY": "demo-mock-key"}
            )
            tut_res = run_sweep_sync(
                tut_sweep_spec,
                catalog=cat,
                runs_root=runs_root,
                store=store,
                secrets_manager=tut_secrets,
                surface="react_app",
            )
            tut_rids: list[str] = []
            for cell in tut_res.cells:
                if cell.status != "completed" or cell.run_id is None:  # pragma: no cover - defensive mock guard
                    raise ProvuiError(f"tutorial sweep cell {cell.setup}/{cell.question} failed: {cell.error}")
                tut_rids.append(cell.run_id)
                run_ids.append(cell.run_id)

            # Run ported precision_checker code judge verifying BOTH Acme and Globex exact revenue figures.
            precision_eval = _load_precision_evaluator(assets_dir, "both")
            prec_asmts = run_judge_pass_sync(
                store,
                run_ids=tut_rids,
                metric_name="has_exact_figures",
                rubric="Verify exact Acme ($142.3M/$142.28M) and Globex ($287.6M/$287.64M) revenue figures.",
                evaluator=precision_eval,
                runs_root=runs_root,
                actor="precision-checker@acme.example",
            )
            assessments_created += len(prec_asmts)

            # Record human reviews + real RubricJudge child runs (populating Judge Traces & Cohen's kappa).
            tut_human = [0.9, 1.0, 0.8, 0.9, 1.0, 1.0, 0.9, 1.0]
            tut_judge = [0.9, 0.8, 0.8, 0.9, 1.0, 1.0, 0.9, 0.8]
            for idx, rid in enumerate(tut_rids):
                store.record_assessment(
                    target_kind="run",
                    target_id=rid,
                    name="accuracy",
                    value=tut_human[idx],
                    rationale="Human review of financial figures and subsidiary attribution.",
                    source="human",
                    created_by="reviewer@acme.example",
                    metadata={"scale_min": 0.0, "scale_max": 1.0},
                )
                RubricJudge(
                    store,
                    run_ids=[rid],
                    metric_name="accuracy",
                    rubric="Grade financial extraction accuracy against Acme and Globex FY2025 annual reports.",
                    judge_spec=AgentSpec(
                        name="financial-accuracy-judge",
                        backend="litellm",
                        model="anthropic/claude-sonnet-4",
                        prompt="Compare extracted financial figures against the staged annual reports.",
                        settings={
                            "mock_response": (
                                f'{{"score": {tut_judge[idx]}, '
                                '"rationale": "Automated accuracy judge comparing extracted figures '
                                'against annual report."}'
                            )
                        },
                    ),
                    catalog=cat,
                    runs_root=runs_root,
                    actor="anthropic/claude-sonnet-4",
                ).execute_sync()
                assessments_created += 2

            # Run deterministic ReferenceJudge on revenue_analysis runs against committed gold answer://.
            by_q: dict[str, list[str]] = {}
            for cell in tut_res.cells:
                if cell.run_id:
                    by_q.setdefault(cell.question, []).append(cell.run_id)
            rev_q_runs = by_q.get("revenue_analysis", [])
            if rev_q_runs:
                ref_asmts = ReferenceJudge(
                    store,
                    run_ids=rev_q_runs,
                    metric_name="reference_f1",
                    rubric="Token overlap F1 against gold Acme FY2025 revenue analysis reference answer.",
                    reference_uri=f"{ans_root}/revenue_analysis/acme_annual_report.txt",
                    catalog=cat,
                    runs_root=runs_root,
                    actor="reference-judge@acme.example",
                ).execute_sync()
                assessments_created += len(ref_asmts)

            # Run real LLM EloJudge on company_overview pair (populates automated pairwise judge trace!).
            overview_runs = by_q.get("company_overview", [])
            if len(overview_runs) >= 2:
                EloJudge(
                    store,
                    run_ids=overview_runs[:2],
                    metric_name="elo_overview",
                    rubric="Pick the clearer, better-cited company overview.",
                    judge_spec=AgentSpec(
                        name="financial-elo-judge",
                        backend="litellm",
                        model="anthropic/claude-sonnet-4",
                        prompt="Compare two company overview answers.",
                        settings={
                            "mock_response": (
                                '{"winner": "b", "rationale": "Skilled v2 cites subsidiaries and executive names."}'
                            )
                        },
                    ),
                    catalog=cat,
                    runs_root=runs_root,
                    actor="anthropic/claude-sonnet-4",
                ).execute_sync()
                pairwise_created += 1

            # Record human blind pairwise votes on revenue_analysis and strategic_outlook (leaving others open).
            for qk, winner, rationale in (
                ("revenue_analysis", "b", "Skilled v2 cites audited Footnote 1 figure cleanly."),
                ("strategic_outlook", "b", "Stronger quantified risk synthesis."),
            ):
                q_runs = by_q.get(qk, [])
                if len(q_runs) >= 2:
                    store.record_pairwise(
                        run_a=q_runs[0],
                        run_b=q_runs[1],
                        winner=winner,
                        experiment=tut_exp_uri,
                        question_key=qk,
                        rationale=rationale,
                        created_by="reviewer@acme.example",
                    )
                    pairwise_created += 1

            tut_verify_rids = list(tut_rids)
            if tut_res.dag_run_id:
                tut_verify_rids.append(tut_res.dag_run_id)
            for rid in tut_verify_rids:
                chk = verify_run(runs_root / rid, catalog=cat, store=store, require_bundle=True)
                if not chk.ok:  # pragma: no cover - defensive verification guard
                    raise ProvuiError(f"tutorial run {rid} failed verification: {chk.problems}")

        return {
            "profile": profile,
            "catalog": str(cfg_path),
            "evidence_db": str(db_path),
            "runs_root": str(runs_root),
            "cache_root": str(cache_root),
            "projects": projects_registered,
            "user_apps": user_apps_created,
            "profiles": profiles_created,
            "models": models_created,
            "agents": agents_created,
            "experiments": experiments_created,
            "runs": run_ids,
            "verified_count": len(run_ids),
            "assessments_count": assessments_created,
            "pairwise_count": pairwise_created,
        }
    finally:
        for k, old in prev_aws.items():
            if old is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = old
