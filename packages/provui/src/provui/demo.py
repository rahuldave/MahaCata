"""Reproducible from-scratch demo workspace bootstrap for provui."""

from __future__ import annotations

import asyncio
import os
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
    InputSpec,
    SweepSpec,
    run_agent,
    run_judge_pass_sync,
    run_sweep_sync,
    write_agent,
    write_model,
)

from .errors import ProvuiError
from .tours import list_tours, tour_app_uri, tour_to_app_manifest

__all__ = ["seed_demo"]

_TOUR_EXPERIMENTS: dict[str, tuple[str, str, str]] = {
    "provrun-tutorial": (
        "provrun/tutorial",
        "tutorial",
        "Step-by-step provrun walkthrough verifying pinned snapshots and evidence chains.",
    ),
    "provevi-tutorial": (
        "provevi/tutorial",
        "tutorial",
        "Step-by-step provevi walkthrough covering SQLite queries, verification and experiments.",
    ),
    "provcat": (
        "provcat/tour",
        "tour",
        "End-to-end provcat catalog tour over versioned data commits and stages.",
    ),
}


def _ensure_versioned_bucket(client: Any, bucket: str) -> None:
    """Create a versioned S3 bucket if missing and enable object versioning."""
    existing = {b["Name"] for b in client.list_buckets().get("Buckets", [])}
    if bucket not in existing:
        client.create_bucket(Bucket=bucket)
    client.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={"Status": "Enabled"})


def seed_demo(
    target_dir: Path,  # Output folder receiving provcat.yaml, cache/, runs/ and evidence.db
    *,
    s3_endpoint: str,  # Versioned S3 endpoint URL (for example http://127.0.0.1:5055 for moto_server)
    org: str = "acme",  # Organization segment used in demo URIs
    env: str = "dev",  # Environment segment used in demo URIs
    profile: str = "default",  # Seed profile: "default" or "workbench"
    environ: Mapping[str, str] | None = None,  # Optional env override for AWS credentials
) -> dict[str, Any]:  # Summary with catalog path, evidence DB path, apps, experiments and verified runs
    """Bootstrap a complete MahaCata demo workspace from scratch with real verified runs.

    Creates versioned S3 buckets at ``s3_endpoint`` and writes a clean ``provcat.yaml``
    with data, experiment and run schemes plus config-backed ``apps``. When
    ``profile="workbench"``, it also adds multi-backend stores (rooted file, lakeFS,
    read-only GitHub and Hugging Face entries), a depends_on DAG sweep, human and
    judge assessments and blind pairwise A/B votes.
    """
    if not s3_endpoint.strip():
        raise ProvuiError("s3_endpoint is required to seed a versioned demo workspace")
    if profile not in {"default", "workbench"}:
        raise ProvuiError(f"unsupported seed profile {profile!r}; expected 'default' or 'workbench'")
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
        for bucket in (data_bucket, exp_bucket, run_bucket, profile_bucket, model_bucket, agent_bucket):
            _ensure_versioned_bucket(s3, bucket)

        cache_root = root / "cache"
        runs_root = root / "runs"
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
                }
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
                    "parts": ["org", "team", "env", "project", "name"],
                    "rest": "path",
                    "target": f"s3-demo://{exp_bucket}/{{ref}}/{{team}}/{{env}}/{{project}}/{{name}}/{{path}}",
                    "ref": "main",
                    "tenant": "org",
                },
                "run": {
                    "parts": ["org", "domain", "env"],
                    "rest": "path",
                    "target": f"s3-demo://{run_bucket}/{{ref}}/{{domain}}/{{env}}/{{path}}",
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
            },
            "entries": {
                f"data://{org}/demo/{env}": {
                    "target": f"s3-demo://{data_bucket}/main/demo/{env}",
                }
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
        cfg_path.write_text(yaml.safe_dump(base_cfg, sort_keys=False), encoding="utf-8")
        source = YamlConfig(cfg_path, writable=True)
        cat = Catalog.open(source, cache_root=cache_root)

        # 1. Commit real versioned datasets.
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

        # 2. Register config-backed projects and legacy apps (primary project + revenue-assistant + built-in tours).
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
                agents=(f"{org}/risk/{env}/revenue-agent",),
                entrypoint="packages/provrun/examples/file-run.yaml",
                supports_online=False,
            ),
        )
        projects_registered.append(credit_project_uri)

        rev_app_uri = f"app://{org}/risk/{env}/revenue-assistant"
        base_exp_uri = f"experiment://{org}/risk/{env}/revenue/baseline"
        canary_exp_uri = f"experiment://{org}/risk/{env}/revenue/canary-v2"
        eval_exp_uri = f"experiment://{org}/risk/{env}/revenue/offline-eval"

        apps_registered: list[str] = []
        write_app(
            cat,
            rev_app_uri,
            AppManifest(
                kind="agent",
                description="Revenue Q&A assistant over quarterly filings.",
                owner="risk-ml@example.com",
                default_experiment=base_exp_uri,
                canary_experiments=(canary_exp_uri,),
                experiments=(eval_exp_uri,),
                agents=(f"{org}/risk/{env}/revenue-agent",),
                entrypoint="packages/provrun/examples/file-run.yaml",
                supports_online=False,
            ),
        )
        apps_registered.append(rev_app_uri)

        tour_exp_links: list[tuple[str, str, str, str]] = []
        for entry in list_tours():
            t_uri = tour_app_uri(entry, org=org, team="tours", env=env)
            base_manifest = tour_to_app_manifest(entry, owner=org)
            default_exp: str | None = None
            if entry.id in _TOUR_EXPERIMENTS:
                exp_tail, exp_type, exp_desc = _TOUR_EXPERIMENTS[entry.id]
                default_exp = f"experiment://{org}/tours/{env}/{exp_tail}"
                tour_exp_links.append((t_uri, default_exp, exp_type, exp_desc))
            write_app(
                cat,
                t_uri,
                AppManifest(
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
            apps_registered.append(t_uri)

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
                app=rev_app_uri,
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
                app=rev_app_uri,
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
                description="Standalone offline revenue benchmark (no owning app, shared type).",
                inputs=(eval_uri, report_uri),
                metrics=("accuracy",),
                app=None,
                type="revenue-qa",
            ),
            "Standalone offline revenue eval",
        )
        experiments_created.append(eval_exp_uri)

        for t_app_uri, t_exp_uri, t_type, t_desc in tour_exp_links:
            write_experiment(
                cat,
                t_exp_uri,
                Experiment(
                    kind="agent-eval",
                    description=t_desc,
                    inputs=(report_uri,),
                    metrics=("verified",),
                    app=t_app_uri,
                    type=t_type,
                ),
                f"Seed {t_type} experiment for {t_app_uri}",
            )
            experiments_created.append(t_exp_uri)

        # 4. Run real provrun executions into fresh SQLite store and verify every single one.
        store = SqliteStore(db_path)
        portal_app_uri = f"app://{org}/risk/{env}/credit-qa/portal"
        store.upsert_app(
            app_uri=portal_app_uri,
            project_uri=credit_project_uri,
            name="Credit Q&A Portal",
            description="Draft analyst workbench serving credit-qa answers.",
            owner="risk-ml@example.com",
            profile_uri=child_profile_uri,
            profile_pin=child_profile_pin,
            surfaces=["react_app", "api"],
            entrypoints=["POST /api/v1/runs"],
            status="draft",
        )
        user_apps_created = [portal_app_uri]
        v1_report_pinned = f"{report_uri}?at={report_v1_pin.split('?at=', 1)[1]}"

        run_plan: list[dict[str, Any]] = [
            # Baseline app run 1 (inherits default_experiment automatically, pinned to v1 report).
            {
                "name": "revenue-agent",
                "domain": "risk",
                "app": rev_app_uri,
                "experiment": None,
                "inputs": [v1_report_pinned],
                "allow": [v1_report_pinned],
                "prompt": "Summarize Q4 2025 revenue.",
                "mock": "Q4 2025 revenue was 42 million with an 18% operating margin.",
            },
            # Baseline app run 2 (inherits default_experiment automatically, latest restated report).
            {
                "name": "revenue-agent",
                "domain": "risk",
                "app": rev_app_uri,
                "experiment": None,
                "inputs": [report_uri],
                "allow": [],
                "prompt": "Summarize Q4 2025 revenue after restatement.",
                "mock": "After restatement, Q4 2025 revenue was 45 million (19% margin).",
            },
            # Canary deploy run (explicit canary experiment under same app).
            {
                "name": "revenue-agent-v2",
                "domain": "risk",
                "app": rev_app_uri,
                "experiment": canary_exp_uri,
                "inputs": [report_uri],
                "allow": [],
                "prompt": "Summarize restated Q4 2025 revenue and cite exact figures.",
                "mock": "Restated Q4 2025 revenue: $45M; operating margin: 19% (per revenue-q4.txt).",
            },
            # Standalone experiment run (no app, same type=revenue-qa for cross-experiment comparison).
            {
                "name": "revenue-eval-harness",
                "domain": "risk",
                "app": None,
                "experiment": eval_exp_uri,
                "inputs": [eval_uri, report_uri],
                "allow": [],
                "prompt": "Evaluate revenue answers against benchmark questions.",
                "mock": "Benchmark score: 2/2 exact matches (accuracy=1.0).",
            },
        ]

        # Add real tutorial and tour runs (inheriting each tour app's default_experiment).
        for t_app_uri, _t_exp_uri, t_type, t_desc in tour_exp_links:
            slug = t_app_uri.rsplit("/", 1)[-1]
            run_plan.append(
                {
                    "name": f"{slug}-runner",
                    "domain": "tours",
                    "app": t_app_uri,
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
                    store=store,
                    app=item["app"],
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
            wb_app_uri = f"app://{org}/eval/{env}/filing-workbench"
            wb_exp_uri = f"experiment://{org}/eval/{env}/filing/dag-benchmark"
            alt_org = "beacon" if org == "acme" else f"{org}-labs"
            alt_exp_uri = f"experiment://{alt_org}/eval/{env}/filing/cross-org-check"
            rubric_uri = f"rubric://{org}/eval/{env}/accuracy.md"

            write_app(
                cat,
                wb_app_uri,
                AppManifest(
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
            apps_registered.append(wb_app_uri)

            write_experiment(
                cat,
                wb_exp_uri,
                Experiment(
                    kind="agent-eval",
                    description="Two-step depends_on DAG sweep comparing three models on Q4 filing extraction.",
                    inputs=(report_uri, rubric_uri),
                    metrics=("accuracy", "grounded", "contains_45m"),
                    app=wb_app_uri,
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

            write_experiment(
                cat,
                alt_exp_uri,
                Experiment(
                    kind="agent-eval",
                    description="Secondary synthetic org experiment for cross-org executive rollups.",
                    inputs=(alt_report_uri,),
                    metrics=("accuracy",),
                    app=None,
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
                    "app": wb_app_uri,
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

            # Record human + judge accuracy and grounded assessments with partial disagreement (non-trivial kappa).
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
                store.record_assessment(
                    target_kind="run",
                    target_id=rid,
                    name="accuracy",
                    value=judge_scores[idx],
                    rationale="Automated judge grading against accuracy rubric.",
                    source="judge",
                    created_by="openai/gpt-4o",
                    metadata={"scale_min": 0.0, "scale_max": 1.0, "rubric": rubric_uri},
                )
                store.record_assessment(
                    target_kind="run",
                    target_id=rid,
                    name="grounded",
                    value=human_grounded[idx],
                    rationale="Checked claim alignment with source filing.",
                    source="human",
                    created_by="bob@acme.example",
                )
                store.record_assessment(
                    target_kind="run",
                    target_id=rid,
                    name="grounded",
                    value=judge_grounded[idx],
                    rationale="Automated groundedness check.",
                    source="judge",
                    created_by="openai/gpt-4o",
                )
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
            for rid in [*sweep_rids, alt_outcome.run_id]:
                chk = verify_run(runs_root / rid, catalog=cat, store=store, require_bundle=True)
                if not chk.ok:  # pragma: no cover - defensive verification guard
                    raise ProvuiError(f"workbench run {rid} failed verification: {chk.problems}")

        return {
            "profile": profile,
            "catalog": str(cfg_path),
            "evidence_db": str(db_path),
            "runs_root": str(runs_root),
            "cache_root": str(cache_root),
            "apps": apps_registered,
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
