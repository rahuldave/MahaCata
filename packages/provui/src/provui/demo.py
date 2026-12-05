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
    SqliteStore,
    verify_run,
    write_app,
    write_experiment,
)
from provrun import AgentSpec, InputSpec, run_agent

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
    environ: Mapping[str, str] | None = None,  # Optional env override for AWS credentials
) -> dict[str, Any]:  # Summary with catalog path, evidence DB path, apps, experiments and verified runs
    """Bootstrap a complete MahaCata demo workspace from scratch with real verified runs.

    Creates versioned S3 buckets at ``s3_endpoint`` and writes a clean ``provcat.yaml``
    with data, experiment and run schemes plus config-backed ``apps``. It then commits
    datasets and ``experiment.yaml`` manifests, runs ``provrun`` into SQLite and verifies
    every run.
    """
    if not s3_endpoint.strip():
        raise ProvuiError("s3_endpoint is required to seed a versioned demo workspace")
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
        for bucket in (data_bucket, exp_bucket, run_bucket):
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

        # 2. Register config-backed apps (primary production app + all built-in tours/tutorials).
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
            base_manifest = tour_to_app_manifest(entry, owner="mahacata")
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

        # 3. Commit real experiment.yaml manifests (baseline, canary, standalone same-type, tutorial/tour).
        experiments_created: list[str] = []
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

        return {
            "catalog": str(cfg_path),
            "evidence_db": str(db_path),
            "runs_root": str(runs_root),
            "cache_root": str(cache_root),
            "apps": apps_registered,
            "experiments": experiments_created,
            "runs": run_ids,
            "verified_count": len(run_ids),
        }
    finally:
        for k, old in prev_aws.items():
            if old is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = old
