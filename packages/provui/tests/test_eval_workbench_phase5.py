"""End-to-end tests for Phase 5B Evaluation Workbench API, worker jobs and workbench demo seed."""

from __future__ import annotations

import asyncio
import json
import time
from pathlib import Path
from typing import Any

import pytest
import yaml
from fastapi.testclient import TestClient
from moto.server import ThreadedMotoServer

from provcat import Catalog, YamlConfig
from provevi import SqliteStore
from provrun import ExecutionHandle, ExecutionStore, SqliteExecutionStore, SweepSpec, new_execution_id
from provrun.access import Grant
from provui import (
    ActionRequest,
    AllowAllBroker,
    JobSupervisor,
    PasswordFileAuthProvider,
    PermissionBroker,
    ProvuiError,
    add_user,
    create_app,
    seed_demo,
)
from provui.cli import main as provu_main
from provui.worker import _assert_sweep_confined, _execute_judge_job, _execute_mlflow_copy_job, _execute_sweep_job
from provui.worker import main as worker_main


class _DenyActionBroker(AllowAllBroker):
    """Test broker that denies one configured action or resource."""

    name = "deny_action_test"

    def __init__(self, *, deny_action: str | None = None, deny_resource: str | None = None) -> None:
        super().__init__()
        self._deny_action = deny_action
        self._deny_resource = deny_resource

    def decide_action(self, req: ActionRequest) -> Grant:
        if self._deny_action and req.action == self._deny_action:
            return Grant(
                id="g-deny",
                uri=req.resource,
                mode=req.action,
                decision="deny",
                policy=self.name,
                reason="denied",
                expires_at=None,
            )
        if self._deny_resource and req.resource == self._deny_resource:
            return Grant(
                id="g-deny-res",
                uri=req.resource,
                mode=req.action,
                decision="deny",
                policy=self.name,
                reason="denied",
                expires_at=None,
            )
        return super().decide_action(req)


def _wait_job(store: ExecutionStore, execution_id: str, timeout: float = 20.0) -> Any:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        rec = store.get(execution_id)
        if rec is not None and rec.status in {"completed", "failed", "cancelled"}:
            return rec
        time.sleep(0.05)
    raise AssertionError(f"execution {execution_id} did not reach terminal state within {timeout}s")


def _auth_client(
    tmp_path: Path,
    *,
    catalog_path: Path | None,
    cache_root: Path | None,
    evidence_db: Path | None,
    runs_root: Path | None,
    executions_db: Path | None = None,
    mlflow_uri: str | None = None,
    mlflow_level: str = "usage",
    broker: PermissionBroker | None = None,
) -> tuple[TestClient, JobSupervisor | None]:
    users_file = tmp_path / "users.yaml"
    if not users_file.exists():
        add_user(
            users_file,
            user_id="alice",
            actor="alice@acme.example",
            display_name="Alice Researcher",
            org="acme",
            roles=["researcher", "compliance"],
            groups=["eval"],
            password="test-password-123",
        )
    provider = PasswordFileAuthProvider(users_file=users_file, session_secret="phase5b-test-secret-key")
    sup: JobSupervisor | None = None
    if executions_db is not None and runs_root is not None:
        sup = JobSupervisor(
            SqliteExecutionStore(executions_db),
            work_dir=executions_db.parent / "jobs",
            max_concurrent_jobs=2,
            catalog_config=str(catalog_path) if catalog_path else None,
            catalog_cache=cache_root,
            evidence_db=evidence_db,
            runs_root=runs_root,
        )
    app = create_app(
        auth_provider=provider,
        broker=broker,
        catalog_source=YamlConfig(catalog_path, writable=False) if catalog_path else None,
        catalog_cache=cache_root,
        evidence_store=SqliteStore(evidence_db, create=False) if evidence_db else None,
        job_supervisor=sup,
        mlflow_tracking_uri=mlflow_uri,
        mlflow_level=mlflow_level,
    )
    client = TestClient(app)
    resp = client.post("/auth/login", json={"username": "alice", "password": "test-password-123"})
    assert resp.status_code == 200
    return client, sup


def test_workbench_demo_eval_api_and_worker_jobs_end_to_end(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    server = ThreadedMotoServer(ip_address="127.0.0.1", port=0)
    server.start()
    try:
        host, port = server.get_host_and_port()
        endpoint = f"http://{host}:{port}"
        monkeypatch.setenv("AWS_ACCESS_KEY_ID", "demo")
        monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "demo")
        monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")

        # 1. Invalid seed profile rejected cleanly; CLI seed-demo --profile workbench seeds multi-backend demo!
        with pytest.raises(ProvuiError, match="unsupported seed profile"):
            seed_demo(tmp_path / "bad-profile", s3_endpoint=endpoint, profile="nope")

        wb_dir = tmp_path / "wb-demo"
        rc_seed = provu_main(
            [
                "seed-demo",
                "--dir",
                str(wb_dir),
                "--s3-endpoint",
                endpoint,
                "--org",
                "acme",
                "--env",
                "dev",
                "--profile",
                "workbench",
            ]
        )
        assert rc_seed == 0

        cfg_path = wb_dir / "provcat.yaml"
        cfg_doc = yaml.safe_load(cfg_path.read_text(encoding="utf-8"))
        assert {"s3-demo", "local-rubrics", "lakefs-demo", "github-public", "hf-public"} <= set(cfg_doc["stores"])

        db_path = wb_dir / "evidence.db"
        runs_root = wb_dir / "runs"
        cache_root = wb_dir / "cache"
        executions_db = wb_dir / "executions.db"
        mlflow_uri = f"sqlite:///{wb_dir / 'mlflow.db'}"

        client, sup = _auth_client(
            tmp_path,
            catalog_path=cfg_path,
            cache_root=cache_root,
            evidence_db=db_path,
            runs_root=runs_root,
            executions_db=executions_db,
            mlflow_uri=mlflow_uri,
            mlflow_level="usage",
        )
        assert sup is not None
        try:
            # 2. Health reports phase 5 and evaluations section
            h = client.get("/api/v1/system/health")
            assert h.status_code == 200 and h.json()["phase"] == 5 and h.json()["mlflow_configured"] is True
            dash = client.get("/api/v1/dashboard/researcher")
            assert dash.status_code == 200 and "evaluations" in dash.json()["sections"]

            wb_exp = "experiment://acme/eval/dev/filing-workbench/dag-benchmark"
            # 3. Summary & Leaderboard (agent + model groupings, filters, invalid group_by)
            s_res = client.get("/api/v1/evals/summary", params={"experiment": wb_exp})
            assert s_res.status_code == 200
            s_body = s_res.json()
            assert s_body["total_runs"] == 6 and "accuracy" in s_body["agreement"] and "grounded" in s_body["agreement"]
            assert s_body["agreement"]["accuracy"]["kappa"] > 0.5
            assert s_body["agreement"]["grounded"]["kappa"] > 0.5
            assert s_body["agreement"]["grounded"]["observed_agreement"] > 0.8

            lb_agent = client.get(
                "/api/v1/evals/leaderboard",
                params={"experiment": wb_exp, "org": "acme", "domain": "eval", "env": "dev", "group_by": "agent"},
            )
            assert lb_agent.status_code == 200
            lb_body = lb_agent.json()
            assert len(lb_body["rows"]) == 3 and lb_body["rows"][0]["composite_score"] is not None
            assert len(lb_body["rows"][0]["sample_run_ids"]) >= 1
            sample_rid = lb_body["rows"][0]["sample_run_ids"][0]

            lb_model = client.get(
                "/api/v1/evals/leaderboard",
                params={"app": "project://acme/eval/dev/filing-workbench", "group_by": "model"},
            )
            assert lb_model.status_code == 200 and lb_model.json()["group_by"] == "model"
            assert client.get("/api/v1/evals/leaderboard", params={"group_by": "invalid"}).status_code == 400
            assert (
                client.get(
                    "/api/v1/evals/leaderboard",
                    params={"org": "other", "domain": "other", "env": "prod", "app": "project://other/x/y/z"},
                ).status_code
                == 200
            )

            # 4. Assessments GET (with include_runs), POST (human), DELETE (ok + 404 + 400)
            asmt_list = client.get(
                "/api/v1/evals/assessments",
                params={"experiment": wb_exp, "include_runs": "true"},
            )
            assert asmt_list.status_code == 200
            assert len(asmt_list.json()["runs"]) == 6 and len(asmt_list.json()["assessments"]) >= 30
            # Trailing-slash experiment URI works identically on GET leaderboard, assessments & pairwise!
            lb_slash = client.get("/api/v1/evals/leaderboard", params={"experiment": f"{wb_exp}/"})
            assert lb_slash.status_code == 200 and len(lb_slash.json()["rows"][0]["sample_run_ids"]) >= 1
            asmt_slash = client.get(
                "/api/v1/evals/assessments",
                params={"experiment": f"{wb_exp}/", "include_runs": "true"},
            )
            assert asmt_slash.status_code == 200 and len(asmt_slash.json()["runs"]) == 6
            pw_slash = client.get(
                "/api/v1/evals/pairwise",
                params={"experiment": f"{wb_exp}/", "include_next": "true"},
            )
            assert pw_slash.status_code == 200 and pw_slash.json()["next_pair"] is not None
            # Empty query params are treated as omitted, malformed experiment URI -> 400
            assert (
                client.get("/api/v1/evals/summary", params={"experiment": "", "org": "  ", "app": ""}).status_code
                == 200
            )
            assert client.get("/api/v1/evals/elo", params={"experiment": "experiment://bad uri"}).status_code == 400
            assert (
                client.get(
                    "/api/v1/evals/assessments", params={"run_id": sample_rid, "include_runs": "true"}
                ).status_code
                == 200
            )
            assert client.get("/api/v1/evals/assessments", params={"target_kind": "bad"}).status_code == 400
            assert client.get("/api/v1/evals/assessments", params={"source": "bad"}).status_code == 400

            created_a = client.post(
                "/api/v1/evals/assessments",
                json={
                    "target_kind": "run",
                    "target_id": sample_rid,
                    "name": "clarity",
                    "value": "0.95",
                    "rationale": "Crisp formatting",
                    "source": "human",
                    "created_by": "spoofed@evil.example",
                    "metadata": {"scale_min": 0.0, "scale_max": 1.0},
                },
            )
            assert created_a.status_code == 201
            asmt_row = created_a.json()["assessment"]
            # Assessments always bind author to authenticated principal (even when source != human)!
            assert asmt_row["created_by"] == "alice@acme.example" and asmt_row["value"] == 0.95
            created_j = client.post(
                "/api/v1/evals/assessments",
                json={
                    "target_kind": "run",
                    "target_id": sample_rid,
                    "name": "judge_note",
                    "value": 1.0,
                    "source": "judge",
                    "created_by": "spoofed@evil.example",
                },
            )
            assert created_j.status_code == 201
            assert created_j.json()["assessment"]["created_by"] == "alice@acme.example"
            client.delete(f"/api/v1/evals/assessments/{created_j.json()['assessment']['id']}")

            # Invalid target_kind & missing target run scrub local server DB path from error detail!
            assert (
                client.post(
                    "/api/v1/evals/assessments",
                    json={"target_kind": "bad", "target_id": sample_rid, "name": "x", "value": 1},
                ).status_code
                == 400
            )
            miss_a = client.post(
                "/api/v1/evals/assessments",
                json={"target_kind": "run", "target_id": "run-20261206T000000Z-deadbeef", "name": "x", "value": 1},
            )
            assert miss_a.status_code == 400 and str(tmp_path) not in miss_a.json()["detail"]
            miss_pw = client.post(
                "/api/v1/evals/pairwise",
                json={
                    "run_a": "run-20261206T000000Z-deadbeef",
                    "run_b": sample_rid,
                    "winner": "a",
                    "question_key": "q1",
                },
            )
            assert miss_pw.status_code == 400 and str(tmp_path) not in miss_pw.json()["detail"]

            assert (
                client.post(
                    "/api/v1/evals/assessments",
                    json={"target_kind": "run", "target_id": sample_rid, "name": "", "value": 1},
                ).status_code
                == 400
            )
            assert client.delete("/api/v1/evals/assessments/bad id!").status_code == 400
            assert client.delete("/api/v1/evals/assessments/asmt-missing").status_code == 404
            del_a = client.delete(f"/api/v1/evals/assessments/{asmt_row['id']}")
            assert del_a.status_code == 200 and del_a.json()["deleted"] is True

            # 5. Pairwise Arena GET (blind next_pair), POST vote, GET /elo
            pw_get = client.get("/api/v1/evals/pairwise", params={"experiment": wb_exp, "include_next": "true"})
            assert pw_get.status_code == 200
            pw_body = pw_get.json()
            assert len(pw_body["votes"]) == 4 and len(pw_body["elo"]) == 3
            next_pair = pw_body["next_pair"]
            assert next_pair is not None
            assert set(next_pair["candidate_a"].keys()) == {"label", "run_id", "output"}
            assert next_pair["candidate_a"]["label"] == "Candidate A"
            assert client.get("/api/v1/evals/pairwise", params={"group_by": "bad"}).status_code == 400
            assert (
                client.get(
                    "/api/v1/evals/pairwise",
                    params={"run_id": sample_rid, "question_key": "no-such-q"},
                ).status_code
                == 200
            )

            pw_post = client.post(
                "/api/v1/evals/pairwise",
                json={
                    "run_a": next_pair["candidate_a"]["run_id"],
                    "run_b": next_pair["candidate_b"]["run_id"],
                    "winner": "a",
                    "experiment": "   ",
                    "question_key": next_pair["question_key"],
                    "rationale": "More concise",
                },
            )
            assert pw_post.status_code == 201 and pw_post.json()["vote"]["created_by"] == "alice@acme.example"
            # Blank experiment falls back cleanly to inferred experiment_id and returns populated Elo!
            assert len(pw_post.json()["elo"]) >= 2
            assert (
                client.post(
                    "/api/v1/evals/pairwise",
                    json={"run_a": sample_rid, "run_b": sample_rid, "winner": "a"},
                ).status_code
                == 400
            )

            elo_res = client.get("/api/v1/evals/elo", params={"experiment": wb_exp, "group_by": "model"})
            assert elo_res.status_code == 200 and len(elo_res.json()["ratings"]) == 3
            assert client.get("/api/v1/evals/elo", params={"group_by": "bad"}).status_code == 400

            # 6. Out-of-process worker job: kind=sweep via POST /api/v1/evals/sweeps (YAML + JSON + error guards)
            assert client.post("/api/v1/evals/sweeps", json={}).status_code == 400
            assert client.post("/api/v1/evals/sweeps", json={"sweep_yaml": "a: 1\na: 2\n"}).status_code == 400
            assert client.post("/api/v1/evals/sweeps", json={"sweep_yaml": "- just-a-list\n"}).status_code == 400
            assert client.post("/api/v1/evals/sweeps", json={"sweep": {"run": "not-dict"}}).status_code == 400
            assert (
                client.post(
                    "/api/v1/evals/sweeps",
                    json={"sweep": {"run": {"org": "acme", "domain": "eval", "env": "dev", "store": "sqlite:///x.db"}}},
                ).status_code
                == 400
            )
            assert (
                client.post(
                    "/api/v1/evals/sweeps",
                    json={
                        "sweep": {
                            "run": {"org": "acme", "domain": "eval", "env": "dev"},
                            "setups": [],
                            "questions": [],
                        }
                    },
                ).status_code
                == 400
            )
            # Invalid sweep mode & >200 cell grid rejected synchronously with HTTP 400!
            assert (
                client.post(
                    "/api/v1/evals/sweeps",
                    json={"sweep": {}, "mode": "bogus"},
                ).status_code
                == 400
            )
            assert (
                client.post(
                    "/api/v1/evals/sweeps",
                    json={
                        "sweep": {
                            "run": {"org": "acme", "domain": "eval", "env": "dev"},
                            "setups": [
                                {"name": f"s{i}", "backend": "litellm", "model": "openai/gpt-4o-mini"}
                                for i in range(15)
                            ],
                            "questions": [{"id": f"q{j}", "prompt": "p", "mock_response": "r"} for j in range(15)],
                        }
                    },
                ).status_code
                == 400
            )
            # Unrooted file:// input rejected synchronously with HTTP 400!
            assert (
                client.post(
                    "/api/v1/evals/sweeps",
                    json={
                        "sweep": {
                            "run": {"org": "acme", "domain": "eval", "env": "dev"},
                            "setups": [{"name": "bad", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
                            "questions": [
                                {
                                    "id": "q1",
                                    "prompt": "read host",
                                    "inputs": ["file:///etc/hosts"],
                                    "mock_response": "x",
                                }
                            ],
                        }
                    },
                ).status_code
                == 400
            )

            sweep_yaml = yaml.safe_dump(
                {
                    "run": {
                        "org": "acme",
                        "domain": "eval",
                        "env": "dev",
                        "actor": "spoofed@evil.example",
                        "bundle_scheme": "run",
                    },
                    "project": "project://acme/eval/dev/filing-workbench",
                    "setups": [{"name": "api-sweep-s", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
                    "questions": [
                        {"id": "step1", "prompt": "API sweep step 1", "mock_response": "step 1 $45M"},
                        {
                            "id": "step2",
                            "prompt": "API sweep step 2",
                            "depends_on": ["step1"],
                            "mock_response": "step 2 verified $45M",
                        },
                    ],
                }
            )
            sw_resp = client.post("/api/v1/evals/sweeps", json={"sweep_yaml": sweep_yaml, "skip_existing": False})
            assert sw_resp.status_code == 202
            sw_job = _wait_job(sup.execution_store, sw_resp.json()["execution"]["execution_id"])
            assert sw_job.status == "completed" and sw_job.result is not None
            sw_result = sw_job.result
            assert sw_result["completed"] == 2 and sw_result["executed"] == 2
            sw_stream = Path(sw_job.event_log_path).read_text(encoding="utf-8")
            assert '"type": "cell"' in sw_stream and '"type": "done"' in sw_stream
            # Verify actor was forced to authenticated principal!
            ro_ev = SqliteStore(db_path, create=False)
            assert ro_ev.run(sw_result["cells"][0]["run_id"])["actor"] == "alice@acme.example"

            # 7. Out-of-process worker job: kind=judge via POST /api/v1/evals/judges (contains + regex + llm + errors)
            assert client.post("/api/v1/evals/judges", json={"metric_name": " ", "mode": "contains"}).status_code == 400
            assert client.post("/api/v1/evals/judges", json={"metric_name": "m", "mode": "bad"}).status_code == 400
            assert (
                client.post(
                    "/api/v1/evals/judges", json={"metric_name": "m", "mode": "contains", "contains": ""}
                ).status_code
                == 400
            )
            assert (
                client.post("/api/v1/evals/judges", json={"metric_name": "m", "mode": "regex", "regex": ""}).status_code
                == 400
            )
            assert (
                client.post(
                    "/api/v1/evals/judges", json={"metric_name": "m", "mode": "regex", "regex": "["}
                ).status_code
                == 400
            )
            # ReDoS, overlong regex, invalid metric_name, and disallowed LLM backend rejected with 400!
            assert (
                client.post(
                    "/api/v1/evals/judges",
                    json={"metric_name": "m", "mode": "regex", "regex": "(a+)+$"},
                ).status_code
                == 400
            )
            assert (
                client.post(
                    "/api/v1/evals/judges",
                    json={"metric_name": "m", "mode": "regex", "regex": "a" * 300},
                ).status_code
                == 400
            )
            assert (
                client.post(
                    "/api/v1/evals/judges",
                    json={"metric_name": "../bad", "mode": "contains", "contains": "x"},
                ).status_code
                == 400
            )
            assert (
                client.post(
                    "/api/v1/evals/judges",
                    json={"metric_name": "m", "mode": "llm", "model": "openai/gpt-4o-mini", "backend": "pydantic_ai"},
                ).status_code
                == 400
            )
            assert (
                client.post(
                    "/api/v1/evals/judges",
                    json={
                        "metric_name": "m",
                        "mode": "llm",
                        "model": "openai/gpt-4o-mini",
                        "backend": "pydantic-ai",
                        "mock_response": "nope",
                    },
                ).status_code
                == 400
            )
            assert (
                client.post(
                    "/api/v1/evals/judges",
                    content=b'{"metric_name":"m","mode":"contains","contains":"x","scale_max":1e400}',
                    headers={"content-type": "application/json"},
                ).status_code
                == 400
            )
            assert (
                client.post(
                    "/api/v1/evals/judges",
                    json={"metric_name": "m", "mode": "regex", "regex": "((a+))+$"},
                ).status_code
                == 400
            )
            assert (
                client.post(
                    "/api/v1/evals/judges",
                    json={"metric_name": "m", "mode": "regex", "regex": "(a|aa)+$"},
                ).status_code
                == 400
            )
            assert (
                client.post(
                    "/api/v1/evals/judges",
                    json={"metric_name": "m", "mode": "regex", "regex": ".*.*.*!"},
                ).status_code
                == 400
            )
            assert (
                client.post("/api/v1/evals/judges", json={"metric_name": "m", "mode": "llm", "model": ""}).status_code
                == 400
            )
            assert (
                client.post(
                    "/api/v1/evals/judges",
                    json={"metric_name": "m", "mode": "contains", "contains": "x"},
                ).status_code
                == 400
            )
            assert (
                client.post(
                    "/api/v1/evals/judges",
                    json={
                        "metric_name": "m",
                        "mode": "contains",
                        "contains": "x",
                        "run_ids": ["run-20261206T000000Z-deadbeef"],
                    },
                ).status_code
                == 404
            )

            jd_resp = client.post(
                "/api/v1/evals/judges",
                json={
                    "run_ids": [sw_result["cells"][0]["run_id"]],
                    "metric_name": "worker_contains",
                    "mode": "contains",
                    "contains": "$45M",
                },
            )
            assert jd_resp.status_code == 202
            jd_job = _wait_job(sup.execution_store, jd_resp.json()["execution"]["execution_id"])
            assert jd_job.status == "completed" and jd_job.result["count"] == 1
            assert '"type": "assessment"' in Path(jd_job.event_log_path).read_text(encoding="utf-8")

            jd_regex = client.post(
                "/api/v1/evals/judges",
                json={
                    "run_ids": [sw_result["cells"][0]["run_id"]],
                    "metric_name": "worker_regex",
                    "mode": "regex",
                    "regex": r"\$45M",
                },
            )
            assert jd_regex.status_code == 202
            assert _wait_job(sup.execution_store, jd_regex.json()["execution"]["execution_id"]).status == "completed"

            jd_llm = client.post(
                "/api/v1/evals/judges",
                json={
                    "run_ids": [sw_result["cells"][0]["run_id"]],
                    "metric_name": "worker_llm",
                    "mode": "llm",
                    "model": "openai/gpt-4o-mini",
                    "mock_response": '{"score": 0.9, "rationale": "matches"}',
                },
            )
            assert jd_llm.status_code == 202
            assert _wait_job(sup.execution_store, jd_llm.json()["execution"]["execution_id"]).status == "completed"

            # 8. Out-of-process worker execution: kind=mlflow_copy via POST /api/v1/evals/mlflow-batch
            assert (
                client.post(
                    "/api/v1/evals/mlflow-batch",
                    json={"run_ids": [sample_rid], "level": "invalid"},
                ).status_code
                == 400
            )
            assert (
                client.post(
                    "/api/v1/evals/mlflow-batch",
                    json={"run_ids": [sample_rid], "level": "bodies"},
                ).status_code
                == 403
            )
            # Trailing-slash experiment URI resolves runs cleanly and persists normalized experiment_uri!
            ml_resp = client.post(
                "/api/v1/evals/mlflow-batch",
                json={"experiment": f"{wb_exp}/", "level": "usage"},
            )
            assert ml_resp.status_code == 202 and ml_resp.json()["execution"]["experiment_uri"] == wb_exp
            ml_job = _wait_job(sup.execution_store, ml_resp.json()["execution"]["execution_id"], timeout=30.0)
            assert ml_job.status == "completed"
            ml_res = ml_job.result
            assert ml_res["copied"] == 8 and ml_res["failed"] == 0 and ml_res["tracking_uri"] == "sqlite:///mlflow.db"
            assert '"type": "mlflow_copy"' in Path(ml_job.event_log_path).read_text(encoding="utf-8")

            # Also record one span assessment so we can test span-owned DELETE broker enforcement below.
            from provevi.sqlite import connect as _ev_connect

            _c = _ev_connect(db_path)
            try:
                sample_span = _c.execute(
                    "SELECT span_id FROM provevi_events WHERE run_id = ? AND span_id IS NOT NULL LIMIT 1",
                    (sample_rid,),
                ).fetchone()[0]
            finally:
                _c.close()
            assert (
                client.post(
                    "/api/v1/evals/assessments",
                    json={"target_kind": "span", "target_id": "../bad span", "name": "s", "value": 1},
                ).status_code
                == 400
            )
            span_asmt = client.post(
                "/api/v1/evals/assessments",
                json={"target_kind": "span", "target_id": sample_span, "name": "span_ok", "value": True},
            )
            assert span_asmt.status_code == 201
            span_asmt_id = span_asmt.json()["assessment"]["id"]
            existing_run_asmt_id = SqliteStore(db_path, create=False).assessments(run_id=sample_rid)[0]["id"]
        finally:
            sup.shutdown()
            client.close()

        # 9. Broker deny checks + 503 checks when evidence/jobs/mlflow are unconfigured
        client_bare, _ = _auth_client(
            tmp_path,
            catalog_path=None,
            cache_root=None,
            evidence_db=None,
            runs_root=None,
        )
        try:
            assert client_bare.get("/api/v1/evals/summary").status_code == 503
            assert client_bare.post("/api/v1/evals/sweeps", json={"sweep": {}}).status_code == 503
        finally:
            client_bare.close()

        client_no_ml, sup_no_ml = _auth_client(
            tmp_path,
            catalog_path=cfg_path,
            cache_root=cache_root,
            evidence_db=db_path,
            runs_root=runs_root,
            executions_db=tmp_path / "noml_executions.db",
            mlflow_uri=None,
            broker=_DenyActionBroker(deny_resource=wb_exp),
        )
        assert sup_no_ml is not None
        try:
            assert client_no_ml.post("/api/v1/evals/mlflow-batch", json={"run_ids": [sample_rid]}).status_code == 503
            assert (
                client_no_ml.post(
                    "/api/v1/evals/judges",
                    json={"experiment": wb_exp, "metric_name": "m", "mode": "contains", "contains": "45M"},
                ).status_code
                == 403
            )
            assert (
                client_no_ml.post(
                    "/api/v1/evals/sweeps",
                    json={
                        "sweep": {
                            "run": {
                                "org": "acme",
                                "domain": "eval",
                                "env": "dev",
                                "allow": ["data://acme/demo/dev/reports/revenue-q4.txt"],
                            },
                            "experiment": wb_exp,
                            "setups": [{"name": "x", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
                            "questions": [
                                {
                                    "id": "q1",
                                    "prompt": "p",
                                    "inputs": ["data://acme/demo/dev/reports/revenue-q4.txt"],
                                    "mock_response": "r",
                                }
                            ],
                        }
                    },
                ).status_code
                == 403
            )
            # Unnormalized experiment URI (bare ID or ?at= selector) and omitted experiment on pairwise hit broker!
            assert (
                client_no_ml.post(
                    "/api/v1/evals/judges",
                    json={
                        "experiment": "acme/eval/dev/filing-workbench/dag-benchmark",
                        "run_ids": [sample_rid],
                        "metric_name": "m",
                        "mode": "contains",
                        "contains": "45M",
                    },
                ).status_code
                == 403
            )
            all_wb_rids = SqliteStore(db_path, create=False).runs_of_experiment(wb_exp)
            assert (
                client_no_ml.post(
                    "/api/v1/evals/pairwise",
                    json={
                        "run_a": all_wb_rids[0],
                        "run_b": all_wb_rids[1],
                        "winner": "a",
                        "question_key": "q-unnorm",
                    },
                ).status_code
                == 403
            )
            assert (
                client_no_ml.post(
                    "/api/v1/evals/pairwise",
                    json={
                        "run_a": all_wb_rids[0],
                        "run_b": all_wb_rids[1],
                        "winner": "a",
                        "experiment": f"{wb_exp}?at=stage:prod",
                        "question_key": "q-sel",
                    },
                ).status_code
                == 403
            )
            assert (
                client_no_ml.post(
                    "/api/v1/evals/pairwise",
                    json={
                        "run_a": all_wb_rids[0],
                        "run_b": all_wb_rids[1],
                        "winner": "a",
                        "experiment": "   ",
                        "question_key": "q-blank",
                    },
                ).status_code
                == 403
            )
            assert (
                client_no_ml.post(
                    "/api/v1/evals/pairwise",
                    json={
                        "run_a": all_wb_rids[0],
                        "run_b": all_wb_rids[1],
                        "winner": "a",
                        "experiment": "?at=commit:abc",
                        "question_key": "q-empty-sel",
                    },
                ).status_code
                == 400
            )
            # Scoped GET routes enforce broker deny on wb_exp; unscoped GET routes filter denied rows out!
            assert client_no_ml.get("/api/v1/evals/summary", params={"experiment": wb_exp}).status_code == 403
            assert client_no_ml.get("/api/v1/evals/leaderboard", params={"experiment": wb_exp}).status_code == 403
            assert (
                client_no_ml.get(
                    "/api/v1/evals/assessments",
                    params={"experiment": wb_exp, "include_runs": "true"},
                ).status_code
                == 403
            )
            assert (
                client_no_ml.get(
                    "/api/v1/evals/pairwise",
                    params={"experiment": wb_exp, "include_next": "true"},
                ).status_code
                == 403
            )
            assert client_no_ml.get("/api/v1/evals/elo", params={"experiment": wb_exp}).status_code == 403
            unscoped_lb = client_no_ml.get("/api/v1/evals/leaderboard")
            assert unscoped_lb.status_code == 200
            lb_u = unscoped_lb.json()
            assert all(r["experiment_id"] != "acme/eval/dev/filing-workbench/dag-benchmark" for r in lb_u["rows"])
            # Denied wb_exp (9 runs) is excluded from unscoped summary, totals, agreement, and Elo!
            assert lb_u["agreement"] == {}
            unscoped_sum = client_no_ml.get("/api/v1/evals/summary")
            assert unscoped_sum.status_code == 200 and unscoped_sum.json()["agreement"] == {}
            assert all(
                g["experiment_id"] != "acme/eval/dev/filing-workbench/dag-benchmark"
                for g in unscoped_sum.json()["by_group"]
            )
            unscoped_elo = client_no_ml.get("/api/v1/evals/elo")
            assert unscoped_elo.status_code == 200 and unscoped_elo.json()["ratings"] == []
            unscoped_asmt = client_no_ml.get("/api/v1/evals/assessments", params={"include_runs": "true"})
            assert unscoped_asmt.status_code == 200 and unscoped_asmt.json()["agreement"] == {}
            assert all(r["run_id"] != sample_rid for r in unscoped_asmt.json()["runs"])
            # target_kind=run&target_id=<denied> without run_id returns 403!
            assert (
                client_no_ml.get(
                    "/api/v1/evals/assessments",
                    params={"target_kind": "run", "target_id": sample_rid},
                ).status_code
                == 403
            )
            unscoped_pw = client_no_ml.get("/api/v1/evals/pairwise", params={"include_next": "true"})
            assert (
                unscoped_pw.status_code == 200 and unscoped_pw.json()["votes"] == [] and unscoped_pw.json()["elo"] == []
            )
            # POST & DELETE assessments for run and span targets enforce owning run & experiment broker denials!
            assert (
                client_no_ml.post(
                    "/api/v1/evals/assessments",
                    json={"target_kind": "run", "target_id": sample_rid, "name": "denied_m", "value": 1.0},
                ).status_code
                == 403
            )
            assert (
                client_no_ml.post(
                    "/api/v1/evals/assessments",
                    json={"target_kind": "span", "target_id": sample_span, "name": "denied_s", "value": True},
                ).status_code
                == 403
            )
            assert client_no_ml.delete(f"/api/v1/evals/assessments/{existing_run_asmt_id}").status_code == 403
            assert client_no_ml.delete(f"/api/v1/evals/assessments/{span_asmt_id}").status_code == 403
            # Omitting experiment on POST /judges still enforces broker deny on target run's experiment_id!
            assert (
                client_no_ml.post(
                    "/api/v1/evals/judges",
                    json={
                        "run_ids": [sample_rid],
                        "metric_name": "m",
                        "mode": "contains",
                        "contains": "45M",
                    },
                ).status_code
                == 403
            )
        finally:
            sup_no_ml.shutdown()
            client_no_ml.close()

        # Bare run_id broker denial (Phase 3/4 resource convention) is also enforced across eval_api + filtered Elo!
        client_bare_deny, sup_bare_deny = _auth_client(
            tmp_path,
            catalog_path=cfg_path,
            cache_root=cache_root,
            evidence_db=db_path,
            runs_root=runs_root,
            executions_db=tmp_path / "baredeny_executions.db",
            mlflow_uri=mlflow_uri,
            mlflow_level="bodies",
            broker=_DenyActionBroker(deny_resource=sample_rid),
        )
        assert sup_bare_deny is not None
        try:
            assert client_bare_deny.get("/api/v1/evals/assessments", params={"run_id": sample_rid}).status_code == 403
            from provevi.evals import compute_elo as _compute_elo

            ro_votes = SqliteStore(db_path, create=False).pairwise_votes(experiment=wb_exp)
            expected_run_elo = _compute_elo(
                [
                    {"player_a": v["run_a"], "player_b": v["run_b"], "winner": v["winner"]}
                    for v in ro_votes
                    if sample_rid not in (v["run_a"], v["run_b"])
                ]
            )
            for gb in ("agent", "model", "run"):
                el_bd = client_bare_deny.get("/api/v1/evals/elo", params={"experiment": wb_exp, "group_by": gb})
                assert el_bd.status_code == 200
                if gb == "run":
                    assert all(r["player"] != sample_rid for r in el_bd.json()["ratings"])
                    assert el_bd.json()["ratings"] == expected_run_elo
            sum_bd = client_bare_deny.get("/api/v1/evals/summary", params={"experiment": wb_exp})
            assert sum_bd.status_code == 200 and sum_bd.json()["total_runs"] == 7
            assert (
                client_bare_deny.get(
                    "/api/v1/evals/summary",
                    params={"org": "other", "domain": "other", "env": "prod", "actor": "nobody"},
                ).status_code
                == 200
            )
            for filt in ({"org": "other"}, {"domain": "other"}, {"env": "prod"}, {"actor": "nobody"}):
                assert client_bare_deny.get("/api/v1/evals/summary", params=filt).status_code == 200
                assert client_bare_deny.get("/api/v1/evals/leaderboard", params=filt).status_code == 200
            # Pinned ?at= query must NOT fall back to unpinned store.summary and leak runs from other versions!
            sum_pin = client_bare_deny.get(
                "/api/v1/evals/summary", params={"experiment": f"{wb_exp}?at=commit:missing"}
            )
            assert sum_pin.status_code == 200 and sum_pin.json()["total_runs"] == 0
            # Sweep with unregistered app (gracefully ignores read_app miss) + explicit allow/inputs broker check
            sw_allow = client_bare_deny.post(
                "/api/v1/evals/sweeps",
                json={
                    "sweep": {
                        "run": {
                            "org": "acme",
                            "domain": "eval",
                            "env": "dev",
                            "allow": ["data://acme/demo/dev/reports/revenue-q4.txt"],
                        },
                        "project": "project://acme/eval/dev/unregistered-project",
                        "setups": [{"name": "ok-s", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
                        "questions": [
                            {
                                "id": "q1",
                                "prompt": "p",
                                "inputs": ["data://acme/demo/dev/reports/revenue-q4.txt"],
                                "mock_response": "r",
                            }
                        ],
                    }
                },
            )
            assert sw_allow.status_code == 202
            _wait_job(sup_bare_deny.execution_store, sw_allow.json()["execution"]["execution_id"])
            assert (
                client_bare_deny.post(
                    "/api/v1/evals/judges",
                    json={"run_ids": [sample_rid], "metric_name": "m", "mode": "contains", "contains": "45M"},
                ).status_code
                == 403
            )
            assert (
                client_bare_deny.post(
                    "/api/v1/evals/mlflow-batch",
                    json={"run_ids": [sample_rid], "level": "usage"},
                ).status_code
                == 403
            )
        finally:
            sup_bare_deny.shutdown()
            client_bare_deny.close()

        # Project URI normalization prevents ?at= / ?foo=bar / trailing-slash broker bypass!
        wb_app = "project://acme/eval/dev/filing-workbench"
        client_app_deny, sup_app_deny = _auth_client(
            tmp_path,
            catalog_path=cfg_path,
            cache_root=cache_root,
            evidence_db=db_path,
            runs_root=runs_root,
            executions_db=tmp_path / "appdeny_executions.db",
            broker=_DenyActionBroker(deny_resource=wb_app),
        )
        assert sup_app_deny is not None
        try:
            assert (
                client_app_deny.get("/api/v1/evals/summary", params={"app": f"{wb_app}?at=stage:prod"}).status_code
                == 403
            )
            assert client_app_deny.get("/api/v1/evals/leaderboard", params={"app": f"{wb_app}//"}).status_code == 403
            assert client_app_deny.get("/api/v1/evals/summary", params={"app": "app://bad uri"}).status_code == 400
            assert client_app_deny.get("/api/v1/evals/summary", params={"app": "app:///"}).status_code == 400
        finally:
            sup_app_deny.shutdown()
            client_app_deny.close()

        # Omitting experiment on POST /mlflow-batch still enforces broker deny on target run's experiment_id!
        client_deny_exp_ml, sup_deny_exp_ml = _auth_client(
            tmp_path,
            catalog_path=cfg_path,
            cache_root=cache_root,
            evidence_db=db_path,
            runs_root=runs_root,
            executions_db=tmp_path / "denyexp_ml_executions.db",
            mlflow_uri=mlflow_uri,
            mlflow_level="bodies",
            broker=_DenyActionBroker(deny_resource=wb_exp),
        )
        assert sup_deny_exp_ml is not None
        try:
            assert (
                client_deny_exp_ml.post(
                    "/api/v1/evals/mlflow-batch",
                    json={"run_ids": [sample_rid], "level": "bodies"},
                ).status_code
                == 403
            )
        finally:
            sup_deny_exp_ml.shutdown()
            client_deny_exp_ml.close()

        # 10. evidence.bodies permission gate on assessments/pairwise/judges/mlflow-batch + run.create for LLM judge!
        client_nobodies, sup_nobodies = _auth_client(
            tmp_path,
            catalog_path=cfg_path,
            cache_root=cache_root,
            evidence_db=db_path,
            runs_root=runs_root,
            executions_db=tmp_path / "nobodies_executions.db",
            mlflow_uri=mlflow_uri,
            mlflow_level="bodies",
            broker=_DenyActionBroker(deny_action="evidence.bodies"),
        )
        assert sup_nobodies is not None
        try:
            a_nb = client_nobodies.get(
                "/api/v1/evals/assessments",
                params={"experiment": wb_exp, "include_runs": "true"},
            )
            assert a_nb.status_code == 200
            assert all(r["prompt"] is None and r["output"] is None for r in a_nb.json()["runs"])
            pw_nb = client_nobodies.get("/api/v1/evals/pairwise", params={"experiment": wb_exp, "include_next": "true"})
            assert pw_nb.status_code == 200 and pw_nb.json()["next_pair"] is None
            # Requesting bodies export or judging runs is blocked with 403 when evidence.bodies is denied!
            ml_nb = client_nobodies.post(
                "/api/v1/evals/mlflow-batch",
                json={"run_ids": [sample_rid], "level": "bodies"},
            )
            assert ml_nb.status_code == 403
            assert (
                client_nobodies.post(
                    "/api/v1/evals/mlflow-batch",
                    json={"experiment": wb_exp, "level": "bodies"},
                ).status_code
                == 403
            )
            jd_nb = client_nobodies.post(
                "/api/v1/evals/judges",
                json={"run_ids": [sample_rid], "metric_name": "m", "mode": "contains", "contains": "45M"},
            )
            assert jd_nb.status_code == 403
            assert (
                client_nobodies.post(
                    "/api/v1/evals/judges",
                    json={"experiment": wb_exp, "metric_name": "m", "mode": "contains", "contains": "45M"},
                ).status_code
                == 403
            )
        finally:
            sup_nobodies.shutdown()
            client_nobodies.close()

        client_norun, sup_norun = _auth_client(
            tmp_path,
            catalog_path=cfg_path,
            cache_root=cache_root,
            evidence_db=db_path,
            runs_root=runs_root,
            executions_db=tmp_path / "norun_executions.db",
            broker=_DenyActionBroker(deny_action="run.create"),
        )
        assert sup_norun is not None
        try:
            assert (
                client_norun.post(
                    "/api/v1/evals/judges",
                    json={
                        "experiment": wb_exp,
                        "metric_name": "m",
                        "mode": "llm",
                        "model": "openai/gpt-4o-mini",
                        "mock_response": '{"score": 0.9}',
                    },
                ).status_code
                == 403
            )
            assert (
                client_norun.post(
                    "/api/v1/evals/judges",
                    json={
                        "run_ids": [sample_rid],
                        "metric_name": "llm_m",
                        "mode": "llm",
                        "model": "openai/gpt-4o-mini",
                        "backend": "pydantic-ai",
                    },
                ).status_code
                == 403
            )
        finally:
            sup_norun.shutdown()
            client_norun.close()

        # 11. Verify frontend EvalWorkbenchView uses /events SSE path and confusion_matrix field!
        view_src = Path("packages/provui/frontend/src/components/EvalWorkbenchView.tsx").read_text(encoding="utf-8")
        assert "/events" in view_src and "/stream" not in view_src and "confusion_matrix" in view_src
    finally:
        server.stop()


def test_worker_and_supervisor_edge_branches(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Cover JobSupervisor validation guards and worker error/cancellation branches directly."""
    executions_db = tmp_path / "edge_executions.db"
    ev_db = tmp_path / "edge_ev.db"
    runs_root = tmp_path / "runs"
    SqliteStore(ev_db)

    sup_no_ev = JobSupervisor(
        SqliteExecutionStore(executions_db), work_dir=tmp_path / "w1", runs_root=runs_root, evidence_db=None
    )
    with pytest.raises(ProvuiError, match="evidence_db"):
        sup_no_ev.enqueue_sweep(actor="a@example.com", sweep_dict={}, dispatch_now=False)
    with pytest.raises(ProvuiError, match="evidence_db"):
        sup_no_ev.enqueue_judge(actor="a@example.com", run_ids=["r1"], metric_name="m", dispatch_now=False)
    with pytest.raises(ProvuiError, match="evidence_db"):
        sup_no_ev.enqueue_mlflow_copy(
            actor="a@example.com", run_ids=["r1"], tracking_uri="sqlite:///x.db", dispatch_now=False
        )

    sup = JobSupervisor(
        SqliteExecutionStore(executions_db), work_dir=tmp_path / "w2", runs_root=runs_root, evidence_db=ev_db
    )
    with pytest.raises(ProvuiError, match="at least one run_id"):
        sup.enqueue_judge(actor="a@example.com", run_ids=[], metric_name="m", dispatch_now=False)
    with pytest.raises(ProvuiError, match="at least one run_id"):
        sup.enqueue_mlflow_copy(actor="a@example.com", run_ids=[], tracking_uri="sqlite:///x.db", dispatch_now=False)

    # _assert_sweep_confined catches unrooted bundle_scheme & experiment
    cat = Catalog(
        {
            "stores": {"raw": {"driver": "file"}},
            "schemes": {"bad": {"parts": ["org", "domain", "env"], "rest": "path", "target": "raw://{path}"}},
        }
    )
    spec_bad = SweepSpec.from_dict(
        {
            "run": {"org": "acme", "domain": "eval", "env": "dev", "actor": "a@example.com", "bundle_scheme": "bad"},
            "setups": [{"name": "s", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
            "questions": [{"id": "q1", "prompt": "p", "mock_response": "r"}],
        }
    )
    with pytest.raises(ProvuiError, match="unrooted"):
        _assert_sweep_confined(cat, spec_bad)

    # Direct worker error branches via CLI entry point (store override, unrooted input, bad regex, missing model).
    _kind_map = {"sweep": "dag_sweep", "judge": "judge_pass", "mlflow_copy": "mlflow_copy"}

    def _make_job(kind: str, payload: dict[str, Any]) -> tuple[str, Path, Path]:
        eid = new_execution_id()
        jdir = sup._exec_dir(eid)
        sp = jdir / "spec.json"
        sp.write_text(json.dumps(payload), encoding="utf-8")
        st = jdir / "stream.jsonl"
        sup.execution_store.upsert(
            ExecutionHandle(
                execution_id=eid,
                kind=_kind_map.get(kind, kind),
                orchestrator_name=sup.orchestrator.name,
                topology="subprocess",
                status="running",
                requested_by="a@example.com",
                event_log_path=str(st),
                metadata={"source": "provui"},
            )
        )
        return eid, sp, st

    jid1, sp1, st1 = _make_job(
        "sweep",
        {
            "sweep": {
                "run": {
                    "org": "acme",
                    "domain": "eval",
                    "env": "dev",
                    "actor": "a@example.com",
                    "store": "sqlite:///x.db",
                },
                "setups": [{"name": "s", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
                "questions": [{"id": "q1", "prompt": "p", "mock_response": "r"}],
            }
        },
    )
    assert (
        worker_main(
            [
                "sweep",
                "--executions-db",
                str(executions_db),
                "--execution-id",
                jid1,
                "--spec-file",
                str(sp1),
                "--stream-file",
                str(st1),
                "--runs-root",
                str(runs_root),
                "--evidence-db",
                str(ev_db),
            ]
        )
        == 1
    )
    assert sup.execution_store.get(jid1).status == "failed"

    jid2, sp2, st2 = _make_job(
        "sweep",
        {
            "sweep": {
                "run": {"org": "acme", "domain": "eval", "env": "dev", "actor": "a@example.com"},
                "setups": [{"name": "s", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
                "questions": [{"id": "q1", "prompt": "p", "inputs": ["file:///etc/hosts"], "mock_response": "r"}],
            }
        },
    )
    assert (
        worker_main(
            [
                "sweep",
                "--executions-db",
                str(executions_db),
                "--execution-id",
                jid2,
                "--spec-file",
                str(sp2),
                "--stream-file",
                str(st2),
                "--runs-root",
                str(runs_root),
                "--evidence-db",
                str(ev_db),
            ]
        )
        == 1
    )

    # Judge invalid metric_name, unsupported mode, bad/ReDoS regex, missing LLM model, bad backend, missing run ID.
    for payload in [
        {"run_ids": ["r1"], "metric_name": "../bad", "mode": "contains", "contains": "x"},
        {"run_ids": ["r1"], "metric_name": "m", "mode": "bad"},
        {"run_ids": ["r1"], "metric_name": "m", "mode": "regex", "regex": "["},
        {"run_ids": ["r1"], "metric_name": "m", "mode": "regex", "regex": "(a+)+$"},
        {"run_ids": ["r1"], "metric_name": "m", "mode": "llm", "model": ""},
        {"run_ids": ["r1"], "metric_name": "m", "mode": "llm", "model": "openai/gpt-4o-mini", "backend": "exec"},
        {"run_ids": ["run-missing"], "metric_name": "m", "mode": "contains", "contains": "x"},
    ]:
        jid, sp, st = _make_job("judge", payload)
        assert (
            worker_main(
                [
                    "judge",
                    "--executions-db",
                    str(executions_db),
                    "--execution-id",
                    jid,
                    "--spec-file",
                    str(sp),
                    "--stream-file",
                    str(st),
                    "--runs-root",
                    str(runs_root),
                    "--evidence-db",
                    str(ev_db),
                ]
            )
            == 1
        )
        assert str(tmp_path) not in (sup.execution_store.get(jid).error or "")

    # MLflow copy missing run fails cleanly without leaking tracking_uri
    jid_ml, sp_ml, st_ml = _make_job(
        "mlflow_copy",
        {
            "run_ids": ["run-20261206T000000Z-missing1"],
            "tracking_uri": f"sqlite:///{tmp_path / 'secret_ml.db'}",
            "level": "usage",
        },
    )
    assert (
        worker_main(
            [
                "mlflow_copy",
                "--executions-db",
                str(executions_db),
                "--execution-id",
                jid_ml,
                "--spec-file",
                str(sp_ml),
                "--stream-file",
                str(st_ml),
                "--runs-root",
                str(runs_root),
                "--evidence-db",
                str(ev_db),
            ]
        )
        == 1
    )
    ml_rec = sup.execution_store.get(jid_ml)
    assert ml_rec.status == "failed" and str(tmp_path) not in json.dumps(ml_rec.result or {})

    # Sweep coroutine exception + CancelledError paths
    jid_exc, sp_exc, st_exc = _make_job(
        "sweep",
        {
            "sweep": {
                "run": {"org": "acme", "domain": "eval", "env": "dev", "actor": "a@example.com"},
                "project": "project://acme/eval/dev/missing",
                "setups": [{"name": "s", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
                "questions": [{"id": "q1", "prompt": "p", "mock_response": "r"}],
            }
        },
    )
    assert (
        worker_main(
            [
                "sweep",
                "--executions-db",
                str(executions_db),
                "--execution-id",
                jid_exc,
                "--spec-file",
                str(sp_exc),
                "--stream-file",
                str(st_exc),
                "--runs-root",
                str(runs_root),
                "--evidence-db",
                str(ev_db),
            ]
        )
        == 1
    )

    # Cancel paths for sweep, judge, and mlflow_copy
    import argparse

    async def _cancel_coro(*_a: Any, **_kw: Any) -> Any:
        raise asyncio.CancelledError()

    with monkeypatch.context() as mp:
        mp.setattr("provui.worker.run_sweep", _cancel_coro)
        jid_c1, sp_c1, st_c1 = _make_job(
            "sweep",
            {
                "sweep": {
                    "run": {"org": "acme", "domain": "eval", "env": "dev", "actor": "a@example.com"},
                    "setups": [{"name": "s", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
                    "questions": [{"id": "q1", "prompt": "p", "mock_response": "r"}],
                }
            },
        )
        ns1 = argparse.Namespace(
            executions_db=str(executions_db),
            execution_id=jid_c1,
            spec_file=str(sp_c1),
            stream_file=str(st_c1),
            runs_root=str(runs_root),
            evidence_db=str(ev_db),
            catalog_config=None,
            catalog_cache=None,
        )
        assert asyncio.run(_execute_sweep_job(ns1)) == 143

    with monkeypatch.context() as mp:
        mp.setattr("provui.worker.run_judge_pass", _cancel_coro)
        jid_c2, sp_c2, st_c2 = _make_job(
            "judge",
            {"run_ids": ["r1"], "metric_name": "m", "mode": "contains", "contains": "x"},
        )
        ns2 = argparse.Namespace(
            executions_db=str(executions_db),
            execution_id=jid_c2,
            spec_file=str(sp_c2),
            stream_file=str(st_c2),
            runs_root=str(runs_root),
            evidence_db=str(ev_db),
            catalog_config=None,
            catalog_cache=None,
        )
        assert asyncio.run(_execute_judge_job(ns2)) == 143

    # AST regex validator covers every disallowed construct (including atomic groups & chained repeats).
    from provui.evidence_api import _redact_mlflow_tracking_uri
    from provui.worker import _validate_safe_regex

    assert _validate_safe_regex(r"\$45M|45 million").search("Q4 $45M") is not None
    assert _validate_safe_regex(r"revenue.*45").search("revenue was 45") is not None
    assert _validate_safe_regex(r"a{1,4}b{1,4}").search("aabb") is not None
    for bad_pat in (
        "",
        "a" * 260,
        "[",
        r"(a)\1",
        "(?=a)b",
        "((a+))+$",
        "(a|aa)+$",
        ".*.*.*!",
        "a{1,100}",
        "a?b?c?",
        "(?>((a+))+$)",
        "a{1,64}a{1,64}",
        ".*a{1,10}",
    ):
        with pytest.raises(ProvuiError):
            _validate_safe_regex(bad_pat)

    # _redact_mlflow_tracking_uri strips embedded DB credentials and local SQLite paths!
    redacted_pg = _redact_mlflow_tracking_uri("postgresql+psycopg://mluser:SuperSecret123@db.example.com:5432/mlflow")
    assert "SuperSecret123" not in redacted_pg and "mluser" not in redacted_pg
    assert redacted_pg == "postgresql://db.example.com:5432/mlflow"
    assert "SecretPass" not in _redact_mlflow_tracking_uri("http://user:SecretPass@ml.example.com:5000/api")
    assert _redact_mlflow_tracking_uri("sqlite:///relative/mlflow.db") == "sqlite:///mlflow.db"

    # Sweep cell failure error scrubbing in both stream.jsonl and result!
    jid_cell_fail, sp_cf, st_cf = _make_job(
        "sweep",
        {
            "sweep": {
                "run": {"org": "acme", "domain": "eval", "env": "dev", "actor": "a@example.com"},
                "setups": [{"name": "cf", "backend": "litellm", "model": "openai/gpt-4o-mini", "tools": ["grep_file"]}],
                "questions": [{"id": "q1", "prompt": "fail cell"}],
            }
        },
    )
    assert (
        worker_main(
            [
                "sweep",
                "--executions-db",
                str(executions_db),
                "--execution-id",
                jid_cell_fail,
                "--spec-file",
                str(sp_cf),
                "--stream-file",
                str(st_cf),
                "--runs-root",
                str(runs_root),
                "--evidence-db",
                str(ev_db),
            ]
        )
        == 1
    )
    assert str(tmp_path) not in st_cf.read_text(encoding="utf-8")
    assert str(tmp_path) not in json.dumps(sup.execution_store.get(jid_cell_fail).result or {})

    # Trigger _handle_term inside _execute_mlflow_copy_job
    jid_c3, sp_c3, st_c3 = _make_job(
        "mlflow_copy",
        {"run_ids": ["r1", "r2"], "tracking_uri": f"sqlite:///{tmp_path / 'c_ml.db'}", "level": "usage"},
    )
    ns3 = argparse.Namespace(
        executions_db=str(executions_db),
        execution_id=jid_c3,
        spec_file=str(sp_c3),
        stream_file=str(st_c3),
        runs_root=str(runs_root),
        evidence_db=str(ev_db),
    )

    def _sig_install(_sig: int, handler: Any) -> None:
        handler(_sig, None)

    with monkeypatch.context() as mp:
        mp.setattr("provui.worker.signal.signal", _sig_install)
        assert _execute_mlflow_copy_job(ns3) == 143

    # In-process worker happy paths (contains/regex/llm judge + mlflow_copy + run_folder fallback) and eval_api helpers!
    import provevi as _provevi
    from fastapi import HTTPException
    from provevi.events import EvidenceEvent
    from provui.eval_api import (
        _filtered_summary,
        _normalize_exp_uri,
        _owning_run_ids_for_target,
        _read_run_output_and_prompt,
        _run_model_name,
        _select_next_pair,
    )

    ev_w = SqliteStore(ev_db, create=True)

    def _write_sealed_run(
        rid: str,
        folder: Path,
        *,
        status: str = "completed",
        with_model: bool = True,
        with_output: bool = True,
    ) -> None:
        ev_dir = folder / "evidence"
        ev_dir.mkdir(parents=True, exist_ok=True)
        if with_output:
            (folder / "output").mkdir(parents=True, exist_ok=True)
            (folder / "output" / "response.txt").write_text("Q4 revenue $45M verified.", encoding="utf-8")
        writer = ev_w.open_run(rid, ev_dir)
        prev = None
        seq = 0
        for ev_type, ts, data in [
            (
                "run_created",
                "2026-12-06T12:00:00.000000Z",
                {
                    "org": "acme",
                    "domain": "eval",
                    "env": "dev",
                    "agent": f"acme/eval/dev/{rid[-4:]}",
                    "spec": {"prompt": "Extract Q4 revenue"} if with_model else {},
                },
            ),
            *(
                [
                    (
                        "model_called",
                        "2026-12-06T12:00:00.500000Z",
                        {
                            "model": "openai/gpt-4o-mini",
                            "input_tokens": 100,
                            "output_tokens": 50,
                            "cached_tokens": 20,
                            "reasoning_tokens": 10,
                            "cost_usd": 0.001,
                            "saved_cache_cost_usd": 0.0002,
                        },
                    )
                ]
                if with_model
                else []
            ),
            (f"run_{status}", "2026-12-06T12:00:01.000000Z", {}),
        ]:
            ev = EvidenceEvent(
                run_id=rid,
                seq=seq,
                time=ts,
                type=ev_type,
                component="provrun",
                actor="alice@acme.example",
                refs=(),
                data=data,
                prev=prev,
            )
            line = ev.line()
            writer.append(line)
            prev = _provevi.sha256_bytes(line.encode())
            seq += 1
        writer.seal({"run_id": rid, "events": seq, "last": prev, "mode": "lenient", "complete": True, "payloads": []})

    ok_rid = "run-20261206T120000Z-aabbccdd"
    _write_sealed_run(ok_rid, runs_root / ok_rid, status="completed", with_model=True, with_output=True)
    fail_rid = "run-20261206T120001Z-bbccddee"
    _write_sealed_run(fail_rid, runs_root / fail_rid, status="failed", with_model=False, with_output=False)
    noout_rid = "run-20261206T120002Z-ccddeeff"
    _write_sealed_run(
        noout_rid, tmp_path / "alt_runs" / noout_rid, status="completed", with_model=False, with_output=False
    )

    # String assessment labels on ok_rid to exercise _agreement_label string branch in _filtered_summary
    ev_w.record_assessment(
        target_kind="run",
        target_id=ok_rid,
        name="verdict",
        value="pass",
        source="human",
        created_by="alice@acme.example",
    )
    ev_w.record_assessment(
        target_kind="run",
        target_id=ok_rid,
        name="verdict",
        value="pass",
        source="judge",
        created_by="openai/gpt-4o",
    )

    # Direct eval_api helper coverage
    with pytest.raises(HTTPException):
        _normalize_exp_uri("experiment://bad uri")
    assert _owning_run_ids_for_target(ev_w, "run", ok_rid) == [ok_rid]
    assert _run_model_name(ev_w, ok_rid) == "openai/gpt-4o-mini"
    assert _run_model_name(ev_w, fail_rid) == "unknown"
    out_fb, _ = _read_run_output_and_prompt(ev_w, None, ok_rid)
    assert out_fb is not None and "$45M" in out_fb
    assert _read_run_output_and_prompt(ev_w, None, "run-20261206T120009Z-00000000") == (None, None)
    assert _read_run_output_and_prompt(ev_w, runs_root, noout_rid)[0] is None

    # Exercise _filtered_summary with denied noout_rid (cached/reasoning tokens, saved_cost, failed run, string label).
    from types import SimpleNamespace

    from provui.identity import Principal

    fake_p = Principal(
        id="alice",
        actor="alice@acme.example",
        display_name="Alice",
        org="acme",
        roles=("researcher",),
        groups=(),
        auth_source="password_file",
    )
    fake_req = SimpleNamespace(
        app=SimpleNamespace(state=SimpleNamespace(broker=_DenyActionBroker(deny_resource=noout_rid)))
    )
    fsum = _filtered_summary(fake_req, fake_p, ev_w)
    assert (
        fsum["total_runs"] == 3 and fsum["tokens"]["cached_tokens"] == 20 and fsum["tokens"]["reasoning_tokens"] == 10
    )
    assert fsum["cost"]["saved_cache_cost_usd"] == pytest.approx(0.0002)
    assert "verdict" in fsum["agreement"]
    # _select_next_pair skips failed fail_rid and missing-output noout_rid (with allow-all broker)
    allow_req = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(broker=_DenyActionBroker())))
    assert (
        _select_next_pair(
            allow_req,
            fake_p,
            ev_w,
            runs_root,
            experiment_lookup=None,
            experiment_canonical=None,
            question_key=None,
            existing_votes=[],
        )
        is None
    )

    # In-process _execute_judge_job: contains, regex, and llm (covers worker.py + sweep.py:866 on_assessment!)
    for mode_kw in (
        {"mode": "contains", "contains": "$45M", "metric_name": "inproc_contains"},
        {"mode": "regex", "regex": r"\$45M", "metric_name": "inproc_regex"},
        {
            "mode": "llm",
            "model": "openai/gpt-4o-mini",
            "backend": "litellm",
            "mock_response": '{"score": 0.9, "rationale": "ok"}',
            "metric_name": "inproc_llm",
        },
    ):
        jid_j, sp_j, st_j = _make_job("judge", {"run_ids": [ok_rid], "actor": "alice@acme.example", **mode_kw})
        ns_j = argparse.Namespace(
            executions_db=str(executions_db),
            execution_id=jid_j,
            spec_file=str(sp_j),
            stream_file=str(st_j),
            runs_root=str(runs_root),
            evidence_db=str(ev_db),
            catalog_config=None,
            catalog_cache=None,
        )
        assert asyncio.run(_execute_judge_job(ns_j)) == 0
        assert '"type": "assessment"' in st_j.read_text(encoding="utf-8")

    # In-process _execute_mlflow_copy_job happy path for both runs_root/ok_rid and store.run_folder(noout_rid) fallback!
    jid_ml, sp_ml, st_ml = _make_job(
        "mlflow_copy",
        {
            "run_ids": [ok_rid, noout_rid],
            "tracking_uri": f"sqlite:///{tmp_path / 'ok_ml.db'}",
            "level": "usage",
        },
    )
    ns_ml = argparse.Namespace(
        executions_db=str(executions_db),
        execution_id=jid_ml,
        spec_file=str(sp_ml),
        stream_file=str(st_ml),
        runs_root=str(runs_root),
        evidence_db=str(ev_db),
    )
    assert _execute_mlflow_copy_job(ns_ml) == 0
    assert '"ok": true' in st_ml.read_text(encoding="utf-8")
