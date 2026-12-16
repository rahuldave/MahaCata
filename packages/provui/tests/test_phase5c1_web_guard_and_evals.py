"""Tests for Phase 5C-1 Web URL PermissionBroker guard, catalog-first bundles and new eval APIs."""

from __future__ import annotations

import shutil
from pathlib import Path

import httpx
import pytest
import yaml
from moto.server import ThreadedMotoServer

from provcat import Catalog, YamlConfig
from provevi import SqliteStore
from provrun import (
    AgentSpec,
    CodeJudge,
    DagRunExecutor,
    ExecutionHandle,
    SqliteExecutionStore,
    RubricJudge,
    SweepSpec,
    new_execution_id,
)
from provrun.access import Grant
from provui.app import create_app
from provui.auth import PasswordFileAuthProvider, add_user
from provui.broker import ActionRequest, AllowAllBroker
from provui.web_guard import (
    guard_web_request,
    request_canonical_segments,
    resolve_web_route_requirements,
    verify_web_route_coverage,
)

SECRET = "phase5c1-test-session-secret-0123456789"


class SelectiveDenyBroker(AllowAllBroker):
    """Test broker that denies specific (action, resource_substring) pairs."""

    name = "selective_deny"

    def __init__(self, denied: list[tuple[str, str]]) -> None:
        super().__init__()
        self._denied = denied

    def decide_action(self, req: ActionRequest) -> Grant:
        for act, needle in self._denied:
            if req.action == act and (needle == "*" or needle in req.resource):
                return Grant(
                    id="grant-deny-5c1",
                    uri=req.resource,
                    mode=req.action,
                    decision="deny",
                    reason=f"denied {req.action} on {req.resource}",
                    expires_at=None,
                    policy="test_policy",
                )
        return super().decide_action(req)


def test_web_route_requirement_mapping_and_coverage() -> None:
    verify_web_route_coverage()
    assert resolve_web_route_requirements("/") == [("dashboard.read", "*")]
    assert resolve_web_route_requirements("/apps") == [("catalog.read", "*")]
    assert resolve_web_route_requirements("/apps/acme/risk/prod/rev/portal") == [
        ("catalog.read", "project://acme/risk/prod/rev"),
        ("catalog.read", "app://acme/risk/prod/rev/portal"),
    ]
    assert resolve_web_route_requirements("/apps/acme/risk/prod/rev/portal/runs") == [
        ("catalog.read", "project://acme/risk/prod/rev"),
        ("catalog.read", "app://acme/risk/prod/rev/portal"),
        ("run.read", "project://acme/risk/prod/rev"),
        ("run.read", "app://acme/risk/prod/rev/portal"),
    ]
    assert resolve_web_route_requirements("/experiments") == [("run.read", "*")]
    assert resolve_web_route_requirements("/experiments/acme/risk/dev/credit/qa/runs") == [
        ("run.read", "experiment://acme/risk/dev/credit/qa")
    ]
    assert resolve_web_route_requirements(
        "/experiments/compare", {"uris": "experiment://a/b/dev/p/e1?at=commit:1,a/b/dev/p/e2"}
    ) == [
        ("run.read", "experiment://a/b/dev/p/e1"),
        ("run.read", "experiment://a/b/dev/p/e2"),
    ]
    assert resolve_web_route_requirements("/experiments/compare", {}) == [("run.read", "*")]
    assert resolve_web_route_requirements("/evaluations") == [("run.read", "*")]
    assert resolve_web_route_requirements("/evaluations/acme/t/dev/p/e/info") == [
        ("run.read", "experiment://acme/t/dev/p/e")
    ]
    assert resolve_web_route_requirements("/evaluations/acme/t/dev/p/e/config") == [
        ("catalog.read", "experiment://acme/t/dev/p/e")
    ]
    assert resolve_web_route_requirements("/evaluations/acme/t/dev/p/e/arena") == [
        ("evidence.read", "experiment://acme/t/dev/p/e")
    ]
    eval_run_reqs = resolve_web_route_requirements("/evaluations/acme/t/dev/p/e/runs/run-1")
    assert ("evidence.read", "experiment://acme/t/dev/p/e") in eval_run_reqs
    assert ("evidence.read", "run://acme/t/dev/p/e/run-1") in eval_run_reqs
    assert ("evidence.read", "run://run-1") in eval_run_reqs
    assert ("evidence.read", "run-1") in eval_run_reqs

    # Verify canonical_run_uri covers bundle_uri, experiment_id, project_uri, org/domain/env, fallback, and None.
    from provui.web_guard import canonical_run_uri

    assert (
        canonical_run_uri("r1", {"bundle_uri": "run://acme/risk/dev/credit/base/r1?at=commit:abc"})
        == "run://acme/risk/dev/credit/base/r1"
    )
    assert (
        canonical_run_uri("r1", {"experiment_id": "acme/risk/dev/credit/base"}) == "run://acme/risk/dev/credit/base/r1"
    )
    assert (
        canonical_run_uri("r1", {"project_uri": "project://acme/risk/dev/credit"})
        == "run://acme/risk/dev/credit/default/r1"
    )
    assert (
        canonical_run_uri("r1", {"org": "acme", "domain": "risk", "env": "dev"})
        == "run://acme/risk/dev/default/default/r1"
    )
    assert (
        canonical_run_uri("r1", None, fallback_org_domain_env=("acme", "risk", "dev"))
        == "run://acme/risk/dev/default/default/r1"
    )
    assert canonical_run_uri("r1", None) is None
    assert resolve_web_route_requirements("/runs") == [("run.read", "*")]
    assert resolve_web_route_requirements("/models") == [("catalog.read", "*")]
    assert resolve_web_route_requirements("/models/acme/eval/dev/anthropic/haiku") == [
        ("catalog.read", "model://acme/eval/dev/anthropic/haiku")
    ]
    assert resolve_web_route_requirements("/agents") == [("catalog.read", "*")]
    assert resolve_web_route_requirements("/agents/acme/eval/dev/analyst") == [
        ("catalog.read", "agent://acme/eval/dev/analyst")
    ]
    assert resolve_web_route_requirements("/prompts/acme/eval/dev/system/a.md") == [
        ("catalog.read", "prompt://acme/eval/dev/system/a.md")
    ]
    assert resolve_web_route_requirements("/prompts") == [("catalog.read", "*")]
    assert resolve_web_route_requirements("/skills/acme/eval/dev/verify") == [
        ("catalog.read", "skill://acme/eval/dev/verify")
    ]
    assert resolve_web_route_requirements("/answers/acme/eval/dev/p/q1/ref.md") == [
        ("catalog.read", "answer://acme/eval/dev/p/q1/ref.md")
    ]
    assert resolve_web_route_requirements("/data") == [("catalog.read", "*")]
    assert resolve_web_route_requirements("/data/dataset/acme/eval/dev/a.txt?at=commit:abc") == [
        ("catalog.read", "dataset://acme/eval/dev/a.txt")
    ]
    assert resolve_web_route_requirements("/audit") == [("evidence.read", "*")]
    assert resolve_web_route_requirements("/systems/stores") == [("admin.config", "*")]
    assert resolve_web_route_requirements("/unknown-spa-path") == [("dashboard.read", "*")]


@pytest.mark.anyio
async def test_web_guard_catalog_first_bundles_inline_redaction_and_new_eval_apis(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    server = ThreadedMotoServer(ip_address="127.0.0.1", port=0)
    server.start()
    try:
        import boto3

        host, port = server.get_host_and_port()
        endpoint = f"http://{host}:{port}"
        monkeypatch.setenv("AWS_ACCESS_KEY_ID", "demo")
        monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "demo")
        monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
        s3 = boto3.client(
            "s3", endpoint_url=endpoint, aws_access_key_id="demo", aws_secret_access_key="demo", region_name="us-east-1"
        )
        s3.create_bucket(Bucket="wb-5c1")
        s3.put_bucket_versioning(Bucket="wb-5c1", VersioningConfiguration={"Status": "Enabled"})

        cfg_doc = {
            "stores": {"s3-wb": {"driver": "s3", "endpoint_url": endpoint}},
            "schemes": {
                "dataset": {
                    "parts": ["org", "domain", "env"],
                    "rest": "path",
                    "target": "s3-wb://wb-5c1/datasets/{org}/{domain}/{env}/{path}",
                },
                "run": {
                    "parts": ["org", "domain", "env"],
                    "rest": "path",
                    "target": "s3-wb://wb-5c1/runs/{org}/{domain}/{env}/{path}",
                },
            },
        }
        cfg_file = tmp_path / "provcat.yaml"
        cfg_file.write_text(yaml.safe_dump(cfg_doc), encoding="utf-8")
        cat = Catalog(cfg_doc, cache_root=tmp_path / "cache")
        fs = cat.fs(register=False)

        with fs.transaction(commit_folder="dataset://acme/eval/dev/sec", message="add doc") as d_txn:
            with fs.open("dataset://acme/eval/dev/sec/filing.txt", "wb") as fh:
                fh.write(b"Q4 revenue was $88M.")
        assert d_txn.committed_uri is not None
        doc_pin = f"dataset://acme/eval/dev/sec/filing.txt?at={d_txn.committed_uri.split('?at=')[1]}"

        db_path = tmp_path / "evidence.db"
        runs_root = tmp_path / "runs"
        store = SqliteStore(db_path)

        sweep_doc = {
            "run": {
                "org": "acme",
                "domain": "eval",
                "env": "dev",
                "actor": "alice@example.com",
                "bundle_scheme": "run",
            },
            "setups": [
                {"name": "fast", "backend": "litellm", "model": "openai/gpt-4o-mini"},
                {"name": "pro", "backend": "litellm", "model": "anthropic/claude-sonnet-4"},
            ],
            "questions": [
                {"id": "q1", "prompt": "Extract Q4 revenue.", "inputs": [doc_pin], "mock_response": "Revenue: $88M."},
                {
                    "id": "q2",
                    "prompt": "Verify Q4 revenue.",
                    "depends_on": ["q1"],
                    "mock_response": "Verified: $88M.",
                },
            ],
        }
        res = await DagRunExecutor(
            SweepSpec.from_dict(sweep_doc), catalog=cat, runs_root=runs_root, store=store
        ).execute()
        assert res.dag_run_id is not None and res.completed == 4, [c.to_dict() for c in res.cells]
        q1_fast = next(c.run_id for c in res.cells if c.setup == "fast" and c.question == "q1")
        q1_pro = next(c.run_id for c in res.cells if c.setup == "pro" and c.question == "q1")
        assert q1_fast and q1_pro

        # Record a human assessment, a judge run (RubricJudge), and a pairwise vote.
        store.record_assessment(
            target_kind="run", target_id=q1_fast, name="accuracy", value=1.0, source="human", created_by="alice"
        )
        j_asmts = await RubricJudge(
            store,
            run_ids=[q1_fast],
            metric_name="accuracy",
            rubric="Check accuracy",
            judge_spec=AgentSpec(
                name="judge-rubric",
                backend="litellm",
                model="openai/gpt-4o-mini",
                prompt="Grade:",
                settings={"mock_response": '{"score": 0.5, "rationale": "disagrees with human"}'},
            ),
            catalog=cat,
            runs_root=runs_root,
        ).execute()
        judge_run_id = j_asmts[0]["metadata"]["judge_run_id"]
        store.record_pairwise(question_key="q1", run_a=q1_fast, run_b=q1_pro, winner="a", created_by="alice")
        await CodeJudge(
            store,
            run_ids=[q1_pro],
            metric_name="has_88",
            evaluator=lambda txt, _r: ("$88M" in txt, "ok"),
            catalog=cat,
            runs_root=runs_root,
        ).execute()

        # COMPLETELY DELETE local runs_root so provui MUST read bundles from catalog (S3)!
        for p in sorted(runs_root.rglob("*"), reverse=True):
            try:
                p.chmod(0o700 if p.is_dir() else 0o600)
            except OSError:
                pass
        shutil.rmtree(runs_root)
        assert not runs_root.exists()

        users = tmp_path / "users.yaml"
        add_user(
            users,
            user_id="alice",
            actor="alice@example.com",
            display_name="Alice",
            org="acme",
            roles=["researcher"],
            password="secret",
        )
        dist = tmp_path / "dist"
        (dist / "assets").mkdir(parents=True)
        (dist / "index.html").write_text("<html><body>MahaCata SPA</body></html>", encoding="utf-8")
        (dist / "assets" / "main.js").write_text("console.log('ok');", encoding="utf-8")

        provider = PasswordFileAuthProvider(users, SECRET)
        ro_store = SqliteStore(db_path, create=False)
        app = create_app(
            auth_provider=provider,
            frontend_dist=dist,
            catalog_source=YamlConfig(cfg_file),
            catalog_cache=tmp_path / "ui_cache",
            evidence_store=ro_store,
        )

        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            assert (
                await client.post("/auth/login", json={"username": "alice", "password": "secret"})
            ).status_code == 200

            # 1. GET /api/v1/evals/runs: catalog-first output, excludes DAG coordinator by default, filters work
            r_all = await client.get("/api/v1/evals/runs")
            assert r_all.status_code == 200
            body = r_all.json()
            run_ids = [r["run_id"] for r in body["runs"]]
            assert res.dag_run_id not in run_ids and q1_fast in run_ids
            fast_item = next(r for r in body["runs"] if r["run_id"] == q1_fast)
            assert fast_item["output"] == "Revenue: $88M."
            assert fast_item["disagree"] is True
            assert fast_item["elo_votes"] == 1
            assert fast_item["inputs"][0]["redacted"] is False
            assert body["win_matrix"]["fast"]["pro"]["wins"] == 1
            assert len(body["dag_edges"]) == 2

            # Multi-axis filter checks
            assert (await client.get("/api/v1/evals/runs", params={"include_dag": "true"})).json()["total"] > body[
                "total"
            ]
            assert (await client.get("/api/v1/evals/runs", params={"disagree": "true"})).json()["total"] == 1
            assert (await client.get("/api/v1/evals/runs", params={"elo_status": "voted"})).json()["total"] == 2
            assert (await client.get("/api/v1/evals/runs", params={"elo_status": "unvoted"})).json()["total"] >= 2
            assert (await client.get("/api/v1/evals/runs", params={"elo_status": "bad"})).status_code == 400
            assert (await client.get("/api/v1/evals/runs", params={"setup": "pro", "question": "q1"})).json()[
                "total"
            ] == 1

            # 2. Trace, judge-trace, traces index, and lint endpoints (all catalog-first without --runs-root!)
            tr_no_msg = await client.get(f"/api/v1/evals/runs/{q1_fast}/trace")
            assert tr_no_msg.status_code == 200 and tr_no_msg.json()["messages_included"] is False
            tr_msg = await client.get(f"/api/v1/evals/runs/{q1_fast}/trace", params={"messages": "true"})
            assert tr_msg.status_code == 200 and tr_msg.json()["messages_included"] is True
            assert any("messages" in s for s in tr_msg.json()["spans"])

            jt = await client.get(f"/api/v1/evals/runs/{q1_fast}/judge-trace")
            assert jt.status_code == 200 and len(jt.json()["judge_traces"]) == 1
            assert jt.json()["judge_traces"][0]["run_id"] == judge_run_id

            tr_list = await client.get("/api/v1/evals/traces", params={"model": "openai/gpt-4o-mini"})
            assert tr_list.status_code == 200 and tr_list.json()["total"] >= 1

            lint_ok = await client.post("/api/v1/evals/lint", json={"sweep_yaml": yaml.safe_dump(sweep_doc)})
            assert lint_ok.status_code == 200 and lint_ok.json()["ok"] is True
            lint_bad = await client.post("/api/v1/evals/lint", json={"sweep": {}, "sweep_yaml": ""})
            assert lint_bad.status_code == 400

            # 3. Evidence API catalog-first output, payload & verify_run(require_bundle=True) with NO local runs_root!
            ev_out = await client.get(f"/api/v1/evidence/runs/{q1_fast}/outputs/response.txt")
            assert ev_out.status_code == 200 and ev_out.json()["text"] == "Revenue: $88M."
            ev_dl = await client.get(
                f"/api/v1/evidence/runs/{q1_fast}/outputs/response.txt", params={"download": "true"}
            )
            assert ev_dl.status_code == 200 and ev_dl.content == b"Revenue: $88M."
            ev_ver = await client.post(f"/api/v1/evidence/runs/{q1_fast}/verify", json={"require_bundle": True})
            assert ev_ver.status_code == 200 and ev_ver.json()["ok"] is True

        # 4. SelectiveDenyBroker: Web URL 403 HTML + inline redaction of embedded resources!
        deny_broker = SelectiveDenyBroker(
            denied=[
                ("admin.config", "*"),
                ("catalog.read", "dataset://acme/eval/dev/sec/filing.txt"),
                ("evidence.bodies", q1_fast),
                ("evidence.read", judge_run_id),
            ]
        )
        restricted_app = create_app(
            auth_provider=provider,
            broker=deny_broker,
            frontend_dist=dist,
            catalog_source=YamlConfig(cfg_file),
            catalog_cache=tmp_path / "ui_cache",
            evidence_store=ro_store,
        )
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=restricted_app), base_url="http://test") as rc:
            assert (await rc.post("/auth/login", json={"username": "alice", "password": "secret"})).status_code == 200

            # Primary web route denied -> 403 Access Denied HTML with grant_id & policy (and JSON for non-HTML)
            html_deny = await rc.get("/systems/stores", headers={"Accept": "text/html"})
            assert html_deny.status_code == 403
            assert (
                "Access Denied" in html_deny.text
                and "grant-deny-5c1" in html_deny.text
                and "test_policy" in html_deny.text
            )
            json_deny = await rc.get("/systems/stores")
            assert json_deny.status_code == 403 and json_deny.json()["grant_id"] == "grant-deny-5c1"

            # Primary page allowed (/runs/{q1_fast}), embedded resources redacted inline instead of whole-page 403!
            assert (await rc.get(f"/runs/{q1_fast}", headers={"Accept": "text/html"})).status_code == 200
            runs_red = (await rc.get("/api/v1/evals/runs")).json()["runs"]
            item = next(r for r in runs_red if r["run_id"] == q1_fast)
            assert item["bodies_redacted"] is True and item["output"] is None and item["prompt"] is None
            assert item["inputs"][0]["redacted"] is True and item["inputs"][0]["uri"] == "<redacted>"

            tr_red = (await rc.get(f"/api/v1/evals/runs/{q1_fast}/trace", params={"messages": "true"})).json()
            assert tr_red["messages_redacted"] is True and tr_red["messages_included"] is False

            jt_red = (await rc.get(f"/api/v1/evals/runs/{q1_fast}/judge-trace")).json()
            assert jt_red["judge_traces"][0]["redacted"] is True

            # MF-6: /assets/../systems and /index.html cannot bypass guard_web_request; missing asset is 404
            assert (await rc.get("/assets/../systems", headers={"Accept": "text/html"})).status_code == 403
            assert (await rc.get("/assets/missing.js")).status_code == 404
            assert (await rc.get("/./systems", headers={"Accept": "text/html"})).status_code == 403

            # MF-7: percent-encoded paths and query-param /evaluations routes resolve canonical broker checks
            reqs_q = resolve_web_route_requirements(
                "/evaluations",
                query_params={"experiment": "experiment://acme/eval/dev/proj/bench", "tab": "judges"},
            )
            assert reqs_q == [("evidence.read", "experiment://acme/eval/dev/proj/bench")]
            reqs_enc = resolve_web_route_requirements("/runs/run%2D1")
            assert ("evidence.read", "run-1") in reqs_enc

            # MF-8: POST /api/v1/evals/lint with check_catalog=True enforces per-URI catalog.read broker check
            lint_deny_broker = SelectiveDenyBroker(
                denied=[("catalog.read", "model://acme/eval/dev/openai/secret-model")]
            )
            lint_app = create_app(
                auth_provider=provider,
                broker=lint_deny_broker,
                frontend_dist=dist,
                catalog_source=YamlConfig(cfg_file),
                catalog_cache=tmp_path / "ui_cache",
                evidence_store=ro_store,
            )
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=lint_app), base_url="http://test") as lc:
                assert (
                    await lc.post("/auth/login", json={"username": "alice", "password": "secret"})
                ).status_code == 200
                # Unauthenticated /index.html must redirect/401 (MF-6)
                async with httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=lint_app), base_url="http://test"
                ) as anon_c:
                    assert (
                        await anon_c.get("/index.html", headers={"Accept": "text/html"}, follow_redirects=False)
                    ).status_code == 302
                    assert (await anon_c.get("/index.html")).status_code == 401
                lr = await lc.post(
                    "/api/v1/evals/lint",
                    json={
                        "sweep_yaml": (
                            "run:\n  org: acme\n  domain: eval\n  env: dev\n"
                            "setups:\n  - name: s\n    backend: litellm\n"
                            "    model: model://acme/eval/dev/openai/secret-model\n"
                            "questions:\n  - id: q1\n    prompt: hi\n"
                        ),
                        "check_catalog": True,
                    },
                )
                assert lr.status_code == 403

            # MF-9 & MF-10: win_matrix & dag_edges filter denied runs; judge-trace denies before 404 existence leak
            deny_pro_broker = SelectiveDenyBroker(
                denied=[
                    ("evidence.read", q1_pro),
                    ("run.read", q1_fast),
                    ("evidence.read", "run-20990101T000000Z-ffffffff"),
                ]
            )
            mf9_app = create_app(
                auth_provider=provider,
                broker=deny_pro_broker,
                frontend_dist=dist,
                catalog_source=YamlConfig(cfg_file),
                catalog_cache=tmp_path / "ui_cache",
                evidence_store=ro_store,
            )
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=mf9_app), base_url="http://test") as mc:
                assert (
                    await mc.post("/auth/login", json={"username": "alice", "password": "secret"})
                ).status_code == 200
                runs_mf9 = (await mc.get("/api/v1/evals/runs")).json()
                assert runs_mf9["win_matrix"] == {}
                assert all(e["from"] != q1_fast for e in runs_mf9["dag_edges"])
                # Non-existent denied run returns 403 (not 404!)
                assert (await mc.get("/api/v1/evals/runs/run-20990101T000000Z-ffffffff/judge-trace")).status_code == 403

            # MF-R2-3, MF-R2-4, MF-R2-5, MF-R2-6, MF-R2-7, MF-R2-8 regressions
            # Seed one standalone (non-dotted) run with a secret prompt to test MF-R2-7 redaction
            from provrun import SingleRunExecutor

            secret_res = await SingleRunExecutor(
                AgentSpec(
                    name="secret-standalone",
                    backend="litellm",
                    model="openai/gpt-4o-mini",
                    prompt="TOP_SECRET_PROMPT_LINE_999",
                    settings={"mock_response": "Secret output"},
                ),
                catalog=cat,
                org="acme",
                domain="eval",
                env="dev",
                actor="alice@example.com",
                store=store,
                runs_root=runs_root,
                bundle_scheme="run",
                mode="lenient",
            ).execute()
            secret_rid = secret_res.run_id
            # MF-R3-5: standalone run with whitespace-only prompt must not crash /api/v1/evals/runs
            ws_res = await SingleRunExecutor(
                AgentSpec(
                    name="ws-prompt",
                    backend="litellm",
                    model="openai/gpt-4o-mini",
                    prompt="   ",
                    settings={"mock_response": "Whitespace ok"},
                ),
                catalog=cat,
                org="acme",
                domain="eval",
                env="dev",
                actor="alice@example.com",
                store=store,
                runs_root=runs_root,
                bundle_scheme="run",
                mode="lenient",
            ).execute()
            assert ws_res.status == "completed"
            ro_store_2 = SqliteStore(db_path, create=False)

            r2_broker = SelectiveDenyBroker(
                denied=[
                    ("run.read", "experiment://acme/eval/dev/proj/denied"),
                    ("evidence.read", "experiment://acme/eval/dev/proj/denied-ev"),
                    ("catalog.read", "model://acme/eval/dev/openai/secret-model"),
                    ("catalog.read", "project://acme/eval/dev/secret-proj"),
                    ("evidence.bodies", secret_rid),
                    ("eval.write", "run-20990101T000000Z-eeeeeeee"),
                    ("evidence.export", "run-20990101T000000Z-eeeeeeee"),
                ]
            )
            from provui.jobs import JobSupervisor

            r2_sup = JobSupervisor(
                SqliteExecutionStore(tmp_path / "r2_executions.db"),
                work_dir=tmp_path / "r2_work",
                evidence_db=db_path,
                runs_root=runs_root,
                catalog_config=str(cfg_file),
                catalog_cache=tmp_path / "ui_cache",
            )
            r2_app = create_app(
                auth_provider=provider,
                broker=r2_broker,
                frontend_dist=dist,
                catalog_source=YamlConfig(cfg_file),
                catalog_cache=tmp_path / "ui_cache",
                evidence_store=ro_store_2,
                job_supervisor=r2_sup,
                mlflow_tracking_uri=f"sqlite:///{tmp_path / 'mlflow_r2.db'}",
            )
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=r2_app), base_url="http://test") as anon:
                # MF-R2-3: dot-segment / percent-encoded /assets/ missing paths return 404, NEVER 200 SPA HTML
                assert (await anon.get("/%2e/assets/missing.js", headers={"Accept": "text/html"})).status_code == 404
                assert (
                    await anon.get("/assets/sub/%2e%2e/missing.js", headers={"Accept": "text/html"})
                ).status_code == 404

            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=r2_app), base_url="http://test") as r2c:
                assert (
                    await r2c.post("/auth/login", json={"username": "alice", "password": "secret"})
                ).status_code == 200

                # MF-R2-4: multi-value uris= in /experiments/compare + alias tabs assessments/pairwise
                assert (
                    await r2c.get(
                        "/experiments/compare?uris=experiment://acme/eval/dev/proj/denied&uris=experiment://acme/eval/dev/proj/ok"
                    )
                ).status_code == 403
                assert (await r2c.get("/evaluations/acme/eval/dev/proj/denied-ev/assessments")).status_code == 403
                assert (
                    await r2c.get("/evaluations?experiment=experiment://acme/eval/dev/proj/denied-ev&tab=pairwise")
                ).status_code == 403

                # MF-R2-5: lint checks top-level models: and percent-encoded model:// URIs
                assert (
                    await r2c.post(
                        "/api/v1/evals/lint",
                        json={
                            "sweep": {
                                "run": {"org": "acme", "domain": "eval", "env": "dev"},
                                "models": ["model://acme/eval/dev/openai/secret-model"],
                                "setups": [{"name": "s", "backend": "litellm"}],
                                "questions": [{"id": "q1", "prompt": "hi"}],
                            },
                            "check_catalog": True,
                        },
                    )
                ).status_code == 403
                assert (
                    await r2c.post(
                        "/api/v1/evals/lint",
                        json={
                            "sweep": {
                                "run": {"org": "acme", "domain": "eval", "env": "dev"},
                                "setups": [
                                    {
                                        "name": "s",
                                        "backend": "litellm",
                                        "model": "model://acme/eval/dev/openai/%73ecret-model",
                                    }
                                ],
                                "questions": [{"id": "q1", "prompt": "hi"}],
                            },
                            "check_catalog": True,
                        },
                    )
                ).status_code == 403

                # MF-R2-6: /api/v1/runs, /api/v1/evals/sweeps, and /api/v1/evals/judges enforce broker on model://
                assert (
                    await r2c.post(
                        "/api/v1/runs",
                        json={
                            "run": {"org": "acme", "domain": "eval", "env": "dev"},
                            "agent": {
                                "name": "a1",
                                "backend": "litellm",
                                "model": "model://acme/eval/dev/openai/secret-model",
                                "prompt": "hi",
                            },
                            "dry_run": True,
                        },
                    )
                ).status_code == 403
                assert (
                    await r2c.post(
                        "/api/v1/evals/sweeps",
                        json={
                            "sweep": {
                                "run": {"org": "acme", "domain": "eval", "env": "dev"},
                                "setups": [
                                    {
                                        "name": "s",
                                        "backend": "litellm",
                                        "model": "model://acme/eval/dev/openai/secret-model",
                                    }
                                ],
                                "questions": [{"id": "q1", "prompt": "hi"}],
                            }
                        },
                    )
                ).status_code == 403
                assert (
                    await r2c.post(
                        "/api/v1/evals/judges",
                        json={
                            "run_ids": [q1_fast],
                            "metric_name": "m1",
                            "mode": "llm",
                            "model": "model://acme/eval/dev/openai/secret-model",
                        },
                    )
                ).status_code == 403

                # MF-R2-7: denied evidence.bodies must not leak prompt via question_key, facets or ?question=
                runs_r2 = (await r2c.get("/api/v1/evals/runs")).json()
                sec_item = next(r for r in runs_r2["runs"] if r["run_id"] == secret_rid)
                assert sec_item["bodies_redacted"] is True and sec_item["prompt"] is None
                assert "TOP_SECRET_PROMPT_LINE_999" not in sec_item["question_key"]
                assert "TOP_SECRET_PROMPT_LINE_999" not in runs_r2["facets"]["questions"]
                assert (await r2c.get("/api/v1/evals/runs", params={"question": "TOP_SECRET_PROMPT_LINE_999"})).json()[
                    "total"
                ] == 0

                # MF-R2-8: /judges and /mlflow-batch return 403 (not 404) on denied non-existent run IDs
                assert (
                    await r2c.post(
                        "/api/v1/evals/judges",
                        json={
                            "run_ids": ["run-20990101T000000Z-eeeeeeee"],
                            "metric_name": "m1",
                            "mode": "contains",
                            "contains": "x",
                        },
                    )
                ).status_code == 403
                assert (
                    await r2c.post(
                        "/api/v1/evals/mlflow-batch",
                        json={"run_ids": ["run-20990101T000000Z-eeeeeeee"]},
                    )
                ).status_code == 403

                # MF-R3-2: malformed non-iterable setups in /lint returns 200 ok=False (never 500 TypeError)
                bad_lint = await r2c.post(
                    "/api/v1/evals/lint",
                    json={
                        "sweep": {"run": {"org": "acme", "domain": "eval", "env": "dev"}, "setups": 123},
                        "check_catalog": True,
                    },
                )
                assert bad_lint.status_code == 200 and bad_lint.json()["ok"] is False

                # MF-R3-3: whitespace-padded model:// in /judges cannot bypass broker
                assert (
                    await r2c.post(
                        "/api/v1/evals/judges",
                        json={
                            "run_ids": [q1_fast],
                            "metric_name": "m1",
                            "mode": "llm",
                            "model": " model://acme/eval/dev/openai/secret-model ",
                        },
                    )
                ).status_code == 403

                # MF-R3-4: denied catalog.read on project:// blocks /runs and /evals/sweeps before read_project
                assert (
                    await r2c.post(
                        "/api/v1/runs",
                        json={
                            "run": {"org": "acme", "domain": "eval", "env": "dev"},
                            "project": "project://acme/eval/dev/secret-proj",
                            "agent": {
                                "name": "a1",
                                "backend": "litellm",
                                "model": "openai/gpt-4o-mini",
                                "prompt": "hi",
                            },
                            "dry_run": True,
                        },
                    )
                ).status_code == 403
                assert (
                    await r2c.post(
                        "/api/v1/evals/sweeps",
                        json={
                            "sweep": {
                                "run": {"org": "acme", "domain": "eval", "env": "dev"},
                                "project": "project://acme/eval/dev/secret-proj",
                                "setups": [{"name": "s", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
                                "questions": [{"id": "q1", "prompt": "hi"}],
                            }
                        },
                    )
                ).status_code == 403

            # MF-R4-1 + PR1-R1 MF-1/MF-2: broker policy targeting canonical 6-segment run:// URI
            # blocks /api/v1/evals/*, /api/v1/evidence/*, /api/v1/runs/*, rerun-spec, and filters list endpoints.
            canon_fast = f"run://acme/eval/dev/default/default/{q1_fast}"
            canon_pro = f"run://acme/eval/dev/default/default/{q1_pro}"
            canon_run_broker = SelectiveDenyBroker(
                denied=[
                    ("evidence.read", canon_fast),
                    ("evidence.verify", canon_fast),
                    ("evidence.export", canon_fast),
                    ("run.read", canon_fast),
                    ("evidence.bodies", canon_pro),
                ]
            )
            r4_app = create_app(
                auth_provider=provider,
                broker=canon_run_broker,
                frontend_dist=dist,
                catalog_source=YamlConfig(cfg_file),
                catalog_cache=tmp_path / "ui_cache",
                evidence_store=ro_store_2,
                mlflow_tracking_uri=f"sqlite:///{tmp_path / 'mlflow.db'}",
            )
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=r4_app), base_url="http://test") as r4c:
                assert (
                    await r4c.post("/auth/login", json={"username": "alice", "password": "secret"})
                ).status_code == 200
                assert (await r4c.get(f"/api/v1/evals/runs/{q1_fast}/trace")).status_code == 403
                # list_eval_traces skips denied q1_fast cleanly
                r4_tr = (await r4c.get("/api/v1/evals/traces")).json()
                assert all(t["run_id"] != q1_fast for t in r4_tr["traces"])
                r4_runs = (await r4c.get("/api/v1/evals/runs")).json()["runs"]
                pro_item = next(r for r in r4_runs if r["run_id"] == q1_pro)
                assert pro_item["bodies_redacted"] is True and pro_item["output"] is None

                # evidence_api endpoints enforce canonical 6-segment run://
                assert (await r4c.get(f"/api/v1/evidence/runs/{q1_fast}")).status_code == 403
                assert (await r4c.get(f"/api/v1/evidence/runs/{q1_fast}/outputs/response.txt")).status_code == 403
                assert (await r4c.get(f"/api/v1/evidence/runs/{q1_fast}/replay")).status_code == 403
                assert (await r4c.post(f"/api/v1/evidence/runs/{q1_fast}/verify", json={})).status_code == 403
                assert (await r4c.post(f"/api/v1/evidence/runs/{q1_fast}/mlflow", json={})).status_code == 403

                # evidence.bodies denied on q1_pro redacts get_run_evidence and blocks payloads & bodies replay
                ev_pro = await r4c.get(f"/api/v1/evidence/runs/{q1_pro}")
                assert ev_pro.status_code == 200
                assert ev_pro.json()["has_bodies_access"] is False
                assert (await r4c.get(f"/api/v1/evidence/runs/{q1_pro}/payloads/{'a' * 64}")).status_code == 403
                assert (await r4c.get(f"/api/v1/evidence/runs/{q1_pro}/replay?level=bodies")).status_code == 403

                # noun_api and jobs_api:rerun-spec enforce canonical 6-segment run://
                assert (await r4c.get(f"/api/v1/runs/{q1_fast}")).status_code == 403
                assert (await r4c.get(f"/api/v1/runs/{q1_fast}/rerun-spec")).status_code == 403
                listed = (await r4c.get("/api/v1/runs")).json()["runs"]
                assert all(r["run_id"] != q1_fast for r in listed)
                assert any(r["run_id"] == q1_pro for r in listed)

            # Unit tests for canonical_run_uri normalization, custom bundle_scheme, traversal rejection,
            # and jobs_api._execution_resources_and_scope fallback for queued/unrecorded runs.
            from provui.jobs_api import _execution_resources_and_scope
            from provui.web_guard import _run_resources, canonical_run_uri

            assert (
                canonical_run_uri(
                    "run-1",
                    {"bundle_uri": "customrun://acme/risk/dev/credit/base/run-1?at=commit:abc"},
                )
                == "run://acme/risk/dev/credit/base/run-1"
            )
            assert (
                canonical_run_uri(
                    "run-1",
                    {
                        "bundle_uri": "run://acme/risk/dev/onlyfour/run-1",
                        "experiment_id": "experiment://acme/risk/dev/credit/base",
                    },
                )
                == "run://acme/risk/dev/credit/base/run-1"
            )
            assert (
                canonical_run_uri(
                    "run-1",
                    {
                        "bundle_uri": "run://acme/risk/../../evil/run-1",
                        "project_uri": "project://acme/risk/dev/credit",
                    },
                )
                == "run://acme/risk/dev/credit/default/run-1"
            )
            assert (
                canonical_run_uri(
                    "run-1",
                    {
                        "bundle_uri": "run://acme/risk/dev/credit/base/wrong-id",
                        "org": "acme",
                        "domain": "d",
                        "env": "e",
                    },
                )
                == "run://acme/d/e/default/default/run-1"
            )
            assert canonical_run_uri("../evil", {"org": "acme", "domain": "d", "env": "e"}) is None
            assert (
                canonical_run_uri("run-1", None, fallback_exp_uri="experiment://acme/risk/dev/credit/base")
                == "run://acme/risk/dev/credit/base/run-1"
            )
            assert (
                canonical_run_uri("run-1", None, fallback_org_domain_env=("acme", "risk", "dev"))
                == "run://acme/risk/dev/default/default/run-1"
            )

            class _FakeStore:
                def run(self, _rid: str) -> dict[str, object]:
                    return {
                        "bundle_uri": "customrun://acme/risk/dev/credit/base/run-1?at=commit:abc",
                        "experiment_id": "experiment://acme/risk/dev/credit/base?at=commit:xyz",
                        "project_uri": "project://acme/risk/dev/credit",
                        "app_uri": "app://acme/risk/dev/credit/portal",
                    }

            res_list = _run_resources("run-1", _FakeStore())  # type: ignore[arg-type]
            assert "run://acme/risk/dev/credit/base/run-1" in res_list
            assert "customrun://acme/risk/dev/credit/base/run-1" in res_list
            assert "experiment://acme/risk/dev/credit/base" in res_list
            assert "project://acme/risk/dev/credit" in res_list
            assert "app://acme/risk/dev/credit/portal" in res_list

            # PR1 R2 MF-1: _can_read_run and _can_read_run_id enforce custom bundle_scheme via web_guard.can_access_run
            from provui.catalog_api import _can_read_run_id
            from provui.identity import Principal
            from provui.jobs_api import _can_read_run

            custom_deny = SelectiveDenyBroker(
                denied=[
                    ("run.read", "customrun://acme/risk/dev/credit/base/run-1"),
                    ("evidence.bodies", "customrun://acme/risk/dev/credit/base/run-1"),
                ]
            )
            p_alice = Principal(
                id="alice", actor="alice@example.com", display_name="Alice", org="acme", roles=("researcher",)
            )
            assert _can_read_run(custom_deny, p_alice, _FakeStore(), "run-1", "run.read") is False  # type: ignore[arg-type]
            assert _can_read_run(custom_deny, p_alice, _FakeStore(), "run-1", "evidence.bodies") is False  # type: ignore[arg-type]
            assert _can_read_run_id(custom_deny, p_alice, _FakeStore(), "run-1") is False  # type: ignore[arg-type]
            # Cover blank/schemeless URI, invalid scope segment, and empty first_run helper branches
            from provui.noun_api import _visible_first_run
            from provui.web_guard import _parse_selectorless

            assert _parse_selectorless("   ") is None
            assert _parse_selectorless("no-scheme-here") is None
            assert canonical_run_uri("run-1", {"org": "acme", "domain": "../bad", "env": "dev"}) is None
            assert _visible_first_run(None, broker=custom_deny, principal=p_alice, store=_FakeStore()) is None  # type: ignore[arg-type]

            queued_res, _ = _execution_resources_and_scope(
                None,
                execution_id="exec-queued",
                run_ids=("run-queued",),
                metadata={"org": "acme", "domain": "risk", "env": "dev"},
                experiment_uri="experiment://acme/risk/dev/credit/base",
            )
            assert "run://acme/risk/dev/credit/base/run-queued" in queued_res
            queued_ode_res, _ = _execution_resources_and_scope(
                None,
                execution_id="exec-queued-2",
                run_ids=("run-queued-2",),
                metadata={"org": "acme", "domain": "risk", "env": "dev"},
            )
            assert "run://acme/risk/dev/default/default/run-queued-2" in queued_ode_res

            # MF-R4-2: _try_open_catalog confines unrooted file:// stores so pinned_bundle cannot read host files
            host_secret_dir = tmp_path / "host_secret"
            (host_secret_dir / "output").mkdir(parents=True)
            (host_secret_dir / "output" / "response.txt").write_text("HOST_FILE_SECRET", encoding="utf-8")
            unrooted_cfg = tmp_path / "unrooted_provcat.yaml"
            unrooted_cfg.write_text(yaml.safe_dump({"stores": {"file": {"driver": "file"}}}), encoding="utf-8")
            unrooted_app = create_app(
                auth_provider=provider,
                frontend_dist=dist,
                catalog_source=YamlConfig(unrooted_cfg),
                catalog_cache=tmp_path / "ui_cache",
                evidence_store=ro_store_2,
            )
            orig_run_fn = ro_store_2.run
            with monkeypatch.context() as mp:
                mp.setattr(
                    ro_store_2,
                    "run",
                    lambda rid: (
                        {**orig_run_fn(rid), "pinned_bundle": f"file://{host_secret_dir}"}
                        if rid == q1_fast and orig_run_fn(rid)
                        else orig_run_fn(rid)
                    ),
                )
                async with httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=unrooted_app), base_url="http://test"
                ) as uc:
                    assert (
                        await uc.post("/auth/login", json={"username": "alice", "password": "secret"})
                    ).status_code == 200
                    u_runs = (await uc.get("/api/v1/evals/runs")).json()["runs"]
                    u_fast = next(r for r in u_runs if r["run_id"] == q1_fast)
                    assert u_fast["output"] != "HOST_FILE_SECRET"

            # Additional edge coverage for web_guard, app, evidence_api, jobs_api, worker and eval_api
            from provevi import Experiment, write_experiment
            from provui.eval_api import _canon_no_sel, _read_payload_json
            from provui.worker import _assert_sweep_confined, _execute_judge_job

            # _canon_no_sel UriError fallback
            assert _canon_no_sel("  not a valid uri://%78?q=1/ ") == "not a valid uri://x"
            # _read_payload_json local fallback & non-JSON text
            assert _read_payload_json(ro_store_2, None, q1_fast, "0" * 64, catalog=None) is None
            with monkeypatch.context() as mp:
                mp.setattr("provui.eval_api.read_bundle_file", lambda *_a, **_kw: b"plain-not-json")
                assert _read_payload_json(ro_store_2, None, q1_fast, "0" * 64, catalog=cat) == "plain-not-json"

            # web_guard _run_resources with experiment_id and app_uri + app.py /./api reserved prefix
            exp_cfg_doc = {
                **cfg_doc,
                "schemes": {
                    **cfg_doc["schemes"],
                    "experiment": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "s3-wb://wb-5c1/experiments/{org}/{domain}/{env}/{path}",
                    },
                    "model": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "s3-wb://wb-5c1/models/{org}/{domain}/{env}/{path}",
                    },
                    "prompt": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "s3-wb://wb-5c1/prompts/{org}/{domain}/{env}/{path}",
                    },
                },
            }
            exp_uri2 = "experiment://acme/eval/dev/covproj/cov"
            proj_uri2 = "project://acme/eval/dev/covproj"
            exp_cfg_doc["projects"] = {proj_uri2: {"kind": "agent", "description": "d", "default_experiment": exp_uri2}}
            cat2 = Catalog(exp_cfg_doc, cache_root=tmp_path / "cache2")
            fs2 = cat2.fs(register=False)
            write_experiment(
                cat2,
                exp_uri2,
                Experiment(kind="agent-eval", description="d", inputs=(), metrics=("a",), project=proj_uri2),
                "e",
            )
            with fs2.transaction(commit_folder="model://acme/eval/dev/openai/m1", message="m"):
                fs2.pipe(
                    "model://acme/eval/dev/openai/m1/model.yaml",
                    yaml.safe_dump({"provider": "openai", "pinned_model_id": "gpt-4o-mini"}).encode(),
                )
            with fs2.transaction(commit_folder="prompt://acme/eval/dev/p", message="p"):
                fs2.pipe("prompt://acme/eval/dev/p/q.md", b"Hello from prompt.")
            cov_run = await SingleRunExecutor(
                AgentSpec(
                    name="cov-agent",
                    backend="litellm",
                    model="model://acme/eval/dev/openai/m1",
                    prompt="prompt://acme/eval/dev/p/q.md",
                    settings={"mock_response": "Cov reply"},
                ),
                catalog=cat2,
                org="acme",
                domain="eval",
                env="dev",
                actor="alice@example.com",
                project=proj_uri2,
                experiment=exp_uri2,
                store=store,
                runs_root=runs_root,
                bundle_scheme="run",
                mode="lenient",
            ).execute()
            # Also add a child run under q1_fast and pairwise b / tie votes to cover all branches in eval_api
            child_j = await SingleRunExecutor(
                AgentSpec(
                    name="child-judge",
                    backend="litellm",
                    model="openai/gpt-4o-mini",
                    prompt="Child judge",
                    settings={"mock_response": "ok"},
                ),
                catalog=cat2,
                org="acme",
                domain="eval",
                env="dev",
                actor="alice@example.com",
                project=proj_uri2,
                experiment=exp_uri2,
                parent_run=q1_fast,
                store=store,
                runs_root=runs_root,
                bundle_scheme="run",
                mode="lenient",
            ).execute()
            store.record_pairwise(
                run_a=q1_fast, run_b=q1_pro, winner="b", question_key="q1", created_by="alice@example.com"
            )
            store.record_pairwise(
                run_a=q1_fast, run_b=q1_pro, winner="tie", question_key="q1", created_by="alice@example.com"
            )
            # Also record a same-setup pairwise vote so win_matrix skips sa == sb cleanly
            q2_fast = next(c.run_id for c in res.cells if c.setup == "fast" and c.question == "q2")
            store.record_pairwise(
                run_a=q1_fast, run_b=q2_fast, winner="a", question_key="q1", created_by="alice@example.com"
            )
            # Record an assessment pointing to a missing judge_run_id (covers judge-trace missing skip)
            store.record_assessment(
                target_kind="run",
                target_id=q1_fast,
                name="ghost_judge",
                value=1.0,
                source="judge",
                created_by="ghost",
                metadata={"judge_run_id": "run-20990101T000000Z-deadbeef"},
            )
            # Record one synthetic cached/reasoning model_called event in a fresh run to cover token/cache accumulators
            from provevi import EvidenceEvent

            tok_dir = runs_root / "run-20261207T000001Z-cafebabe" / "evidence"
            tw = store.open_run("run-20261207T000001Z-cafebabe", tok_dir)
            tw.append(
                EvidenceEvent(
                    run_id="run-20261207T000001Z-cafebabe",
                    seq=0,
                    time="2026-12-07T00:00:01Z",
                    type="run_created",
                    component="provrun",
                    actor="alice@example.com",
                    data={"org": "acme", "domain": "eval", "env": "dev", "agent": "tok-a", "spec": {"prompt": "tok"}},
                ).line()
            )
            tw.append(
                EvidenceEvent(
                    run_id="run-20261207T000001Z-cafebabe",
                    seq=1,
                    time="2026-12-07T00:00:02Z",
                    type="model_called",
                    component="LiteLLMBackend",
                    actor="alice@example.com",
                    data={
                        "model": "openai/gpt-4o-mini",
                        "input_tokens": 100,
                        "output_tokens": 20,
                        "cached_tokens": 40,
                        "reasoning_tokens": 10,
                        "cost_usd": 0.001,
                        "saved_cache_cost_usd": 0.0002,
                    },
                ).line()
            )
            tw.append(
                EvidenceEvent(
                    run_id="run-20261207T000001Z-cafebabe",
                    seq=2,
                    time="2026-12-07T00:00:03Z",
                    type="run_completed",
                    component="provrun",
                    actor="alice@example.com",
                    data={},
                ).line()
            )
            tw.seal({"run_id": "run-20261207T000001Z-cafebabe", "complete": True})
            ro_store_3 = SqliteStore(db_path, create=False)
            wg_reqs = resolve_web_route_requirements(f"/runs/{cov_run.run_id}", store=ro_store_3)
            assert ("evidence.read", exp_uri2) in wg_reqs and ("evidence.read", proj_uri2) in wg_reqs

            # Update cfg_file with extra schemes + unrooted file store to test confinement branches
            cfg_file2 = tmp_path / "provcat2.yaml"
            cfg_file2.write_text(yaml.safe_dump(exp_cfg_doc), encoding="utf-8")
            sup2 = JobSupervisor(
                SqliteExecutionStore(tmp_path / "cov_executions.db"),
                work_dir=tmp_path / "cov_work",
                evidence_db=db_path,
                runs_root=runs_root,
                catalog_config=str(cfg_file2),
                catalog_cache=tmp_path / "ui_cache",
            )
            cov_app = create_app(
                auth_provider=provider,
                frontend_dist=dist,
                catalog_source=YamlConfig(cfg_file2),
                catalog_cache=tmp_path / "ui_cache",
                evidence_store=ro_store_3,
                job_supervisor=sup2,
            )
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=cov_app), base_url="http://test") as cc:
                assert (
                    await cc.post("/auth/login", json={"username": "alice", "password": "secret"})
                ).status_code == 200
                # app.py normalized reserved prefix -> 404 (use %2e so httpx does not collapse before FastAPI)
                assert (await cc.get("/%2e/api/v1/doesnotexist")).status_code == 404
                # evidence_api catalog-first payload fetch (both ok and tampered SHA -> 400) + missing output -> 404
                ev_ws = (await cc.get(f"/api/v1/evidence/runs/{q1_fast}")).json()
                p_sha = next(e["payload"] for e in ev_ws["events"] if e["payload"])
                assert (await cc.get(f"/api/v1/evidence/runs/{q1_fast}/payloads/{p_sha}")).status_code == 200
                with monkeypatch.context() as mp:
                    mp.setattr("provui.evidence_api.read_bundle_file", lambda *_a, **_kw: b"tampered-bytes")
                    assert (await cc.get(f"/api/v1/evidence/runs/{q1_fast}/payloads/{p_sha}")).status_code == 400
                with monkeypatch.context() as mp:
                    mp.setattr("provui.evidence_api.read_bundle_file", lambda *_a, **_kw: None)
                    assert (await cc.get(f"/api/v1/evidence/runs/{q1_fast}/outputs/response.txt")).status_code == 404

                # eval_api: unknown run trace & judge-trace -> 404; child judge trace included
                assert (await cc.get("/api/v1/evals/runs/run-20990101T000000Z-00000000/trace")).status_code == 404
                assert (await cc.get("/api/v1/evals/runs/run-20990101T000000Z-00000000/judge-trace")).status_code == 404
                jt_child = (await cc.get(f"/api/v1/evals/runs/{q1_fast}/judge-trace")).json()
                assert any(t["run_id"] == child_j.run_id for t in jt_child["judge_traces"])
                # list_eval_runs multi-axis filters + list_eval_traces limit & model filter
                assert (await cc.get("/api/v1/evals/runs", params={"model": "openai/gpt-4o-mini"})).status_code == 200
                assert (await cc.get("/api/v1/evals/runs", params={"input": "filing.txt"})).status_code == 200
                assert (await cc.get("/api/v1/evals/runs", params={"status": "failed"})).json()["total"] == 0
                assert (await cc.get("/api/v1/evals/runs", params={"judge": "nonexistent"})).json()["total"] == 0
                assert (await cc.get("/api/v1/evals/runs", params={"verdict": "nonexistent"})).json()["total"] == 0
                assert (await cc.get("/api/v1/evals/runs", params={"disagree": "false"})).status_code == 200
                assert len((await cc.get("/api/v1/evals/traces", params={"limit": 1})).json()["traces"]) == 1
                assert (
                    await cc.get("/api/v1/evals/traces", params={"model": "anthropic/claude-sonnet-4"})
                ).status_code == 200

                # lint_sweep branches: bad YAML, non-dict YAML, string models, setup models/skills, question inputs dict
                assert (await cc.post("/api/v1/evals/lint", json={"sweep_yaml": "a: ["})).json()["ok"] is False
                assert (await cc.post("/api/v1/evals/lint", json={"sweep_yaml": "- list_not_dict"})).json()[
                    "ok"
                ] is False
                l_rich = await cc.post(
                    "/api/v1/evals/lint",
                    json={
                        "sweep": {
                            "run": {"org": "acme", "domain": "eval", "env": "dev"},
                            "experiment": exp_uri2,
                            "models": "model://acme/eval/dev/openai/m1",
                            "setups": [
                                "not-a-dict",
                                {
                                    "name": "s1",
                                    "backend": "litellm",
                                    "models": ["model://acme/eval/dev/openai/m1"],
                                    "skills": ["skill://acme/eval/dev/sk1"],
                                },
                            ],
                            "questions": [
                                "not-a-dict",
                                {
                                    "id": "q1",
                                    "prompt": "prompt://acme/eval/dev/p/q.md",
                                    "inputs": [{"uri": doc_pin, "name": "f.txt"}],
                                },
                            ],
                        },
                        "check_catalog": True,
                    },
                )
                assert l_rich.status_code == 200

                # enqueue_sweep with prompt:// and instructions URI + enqueue_judge with prompt:// instructions
                sw_ok = await cc.post(
                    "/api/v1/evals/sweeps",
                    json={
                        "sweep": {
                            "run": {"org": "acme", "domain": "eval", "env": "dev"},
                            "setups": [
                                {
                                    "name": "s1",
                                    "backend": "litellm",
                                    "model": "model://acme/eval/dev/openai/m1",
                                    "instructions": "prompt://acme/eval/dev/p/q.md",
                                }
                            ],
                            "questions": [
                                {
                                    "id": "q1",
                                    "prompt": "prompt://acme/eval/dev/p/q.md",
                                    "instructions": "prompt://acme/eval/dev/p/q.md",
                                }
                            ],
                        }
                    },
                )
                assert sw_ok.status_code == 202
                jd_ok = await cc.post(
                    "/api/v1/evals/judges",
                    json={
                        "run_ids": [q1_fast],
                        "metric_name": "m_uri",
                        "mode": "llm",
                        "model": "model://acme/eval/dev/openai/m1",
                        "instructions": "prompt://acme/eval/dev/p/q.md",
                    },
                )
                assert jd_ok.status_code == 202

            # Confinement errors on unrooted file:// in jobs_api, eval_api and worker
            unr_doc = {
                "stores": {"rawfile": {"driver": "file"}},
                "schemes": {
                    "project": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "rawfile:///projects/{path}",
                    },
                    "model": {"parts": ["org", "domain", "env"], "rest": "path", "target": "rawfile:///models/{path}"},
                },
            }
            unr_file = tmp_path / "unr.yaml"
            unr_file.write_text(yaml.safe_dump(unr_doc), encoding="utf-8")
            unr_sup = JobSupervisor(
                SqliteExecutionStore(tmp_path / "unr_executions.db"),
                work_dir=tmp_path / "unr_work",
                evidence_db=db_path,
                runs_root=runs_root,
                catalog_config=str(unr_file),
                catalog_cache=tmp_path / "ui_cache",
            )
            unr_app = create_app(
                auth_provider=provider,
                frontend_dist=dist,
                catalog_source=YamlConfig(unr_file),
                catalog_cache=tmp_path / "ui_cache",
                evidence_store=ro_store_3,
                job_supervisor=unr_sup,
            )
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=unr_app), base_url="http://test") as uac:
                assert (
                    await uac.post("/auth/login", json={"username": "alice", "password": "secret"})
                ).status_code == 200
                assert (
                    await uac.post(
                        "/api/v1/runs",
                        json={
                            "run": {"org": "acme", "domain": "eval", "env": "dev"},
                            "project": "project://acme/eval/dev/bad",
                            "agent": {"name": "a", "backend": "litellm", "model": "openai/gpt-4o-mini", "prompt": "hi"},
                            "dry_run": True,
                        },
                    )
                ).status_code == 403
                assert (
                    await uac.post(
                        "/api/v1/evals/sweeps",
                        json={
                            "sweep": {
                                "run": {"org": "acme", "domain": "eval", "env": "dev"},
                                "project": "project://acme/eval/dev/bad",
                                "setups": [{"name": "s", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
                                "questions": [{"id": "q1", "prompt": "hi"}],
                            }
                        },
                    )
                ).status_code == 403
                assert (
                    await uac.post(
                        "/api/v1/evals/judges",
                        json={
                            "run_ids": [q1_fast],
                            "metric_name": "m_bad",
                            "mode": "llm",
                            "model": "model://acme/eval/dev/openai/bad",
                        },
                    )
                ).status_code == 403

            # worker._assert_sweep_confined & _execute_judge_job confinement branch
            import argparse
            import json

            _assert_sweep_confined(
                cat2,
                SweepSpec.from_dict(
                    {
                        "run": {"org": "acme", "domain": "eval", "env": "dev", "actor": "a@b.c"},
                        "setups": [
                            {
                                "name": "s",
                                "backend": "litellm",
                                "model": "model://acme/eval/dev/openai/m1",
                                "instructions": "prompt://acme/eval/dev/p/q.md",
                            }
                        ],
                        "questions": [
                            {
                                "id": "q1",
                                "prompt": "prompt://acme/eval/dev/p/q.md",
                                "instructions": "prompt://acme/eval/dev/p/q.md",
                            }
                        ],
                    }
                ),
            )
            exec_store_w = SqliteExecutionStore(tmp_path / "w_executions.db")
            eid_w = new_execution_id()
            exec_store_w.upsert(
                ExecutionHandle(
                    execution_id=eid_w,
                    kind="judge_pass",
                    orchestrator_name="local_process",
                    topology="subprocess",
                    status="queued",
                    requested_by="a@b.c",
                )
            )
            spec_p = tmp_path / "w_spec.json"
            spec_p.write_text(
                json.dumps(
                    {
                        "mode": "llm",
                        "metric_name": "m",
                        "rubric": "r",
                        "run_ids": [q1_fast],
                        "model": "model://acme/eval/dev/openai/bad",
                        "backend": "litellm",
                    }
                ),
                encoding="utf-8",
            )
            rc_w = await _execute_judge_job(
                argparse.Namespace(
                    execution_id=eid_w,
                    executions_db=str(tmp_path / "w_executions.db"),
                    stream_file=str(tmp_path / "w_stream.jsonl"),
                    spec_file=str(spec_p),
                    evidence_db=str(db_path),
                    runs_root=str(runs_root),
                    catalog_config=str(unr_file),
                    catalog_cache=str(tmp_path / "ui_cache"),
                )
            )
            assert rc_w == 1
    finally:
        server.stop()


@pytest.mark.anyio
async def test_scoped_asset_and_deep_link_web_guard(tmp_path: Path) -> None:
    """Verify app- and experiment-scoped prompts/skills/answers and rooted /data deep links."""
    # Project-scoped prompts, skills, answers (path + subpath + query param)
    assert resolve_web_route_requirements("/projects/acme/risk/prod/rev/prompts") == [
        ("catalog.read", "project://acme/risk/prod/rev"),
        ("catalog.read", "prompt://acme/risk/prod/rev"),
    ]
    assert resolve_web_route_requirements("/projects/acme/risk/prod/rev/prompts/system") == [
        ("catalog.read", "project://acme/risk/prod/rev"),
        ("catalog.read", "prompt://acme/risk/prod/rev/system"),
    ]
    assert resolve_web_route_requirements("/projects/acme/risk/prod/rev/skills/verify") == [
        ("catalog.read", "project://acme/risk/prod/rev"),
        ("catalog.read", "skill://acme/risk/prod/rev/verify"),
    ]
    assert resolve_web_route_requirements("/projects/acme/risk/prod/rev/answers") == [
        ("catalog.read", "project://acme/risk/prod/rev"),
        ("catalog.read", "answer://acme/risk/prod/rev"),
    ]
    assert resolve_web_route_requirements("/projects/acme/risk/prod/rev", {"tab": "prompts/user"}) == [
        ("catalog.read", "project://acme/risk/prod/rev"),
        ("catalog.read", "prompt://acme/risk/prod/rev/user"),
    ]

    # Experiment-scoped prompts, skills, answers under /evaluations and /experiments
    assert resolve_web_route_requirements("/evaluations/acme/risk/dev/credit/qa/prompts") == [
        ("catalog.read", "experiment://acme/risk/dev/credit/qa"),
        ("catalog.read", "prompt://acme/risk/dev/credit/qa"),
    ]
    assert resolve_web_route_requirements("/evaluations/acme/risk/dev/credit/qa/prompts/system") == [
        ("catalog.read", "experiment://acme/risk/dev/credit/qa"),
        ("catalog.read", "prompt://acme/risk/dev/credit/qa/system"),
    ]
    assert resolve_web_route_requirements("/evaluations/acme/risk/dev/credit/qa/skills/verify") == [
        ("catalog.read", "experiment://acme/risk/dev/credit/qa"),
        ("catalog.read", "skill://acme/risk/dev/credit/qa/verify"),
    ]
    assert resolve_web_route_requirements("/evaluations/acme/risk/dev/credit/qa/answers/q1") == [
        ("catalog.read", "experiment://acme/risk/dev/credit/qa"),
        ("catalog.read", "answer://acme/risk/dev/credit/qa/q1"),
    ]
    # Query ?run= must not override a scoped /prompts or ?tab=prompts check (MF-3)
    assert resolve_web_route_requirements("/evaluations/acme/risk/dev/credit/qa/prompts", {"run": "run-1"}) == [
        ("catalog.read", "experiment://acme/risk/dev/credit/qa"),
        ("catalog.read", "prompt://acme/risk/dev/credit/qa"),
    ]
    assert resolve_web_route_requirements(
        "/evaluations/acme/risk/dev/credit/qa", {"tab": "prompts", "run": "run-1"}
    ) == [
        ("catalog.read", "experiment://acme/risk/dev/credit/qa"),
        ("catalog.read", "prompt://acme/risk/dev/credit/qa"),
    ]
    assert resolve_web_route_requirements(
        "/evaluations",
        {"experiment": "experiment://acme/risk/dev/credit/qa", "tab": "prompts", "run": "run-1"},
    ) == [
        ("catalog.read", "experiment://acme/risk/dev/credit/qa"),
        ("catalog.read", "prompt://acme/risk/dev/credit/qa"),
    ]
    assert resolve_web_route_requirements("/evaluations/prompts", {"run": "run-1"}) == [("catalog.read", "*")]

    # Percent-encoding, encoded %3F/%23, and partial URIs (MF-5)
    assert resolve_web_route_requirements("/data/dataset/acme/eval/dev/my%20file.txt") == [
        ("catalog.read", "dataset://acme/eval/dev/my%20file.txt")
    ]
    assert resolve_web_route_requirements("/data/dataset/acme/eval/dev/pub%3F/secret.txt") == [
        ("catalog.read", "dataset://acme/eval/dev/pub%3F/secret.txt")
    ]
    assert resolve_web_route_requirements("/data/files", {"root": "1"}) == [("catalog.read", "files:///")]
    assert resolve_web_route_requirements("/apps/acme/risk/prod") == [("catalog.read", "app://acme/risk/prod")]
    assert resolve_web_route_requirements("/experiments/acme/risk/dev/proj") == [
        ("run.read", "experiment://acme/risk/dev/proj")
    ]
    assert resolve_web_route_requirements("/prompts/acme/eval/dev") == [("catalog.read", "prompt://acme/eval/dev")]
    # Query-param form & unscoped form
    assert resolve_web_route_requirements(
        "/evaluations",
        {"experiment": "experiment://acme/risk/dev/credit/qa", "tab": "prompts/system"},
    ) == [
        ("catalog.read", "experiment://acme/risk/dev/credit/qa"),
        ("catalog.read", "prompt://acme/risk/dev/credit/qa/system"),
    ]
    assert resolve_web_route_requirements("/evaluations/prompts") == [("catalog.read", "*")]
    assert resolve_web_route_requirements("/evaluations/acme/risk/dev/credit/qa", {"tab": "skills"}) == [
        ("catalog.read", "experiment://acme/risk/dev/credit/qa"),
        ("catalog.read", "skill://acme/risk/dev/credit/qa"),
    ]
    assert resolve_web_route_requirements("/experiments/acme/risk/dev/credit/qa/prompts/system") == [
        ("run.read", "experiment://acme/risk/dev/credit/qa"),
        ("catalog.read", "prompt://acme/risk/dev/credit/qa/system"),
    ]

    # Rooted /data/{scheme}/{tail}?root=1 produces triple slash (FU-R4-3)
    assert resolve_web_route_requirements("/data/files/srv/demo/a.txt", {"root": "1"}) == [
        ("catalog.read", "files:///srv/demo/a.txt")
    ]
    assert resolve_web_route_requirements("/data/dataset/acme/eval/dev/a.txt", {"tab": "implementation"}) == [
        ("catalog.read", "dataset://acme/eval/dev/a.txt")
    ]

    # Deep-linked sub-tabs across /runs, /audit and /systems
    for rtab in ("overview", "events", "spans", "access", "io", "telemetry", "replay"):
        assert ("evidence.read", "run://run-1") in resolve_web_route_requirements(f"/runs/run-1/{rtab}")
    for atab in ("runs", "jobs", "agents"):
        assert resolve_web_route_requirements(f"/audit/{atab}") == [("evidence.read", "*")]
    for stab in ("stores", "schemes", "entries", "stages", "files", "policies"):
        assert resolve_web_route_requirements(f"/systems/{stab}") == [("admin.config", "*")]

    # End-to-end HTTP guard check: denying scoped prompt:// blocks /prompts while keeping overview 200
    users = tmp_path / "users.yaml"
    add_user(
        users,
        user_id="alice",
        actor="alice@example.com",
        display_name="Alice",
        org="acme",
        roles=["researcher"],
        password="secret",
    )
    dist = tmp_path / "dist"
    (dist / "assets").mkdir(parents=True)
    (dist / "index.html").write_text("<html><body>MahaCata SPA</body></html>", encoding="utf-8")

    broker = SelectiveDenyBroker(
        denied=[
            ("catalog.read", "prompt://acme/risk/prod/rev"),
            ("catalog.read", "skill://acme/risk/dev/credit/qa"),
            ("catalog.read", "files:///srv/secret"),
            ("catalog.read", "dataset://acme/eval/dev/pub%3F/secret.txt"),
            ("catalog.read", "dataset://acme/eval/dev/100%253F.txt"),
            ("admin.config", "*"),
        ]
    )
    app = create_app(
        auth_provider=PasswordFileAuthProvider(users, SECRET),
        broker=broker,
        frontend_dist=dist,
    )
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        assert (await client.post("/auth/login", json={"username": "alice", "password": "secret"})).status_code == 200
        # Project overview permitted, project-scoped prompts denied
        assert (await client.get("/projects/acme/risk/prod/rev", headers={"Accept": "text/html"})).status_code == 200
        assert (
            await client.get("/projects/acme/risk/prod/rev/prompts", headers={"Accept": "text/html"})
        ).status_code == 403
        assert (
            await client.get("/projects/acme/risk/prod/rev/prompts/system", headers={"Accept": "text/html"})
        ).status_code == 403
        assert (
            await client.get("/projects/acme/risk/prod/rev/skills", headers={"Accept": "text/html"})
        ).status_code == 200
        # Experiment overview permitted, experiment-scoped skills denied
        assert (
            await client.get("/evaluations/acme/risk/dev/credit/qa/info", headers={"Accept": "text/html"})
        ).status_code == 200
        assert (
            await client.get("/evaluations/acme/risk/dev/credit/qa/skills", headers={"Accept": "text/html"})
        ).status_code == 403
        # Rooted files:///srv/secret and %3F-containing URI denied (no truncation in guard_web_request)
        assert (
            await client.get("/data/files/srv/secret/key.txt?root=1", headers={"Accept": "text/html"})
        ).status_code == 403
        assert (
            await client.get("/data/dataset/acme/eval/dev/pub%3F/secret.txt", headers={"Accept": "text/html"})
        ).status_code == 403
        # Double percent-encoded dot segments and %253F must NOT double-decode (R2-MF-1)
        assert (
            await client.get("/projects/acme/risk/prod/rev/prompts/%252e%252e/skills", headers={"Accept": "text/html"})
        ).status_code == 403
        assert (await client.get("/systems/%252e%252e/apps", headers={"Accept": "text/html"})).status_code == 403
        assert (
            await client.get("/data/dataset/acme/eval/dev/100%253F.txt", headers={"Accept": "text/html"})
        ).status_code == 403
        # Single- and double-encoded NUL bytes must not 500-crash spa_fallback or guard_web_request
        assert (await client.get("/apps/%00", headers={"Accept": "text/html"})).status_code == 404
        assert (await client.get("/apps/%2500", headers={"Accept": "text/html"})).status_code == 200

    # Unit coverage for request_canonical_segments (root_path, synthetic scope without raw_path, NUL guard)
    from starlette.requests import Request

    req_root = Request(
        {"type": "http", "path": "/apps", "raw_path": b"/ui/apps/acme", "root_path": "/ui", "headers": []}
    )
    assert request_canonical_segments(req_root) == ["apps", "acme"]
    req_no_raw = Request({"type": "http", "path": "/systems/../apps", "headers": []})
    assert request_canonical_segments(req_no_raw) == ["apps"]
    req_nul = Request({"type": "http", "path": "/apps/\x00", "raw_path": b"/apps/%00", "headers": []})
    nul_resp = await guard_web_request(req_nul)
    assert nul_resp is not None and nul_resp.status_code == 404
