"""Tests for Stage 3 noun APIs (projects/runs, experiments, compare, runs, verify) and seed_demo."""

from __future__ import annotations

import asyncio
import shutil
from pathlib import Path

import httpx
import pytest
from moto.server import ThreadedMotoServer

from provcat import EmptyConfig, YamlConfig
from provevi import SqliteStore
from provrun.access import Grant
from provui import PasswordFileAuthProvider, add_user, create_app, seed_demo
from provui.broker import ActionRequest, AllowAllBroker
from provui.cli import main as provu_main
from provui.errors import ProvuiError
from provui.noun_api import _compatibility_basis, _exp_uri_resource, _load_sanitized_runs, _project_uri_resource


def _make_auth(tmp_path: Path) -> tuple[PasswordFileAuthProvider, dict[str, str]]:
    users_file = tmp_path / "users.yaml"
    rec = add_user(
        users_file,
        user_id="alice",
        actor="alice@example.com",
        display_name="Alice Researcher",
        org="acme",
        roles=["researcher", "systems", "compliance"],
        password="correct-horse-battery-staple",
    )
    provider = PasswordFileAuthProvider(users_file=users_file, session_secret="s" * 32)
    token = provider.issue_bearer_token(rec.principal)
    return provider, {"Authorization": f"Bearer {token}"}


def test_seed_demo_noun_apis_and_spa_fallback(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys) -> None:
    server = ThreadedMotoServer(ip_address="127.0.0.1", port=0)
    server.start()
    try:
        host, port = server.get_host_and_port()
        endpoint = f"http://{host}:{port}"
        httpx.post(f"{endpoint}/moto-api/reset", timeout=5.0)

        # Empty s3_endpoint is rejected.
        with pytest.raises(ProvuiError, match="s3_endpoint is required"):
            seed_demo(tmp_path / "bad-demo", s3_endpoint="  ")

        # Run provu seed-demo CLI end-to-end against real versioned S3 (moto_server).
        demo_dir = tmp_path / "demo"
        rc = provu_main(
            ["seed-demo", "--dir", str(demo_dir), "--s3-endpoint", endpoint, "--org", "acme", "--env", "dev"]
        )
        assert rc == 0
        cli_out = capsys.readouterr().out
        assert "verified runs" in cli_out

        # Re-seeding over an existing directory cleanly resets evidence.db + WAL/SHM side files.
        (demo_dir / "evidence.db-wal").write_bytes(b"")
        (demo_dir / "evidence.db-shm").write_bytes(b"")
        summary = seed_demo(demo_dir, s3_endpoint=endpoint, org="acme", env="dev")
        assert summary["verified_count"] == 7
        assert "apps" not in summary
        assert len(summary["projects"]) == 11
        assert len(summary["profiles"]) == 2
        assert len(summary["experiments"]) == 7

        monkeypatch.setenv("AWS_ACCESS_KEY_ID", "demo")
        monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "demo")
        monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")

        # Build FastAPI app with seeded catalog, seeded SQLite store and a minimal dist folder.
        dist_dir = tmp_path / "dist"
        dist_dir.mkdir()
        (dist_dir / "index.html").write_text("<html><body>MahaCata UI</body></html>", encoding="utf-8")

        provider, headers = _make_auth(tmp_path)
        source = YamlConfig(Path(summary["catalog"]), writable=True)
        store = SqliteStore(Path(summary["evidence_db"]), create=False)
        app = create_app(
            auth_provider=provider,
            catalog_source=source,
            catalog_cache=Path(summary["cache_root"]),
            evidence_store=store,
            frontend_dist=dist_dir,
        )
        unconfigured_app = create_app(auth_provider=provider, catalog_source=EmptyConfig(), evidence_store=None)

        async def _check_http() -> None:
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=unconfigured_app), base_url="http://test"
            ) as uclient:
                r_proj_runs = await uclient.get(
                    "/api/v1/projects/runs?uri=project://acme/risk/dev/revenue-assistant", headers=headers
                )
                assert r_proj_runs.status_code == 200 and r_proj_runs.json()["configured"] is False
                # Retired legacy /api/v1/apps* routes return 404.
                assert (
                    await uclient.get(
                        "/api/v1/apps/runs?uri=project://acme/risk/dev/revenue-assistant", headers=headers
                    )
                ).status_code == 404
                assert (await uclient.get("/api/v1/apps", headers=headers)).status_code == 404
                r_exps = await uclient.get("/api/v1/experiments", headers=headers)
                assert r_exps.status_code == 200 and r_exps.json()["configured"] is False
                assert (
                    await uclient.get(
                        "/api/v1/experiments/show?uri=experiment://acme/risk/dev/revenue-assistant/baseline",
                        headers=headers,
                    )
                ).status_code == 404
                assert (
                    await uclient.get(
                        "/api/v1/experiments/compare?uris=experiment://acme/risk/dev/revenue-assistant/baseline",
                        headers=headers,
                    )
                ).status_code == 404
                r_runs = await uclient.get("/api/v1/runs", headers=headers)
                assert r_runs.status_code == 200 and r_runs.json()["configured"] is False
                assert (await uclient.get("/api/v1/runs/run-001", headers=headers)).status_code == 404
                assert (await uclient.post("/api/v1/evidence/runs/run-001/verify", headers=headers)).status_code == 404
                # Retired duplicate /api/v1/runs/{run_id}/verify returns 404.
                assert (await uclient.post("/api/v1/runs/run-001/verify", headers=headers)).status_code == 404

            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                # SPA fallback serves index.html for all noun paths; unknown /api/v1 returns 404.
                for spa_path in (
                    "/apps",
                    "/apps/acme/risk/dev/revenue-assistant",
                    "/experiments",
                    "/experiments/compare",
                    "/data/data/acme/demo/dev/reports/revenue-q4.txt",
                    "/runs/run-001",
                    "/audit",
                    "/systems",
                ):
                    spa_resp = await client.get(spa_path, headers=headers)
                    assert spa_resp.status_code == 200 and "MahaCata UI" in spa_resp.text
                assert (await client.get("/api/v1/unknown-route", headers=headers)).status_code == 404

                # GET /api/v1/catalog/items excludes app://, experiment:// and run:// schemes by default.
                items_resp = await client.get("/api/v1/catalog/items", headers=headers)
                assert items_resp.status_code == 200
                item_schemes = {i["scheme"] for i in items_resp.json()["items"]}
                assert "data" in item_schemes
                assert not (item_schemes & {"app", "experiment", "run"})

                # GET /api/v1/projects/runs returns experiments and runs without leaking folder paths.
                proj_runs = await client.get(
                    "/api/v1/projects/runs?uri=project://acme/risk/dev/revenue-assistant", headers=headers
                )
                assert proj_runs.status_code == 200
                ar_body = proj_runs.json()
                assert ar_body["configured"] is True
                assert len(ar_body["experiments"]) == 3
                assert len(ar_body["runs"]) == 4
                assert all("folder" not in r for r in ar_body["runs"])

                # GET /api/v1/experiments returns all 7 seeded experiments (6 with runs + 1 zero-run catalog).
                exps_all = await client.get("/api/v1/experiments", headers=headers)
                assert exps_all.status_code == 200
                exps_body = exps_all.json()
                assert exps_body["types"] == ["revenue-qa", "tour", "tutorial"]
                assert len(exps_body["experiments"]) == 7
                zero_run_exps = [e for e in exps_body["experiments"] if e["runs"] == 0]
                assert len(zero_run_exps) == 1 and zero_run_exps[0]["uri"].endswith("/credit-qa/baseline")

                exps_tut = await client.get("/api/v1/experiments?type=tutorial", headers=headers)
                assert exps_tut.status_code == 200
                assert len(exps_tut.json()["experiments"]) == 2

                exps_proj = await client.get(
                    "/api/v1/experiments?project=project://acme/risk/dev/revenue-assistant", headers=headers
                )
                assert exps_proj.status_code == 200
                assert len(exps_proj.json()["experiments"]) == 3

                # GET /api/v1/experiments/show returns live manifest, versions, runs and comparable experiments.
                base_uri = "experiment://acme/risk/dev/revenue-assistant/baseline"
                canary_uri = "experiment://acme/risk/dev/revenue-assistant/canary-v2"
                eval_uri = "experiment://acme/risk/dev/revenue-assistant/offline-eval"
                tut_uri = "experiment://acme/tours/dev/provrun-tutorial/tutorial"
                tut2_uri = "experiment://acme/tours/dev/provevi-tutorial/tutorial"
                show_exp = await client.get(f"/api/v1/experiments/show?uri={base_uri}", headers=headers)
                assert show_exp.status_code == 200
                se_body = show_exp.json()
                assert se_body["experiment"]["project"] == "project://acme/risk/dev/revenue-assistant"
                assert se_body["experiment"]["type"] == "revenue-qa"
                assert se_body["experiment"]["manifest"]["kind"] == "agent-eval"
                assert len(se_body["versions"]) == 1
                assert len(se_body["runs"]) == 2
                comp_uris = {c["uri"] for c in se_body["comparable"]}
                assert comp_uris == {canary_uri, eval_uri}
                # Missing experiment and empty URI handling.
                assert (
                    await client.get(
                        "/api/v1/experiments/show?uri=experiment://acme/risk/dev/x/missing", headers=headers
                    )
                ).status_code == 404
                assert (
                    await client.get("/api/v1/experiments/show?uri=acme/risk/dev/x/missing", headers=headers)
                ).status_code == 404
                assert (await client.get("/api/v1/experiments/show?uri=%20%20", headers=headers)).status_code == 400
                assert (
                    await client.get(
                        "/api/v1/experiments/show", params={"uri": "experiment://acme/bad#frag"}, headers=headers
                    )
                ).status_code == 400
                assert (await client.get("/api/v1/projects/runs?uri=not-a-project", headers=headers)).status_code == 400

                # GET /api/v1/experiments/compare enforces compatibility across apps and types.
                cmp_app_type = await client.get(
                    f"/api/v1/experiments/compare?uris={base_uri}&uris={canary_uri}", headers=headers
                )
                assert cmp_app_type.status_code == 200
                assert cmp_app_type.json()["compatibility"] == "same_project_and_type"
                assert len(cmp_app_type.json()["runs"]) == 3

                cmp_type = await client.get(
                    f"/api/v1/experiments/compare?uris={tut_uri}&uris={tut2_uri}", headers=headers
                )
                assert cmp_type.status_code == 200
                assert cmp_type.json()["compatibility"] == "same_type"
                assert len(cmp_type.json()["runs"]) == 2

                cmp_single = await client.get(f"/api/v1/experiments/compare?uris={base_uri}", headers=headers)
                assert cmp_single.status_code == 200 and cmp_single.json()["compatibility"] == "same_experiment"

                # Incompatible experiments (revenue-qa vs tutorial) are rejected with HTTP 400!
                cmp_bad = await client.get(
                    f"/api/v1/experiments/compare?uris={base_uri}&uris={tut_uri}", headers=headers
                )
                assert cmp_bad.status_code == 400 and "not compatible" in cmp_bad.json()["detail"]

                # Missing experiment in compare -> 404.
                assert (
                    await client.get(
                        "/api/v1/experiments/compare?uris=experiment://acme/risk/dev/x/missing", headers=headers
                    )
                ).status_code == 404

                # GET /api/v1/runs with combinations of filters.
                all_runs = await client.get("/api/v1/runs", headers=headers)
                assert all_runs.status_code == 200 and all_runs.json()["total"] == 7
                filtered_runs = await client.get(
                    f"/api/v1/runs?project=project://acme/risk/dev/revenue-assistant&experiment={base_uri}"
                    "&agent=acme/risk/dev/revenue-agent&status=completed&limit=10",
                    headers=headers,
                )
                assert filtered_runs.status_code == 200 and len(filtered_runs.json()["runs"]) == 2

                # GET /api/v1/runs/{run_id} and POST /api/v1/evidence/runs/{run_id}/verify.
                first_run_id = summary["runs"][0]
                run_det = await client.get(f"/api/v1/runs/{first_run_id}", headers=headers)
                assert run_det.status_code == 200
                rd_body = run_det.json()
                assert rd_body["run"]["run_id"] == first_run_id
                assert "folder" not in rd_body["run"]
                assert len(rd_body["inputs"]) >= 1
                assert len(rd_body["access"]) >= 1
                assert len(rd_body["events"]) >= 2

                verified = await client.post(f"/api/v1/evidence/runs/{first_run_id}/verify", headers=headers)
                assert verified.status_code == 200
                v_body = verified.json()
                assert v_body["ok"] is True and v_body["problems"] == []
                assert v_body["experiment"] is not None
                assert v_body["pinned"] is not None and v_body["bundle"] is None
                # Legacy duplicate verify route is retired (405 under SPA GET fallback, 404 without SPA).
                assert (await client.post(f"/api/v1/runs/{first_run_id}/verify", headers=headers)).status_code in {
                    404,
                    405,
                }

                # Corrupt event line in SQLite still renders run detail cleanly (no 500).
                orig_read_run = store.read_run

                class _CorruptRecord:
                    def __init__(self, real_rec) -> None:
                        self._real = real_rec

                    def lines(self):
                        return ["{not-valid-json", *self._real.lines()]

                monkeypatch.setattr(store, "read_run", lambda rid: _CorruptRecord(orig_read_run(rid)))
                corrupt_det = await client.get(f"/api/v1/runs/{first_run_id}", headers=headers)
                assert corrupt_det.status_code == 200
                assert corrupt_det.json()["events"][0]["type"] == "corrupt_event"
                monkeypatch.setattr(store, "read_run", orig_read_run)

                # Bad run ID and missing run ID errors.
                assert (await client.get("/api/v1/runs/bad..id", headers=headers)).status_code == 400
                assert (await client.get("/api/v1/runs/run-missing", headers=headers)).status_code == 404
                assert (await client.post("/api/v1/evidence/runs/bad..id/verify", headers=headers)).status_code == 400
                assert (
                    await client.post("/api/v1/evidence/runs/run-missing/verify", headers=headers)
                ).status_code == 404

                # Tampered run folder (missing events.jsonl) sanitizes all host paths from problems.
                second_run_id = summary["runs"][1]
                (Path(summary["runs_root"]) / second_run_id / "evidence" / "events.jsonl").unlink()
                tampered_v = await client.post(f"/api/v1/evidence/runs/{second_run_id}/verify", headers=headers)
                assert tampered_v.status_code == 200
                tv_body = tampered_v.json()
                assert tv_body["ok"] is False and tv_body["problems"]
                joined_problems = "\n".join(tv_body["problems"])
                assert str(demo_dir) not in joined_problems
                assert str(demo_dir.resolve()) not in joined_problems
                assert "<run>" in joined_problems

                # Symlinked evidence folder is rejected safely without reading through the symlink.
                third_run_id = summary["runs"][2]
                third_ev = Path(summary["runs_root"]) / third_run_id / "evidence"
                shutil.rmtree(third_ev)
                third_ev.symlink_to(demo_dir)
                symlink_v = await client.post(f"/api/v1/evidence/runs/{third_run_id}/verify", headers=headers)
                assert symlink_v.status_code == 200
                assert symlink_v.json()["ok"] is False
                assert symlink_v.json()["pinned"] is None
                assert "unavailable" in symlink_v.json()["problems"][0]

                # Offline/unconfigured catalog fallback on show_experiment still returns DB record.
                app.state.catalog_source = EmptyConfig()
                offline_exp = await client.get(f"/api/v1/experiments/show?uri={base_uri}", headers=headers)
                assert offline_exp.status_code == 200 and offline_exp.json()["experiment"]["manifest"] is None

                # Unavailable run folder on verify returns ok=False safely without leaking host path.
                shutil.rmtree(Path(summary["runs_root"]) / first_run_id / "evidence")
                missing_folder_v = await client.post(f"/api/v1/evidence/runs/{first_run_id}/verify", headers=headers)
                assert missing_folder_v.status_code == 200
                assert missing_folder_v.json()["ok"] is False
                assert missing_folder_v.json()["pinned"] is None and missing_folder_v.json()["bundle"] is None
                assert "unavailable" in missing_folder_v.json()["problems"][0]

                # Mismatched run_folder name and missing recorded folder return ok=False safely.
                monkeypatch.setattr(store, "run_folder", lambda _rid: demo_dir)
                mismatch_v = await client.post(f"/api/v1/evidence/runs/{first_run_id}/verify", headers=headers)
                assert mismatch_v.status_code == 200 and mismatch_v.json()["ok"] is False
                monkeypatch.setattr(store, "run_folder", lambda _rid: None)
                no_folder_v = await client.post(f"/api/v1/evidence/runs/{first_run_id}/verify", headers=headers)
                assert no_folder_v.status_code == 200 and no_folder_v.json()["ok"] is False

            # RBAC / PermissionBroker enforcement on canonicalized project/experiment URIs & compare.
            denied_resources = {
                "project://acme/risk/dev/revenue-assistant",
                "experiment://acme/risk/dev/revenue-assistant/baseline",
            }

            class _DenyExactBroker(AllowAllBroker):
                def decide_action(self, request: ActionRequest) -> Grant:
                    if request.resource in denied_resources:
                        return Grant(
                            id="deny-exact",
                            uri=request.resource,
                            mode="read",
                            decision="deny",
                            reason=f"denied {request.resource}",
                            expires_at=None,
                            policy="test-deny",
                        )
                    return super().decide_action(request)

            guarded_app = create_app(
                auth_provider=provider,
                broker=_DenyExactBroker(),
                catalog_source=source,
                catalog_cache=Path(summary["cache_root"]),
                evidence_store=store,
            )
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=guarded_app), base_url="http://test"
            ) as gclient:
                # Trailing slash on project URI cannot bypass exact deny rule.
                assert (
                    await gclient.get(
                        "/api/v1/projects/runs?uri=project://acme/risk/dev/revenue-assistant/", headers=headers
                    )
                ).status_code == 403
                # Bare ID, trailing slash, and ?at= selector cannot bypass exact experiment deny rule.
                for bypass_uri in (
                    "acme/risk/dev/revenue-assistant/baseline",
                    "experiment://acme/risk/dev/revenue-assistant/baseline/",
                    "experiment://acme/risk/dev/revenue-assistant/baseline?at=commit:abc",
                ):
                    assert (
                        await gclient.get(f"/api/v1/experiments/show?uri={bypass_uri}", headers=headers)
                    ).status_code == 403
                # Compare checks per-URI broker permission even when '*' is allowed.
                assert (
                    await gclient.get(
                        "/api/v1/experiments/compare"
                        "?uris=experiment://acme/risk/dev/revenue-assistant/baseline"
                        "&uris=experiment://acme/risk/dev/revenue-assistant/canary-v2",
                        headers=headers,
                    )
                ).status_code == 403
                # Unblocked experiment still succeeds.
                assert (
                    await gclient.get(
                        "/api/v1/experiments/compare?uris=experiment://acme/risk/dev/revenue-assistant/canary-v2",
                        headers=headers,
                    )
                ).status_code == 200

        asyncio.run(_check_http())

        # Verify helper edge cases: _load_sanitized_runs skips None, resource extractors handle empty queries.
        class _DummyReq:
            def __init__(self, qp: dict[str, str]) -> None:
                self.query_params = qp

        assert _project_uri_resource(_DummyReq({})) == "*"
        assert _exp_uri_resource(_DummyReq({})) == "*"
        assert _exp_uri_resource(_DummyReq({"uri": "   "})) == "*"

        class _PartialStore:
            def run(self, rid: str):
                return {"run_id": rid, "status": "completed"} if rid == "ok" else None

        assert [r["run_id"] for r in _load_sanitized_runs(_PartialStore(), ["missing", "ok"])] == ["ok"]

        # Verify helper basis strings for same_app and pairwise_compatible.
        assert (
            _compatibility_basis([{"app": "app://a/b", "type": None}, {"app": "app://a/b", "type": "x"}]) == "same_app"
        )
        assert (
            _compatibility_basis(
                [
                    {"app": "app://a/b", "type": "t1"},
                    {"app": "app://a/b", "type": "t2"},
                    {"app": "app://c/d", "type": "t2"},
                ]
            )
            == "pairwise_compatible"
        )

        # Exercise seed_demo failure branches (failed run & failed verification) via monkeypatch.
        from provui import demo as demo_mod

        class _FakeOutcome:
            status = "failed"
            error = RuntimeError("boom")
            run_id = "run-x"
            folder = demo_dir

        async def _fail_run(*_a, **_kw):
            return _FakeOutcome()

        monkeypatch.setattr(demo_mod, "run_agent", _fail_run)
        with pytest.raises(ProvuiError, match="failed: boom"):
            seed_demo(tmp_path / "fail-run", s3_endpoint=endpoint)

        class _OkOutcome:
            status = "completed"
            error = None
            run_id = "run-x"
            folder = demo_dir

        async def _ok_run(*_a, **_kw):
            return _OkOutcome()

        class _BadCheck:
            ok = False
            problems = ["tampered"]

        monkeypatch.setattr(demo_mod, "run_agent", _ok_run)
        monkeypatch.setattr(demo_mod, "verify_run", lambda *_a, **_kw: _BadCheck())
        with pytest.raises(ProvuiError, match="failed verification"):
            seed_demo(tmp_path / "fail-verify", s3_endpoint=endpoint)
    finally:
        server.stop()
