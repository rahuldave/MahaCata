"""End-to-end and unit tests for the Benefits Navigator reference app on MahaCata."""

from __future__ import annotations

import ast
import asyncio
from datetime import date
from pathlib import Path

import httpx
import pytest
from fastapi.testclient import TestClient

from benefits_navigator.bootstrap import bootstrap_workspace, main as bootstrap_main
from benefits_navigator.schema import (
    APP_URI,
    CANARY_EXPERIMENT_URI,
    CODE_PKG_URI,
    DATA_INPUT_URIS,
    EXPERIMENT_URI,
    PROFILE_URI,
    PROJECT_URI,
)
from benefits_navigator.web.app import create_app, validate_provui_url
from benefits_navigator.worker import _safe_child, run_worker
from benefits_navigator.workflow import (
    _check_benefit_records,
    _check_document_consistency,
    _compose_result,
    _parse_sections,
    evaluate_benefits,
)
from provcat import Catalog, YamlConfig
from provevi import AppManifest, SqliteStore, write_app
from provrun import AgentSpec, InputSpec, WorkflowBackend, list_workflows, probe_bwrap, run_agent
from provui.app import AppConfig, _build_app_from_config


def test_web_adapter_and_worker_have_zero_internal_mahacata_imports() -> None:
    """Verify schema, workflow, worker and web never import provcat, provevi, provrun or provui."""
    forbidden = {"provcat", "provevi", "provrun", "provui"}
    src_root = Path(__file__).resolve().parents[1] / "src" / "benefits_navigator"
    files = [
        src_root / "schema.py",
        src_root / "workflow.py",
        src_root / "worker.py",
        *sorted((src_root / "web").rglob("*.py")),
    ]
    assert len(files) >= 5
    for py_file in files:
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert alias.name.split(".")[0] not in forbidden, f"{py_file} imports {alias.name}"
            elif isinstance(node, ast.ImportFrom) and node.module:
                assert node.module.split(".")[0] not in forbidden, f"{py_file} imports from {node.module}"
    # Entry-point plugin coupling is gone: benefits_v1 is delivered via code+pkg://, not provrun.workflows.
    assert "benefits_v1" not in list_workflows()


def test_workflow_unit_worker_and_edge_branches(tmp_path: Path) -> None:
    """Cover pure-stdlib workflow, provrun-worker-v1 runner, bootstrap idempotency and URL validation."""
    # URL validator checks (strict clean origin only).
    assert validate_provui_url("http://127.0.0.1:8765/") == "http://127.0.0.1:8765"
    for bad_url in (
        "ftp://127.0.0.1:8765",
        "http://user:pass@127.0.0.1:8765",
        "http://@127.0.0.1:8765",
        "http://:@127.0.0.1:8765",
        "http://127.0.0.1:8765/subpath",
        "http://127.0.0.1:notaport",
        "http://127.0.0.1:8765\nfoo",
        "http://127.0.0.1:8765?q=1",
        "http://127.0.0.1:8765#frag",
        "not-a-url",
    ):
        with pytest.raises(ValueError):
            validate_provui_url(bad_url)

    # Pure unit branches for workflow helpers.
    secs = _parse_sections("doc.txt", "Intro line\n## Physical Therapy\nCopay is $35.\n")
    assert len(secs) == 2 and secs[1]["section"] == "Physical Therapy"

    empty_recs = {k: [] for k in ("members", "benefits", "eligibility", "providers", "accumulators")}
    assert "members_not_found" in _check_benefit_records(empty_recs, date(2026, 11, 4))

    ambig_recs = {
        "members": [{"member_id": "M1", "plan_id": "p_2025"}, {"member_id": "M1", "plan_id": "p_2025"}],
        "benefits": [],
        "eligibility": [
            {"active": "false", "effective_date": "2026-06-01", "termination_date": "2026-06-30"},
        ],
        "providers": [],
        "accumulators": [],
    }
    issues = _check_benefit_records(ambig_recs, date(2026, 1, 1))
    assert "members_ambiguous" in issues
    assert "eligibility_inactive" in issues
    assert "coverage_not_started" in issues

    ended_recs = {
        "members": [{"member_id": "M1", "plan_id": "p_2025"}],
        "benefits": [{"in_network_copay": "35"}],
        "eligibility": [{"active": "true", "effective_date": "2026-01-01", "termination_date": "2026-06-30"}],
        "providers": [{"in_network": "true"}],
        "accumulators": [{}],
    }
    ended_issues = _check_benefit_records(ended_recs, date(2026, 11, 4))
    assert "plan_year_not_available" in ended_issues
    assert "coverage_ended" in ended_issues

    assert _check_document_consistency({"benefits": []}, []) == []
    assert _check_document_consistency(
        {"benefits": [{"in_network_copay": "35"}]},
        [{"section": "Overview", "text": "No PT here"}],
    ) == ["benefit_section_not_found"]
    assert _check_document_consistency(
        {"benefits": [{"in_network_copay": "35"}]},
        [{"section": "Physical Therapy", "text": "Covered with prior authorization."}],
    ) == ["document_copay_not_verified"]

    # Out-of-network coinsurance branch (out_of_network_covered=true, in_network=false).
    oon_res = _compose_result(
        {
            "members": [{}],
            "benefits": [
                {
                    "in_network_copay": "35",
                    "out_of_network_covered": "true",
                    "out_of_network_coinsurance": "0.30",
                    "prior_auth_required": "false",
                    "visit_limit": "20",
                }
            ],
            "eligibility": [{}],
            "providers": [{"in_network": "false"}],
            "accumulators": [{}],
        },
        [],
        [],
    )
    assert oon_res["coverage"] == "conditional"
    assert "cost_inputs_not_available" in oon_res["issues"]

    # Direct workflow execution & bootstrap idempotency.
    ws = bootstrap_workspace(tmp_path / "ws_unit")
    ws2 = bootstrap_workspace(tmp_path / "ws_unit")
    assert ws2.profile_pin == ws.profile_pin
    assert ws2.experiment_pin == ws.experiment_pin
    assert ws2.data_commit == ws.data_commit
    assert ws2.code_pkg_pin == ws.code_pkg_pin
    from provrun import read_code_pkg

    boot_cat = Catalog.open(YamlConfig(ws2.catalog_config), cache_root=ws2.catalog_cache)
    seeded_pkg = read_code_pkg(boot_cat, ws2.code_pkg_pin)
    assert seeded_pkg.local_uv is not None and seeded_pkg.local_uv.sandbox == "bwrap"
    assert seeded_pkg.container is None

    # Unpinned container tags are refused by default so strict staging web runs do not break.
    with pytest.raises(ValueError, match="SHA-256 digest-pinned"):
        bootstrap_workspace(tmp_path / "ws_bad_tag", container_image="mahacata/benefits-navigator-worker:local")

    # Digest-pinned images succeed by default; mutable tags require allow_unpinned_container=True.
    pinned_img = "mahacata/benefits-navigator-worker@sha256:" + "a" * 64
    ws_pinned = bootstrap_workspace(tmp_path / "ws_pinned", container_image=pinned_img)
    pinned_cat = Catalog.open(YamlConfig(ws_pinned.catalog_config), cache_root=ws_pinned.catalog_cache)
    pinned_pkg = read_code_pkg(pinned_cat, ws_pinned.code_pkg_pin)
    assert pinned_pkg.container is not None and pinned_pkg.container.image == pinned_img

    ws_docker = bootstrap_workspace(
        tmp_path / "ws_docker",
        container_image="mahacata/benefits-navigator-worker:local",
        allow_unpinned_container=True,
    )
    docker_cat = Catalog.open(YamlConfig(ws_docker.catalog_config), cache_root=ws_docker.catalog_cache)
    docker_pkg = read_code_pkg(docker_cat, ws_docker.code_pkg_pin)
    assert docker_pkg.local_uv is not None and docker_pkg.local_uv.sandbox == "bwrap"
    assert docker_pkg.container is not None and docker_pkg.container.image == "mahacata/benefits-navigator-worker:local"
    assert docker_pkg.container.attestation == "mounted_source"
    import json as _json
    import stat

    import yaml

    from provui.auth import load_users_file

    assert stat.S_IMODE(ws2.users_file.stat().st_mode) == 0o600
    loaded_users = load_users_file(ws2.users_file)
    assert loaded_users["nav_user"].principal.display_name == "Navigator Web User"
    assert loaded_users["operator"].principal.display_name == "Platform Operator"
    cfg_doc = yaml.safe_load(ws2.catalog_config.read_text(encoding="utf-8"))
    assert PROJECT_URI in (cfg_doc.get("projects") or {})
    assert APP_URI in (cfg_doc.get("apps") or {})

    # Direct pure-stdlib worker exercise (covers worker.py and workflow.py branches in-process).
    in_dir = tmp_path / "w_in"
    out_dir = tmp_path / "w_out"
    ev_file = tmp_path / "w_events.ndjson"
    in_dir.mkdir()
    out_dir.mkdir()
    from benefits_navigator.bootstrap import SYNTHETIC_PLANS, SYNTHETIC_TABLES

    for fname, content in {**SYNTHETIC_TABLES, **SYNTHETIC_PLANS}.items():
        (in_dir / fname).write_text(content, encoding="utf-8")

    # Bad JSON prompt raises ValueError cleanly inside run_worker / evaluate_benefits.
    (in_dir / "_request.json").write_text(_json.dumps({"prompt": "not-json"}), encoding="utf-8")
    with pytest.raises(ValueError, match="Invalid"):
        run_worker(request_path=in_dir / "_request.json", input_dir=in_dir, output_dir=out_dir, events_out=ev_file)
    with pytest.raises(ValueError, match="invalid relative path"):
        _safe_child(in_dir, "../escape.txt")
    (in_dir / "escape_link.txt").symlink_to("/etc/passwd")
    with pytest.raises(ValueError, match="escapes"):
        _safe_child(in_dir, "escape_link.txt")
    (in_dir / "escape_link.txt").unlink()

    # All 4 domain scenarios + unknown member + missing plan doc via run_worker & evaluate_benefits.
    for member_id, provider_id, include_plans, expected_cov in (
        ("M001", "P001", True, "conditional"),
        ("M002", "P002", True, "not_covered"),
        ("M003", "P001", True, "needs_review"),
        ("M004", "P001", True, "conditional"),
        ("M999", "P001", True, "needs_review"),
        ("M001", "P001", False, "needs_review"),
    ):
        sc_in = tmp_path / f"sc_in_{member_id}_{provider_id}_{include_plans}"
        sc_out = tmp_path / f"sc_out_{member_id}_{provider_id}_{include_plans}"
        sc_ev = tmp_path / f"sc_ev_{member_id}_{provider_id}_{include_plans}.ndjson"
        sc_in.mkdir()
        sc_out.mkdir()
        for fname, content in SYNTHETIC_TABLES.items():
            (sc_in / fname).write_text(content, encoding="utf-8")
        if include_plans:
            for fname, content in SYNTHETIC_PLANS.items():
                (sc_in / fname).write_text(content, encoding="utf-8")
        prompt = _json.dumps(
            {
                "question": "check",
                "inputs": {
                    "member_id": member_id,
                    "provider_id": provider_id,
                    "as_of_date": "2026-11-04",
                    "service_category": "Physical Therapy",
                },
            }
        )
        (sc_in / "_request.json").write_text(_json.dumps({"prompt": prompt}), encoding="utf-8")
        assert (
            run_worker(
                request_path=sc_in / "_request.json",
                input_dir=sc_in,
                output_dir=sc_out,
                events_out=sc_ev,
            )
            == 0
        )
        out_doc = _json.loads((sc_out / "response.json").read_text(encoding="utf-8"))
        assert out_doc["coverage"] == expected_cov
        assert (sc_out / "response.txt").is_file()
        lines = [line for line in sc_ev.read_text(encoding="utf-8").splitlines() if line.strip()]
        assert len(lines) >= 6

    # Cover default env-based run_worker() and non-object prompt rejection.
    import os

    old_env = {
        k: os.environ.get(k)
        for k in ("PROVRUN_REQUEST_PATH", "PROVRUN_INPUT_DIR", "PROVRUN_OUTPUT_DIR", "PROVRUN_EVENTS_OUT")
    }
    try:
        m_out = tmp_path / "main_out"
        m_out.mkdir()
        m_ev = tmp_path / "main_ev.ndjson"
        (in_dir / "_request.json").write_text(
            _json.dumps(
                {
                    "prompt": _json.dumps(
                        {
                            "question": "check",
                            "inputs": {
                                "member_id": "M001",
                                "provider_id": "P001",
                                "as_of_date": "2026-11-04",
                                "service_category": "Physical Therapy",
                            },
                        }
                    )
                }
            ),
            encoding="utf-8",
        )
        os.environ["PROVRUN_REQUEST_PATH"] = str(in_dir / "_request.json")
        os.environ["PROVRUN_INPUT_DIR"] = str(in_dir)
        os.environ["PROVRUN_OUTPUT_DIR"] = str(m_out)
        os.environ["PROVRUN_EVENTS_OUT"] = str(m_ev)
        assert run_worker() == 0
        for bad_prompt in (
            "[]",
            _json.dumps(
                {"question": "", "inputs": {"member_id": "M001", "provider_id": "P001", "as_of_date": "2026-11-04"}}
            ),
            _json.dumps({"question": "q", "inputs": "not-a-dict"}),
            _json.dumps(
                {"question": "q", "inputs": {"member_id": "", "provider_id": "P001", "as_of_date": "2026-11-04"}}
            ),
            _json.dumps(
                {"question": "q", "inputs": {"member_id": "M001", "provider_id": "", "as_of_date": "2026-11-04"}}
            ),
            _json.dumps(
                {"question": "q", "inputs": {"member_id": "M001", "provider_id": "P001", "as_of_date": "not-a-date"}}
            ),
            _json.dumps(
                {
                    "question": "q",
                    "inputs": {
                        "member_id": "M001",
                        "provider_id": "P001",
                        "as_of_date": "2026-11-04",
                        "service_category": "X",
                    },
                }
            ),
            _json.dumps(
                {
                    "question": "q",
                    "extra": 1,
                    "inputs": {"member_id": "M001", "provider_id": "P001", "as_of_date": "2026-11-04"},
                }
            ),
            _json.dumps(
                {
                    "question": "q",
                    "inputs": {"member_id": "M001", "provider_id": "P001", "as_of_date": "2026-11-04", "extra": 1},
                }
            ),
        ):
            with pytest.raises(ValueError, match="Invalid"):
                evaluate_benefits(
                    bad_prompt,
                    read_input_text=lambda p: (in_dir / p).read_text(encoding="utf-8"),
                    record_step=lambda _n, _a, fn: fn(),
                )
    finally:
        for k, v in old_env.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v

    # End-to-end lenient run_agent over code+pkg:// with sandbox='none' (works everywhere, even without userns).
    cat = Catalog.open(YamlConfig(ws.catalog_config, writable=True), cache_root=ws.catalog_cache)
    res_bad = asyncio.run(
        run_agent(
            AgentSpec(
                name="bad-prompt",
                backend="workflow",
                model=CODE_PKG_URI,
                prompt="not-json",
                settings={"sandbox": "none"},
            ),
            catalog=cat,
            org="acme",
            domain="benefits",
            env="staging",
            actor="alice",
            mode="lenient",
            experiment=EXPERIMENT_URI,
            runs_root=tmp_path / "u_runs",
            backend=WorkflowBackend(),
        )
    )
    assert res_bad.status == "failed"

    res_ok = asyncio.run(
        run_agent(
            AgentSpec(
                name="wf-m001",
                backend="workflow",
                model=CODE_PKG_URI,
                prompt=(
                    '{"question": "check", "inputs": {"member_id": "M001", "provider_id": "P001", '
                    '"as_of_date": "2026-11-04", "service_category": "Physical Therapy"}}'
                ),
                inputs=[InputSpec(u) for u in DATA_INPUT_URIS],
                settings={"sandbox": "none"},
            ),
            catalog=cat,
            org="acme",
            domain="benefits",
            env="staging",
            actor="alice",
            mode="lenient",
            experiment=EXPERIMENT_URI,
            runs_root=tmp_path / "u_runs",
            backend=WorkflowBackend(),
        )
    )
    assert res_ok.status == "completed", res_ok.error
    out_doc = _json.loads((res_ok.folder / "output" / "response.json").read_text(encoding="utf-8"))
    assert out_doc["coverage"] == "conditional"

    # Bootstrap CLI entrypoint runs cleanly.
    assert bootstrap_main(["--dir", str(tmp_path / "cli_ws")]) == 0


def test_benefits_navigator_e2e_staging_scenarios_sessions_and_governance(tmp_path: Path) -> None:
    """Drive the stateless web BFF -> provclient -> provui -> bwrap worker -> strict verified bundle."""
    probe = probe_bwrap()
    if not probe.ok:
        pytest.skip(f"bwrap unavailable in this environment: {probe.error}")
    ws = bootstrap_workspace(tmp_path / "staging_ws")
    provui_app = _build_app_from_config(
        AppConfig(
            catalog_config=str(ws.catalog_config),
            catalog_writable=True,
            catalog_cache=ws.catalog_cache,
            evidence_db=ws.evidence_db,
            executions_db=ws.executions_db,
            runs_root=ws.runs_root,
            users_file=ws.users_file,
            session_secret="benefits-e2e-test-secret-0123456789abcdef",
        )
    )

    async def _run_e2e() -> None:
        async with provui_app.router.lifespan_context(provui_app):
            provui_transport = httpx.ASGITransport(app=provui_app)
            nav_app = create_app(provui_url="http://provui.local", transport=provui_transport)
            nav_transport = httpx.ASGITransport(app=nav_app)
            async with httpx.AsyncClient(base_url="http://nav.local", transport=nav_transport) as client:
                # Static routes & health.
                h = await client.get("/health")
                assert h.status_code == 200 and h.json()["app_uri"] == APP_URI
                assert (await client.get("/")).status_code == 200
                assert (await client.get("/ui.js")).status_code == 200
                cfg_resp = await client.get("/ui-config")
                assert cfg_resp.status_code == 200 and len(cfg_resp.json()["scenarios"]) == 4

                # Unauthenticated /api/check and bad login return 401.
                assert (
                    await client.post(
                        "/api/check",
                        json={
                            "question": "q",
                            "inputs": {"member_id": "M001", "provider_id": "P001", "as_of_date": "2026-11-04"},
                        },
                    )
                ).status_code == 401
                assert (
                    await client.post("/api/login", json={"username": "nav_user", "password": "wrong"})
                ).status_code == 401

                # Authenticate as staging web user via /api/login -> provui /auth/token.
                login_resp = await client.post(
                    "/api/login",
                    json={"username": "nav_user", "password": "demo-nav-pass-123"},
                )
                assert login_resp.status_code == 200, login_resp.text
                headers = {"Authorization": f"Bearer {login_resp.json()['access_token']}"}

                # Scenario 1: Gold PPO in-network ($35 copay, verified strict bundle, zero escalation).
                r1 = await client.post(
                    "/api/check",
                    headers=headers,
                    json={
                        "question": "Is physical therapy covered and what is the copay?",
                        "inputs": {"member_id": "M001", "provider_id": "P001", "as_of_date": "2026-11-04"},
                        "session_id": "nav-sess-01",
                    },
                )
                assert r1.status_code == 201, r1.text
                d1 = r1.json()
                assert d1["verified"] is True, d1["verification_problems"]
                assert d1["experiment_uri"] == EXPERIMENT_URI
                assert d1["pinned_bundle"] and "?at=commit:" in d1["pinned_bundle"]
                assert d1["output"]["coverage"] == "conditional"
                assert d1["output"]["estimate"]["amount"] == "35"
                assert d1["output"]["escalation_recommended"] is False
                assert len(d1["output"]["citations"]) >= 1
                assert "lookup_members" in [s["tool"] for s in d1["steps"]]

                # Scenario 2 (follow-up turn chaining session_id + parent_run): Silver HMO out-of-network excluded.
                r2 = await client.post(
                    "/api/check",
                    headers=headers,
                    json={
                        "question": "What about M002 seeing out-of-network provider P002?",
                        "inputs": {"member_id": "M002", "provider_id": "P002", "as_of_date": "2026-11-04"},
                        "session_id": "nav-sess-01",
                        "parent_run": d1["run_id"],
                    },
                )
                assert r2.status_code == 201, r2.text
                d2 = r2.json()
                assert d2["verified"] is True
                assert d2["parent_run"] == d1["run_id"]
                assert d2["output"]["coverage"] == "not_covered"

                # Scenario 3 (turn 3 in same session): Bronze HDHP copay conflict escalates cleanly.
                r3 = await client.post(
                    "/api/check",
                    headers=headers,
                    json={
                        "question": "Does the Bronze HDHP plan document agree with the table copay?",
                        "inputs": {"member_id": "M003", "provider_id": "P001", "as_of_date": "2026-11-04"},
                        "session_id": "nav-sess-01",
                        "parent_run": d2["run_id"],
                    },
                )
                assert r3.status_code == 201, r3.text
                d3 = r3.json()
                assert d3["verified"] is True
                assert d3["output"]["coverage"] == "needs_review"
                assert d3["output"]["escalation_recommended"] is True
                assert "conflicting_structured_and_document_data" in d3["output"]["issues"]

                # Scenario 4: Platinum EPO prior auth on canary experiment.
                r4 = await client.post(
                    "/api/check",
                    headers=headers,
                    json={
                        "question": "Does M004 need prior auth?",
                        "inputs": {"member_id": "M004", "provider_id": "P001", "as_of_date": "2026-11-04"},
                        "experiment": CANARY_EXPERIMENT_URI,
                    },
                )
                assert r4.status_code == 201, r4.text
                d4 = r4.json()
                assert d4["verified"] is True
                assert d4["experiment_uri"] == CANARY_EXPERIMENT_URI
                assert "prior_authorization_not_verified" in d4["output"]["issues"]

                # Multi-turn session lookup returns all 3 turns chronologically with parent_run chain.
                sess_resp = await client.get("/api/sessions/nav-sess-01/runs", headers=headers)
                assert sess_resp.status_code == 200
                sess_runs = sess_resp.json()["runs"]
                assert [r["run_id"] for r in sess_runs] == [d1["run_id"], d2["run_id"], d3["run_id"]]
                assert sess_runs[1]["parent_run"] == d1["run_id"]
                assert sess_runs[2]["parent_run"] == d2["run_id"]

                # Invalid session_id returns HTTP 400.
                assert (await client.get("/api/sessions/bad..sid/runs", headers=headers)).status_code == 400

                # Governance check 1: Undeclared surface ("cli") is rejected.
                bad_surface = await client.post(
                    "/api/check",
                    headers=headers,
                    json={
                        "question": "q",
                        "inputs": {"member_id": "M001", "provider_id": "P001", "as_of_date": "2026-11-04"},
                        "surface": "cli",
                    },
                )
                assert bad_surface.status_code == 400

                # Governance check 2: Unlinked experiment is rejected.
                bad_exp = await client.post(
                    "/api/check",
                    headers=headers,
                    json={
                        "question": "q",
                        "inputs": {"member_id": "M001", "provider_id": "P001", "as_of_date": "2026-11-04"},
                        "experiment": "experiment://acme/benefits/staging/navigator/unlinked-exp",
                    },
                )
                assert bad_exp.status_code == 400

                # Governance check 3: Retiring app:// blocks new browser submissions immediately.
                cat = Catalog.open(YamlConfig(ws.catalog_config, writable=True), cache_root=ws.catalog_cache)
                write_app(
                    cat,
                    APP_URI,
                    AppManifest(
                        name="web",
                        description="Retired web surface",
                        status="retired",
                        surfaces=("react_app", "api"),
                        default_experiment=EXPERIMENT_URI,
                        profile_uri=PROFILE_URI,
                        profile_pin=ws.profile_pin,
                    ),
                )
                retired_resp = await client.post(
                    "/api/check",
                    headers=headers,
                    json={
                        "question": "q",
                        "inputs": {"member_id": "M001", "provider_id": "P001", "as_of_date": "2026-11-04"},
                    },
                )
                assert retired_resp.status_code == 400

                # Confirm SQLite store recorded every staging run under project/app/experiment/session.
                ev_store = SqliteStore(ws.evidence_db, create=False)
                assert ev_store.runs_of_session("nav-sess-01") == [d1["run_id"], d2["run_id"], d3["run_id"]]
                assert len(ev_store.runs_of_app(APP_URI)) == 4
                assert len(ev_store.runs_of_project(PROJECT_URI)) == 4

    asyncio.run(_run_e2e())


def test_web_adapter_error_mapping_branches() -> None:
    """Cover error mapping for 403/404/500/bad-login responses from provui."""

    def _handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/auth/token":
            if b"bad500" in request.content:
                return httpx.Response(500, text="boom")
            return httpx.Response(200, json={"token_type": "bearer"})
        if request.url.path == "/api/v1/runs":
            body = request.content.decode("utf-8")
            if "auth401" in body:
                return httpx.Response(401, json={"detail": "expired token"})
            if "deny403" in body:
                return httpx.Response(403, json={"detail": "denied"})
            if "miss404" in body:
                return httpx.Response(404, json={"detail": "not found"})
            if "badeid" in body:
                return httpx.Response(202, json={"execution_id": "../bad", "status": "queued"})
            if "fail502" in body:
                return httpx.Response(202, json={"execution_id": "exec-20260101T000000Z-12345678", "status": "queued"})
            return httpx.Response(500, json={"detail": "server err"})
        if request.url.path.endswith("/events"):
            return httpx.Response(
                200,
                content=b'data: {"n": 1, "type": "done", "status": "failed", "run_id": "run-fail"}\n\n',
            )
        if request.url.path.startswith("/api/v1/sessions/"):
            return httpx.Response(403, json={"detail": "forbidden"})
        return httpx.Response(404, json={"detail": "none"})

    nav_app = create_app(provui_url="http://provui.mock", transport=httpx.MockTransport(_handler))
    with TestClient(nav_app) as client:
        assert client.post("/api/login", json={"username": "bad500", "password": "pw"}).status_code == 502
        assert client.post("/api/login", json={"username": "notok", "password": "pw"}).status_code == 502
        headers = {"Authorization": "Bearer fake-tok"}
        base_in = {"member_id": "M001", "provider_id": "P001", "as_of_date": "2026-11-04"}
        assert (
            client.post("/api/check", headers=headers, json={"question": "auth401", "inputs": base_in}).status_code
            == 401
        )
        assert (
            client.post("/api/check", headers=headers, json={"question": "badeid", "inputs": base_in}).status_code
            == 400
        )
        assert (
            client.post("/api/check", headers=headers, json={"question": "deny403", "inputs": base_in}).status_code
            == 403
        )
        assert (
            client.post("/api/check", headers=headers, json={"question": "miss404", "inputs": base_in}).status_code
            == 404
        )
        assert (
            client.post("/api/check", headers=headers, json={"question": "fail502", "inputs": base_in}).status_code
            == 502
        )
        assert (
            client.post("/api/check", headers=headers, json={"question": "other", "inputs": base_in}).status_code == 502
        )
        assert (
            client.post(
                "/api/check",
                headers=headers,
                json={"question": "q", "inputs": base_in, "session_id": "../bad"},
            ).status_code
            == 400
        )
        assert client.get("/api/sessions/sess-1/runs", headers=headers).status_code == 403
