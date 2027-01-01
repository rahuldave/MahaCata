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
    """Verify schema, workflow, worker, worker_v2, clinic_mcp and web never import MahaCata core packages."""
    forbidden = {"provcat", "provevi", "provrun", "provui"}
    src_root = Path(__file__).resolve().parents[1] / "src" / "benefits_navigator"
    files = [
        src_root / "schema.py",
        src_root / "workflow.py",
        src_root / "worker.py",
        src_root / "worker_v2.py",
        src_root / "clinic_mcp.py",
        *sorted((src_root / "web").rglob("*.py")),
    ]
    assert len(files) >= 7
    for py_file in files:
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert alias.name.split(".")[0] not in forbidden, f"{py_file} imports {alias.name}"
            elif isinstance(node, ast.ImportFrom) and node.module:
                assert node.module.split(".")[0] not in forbidden, f"{py_file} imports from {node.module}"
    # cli.py keeps top-level imports free of MahaCata core packages so --mode api stays a thin provclient surface.
    cli_tree = ast.parse((src_root / "cli.py").read_text(encoding="utf-8"), filename=str(src_root / "cli.py"))
    for stmt in cli_tree.body:
        if isinstance(stmt, ast.Import):
            for alias in stmt.names:
                assert alias.name.split(".")[0] not in forbidden
        elif isinstance(stmt, ast.ImportFrom) and stmt.module:
            assert stmt.module.split(".")[0] not in forbidden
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

    # Cataloged image:// bootstrap: requires image_digest in strict staging unless allow_unpinned_container=True.
    from benefits_navigator.schema import IMAGE_URI
    from provcat import read_image

    with pytest.raises(ValueError, match="image_digest"):
        bootstrap_workspace(tmp_path / "ws_img_unpinned", container_image=IMAGE_URI)

    img_dig = "sha256:" + "b" * 64
    ws_img = bootstrap_workspace(tmp_path / "ws_img", container_image=IMAGE_URI, image_digest=img_dig)
    ws_img2 = bootstrap_workspace(tmp_path / "ws_img", container_image=IMAGE_URI, image_digest=img_dig)
    assert ws_img2.image_pin == ws_img.image_pin
    assert ws_img.image_pin.startswith(f"{IMAGE_URI}?at=commit:")
    img_cat = Catalog.open(YamlConfig(ws_img.catalog_config), cache_root=ws_img.catalog_cache)
    img_pkg = read_code_pkg(img_cat, ws_img.code_pkg_pin)
    assert img_pkg.container is not None and img_pkg.container.image == ws_img.image_pin
    img_rec = read_image(img_cat, ws_img.image_pin, mode="strict")
    assert img_rec.digest == img_dig

    ws_img_local = bootstrap_workspace(
        tmp_path / "ws_img_local",
        container_image=IMAGE_URI,
        allow_unpinned_container=True,
    )
    local_img_cat = Catalog.open(YamlConfig(ws_img_local.catalog_config), cache_root=ws_img_local.catalog_cache)
    assert read_image(local_img_cat, ws_img_local.image_pin, mode="lenient").source.kind == "local_daemon"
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
                assert cfg_resp.status_code == 200 and len(cfg_resp.json()["scenarios"]) == 5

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


def test_clinic_mcp_server_and_worker_v2_unit_paths(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Cover clinic_mcp HTTP JSON-RPC branches, worker_v2 paging/MCP error paths, and cli error paths."""
    import json as _json
    import stat

    from benefits_navigator.clinic_mcp import (
        DEFAULT_CLINIC_TOKEN,
        main as clinic_main,
        make_clinic_mcp_server,
        start_clinic_mcp_server,
    )
    from benefits_navigator.worker_v2 import _call_mcp, _safe_child as _safe_child_v2, run_worker_v2

    with pytest.raises(ValueError, match="non-empty"):
        make_clinic_mcp_server(expected_token="   ")

    srv, port, received = start_clinic_mcp_server()
    try:
        import http.client

        base = f"http://127.0.0.1:{port}"
        with httpx.Client(base_url=base, timeout=10.0) as hc:
            assert hc.get("/health").status_code == 200
            assert hc.get("/missing").status_code == 404
            assert hc.post("/missing").status_code == 404
            assert hc.post("/mcp", json={"method": "tools/list"}).status_code == 401
            auth_h = {"Authorization": f"Bearer {DEFAULT_CLINIC_TOKEN}"}
            assert hc.post("/mcp", headers=auth_h, content=b"{bad").status_code == 400
            assert hc.post("/mcp", headers=auth_h, content=b"[]").status_code == 400
            tlist = hc.post("/mcp", headers=auth_h, json={"id": 1, "method": "tools/list"}).json()
            assert {t["name"] for t in tlist["result"]["tools"]} == {"lookup_clinic", "admin_delete"}
            lk = hc.post(
                "/mcp",
                headers=auth_h,
                json={
                    "id": 2,
                    "method": "tools/call",
                    "params": {"name": "lookup_clinic", "arguments": {"region": "west"}},
                },
            ).json()
            assert len(lk["result"]["rows"]) == 3
            bad_tool = hc.post(
                "/mcp",
                headers=auth_h,
                json={"id": 3, "method": "tools/call", "params": {"name": "admin_delete", "arguments": {}}},
            ).json()
            assert bad_tool["error"]["code"] == -32601
            bad_method = hc.post("/mcp", headers=auth_h, json={"id": 4, "method": "nope"}).json()
            assert bad_method["error"]["code"] == -32601

        # Raw HTTP edge cases: invalid Content-Length, negative length, >1 MiB (413), Transfer-Encoding (501).
        for hdr_key, hdr_val, expected_status in (
            ("Content-Length", "not-a-number", 400),
            ("Content-Length", "-5", 400),
            ("Content-Length", "2000000", 413),
            ("Transfer-Encoding", "chunked", 501),
        ):
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
            conn.putrequest("POST", "/mcp")
            conn.putheader("Authorization", f"Bearer {DEFAULT_CLINIC_TOKEN}")
            conn.putheader(hdr_key, hdr_val)
            conn.endheaders()
            resp = conn.getresponse()
            assert resp.status == expected_status
            resp.read()
            conn.close()
        assert len(received) >= 5
    finally:
        srv.shutdown()
        srv.server_close()

    # clinic_mcp.main() covers CLI argument parsing and empty env fallback without blocking forever.
    import http.server

    monkeypatch.setattr(http.server.ThreadingHTTPServer, "serve_forever", lambda self: None)
    monkeypatch.setenv("BENEFITS_CLINIC_TOKEN", "")
    assert clinic_main(["--host", "127.0.0.1", "--port", "0"]) == 0
    assert clinic_main(["--host", "127.0.0.1", "--port", "0", "--token", "tok-test"]) == 0

    # worker_v2 _safe_child and _call_mcp error handling.
    in_dir = tmp_path / "v2_in"
    out_dir = tmp_path / "v2_out"
    paged_dir = tmp_path / "v2_paged"
    in_dir.mkdir()
    out_dir.mkdir()
    paged_dir.mkdir()
    with pytest.raises(ValueError, match="invalid relative path"):
        _safe_child_v2(in_dir, "../escape.csv")
    (in_dir / "sym.csv").symlink_to("/etc/passwd")
    with pytest.raises(ValueError, match="escapes"):
        _safe_child_v2(in_dir, "sym.csv")
    (in_dir / "sym.csv").unlink()

    fail_bin = tmp_path / "fail_mcp.py"
    fail_bin.write_text("#!/usr/bin/env python3\nimport sys\nsys.stderr.write('boom')\nsys.exit(2)\n", encoding="utf-8")
    fail_bin.chmod(stat.S_IRWXU)
    with pytest.raises(RuntimeError, match="boom"):
        _call_mcp(str(fail_bin), "provcat-ro", "provcat.stage", {"uri": "data://x"})

    nonobj_bin = tmp_path / "nonobj_mcp.py"
    nonobj_bin.write_text("#!/usr/bin/env python3\nprint('[]')\n", encoding="utf-8")
    nonobj_bin.chmod(stat.S_IRWXU)
    with pytest.raises(RuntimeError, match="non-object"):
        _call_mcp(str(nonobj_bin), "provcat-ro", "provcat.stage", {})

    badjson_bin = tmp_path / "badjson_mcp.py"
    badjson_bin.write_text("#!/usr/bin/env python3\nprint('{not json')\n", encoding="utf-8")
    badjson_bin.chmod(stat.S_IRWXU)
    with pytest.raises(RuntimeError, match="invalid JSON"):
        _call_mcp(str(badjson_bin), "provcat-ro", "provcat.stage", {})

    # Stub mcp-call script covering successful paging (with PROVRUN_PAGED_DIR), security rejections, & fallbacks.
    from benefits_navigator.bootstrap import SYNTHETIC_PLANS, SYNTHETIC_TABLES

    for fname, content in SYNTHETIC_TABLES.items():
        (in_dir / fname).write_text(content, encoding="utf-8")
    staged_plan = paged_dir / "bronze.txt"
    staged_plan.write_text(SYNTHETIC_PLANS["acme_bronze_hdhp_2026.txt"], encoding="utf-8")
    (paged_dir / "sym.txt").symlink_to("/etc/passwd")

    stub_bin = tmp_path / "stub_mcp.py"
    stub_bin.write_text(
        "#!/usr/bin/env python3\n"
        "import json, sys\n"
        "srv, tool = sys.argv[1], sys.argv[2]\n"
        "args = dict(a.split('=', 1) for i, a in enumerate(sys.argv[3:]) if i > 0 and sys.argv[2+i] == '--arg')\n"
        "if srv == 'provcat-ro' and tool == 'provcat.stage':\n"
        "    u = args.get('uri', '')\n"
        "    if 'missing' in u:\n"
        "        sys.stderr.write('not found'); sys.exit(1)\n"
        "    if 'empty_path' in u:\n"
        "        print(json.dumps({'uri': u})); sys.exit(0)\n"
        "    if 'escape_path' in u:\n"
        "        print(json.dumps({'uri': u, 'agent_path': '/etc/passwd'})); sys.exit(0)\n"
        "    if 'sym_path' in u:\n"
        "        print(json.dumps({'uri': u, 'agent_path': '/paged/sym.txt'})); sys.exit(0)\n"
        "    if 'bad_json' in u:\n"
        "        print('{broken'); sys.exit(0)\n"
        "    print(json.dumps({'uri': u, 'agent_path': '/paged/bronze.txt'}))\n"
        "else:\n"
        "    reg = args.get('region', '')\n"
        "    if reg == 'nullrows':\n"
        "        print(json.dumps({'rows': None, 'truncated': False}))\n"
        "    elif reg == 'badrows':\n"
        "        print(json.dumps({'rows': 'not-a-list', 'truncated': False}))\n"
        "    else:\n"
        "        print(json.dumps({'rows': [{'clinic_id': 'C1', 'name': 'Clinic One', 'region': 'west'}], "
        "'truncated': True}))\n",
        encoding="utf-8",
    )
    stub_bin.chmod(stat.S_IRWXU)

    prompt = _json.dumps(
        {
            "question": "Check Bronze HDHP copay",
            "inputs": {"member_id": "M003", "provider_id": "P001", "as_of_date": "2026-11-04"},
        }
    )
    (in_dir / "_request.json").write_text(_json.dumps({"prompt": prompt}), encoding="utf-8")
    ev_out = tmp_path / "v2_ev.ndjson"
    assert (
        run_worker_v2(
            request_path=in_dir / "_request.json",
            input_dir=in_dir,
            output_dir=out_dir,
            paged_dir=paged_dir,
            events_out=ev_out,
            mcp_call_bin=str(stub_bin),
        )
        == 0
    )
    res_doc = _json.loads((out_dir / "response.json").read_text(encoding="utf-8"))
    assert res_doc["architecture_mode"] == "v2"
    assert res_doc["staged_input_count"] == 5
    assert res_doc["paged_plan_path"] == "/paged/bronze.txt"
    assert res_doc["clinics_truncated"] is True
    assert res_doc["coverage"] == "needs_review"

    # Missing plan doc, empty agent_path, path traversal, and URI selector injection degrade cleanly.
    (in_dir / "members.csv").write_text(
        "member_id,plan_id,member_name,region\n"
        "M_MISS,missing_2026,Test,west\n"
        "M_EMPTY,empty_path_2026,Test,west\n"
        "M_BAD,../evil,Test,west\n"
        "M_INJ,acme?at=branch:dev,Test,west\n"
        "M_ESC,escape_path_2026,Test,west\n"
        "M_SYM,sym_path_2026,Test,west\n"
        "M_JSON,bad_json_2026,Test,west\n"
        "M_NULLR,missing_2026,Test,nullrows\n"
        "M_BADR,missing_2026,Test,badrows\n"
        "M_BADREG,missing_2026,Test,bad region!?\n",
        encoding="utf-8",
    )
    for mid in ("M_MISS", "M_EMPTY", "M_BAD", "M_INJ", "M_NULLR"):
        p_miss = _json.dumps(
            {"question": "check", "inputs": {"member_id": mid, "provider_id": "P001", "as_of_date": "2026-11-04"}}
        )
        (in_dir / "_request.json").write_text(_json.dumps({"prompt": p_miss}), encoding="utf-8")
        assert (
            run_worker_v2(
                request_path=in_dir / "_request.json",
                input_dir=in_dir,
                output_dir=out_dir,
                paged_dir=paged_dir,
                events_out=None,
                mcp_call_bin=str(stub_bin),
            )
            == 0
        )
        d_miss = _json.loads((out_dir / "response.json").read_text(encoding="utf-8"))
        assert "missing_plan_document" in d_miss["issues"]
        if mid == "M_NULLR":
            assert d_miss["nearby_clinics"] == []

    # Unconfined agent_path, symlinked agent_path, malformed JSON, bad rows, and bad region MUST raise RuntimeError.
    for mid, err_pat in (
        ("M_ESC", "unsafe agent_path"),
        ("M_SYM", "symlinked agent_path"),
        ("M_JSON", "invalid JSON"),
        ("M_BADR", "non-list rows"),
        ("M_BADREG", "invalid member region"),
    ):
        p_err = _json.dumps(
            {"question": "check", "inputs": {"member_id": mid, "provider_id": "P001", "as_of_date": "2026-11-04"}}
        )
        (in_dir / "_request.json").write_text(_json.dumps({"prompt": p_err}), encoding="utf-8")
        with pytest.raises(RuntimeError, match=err_pat):
            run_worker_v2(
                request_path=in_dir / "_request.json",
                input_dir=in_dir,
                output_dir=out_dir,
                paged_dir=paged_dir,
                events_out=None,
                mcp_call_bin=str(stub_bin),
            )


def test_benefits_v2_e2e_ux_switcher_and_dual_mode_cli(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Exercise v1/v2 UX switcher, NodeBlobCache + provcat-ro + MCP, and dual-mode CLI."""
    probe = probe_bwrap()
    if not probe.ok:
        pytest.skip(f"bwrap unavailable in this environment: {probe.error}")

    import json as _json

    from benefits_navigator.cli import _format_human, main as cli_main, run_cli_direct, run_cli_via_api
    from benefits_navigator.clinic_mcp import DEFAULT_CLINIC_TOKEN, start_clinic_mcp_server
    from benefits_navigator.schema import APP_V2_URI, CODE_PKG_V2_URI
    from provrun import build_rerun_spec

    srv, clinic_port, received_headers = start_clinic_mcp_server()
    monkeypatch.setenv("BENEFITS_CLINIC_TOKEN", DEFAULT_CLINIC_TOKEN)
    try:
        ws = bootstrap_workspace(
            tmp_path / "v2_ws",
            clinic_mcp_url=f"http://127.0.0.1:{clinic_port}/mcp",
        )
        # Idempotent re-bootstrap preserves v2 pins and mcp pin.
        ws_again = bootstrap_workspace(
            tmp_path / "v2_ws",
            clinic_mcp_url=f"http://127.0.0.1:{clinic_port}/mcp",
        )
        assert ws_again.code_pkg_v2_pin == ws.code_pkg_v2_pin
        assert ws_again.profile_v2_pin == ws.profile_v2_pin
        assert ws_again.provider_mcp_pin == ws.provider_mcp_pin

        provui_app = _build_app_from_config(
            AppConfig(
                catalog_config=str(ws.catalog_config),
                catalog_writable=True,
                node_cache=ws.node_cache,
                evidence_db=ws.evidence_db,
                executions_db=ws.executions_db,
                runs_root=ws.runs_root,
                users_file=ws.users_file,
                session_secret="benefits-v2-e2e-test-secret-0123456789abcdef",
                allow_loopback_mcp=True,
            )
        )

        async def _run_web_v2() -> tuple[str, str]:
            async with provui_app.router.lifespan_context(provui_app):
                provui_transport = httpx.ASGITransport(app=provui_app)
                nav_app = create_app(provui_url="http://provui.local", transport=provui_transport)
                nav_transport = httpx.ASGITransport(app=nav_app)
                async with httpx.AsyncClient(base_url="http://nav.local", transport=nav_transport) as client:
                    h = (await client.get("/health")).json()
                    assert h["app_v2_uri"] == APP_V2_URI
                    assert h["code_pkg_v2"] == CODE_PKG_V2_URI

                    tok = (
                        await client.post("/api/login", json={"username": "nav_user", "password": "demo-nav-pass-123"})
                    ).json()["access_token"]
                    hdrs = {"Authorization": f"Bearer {tok}"}

                    # v1 via UX (9 upfront files)
                    r_v1 = await client.post(
                        "/api/check",
                        headers=hdrs,
                        json={
                            "question": "Gold PPO copay?",
                            "inputs": {"member_id": "M001", "provider_id": "P001", "as_of_date": "2026-11-04"},
                            "arch_mode": "v1",
                        },
                    )
                    assert r_v1.status_code == 201, r_v1.text
                    d_v1 = r_v1.json()
                    assert d_v1["arch_mode"] == "v1" and d_v1["verified"] is True

                    # v2 via UX (5 CSVs + provcat-ro paging + brokered clinic MCP)
                    r_v2 = await client.post(
                        "/api/check",
                        headers=hdrs,
                        json={
                            "question": "Check Bronze HDHP copay conflict",
                            "inputs": {"member_id": "M003", "provider_id": "P001", "as_of_date": "2026-11-04"},
                            "arch_mode": "v2",
                            "parent_run": d_v1["run_id"],
                        },
                    )
                    assert r_v2.status_code == 201, r_v2.text
                    d_v2 = r_v2.json()
                    assert d_v2["arch_mode"] == "v2"
                    assert d_v2["app_uri"] == APP_V2_URI
                    assert d_v2["verified"] is True
                    out_v2 = d_v2["output"]
                    assert out_v2["architecture_mode"] == "v2"
                    assert out_v2["staged_input_count"] == 5
                    assert out_v2["paged_plan_path"].startswith("/paged/")
                    assert len(out_v2["nearby_clinics"]) == 2
                    assert out_v2["clinics_truncated"] is True
                    obs = [s["tool"] for s in d_v2["steps"] if s.get("confidence") == "observed"]
                    assert "provcat.stage" in obs and "lookup_clinic" in obs
                    return d_v1["run_id"], d_v2["run_id"]

        v1_id, v2_id = asyncio.run(_run_web_v2())

        # Verify host-only bearer token reached clinic MCP and reverse lineage / build_rerun_spec work.
        assert any(h.get("authorization") == f"Bearer {DEFAULT_CLINIC_TOKEN}" for h in received_headers)
        db = SqliteStore(ws.evidence_db, create=False)
        v1_in = db.inputs(v1_id)
        v2_in = db.inputs(v2_id)
        assert len([i for i in v1_in if i.get("role") != "paged"]) == 9
        assert len([i for i in v2_in if i.get("role") != "paged"]) == 5
        assert len([i for i in v2_in if i.get("role") == "paged"]) == 1
        bronze_uri = "data://acme/benefits/staging/plans/acme_bronze_hdhp_2026.txt"
        assert v2_id in db.runs_reading(bronze_uri)
        rerun_v2 = build_rerun_spec(db, v2_id)
        assert len(rerun_v2["agent"]["inputs"]) == 5
        assert rerun_v2["agent"]["mcp_servers"] == ["mcp://acme/benefits/staging/provider-lookup"]
        assert rerun_v2["agent"]["provcat_ro_prefixes"] == ["data://acme/benefits/staging/plans"]

        # Port-free CLI (--mode direct, standalone on-machine, ZERO provui server!) for both v2 and v1.
        direct_v2 = run_cli_direct(
            workspace_dir=ws.root,
            member_id="M004",
            provider_id="P001",
            arch="v2",
            experiment=CANARY_EXPERIMENT_URI,
            parent_run=v2_id,
        )
        assert direct_v2["mode"] == "direct"
        assert direct_v2["verified"] is True
        assert direct_v2["output"]["paged_plan_path"].startswith("/paged/")
        assert len(direct_v2["output"]["nearby_clinics"]) == 2
        human_txt = _format_human({**direct_v2, "provui_run_url": "http://127.0.0.1:8765/runs/x"})
        assert "Paged plan:" in human_txt and "Clinics:" in human_txt and "Audit URL:" in human_txt

        # CLI main() --mode direct (--json and human text) + missing --workspace error.
        assert (
            cli_main(["--mode", "direct", "--arch", "v1", "--workspace", str(ws.root), "--member", "M001", "--json"])
            == 0
        )
        cli_json = _json.loads(capsys.readouterr().out)
        assert cli_json["mode"] == "direct" and cli_json["arch"] == "v1" and cli_json["verified"] is True
        assert cli_main(["--mode", "direct", "--arch", "v2", "--workspace", str(ws.root), "--member", "M001"]) == 0
        assert "Paged plan:" in capsys.readouterr().out
        with pytest.raises(SystemExit):
            cli_main(["--mode", "direct"])

        # Direct run failure branches: unlinked experiment raises RunSettingError; failed outcome raises RuntimeError.
        from types import SimpleNamespace
        from provrun.errors import RunSettingError

        with pytest.raises(RunSettingError, match="not linked to app"):
            run_cli_direct(
                workspace_dir=ws.root,
                member_id="M001",
                arch="v2",
                experiment="experiment://acme/benefits/staging/navigator/unlinked-exp",
            )

        async def _fake_failed_run(*_a: object, **_kw: object) -> object:
            return SimpleNamespace(status="failed", run_id="r-fail", error="worker exited 1")

        with monkeypatch.context() as mp:
            mp.setattr("provrun.run_agent", _fake_failed_run)
            with pytest.raises(RuntimeError, match="direct run failed"):
                run_cli_direct(workspace_dir=ws.root, member_id="M001", arch="v2")

        # Port-free CLI (--mode api) via mock httpx.BaseTransport (covers auth errors, SSE steps, main --mode api).
        def _api_mock(req: httpx.Request) -> httpx.Response:
            if req.url.path == "/auth/token":
                body = req.content.decode("utf-8")
                if "badpass" in body:
                    return httpx.Response(401, text="denied")
                if "notok" in body:
                    return httpx.Response(200, json={"token_type": "bearer"})
                return httpx.Response(200, json={"access_token": "tok-cli-1"})
            if req.url.path == "/api/v1/runs":
                return httpx.Response(202, json={"execution_id": "exec-20261215T000000Z-11223344", "status": "queued"})
            if req.url.path.endswith("/events"):
                sse = (
                    'data: {"n": 1, "type": "event", "event": "tool_called", "seq": 51, '
                    '"data": {"tool": "provcat.stage", "server_name": "provcat-ro"}}\n\n'
                    'data: {"n": 2, "type": "done", "status": "completed", "run_id": "run-cli-mock-1"}\n\n'
                )
                return httpx.Response(200, content=sse.encode("utf-8"))
            if req.url.path == "/api/v1/evidence/runs/run-cli-mock-1/outputs/response.json":
                return httpx.Response(
                    200,
                    json={
                        "coverage": "conditional",
                        "answer": "$35 copay",
                        "escalation_recommended": False,
                        "paged_plan_path": "/paged/abc",
                        "nearby_clinics": [{"name": "Clinic A"}],
                        "clinics_truncated": True,
                    },
                )
            if req.url.path == "/api/v1/evidence/runs/run-cli-mock-1/verify":
                return httpx.Response(
                    200,
                    json={
                        "ok": True,
                        "problems": [],
                        "pinned": "run://acme/benefits/staging/navigator/online-staging/run-cli-mock-1?at=commit:aaaa",
                    },
                )
            return httpx.Response(404, json={"detail": "not found"})

        tr = httpx.MockTransport(_api_mock)
        with pytest.raises(RuntimeError, match="login failed"):
            run_cli_via_api(provui_url="http://provui.mock", password="badpass", transport=tr)
        with pytest.raises(RuntimeError, match="access_token"):
            run_cli_via_api(provui_url="http://provui.mock", password="notok", transport=tr)
        api_res = run_cli_via_api(
            provui_url="http://provui.mock",
            arch="v2",
            experiment=EXPERIMENT_URI,
            parent_run="run-prev",
            transport=tr,
        )
        assert api_res["mode"] == "api" and api_res["verified"] is True
        assert api_res["steps"][0]["confidence"] == "observed"

        # Exercise cli_main --mode api branch cleanly via monkeypatch.
        monkeypatch.setattr("benefits_navigator.cli.run_cli_via_api", lambda **kw: api_res)
        assert cli_main(["--mode", "api", "--arch", "v2", "--provui-url", "http://127.0.0.1:8765"]) == 0
        assert "Audit URL:" in capsys.readouterr().out
    finally:
        srv.shutdown()
        srv.server_close()


def test_benefits_navigator_v2_hitl_override_worker_and_cross_surface_web(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify worker_v2 HITL override pause/resume and stateless :8010 web cross-surface wait SSE + resolve."""
    import json
    import sys
    import types

    from benefits_navigator.bootstrap import SYNTHETIC_PLANS, SYNTHETIC_TABLES
    from benefits_navigator.schema import OVERRIDE_REVIEW_UI_DOC, OverrideReviewForm
    from benefits_navigator.worker_v2 import _extract_override_threshold, run_worker_v2
    from provrun.hitl import validate_wait_schema
    from provrun.ui_doc import compile_ui_doc

    # 1. OverrideReviewForm schema, ui_doc parity, bootstrap v2 profile, and workflow threshold validation.
    import shutil
    import subprocess

    from benefits_navigator.bootstrap import PROFILE_V2_URI, bootstrap_workspace
    from benefits_navigator.worker_v2 import _OVERRIDE_REVIEW_SCHEMA, _OVERRIDE_REVIEW_UI_DOC
    from benefits_navigator.workflow import evaluate_benefits
    from provevi import read_profile

    schema = OverrideReviewForm.model_json_schema()
    validate_wait_schema(schema)
    ast_doc = compile_ui_doc(OVERRIDE_REVIEW_UI_DOC, schema=schema)
    assert ast_doc["version"] == 1 and any(n["type"] == "table" for n in ast_doc["nodes"])
    # Verify pure-stdlib worker_v2 schema/ui_doc match canonical Pydantic schema.py definitions.
    validate_wait_schema(_OVERRIDE_REVIEW_SCHEMA)
    worker_ast = compile_ui_doc(_OVERRIDE_REVIEW_UI_DOC, schema=_OVERRIDE_REVIEW_SCHEMA)
    assert worker_ast == ast_doc
    assert set(_OVERRIDE_REVIEW_SCHEMA["properties"]) == set(schema["properties"])
    assert _OVERRIDE_REVIEW_SCHEMA["properties"]["decision"]["enum"] == [
        "approve_override",
        "deny_override",
        "request_docs",
    ]

    ws_boot = bootstrap_workspace(tmp_path / "boot_v2_hitl")
    from provcat import Catalog, YamlConfig

    cat_boot = Catalog.open(YamlConfig(ws_boot.catalog_config), cache_root=ws_boot.catalog_cache)
    prof_v2 = read_profile(cat_boot, PROFILE_V2_URI)
    assert prof_v2.resolved.get("human_in_loop", {}).get("enabled") is True

    for bad_thresh in (True, -1, "30"):
        bad_payload = json.dumps(
            {
                "question": "Check",
                "inputs": {
                    "member_id": "M001",
                    "provider_id": "P001",
                    "as_of_date": "2026-11-04",
                    "service_category": "Physical Therapy",
                    "override_threshold_usd": bad_thresh,
                },
            }
        )
        with pytest.raises(ValueError, match="Invalid member, provider, date or question payload"):
            evaluate_benefits(
                bad_payload,
                read_input_text=lambda name: SYNTHETIC_TABLES[name],
                record_step=lambda name, inp, fn: fn(),
            )

    assert _extract_override_threshold("not-json") is None
    assert _extract_override_threshold("[]") is None
    assert _extract_override_threshold(json.dumps({"inputs": "bad"})) is None
    assert _extract_override_threshold(json.dumps({"inputs": {"override_threshold_usd": True}})) is None
    assert _extract_override_threshold(json.dumps({"inputs": {"override_threshold_usd": 30}})) == 30.0

    # 2. Pure-stdlib worker_v2 triggers human.ask() on high-copay threshold (M001 $35 > $30),
    # skips when below threshold ($35 <= $40), handles malformed estimate amount, and handles all decisions.
    in_dir = tmp_path / "in"
    out_dir = tmp_path / "out"
    paged_dir = tmp_path / "paged"
    in_dir.mkdir()
    out_dir.mkdir()
    paged_dir.mkdir()
    for fname, content in SYNTHETIC_TABLES.items():
        (in_dir / fname).write_text(content, encoding="utf-8")
    (paged_dir / "gold.txt").write_text(SYNTHETIC_PLANS["acme_gold_ppo_2026.txt"], encoding="utf-8")
    (paged_dir / "bronze.txt").write_text(SYNTHETIC_PLANS["acme_bronze_hdhp_2026.txt"], encoding="utf-8")

    def _write_req(member_id: str, threshold: float | None) -> Path:
        inp: dict[str, object] = {
            "member_id": member_id,
            "provider_id": "P001",
            "as_of_date": "2026-11-04",
            "service_category": "Physical Therapy",
        }
        if threshold is not None:
            inp["override_threshold_usd"] = threshold
        req_p = in_dir / "_request.json"
        req_p.write_text(
            json.dumps({"prompt": json.dumps({"question": f"Review copay for {member_id}.", "inputs": inp})}),
            encoding="utf-8",
        )
        return req_p

    def _fake_call_mcp(mcp_bin: str, server: str, tool: str, args: dict[str, str]) -> dict[str, object]:
        del mcp_bin
        if server == "provcat-ro" and tool == "provcat.stage":
            uri = str(args.get("uri", ""))
            if "gold" in uri:
                return {"uri": uri, "agent_path": "/paged/gold.txt"}
            return {"uri": uri, "agent_path": "/paged/bronze.txt"}
        if server == "provider-lookup" and tool == "lookup_clinic":
            return {"rows": [{"clinic_id": "C1", "name": "West PT", "region": "west"}], "truncated": False}
        raise AssertionError(f"unexpected mcp call {server}/{tool}")

    class _FakeHumanWaitPaused(SystemExit):
        pass

    with monkeypatch.context() as mp:
        mp.setattr("benefits_navigator.worker_v2._call_mcp", _fake_call_mcp)
        asked: list[dict[str, object]] = []

        def _pause_ask(prompt: str, **kw: object) -> object:
            asked.append({"prompt": prompt, **kw})
            raise _FakeHumanWaitPaused(75)

        fake_tools_pause = types.SimpleNamespace(human=types.SimpleNamespace(ask=_pause_ask))
        mp.setattr("benefits_navigator.worker_v2._load_provrun_tools", lambda: fake_tools_pause)

        # 2a. Non-escalation high-copay trigger: M001 ($35) > threshold ($30) triggers human.ask().
        req_m001_high = _write_req("M001", 30.0)
        with pytest.raises(_FakeHumanWaitPaused) as exc_info:
            run_worker_v2(request_path=req_m001_high, input_dir=in_dir, output_dir=out_dir, paged_dir=paged_dir)
        assert exc_info.value.code == 75
        assert len(asked) == 1
        assert asked[0]["wait_key"] == "benefits-high-value-override"
        assert asked[0]["kind"] == "form"
        assert "M001" in str(asked[0]["prompt"]) and "$30.00" in str(asked[0]["prompt"])
        assert asked[0]["schema"] == _OVERRIDE_REVIEW_SCHEMA
        assert asked[0]["ui_doc"] == _OVERRIDE_REVIEW_UI_DOC
        cb = asked[0]["context"]["cost_breakdown"][0]  # type: ignore[index]
        assert cb["member_id"] == "M001" and cb["estimated_copay_usd"] == 35.0 and cb["escalation"] is False

        # 2b. Below-threshold M001 ($35 <= $40) does NOT call human.ask().
        asked.clear()
        req_m001_ok = _write_req("M001", 40.0)
        rc_ok = run_worker_v2(request_path=req_m001_ok, input_dir=in_dir, output_dir=out_dir, paged_dir=paged_dir)
        assert rc_ok == 0 and asked == []

        # 2c. Non-numeric estimate amount gracefully falls back to None and still pauses when escalated.
        orig_eval = evaluate_benefits

        def _bad_amount_eval(*a: object, **kw: object) -> tuple[str, dict[str, object], dict[str, int]]:
            ans, doc, usg = orig_eval(*a, **kw)  # type: ignore[arg-type]
            doc["estimate"] = {"amount": "not-a-number", "currency": "USD"}
            doc["escalation_recommended"] = True
            return ans, doc, usg

        with mp.context() as mp_bad:
            mp_bad.setattr("benefits_navigator.worker_v2.evaluate_benefits", _bad_amount_eval)
            with pytest.raises(_FakeHumanWaitPaused):
                run_worker_v2(request_path=req_m001_high, input_dir=in_dir, output_dir=out_dir, paged_dir=paged_dir)
            assert asked[-1]["context"]["cost_breakdown"][0]["estimated_copay_usd"] == "n/a"  # type: ignore[index]

        # 2d. Resume paths for M003: approve_override (with amount+notes, and with amount=None/no notes),
        # deny_override, request_docs, and non-dict response.
        req_m003 = _write_req("M003", 30.0)
        for resp_val, expect_amount, expect_esc, expect_substr in [
            (
                {
                    "decision": "approve_override",
                    "approved_copay_usd": 25.0,
                    "reviewer_notes": "Approved under hardship exception.",
                },
                "25.00",
                False,
                "Approved under hardship exception.",
            ),
            (
                {"decision": "approve_override", "approved_copay_usd": None, "reviewer_notes": ""},
                None,
                True,
                "Reviewer override decision: approve_override.",
            ),
            (
                {"decision": "deny_override", "approved_copay_usd": None, "reviewer_notes": "Outside policy"},
                None,
                True,
                "Reviewer override decision: deny_override. Notes: Outside policy",
            ),
            (
                {"decision": "request_docs", "approved_copay_usd": None, "reviewer_notes": "Need EOB"},
                None,
                True,
                "Reviewer override decision: request_docs. Notes: Need EOB",
            ),
            ("unexpected-non-dict", None, True, ""),
        ]:
            mp.setattr(
                "benefits_navigator.worker_v2._load_provrun_tools",
                lambda rv=resp_val: types.SimpleNamespace(human=types.SimpleNamespace(ask=lambda prompt, **kw: rv)),
            )
            rc = run_worker_v2(request_path=req_m003, input_dir=in_dir, output_dir=out_dir, paged_dir=paged_dir)
            assert rc == 0
            out_doc = json.loads((out_dir / "response.json").read_text(encoding="utf-8"))
            if expect_amount is not None:
                assert out_doc["estimate"]["amount"] == expect_amount
                assert out_doc["estimate"]["basis"] == "reviewer_override"
            assert out_doc["escalation_recommended"] is expect_esc
            if expect_substr:
                assert expect_substr in out_doc["answer"]
            if not isinstance(resp_val, dict):
                assert "override_review" not in out_doc

    # Also test _load_provrun_tools helper directly against a temporary /tools/py stub.
    fake_tools_root = tmp_path / "tools_stub"
    (fake_tools_root / "py").mkdir(parents=True)
    (fake_tools_root / "py" / "provrun_tools.py").write_text("MARKER = 'ok'\n", encoding="utf-8")
    from benefits_navigator.worker_v2 import _load_provrun_tools

    with monkeypatch.context() as mp_tools:
        mp_tools.setenv("PROVRUN_TOOLS_DIR", str(fake_tools_root))
        sys.modules.pop("provrun_tools", None)
        try:
            mod = _load_provrun_tools()
            assert getattr(mod, "MARKER", None) == "ok"
        finally:
            sys.modules.pop("provrun_tools", None)
            if str(fake_tools_root / "py") in sys.path:
                sys.path.remove(str(fake_tools_root / "py"))

    # 3. Stateless :8010 web adapter handles 202 waiting_human, proxies SSE with Last-Event-ID,
    # maps 400/401/403/404/409/422/502 cleanly, and loads resumed result.
    state: dict[str, object] = {"resolved": False, "resumed": False, "result_mode": "complete"}
    seen_requests: list[dict[str, object]] = []

    def _hitl_transport(req: httpx.Request) -> httpx.Response:
        path = req.url.path
        if path == "/api/v1/runs":
            body = json.loads(req.content.decode("utf-8"))
            seen_requests.append({"path": path, "body": body})
            assert body["app"] == "app://acme/benefits/staging/navigator/web-v2"
            assert body["surface"] == "react_app"
            return httpx.Response(202, json={"execution_id": "exec-bn-hitl-1", "status": "queued"})
        if path == "/api/v1/executions/exec-bn-hitl-1/events":
            if not state["resumed"]:
                sse = (
                    'data: {"n": 1, "type": "event", "event": "tool_called", "seq": 10, '
                    '"data": {"tool": "provcat.stage", "server_name": "provcat-ro"}}\n\n'
                    'data: {"n": 2, "type": "waiting_human", "status": "waiting_human", '
                    '"execution_id": "exec-bn-hitl-1", "run_id": "run-bn-att1", "wait_id": "wait-bn-1"}\n\n'
                )
            elif state["result_mode"] == "reparked":
                # Replay historical Wait 1 AND wait-less paused frame before live Wait 2!
                sse = (
                    'data: {"n": 1, "type": "paused", "status": "paused", '
                    '"execution_id": "exec-bn-hitl-1", "run_id": "run-bn-att1"}\n\n'
                    'data: {"n": 2, "type": "waiting_human", "status": "waiting_human", '
                    '"execution_id": "exec-bn-hitl-1", "run_id": "run-bn-att1", "wait_id": "wait-bn-1"}\n\n'
                    'data: {"n": 3, "type": "waiting_human", "status": "waiting_human", '
                    '"execution_id": "exec-bn-hitl-1", "run_id": "run-bn-att2", "wait_id": "wait-bn-2"}\n\n'
                )
            elif state["result_mode"] == "failed":
                sse = 'data: {"n": 3, "type": "done", "status": "failed", "run_id": "run-bn-att2"}\n\n'
            elif state["result_mode"] == "forbidden":
                return httpx.Response(403, json={"detail": "denied"})
            else:
                # Replay historical Wait 1 parked frame AND a wait-less paused frame before Attempt 2 done!
                sse = (
                    'data: {"n": 2, "type": "waiting_human", "status": "waiting_human", '
                    '"execution_id": "exec-bn-hitl-1", "run_id": "run-bn-att1", "wait_id": "wait-bn-1"}\n\n'
                    'data: {"n": 3, "type": "paused", "status": "paused", '
                    '"execution_id": "exec-bn-hitl-1", "run_id": "run-bn-att1"}\n\n'
                    'data: {"n": 4, "type": "event", "event": "tool_called", "seq": 20, '
                    '"data": {"tool": "lookup_clinic", "server_name": "provider-lookup"}}\n\n'
                    'data: {"n": 5, "type": "done", "status": "completed", "run_id": "run-bn-att2", '
                    '"artifacts": ["response.json"]}\n\n'
                )
            return httpx.Response(200, content=sse.encode("utf-8"), headers={"Content-Type": "text/event-stream"})
        if path == "/api/v1/executions/exec-bn-hitl-1":
            if state.get("exec_lookup_code"):
                return httpx.Response(int(state["exec_lookup_code"]), json={"detail": "exec error"})
            st = "waiting_human" if state["result_mode"] == "reparked" else "completed"
            meta = {"active_wait_id": "wait-bn-2"} if state["result_mode"] == "reparked" else {}
            return httpx.Response(
                200,
                json={"execution": {"execution_id": "exec-bn-hitl-1", "status": st, "metadata": meta}},
            )
        if path == "/api/v1/waits/wait-bn-1":
            if state.get("wait1_code"):
                return httpx.Response(int(state["wait1_code"]), json={"detail": "wait1 error"})
            return httpx.Response(
                200,
                json={
                    "wait": {
                        "wait_id": "wait-bn-1",
                        "execution_id": "exec-bn-hitl-1",
                        "run_id": "run-bn-att1",
                        "kind": "form",
                        "status": "answered" if state["resolved"] else "active",
                        "prompt_text": "Copay exceeds $30.00",
                        "response_schema": schema,
                        "ui_doc_ast": ast_doc,
                        "context": {"cost_breakdown": [{"member_id": "M003", "estimated_copay_usd": 45.0}]},
                        "required_roles": [],
                        "forbid_self_approval": False,
                        "bodies_redacted": False,
                    },
                    "execution": {"execution_id": "exec-bn-hitl-1", "status": "waiting_human"},
                    "grant_id": "g-1",
                },
            )
        if path == "/api/v1/waits/wait-bn-2":
            if state.get("repark_wait_ok"):
                return httpx.Response(
                    200,
                    json={
                        "wait": {
                            "wait_id": "wait-bn-2",
                            "execution_id": "exec-bn-hitl-1",
                            "kind": "form",
                            "status": "active",
                            "prompt_text": "Second reviewer gate",
                            "required_roles": [],
                            "forbid_self_approval": False,
                            "bodies_redacted": False,
                        },
                        "execution": {"execution_id": "exec-bn-hitl-1", "status": "waiting_human"},
                        "grant_id": "g-2",
                    },
                )
            return httpx.Response(404, json={"detail": "wait-bn-2 missing"})
        if path == "/api/v1/waits/wait-403":
            return httpx.Response(403, json={"detail": "forbidden"})
        if path == "/api/v1/waits/wait-404":
            return httpx.Response(404, json={"detail": "not found"})
        if path == "/api/v1/waits/events":
            assert req.url.params.get("execution_id") == "exec-bn-hitl-1"
            assert req.url.params.get("once") == "true"
            if req.headers.get("Authorization") == "Bearer tok-bad":
                return httpx.Response(401, json={"detail": "unauthorized"})
            last_hdr = req.headers.get("Last-Event-ID")
            last_seq = int(last_hdr) if last_hdr and last_hdr.isdigit() else int(req.url.params.get("after", "0"))
            ev_sse = (
                ""
                if last_seq >= 5
                else (
                    'id: 5\nevent: wait_resolved\ndata: {"seq": 5, "wait_id": "wait-bn-1", '
                    '"execution_id": "exec-bn-hitl-1", "payload": {"status": "answered"}}\n\n'
                )
            )
            return httpx.Response(200, content=ev_sse.encode("utf-8"), headers={"Content-Type": "text/event-stream"})
        if path == "/api/v1/waits/wait-bn-1/resolve":
            body = json.loads(req.content.decode("utf-8"))
            seen_requests.append({"path": path, "body": body})
            assert body["decision"] == "answered"
            if state["resolved"]:
                return httpx.Response(
                    409,
                    json={
                        "detail": {
                            "wait_id": "wait-bn-1",
                            "status": "answered",
                            "decision": "answered",
                            "message": "Already settled in provui /waits.",
                        }
                    },
                )
            state["resolved"] = True
            state["resumed"] = True
            return httpx.Response(
                200,
                json={
                    "resolved": True,
                    "wait": {
                        "wait_id": "wait-bn-1",
                        "execution_id": "exec-bn-hitl-1",
                        "kind": "form",
                        "status": "answered",
                        "decision": "answered",
                        "required_roles": [],
                        "forbid_self_approval": False,
                        "bodies_redacted": False,
                    },
                    "event_seq": 5,
                    "resumed": True,
                    "execution": {"execution_id": "exec-bn-hitl-1", "status": "queued"},
                },
            )
        if path in ("/api/v1/evidence/runs/run-bn-att1/verify", "/api/v1/evidence/runs/run-bn-att2/verify"):
            rid = path.split("/")[5]
            return httpx.Response(
                200,
                json={
                    "ok": True,
                    "problems": [],
                    "pinned": f"run://acme/benefits/staging/navigator/online-staging/{rid}?at=commit:aaaa",
                },
            )
        if path == "/api/v1/evidence/runs/run-bn-att2/outputs/response.json":
            return httpx.Response(
                200,
                json={
                    "coverage": "conditional",
                    "answer": "Reviewer approved $25 copay override.",
                    "estimate": {"amount": "25.00", "currency": "USD", "basis": "reviewer_override"},
                    "escalation_recommended": False,
                    "issues": [],
                    "limitations": [],
                    "citations": [],
                    "source_records_used": {},
                    "override_review": {"decision": "approve_override", "approved_copay_usd": 25.0},
                },
            )
        return httpx.Response(404, json={"detail": f"unhandled {path}"})

    web_app = create_app(provui_url="http://127.0.0.1:8765", transport=httpx.MockTransport(_hitl_transport))
    hdrs = {"Authorization": "Bearer tok-hitl-test"}
    with TestClient(web_app) as tc:
        # UI config exposes high_value_override scenario and index/ui.js have zero unsafe DOM sinks.
        cfg = tc.get("/ui-config").json()
        assert any(s["id"] == "high_value_override" for s in cfg["scenarios"])
        assert "wait-card" in tc.get("/").text
        ui_js = tc.get("/ui.js").text
        for forbidden_sink in ("innerHTML", "outerHTML", "insertAdjacentHTML", "document.write", "eval("):
            assert forbidden_sink not in ui_js
        assert "/api/waits/events" in ui_js

        # POST /api/check parks cleanly with HTTP 202 and verified attempt 1 bundle.
        r_check = tc.post(
            "/api/check",
            headers=hdrs,
            json={
                "question": "Check override for M003",
                "inputs": {
                    "member_id": "M003",
                    "provider_id": "P001",
                    "as_of_date": "2026-11-04",
                    "override_threshold_usd": 30.0,
                },
                "arch_mode": "v2",
            },
        )
        assert r_check.status_code == 202, r_check.text
        c_body = r_check.json()
        assert c_body["status"] == "waiting_human"
        assert c_body["wait_id"] == "wait-bn-1"
        assert c_body["verified"] is True
        assert c_body["provui_wait_url"] == "http://127.0.0.1:8765/waits/wait-bn-1"

        # GET /api/waits/{wait_id}: 200, 401, 400 (invalid id & client ValueError), 403, 404.
        assert tc.get("/api/waits/wait-bn-1", headers=hdrs).status_code == 200
        assert tc.get("/api/waits/wait-bn-1").status_code == 401
        assert tc.get("/api/waits/bad!id", headers=hdrs).status_code == 400
        assert tc.get("/api/waits/wait-403", headers=hdrs).status_code == 403
        assert tc.get("/api/waits/wait-404", headers=hdrs).status_code == 404
        with monkeypatch.context() as mp_val:

            async def _raise_val_wait(self: object, wid: str) -> object:
                del self, wid
                raise ValueError("bad wait id from client")

            mp_val.setattr("provclient.AsyncPlatformClient.get_wait", _raise_val_wait)
            assert tc.get("/api/waits/wait-bn-1", headers=hdrs).status_code == 400

        # GET /api/waits/events: Last-Event-ID validation (400 on non-digit, negative, oversized >4300 digits, >int64),
        # id:<seq> forwarding, cursor filtering, and clean SSE error frame on upstream 401.
        for bad_leid in ("abc", "-1", "1.5", "9" * 5000, str(1 << 63)):
            assert (
                tc.get(
                    "/api/waits/events",
                    headers={**hdrs, "Last-Event-ID": bad_leid},
                    params={"execution_id": "exec-bn-hitl-1", "once": "true"},
                ).status_code
                == 400
            )
        r_sse = tc.get(
            "/api/waits/events",
            headers={**hdrs, "Last-Event-ID": "1"},
            params={"execution_id": "exec-bn-hitl-1", "once": "true"},
        )
        assert r_sse.status_code == 200
        assert "id: 5" in r_sse.text and "event: wait_resolved" in r_sse.text and "wait-bn-1" in r_sse.text
        r_sse_caught_up = tc.get(
            "/api/waits/events",
            headers={**hdrs, "Last-Event-ID": "5"},
            params={"execution_id": "exec-bn-hitl-1", "once": "true"},
        )
        assert r_sse_caught_up.status_code == 200 and "wait_resolved" not in r_sse_caught_up.text
        r_sse_err = tc.get(
            "/api/waits/events",
            headers={"Authorization": "Bearer tok-bad"},
            params={"execution_id": "exec-bn-hitl-1", "once": "true"},
        )
        assert r_sse_err.status_code == 200 and "event: error" in r_sse_err.text

        # POST /api/waits/{wait_id}/resolve: 401, 400, 422, 404, 200, and 409 Conflict with detail.
        assert tc.post("/api/waits/wait-bn-1/resolve", json={"decision": "answered"}).status_code == 401
        assert tc.post("/api/waits/bad!id/resolve", headers=hdrs, json={"decision": "answered"}).status_code == 400
        assert tc.post("/api/waits/wait-bn-1/resolve", headers=hdrs, json={"decision": "invalid"}).status_code == 422
        assert (
            tc.post(
                "/api/waits/wait-bn-1/resolve",
                headers=hdrs,
                json={"decision": "answered", "extra_field": 1},
            ).status_code
            == 422
        )
        with monkeypatch.context() as mp_val:

            async def _raise_val_resolve(self: object, *a: object, **kw: object) -> object:
                del self, a, kw
                raise ValueError("bad resolve payload")

            mp_val.setattr("provclient.AsyncPlatformClient.resolve_wait", _raise_val_resolve)
            assert (
                tc.post("/api/waits/wait-bn-1/resolve", headers=hdrs, json={"decision": "answered"}).status_code == 400
            )
        r_res1 = tc.post(
            "/api/waits/wait-bn-1/resolve",
            headers=hdrs,
            json={
                "decision": "answered",
                "response": {"decision": "approve_override", "approved_copay_usd": 25.0, "reviewer_notes": "ok"},
            },
        )
        assert r_res1.status_code == 200 and r_res1.json()["resumed"] is True
        r_res2 = tc.post(
            "/api/waits/wait-bn-1/resolve",
            headers=hdrs,
            json={"decision": "answered", "response": {"decision": "deny_override"}},
        )
        assert r_res2.status_code == 409
        assert r_res2.json()["detail"]["status"] == "answered"
        assert r_res2.json()["detail"]["wait_id"] == "wait-bn-1"

        # GET /api/executions/{id}/result: 401, 400, reparked, failed (502), forbidden (403), ValueError (400), 200.
        assert tc.get("/api/executions/exec-bn-hitl-1/result").status_code == 401
        assert tc.get("/api/executions/bad!exec/result", headers=hdrs).status_code == 400

        state["result_mode"] = "reparked"
        state["repark_wait_ok"] = True
        r_repark = tc.get("/api/executions/exec-bn-hitl-1/result", headers=hdrs)
        assert r_repark.status_code == 200
        rp_body = r_repark.json()
        assert rp_body["status"] == "waiting_human" and rp_body["wait_id"] == "wait-bn-2"
        assert rp_body["wait"]["prompt_text"] == "Second reviewer gate"
        assert rp_body["provui_wait_url"] == "http://127.0.0.1:8765/waits/wait-bn-2"

        # Stale wait-1 404 still skips wait-1 because metadata.active_wait_id == wait-bn-2!
        state["wait1_code"] = 404
        r_repark_w1_404 = tc.get("/api/executions/exec-bn-hitl-1/result", headers=hdrs)
        assert r_repark_w1_404.status_code == 200 and r_repark_w1_404.json()["wait_id"] == "wait-bn-2"
        state["wait1_code"] = 0

        # Auth/RBAC 401/403 from get_wait or get_execution propagate (never swallowed into HTTP 200)!
        for err_code in (401, 403):
            state["wait1_code"] = err_code
            assert tc.get("/api/executions/exec-bn-hitl-1/result", headers=hdrs).status_code == err_code
            state["wait1_code"] = 0

        # When upstream get_wait fails (404) on live wait-2, checks get_execution and returns parked cleanly.
        state["repark_wait_ok"] = False
        r_repark_err = tc.get("/api/executions/exec-bn-hitl-1/result", headers=hdrs)
        assert r_repark_err.status_code == 200
        assert r_repark_err.json()["wait"] is None and r_repark_err.json()["wait_id"] == "wait-bn-2"

        # Auth/RBAC 401/403 from get_execution fallback also propagate cleanly!
        for err_code in (401, 403):
            state["exec_lookup_code"] = err_code
            assert tc.get("/api/executions/exec-bn-hitl-1/result", headers=hdrs).status_code == err_code
            state["exec_lookup_code"] = 0

        # When get_execution returns 503 transiently on a wait-less paused frame, returns parked cleanly.
        state["exec_lookup_code"] = 503
        r_repark_err2 = tc.get("/api/executions/exec-bn-hitl-1/result", headers=hdrs)
        assert r_repark_err2.status_code == 200
        assert r_repark_err2.json()["status"] == "paused" and r_repark_err2.json()["wait_id"] is None
        assert r_repark_err2.json()["provui_wait_url"] == "http://127.0.0.1:8765/waits"
        state["exec_lookup_code"] = 0

        state["result_mode"] = "failed"
        assert tc.get("/api/executions/exec-bn-hitl-1/result", headers=hdrs).status_code == 502

        state["result_mode"] = "forbidden"
        assert tc.get("/api/executions/exec-bn-hitl-1/result", headers=hdrs).status_code == 403

        with monkeypatch.context() as mp_val:

            async def _raise_val_stream(self: object, *a: object, **kw: object):
                del self, a, kw
                raise ValueError("bad execution id")
                yield  # pragma: no cover

            mp_val.setattr("provclient.AsyncPlatformClient.stream_events", _raise_val_stream)
            assert tc.get("/api/executions/exec-bn-hitl-1/result", headers=hdrs).status_code == 400

        state["result_mode"] = "complete"
        r_final = tc.get("/api/executions/exec-bn-hitl-1/result", headers=hdrs)
        assert r_final.status_code == 200, r_final.text
        f_body = r_final.json()
        assert f_body["verified"] is True
        assert f_body["run_id"] == "run-bn-att2"
        assert f_body["output"]["estimate"]["amount"] == "25.00"

    # 4. Execute ui.js in Node.js to test renderWaitCard XSS href defense, chunked SSE parsing,
    # wait_expired handling, concurrent resolve/SSE race, and resumed=false display!
    node_bin = shutil.which("node")
    if node_bin:
        ui_js_path = Path(__file__).resolve().parents[1] / "src" / "benefits_navigator" / "web" / "ui.js"
        harness = r"""
const fs = require('fs');
const vm = require('vm');
const assert = require('assert');
const src = fs.readFileSync(process.argv[1], 'utf8');

const elems = {};
function makeEl(id) {
  const obj = {
    id, hidden: false, disabled: false, textContent: '', value: '', href: '', className: '',
    children: [], listeners: {},
    addEventListener(ev, fn) { this.listeners[ev] = fn; },
    replaceChildren(...nodes) { this.children = nodes; },
    append(...nodes) { this.children.push(...nodes); },
  };
  elems[id] = obj;
  return obj;
}
[
  'login-form','login-card','login-status','user-banner','user-label','logout-btn','nav-form',
  'scenario','member-id','provider-id','as-of-date','override-threshold','question','submit',
  'new-session','status','empty','result','coverage-pill','verify-pill','run-link','session-label',
  'answer','estimate','steps-list','citations','issues','bundle-uri','raw','session-history',
  'wait-card','wait-title','wait-provui-link','wait-prompt','wait-table-wrap','wait-form',
  'wait-decision','wait-copay','wait-notes','wait-submit','wait-status'
].forEach(makeEl);
elems['wait-decision'].value = 'approve_override';
elems['wait-copay'].value = '25';
elems['wait-notes'].value = 'Approved';

const doc = {
  getElementById(id) { return elems[id] || makeEl(id); },
  createElement(tag) {
    return { tag, className: '', textContent: '', children: [], append(...n) { this.children.push(...n); } };
  },
  querySelectorAll() { return []; },
};

let fetchImpl = async () => ({ ok: true, status: 200, text: async () => '{}' });
const ctx = {
  document: doc,
  console,
  AbortController,
  TextDecoder,
  TextEncoder,
  encodeURIComponent,
  setTimeout,
  clearTimeout,
  fetch: (...args) => fetchImpl(...args),
};
vm.createContext(ctx);
vm.runInContext(
  src + '\n;globalThis.__test = { renderWaitCard, handleWaitResolve, startWaitEventStream,'
  + ' pollResumedResult, clearWaitState, safeHttpUrl, setTok: (t) => { bearerToken = t; },'
  + ' setBase: (b) => { provuiBase = b; }, getActive: () => activeWait };',
  ctx
);
const t = ctx.__test;
t.setTok('tok-1');
t.setBase('http://127.0.0.1:8765');

function sseStreamResp(chunks) {
  let i = 0;
  return {
    ok: true,
    status: 200,
    body: {
      getReader: () => ({
        read: async () => (i < chunks.length ? { value: chunks[i++], done: false } : { done: true }),
      }),
    },
  };
}

function okResultResp(runId) {
  return {
    ok: true,
    status: 200,
    text: async () => JSON.stringify({
      run_id: runId,
      verified: true,
      output: { coverage: 'conditional', answer: 'ok', issues: [], citations: [] },
    }),
  };
}

(async () => {
  // Test 1: reject javascript: href, fall back to safe URL, and parse chunked CRLF wait_resolved SSE.
  let resultCalls = 0;
  fetchImpl = async (url) => {
    if (url.startsWith('/api/waits/events')) {
      const enc = new TextEncoder();
      return sseStreamResp([
        enc.encode('id: 7\r\nevent: wait_resolved\r\n'),
        enc.encode('data: {"wait_id":"w-1","execution_id":"exec-1"}\r\n\r\n'),
      ]);
    }
    if (url.startsWith('/api/executions/exec-1/result')) {
      resultCalls += 1;
      return okResultResp('run-2');
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ runs: [] }) };
  };
  t.renderWaitCard({
    wait_id: 'w-1',
    execution_id: 'exec-1',
    provui_wait_url: 'javascript:alert(1)',
    wait: {
      prompt_text: 'Check copay',
      context: {
        cost_breakdown: [{
          member_id: 'M003',
          plan_id: 'P1',
          estimated_copay_usd: 45,
          threshold_usd: 30,
          escalation: true,
        }],
      },
    },
  });
  assert.strictEqual(elems['wait-provui-link'].href, 'http://127.0.0.1:8765/waits');
  await new Promise((r) => setTimeout(r, 30));
  assert.strictEqual(resultCalls, 1);
  assert.strictEqual(elems['wait-card'].hidden, true);
  assert.strictEqual(t.getActive(), null);

  // Test 2: handleWaitResolve with resumed: false displays resume_error cleanly without hanging.
  fetchImpl = async (url) => {
    if (url.startsWith('/api/waits/events')) {
      return { ok: false, status: 503 };
    }
    if (url.endsWith('/resolve')) {
      return {
        ok: true,
        status: 200,
        text: async () => JSON.stringify({
          resolved: true,
          resumed: false,
          resume_error: 'worker unavailable',
        }),
      };
    }
    return { ok: true, status: 200, text: async () => '{}' };
  };
  t.renderWaitCard({
    wait_id: 'w-2',
    execution_id: 'exec-2',
    provui_wait_url: 'https://provui.example/waits/w-2',
    wait: {},
  });
  assert.strictEqual(elems['wait-provui-link'].href, 'https://provui.example/waits/w-2');
  await t.handleWaitResolve({ preventDefault() {} });
  assert.ok(elems['wait-status'].textContent.includes('worker unavailable'));

  // Test 3: wait_expired SSE updates wait-status and does NOT call /result.
  let expiredResultCalls = 0;
  fetchImpl = async (url) => {
    if (url.startsWith('/api/waits/events')) {
      const enc = new TextEncoder();
      return sseStreamResp([enc.encode('event: wait_expired\ndata: {"wait_id":"w-3"}\n\n')]);
    }
    if (url.includes('/result')) expiredResultCalls += 1;
    return { ok: true, status: 200, text: async () => '{}' };
  };
  t.renderWaitCard({ wait_id: 'w-3', execution_id: 'exec-3', wait: {} });
  await new Promise((r) => setTimeout(r, 30));
  assert.strictEqual(expiredResultCalls, 0);
  assert.ok(elems['wait-status'].textContent.includes('expired'));

  // Test 4: concurrent SSE + handleWaitResolve 409 does not throw TypeError when activeWait becomes null.
  let resolveFetchResolve;
  fetchImpl = async (url) => {
    if (url.startsWith('/api/waits/events')) {
      return { ok: false, status: 503 };
    }
    if (url.endsWith('/resolve')) {
      return await new Promise((r) => {
        resolveFetchResolve = () => r({
          ok: false,
          status: 409,
          text: async () => '{"detail":"already settled"}',
        });
      });
    }
    if (url.includes('/result')) {
      return okResultResp('run-4');
    }
    return { ok: true, status: 200, text: async () => JSON.stringify({ runs: [] }) };
  };
  t.renderWaitCard({ wait_id: 'w-4', execution_id: 'exec-4', wait: {} });
  const pResolve = t.handleWaitResolve({ preventDefault() {} });
  // Simulate SSE clearing activeWait while resolve is in flight.
  await t.pollResumedResult('exec-4');
  assert.strictEqual(t.getActive(), null);
  resolveFetchResolve();
  await pResolve;
  assert.ok(!elems['wait-status'].textContent.startsWith('Error:'));

  // Test 5: stale async resolve/poll after switching to a new wait card (waitGen bumped) does NOT corrupt Wait 2!
  let resolveOld;
  fetchImpl = async (url) => {
    if (url.startsWith('/api/waits/events')) return { ok: false, status: 503 };
    if (url.endsWith('/w-old/resolve')) {
      return await new Promise((r) => {
        resolveOld = () => r({ ok: false, status: 500, text: async () => '{"detail":"old failure"}' });
      });
    }
    return { ok: true, status: 200, text: async () => '{}' };
  };
  t.renderWaitCard({ wait_id: 'w-old', execution_id: 'exec-old', wait: {} });
  const pOld = t.handleWaitResolve({ preventDefault() {} });
  t.renderWaitCard({ wait_id: 'w-new', execution_id: 'exec-new', wait: { prompt_text: 'New wait' } });
  resolveOld();
  await pOld;
  assert.strictEqual(t.getActive().wait_id, 'w-new');
  assert.strictEqual(elems['wait-status'].textContent, '');
  assert.strictEqual(elems['wait-submit'].disabled, false);

  // Test 6: re-parked /result returning Wait 2 renders Wait 2 cleanly with enabled submit button!
  fetchImpl = async (url) => {
    if (url.startsWith('/api/waits/events')) return { ok: false, status: 503 };
    if (url.includes('/exec-repark/result')) {
      return {
        ok: true,
        status: 200,
        text: async () => JSON.stringify({
          status: 'waiting_human',
          execution_id: 'exec-repark',
          wait_id: 'w-second',
          provui_wait_url: 'http://127.0.0.1:8765/waits/w-second',
          wait: { prompt_text: 'Second policy gate' },
        }),
      };
    }
    return { ok: true, status: 200, text: async () => '{}' };
  };
  t.renderWaitCard({ wait_id: 'w-first', execution_id: 'exec-repark', wait: {} });
  await t.pollResumedResult('exec-repark');
  assert.strictEqual(t.getActive().wait_id, 'w-second');
  assert.strictEqual(elems['wait-card'].hidden, false);
  assert.strictEqual(elems['wait-submit'].disabled, false);
  assert.ok(elems['wait-title'].textContent.includes('w-second'));
  assert.strictEqual(elems['wait-prompt'].textContent, 'Second policy gate');
})().catch((e) => { console.error(e); process.exit(1); });
"""
        proc = subprocess.run([node_bin, "-e", harness, str(ui_js_path)], capture_output=True, text=True, timeout=15)
        assert proc.returncode == 0, f"ui.js node harness failed: {proc.stdout}\n{proc.stderr}"
