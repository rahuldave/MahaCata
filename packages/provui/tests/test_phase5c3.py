"""Phase 5C-3 end-to-end tests: Models, Agents, Profiles, Apps, Observed Agent Diff, Web Guard & Eval Polish."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
import yaml
from fastapi.testclient import TestClient
from moto.server import ThreadedMotoServer

from provcat import Catalog, EmptyConfig, YamlConfig
from provevi import AppManifest, EvidenceEvent, SqliteStore, now, read_app, sha256_bytes, write_app
from provui import (
    AllowAllBroker,
    PasswordFileAuthProvider,
    add_user,
    create_app,
    seed_demo,
)
from provui.broker import ActionRequest
from provui.web_guard import resolve_web_route_requirements, verify_web_route_coverage
from provrun.access import Grant

SECRET = "phase5c3-test-secret-0123456789abcdef"


class _SelectiveDenyBroker(AllowAllBroker):
    """Test broker that denies configured (action, resource_prefix) pairs."""

    def __init__(self, deny_rules: list[tuple[str, str]]) -> None:
        super().__init__()
        self.deny_rules = deny_rules

    def decide_action(self, req: ActionRequest) -> Grant:
        for action, prefix in self.deny_rules:
            if (action == "*" or req.action == action) and (
                prefix == "*" or req.resource == prefix or req.resource.startswith(prefix)
            ):
                return Grant(
                    id="g-deny-5c3",
                    decision="deny",
                    uri=req.resource,
                    mode=req.mode,
                    expires_at=None,
                    reason=f"denied {req.action} on {req.resource}",
                    policy="selective-deny",
                )
        return super().decide_action(req)


def _login(client: TestClient, username: str = "alice", password: str = "pass123") -> None:
    resp = client.post("/auth/login", json={"username": username, "password": password})
    assert resp.status_code == 200, resp.text


@pytest.fixture
def env5c3(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Any:
    """Bootstrap a versioned Moto S3 workspace with seed_demo() plus extra observed agent versions & assessments."""
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "demo")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "demo")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    server = ThreadedMotoServer(port=0)
    server.start()
    host, port = server.get_host_and_port()
    endpoint = f"http://{host}:{port}"
    try:
        summary = seed_demo(tmp_path / "ws", s3_endpoint=endpoint, org="acme", env="dev", profile="default")
        users_file = tmp_path / "users.yaml"
        add_user(
            users_file,
            user_id="alice",
            actor="alice@acme.example",
            display_name="Alice",
            org="acme",
            roles=["researcher", "systems", "compliance"],
            password="pass123",
        )
        cfg_path = Path(summary["catalog"])
        db_path = Path(summary["evidence_db"])
        source = YamlConfig(cfg_path, writable=True)
        cat = Catalog.open(source, cache_root=tmp_path / "ws" / "cache")

        # Add a second spec_sha256 version for observed agent diff tests + human/judge numeric assessments (1 vs 1.0)
        w_store = SqliteStore(db_path, create=True)
        for idx, (rid, model_val, instr, temp) in enumerate(
            [
                (
                    "run-20261202T000001Z-11111111",
                    "model://acme/eval/dev/openai/gpt-4o-mini",
                    "Be terse.",
                    0.1,
                ),
                (
                    "run-20261202T000002Z-22222222",
                    "model://acme/eval/dev/anthropic/claude-haiku-4-5",
                    "Cite every figure.",
                    0.5,
                ),
            ]
        ):
            rdir = tmp_path / "ws" / "runs" / rid / "evidence"
            rdir.mkdir(parents=True)
            w = w_store.open_run(rid, rdir)
            e0 = EvidenceEvent(
                run_id=rid,
                seq=0,
                time=now(),
                type="run_created",
                component="test",
                actor="alice@acme.example",
                data={
                    "org": "acme",
                    "domain": "risk",
                    "env": "dev",
                    "mode": "lenient",
                    "agent": "diff-agent",
                    "backend": "litellm",
                    "project": "project://acme/risk/dev/credit-qa",
                    "app_instance": "app://acme/risk/dev/credit-qa/portal",
                    "profile_pin": read_app(cat, "app://acme/risk/dev/credit-qa/portal").app.profile_pin,
                    "experiment": "experiment://acme/risk/dev/credit-qa/baseline",
                    "experiment_pin": "experiment://acme/risk/dev/credit-qa/baseline?at=commit:c1",
                    "experiment_sha256": "a" * 64,
                    "experiment_project": "project://acme/risk/dev/credit-qa",
                    "model_uri": model_val,
                    "model_pinned": f"{model_val}?at=commit:m1",
                    "agent_uri": "agent://acme/risk/dev/revenue-analyst",
                    "agent_pinned": "agent://acme/risk/dev/revenue-analyst?at=commit:a1",
                    "spec": {
                        "name": "diff-agent",
                        "backend": "litellm",
                        "model": model_val,
                        "prompt": f"q{idx}",
                        "instructions": instr,
                        "tools": ["calc"] if idx == 1 else [],
                        "settings": {"temperature": temp, "api_key": "should-be-redacted"},
                        "limits": {"max_turns": 3 + idx},
                        "stream": bool(idx),
                        "output_schema": {"type": "object"} if idx == 1 else None,
                    },
                },
            )
            l0 = e0.line()
            w.append(l0)
            e1 = EvidenceEvent(
                run_id=rid,
                seq=1,
                time=now(),
                type="model_called",
                component="test",
                actor="alice@acme.example",
                data={
                    "model": model_val,
                    "cost_usd": 0.025,
                    "input_tokens": 500,
                    "output_tokens": 120,
                    "cached_tokens": 50,
                },
                prev=sha256_bytes(l0.encode("utf-8")),
            )
            l1 = e1.line()
            w.append(l1)
            e2 = EvidenceEvent(
                run_id=rid,
                seq=2,
                time=now(),
                type="run_completed",
                component="test",
                actor="alice@acme.example",
                data={},
                prev=sha256_bytes(l1.encode("utf-8")),
            )
            w.append(e2.line())
            w.seal({"complete": True})
            w.close()
            # Record numeric 1 (human) vs 1.0 (judge) to verify _agreement_label normalization!
            w_store.record_assessment(
                target_kind="run", target_id=rid, name="exact_num", value=1, source="human", created_by="alice"
            )
            w_store.record_assessment(
                target_kind="run", target_id=rid, name="exact_num", value=1.0, source="judge", created_by="j1"
            )

        yield {
            "tmp_path": tmp_path,
            "endpoint": endpoint,
            "summary": summary,
            "users_file": users_file,
            "source": source,
            "cat": cat,
            "db_path": db_path,
        }
    finally:
        server.stop()


def test_web_guard_phase5c3_registry_and_config_routes() -> None:
    """Verify Phase 5C-3 web_guard mappings for /models, /agents, /profiles, /apps and /config sub-tabs."""
    verify_web_route_coverage()
    assert resolve_web_route_requirements("/models") == [("catalog.read", "*")]
    assert resolve_web_route_requirements("/models/acme/eval/dev/openai/gpt-4o-mini/model.yaml") == [
        ("catalog.read", "model://acme/eval/dev/openai/gpt-4o-mini")
    ]
    assert resolve_web_route_requirements("/agents") == [("catalog.read", "*")]
    assert resolve_web_route_requirements("/agents", {"tab": "observed"}) == [("run.read", "*")]
    assert resolve_web_route_requirements("/agents/observed") == [("run.read", "*")]
    assert resolve_web_route_requirements("/agents/observed/acme/risk/dev/diff-agent") == [
        ("run.read", "agent://acme/risk/dev/diff-agent")
    ]
    assert resolve_web_route_requirements("/agents/acme/risk/dev/revenue-analyst/agent.yaml") == [
        ("catalog.read", "agent://acme/risk/dev/revenue-analyst")
    ]
    assert resolve_web_route_requirements("/profiles/acme/risk/dev/revenue-portal/profile.yaml") == [
        ("catalog.read", "profile://acme/risk/dev/revenue-portal")
    ]
    assert resolve_web_route_requirements("/apps") == [("catalog.read", "*")]
    assert resolve_web_route_requirements("/apps/acme/risk/dev/credit-qa/portal") == [
        ("catalog.read", "project://acme/risk/dev/credit-qa"),
        ("catalog.read", "app://acme/risk/dev/credit-qa/portal"),
    ]
    assert resolve_web_route_requirements("/apps/acme/risk/dev/credit-qa/portal/runs") == [
        ("catalog.read", "project://acme/risk/dev/credit-qa"),
        ("catalog.read", "app://acme/risk/dev/credit-qa/portal"),
        ("run.read", "project://acme/risk/dev/credit-qa"),
        ("run.read", "app://acme/risk/dev/credit-qa/portal"),
    ]
    assert resolve_web_route_requirements("/evaluations/acme/risk/dev/credit-qa/baseline/config/sweep") == [
        ("catalog.read", "experiment://acme/risk/dev/credit-qa/baseline")
    ]
    assert resolve_web_route_requirements("/evaluations/acme/risk/dev/credit-qa/baseline/config/experiment") == [
        ("catalog.read", "experiment://acme/risk/dev/credit-qa/baseline")
    ]


def test_models_agents_profiles_apps_and_eval_polish_apis(env5c3: dict[str, Any]) -> None:
    """Exercise all Phase 5C-3 registry CRUD, diff, preview, pin-drift, and nynpsmws eval endpoints."""
    summary = env5c3["summary"]
    assert len(summary["models"]) == 2
    assert len(summary["agents"]) == 1
    assert len(summary["user_apps"]) == 1

    auth = PasswordFileAuthProvider(users_file=env5c3["users_file"], session_secret=SECRET)
    ro_store = SqliteStore(env5c3["db_path"], create=False)
    app = create_app(
        auth_provider=auth,
        catalog_source=env5c3["source"],
        catalog_cache=env5c3["tmp_path"] / "ws" / "cache",
        evidence_store=ro_store,
    )
    client = TestClient(app)
    _login(client)

    # 1. Models API: list, filter, show, create/edit, reject raw secret
    r_models = client.get("/api/v1/models")
    assert r_models.status_code == 200, r_models.text
    models = r_models.json()["models"]
    assert len(models) == 2
    gpt_item = next(m for m in models if "gpt-4o-mini" in m["uri"])
    assert gpt_item["exact_run_count"] >= 1
    assert gpt_item["cost_usd"] >= 0.025

    assert len(client.get("/api/v1/models", params={"provider": "anthropic"}).json()["models"]) == 1
    assert len(client.get("/api/v1/models", params={"env": "prod", "q": "claude"}).json()["models"]) == 1

    r_mshow = client.get("/api/v1/models/show", params={"uri": gpt_item["uri"]})
    assert r_mshow.status_code == 200, r_mshow.text
    mshow = r_mshow.json()
    assert mshow["valid"] is True
    assert mshow["model"]["provider"] == "openai"
    assert len(mshow["commits"]) >= 1
    assert len(mshow["runs"]["exact_uri"]) >= 1
    assert mshow["permissions"]["effective"]

    # Reject raw secret in credential_ref
    r_bad_m = client.post(
        "/api/v1/models",
        json={
            "uri": "model://acme/eval/dev/openai/bad-key",
            "spec": {
                "provider": "openai",
                "pinned_model_id": "gpt-4o-mini",
                "endpoint": {"kind": "direct", "credential_ref": "sk-raw-secret-123"},
            },
        },
    )
    assert r_bad_m.status_code == 400

    # Create valid model via raw YAML
    r_new_m = client.post(
        "/api/v1/models",
        json={
            "uri": "model://acme/eval/dev/openai/gpt-4o",
            "yaml": yaml.safe_dump(
                {
                    "provider": "openai",
                    "pinned_model_id": "gpt-4o-2024-08-06",
                    "backend": "litellm",
                    "endpoint": {"kind": "direct", "credential_ref": "env:OPENAI_API_KEY"},
                    "pricing_usd_per_1m": {"input": 2.5, "output": 10.0},
                }
            ),
            "message": "register gpt-4o",
        },
    )
    assert r_new_m.status_code == 200, r_new_m.text
    assert r_new_m.json()["model"]["pinned_model_id"] == "gpt-4o-2024-08-06"

    # 2. Agents Manifests API: list, show with dependency graph, reject org=='observed', create valid
    r_ags = client.get("/api/v1/agents/manifests")
    assert r_ags.status_code == 200, r_ags.text
    assert len(r_ags.json()["agents"]) == 1
    ag_uri = r_ags.json()["agents"][0]["uri"]

    r_agshow = client.get("/api/v1/agents/manifests/show", params={"uri": ag_uri})
    assert r_agshow.status_code == 200, r_agshow.text
    agshow = r_agshow.json()
    assert agshow["valid"] is True
    assert any(d["kind"] == "model" and d["status"] == "pinned" for d in agshow["dependencies"])
    assert any(d["kind"] == "prompt" and d["status"] == "literal" for d in agshow["dependencies"])
    assert len(agshow["runs"]) >= 2

    r_obs_org = client.post(
        "/api/v1/agents/manifests",
        json={"uri": "agent://observed/risk/dev/nope", "spec": {"model": "openai/gpt-4o-mini"}},
    )
    assert r_obs_org.status_code == 400

    r_new_ag = client.post(
        "/api/v1/agents/manifests",
        json={
            "uri": "agent://acme/risk/dev/second-analyst",
            "spec": {"model": gpt_item["uri"], "system_prompt": "Check numbers.", "tools": ["calc"]},
            "message": "add second analyst",
        },
    )
    assert r_new_ag.status_code == 200, r_new_ag.text
    assert any("unpinned" in w for w in r_new_ag.json()["warnings"])

    # 3. Observed Agents API + Side-by-Side Diff (placed BEFORE /agents/{name:path})
    r_obs_list = client.get("/api/v1/agents")
    assert r_obs_list.status_code == 200
    assert any(a["id"] == "acme/risk/dev/diff-agent" for a in r_obs_list.json()["agents"])

    r_obs_show = client.get("/api/v1/agents/acme/risk/dev/diff-agent")
    assert r_obs_show.status_code == 200
    vers = r_obs_show.json()["agent"]["versions"]
    assert len(vers) == 2

    r_diff = client.get(
        "/api/v1/agents/diff",
        params={
            "name": "acme/risk/dev/diff-agent",
            "left_sha": vers[0]["spec_sha256"][:10],
            "right_sha": vers[1]["spec_sha256"][:10],
        },
    )
    assert r_diff.status_code == 200, r_diff.text
    diff_body = r_diff.json()
    assert diff_body["bodies_redacted"] is False
    by_field = {f["field"]: f for f in diff_body["fields"]}
    assert by_field["model"]["changed"] is True
    assert by_field["tools"]["changed"] is True
    assert by_field["instructions"]["changed"] is True
    # Secret-like key in settings must be sanitized!
    assert by_field["settings"]["left"]["api_key"] == "***"
    assert by_field["settings"]["right"]["api_key"] == "***"

    # 4. Profiles API: list (with fixed {org} target!), show chain, preview, commit YAML, strict parent check
    r_profs = client.get("/api/v1/profiles")
    assert r_profs.status_code == 200, r_profs.text
    profs = r_profs.json()["profiles"]
    assert len(profs) == 2
    child_prof = next(p for p in profs if p["name"] == "revenue-portal")
    assert child_prof["bound_apps_count"] == 1

    r_pshow = client.get("/api/v1/profiles/show", params={"uri": child_prof["uri"]})
    assert r_pshow.status_code == 200, r_pshow.text
    pshow = r_pshow.json()
    assert len(pshow["chain"]) == 2
    assert len(pshow["bound_apps"]) == 1
    assert pshow["bound_apps"][0]["pin_drift"] is False
    assert len(pshow["runs"]) >= 2

    # Preview loosening authority level before committing
    r_prev = client.post(
        "/api/v1/profiles/preview",
        json={
            "uri": child_prof["uri"],
            "spec": {
                "metadata": {"name": "revenue-portal", "lifecycle_status": "draft"},
                "inheritance": {"parent": "profile://acme/platform/dev/enterprise-base"},
                "authority": {"default_level": "L3_LOW_RISK_ACTION"},
            },
        },
    )
    assert r_prev.status_code == 200, r_prev.text
    prev_body = r_prev.json()
    assert prev_body["valid"] is True
    assert any("authority.default_level loosened" in w for w in prev_body["warnings"])

    # Commit a new version of child profile so portal app shows Pin Drift!
    r_pwrite = client.post(
        "/api/v1/profiles",
        json={
            "uri": child_prof["uri"],
            "yaml": yaml.safe_dump(
                {
                    "api_version": "mahacata.profile/v0.1",
                    "kind": "ApplicationProfile",
                    "metadata": {"name": "revenue-portal", "lifecycle_status": "approved"},
                    "inheritance": {"parent": "profile://acme/platform/dev/enterprise-base"},
                    "authority": {"default_level": "L1_DRAFT"},
                }
            ),
            "message": "approve revenue portal profile",
        },
    )
    assert r_pwrite.status_code == 200, r_pwrite.text

    # 5. User-facing Apps Show API: verify pin_drift detected!
    portal_uri = "app://acme/risk/dev/credit-qa/portal"
    r_ashow = client.get("/api/v1/projects/apps/show", params={"uri": portal_uri})
    assert r_ashow.status_code == 200, r_ashow.text
    ashow = r_ashow.json()
    assert ashow["app"]["name"] == "Credit Q&A Portal"
    assert ashow["profile"]["status"] == "resolved"
    assert ashow["profile"]["pin_drift"] is True
    assert len(ashow["runs"]) >= 2

    # 6. Eval polish (nynpsmws): ?project= on eval endpoints, kappa normalization, show_experiment project key
    proj_uri = "project://acme/risk/dev/credit-qa"
    r_esum = client.get("/api/v1/evals/summary", params={"project": proj_uri})
    assert r_esum.status_code == 200 and r_esum.json()["total_runs"] >= 2
    r_elb = client.get("/api/v1/evals/leaderboard", params={"project": proj_uri})
    assert r_elb.status_code == 200 and len(r_elb.json()["rows"]) >= 1
    r_eruns = client.get("/api/v1/evals/runs", params={"project": proj_uri})
    assert r_eruns.status_code == 200 and r_eruns.json()["total"] >= 2

    # Numeric 1 vs 1.0 in judge progression produces 2 agreeing pairs!
    r_prog = client.get(
        "/api/v1/evals/judges/progression",
        params={"experiment": "experiment://acme/risk/dev/credit-qa/baseline", "metric_name": "exact_num"},
    )
    assert r_prog.status_code == 200
    prog_rows = r_prog.json()["progression"]
    assert prog_rows and prog_rows[0]["agreement_pairs"] == 2

    # noun_api show_experiment includes project alongside app
    r_expshow = client.get("/api/v1/experiments/show", params={"uri": "experiment://acme/risk/dev/credit-qa/baseline"})
    assert r_expshow.status_code == 200
    assert r_expshow.json()["experiment"]["project"] == proj_uri
    assert r_expshow.json()["versions"][0]["project"] == proj_uri


def test_security_redaction_broker_boundaries_and_path_scrubbing(env5c3: dict[str, Any]) -> None:
    """Verify inline redaction, evidence.bodies gating on agent diff, and no existence oracle."""
    auth = PasswordFileAuthProvider(users_file=env5c3["users_file"], session_secret=SECRET)
    ro_store = SqliteStore(env5c3["db_path"], create=False)

    # Deny model:// and profile:// reads AND evidence.bodies on runs!
    broker = _SelectiveDenyBroker(
        [
            ("catalog.read", "model://acme/eval/dev/openai/gpt-4o-mini"),
            ("catalog.read", "profile://acme/risk/dev/revenue-portal"),
            ("evidence.bodies", "run://"),
        ]
    )
    app = create_app(
        auth_provider=auth,
        broker=broker,
        catalog_source=env5c3["source"],
        catalog_cache=env5c3["tmp_path"] / "ws" / "cache",
        evidence_store=ro_store,
    )
    client = TestClient(app)
    _login(client)

    # Denied model returns 403 (never 404 existence oracle) even for nonexistent model under denied prefix
    assert (
        client.get("/api/v1/models/show", params={"uri": "model://acme/eval/dev/openai/gpt-4o-mini"}).status_code == 403
    )

    # Agent manifest detail succeeds while redacting denied model:// dependency inline!
    r_ag = client.get("/api/v1/agents/manifests/show", params={"uri": "agent://acme/risk/dev/revenue-analyst"})
    assert r_ag.status_code == 200, r_ag.text
    model_dep = next(d for d in r_ag.json()["dependencies"] if d["kind"] == "model")
    assert model_dep["status"] == "redacted"

    # User-facing App detail succeeds while redacting denied profile:// inline (omitting warnings/pin_drift)!
    r_app = client.get("/api/v1/projects/apps/show", params={"uri": "app://acme/risk/dev/credit-qa/portal"})
    assert r_app.status_code == 200, r_app.text
    assert r_app.json()["profile"] == {"uri": "profile://acme/risk/dev/revenue-portal", "status": "redacted"}

    # Observed agent diff succeeds for base spec fields while redacting body-tier fields when evidence.bodies is denied!
    r_obs = client.get("/api/v1/agents/acme/risk/dev/diff-agent")
    vers = r_obs.json()["agent"]["versions"]
    r_diff = client.get(
        "/api/v1/agents/diff",
        params={
            "name": "acme/risk/dev/diff-agent",
            "left_sha": vers[0]["spec_sha256"],
            "right_sha": vers[1]["spec_sha256"],
        },
    )
    assert r_diff.status_code == 200
    diff_body = r_diff.json()
    assert diff_body["bodies_redacted"] is True
    body_fields = [f for f in diff_body["fields"] if f["tier"] == "body"]
    assert all(f["redacted"] is True and f["left"] is None and f["right"] is None for f in body_fields)

    # Writing an agent referencing a denied model:// returns 403 before resolving
    r_w = client.post(
        "/api/v1/agents/manifests",
        json={
            "uri": "agent://acme/risk/dev/denied-ref",
            "spec": {"model": "model://acme/eval/dev/openai/gpt-4o-mini"},
        },
    )
    assert r_w.status_code == 403

    # Sweep lint enforces catalog.read on setup["agent"]!
    broker_no_agent = _SelectiveDenyBroker([("catalog.read", "agent://acme/risk/dev/revenue-analyst")])
    app2 = create_app(
        auth_provider=auth,
        broker=broker_no_agent,
        catalog_source=env5c3["source"],
        catalog_cache=env5c3["tmp_path"] / "ws" / "cache",
        evidence_store=ro_store,
    )
    c2 = TestClient(app2)
    _login(c2)
    r_lint = c2.post(
        "/api/v1/evals/lint",
        json={
            "sweep": {
                "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
                "setups": [{"name": "s1", "agent": "agent://acme/risk/dev/revenue-analyst"}],
                "questions": [{"id": "q1", "prompt": "hi"}],
            }
        },
    )
    assert r_lint.status_code == 403

    # MF-1: Allowed agent:// whose agent.yaml references DENIED model:// must return 403 on lint AND sweeps!
    r_trans_lint = client.post(
        "/api/v1/evals/lint",
        json={
            "sweep": {
                "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
                "setups": [{"name": "s1", "agent": "agent://acme/risk/dev/revenue-analyst"}],
                "questions": [{"id": "q1", "prompt": "hi"}],
            }
        },
    )
    assert r_trans_lint.status_code == 403

    # MF-2: Trailing /model.yaml in agent.yaml STILL enforces folder broker check on show (redacted) & POST (403)
    full_app = create_app(
        auth_provider=auth,
        catalog_source=env5c3["source"],
        catalog_cache=env5c3["tmp_path"] / "ws" / "cache",
        evidence_store=ro_store,
    )
    c_full = TestClient(full_app)
    _login(c_full)
    r_trail = c_full.post(
        "/api/v1/agents/manifests",
        json={
            "uri": "agent://acme/risk/dev/trailing-model-ref",
            "spec": {"model": "model://acme/eval/dev/openai/gpt-4o-mini/model.yaml"},
        },
    )
    assert r_trail.status_code == 200, r_trail.text
    r_trail_show = client.get(
        "/api/v1/agents/manifests/show", params={"uri": "agent://acme/risk/dev/trailing-model-ref"}
    )
    assert r_trail_show.status_code == 200
    assert r_trail_show.json()["dependencies"][0]["status"] == "redacted"
    assert (
        client.post(
            "/api/v1/agents/manifests",
            json={
                "uri": "agent://acme/risk/dev/denied-trailing",
                "spec": {"model": "model://acme/eval/dev/openai/gpt-4o-mini/model.yaml"},
            },
        ).status_code
        == 403
    )

    # MF-3: Profile self-cycle / mutual cycle rejected on BOTH preview (valid: False) and POST (400)
    r_cyc_prev = c_full.post(
        "/api/v1/profiles/preview",
        json={
            "uri": "profile://acme/platform/dev/enterprise-base",
            "spec": {
                "metadata": {"name": "enterprise-base"},
                "inheritance": {"parent": "profile://acme/risk/dev/revenue-portal"},
            },
        },
    )
    assert r_cyc_prev.status_code == 200 and r_cyc_prev.json()["valid"] is False
    assert "cycle" in (r_cyc_prev.json()["error"] or "").lower()
    r_cyc_write = c_full.post(
        "/api/v1/profiles",
        json={
            "uri": "profile://acme/platform/dev/enterprise-base",
            "spec": {
                "metadata": {"name": "enterprise-base"},
                "inheritance": {"parent": "profile://acme/risk/dev/revenue-portal"},
            },
        },
    )
    assert r_cyc_write.status_code == 400 and "cycle" in r_cyc_write.text.lower()

    # MF-4: DELETE /projects/apps checks derived project BEFORE SQLite (403, not 404);
    # POST /models checks broker BEFORE invalid YAML parsing (403, not 400)
    broker_mf4 = _SelectiveDenyBroker(
        [
            ("catalog.delete", "project://acme/risk/dev/credit-qa"),
            ("catalog.write", "model://acme/eval/dev/openai/denied-write"),
            ("run.read", "experiment://acme/risk/dev/credit-qa/baseline"),
        ]
    )
    app_mf4 = create_app(
        auth_provider=auth,
        broker=broker_mf4,
        catalog_source=env5c3["source"],
        catalog_cache=env5c3["tmp_path"] / "ws" / "cache",
        evidence_store=ro_store,
    )
    c_mf4 = TestClient(app_mf4)
    _login(c_mf4)
    assert (
        c_mf4.delete(
            "/api/v1/projects/apps", params={"uri": "app://acme/risk/dev/credit-qa/does-not-exist"}
        ).status_code
        == 403
    )
    assert (
        c_mf4.post(
            "/api/v1/models",
            json={"uri": "model://acme/eval/dev/openai/denied-write", "yaml": "not: [valid"},
        ).status_code
        == 403
    )

    # MF-5: Denied run.read on first_run redacts first_run in GET /agents AND blocks body fields in GET /agents/diff
    r_ag_list = c_mf4.get("/api/v1/agents")
    assert r_ag_list.status_code == 200
    diff_ag = next(a for a in r_ag_list.json()["agents"] if a["id"] == "acme/risk/dev/diff-agent")
    assert diff_ag["first_run"] is None
    r_diff_mf5 = c_mf4.get(
        "/api/v1/agents/diff",
        params={
            "name": "acme/risk/dev/diff-agent",
            "left_sha": vers[0]["spec_sha256"],
            "right_sha": vers[1]["spec_sha256"],
        },
    )
    assert r_diff_mf5.status_code == 200 and r_diff_mf5.json()["bodies_redacted"] is True

    # MF-7: project:// lookup resolves seeded revenue-assistant project record
    r_rev_proj = c_full.get("/api/v1/projects/show", params={"uri": "project://acme/risk/dev/revenue-assistant"})
    assert r_rev_proj.status_code == 200
    assert r_rev_proj.json()["project"]["uri"] == "project://acme/risk/dev/revenue-assistant"

    # R2-MF-1: Whitespace-padded setup.agent and models:[""] STILL enforce transitive model:// broker check (403)
    for bad_setup in (
        {"name": "s1", "agent": "  agent://acme/risk/dev/revenue-analyst  "},
        {"name": "s1", "agent": "agent://acme/risk/dev/revenue-analyst", "models": [""]},
    ):
        r_r2_1 = client.post(
            "/api/v1/evals/lint",
            json={
                "sweep": {
                    "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
                    "setups": [bad_setup],
                    "questions": [{"id": "q1", "prompt": "hi"}],
                }
            },
        )
        assert r_r2_1.status_code == 403

    # R3-MF-1: Stage selector (?at=stage:prod) keyed on folder URI STILL enforces transitive model:// broker check (403)
    ag_commits = Catalog.open(env5c3["source"], cache_root=env5c3["tmp_path"] / "ws" / "cache").log(
        "agent://acme/risk/dev/revenue-analyst", limit=1
    )
    assert ag_commits
    raw_cfg = env5c3["source"].raw()
    raw_cfg.setdefault("stages", {})["agent://acme/risk/dev/revenue-analyst"] = {"prod": f"commit:{ag_commits[0].id}"}
    env5c3["source"].save(raw_cfg)
    r_stage_lint = client.post(
        "/api/v1/evals/lint",
        json={
            "sweep": {
                "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
                "setups": [{"name": "s1", "agent": "agent://acme/risk/dev/revenue-analyst?at=stage:prod"}],
                "questions": [{"id": "q1", "prompt": "hi"}],
            }
        },
    )
    assert r_stage_lint.status_code == 403, r_stage_lint.text

    # R2-MF-3: Invalid inheritance.parent filename returns valid:False on preview (200) and 400 on POST (never 500!)
    for bad_parent in ("profile://acme/risk/dev/base/other.yaml", "profile://acme/profile.yaml"):
        r_bad_prev = c_full.post(
            "/api/v1/profiles/preview",
            json={
                "uri": "profile://acme/risk/dev/revenue-portal",
                "spec": {"metadata": {"name": "x"}, "inheritance": {"parent": bad_parent}},
            },
        )
        assert r_bad_prev.status_code == 200 and r_bad_prev.json()["valid"] is False
        r_bad_post = c_full.post(
            "/api/v1/profiles",
            json={
                "uri": "profile://acme/risk/dev/revenue-portal",
                "spec": {"metadata": {"name": "x"}, "inheritance": {"parent": bad_parent}},
            },
        )
        assert r_bad_post.status_code == 400


def test_r2_mf2_enqueue_sweep_broker_before_confinement(tmp_path: Path, env5c3: dict[str, Any]) -> None:
    """R2-MF-2: enqueue_sweep enforces PermissionBroker BEFORE unrooted-file confinement checks (403, not 400)."""
    from provcat import YamlConfig
    from provrun import SqliteExecutionStore
    from provui.jobs import JobSupervisor

    unrooted_cfg = tmp_path / "unrooted.yaml"
    unrooted_cfg.write_text(
        yaml.safe_dump(
            {
                "stores": {"host-file": {"driver": "file"}},
                "schemes": {
                    "project": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "host-file:///{org}/{domain}/{env}/{path}",
                    },
                    "experiment": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "host-file:///{org}/{domain}/{env}/{path}",
                    },
                    "agent": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "host-file:///{org}/{domain}/{env}/{path}",
                    },
                    "model": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "host-file:///{org}/{domain}/{env}/{path}",
                    },
                },
            }
        ),
        encoding="utf-8",
    )
    auth = PasswordFileAuthProvider(users_file=env5c3["users_file"], session_secret=SECRET)
    ro_store = SqliteStore(env5c3["db_path"], create=False)
    broker = _SelectiveDenyBroker(
        [
            ("catalog.read", "project://acme/risk/dev/denied-proj"),
            ("catalog.read", "agent://acme/risk/dev/denied-agent"),
            ("catalog.read", "experiment://acme/risk/dev/credit-qa/denied-exp"),
        ]
    )
    sup = JobSupervisor(
        SqliteExecutionStore(tmp_path / "executions.db"),
        work_dir=tmp_path / "jobs",
        catalog_config=str(unrooted_cfg),
        catalog_cache=tmp_path / "cache",
        evidence_db=env5c3["db_path"],
        runs_root=tmp_path / "runs",
    )
    app = create_app(
        auth_provider=auth,
        broker=broker,
        catalog_source=YamlConfig(unrooted_cfg),
        catalog_cache=tmp_path / "cache",
        evidence_store=ro_store,
        job_supervisor=sup,
    )
    client = TestClient(app)
    _login(client)

    # 1. Denied unrooted project -> 403 (NOT 400 confinement leak)
    r1 = client.post(
        "/api/v1/evals/sweeps",
        json={
            "sweep": {
                "project": "project://acme/risk/dev/denied-proj",
                "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
                "setups": [{"name": "s1", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
                "questions": [{"id": "q1", "prompt": "hi"}],
            }
        },
    )
    assert r1.status_code == 403, r1.text

    # 2. Denied unrooted experiment -> 403 (NOT 400 confinement leak)
    r2 = client.post(
        "/api/v1/evals/sweeps",
        json={
            "sweep": {
                "experiment": "experiment://acme/risk/dev/credit-qa/denied-exp",
                "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
                "setups": [{"name": "s1", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
                "questions": [{"id": "q1", "prompt": "hi"}],
            }
        },
    )
    assert r2.status_code == 403, r2.text

    # 3. Denied unrooted agent -> 403 (NOT 400 confinement leak)
    r3 = client.post(
        "/api/v1/evals/sweeps",
        json={
            "sweep": {
                "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
                "setups": [{"name": "s1", "agent": "agent://acme/risk/dev/denied-agent"}],
                "questions": [{"id": "q1", "prompt": "hi"}],
            }
        },
    )
    assert r3.status_code == 403, r3.text

    # 4. Granted unrooted agent -> 400 confinement rejection
    r4 = client.post(
        "/api/v1/evals/sweeps",
        json={
            "sweep": {
                "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
                "setups": [{"name": "s1", "agent": "agent://acme/risk/dev/allowed-unrooted"}],
                "questions": [{"id": "q1", "prompt": "hi"}],
            }
        },
    )
    assert r4.status_code == 400, r4.text

    # 5. Granted unrooted project (no experiment) -> 400 confinement rejection before read_project
    r5 = client.post(
        "/api/v1/evals/sweeps",
        json={
            "sweep": {
                "project": "project://acme/risk/dev/allowed-unrooted-proj",
                "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
                "setups": [{"name": "s1", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
                "questions": [{"id": "q1", "prompt": "hi"}],
            }
        },
    )
    assert r5.status_code == 400, r5.text

    # 5b. Granted unrooted model (no agent) -> passes broker, caught by _assert_sweep_confined (400)
    r5b = client.post(
        "/api/v1/evals/sweeps",
        json={
            "sweep": {
                "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
                "setups": [{"name": "s1", "backend": "litellm", "model": "model://acme/eval/dev/openai/unrooted"}],
                "questions": [{"id": "q1", "prompt": "hi"}],
            }
        },
    )
    assert r5b.status_code == 400, r5b.text

    # 6. Granted agent on confined store referencing DENIED transitive model -> 403 on enqueue_sweep!
    broker_m = _SelectiveDenyBroker([("catalog.read", "model://acme/eval/dev/openai/gpt-4o-mini")])
    sup_m = JobSupervisor(
        SqliteExecutionStore(tmp_path / "executions2.db"),
        work_dir=tmp_path / "jobs2",
        catalog_config=str(env5c3["tmp_path"] / "ws" / "provcat.yaml"),
        catalog_cache=env5c3["tmp_path"] / "ws" / "cache",
        evidence_db=env5c3["db_path"],
        runs_root=tmp_path / "runs2",
    )
    app_m = create_app(
        auth_provider=auth,
        broker=broker_m,
        catalog_source=env5c3["source"],
        catalog_cache=env5c3["tmp_path"] / "ws" / "cache",
        evidence_store=ro_store,
        job_supervisor=sup_m,
    )
    c_m = TestClient(app_m)
    _login(c_m)
    r6 = c_m.post(
        "/api/v1/evals/sweeps",
        json={
            "sweep": {
                "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
                "setups": [{"name": "s1", "agent": "agent://acme/risk/dev/revenue-analyst"}],
                "questions": [{"id": "q1", "prompt": "hi"}],
            }
        },
    )
    assert r6.status_code == 403, r6.text

    # 7. Granted catalog.read on transitive model but DENIED run.create on transitive model -> 403!
    broker_rc = _SelectiveDenyBroker([("run.create", "model://acme/eval/dev/openai/gpt-4o-mini")])
    app_rc = create_app(
        auth_provider=auth,
        broker=broker_rc,
        catalog_source=env5c3["source"],
        catalog_cache=env5c3["tmp_path"] / "ws" / "cache",
        evidence_store=ro_store,
        job_supervisor=sup_m,
    )
    c_rc = TestClient(app_rc)
    _login(c_rc)
    r7 = c_rc.post(
        "/api/v1/evals/sweeps",
        json={
            "sweep": {
                "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
                "setups": [{"name": "s1", "agent": "agent://acme/risk/dev/revenue-analyst"}],
                "questions": [{"id": "q1", "prompt": "hi"}],
            }
        },
    )
    assert r7.status_code == 403, r7.text


def test_phase5c3_unit_helpers_coverage(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Exercise all Phase 5C-3 helper edge branches across worker, eval_api, jobs_api and catalog_api."""
    import asyncio
    from types import SimpleNamespace

    from fastapi import HTTPException
    from provcat import Catalog, NotFound, YamlConfig
    from provrun import SweepSpec, write_agent, write_model
    from provui import catalog_api as cat_mod
    from provui import eval_api as eval_mod
    from provui import jobs_api as jobs_mod
    from provui import worker as worker_mod

    # 1. worker.py manifest helpers
    assert worker_mod._manifest_folder_and_file_uris("bad uri\x00", "agent.yaml")[0] == "bad uri\x00"
    assert worker_mod._manifest_folder_and_file_uris("agent://acme/r/d/a/agent.yaml", "agent.yaml") == (
        "agent://acme/r/d/a",
        "agent://acme/r/d/a/agent.yaml",
        "agent://acme/r/d/a/agent.yaml",
    )

    for d in ("models", "agents", "prompts", "skills", "profiles"):
        (tmp_path / d).mkdir()
    cfg_path = tmp_path / "local.yaml"
    cfg_path.write_text(
        yaml.safe_dump(
            {
                "stores": {
                    "s-models": {"driver": "file", "root": str(tmp_path / "models")},
                    "s-agents": {"driver": "file", "root": str(tmp_path / "agents")},
                    "s-prompts": {"driver": "file", "root": str(tmp_path / "prompts")},
                    "s-skills": {"driver": "file", "root": str(tmp_path / "skills")},
                    "s-profiles": {"driver": "file", "root": str(tmp_path / "profiles")},
                },
                "schemes": {
                    "model": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "s-models:///{org}/{domain}/{env}/{path}",
                        "tenant": "org",
                    },
                    "agent": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "s-agents:///{org}/{domain}/{env}/{path}",
                        "tenant": "org",
                    },
                    "prompt": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "s-prompts:///{org}/{domain}/{env}/{path}",
                        "tenant": "org",
                    },
                    "skill": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "s-skills:///{org}/{domain}/{env}/{path}",
                        "tenant": "org",
                    },
                    "profile": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "s-profiles:///{org}/{domain}/{env}/{path}",
                        "tenant": "org",
                    },
                },
                "entries": {
                    "model://acme/eval/dev/openai/explicit/model.yaml": {
                        "target": "s-models:///acme/eval/dev/openai/explicit/model.yaml"
                    },
                    "model://acme/eval/dev/openai/entry-root": {
                        "target": "s-models:///acme/eval/dev/openai/entry-root"
                    },
                    "agent://acme/risk/dev/single-file-agent": {
                        "target": "s-agents:///acme/risk/dev/single-file-agent.yaml"
                    },
                },
                "tenants": {"acme": {}},
            }
        ),
        encoding="utf-8",
    )
    src = YamlConfig(cfg_path)
    cat = Catalog.open(src, cache_root=tmp_path / "cache")
    m_uri = "model://acme/eval/dev/openai/m1"
    p_uri = "prompt://acme/risk/dev/sys.md"
    sk_uri = "skill://acme/risk/dev/sk1"
    a_uri = "agent://acme/risk/dev/a1"
    cat.put(p_uri, b"system")
    cat.put(f"{sk_uri}/SKILL.md", b"# skill")
    write_model(cat, m_uri, {"provider": "openai", "pinned_model_id": "gpt-4o-mini", "backend": "litellm"})
    write_agent(cat, a_uri, {"model": m_uri, "system_prompt": p_uri, "skills": [sk_uri]})

    assert worker_mod._expand_agent_manifest_uris(cat, "agent://acme/risk/dev/missing") == []
    trans = worker_mod._expand_agent_manifest_uris(cat, a_uri)
    assert m_uri in trans and p_uri in trans and sk_uri in trans

    # R3-MF-1: Single-file entry agent:// resolves directly without appending /agent.yaml
    (tmp_path / "agents" / "acme" / "risk" / "dev" / "single-file-agent.yaml").write_text(
        yaml.safe_dump({"model": m_uri, "system_prompt": p_uri}), encoding="utf-8"
    )
    trans_file = worker_mod._expand_agent_manifest_uris(cat, "agent://acme/risk/dev/single-file-agent")
    assert m_uri in trans_file and p_uri in trans_file

    # R3-MF-1: AccessDenied / ProvuiError / broken YAML branches in _expand_agent_manifest_uris
    from provcat import AccessDenied
    from provui.errors import ProvuiError

    cat.put("agent://acme/risk/dev/broken-yaml/agent.yaml", b"model: [unclosed")
    assert worker_mod._expand_agent_manifest_uris(cat, "agent://acme/risk/dev/broken-yaml") == []

    orig_cat_fs_u = cat.fs

    def _fs_pin_denied(*a, **k):
        fs = orig_cat_fs_u(*a, **k)
        fs.pin = lambda _u: (_ for _ in ()).throw(AccessDenied("blocked pin"))  # type: ignore[method-assign]
        return fs

    monkeypatch.setattr(cat, "fs", _fs_pin_denied)
    with pytest.raises(ProvuiError, match="blocked pin"):
        worker_mod._expand_agent_manifest_uris(cat, a_uri)

    def _fs_pin_missing(*a, **k):
        fs = orig_cat_fs_u(*a, **k)
        fs.pin = lambda _u: (_ for _ in ()).throw(NotFound("no pin target"))  # type: ignore[method-assign]
        return fs

    monkeypatch.setattr(cat, "fs", _fs_pin_missing)
    assert worker_mod._expand_agent_manifest_uris(cat, a_uri) == []

    def _fs_open_denied(*a, **k):
        fs = orig_cat_fs_u(*a, **k)
        fs.open = lambda *_a, **_k: (_ for _ in ()).throw(AccessDenied("blocked open"))  # type: ignore[method-assign]
        return fs

    monkeypatch.setattr(cat, "fs", _fs_open_denied)
    with pytest.raises(ProvuiError, match="blocked open"):
        worker_mod._expand_agent_manifest_uris(cat, a_uri)
    monkeypatch.setattr(cat, "fs", orig_cat_fs_u)

    orig_conf_w = worker_mod._assert_uri_confined
    monkeypatch.setattr(
        worker_mod,
        "_assert_uri_confined",
        lambda c_obj, u: (
            (_ for _ in ()).throw(ProvuiError("unrooted target"))
            if u.endswith("/agent.yaml") and "?" not in u and c_obj is cat
            else orig_conf_w(c_obj, u)
        ),
    )
    # Only trigger on the inner target_uri check after fs.isdir(pinned)
    call_cnt = {"n": 0}

    def _fail_fifth(c_obj, u):
        call_cnt["n"] += 1
        if call_cnt["n"] == 6:
            raise ProvuiError("unrooted child target")
        return orig_conf_w(c_obj, u)

    monkeypatch.setattr(worker_mod, "_assert_uri_confined", _fail_fifth)
    with pytest.raises(ProvuiError, match="unrooted child target"):
        worker_mod._expand_agent_manifest_uris(cat, a_uri)
    monkeypatch.setattr(worker_mod, "_assert_uri_confined", orig_conf_w)
    sw = SweepSpec.from_dict(
        {
            "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "a"},
            "setups": [{"name": "s", "agent": a_uri}],
            "questions": [{"id": "q1", "prompt": "hi"}],
        }
    )
    worker_mod._assert_sweep_confined(cat, sw)

    # 2. eval_api._agreement_label
    assert eval_mod._agreement_label(True) == "true"
    assert eval_mod._agreement_label(False) == "false"
    assert eval_mod._agreement_label("TRUE") == "true"
    assert eval_mod._agreement_label("1.0") == "1"
    assert eval_mod._agreement_label("yes-ok") == "yes-ok"
    assert eval_mod._agreement_label("nan") == "nan"

    # 3. jobs_api helpers
    assert jobs_mod._sanitize_body_value([{"api_token": "sec", "ok": 1}]) == [{"api_token": "***", "ok": 1}]
    assert jobs_mod._validate_agent_name("agent://acme/bot") == "acme/bot"
    assert jobs_mod._clean_observed_agent_name("agent://acme/bot/") == "acme/bot"
    assert jobs_mod._clean_observed_agent_name("bad/../path") is None
    vers = [{"spec_sha256": "abcdef1200000001"}, {"spec_sha256": "abcdef1200000002"}]
    with pytest.raises(HTTPException) as exc1:
        jobs_mod._match_agent_version(vers, "not-hex!", "left_sha")
    assert exc1.value.status_code == 400
    with pytest.raises(HTTPException) as exc2:
        jobs_mod._match_agent_version(vers, "11111111", "left_sha")
    assert exc2.value.status_code == 404
    with pytest.raises(HTTPException) as exc3:
        jobs_mod._match_agent_version(vers, "abcdef12", "left_sha")
    assert exc3.value.status_code == 400

    ev_store = SqliteStore(tmp_path / "ev.db", create=True)
    assert jobs_mod._load_run_created_spec(ev_store, None) == {}
    assert jobs_mod._load_run_created_spec(ev_store, "run-missing") == {}
    r_folder = tmp_path / "runs" / "run-bad" / "evidence"
    r_folder.mkdir(parents=True)
    w = ev_store.open_run("run-bad", r_folder)
    w.append(
        EvidenceEvent(
            run_id="run-bad", seq=0, time=now(), type="run_completed", component="t", actor="u", data={}
        ).line()
    )
    w.seal({"complete": True})
    w.close()
    import sqlite3

    with sqlite3.connect(tmp_path / "ev.db") as conn:
        conn.execute(
            "INSERT INTO provevi_events (run_id, seq, line, time, type, component, actor, data, confidence, prev) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            ("run-bad", 50, "not-json", now(), "model_called", "t", "u", "{}", "observed", None),
        )
    assert jobs_mod._load_run_created_spec(ev_store, "run-bad") == {}

    # 4. catalog_api helpers
    class _BrokenSrc:
        def raw(self) -> dict[str, Any]:
            raise RuntimeError("boom")

    roots = cat_mod._local_store_roots(cat=cat, source=_BrokenSrc())  # type: ignore[arg-type]
    assert any(str(tmp_path / "models") in r for r in roots)

    with pytest.raises(HTTPException):
        cat_mod._extract_manifest_doc({"a": 1}, "a: 1", "model")
    with pytest.raises(HTTPException):
        cat_mod._extract_manifest_doc(None, "x" * 600_000, "model")
    with pytest.raises(HTTPException):
        cat_mod._extract_manifest_doc(None, "a: [unclosed", "model")
    with pytest.raises(HTTPException):
        cat_mod._extract_manifest_doc(None, "- list-item", "model")
    with pytest.raises(HTTPException):
        cat_mod._extract_manifest_doc({"big": "x" * 600_000}, None, "model")
    with pytest.raises(HTTPException):
        cat_mod._extract_manifest_doc(None, None, "model")

    for bad_u, allow_sel in (
        ("model://acme/x#frag", True),
        ("model://acme/x?at=commit:1", False),
        ("model://acme/bad uri\x00", True),
        ("agent://acme/x", True),
        ("model://acme", True),
        ("model://acme/x/other.yaml", True),
        ("model://acme/model.yaml", True),
    ):
        with pytest.raises(HTTPException):
            cat_mod._parse_manifest_uri(bad_u, scheme="model", filename="model.yaml", allow_selector=allow_sel)
    f_u, f_sel, f_base, _ = cat_mod._parse_manifest_uri(
        "model://acme/eval/dev/openai/m1?at=commit:abc", scheme="model", filename="model.yaml", allow_selector=True
    )
    assert f_u == "model://acme/eval/dev/openai/m1" and f_sel == f"{f_base}?at=commit:abc"

    assert cat_mod._selectorless_manifest_resource(None, "model", "model.yaml") == "model://*"
    assert cat_mod._selectorless_manifest_resource("bad uri\x00", "model", "model.yaml") == "bad uri\x00"
    assert cat_mod._dep_broker_resources("prompt://acme/r/d/p.md?at=commit:1", manifest_file=None) == (
        "prompt://acme/r/d/p.md",
        ["prompt://acme/r/d/p.md"],
    )

    req_t = SimpleNamespace(query_params={"tenant": "acme"}, state=SimpleNamespace(principal=None))
    req_none = SimpleNamespace(query_params={}, state=SimpleNamespace(principal=None))
    assert asyncio.run(cat_mod._models_list_resource(req_t)) == "model://acme/*"  # type: ignore[arg-type]
    assert asyncio.run(cat_mod._models_list_resource(req_none)) == "model://*"  # type: ignore[arg-type]
    assert asyncio.run(cat_mod._agents_list_resource(req_t)) == "agent://acme/*"  # type: ignore[arg-type]
    assert asyncio.run(cat_mod._agents_list_resource(req_none)) == "agent://*"  # type: ignore[arg-type]

    # _discover_manifest_folders edge cases: .provcat, non-folder child, tenant filter, dup root, cap truncation
    (tmp_path / "models" / ".provcat").mkdir(exist_ok=True)
    (tmp_path / "models" / "stray-file.txt").write_text("x", encoding="utf-8")
    (tmp_path / "models" / "other-org" / "eval" / "dev" / "openai" / "m2").mkdir(parents=True)
    (tmp_path / "models" / "other-org" / "eval" / "dev" / "openai" / "m2" / "model.yaml").write_text(
        "provider: openai\npinned_model_id: x\n", encoding="utf-8"
    )
    (tmp_path / "models" / "acme" / "eval" / "dev" / ".provcat").mkdir(parents=True)
    (tmp_path / "models" / "acme" / "eval" / "dev" / ".provcat" / "model.yaml").write_text("x", encoding="utf-8")
    (tmp_path / "models" / "acme" / "eval" / "dev" / "openai" / "explicit").mkdir(parents=True)
    (tmp_path / "models" / "acme" / "eval" / "dev" / "openai" / "explicit" / "model.yaml").write_text(
        "provider: openai\npinned_model_id: m-exp\n", encoding="utf-8"
    )
    (tmp_path / "models" / "acme" / "eval" / "dev" / "openai" / "entry-root" / "sub").mkdir(parents=True)
    (tmp_path / "models" / "acme" / "eval" / "dev" / "openai" / "entry-root" / "sub" / "model.yaml").write_text(
        "provider: openai\npinned_model_id: m-sub\n", encoding="utf-8"
    )
    cat_tenant = Catalog(src.load("acme"), cache_root=tmp_path / "cache", tenant="acme")
    loaded_with_bad = dict(src.load("acme"))
    loaded_with_bad["entries"] = {
        **dict(loaded_with_bad.get("entries") or {}),
        "bad uri\x00": {"target": "s-models:///x"},
        "model://acme/model.yaml": {"target": "s-models:///acme/model.yaml"},
        "model://acme/eval/dev/openai/unres/model.yaml": {"target": "s-models:///x"},
        "model://acme/eval/dev": {"target": "s-models:///acme/eval/dev"},
    }
    orig_assert_safe = cat_mod._assert_safe_store
    monkeypatch.setattr(
        cat_mod,
        "_assert_safe_store",
        lambda c_obj, u: (_ for _ in ()).throw(NotFound("missing")) if "unres" in u else orig_assert_safe(c_obj, u),
    )
    found, _, _ = cat_mod._discover_manifest_folders(cat_tenant, loaded_with_bad, "model", "model.yaml")
    assert all("other-org" not in f["uri"] for f in found)
    monkeypatch.setattr(cat_mod, "_assert_safe_store", orig_assert_safe)

    # Trigger _record_folder cap (1140), fs.find cap (1259) and /.provcat/ skip (1254)
    monkeypatch.setattr(cat_mod, "_MAX_MANIFEST_SCAN", 1)
    loaded_two_exp = dict(src.load(None))
    loaded_two_exp["entries"] = {
        "model://acme/eval/dev/openai/explicit/model.yaml": {
            "target": "s-models:///acme/eval/dev/openai/explicit/model.yaml"
        },
        "model://acme/eval/dev/openai/m1/model.yaml": {"target": "s-models:///acme/eval/dev/openai/m1/model.yaml"},
    }
    _, _, trunc_scan = cat_mod._discover_manifest_folders(cat, loaded_two_exp, "model", "model.yaml")
    assert trunc_scan is True

    monkeypatch.setattr(cat_mod, "_MAX_MANIFEST_SCAN", 2)
    orig_cat_fs = cat.fs

    def _fs_with_provcat(*a, **k):
        fs = orig_cat_fs(*a, **k)
        fs.find = lambda _u, **_kw: [  # type: ignore[method-assign]
            "model://acme/eval/dev/.provcat/model.yaml",
            "model://acme/eval/dev/openai/m1/model.yaml",
            "model://acme/eval/dev/openai/explicit/model.yaml",
            "model://acme/eval/dev/openai/entry-root/sub/model.yaml",
        ]
        return fs

    monkeypatch.setattr(cat, "fs", _fs_with_provcat)
    _, _, trunc_find = cat_mod._discover_manifest_folders(cat, src.load(None), "model", "model.yaml")
    assert trunc_find is True

    def _fs_find_raises(*a, **k):
        fs = orig_cat_fs(*a, **k)
        fs.find = lambda _u, **_kw: (_ for _ in ()).throw(NotFound("find err"))  # type: ignore[method-assign]
        return fs

    monkeypatch.setattr(cat, "fs", _fs_find_raises)
    cat_mod._discover_manifest_folders(cat, src.load(None), "model", "model.yaml")
    monkeypatch.setattr(cat, "fs", orig_cat_fs)
    monkeypatch.setattr(cat_mod, "_MAX_MANIFEST_SCAN", 500)

    # Trigger cat.list error (1199) and empty-segments child (1204)
    orig_list = cat.list
    calls = {"n": 0}

    def _flaky_list(u: str):
        calls["n"] += 1
        if calls["n"] == 1:
            return [SimpleNamespace(uri=SimpleNamespace(segments=()), kind="folder"), *orig_list(u)]
        raise NotFound("list failed")

    monkeypatch.setattr(cat, "list", _flaky_list)
    cat_mod._discover_manifest_folders(cat, src.load(None), "model", "model.yaml")
    monkeypatch.setattr(cat, "list", orig_list)

    monkeypatch.setattr(cat_mod, "_MAX_APPS_VISITS", 1)
    _, _, trunc_vis = cat_mod._discover_manifest_folders(cat, src.load(None), "model", "model.yaml")
    assert trunc_vis is True
    monkeypatch.setattr(cat_mod, "_MAX_APPS_VISITS", 1000)

    # _list_commits_if_supported & _sanitized_run_summary
    from provcat import Store

    class _LogStore(Store):
        driver = "s3"
        stat = list = fetch = lambda *a, **k: None  # type: ignore[assignment]

        def log(self, *args: Any, **kwargs: Any) -> list[Any]:
            return []

    from provcat.stores.local import LocalStore

    local_st = cat.stores["s-models"]
    assert len(cat_mod._list_commits_if_supported(cat, local_st, m_uri)) == 1
    unver_st = LocalStore("s-unver", {"root": str(tmp_path / "models"), "versioned": False})
    assert cat_mod._list_commits_if_supported(cat, unver_st, m_uri) == []
    fake_log_st = _LogStore("s3-fake", {})
    monkeypatch.setattr(cat, "log", lambda *_a, **_k: (_ for _ in ()).throw(NotFound("no commits")))
    assert cat_mod._list_commits_if_supported(cat, fake_log_st, m_uri) == []
    assert cat_mod._sanitized_run_summary(ev_store, "run-missing") is None


def test_phase5c3_api_edge_and_error_branches(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Cover error, filter, read-only and broker-deny branches across Phase 5C-3 HTTP routes."""
    from provcat import Catalog, YamlConfig
    from provrun import write_agent, write_model
    from provui import catalog_api as cat_mod
    from provui import eval_api as eval_mod
    from provui.errors import ProvuiError

    for d in ("models", "agents", "prompts", "skills", "profiles"):
        (tmp_path / d).mkdir()
    users_file = tmp_path / "users.yaml"
    add_user(
        users_file,
        user_id="alice",
        actor="alice@acme.example",
        display_name="Alice",
        org="acme",
        roles=["researcher", "systems", "compliance"],
        password="pass123",
    )

    cfg_path = tmp_path / "provcat.yaml"
    cfg_path.write_text(
        yaml.safe_dump(
            {
                "stores": {
                    "s-models": {"driver": "file", "root": str(tmp_path / "models")},
                    "s-agents": {"driver": "file", "root": str(tmp_path / "agents")},
                    "s-prompts": {"driver": "file", "root": str(tmp_path / "prompts")},
                    "s-skills": {"driver": "file", "root": str(tmp_path / "skills")},
                    "s-profiles": {"driver": "file", "root": str(tmp_path / "profiles")},
                    "ro-gh": {"driver": "github"},
                },
                "schemes": {
                    "model": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "s-models:///{org}/{domain}/{env}/{path}",
                    },
                    "agent": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "s-agents:///{org}/{domain}/{env}/{path}",
                    },
                    "prompt": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "s-prompts:///{org}/{domain}/{env}/{path}",
                    },
                    "skill": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "s-skills:///{org}/{domain}/{env}/{path}",
                    },
                    "profile": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "s-profiles:///{org}/{domain}/{env}/{path}",
                    },
                },
                "entries": {
                    "model://acme/eval/dev/ro/m": {"target": "ro-gh://owner/repo/m"},
                    "model://acme/eval/dev/ro/m/model.yaml": {"target": "ro-gh://owner/repo/m/model.yaml"},
                    "model://acme/eval/dev/ro-file/m/model.yaml": {"target": "ro-gh://owner/repo/m2/model.yaml"},
                    "agent://acme/risk/dev/ro/a": {"target": "ro-gh://owner/repo/a"},
                    "agent://acme/risk/dev/ro/a/agent.yaml": {"target": "ro-gh://owner/repo/a/agent.yaml"},
                    "agent://acme/risk/dev/ro-file/a/agent.yaml": {"target": "ro-gh://owner/repo/a2/agent.yaml"},
                    "agent://acme/risk/dev/single-file": {"target": "s-agents:///acme/risk/dev/single-file.yaml"},
                },
                "projects": {
                    "project://acme/risk/dev/legacy-proj": {
                        "kind": "agent",
                        "description": "Legacy project",
                        "owner": "alice@acme.example",
                    }
                },
            }
        ),
        encoding="utf-8",
    )
    source = YamlConfig(cfg_path, writable=True)
    cat = Catalog.open(source, cache_root=tmp_path / "cache")

    # Seed valid & broken manifests
    m_ok = "model://acme/eval/dev/openai/m-ok"
    m_bad = "model://acme/eval/dev/openai/m-bad"
    write_model(
        cat,
        m_ok,
        {
            "provider": "openai",
            "pinned_model_id": "gpt-4o-mini-2024-07-18",
            "backend": "litellm",
            "policy": {"allowed_envs": ["dev"]},
        },
    )
    cat.put(f"{m_bad}/model.yaml", b"provider: [broken")

    ag_ok = "agent://acme/risk/dev/ag-ok"
    ag_bad = "agent://acme/risk/dev/ag-bad"
    ag_refs = "agent://acme/risk/dev/ag-refs"
    write_agent(cat, ag_ok, {"model": m_ok, "system_prompt": "hi"})
    (tmp_path / "agents" / "acme" / "risk" / "dev" / "single-file.yaml").write_text(
        yaml.safe_dump({"model": m_ok, "system_prompt": "hi"}), encoding="utf-8"
    )
    cat.put(f"{ag_bad}/agent.yaml", b"model: [broken")
    (tmp_path / "models" / "acme" / "eval" / "dev" / "openai" / "empty-dir").mkdir(parents=True)
    write_agent(
        cat,
        ag_refs,
        {
            "model": "model://acme/eval/dev/openai/empty-dir",
            "system_prompt": "prompt://acme/risk/dev/missing.md",
            "skills": ["skill://acme/risk/dev/bad uri\x00", "skill://acme/risk/dev/missing"],
        },
    )

    p_root = "profile://acme/platform/dev/base"
    p_child = "profile://acme/risk/dev/child"
    p_bad_list = "profile://acme/risk/dev/bad-list"
    p_broken_parent = "profile://acme/risk/dev/broken-parent"
    cat.put(
        f"{p_root}/profile.yaml",
        yaml.safe_dump(
            {
                "metadata": {"name": "base", "lifecycle_status": "base_profile"},
                "inheritance": {"parent": None, "override_policy": "additive"},
                "authority": {"default_level": "L1_DRAFT"},
            }
        ).encode("utf-8"),
    )
    cat.put(
        f"{p_child}/profile.yaml",
        yaml.safe_dump(
            {
                "metadata": {"name": "child", "lifecycle_status": "draft"},
                "inheritance": {"parent": p_root},
                "authority": {"default_level": "L1_DRAFT"},
            }
        ).encode("utf-8"),
    )
    cat.put(f"{p_bad_list}/profile.yaml", b"- not-a-mapping\n")
    cat.put(
        f"{p_broken_parent}/profile.yaml",
        yaml.safe_dump({"metadata": {"name": "bp"}, "inheritance": {"parent": "profile://acme/risk/dev/nope"}}).encode(
            "utf-8"
        ),
    )

    # Seed config-backed apps and SQLite evidence store with pinned_model_id run + corrupted run_created JSON
    write_app(
        cat,
        "app://acme/risk/dev/p1/portal",
        AppManifest(name="P1 Portal", profile_uri=p_child, status="active"),
    )
    write_app(
        cat,
        "app://acme/risk/dev/p1/broken-prof",
        AppManifest(name="Broken Prof App", profile_uri=p_broken_parent, status="draft"),
    )
    write_app(
        cat,
        "app://acme/risk/dev/legacy-proj/portal",
        AppManifest(name="Legacy Proj Portal", status="active"),
    )
    import sqlite3

    db_path = tmp_path / "evidence.db"
    w_store = SqliteStore(db_path, create=True)
    # Seed a run with pinned_model_id match + a corrupted run_created row
    rf = tmp_path / "runs" / "run-20261201T000001Z-pinned01" / "evidence"
    rf.mkdir(parents=True)
    rw = w_store.open_run("run-20261201T000001Z-pinned01", rf)
    rw.append(
        EvidenceEvent(
            run_id="run-20261201T000001Z-pinned01",
            seq=0,
            time=now(),
            type="run_created",
            component="t",
            actor="alice",
            data={
                "org": "acme",
                "domain": "eval",
                "env": "dev",
                "mode": "lenient",
                "agent": "obs-agent",
                "backend": "litellm",
                "spec": {
                    "name": "obs-agent",
                    "backend": "litellm",
                    "model": "openai/gpt-4o-mini-2024-07-18",
                    "prompt": "p",
                },
            },
        ).line()
    )
    rw.seal({"complete": True})
    rw.close()
    with sqlite3.connect(db_path) as conn:
        conn.execute(
            "INSERT INTO provevi_events (run_id, seq, line, time, type, component, actor, data, confidence, prev) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            ("run-20261201T000001Z-pinned01", 99, "{}", now(), "run_created", "t", "u", "{bad", "observed", None),
        )
    ro_store = SqliteStore(db_path, create=False)
    auth = PasswordFileAuthProvider(users_file=users_file, session_secret=SECRET)

    # Full-access client
    app = create_app(
        auth_provider=auth,
        catalog_source=source,
        catalog_cache=tmp_path / "cache",
        evidence_store=ro_store,
    )
    c = TestClient(app)
    _login(c)

    # Models: filters, invalid manifest, 404, read-only stores (folder & file), pinned_id_runs
    assert len(c.get("/api/v1/models", params={"q": "does-not-match"}).json()["models"]) == 0
    r_mbad = c.get("/api/v1/models/show", params={"uri": m_bad})
    assert r_mbad.status_code == 200 and r_mbad.json()["valid"] is False
    assert c.get("/api/v1/models/show", params={"uri": "model://acme/eval/dev/openai/missing"}).status_code == 404
    r_mok = c.get("/api/v1/models/show", params={"uri": m_ok})
    assert r_mok.status_code == 200 and len(r_mok.json()["runs"]["pinned_model_id"]) == 1
    assert (
        c.post(
            "/api/v1/models",
            json={"uri": "model://acme/eval/dev/ro/m", "spec": {"provider": "openai", "pinned_model_id": "x"}},
        ).status_code
        == 400
    )
    assert (
        c.post(
            "/api/v1/models",
            json={"uri": "model://acme/eval/dev/ro-file/m", "spec": {"provider": "openai", "pinned_model_id": "x"}},
        ).status_code
        == 400
    )

    # Agents: list filter miss, broken yaml, 404, broken/missing deps, prompt/skill refs, invalid ref, read-only stores
    assert len(c.get("/api/v1/agents/manifests", params={"q": "nomatch"}).json()["agents"]) == 0
    r_abad = c.get("/api/v1/agents/manifests/show", params={"uri": ag_bad})
    assert r_abad.status_code == 200 and r_abad.json()["valid"] is False
    assert c.get("/api/v1/agents/manifests/show", params={"uri": "agent://acme/risk/dev/missing"}).status_code == 404
    r_arefs = c.get("/api/v1/agents/manifests/show", params={"uri": ag_refs})
    assert r_arefs.status_code == 200 and all(d["status"] == "missing" for d in r_arefs.json()["dependencies"])
    assert (
        c.post(
            "/api/v1/agents/manifests",
            json={"uri": "agent://acme/risk/dev/ro/a", "spec": {"model": "openai/gpt-4o-mini"}},
        ).status_code
        == 400
    )
    assert (
        c.post(
            "/api/v1/agents/manifests",
            json={"uri": "agent://acme/risk/dev/ro-file/a", "spec": {"model": "openai/gpt-4o-mini"}},
        ).status_code
        == 400
    )
    assert (
        c.post(
            "/api/v1/agents/manifests",
            json={"uri": "agent://acme/risk/dev/bad-ref", "spec": {"model": "model://acme/bad uri\x00"}},
        ).status_code
        == 400
    )
    r_warn_ag = c.post(
        "/api/v1/agents/manifests",
        json={
            "uri": "agent://acme/risk/dev/with-refs",
            "spec": {
                "model": m_ok,
                "system_prompt": "prompt://acme/risk/dev/nonexistent.md",
                "skills": ["skill://acme/risk/dev/nonexistent"],
            },
        },
    )
    assert r_warn_ag.status_code == 200 and any("does not currently exist" in w for w in r_warn_ag.json()["warnings"])

    # Profiles: list filters (status/level/q), non-mapping YAML, 404, non-404 ProveviError, preview root without parent
    assert len(c.get("/api/v1/profiles", params={"status": "approved"}).json()["profiles"]) == 0
    assert len(c.get("/api/v1/profiles", params={"level": "L5_AUTONOMOUS_HIGH_IMPACT"}).json()["profiles"]) == 0
    assert len(c.get("/api/v1/profiles", params={"q": "nomatch"}).json()["profiles"]) == 0
    assert c.get("/api/v1/profiles/show", params={"uri": "profile://acme/risk/dev/missing"}).status_code == 404
    assert c.get("/api/v1/profiles/show", params={"uri": p_bad_list}).status_code == 400
    r_prev_root = c.post(
        "/api/v1/profiles/preview",
        json={"uri": p_root, "spec": {"metadata": {"name": "base"}, "authority": {"default_level": "L0_RETRIEVE"}}},
    )
    assert r_prev_root.status_code == 200 and r_prev_root.json()["valid"] is True and r_prev_root.json()["chain"] == []

    # User-facing apps: show validation errors, 404, missing project config, unversioned profile latest_pin, broken prof
    assert c.get("/api/v1/projects/apps/show", params={"uri": "app://acme/risk/dev/only4"}).status_code == 400
    assert c.get("/api/v1/projects/apps/show", params={"uri": "app://acme/risk/dev/p1/runs"}).status_code == 400
    assert c.get("/api/v1/projects/apps/show", params={"uri": "app://acme/risk/dev/p1/missing"}).status_code == 404
    r_p1 = c.get("/api/v1/projects/apps/show", params={"uri": "app://acme/risk/dev/p1/portal"})
    assert r_p1.status_code == 200 and r_p1.json()["project"] is None and r_p1.json()["profile"]["status"] == "resolved"
    r_bp = c.get("/api/v1/projects/apps/show", params={"uri": "app://acme/risk/dev/p1/broken-prof"})
    assert r_bp.status_code == 200 and r_bp.json()["profile"]["status"] == "error"
    assert (
        c.post(
            "/api/v1/projects/apps",
            json={"app_uri": "app://acme/risk/dev/only4", "project_uri": "project://acme/risk/dev/p1", "name": "x"},
        ).status_code
        == 400
    )
    assert (
        c.post(
            "/api/v1/projects/apps",
            json={"app_uri": "app://acme/risk/dev/p1/runs", "project_uri": "project://acme/risk/dev/p1", "name": "x"},
        ).status_code
        == 400
    )
    assert (
        c.post(
            "/api/v1/projects/apps",
            json={
                "app_uri": "app://acme/risk/dev/p1/ok",
                "project_uri": "project://acme/risk/dev/p1",
                "name": "x",
                "status": "invalid",
            },
        ).status_code
        == 400
    )

    # Observed agents: 404 unknown agent on diff
    assert (
        c.get(
            "/api/v1/agents/diff",
            params={"name": "acme/risk/dev/missing", "left_sha": "11111111", "right_sha": "22222222"},
        ).status_code
        == 404
    )

    # No-evidence-store client: show_project_app reads provcat config (runs=[]); EmptyConfig -> 404; diff -> 404
    app_no_db = create_app(auth_provider=auth, catalog_source=source, catalog_cache=tmp_path / "cache")
    c_nodb = TestClient(app_no_db)
    _login(c_nodb)
    r_nodb_app = c_nodb.get("/api/v1/projects/apps/show", params={"uri": "app://acme/risk/dev/p1/portal"})
    assert r_nodb_app.status_code == 200 and r_nodb_app.json()["runs"] == []
    app_empty = create_app(auth_provider=auth, catalog_source=EmptyConfig(), catalog_cache=tmp_path / "cache")
    c_empty = TestClient(app_empty)
    _login(c_empty)
    assert c_empty.get("/api/v1/projects/apps/show", params={"uri": "app://acme/risk/dev/p1/portal"}).status_code == 404
    assert (
        c_nodb.get(
            "/api/v1/agents/diff",
            params={"name": "acme/risk/dev/obs-agent", "left_sha": "11111111", "right_sha": "22222222"},
        ).status_code
        == 404
    )

    # Selective-deny client exercising every secondary file/parent/ancestor broker deny branch!
    deny_broker = _SelectiveDenyBroker(
        [
            ("catalog.read", "project://acme/risk/dev/legacy-proj"),
            ("catalog.delete", "project://acme/risk/dev/legacy-proj"),
            ("catalog.read", "project://acme/risk/dev/denied-p"),
            ("catalog.read", f"{m_ok}/model.yaml"),
            ("catalog.write", f"{m_ok}/model.yaml"),
            ("catalog.read", f"{ag_ok}/agent.yaml"),
            ("catalog.write", f"{ag_ok}/agent.yaml"),
            ("catalog.read", f"{p_root}/profile.yaml"),
            ("catalog.read", f"{p_bad_list}/profile.yaml"),
            ("catalog.write", f"{p_child}/profile.yaml"),
            ("run.read", "agent://acme/eval/dev/obs-agent"),
        ]
    )
    app_deny = create_app(
        auth_provider=auth,
        broker=deny_broker,
        catalog_source=source,
        catalog_cache=tmp_path / "cache",
        evidence_store=ro_store,
    )
    c_d = TestClient(app_deny)
    _login(c_d)
    assert c_d.get("/api/v1/projects/show", params={"uri": "project://acme/risk/dev/legacy-proj"}).status_code == 403

    # R3-MF-3: show_project_app re-checks catalog.read on owning project:// URI (403)
    class _ExactProjectDenyBroker(AllowAllBroker):
        def decide_action(self, req: ActionRequest) -> Grant:
            if req.action == "catalog.read" and req.resource == "project://acme/risk/dev/legacy-proj":
                return Grant(
                    id="g-deny-legacy",
                    decision="deny",
                    uri=req.resource,
                    mode=req.mode,
                    expires_at=None,
                    reason="denied owning project",
                    policy="exact-deny",
                )
            return super().decide_action(req)

    app_exact_leg = create_app(
        auth_provider=auth,
        broker=_ExactProjectDenyBroker(),
        catalog_source=source,
        catalog_cache=tmp_path / "cache",
        evidence_store=ro_store,
    )
    c_ex_leg = TestClient(app_exact_leg)
    _login(c_ex_leg)
    assert (
        c_ex_leg.get("/api/v1/projects/apps/show", params={"uri": "app://acme/risk/dev/legacy-proj/portal"}).status_code
        == 403
    )
    # R3-MF-1: Single-file entries: agent:// referencing denied model:// returns 403 on lint
    assert (
        c_d.post(
            "/api/v1/evals/lint",
            json={
                "sweep": {
                    "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
                    "setups": [{"name": "s1", "agent": "agent://acme/risk/dev/single-file"}],
                    "questions": [{"id": "q1", "prompt": "hi"}],
                }
            },
        ).status_code
        == 403
    )
    assert c_d.get("/api/v1/projects/apps/show", params={"uri": "app://acme/risk/dev/denied-p/x"}).status_code == 403
    assert (
        c_d.delete("/api/v1/projects/apps", params={"uri": "app://acme/risk/dev/legacy-proj/portal"}).status_code == 403
    )
    assert (
        c.post(
            "/api/v1/projects/apps",
            json={
                "app_uri": "app://acme/risk/dev/p1/mismatched",
                "project_uri": "project://acme/other/dev/legacy",
                "name": "Mismatched",
            },
        ).status_code
        == 400
    )
    # Ancestor profile denied -> inline redaction in show_project_app!
    r_anc_red = c_d.get("/api/v1/projects/apps/show", params={"uri": "app://acme/risk/dev/p1/portal"})
    assert r_anc_red.status_code == 200 and r_anc_red.json()["profile"]["status"] == "redacted"
    # Models/agents/profiles list skip denied items; show/write/preview/resolve deny on file or parent/ancestor!
    assert all(m["uri"] != m_ok for m in c_d.get("/api/v1/models").json()["models"])
    assert c_d.get("/api/v1/models/show", params={"uri": m_ok}).status_code == 403
    assert (
        c_d.post(
            "/api/v1/models", json={"uri": m_ok, "spec": {"provider": "openai", "pinned_model_id": "x"}}
        ).status_code
        == 403
    )
    assert all(a["uri"] != ag_ok for a in c_d.get("/api/v1/agents/manifests").json()["agents"])
    assert c_d.get("/api/v1/agents/manifests/show", params={"uri": ag_ok}).status_code == 403
    assert (
        c_d.post("/api/v1/agents/manifests", json={"uri": ag_ok, "spec": {"model": "openai/gpt-4o-mini"}}).status_code
        == 403
    )
    assert all(p["uri"] != p_root for p in c_d.get("/api/v1/profiles").json()["profiles"])
    assert c_d.get("/api/v1/profiles/show", params={"uri": p_root}).status_code == 403
    assert c_d.get("/api/v1/profiles/show", params={"uri": p_child}).status_code == 403
    assert c_d.get("/api/v1/profiles/resolve", params={"uri": p_root}).status_code == 403
    assert (
        c_d.post("/api/v1/profiles/preview", json={"uri": p_root, "spec": {"metadata": {"name": "b"}}}).status_code
        == 403
    )
    assert (
        c_d.post(
            "/api/v1/profiles/preview",
            json={"uri": p_child, "spec": {"metadata": {"name": "c"}, "inheritance": {"parent": p_root}}},
        ).status_code
        == 403
    )
    # Grandchild preview/write where parent is allowed (p_child) but grandparent (p_root) is denied -> 403!
    p_grand = "profile://acme/risk/dev/grandchild"
    assert (
        c_d.post(
            "/api/v1/profiles/preview",
            json={"uri": p_grand, "spec": {"metadata": {"name": "g"}, "inheritance": {"parent": p_child}}},
        ).status_code
        == 403
    )
    assert c_d.post("/api/v1/profiles", json={"uri": p_child, "spec": {"metadata": {"name": "c"}}}).status_code == 403
    assert (
        c_d.post(
            "/api/v1/profiles",
            json={"uri": p_grand, "spec": {"metadata": {"name": "g"}, "inheritance": {"parent": p_root}}},
        ).status_code
        == 403
    )
    assert (
        c_d.post(
            "/api/v1/profiles",
            json={"uri": p_grand, "spec": {"metadata": {"name": "g"}, "inheritance": {"parent": p_child}}},
        ).status_code
        == 403
    )
    # Observed agents: present for allowed client, skipped in list and 403 on show & diff when denied
    assert any(a["id"] == "acme/eval/dev/obs-agent" for a in c.get("/api/v1/agents").json()["agents"])
    assert all(a["id"] != "acme/eval/dev/obs-agent" for a in c_d.get("/api/v1/agents").json()["agents"])
    assert c_d.get("/api/v1/agents/acme/eval/dev/obs-agent").status_code == 403
    assert (
        c_d.get(
            "/api/v1/agents/diff",
            params={"name": "acme/eval/dev/obs-agent", "left_sha": "11111111", "right_sha": "22222222"},
        ).status_code
        == 403
    )
    app_bare_deny = create_app(
        auth_provider=auth,
        broker=_SelectiveDenyBroker([("run.read", "acme/eval/dev/obs-agent")]),
        catalog_source=source,
        catalog_cache=tmp_path / "cache",
        evidence_store=ro_store,
    )
    c_bd = TestClient(app_bare_deny)
    _login(c_bd)
    assert (
        c_bd.get(
            "/api/v1/agents/diff",
            params={"name": "acme/eval/dev/obs-agent", "left_sha": "11111111", "right_sha": "22222222"},
        ).status_code
        == 403
    )

    # Pin / fs.exists / transitive-confinement error fallbacks via monkeypatch
    orig_open_safe = cat_mod._open_safe_catalog

    def _open_with_pin_err(req, princ, *, tenant=None):
        c_obj, view = orig_open_safe(req, princ, tenant=tenant)
        orig_fs = c_obj.fs

        def _broken_fs(*args, **kwargs):
            fs = orig_fs(*args, **kwargs)
            fs.pin = lambda _u: (_ for _ in ()).throw(RuntimeError("pin err"))  # type: ignore[method-assign]
            fs.exists = lambda _u: (_ for _ in ()).throw(RuntimeError("exists err"))  # type: ignore[method-assign]
            return fs

        c_obj.fs = _broken_fs  # type: ignore[method-assign]
        return c_obj, view

    monkeypatch.setattr(cat_mod, "_open_safe_catalog", _open_with_pin_err)
    assert c.get("/api/v1/models/show", params={"uri": m_ok}).status_code == 200
    assert c.get("/api/v1/agents/manifests/show", params={"uri": ag_ok}).status_code == 200
    assert c.get("/api/v1/projects/apps/show", params={"uri": "app://acme/risk/dev/p1/portal"}).status_code == 200
    r_exists_warn = c.post(
        "/api/v1/agents/manifests",
        json={"uri": "agent://acme/risk/dev/warn-ex", "spec": {"model": m_ok}},
    )
    assert r_exists_warn.status_code == 200 and any("could not verify" in w for w in r_exists_warn.json()["warnings"])
    monkeypatch.setattr(cat_mod, "_open_safe_catalog", orig_open_safe)

    # eval_api._authorize_and_lint_sweep transitive ProvuiError & confinement error branches
    monkeypatch.setattr(
        eval_mod,
        "_expand_agent_manifest_uris",
        lambda *_a, **_k: (_ for _ in ()).throw(ProvuiError("unrooted agent")),
    )
    r_unr = c.post(
        "/api/v1/evals/lint",
        json={
            "sweep": {
                "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
                "setups": [{"name": "s1", "agent": ag_ok}],
                "questions": [{"id": "q1", "prompt": "hi"}],
            }
        },
    )
    assert r_unr.status_code == 400
    monkeypatch.setattr(eval_mod, "_expand_agent_manifest_uris", lambda *_a, **_k: ["file:///etc/passwd"])
    r_unr2 = c.post(
        "/api/v1/evals/lint",
        json={
            "sweep": {
                "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
                "setups": [{"name": "s1", "agent": ag_ok}],
                "questions": [{"id": "q1", "prompt": "hi"}],
            }
        },
    )
    assert r_unr2.status_code == 400
    monkeypatch.undo()

    # R4-MF-1 & R4-MF-2: Rooted LocalStore host paths are scrubbed from /evals/lint issues and /evals/assets errors!
    r_lint_scrub = c.post(
        "/api/v1/evals/lint",
        json={
            "sweep": {
                "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
                "setups": [{"name": "s1", "backend": "litellm", "model": "model://acme/eval/dev/openai/missing-local"}],
                "questions": [{"id": "q1", "prompt": "prompt://acme/risk/dev/missing-local.md"}],
            }
        },
    )
    assert r_lint_scrub.status_code == 200 and r_lint_scrub.json()["ok"] is False
    assert str(tmp_path) not in r_lint_scrub.text
    r_asset_scrub = c.get("/api/v1/evals/assets", params={"uri": "prompt://acme/risk/dev/missing-local.md"})
    assert r_asset_scrub.status_code == 404
    assert str(tmp_path) not in r_asset_scrub.text

    # R5-MF-1: OmegaConf ${oc.env:...} interpolated LocalStore roots are also scrubbed via cat=cat in _domain_errors()
    monkeypatch.setenv("PROVUI_TEST_ROOT", str(tmp_path / "prompts"))
    interp_cfg = tmp_path / "interp.yaml"
    interp_cfg.write_text(
        yaml.safe_dump(
            {
                "stores": {"s-prompts": {"driver": "file", "root": "${oc.env:PROVUI_TEST_ROOT}"}},
                "schemes": {
                    "prompt": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "s-prompts:///{org}/{domain}/{env}/{path}",
                    }
                },
            }
        ),
        encoding="utf-8",
    )
    app_interp = create_app(
        auth_provider=auth,
        catalog_source=YamlConfig(interp_cfg),
        catalog_cache=tmp_path / "cache",
    )
    c_interp = TestClient(app_interp)
    _login(c_interp)
    r_interp_404 = c_interp.get("/api/v1/evals/assets", params={"uri": "prompt://acme/risk/dev/missing-interp.md"})
    assert r_interp_404.status_code == 404
    assert str(tmp_path) not in r_interp_404.text
    assert "<store-root>" in r_interp_404.text
