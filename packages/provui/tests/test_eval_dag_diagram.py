"""Tests for structured sweep DAG and Mermaid payloads on provui eval endpoints."""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml
from fastapi.testclient import TestClient

from provcat import Catalog, YamlConfig
from provevi import EvidenceEvent, Experiment, SqliteStore, sha256_bytes
from provrun.executors import make_child_run_id
from provui.app import create_app
from provui.auth import PasswordFileAuthProvider, add_user
from provui.broker import AllowAllBroker
from provui.eval_api import _build_sweep_dag_payload, _matches_question_filter

SECRET = "eval-dag-diagram-test-secret-0123456789"

DIAMOND_SWEEP_YAML = """\
run:
  org: acme
  domain: finance
  env: dev
setups:
  - name: analyst
    backend: litellm
    model: openai/gpt-4o-mini
questions:
  - id: company_overview
    prompt: Summarize company leadership and fiscal year.
  - id: revenue_analysis
    prompt: Extract annual revenue and growth rate.
    depends_on:
      - company_overview
  - id: product_segments
    prompt: Break down revenue by business unit.
  - id: strategic_outlook
    prompt: Synthesize revenue and product segment outlook.
    depends_on:
      - revenue_analysis
      - product_segments
  - id: executive_glossary
    prompt: List financial terms defined in the report.
"""


@pytest.fixture
def dag_client(tmp_path: Path) -> tuple[TestClient, Catalog, SqliteStore, str]:
    """Build a minimal authenticated provui TestClient with a rooted local catalog."""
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
    store_root = tmp_path / "store"
    store_root.mkdir(parents=True, exist_ok=True)
    cfg_path = tmp_path / "provcat.yaml"
    cfg_path.write_text(
        yaml.safe_dump(
            {
                "stores": {"local": {"driver": "file", "root": str(store_root)}},
                "schemes": {
                    "experiment": {
                        "parts": ["org", "domain", "env", "project", "name"],
                        "rest": "path",
                        "target": "local:///{org}/{domain}/{env}/experiments/{project}/{name}/{path}",
                    },
                },
            }
        ),
        encoding="utf-8",
    )
    cat = Catalog(YamlConfig(cfg_path).load())
    exp_uri = "experiment://acme/fin/dev/annual/q4-dag"
    cat.put(
        f"{exp_uri}/experiment.yaml",
        Experiment(kind="agent-eval", description="Diamond DAG eval").to_bytes(),
    )
    db_path = tmp_path / "evidence.db"
    store = SqliteStore(db_path)

    app = create_app(
        auth_provider=PasswordFileAuthProvider(users_file, session_secret=SECRET, secure_cookie=False),
        broker=AllowAllBroker(),
        catalog_source=YamlConfig(cfg_path),
        evidence_store=store,
    )
    client = TestClient(app)
    resp = client.post("/auth/login", json={"username": "alice", "password": "secret-password"})
    assert resp.status_code == 200, resp.text
    return client, cat, store, exp_uri


def test_build_sweep_dag_payload_edges_and_errors() -> None:
    """_build_sweep_dag_payload handles empty, non-dict, malformed, cyclic and valid specs."""
    assert _build_sweep_dag_payload(None) is None
    assert _build_sweep_dag_payload("") is None
    assert _build_sweep_dag_payload("questions: [unterminated") is None
    assert _build_sweep_dag_payload("- just\n- a\n- list\n") is None

    # Valid YAML string missing actor gets default_actor injected.
    dag = _build_sweep_dag_payload(DIAMOND_SWEEP_YAML, default_actor="alice@acme.local")
    assert dag is not None
    assert dag["order"] == [
        "company_overview",
        "revenue_analysis",
        "product_segments",
        "strategic_outlook",
        "executive_glossary",
    ]
    kinds = {node["id"]: node["kind"] for node in dag["nodes"]}
    assert kinds == {
        "company_overview": "root",
        "revenue_analysis": "dependent",
        "product_segments": "root",
        "strategic_outlook": "dependent",
        "executive_glossary": "standalone",
    }
    assert dag["edges"] == [
        {"from": "company_overview", "to": "revenue_analysis"},
        {"from": "revenue_analysis", "to": "strategic_outlook"},
        {"from": "product_segments", "to": "strategic_outlook"},
    ]
    assert "flowchart TD" in dag["mermaid"]
    assert "company_overview --> revenue_analysis" in dag["mermaid"]
    assert "product_segments --> strategic_outlook" in dag["mermaid"]

    # Cyclic dependency returns None instead of raising.
    cyclic_doc = {
        "run": {"org": "acme", "domain": "finance", "env": "dev"},
        "setups": [{"name": "a", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
        "questions": [
            {"id": "q1", "prompt": "P1", "depends_on": ["q2"]},
            {"id": "q2", "prompt": "P2", "depends_on": ["q1"]},
        ],
    }
    assert _build_sweep_dag_payload(cyclic_doc, default_actor="alice@acme.local") is None


def test_lint_endpoint_returns_structured_dag_and_mermaid(dag_client) -> None:
    """POST /api/v1/evals/lint returns dag nodes, edges, order and Mermaid flowchart."""
    client, _, _, _ = dag_client
    r = client.post(
        "/api/v1/evals/lint",
        json={"sweep_yaml": DIAMOND_SWEEP_YAML, "check_catalog": False},
    )
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["ok"] is True
    dag = body["dag"]
    assert dag is not None
    assert len(dag["nodes"]) == 5
    assert len(dag["edges"]) == 3
    assert dag["mermaid"].startswith("flowchart TD")
    assert "classDef root" in dag["mermaid"]
    assert "classDef dependent" in dag["mermaid"]
    assert "classDef standalone" in dag["mermaid"]

    # Invalid YAML syntax returns ok=False and dag=None.
    bad = client.post(
        "/api/v1/evals/lint",
        json={"sweep_yaml": "questions: [bad", "check_catalog": False},
    )
    assert bad.status_code == 200
    assert bad.json()["ok"] is False
    assert bad.json()["dag"] is None

    # Cyclic sweep dict returns ok=False and dag=None.
    cyc = client.post(
        "/api/v1/evals/lint",
        json={
            "sweep": {
                "run": {"org": "acme", "domain": "finance", "env": "dev"},
                "setups": [{"name": "a", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
                "questions": [
                    {"id": "a", "prompt": "A", "depends_on": ["b"]},
                    {"id": "b", "prompt": "B", "depends_on": ["a"]},
                ],
            },
            "check_catalog": False,
        },
    )
    assert cyc.status_code == 200
    assert cyc.json()["ok"] is False
    assert cyc.json()["dag"] is None


def test_config_endpoint_returns_dag_when_sweep_yaml_present(dag_client) -> None:
    """GET /api/v1/evals/config returns dag=None without sweep.yaml and full DAG once saved."""
    client, cat, _, exp_uri = dag_client

    r0 = client.get("/api/v1/evals/config", params={"experiment": exp_uri})
    assert r0.status_code == 200, r0.text
    assert r0.json()["dag"] is None

    cat.put(f"{exp_uri}/sweep.yaml", DIAMOND_SWEEP_YAML.encode("utf-8"))
    r1 = client.get("/api/v1/evals/config", params={"experiment": exp_uri})
    assert r1.status_code == 200, r1.text
    dag = r1.json()["dag"]
    assert dag is not None
    assert dag["order"] == [
        "company_overview",
        "revenue_analysis",
        "product_segments",
        "strategic_outlook",
        "executive_glossary",
    ]
    assert "revenue_analysis --> strategic_outlook" in dag["mermaid"]


def test_malformed_yaml_and_invalid_uri_do_not_500(dag_client) -> None:
    """Malformed YAML in config files and invalid catalog URIs return 200 with dag=None, never 500."""
    client, cat, _, exp_uri = dag_client

    # Invalid catalog URI syntax raises ValueError in check_uri(); lint and config must catch it cleanly.
    bad_uri_yaml = """\
run:
  org: acme
  domain: finance
  env: dev
experiment: experiment://acme/bad?x=1
setups:
  - name: analyst
    backend: litellm
    model: openai/gpt-4o-mini
questions:
  - id: q1
    prompt: Check revenue.
"""
    lint_bad_uri = client.post("/api/v1/evals/lint", json={"sweep_yaml": bad_uri_yaml, "check_catalog": False})
    assert lint_bad_uri.status_code == 200, lint_bad_uri.text
    assert lint_bad_uri.json()["ok"] is False
    assert lint_bad_uri.json()["dag"] is None

    cat.put(f"{exp_uri}/sweep.yaml", bad_uri_yaml.encode("utf-8"))
    cfg_bad_uri = client.get("/api/v1/evals/config", params={"experiment": exp_uri})
    assert cfg_bad_uri.status_code == 200, cfg_bad_uri.text
    assert cfg_bad_uri.json()["dag"] is None

    # Malformed YAML in both experiment.yaml and sweep.yaml must return 200 with raw text preserved.
    cat.put(f"{exp_uri}/experiment.yaml", b"kind: [broken")
    cat.put(f"{exp_uri}/sweep.yaml", b"questions: [unterminated")
    cfg_broken = client.get("/api/v1/evals/config", params={"experiment": exp_uri})
    assert cfg_broken.status_code == 200, cfg_broken.text
    body = cfg_broken.json()
    assert body["experiment_yaml"] == "kind: [broken"
    assert body["experiment_doc"] is None
    assert body["sweep_yaml"] == "questions: [unterminated"
    assert body["sweep_doc"] is None
    assert body["dag"] is None

    # Unhashable YAML mapping keys (TypeError in load_yaml) must also return 200 without 500.
    cat.put(f"{exp_uri}/experiment.yaml", b"{kind}: agent-eval\n")
    cat.put(f"{exp_uri}/sweep.yaml", b"{model}: gpt-4o\n")
    cfg_unhashable = client.get("/api/v1/evals/config", params={"experiment": exp_uri})
    assert cfg_unhashable.status_code == 200, cfg_unhashable.text
    assert cfg_unhashable.json()["experiment_doc"] is None
    assert cfg_unhashable.json()["sweep_doc"] is None
    assert cfg_unhashable.json()["dag"] is None

    # Mixed-type unknown YAML keys (bool + str) must not raise TypeError during sorting.
    mixed_unknown_yaml = "true: 1\nfoo: 2\n"
    lint_mixed = client.post("/api/v1/evals/lint", json={"sweep_yaml": mixed_unknown_yaml, "check_catalog": False})
    assert lint_mixed.status_code == 200, lint_mixed.text
    assert lint_mixed.json()["ok"] is False
    assert lint_mixed.json()["dag"] is None

    mixed_setup_yaml = """\
run:
  org: acme
  domain: finance
  env: dev
setups:
  - name: analyst
    backend: litellm
    model: openai/gpt-4o-mini
    true: 1
    extra_key: 2
questions:
  - id: q1
    prompt: Check.
    false: 1
    extra_q: 2
"""
    lint_mixed_setup = client.post("/api/v1/evals/lint", json={"sweep_yaml": mixed_setup_yaml, "check_catalog": False})
    assert lint_mixed_setup.status_code == 200, lint_mixed_setup.text
    assert lint_mixed_setup.json()["ok"] is False
    assert lint_mixed_setup.json()["dag"] is None

    mixed_question_yaml = """\
run:
  org: acme
  domain: finance
  env: dev
setups:
  - name: analyst
    backend: litellm
    model: openai/gpt-4o-mini
questions:
  - id: q1
    prompt: Check.
    false: 1
    extra_q: 2
"""
    lint_mixed_q = client.post("/api/v1/evals/lint", json={"sweep_yaml": mixed_question_yaml, "check_catalog": False})
    assert lint_mixed_q.status_code == 200, lint_mixed_q.text
    assert lint_mixed_q.json()["ok"] is False
    assert lint_mixed_q.json()["dag"] is None

    # Non-string question.instructions / mock_response must fail cleanly (not AttributeError 500 on check_catalog=True).
    bad_instr_yaml = """\
run:
  org: acme
  domain: finance
  env: dev
setups:
  - name: analyst
    backend: litellm
    model: openai/gpt-4o-mini
questions:
  - id: q1
    prompt: Check.
    instructions: 123
"""
    lint_bad_instr = client.post("/api/v1/evals/lint", json={"sweep_yaml": bad_instr_yaml, "check_catalog": True})
    assert lint_bad_instr.status_code == 200, lint_bad_instr.text
    assert lint_bad_instr.json()["ok"] is False
    assert lint_bad_instr.json()["dag"] is None

    bad_mock_yaml = """\
run:
  org: acme
  domain: finance
  env: dev
setups:
  - name: analyst
    backend: litellm
    model: openai/gpt-4o-mini
questions:
  - id: q1
    prompt: Check.
    mock_response:
      nested: true
"""
    lint_bad_mock = client.post("/api/v1/evals/lint", json={"sweep_yaml": bad_mock_yaml, "check_catalog": True})
    assert lint_bad_mock.status_code == 200, lint_bad_mock.text
    assert lint_bad_mock.json()["ok"] is False
    assert lint_bad_mock.json()["dag"] is None


def test_question_filter_matches_slugified_and_truncated_child_run_ids(dag_client, tmp_path: Path) -> None:
    """Clicking a Question DAG node filters runs even when SweepQuestion.id is uppercase, dotted or >55 chars."""
    client, _, store, exp_uri = dag_client
    root_id = "run-20261208T120000Z-deadbeef"
    long_qid = "Revenue.Analysis_" + "x" * 44  # 61 chars (>55), uppercase and dotted
    special_qids = ["Q1", "Step.2_", long_qid]

    created_ids: dict[str, str] = {}
    for qid in special_qids:
        child_id = make_child_run_id(root_id, "analyst", qid)
        created_ids[qid] = child_id
        w = store.open_run(child_id, tmp_path / "runs" / child_id / "evidence")
        e0 = EvidenceEvent(
            run_id=child_id,
            seq=0,
            time="2026-12-08T12:00:00.000000Z",
            type="run_created",
            component="provrun",
            actor="alice@acme.local",
            data={
                "org": "acme",
                "domain": "finance",
                "env": "dev",
                "mode": "dev",
                "agent": "analyst",
                "experiment": exp_uri,
                "spec": {"model": "openai/gpt-4o-mini", "prompt": f"Prompt for {qid}"},
            },
        )
        e0_line = e0.line()
        w.append(e0_line)
        e1 = EvidenceEvent(
            run_id=child_id,
            seq=1,
            time="2026-12-08T12:00:01.000000Z",
            type="run_completed",
            component="provrun",
            actor="alice@acme.local",
            data={"status": "completed"},
            prev=sha256_bytes(e0_line.encode("utf-8")),
        )
        w.append(e1.line())
        w.close()

    for qid in special_qids:
        r = client.get("/api/v1/evals/runs", params={"experiment": exp_uri, "question": qid})
        assert r.status_code == 200, r.text
        run_ids = [item["run_id"] for item in r.json()["runs"]]
        assert run_ids == [created_ids[qid]], f"expected {qid} to match {created_ids[qid]}, got {run_ids}"

    # Direct unit checks for exact, prompt-text and non-match branches.
    assert _matches_question_filter("q1", "run-20261208T120000Z-aaaaaaaa", "q1", None) is True
    assert _matches_question_filter("Full prompt", "run-20261208T120000Z-aaaaaaaa", "other", "Full prompt") is True
    assert _matches_question_filter("Unrelated", created_ids["Q1"], "q1", None) is False
