#!/usr/bin/env bash
# End-to-end shell system test for provui (Phases 1-4).
# Boots a real moto_server S3 backend, seeds a fresh workspace with `provu seed-demo`,
# launches a real `provu serve` HTTP daemon, and exercises all API paths over HTTP
# including catalog, apps, experiments, diff, out-of-process runs, SSE, verification,
# seven-tab evidence workspace, payloads, outputs, replay, and a real repo tour.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/../../.." && pwd)"
WORK_DIR="$(mktemp -d "${TMPDIR:-/tmp}/provui-system-smoke.XXXXXX")"
S3_PID=""
UI_PID=""

cleanup() {
  if [[ -n "$UI_PID" ]]; then kill "$UI_PID" 2>/dev/null || true; wait "$UI_PID" 2>/dev/null || true; fi
  if [[ -n "$S3_PID" ]]; then kill "$S3_PID" 2>/dev/null || true; wait "$S3_PID" 2>/dev/null || true; fi
  chmod -R u+w "$WORK_DIR" 2>/dev/null || true
  rm -rf "$WORK_DIR"
}
trap cleanup EXIT

free_port() {
  uv run python -c "import socket; s=socket.socket(); s.bind(('127.0.0.1',0)); print(s.getsockname()[1]); s.close()"
}

S3_PORT="$(free_port)"
UI_PORT="$(free_port)"
export AWS_ACCESS_KEY_ID=demo
export AWS_SECRET_ACCESS_KEY=demo
export AWS_DEFAULT_REGION=us-east-1
export PROVUI_SESSION_SECRET="system-smoke-test-secret-0123456789abcdef"

echo "==> Starting moto_server on 127.0.0.1:${S3_PORT}"
uv run moto_server -H 127.0.0.1 -p "$S3_PORT" >"$WORK_DIR/moto.log" 2>&1 &
S3_PID=$!

for _ in $(seq 1 40); do
  if curl -fsS "http://127.0.0.1:${S3_PORT}/" >/dev/null 2>&1; then break; fi
  sleep 0.25
done

echo "==> Bootstrapping fresh demo workspace via provu seed-demo"
uv run provu seed-demo \
  --dir "$WORK_DIR/demo" \
  --s3-endpoint "http://127.0.0.1:${S3_PORT}" \
  --org acme \
  --env dev \
  --profile workbench

echo "==> Creating test user via provu user add"
uv run provu user add \
  --file "$WORK_DIR/users.yaml" \
  --id smoke \
  --actor smoke@example.com \
  --name "Smoke Tester" \
  --org acme \
  --roles researcher,systems,compliance \
  --password "smoke-test-password-123"

echo "==> Starting provu serve on 127.0.0.1:${UI_PORT}"
uv run provu serve \
  --host 127.0.0.1 \
  --port "$UI_PORT" \
  --users "$WORK_DIR/users.yaml" \
  --catalog "$WORK_DIR/demo/provcat.yaml" \
  --catalog-writable \
  --catalog-cache "$WORK_DIR/demo/cache" \
  --evidence-db "$WORK_DIR/demo/evidence.db" \
  --executions-db "$WORK_DIR/demo/executions.db" \
  --runs-root "$WORK_DIR/demo/runs" \
  --repo-root "$REPO_ROOT" \
  --frontend-dist "$REPO_ROOT/packages/provui/frontend/dist" \
  >"$WORK_DIR/provui.log" 2>&1 &
UI_PID=$!

for _ in $(seq 1 40); do
  if curl -fsS "http://127.0.0.1:${UI_PORT}/healthz" >/dev/null 2>&1; then break; fi
  sleep 0.25
done

echo "==> Exercising all Phase 1-5 API paths and real repo tour over HTTP"
uv run python - "$UI_PORT" <<'PY'
import json, sys, time, httpx

port = sys.argv[1]
base = f"http://127.0.0.1:{port}"
with httpx.Client(base_url=base, timeout=30.0) as c:
    # 1. Auth, web URL guard & core health
    assert c.get("/healthz").json()["status"] == "ok"
    assert c.get("/evaluations", headers={"Accept": "text/html"}, follow_redirects=False).status_code == 302
    assert c.get("/evaluations", headers={"Accept": "application/json"}, follow_redirects=False).status_code == 401
    tok_resp = c.post("/auth/token", json={"username": "smoke", "password": "smoke-test-password-123"})
    assert tok_resp.status_code == 200, tok_resp.text
    hdrs = {"Authorization": f"Bearer {tok_resp.json()['access_token']}"}
    assert c.get("/evaluations", headers=hdrs).status_code == 200
    me = c.get("/auth/me", headers=hdrs)
    assert me.status_code == 200 and me.json()["principal"]["org"] == "acme"
    health = c.get("/api/v1/system/health", headers=hdrs).json()
    assert health["phase"] == 5 and health["executions_configured"] is True

    # 2. Catalog, Projects, Experiments & Diff
    assert c.get("/api/v1/catalog/config", headers=hdrs).status_code == 200
    assert c.get("/api/v1/catalog/items", headers=hdrs).status_code == 200
    projects = c.get("/api/v1/projects", headers=hdrs).json()["projects"]
    assert len(projects) >= 7
    exps = c.get("/api/v1/experiments", headers=hdrs).json()["experiments"]
    assert len(exps) >= 3

    exp_uri = "experiment://acme/risk/dev/revenue/smoke-exp"
    v1 = c.post("/api/v1/experiments", json={
        "uri": exp_uri, "kind": "agent-eval", "description": "v1",
        "inputs": ["data://acme/demo/dev/reports/revenue-q4.txt"],
        "metrics": ["accuracy"], "project": "project://acme/risk/dev/revenue-assistant", "type": "revenue-qa",
    }, headers=hdrs)
    assert v1.status_code == 200, v1.text
    v2 = c.post("/api/v1/experiments", json={
        "uri": exp_uri, "kind": "agent-eval", "description": "v2",
        "inputs": ["data://acme/demo/dev/reports/revenue-q4.txt"],
        "metrics": ["accuracy", "f1"], "project": "project://acme/risk/dev/revenue-assistant", "type": "revenue-qa",
    }, headers=hdrs)
    assert v2.status_code == 200, v2.text
    diff = c.get("/api/v1/experiments/diff", params={"left_pin": v1.json()["pin"], "right_pin": v2.json()["pin"]}, headers=hdrs)
    assert diff.status_code == 200 and len(diff.json()["changes"]) == 2

    # 3. Out-of-process Run launch, SSE, Rerun-spec, Agents
    payload = {
        "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "smoke@example.com", "bundle_scheme": "run"},
        "project": "project://acme/risk/dev/revenue-assistant",
        "experiment": exp_uri,
        "agent": {
            "name": "smoke-agent", "backend": "litellm", "model": "gpt-4o-mini",
            "instructions": "Cite staged files.", "prompt": "Summarize.",
            "inputs": ["data://acme/demo/dev/reports/revenue-q4.txt"], "stream": True,
        },
        "mock_response": "Smoke run summary output.", "live_level": "bodies",
    }
    assert c.post("/api/v1/runs", json={**payload, "dry_run": True}, headers=hdrs).status_code == 200
    launch = c.post("/api/v1/runs", json={**payload, "dry_run": False}, headers=hdrs)
    assert launch.status_code == 202, launch.text
    eid = launch.json()["execution_id"]
    for _ in range(80):
        ex = c.get(f"/api/v1/executions/{eid}", headers=hdrs).json()["execution"]
        if ex["status"] in {"completed", "failed", "cancelled"}:
            break
        time.sleep(0.25)
    assert ex["status"] == "completed" and ex["run_id"], ex
    rid = ex["run_id"]
    sse = c.get(f"/api/v1/executions/{eid}/events", headers=hdrs)
    assert sse.status_code == 200 and '"type": "done"' in sse.text
    assert c.get(f"/api/v1/runs/{rid}/rerun-spec", headers=hdrs).status_code == 200
    assert len(c.get("/api/v1/agents", headers=hdrs).json()["agents"]) >= 1

    # 4. Phase 4 seven-tab Evidence workspace: overview, payloads, spans, access, outputs, verify, replay
    ws = c.get(f"/api/v1/evidence/runs/{rid}", headers=hdrs)
    assert ws.status_code == 200, ws.text
    wb = ws.json()
    assert wb["events"] and wb["spans"] and wb["access"] and wb["inputs"] and wb["outputs"] and wb["telemetry"]["policy_sha256"]
    sha = next(e["payload"] for e in wb["events"] if e["payload"])
    assert c.get(f"/api/v1/evidence/runs/{rid}/payloads/{sha}", headers=hdrs).status_code == 200
    rel = wb["outputs"][0]["rel_path"]
    out_prev = c.get(f"/api/v1/evidence/runs/{rid}/outputs/{rel}", headers=hdrs)
    assert out_prev.status_code == 200 and "Smoke run summary output." in out_prev.json()["text"]
    ver = c.post(f"/api/v1/evidence/runs/{rid}/verify", json={"require_bundle": True}, headers=hdrs).json()
    assert ver["ok"] is True, ver
    for lvl in ("names", "usage", "bodies"):
        rep = c.get(f"/api/v1/evidence/runs/{rid}/replay?level={lvl}", headers=hdrs)
        assert rep.status_code == 200 and rep.json()["total"] >= 1

    # 5. Phase 5 Evaluation Workbench: summary, leaderboard, assessments, pairwise arena, Elo, sweep & judge jobs
    wb_exp = "experiment://acme/eval/dev/filing/dag-benchmark"
    lb = c.get("/api/v1/evals/leaderboard", params={"experiment": wb_exp}, headers=hdrs)
    assert lb.status_code == 200 and len(lb.json()["rows"]) >= 3, lb.text
    pw = c.get("/api/v1/evals/pairwise", params={"experiment": wb_exp}, headers=hdrs)
    assert pw.status_code == 200 and pw.json()["next_pair"] is not None, pw.text
    pair = pw.json()["next_pair"]
    vote = c.post(
        "/api/v1/evals/pairwise",
        json={
            "run_a": pair["candidate_a"]["run_id"],
            "run_b": pair["candidate_b"]["run_id"],
            "winner": "a",
            "experiment": pair["experiment"],
            "question_key": pair["question_key"],
            "rationale": "Smoke blind vote",
        },
        headers=hdrs,
    )
    assert vote.status_code == 201 and len(vote.json()["elo"]) >= 2, vote.text
    jd = c.post(
        "/api/v1/evals/judges",
        json={"run_ids": [rid], "metric_name": "smoke_contains", "mode": "contains", "contains": "Smoke"},
        headers=hdrs,
    )
    assert jd.status_code == 202, jd.text
    jd_id = jd.json()["execution"]["execution_id"]
    for _ in range(80):
        jj = c.get(f"/api/v1/executions/{jd_id}", headers=hdrs).json()["execution"]
        if jj["status"] in {"completed", "failed", "cancelled"}:
            break
        time.sleep(0.25)
    assert jj["status"] == "completed", jj

    # 5b. Phase 5C-1 Eval Runs list, trace, judge-trace & sweep linter
    er = c.get("/api/v1/evals/runs", params={"experiment": wb_exp}, headers=hdrs)
    assert er.status_code == 200 and er.json()["total"] >= 3, er.text
    tr_run = er.json()["runs"][0]["run_id"]
    tr_resp = c.get(f"/api/v1/evals/runs/{tr_run}/trace", headers=hdrs)
    assert tr_resp.status_code == 200 and tr_resp.json()["run_id"] == tr_run, tr_resp.text
    jt_resp = c.get(f"/api/v1/evals/runs/{rid}/judge-trace", headers=hdrs)
    assert jt_resp.status_code == 200, jt_resp.text
    lint_resp = c.post(
        "/api/v1/evals/lint",
        json={"sweep_yaml": "run:\n  org: acme\n  domain: eval\n  env: dev\nsetups:\n  - name: s1\n    backend: litellm\n    model: openai/gpt-4o-mini\nquestions:\n  - id: q1\n    prompt: Hi\n"},
        headers=hdrs,
    )
    assert lint_resp.status_code == 200 and lint_resp.json()["ok"] is True, lint_resp.text

    # 6. Real repository walkthrough tour execution
    tr = c.post("/api/v1/tours/provcat-tutorial/run", json={"online": False}, headers=hdrs)
    assert tr.status_code == 202 and tr.json()["execution"]["app_uri"] == "project://acme/tours/dev/provcat-tutorial"
    teid = tr.json()["execution_id"]
    for _ in range(120):
        tj = c.get(f"/api/v1/executions/{teid}", headers=hdrs).json()["execution"]
        if tj["status"] in {"completed", "failed", "cancelled"}:
            break
        time.sleep(0.5)
    assert tj["status"] == "completed" and tj["exit_code"] == 0, tj
    print("ALL PHASE 1-5 SYSTEM SMOKE CHECKS PASSED!")
PY
