"""Tests for Stage 2C-3 provui React Approvals & Forms, UiDocRenderer, and run execution_id wiring."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from provevi import EvidenceEvent, SqliteStore
from provrun.access import Grant
from provui import (
    ActionRequest,
    AllowAllBroker,
    PasswordFileAuthProvider,
    PermissionBroker,
    PermissionSummary,
    add_user,
    create_app,
    save_users_file,
)
from provui.noun_api import _sanitize_run_row

_FRONTEND_DIR = Path(__file__).resolve().parents[1] / "frontend"


class _DenyRunReadBroker(PermissionBroker):
    """Test broker that denies run.read to verify 403 enforcement on /waits SPA routes."""

    name = "deny_run_read"

    def decide_action(self, request: ActionRequest) -> Grant:
        denied = request.action == "run.read"
        return Grant(
            id="g-deny-run-read",
            uri=request.resource,
            mode=request.mode or request.action,
            decision="deny" if denied else "grant",
            reason="denied by test broker" if denied else "allowed",
            expires_at=None,
            policy="test_deny_run_read",
        )

    def effective_permissions(
        self,
        resource: str,
        roles: Any,
        *,
        read_only: bool = False,
    ) -> list[PermissionSummary]:
        return AllowAllBroker().effective_permissions(resource, roles, read_only=read_only)


def _make_auth(tmp_path: Path) -> PasswordFileAuthProvider:
    tmp_path.mkdir(parents=True, exist_ok=True)
    users_file = tmp_path / "users.yaml"
    save_users_file(users_file, {})
    add_user(
        users_file,
        user_id="alice",
        password="alice-password",
        actor="alice@acme.test",
        display_name="Alice",
        org="acme",
        roles=["compliance", "user"],
    )
    return PasswordFileAuthProvider(
        users_file=users_file,
        session_secret="test-secret-0123456789abcdef0123456789",
    )


def test_sanitize_run_row_and_evidence_workspace_expose_execution_id(tmp_path: Path) -> None:
    """_sanitize_run_row and GET /api/v1/evidence/runs/{run_id} expose execution_id for inline wait linking."""
    sample = _sanitize_run_row(
        {
            "run_id": "run-exec-link-1",
            "status": "paused",
            "execution_id": "exec-link-42",
            "params": {"model": "mock-model"},
        }
    )
    assert sample["execution_id"] == "exec-link-42"

    runs_dir = tmp_path / "runs"
    runs_dir.mkdir()
    ev_store = SqliteStore(tmp_path / "evidence.db")

    run_id = "run-exec-link-99"
    ev_folder = runs_dir / run_id / "evidence"
    ev_folder.mkdir(parents=True, exist_ok=True)
    writer = ev_store.open_run(run_id, ev_folder)
    try:
        writer.append(
            EvidenceEvent(
                run_id=run_id,
                seq=1,
                time="2026-01-01T00:00:00Z",
                type="run_created",
                actor="alice@acme.test",
                component="runner",
                data={
                    "org": "acme",
                    "domain": "ops",
                    "env": "dev",
                    "actor": "alice@acme.test",
                    "execution_id": "exec-live-99",
                    "mode": "agent",
                    "spec": {},
                },
            ).line()
        )
    finally:
        writer.close()

    app = create_app(
        auth_provider=_make_auth(tmp_path),
        broker=AllowAllBroker(),
        evidence_store=ev_store,
    )
    with TestClient(app) as tc:
        token = tc.post("/auth/token", json={"username": "alice", "password": "alice-password"})
        assert token.status_code == 200
        hdrs = {"Authorization": f"Bearer {token.json()['access_token']}"}

        runs_res = tc.get("/api/v1/runs", headers=hdrs)
        assert runs_res.status_code == 200
        matched = [r for r in runs_res.json()["runs"] if r["run_id"] == run_id]
        assert matched and matched[0]["execution_id"] == "exec-live-99"

        ws = tc.get(f"/api/v1/evidence/runs/{run_id}", headers=hdrs)
        assert ws.status_code == 200
        assert ws.json()["run"]["execution_id"] == "exec-live-99"


def test_waits_spa_routes_enforce_auth_and_serve_shell(tmp_path: Path) -> None:
    """GET /waits and /waits/{wait_id} guard anonymous and denied requests, and serve SPA when allowed."""
    static_dir = tmp_path / "dist"
    static_dir.mkdir()
    (static_dir / "index.html").write_text("<!doctype html><div id='root'>MahaCata SPA</div>", encoding="utf-8")

    app = create_app(
        auth_provider=_make_auth(tmp_path / "allow"),
        broker=AllowAllBroker(),
        frontend_dist=static_dir,
    )
    with TestClient(app) as tc:
        for path in ("/waits", "/waits/w-bookmark-123"):
            html_anon = tc.get(path, headers={"Accept": "text/html"}, follow_redirects=False)
            assert html_anon.status_code == 302
            assert html_anon.headers["location"].startswith("/login?next=")

            api_anon = tc.get(path, headers={"Accept": "application/json"}, follow_redirects=False)
            assert api_anon.status_code == 401

        login = tc.post("/auth/login", json={"username": "alice", "password": "alice-password"})
        assert login.status_code == 200
        r_list = tc.get("/waits")
        assert r_list.status_code == 200
        assert "MahaCata SPA" in r_list.text
        r_det = tc.get("/waits/w-bookmark-123")
        assert r_det.status_code == 200
        assert "MahaCata SPA" in r_det.text

    # Broker denying run.read MUST return HTTP 403 for both /waits and /waits/{wait_id}.
    denied_app = create_app(
        auth_provider=_make_auth(tmp_path / "deny"),
        broker=_DenyRunReadBroker(),
        frontend_dist=static_dir,
    )
    with TestClient(denied_app) as tc_deny:
        login = tc_deny.post("/auth/login", json={"username": "alice", "password": "alice-password"})
        assert login.status_code == 200
        assert tc_deny.get("/waits").status_code == 403
        assert tc_deny.get("/waits/w-bookmark-123").status_code == 403


def test_stage2c3_frontend_components_have_zero_unsafe_html_or_eval() -> None:
    """Pure-data UiDocRenderer and Stage 2C-3 React views never use unsafe DOM injection or eval primitives."""
    targets = [
        _FRONTEND_DIR / "src" / "uiDocModel.ts",
        _FRONTEND_DIR / "src" / "components" / "UiDocRenderer.tsx",
        _FRONTEND_DIR / "src" / "components" / "WaitsView.tsx",
        _FRONTEND_DIR / "src" / "components" / "AppShell.tsx",
        _FRONTEND_DIR / "src" / "components" / "AppsView.tsx",
        _FRONTEND_DIR / "src" / "components" / "EvidenceWorkspace.tsx",
        _FRONTEND_DIR / "src" / "components" / "LiveFeedPanel.tsx",
        _FRONTEND_DIR / "src" / "components" / "RunsView.tsx",
    ]
    forbidden = (
        "dangerouslySetInnerHTML",
        "innerHTML",
        "outerHTML",
        "insertAdjacentHTML",
        "document.write",
        "eval(",
        "new Function",
    )
    for path in targets:
        text = path.read_text(encoding="utf-8")
        for token in forbidden:
            assert token not in text, f"Forbidden token {token!r} found in {path.name}"


def test_stage2c3_frontend_unit_tests_and_typecheck() -> None:
    """Run Node TypeScript unit tests (and tsc when node_modules exists) for Stage 2C-3 frontend logic."""
    node = shutil.which("node")
    if node is None:
        pytest.skip("node not installed")
    ver = subprocess.run([node, "-v"], capture_output=True, text=True, check=True).stdout.strip().lstrip("v")
    parts = [int(p) for p in ver.split(".")[:2]]
    if tuple(parts) < (22, 18):
        pytest.skip(f"node {ver} lacks native strip-types support (needs >= 22.18)")

    res = subprocess.run(
        [node, "--test", "tests/stage2c3_waits_and_uidoc.test.ts"],
        cwd=_FRONTEND_DIR,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, f"node --test failed:\n{res.stdout}\n{res.stderr}"

    tsc = _FRONTEND_DIR / "node_modules" / ".bin" / "tsc"
    if tsc.exists():
        tc_res: Any = subprocess.run(
            [str(tsc), "--noEmit"],
            cwd=_FRONTEND_DIR,
            capture_output=True,
            text=True,
            check=False,
        )
        assert tc_res.returncode == 0, f"tsc --noEmit failed:\n{tc_res.stdout}\n{tc_res.stderr}"
