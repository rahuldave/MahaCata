"""Tests for Stage 2C-1: provui waits API, numbered SSE, steering, resume, execution park SSE, and AppManifest forms."""

from __future__ import annotations

import asyncio
import json
import os
import time
from collections.abc import Iterable
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest
import yaml
from fastapi.testclient import TestClient

from provcat import YamlConfig
from provevi import AppManifest, EvidenceEvent, ProveviError, SqliteStore, read_app
from provevi.cli import main as prove_main
from provrun import (
    ExecutionFencedError,
    ExecutionHandle,
    LocalFileJournalBackend,
    LocalProcessOrchestrator,
    ProvrunError,
    SqliteExecutionStore,
    WaitRecord,
)
from provrun.access import Grant
from provrun.docker_orchestrator import LocalDockerOrchestrator
from provui import (
    ActionRequest,
    AllowAllBroker,
    JobSupervisor,
    PasswordFileAuthProvider,
    PermissionBroker,
    PermissionSummary,
    add_user,
    create_app,
    save_users_file,
    waits_api_router,
)
from provui.waits_api import MAX_STEER_BODY_BYTES
from provui.web_guard import DECLARED_SPA_PREFIXES, resolve_web_route_requirements, verify_web_route_coverage


class _RecordingPolicyBroker(PermissionBroker):
    """Test broker that records ActionRequests and enforces configurable deny rules."""

    name = "recording_policy"

    def __init__(
        self,
        *,
        denied_actions: set[str] | None = None,
        denied_resources: set[str] | None = None,
        denied_pairs: set[tuple[str, str]] | None = None,
    ) -> None:
        self.denied_actions = set(denied_actions or ())
        self.denied_resources = set(denied_resources or ())
        self.denied_pairs = set(denied_pairs or ())
        self.seen: list[ActionRequest] = []

    def decide_action(self, req: ActionRequest) -> Grant:
        """Record the ActionRequest and deny if it matches any configured deny rule."""
        self.seen.append(req)
        blocked = (
            req.action in self.denied_actions
            or req.resource in self.denied_resources
            or (req.action, req.resource) in self.denied_pairs
        )
        return Grant(
            id=f"g-{len(self.seen)}",
            uri=req.resource,
            mode=req.mode or req.action,
            decision="deny" if blocked else "grant",
            reason="denied by test broker" if blocked else "granted by test broker",
            expires_at=None,
            policy="test_policy",
        )

    def effective_permissions(
        self,
        resource: str,
        roles: Iterable[str],
        *,
        read_only: bool = False,
    ) -> list[PermissionSummary]:
        """Return allow-all summaries for catalog inspection."""
        return AllowAllBroker().effective_permissions(resource, roles, read_only=read_only)


def _iso_offset(seconds: int) -> str:
    """Return a UTC ISO timestamp offset by seconds from now."""
    return (datetime.now(timezone.utc) + timedelta(seconds=seconds)).strftime("%Y-%m-%dT%H:%M:%SZ")


def _make_auth_and_env(
    tmp_path: Path,
    *,
    broker: PermissionBroker | None = None,
    with_catalog: bool = False,
    sweep_interval: float = 0.0,
    exec_db_path: Path | None = None,
) -> dict[str, Any]:
    """Build a TestClient-ready provui app with PasswordFileAuthProvider, JobSupervisor, and SqliteExecutionStore."""
    users_file = tmp_path / "users.yaml"
    save_users_file(users_file, {})
    add_user(
        users_file,
        user_id="alice",
        password="alice-secret",
        actor="alice@acme.test",
        display_name="Alice",
        org="acme",
        roles=["user"],
    )
    add_user(
        users_file,
        user_id="alice_comp",
        password="alice-comp-secret",
        actor="alice_comp@acme.test",
        display_name="Alice Compliance",
        org="acme",
        roles=["compliance"],
    )
    add_user(
        users_file,
        user_id="alice_upper",
        password="alice-upper-secret",
        actor="Alice@Acme.Test",
        display_name="Alice Upper",
        org="acme",
        roles=["compliance"],
    )
    add_user(
        users_file,
        user_id="bob",
        password="bob-secret",
        actor="bob@acme.test",
        display_name="Bob",
        org="acme",
        roles=["compliance", "user"],
    )
    add_user(
        users_file,
        user_id="carol",
        password="carol-secret",
        actor="carol@acme.test",
        display_name="Carol",
        org="acme",
        roles=["executive"],
    )
    add_user(
        users_file,
        user_id="alice_alt",
        password="alt-secret",
        actor="alice@acme.test",
        display_name="Alice Alt",
        org="acme",
        roles=["compliance"],
    )

    auth = PasswordFileAuthProvider(
        users_file=users_file,
        session_secret="test-secret-0123456789abcdef0123456789",
    )
    exec_store = SqliteExecutionStore(exec_db_path or (tmp_path / "executions.db"))
    work_dir = tmp_path / "work"
    runs_root = tmp_path / "runs"
    work_dir.mkdir(parents=True, exist_ok=True)
    runs_root.mkdir(parents=True, exist_ok=True)
    journal = LocalFileJournalBackend(work_dir / "journal")
    orch = LocalProcessOrchestrator(exec_store, work_dir=work_dir / "orch", journal=journal)
    sup = JobSupervisor(
        exec_store,
        work_dir=work_dir,
        runs_root=runs_root,
        orchestrator=orch,
    )
    ev_store = SqliteStore(tmp_path / "evidence.db")

    cat_source = None
    if with_catalog:
        cfg_path = tmp_path / "catalog.yaml"
        cfg_path.write_text(
            yaml.safe_dump(
                {
                    "projects": {
                        "project://acme/ops/dev/vendor": {
                            "name": "Vendor Ops",
                            "description": "Vendor review workflows",
                            "owner": "ops@acme.test",
                            "status": "active",
                        }
                    },
                    "apps": {},
                }
            ),
            encoding="utf-8",
        )
        cat_source = YamlConfig(cfg_path, writable=True)

    app = create_app(
        auth_provider=auth,
        broker=broker,
        catalog_source=cat_source,
        evidence_store=ev_store,
        job_supervisor=sup,
    )
    app.state.wait_expiry_sweep_interval_s = sweep_interval
    app.state.wait_sse_poll_s = 0.02

    def _headers(username: str, password: str) -> dict[str, str]:
        with TestClient(app) as tc:
            r = tc.post("/auth/token", json={"username": username, "password": password})
            assert r.status_code == 200, r.text
            return {"Authorization": f"Bearer {r.json()['access_token']}"}

    return {
        "app": app,
        "store": exec_store,
        "supervisor": sup,
        "evidence_store": ev_store,
        "work_dir": work_dir,
        "runs_root": runs_root,
        "journal": journal,
        "catalog_source": cat_source,
        "headers": _headers,
    }


def _seed_execution(
    env: dict[str, Any],
    *,
    exec_id: str = "exec-2c1-001",
    status: str = "running",
    session_id: str | None = "sess-1",
    app_uri: str | None = "app://acme/ops/dev/vendor/portal",
    project_uri: str | None = "project://acme/ops/dev/vendor",
    surface: str | None = "react_app",
    active_wait_id: str | None = None,
    with_stream: bool = False,
    orchestrator_name: str | None = None,
    event_log_path: str | None = None,
) -> ExecutionHandle:
    """Insert an ExecutionHandle and active lease into SqliteExecutionStore."""
    store: SqliteExecutionStore = env["store"]
    work_dir: Path = env["work_dir"]
    exec_dir = work_dir / exec_id
    exec_dir.mkdir(parents=True, exist_ok=True)
    stream_path = Path(event_log_path) if event_log_path is not None else (exec_dir / "stream.jsonl")
    if with_stream and event_log_path is None and not stream_path.exists():
        stream_path.write_text("", encoding="utf-8")
    meta: dict[str, Any] = {
        "source": "provui",
        "org": "acme",
        "domain": "ops",
        "env": "dev",
        "params": {},
    }
    if app_uri is not None:
        meta["app_uri"] = app_uri
    if project_uri is not None:
        meta["project_uri"] = project_uri
    if session_id is not None:
        meta["session_id"] = session_id
        meta["params"]["session_id"] = session_id
    if surface is not None:
        meta["surface"] = surface
        meta["params"]["surface"] = surface
    if active_wait_id:
        meta["active_wait_id"] = active_wait_id
    handle = ExecutionHandle(
        execution_id=exec_id,
        kind="single_run",
        orchestrator_name=orchestrator_name or env["supervisor"].orchestrator.name,
        topology="subprocess",
        status="queued",
        run_ids=(f"run-{exec_id}",),
        requested_by="alice@acme.test",
        event_log_path=str(stream_path) if event_log_path != "" else None,
        log_path=str(exec_dir / "worker.log"),
        started_at=_iso_offset(-60),
        metadata=meta,
    )
    store.upsert(handle)
    store.acquire_lease(exec_id, attempt_id="att-1", worker_node_id="local", lease_seconds=120.0)
    if status != "queued":
        store.upsert(ExecutionHandle(**{**handle.__dict__, "status": status}))
    return store.get(exec_id) or handle


def _seed_wait(
    store: SqliteExecutionStore,
    *,
    wait_id: str = "w-2c1-1",
    exec_id: str = "exec-2c1-001",
    kind: str = "approval",
    wait_key: str = "policy:approve-1",
    prompt_text: str = "Approve wire transfer?",
    ui_doc: str | None = (
        "## Wire Approval\n\n"
        '<Callout kind="warning">Verify amount before approving.</Callout>\n\n'
        '<Confirm name="approved" approve-label="Approve" reject-label="Reject" />\n'
        '<Field name="comment" label="Reviewer comment" />\n'
    ),
    schema: dict[str, Any] | None = None,
    context: dict[str, Any] | None = None,
    required_roles: list[str] | None = None,
    forbid_self_approval: bool = False,
    deadline_at: str | None = None,
    requested_by_principal_id: str = "alice",
    requested_by_actor: str = "alice@acme.test",
    park: bool = True,
) -> WaitRecord:
    """Open a durable WaitRecord while running and optionally park the execution into waiting_human."""
    eff_schema = schema or {
        "type": "object",
        "additionalProperties": False,
        "required": ["approved"],
        "properties": {
            "approved": {"type": "boolean"},
            "comment": {"type": "string", "default": ""},
        },
    }
    cur = store.get(exec_id)
    if cur is not None and cur.status != "running":
        store.upsert(ExecutionHandle(**{**cur.__dict__, "status": "running"}))
    rec = WaitRecord(
        wait_id=wait_id,
        execution_id=exec_id,
        attempt_id="att-1",
        fencing_epoch=1,
        run_id=f"run-{exec_id}",
        step_seq=1,
        wait_key=wait_key,
        kind=kind,
        prompt_text=prompt_text,
        response_schema_json=json.dumps(eff_schema),
        ui_doc_text=ui_doc,
        context_json=json.dumps(context if context is not None else {"amount": 5000}),
        required_roles_json=json.dumps(required_roles or []),
        forbid_self_approval=forbid_self_approval,
        deadline_at=deadline_at,
        requested_by_principal_id=requested_by_principal_id,
        requested_by_actor=requested_by_actor,
    )
    opened, _ = store.open_wait(rec)
    if park:
        store.park_execution(exec_id, reason="waiting_human", active_wait_id=opened.wait_id)
    return opened


def _parse_sse(raw_text: str) -> list[dict[str, Any]]:
    """Parse SSE text into frames with optional id, event, and decoded JSON data."""
    frames: list[dict[str, Any]] = []
    cur: dict[str, Any] = {}
    for line in raw_text.splitlines():
        if not line:
            if cur:
                frames.append(cur)
                cur = {}
            continue
        if line.startswith(":"):
            continue
        if line.startswith("id:"):
            cur["id"] = int(line.split(":", 1)[1].strip())
        elif line.startswith("event:"):
            cur["event"] = line.split(":", 1)[1].strip()
        elif line.startswith("data:"):
            cur["data"] = json.loads(line.split(":", 1)[1].strip())
    if cur:
        frames.append(cur)
    return frames


def test_app_manifest_start_forms_provevi_cli_and_catalog_api(tmp_path: Path) -> None:
    """AppManifest, prove app write CLI, and provui catalog_api validate and expose input_schema and ui_doc."""
    base = AppManifest(name="Plain App", status="active")
    assert "input_schema" not in base.to_dict()
    assert "ui_doc" not in base.to_dict()

    schema = {
        "type": "object",
        "additionalProperties": False,
        "required": ["vendor_name"],
        "properties": {
            "vendor_name": {"type": "string", "minLength": 1},
            "priority": {"type": "string", "enum": ["low", "high"]},
        },
    }
    ui_doc = (
        "## Vendor Review\n\n"
        '<Callout kind="info">Enter vendor details.</Callout>\n\n'
        '<Field name="vendor_name" label="Vendor" />\n'
        '<Choice name="priority" mode="single" label="Priority" />\n'
    )
    with_form = AppManifest(name="Vendor Portal", status="active", input_schema=schema, ui_doc=ui_doc)
    assert with_form.input_schema == schema
    assert with_form.ui_doc == ui_doc
    roundtrip = AppManifest.from_dict(yaml.safe_load(with_form.to_bytes().decode("utf-8")), "app://test")
    assert roundtrip == with_form

    schema_mut = dict(schema)
    m_iso = AppManifest(name="Iso", input_schema=schema_mut)
    schema_mut["title"] = "mutated"
    assert m_iso.input_schema is not None and "title" not in m_iso.input_schema

    with pytest.raises(ProveviError, match="mapping"):
        AppManifest(name="Bad", input_schema="not-a-dict")  # type: ignore[arg-type]
    with pytest.raises(ProveviError, match="finite JSON"):
        AppManifest(name="Bad", input_schema={"x": float("nan")})
    with pytest.raises(ProveviError, match="exceeds"):
        AppManifest(name="Bad", input_schema={"type": "object", "description": "a" * (70 * 1024)})
    with pytest.raises(ProveviError, match="invalid app input_schema"):
        AppManifest(name="Bad", input_schema={"type": "not-a-json-schema-type"})
    with pytest.raises(ProveviError, match="must be text"):
        AppManifest(name="Bad", ui_doc=123)  # type: ignore[arg-type]
    with pytest.raises(ProveviError, match="NUL"):
        AppManifest(name="Bad", ui_doc="hi\x00there")
    with pytest.raises(ProveviError, match="surrogate"):
        AppManifest(name="Bad", ui_doc="hi\ud800")
    with pytest.raises(ProveviError, match="must not be empty"):
        AppManifest(name="Bad", ui_doc="   ")
    with pytest.raises(ProveviError, match="exceeds"):
        AppManifest(name="Bad", ui_doc="x" * (70 * 1024))
    with pytest.raises(ProveviError, match="invalid app ui_doc"):
        AppManifest(name="Bad", input_schema=schema, ui_doc="<script>alert(1)</script>")
    with pytest.raises(ProveviError, match="invalid app ui_doc"):
        AppManifest(name="Bad", input_schema=schema, ui_doc='<Field name="missing_field" label="Bad" />')

    # prove app write CLI flags
    cfg_path = tmp_path / "cli_catalog.yaml"
    cfg_path.write_text(
        yaml.safe_dump(
            {
                "projects": {"project://acme/ops/dev/vendor": {"name": "Vendor", "status": "active"}},
                "apps": {},
            }
        ),
        encoding="utf-8",
    )
    schema_file = tmp_path / "start_schema.json"
    schema_file.write_text(json.dumps(schema), encoding="utf-8")
    doc_file = tmp_path / "start_form.md"
    doc_file.write_text(ui_doc, encoding="utf-8")
    app_uri = "app://acme/ops/dev/vendor/portal"

    rc = prove_main(
        [
            "app",
            "write",
            app_uri,
            "--config",
            str(cfg_path),
            "--name",
            "Vendor Portal",
            "--status",
            "active",
            "--input-schema",
            str(schema_file),
            "--ui-doc",
            str(doc_file),
        ]
    )
    assert rc == 0
    rec = read_app(YamlConfig(cfg_path), app_uri)
    assert rec.app.input_schema == schema and rec.app.ui_doc == ui_doc
    assert rec.as_dict()["input_schema"] == schema and rec.as_dict()["ui_doc"] == ui_doc

    assert prove_main(["app", "write", app_uri, "--config", str(cfg_path), "--name", "Vendor Portal v2"]) == 0
    rec2 = read_app(YamlConfig(cfg_path), app_uri)
    assert rec2.app.name == "Vendor Portal v2" and rec2.app.input_schema == schema and rec2.app.ui_doc == ui_doc

    assert (
        prove_main(["app", "write", app_uri, "--config", str(cfg_path), "--clear-input-schema", "--clear-ui-doc"]) == 0
    )
    rec3 = read_app(YamlConfig(cfg_path), app_uri)
    assert rec3.app.input_schema is None and rec3.app.ui_doc is None
    assert rec3.as_dict()["input_schema"] is None and rec3.as_dict()["ui_doc"] is None

    for bad_args in (
        ["--input-schema", str(schema_file), "--clear-input-schema"],
        ["--ui-doc", str(doc_file), "--clear-ui-doc"],
        ["--input-schema", str(tmp_path / "nope.json")],
        ["--ui-doc", str(tmp_path / "nope.md")],
    ):
        assert prove_main(["app", "write", app_uri, "--config", str(cfg_path), *bad_args]) != 0
    bad_schema_file = tmp_path / "bad.yaml"
    bad_schema_file.write_text("- not-an-object\n", encoding="utf-8")
    assert prove_main(["app", "write", app_uri, "--config", str(cfg_path), "--input-schema", str(bad_schema_file)]) != 0
    broken_yaml = tmp_path / "broken.yaml"
    broken_yaml.write_text("::::\n  - [unclosed", encoding="utf-8")
    assert prove_main(["app", "write", app_uri, "--config", str(cfg_path), "--input-schema", str(broken_yaml)]) != 0
    bad_utf8 = tmp_path / "bad.bin"
    bad_utf8.write_bytes(b"\xff\xfe\xfd")
    assert prove_main(["app", "write", app_uri, "--config", str(cfg_path), "--ui-doc", str(bad_utf8)]) != 0

    # provui catalog_api POST /api/v1/projects/apps + GET /api/v1/projects/apps/show
    env = _make_auth_and_env(tmp_path / "ui_cat", with_catalog=True)
    hdrs = env["headers"]("alice", "alice-secret")
    with TestClient(env["app"]) as tc:
        r_ok = tc.post(
            "/api/v1/projects/apps",
            headers=hdrs,
            json={
                "app_uri": app_uri,
                "name": "Vendor Portal",
                "status": "active",
                "surfaces": ["react_app"],
                "input_schema": schema,
                "ui_doc": ui_doc,
            },
        )
        assert r_ok.status_code == 200, r_ok.text
        body = r_ok.json()["app"]
        assert body["input_schema"] == schema and body["ui_doc"] == ui_doc and body["ui_doc_ast"]["version"] == 1

        r_show = tc.get("/api/v1/projects/apps/show", headers=hdrs, params={"uri": app_uri})
        assert r_show.status_code == 200 and r_show.json()["app"]["ui_doc_ast"]["version"] == 1

        assert (
            tc.post(
                "/api/v1/projects/apps",
                headers=hdrs,
                json={"app_uri": app_uri, "name": "Bad", "input_schema": {"type": "bogus"}},
            ).status_code
            == 400
        )
        assert (
            tc.post(
                "/api/v1/projects/apps",
                headers=hdrs,
                json={"app_uri": app_uri, "name": "Bad", "input_schema": schema, "ui_doc": "<iframe src=x />"},
            ).status_code
            == 400
        )
        assert (
            tc.post(
                "/api/v1/projects/apps",
                headers=hdrs,
                json={
                    "app_uri": app_uri,
                    "name": "Bad",
                    "input_schema": {
                        "type": "object",
                        "properties": {"x": {"type": "string", "description": "${oc.env:SECRET}"}},
                    },
                },
            ).status_code
            == 400
        )

        app2 = "app://acme/ops/dev/vendor/plain"
        r_plain = tc.post("/api/v1/projects/apps", headers=hdrs, json={"app_uri": app2, "name": "Plain"})
        assert r_plain.status_code == 200 and r_plain.json()["app"]["ui_doc_ast"] is None
        r_plain_show = tc.get("/api/v1/projects/apps/show", headers=hdrs, params={"uri": app2})
        assert r_plain_show.status_code == 200 and r_plain_show.json()["app"]["ui_doc_ast"] is None


def test_waits_list_detail_rbac_scope_and_body_gating(tmp_path: Path) -> None:
    """GET /waits and GET /waits/{wait_id} enforce RBAC, session filter, scope, and full body redaction."""
    broker = _RecordingPolicyBroker(
        denied_pairs={
            ("run.read", "exec-secret"),
            ("evidence.bodies", "exec-no-bodies"),
        }
    )
    env = _make_auth_and_env(tmp_path, broker=broker)
    store: SqliteExecutionStore = env["store"]

    _seed_execution(env, exec_id="exec-open", session_id="sess-A", surface="react_app", active_wait_id="w-open")
    _seed_execution(env, exec_id="exec-sess-b", session_id="sess-B", surface="cli", active_wait_id="w-sess-b")
    _seed_execution(env, exec_id="exec-secret", session_id="sess-B", surface="cli", active_wait_id="w-secret")
    _seed_execution(
        env,
        exec_id="exec-no-bodies",
        session_id="sess-A",
        surface="api",
        active_wait_id="w-no-bodies",
    )
    _seed_execution(env, exec_id="exec-nometa", session_id=None, app_uri=None, project_uri=None, surface=None)

    _seed_wait(
        store,
        wait_id="w-open",
        exec_id="exec-open",
        required_roles=["compliance"],
        prompt_text=f"Inspect {env['work_dir']}/sensitive.txt",
        context={"amount": 5000, "host_file": f"{env['work_dir']}/secret-ctx.txt"},
    )
    _seed_wait(store, wait_id="w-sess-b", exec_id="exec-sess-b", wait_key="policy:sess-b")
    _seed_wait(store, wait_id="w-secret", exec_id="exec-secret", wait_key="policy:secret")
    _seed_wait(
        store,
        wait_id="w-no-bodies",
        exec_id="exec-no-bodies",
        kind="form",
        wait_key="worker:form-1",
        prompt_text="Secret prompt text",
        schema={"type": "object", "properties": {"note": {"type": "string"}}},
        ui_doc='## Form\n\n<Field name="note" label="Note" />\n',
    )
    _seed_wait(store, wait_id="w-nometa", exec_id="exec-nometa", wait_key="policy:nometa")

    body_keys = {
        "prompt_text",
        "response_schema",
        "context",
        "ui_doc",
        "ui_doc_ast",
        "response",
        "requested_by_principal_id",
        "requested_by_actor",
        "resolved_by_principal_id",
        "resolved_by_actor",
    }
    hdrs = env["headers"]("bob", "bob-secret")
    with TestClient(env["app"]) as tc:
        r_list = tc.get("/api/v1/waits", headers=hdrs)
        assert r_list.status_code == 200, r_list.text
        by_id = {w["wait_id"]: w for w in r_list.json()["waits"]}
        assert set(by_id) == {"w-open", "w-sess-b", "w-no-bodies", "w-nometa"}
        assert by_id["w-open"]["bodies_redacted"] is False
        assert str(env["work_dir"]) not in by_id["w-open"]["prompt_text"]
        assert str(env["work_dir"]) not in json.dumps(by_id["w-open"]["context"])
        assert by_id["w-open"]["surface"] == "react_app"
        assert by_id["w-open"]["app_uri"] == "app://acme/ops/dev/vendor/portal"
        assert by_id["w-nometa"]["session_id"] is None and by_id["w-nometa"]["app_uri"] is None
        assert by_id["w-no-bodies"]["bodies_redacted"] is True
        assert body_keys.isdisjoint(by_id["w-no-bodies"].keys())
        assert by_id["w-no-bodies"]["response_schema_sha256"]

        # Verify app and surface propagate in ActionRequest.scope.
        open_reqs = [req for req in broker.seen if req.resource == "exec-open" and req.action == "run.read"]
        assert open_reqs
        assert open_reqs[-1].scope.get("app") == "app://acme/ops/dev/vendor/portal"
        assert open_reqs[-1].scope.get("surface") == "react_app"

        # Filters: session_id genuinely excludes authorized w-sess-b, plus kind, required_role, limit.
        sess_a_ids = {
            w["wait_id"] for w in tc.get("/api/v1/waits", headers=hdrs, params={"session_id": "sess-A"}).json()["waits"]
        }
        assert sess_a_ids == {"w-open", "w-no-bodies"}
        sess_b_ids = [
            w["wait_id"] for w in tc.get("/api/v1/waits", headers=hdrs, params={"session_id": "sess-B"}).json()["waits"]
        ]
        assert sess_b_ids == ["w-sess-b"]
        assert (
            len(tc.get("/api/v1/waits", headers=hdrs, params={"session_id": "sess-A", "limit": 1}).json()["waits"]) == 1
        )
        assert [
            w["wait_id"] for w in tc.get("/api/v1/waits", headers=hdrs, params={"kind": "form"}).json()["waits"]
        ] == ["w-no-bodies"]
        assert [
            w["wait_id"]
            for w in tc.get("/api/v1/waits", headers=hdrs, params={"required_role": "compliance"}).json()["waits"]
        ] == ["w-open"]
        assert tc.get("/api/v1/waits", headers=hdrs, params={"status": "bad"}).status_code == 400
        assert tc.get("/api/v1/waits", headers=hdrs, params={"kind": "bad"}).status_code == 400
        assert tc.get("/api/v1/waits", headers=hdrs, params={"required_role": "   "}).status_code == 400

        # Detail endpoint checks.
        r_det = tc.get("/api/v1/waits/w-open", headers=hdrs)
        assert r_det.status_code == 200
        assert r_det.json()["wait"]["ui_doc_ast"]["version"] == 1
        assert r_det.json()["execution"]["execution_id"] == "exec-open"

        r_det_nb = tc.get("/api/v1/waits/w-no-bodies", headers=hdrs)
        assert r_det_nb.status_code == 200
        assert r_det_nb.json()["wait"]["bodies_redacted"] is True
        assert body_keys.isdisjoint(r_det_nb.json()["wait"].keys())

        assert tc.get("/api/v1/waits/w-secret", headers=hdrs).status_code == 403
        assert tc.get("/api/v1/waits/w-missing", headers=hdrs).status_code == 404
        assert tc.get("/api/v1/waits/bad..id", headers=hdrs).status_code == 400


def test_waits_sse_route_ordering_replay_restart_poison_and_resolved(tmp_path: Path) -> None:
    """GET /waits/events precedes /waits/{wait_id}, replays via Last-Event-ID/?after= across restarts, strips bodies."""
    broker = _RecordingPolicyBroker(denied_pairs={("run.read", "exec-hidden")})
    db_path = tmp_path / "shared_executions.db"
    env = _make_auth_and_env(tmp_path / "srv1", broker=broker, exec_db_path=db_path)
    store: SqliteExecutionStore = env["store"]

    _seed_execution(env, exec_id="exec-vis", active_wait_id="w-vis-1")
    _seed_execution(env, exec_id="exec-hidden", active_wait_id="w-hid-1")
    _seed_execution(env, exec_id="exec-exp", active_wait_id="w-exp-1")

    _seed_wait(store, wait_id="w-vis-1", exec_id="exec-vis", prompt_text="TOP SECRET PROMPT 1")
    _seed_wait(store, wait_id="w-hid-1", exec_id="exec-hidden", prompt_text="HIDDEN SECRET PROMPT")
    _seed_wait(
        store,
        wait_id="w-exp-1",
        exec_id="exec-exp",
        prompt_text="EXPIRED SECRET PROMPT",
        deadline_at=_iso_offset(-10),
    )

    # Inject a poisoned payload_json row with forbidden body fields to verify _safe_wait_sse_payload allowlisting!
    with store._connect() as conn:
        conn.execute(
            """
            INSERT INTO provrun_wait_events (wait_id, execution_id, event_type, payload_json, created_at)
            VALUES (?, ?, 'wait_opened', ?, ?)
            """,
            (
                "w-vis-1",
                "exec-vis",
                json.dumps(
                    {
                        "wait_id": "w-vis-1",
                        "execution_id": "exec-vis",
                        "kind": "approval",
                        "status": "active",
                        "prompt_text": "POISONED_PROMPT_LEAK",
                        "ui_doc": "POISONED_UIDOC_LEAK",
                        "context_json": "POISONED_CTX_LEAK",
                        "response_json": "POISONED_RESP_LEAK",
                        "resolved_by_actor": "POISONED_ACTOR_LEAK",
                    }
                ),
                _iso_offset(0),
            ),
        )
        conn.commit()

    env["supervisor"].dispatch = lambda: []  # type: ignore[method-assign]
    hdrs = env["headers"]("bob", "bob-secret")
    with TestClient(env["app"]) as tc:
        # Resolve w-vis-1 so wait_resolved also appears in /waits/events.
        r_res = tc.post("/api/v1/waits/w-vis-1/resolve", headers=hdrs, json={"response": {"approved": True}})
        assert r_res.status_code == 200

        r_sse = tc.get("/api/v1/waits/events", headers=hdrs, params={"once": "true"})
        assert r_sse.status_code == 200
        assert "text/event-stream" in r_sse.headers["content-type"]
        raw = r_sse.text
        for secret in (
            "TOP SECRET PROMPT 1",
            "HIDDEN SECRET PROMPT",
            "EXPIRED SECRET PROMPT",
            "POISONED_PROMPT_LEAK",
            "POISONED_UIDOC_LEAK",
            "POISONED_CTX_LEAK",
            "POISONED_RESP_LEAK",
            "POISONED_ACTOR_LEAK",
            "alice@acme.test",
            "bob@acme.test",
        ):
            assert secret not in raw

        frames = _parse_sse(raw)
        pairs = [(f["event"], f["data"]["wait_id"]) for f in frames]
        assert ("wait_opened", "w-vis-1") in pairs
        assert ("wait_resolved", "w-vis-1") in pairs
        assert ("wait_expired", "w-exp-1") in pairs
        assert all(wid != "w-hid-1" for _, wid in pairs)
        assert all("id" in f and f["id"] == f["data"]["seq"] for f in frames)

        # Replay via Last-Event-ID header AND via ?after= query parameter.
        first_seq = frames[0]["id"]
        r_hdr = tc.get(
            "/api/v1/waits/events", headers={**hdrs, "Last-Event-ID": str(first_seq)}, params={"once": "true"}
        )
        r_qry = tc.get("/api/v1/waits/events", headers=hdrs, params={"once": "true", "after": str(first_seq)})
        assert r_hdr.status_code == 200 and r_qry.status_code == 200
        assert _parse_sse(r_hdr.text) == _parse_sse(r_qry.text)
        assert all(f["id"] > first_seq for f in _parse_sse(r_qry.text))

        # Empty batch past latest seq hits the empty-batch break cleanly.
        r_empty = tc.get("/api/v1/waits/events", headers=hdrs, params={"once": "true", "after": "999999"})
        assert r_empty.status_code == 200 and _parse_sse(r_empty.text) == []

        # Filter by execution_id.
        r_exec = tc.get("/api/v1/waits/events", headers=hdrs, params={"once": "true", "execution_id": "exec-vis"})
        assert r_exec.status_code == 200
        exec_frames = _parse_sse(r_exec.text)
        assert exec_frames and all(f["data"]["execution_id"] == "exec-vis" for f in exec_frames)

    # Replay across a fresh server restart (brand-new create_app() sharing the same executions.db).
    env2 = _make_auth_and_env(tmp_path / "srv2", broker=broker, exec_db_path=db_path)
    hdrs2 = env2["headers"]("bob", "bob-secret")
    with TestClient(env2["app"]) as tc2:
        r_restart = tc2.get(
            "/api/v1/waits/events",
            headers={**hdrs2, "Last-Event-ID": str(first_seq)},
            params={"once": "true"},
        )
        assert r_restart.status_code == 200
        restarted_frames = _parse_sse(r_restart.text)
        assert restarted_frames and restarted_frames == _parse_sse(r_hdr.text)


def test_resolve_wait_policy_forbid_self_approval_cas_cancel_symlink_and_redaction(tmp_path: Path) -> None:
    """POST /waits/{id}/resolve enforces roles, case/id/actor self-approval, cancel bounds, symlinks, and CAS."""
    broker = _RecordingPolicyBroker(denied_pairs={("evidence.bodies", "exec-res-nb")})
    env = _make_auth_and_env(tmp_path, broker=broker)
    store: SqliteExecutionStore = env["store"]

    _seed_execution(env, exec_id="exec-r1", status="running", with_stream=True)
    _seed_wait(
        store,
        wait_id="w-r1",
        exec_id="exec-r1",
        required_roles=["compliance"],
        forbid_self_approval=True,
        requested_by_principal_id="alice_comp",
        requested_by_actor="alice@acme.test",
    )
    _seed_execution(env, exec_id="exec-form", status="running")
    _seed_wait(
        store,
        wait_id="w-form",
        exec_id="exec-form",
        kind="form",
        wait_key="worker:f1",
        schema={"type": "object", "required": ["reason"], "properties": {"reason": {"type": "string", "minLength": 1}}},
        ui_doc=None,
    )
    _seed_execution(env, exec_id="exec-due", status="running")
    _seed_wait(store, wait_id="w-due", exec_id="exec-due", deadline_at=_iso_offset(-5))
    _seed_execution(env, exec_id="exec-cancel", status="running")
    _seed_wait(store, wait_id="w-cancel", exec_id="exec-cancel")
    _seed_execution(env, exec_id="exec-cancel2", status="running")
    _seed_wait(store, wait_id="w-cancel2", exec_id="exec-cancel2")
    _seed_execution(env, exec_id="exec-res-nb", status="running")
    _seed_wait(store, wait_id="w-res-nb", exec_id="exec-res-nb", prompt_text="PRIVATE PROMPT")
    _seed_execution(env, exec_id="exec-race", status="running")
    _seed_wait(store, wait_id="w-race", exec_id="exec-race")

    # Symlink event_log_path pointing outside work_dir MUST NOT be written on resolve!
    outside_target = tmp_path / "outside_target.txt"
    outside_target.write_text("UNTOUCHED\n", encoding="utf-8")
    sym_dir = env["work_dir"] / "exec-sym"
    sym_dir.mkdir(parents=True, exist_ok=True)
    sym_log = sym_dir / "stream.jsonl"
    os.symlink(outside_target, sym_log)
    _seed_execution(env, exec_id="exec-sym", status="running", event_log_path=str(sym_log))
    _seed_wait(store, wait_id="w-sym", exec_id="exec-sym")

    alice_comp_h = env["headers"]("alice_comp", "alice-comp-secret")
    alice_upper_h = env["headers"]("alice_upper", "alice-upper-secret")
    alice_alt_h = env["headers"]("alice_alt", "alt-secret")
    carol_h = env["headers"]("carol", "carol-secret")
    bob_h = env["headers"]("bob", "bob-secret")

    dispatched: list[str] = []
    env["supervisor"].dispatch = lambda: dispatched.append("dispatched") or []  # type: ignore[method-assign]

    with TestClient(env["app"]) as tc:
        # Role check: carol lacks compliance -> 403.
        assert (
            tc.post("/api/v1/waits/w-r1/resolve", headers=carol_h, json={"response": {"approved": True}}).status_code
            == 403
        )

        # Genuine Principal.id self-approval (alice_comp has compliance role, different actor) -> 403!
        r_self_id = tc.post("/api/v1/waits/w-r1/resolve", headers=alice_comp_h, json={"response": {"approved": True}})
        assert r_self_id.status_code == 403 and "self-approval" in r_self_id.text

        # Principal.actor exact match (alice_alt has compliance role, different id, same actor) -> 403 self-approval!
        r_alt = tc.post("/api/v1/waits/w-r1/resolve", headers=alice_alt_h, json={"response": {"approved": True}})
        assert r_alt.status_code == 403 and "self-approval" in r_alt.text

        # Case-insensitive actor match (alice_upper has actor "Alice@Acme.Test" vs "alice@acme.test") -> 403!
        r_upper = tc.post("/api/v1/waits/w-r1/resolve", headers=alice_upper_h, json={"response": {"approved": True}})
        assert r_upper.status_code == 403 and "self-approval" in r_upper.text

        # Schema validation & contradictory decision checks -> 400.
        assert (
            tc.post("/api/v1/waits/w-r1/resolve", headers=bob_h, json={"response": {"approved": "yes"}}).status_code
            == 400
        )
        assert (
            tc.post(
                "/api/v1/waits/w-r1/resolve",
                headers=bob_h,
                json={"decision": "rejected", "response": {"approved": True}},
            ).status_code
            == 400
        )
        assert (
            tc.post("/api/v1/waits/w-r1/resolve", headers=bob_h, json={"decision": "bogus", "response": {}}).status_code
            == 400
        )

        # Valid resolve by bob -> 200, resumes execution, bumps epoch, appends wait_resolved to stream.
        r_ok = tc.post(
            "/api/v1/waits/w-r1/resolve",
            headers=bob_h,
            json={"decision": "approved", "response": {"approved": True, "comment": "LGTM"}},
        )
        assert r_ok.status_code == 200, r_ok.text
        res_body = r_ok.json()
        assert res_body["resolved"] is True and res_body["resumed"] is True
        assert res_body["event_seq"] >= 1 and res_body["wait"]["status"] == "approved"
        assert res_body["execution"]["status"] == "queued" and dispatched
        r1_stream = (env["work_dir"] / "exec-r1" / "stream.jsonl").read_text(encoding="utf-8")
        assert '"type":"wait_resolved"' in r1_stream
        assert '"type": "execution_resumed"' in r1_stream or '"type":"execution_resumed"' in r1_stream
        assert r1_stream.count("execution_resumed") == 1

        # Second resolve on same wait -> 409 Conflict with structured current status & resolver!
        r_dup = tc.post("/api/v1/waits/w-r1/resolve", headers=bob_h, json={"response": {"approved": False}})
        assert r_dup.status_code == 409
        dup_detail = r_dup.json()["detail"]
        assert dup_detail["status"] == "approved" and dup_detail["resolved_by_actor"] == "bob@acme.test"

        # Denied evidence.bodies on POST /resolve: 200 redacts wait bodies AND 409 omits resolved_by_actor!
        r_nb_ok = tc.post("/api/v1/waits/w-res-nb/resolve", headers=bob_h, json={"response": {"approved": True}})
        assert r_nb_ok.status_code == 200
        assert r_nb_ok.json()["wait"]["bodies_redacted"] is True
        assert "prompt_text" not in r_nb_ok.json()["wait"] and "resolved_by_actor" not in r_nb_ok.json()["wait"]
        r_nb_409 = tc.post("/api/v1/waits/w-res-nb/resolve", headers=bob_h, json={"response": {"approved": False}})
        assert r_nb_409.status_code == 409
        assert r_nb_409.json()["detail"]["status"] == "approved"
        assert "resolved_by_actor" not in r_nb_409.json()["detail"]

        # Symlink event_log_path, symlink parent directory, and outside-root path are NOT followed on resolve!
        r_sym = tc.post("/api/v1/waits/w-sym/resolve", headers=bob_h, json={"response": {"approved": True}})
        assert r_sym.status_code == 200 and r_sym.json()["resumed"] is True
        assert outside_target.read_text(encoding="utf-8") == "UNTOUCHED\n"

        outside_dir = tmp_path / "outside_dir"
        outside_dir.mkdir(exist_ok=True)
        sym_parent = env["work_dir"] / "exec-symdir"
        sym_parent.symlink_to(outside_dir)
        store.append_event(sym_parent / "target.jsonl", {"type": "should_not_write"})
        assert not (outside_dir / "target.jsonl").exists()
        store.append_event("", {"type": "empty"})
        store.append_event(env["work_dir"] / ".." / "escape.jsonl", {"type": "dotdot"})
        assert not (env["work_dir"].parent / "escape.jsonl").exists()
        store.append_event(outside_dir, {"type": "is_dir"})

        # Non-symlink event_log_path outside work_dir and symlinked child under work_dir are refused by resume().
        outside_direct = outside_dir / "outside_direct.jsonl"
        _seed_execution(env, exec_id="exec-esc", status="running", event_log_path=str(outside_direct))
        _seed_wait(store, wait_id="w-esc", exec_id="exec-esc")
        r_esc = tc.post("/api/v1/waits/w-esc/resolve", headers=bob_h, json={"response": {"approved": True}})
        assert r_esc.status_code == 200 and r_esc.json()["resumed"] is True
        assert not outside_direct.exists()

        _seed_execution(
            env, exec_id="exec-symdir-res", status="running", event_log_path=str(sym_parent / "via_res.jsonl")
        )
        _seed_wait(store, wait_id="w-symdir-res", exec_id="exec-symdir-res")
        r_symdir = tc.post("/api/v1/waits/w-symdir-res/resolve", headers=bob_h, json={"response": {"approved": True}})
        assert r_symdir.status_code == 200 and r_symdir.json()["resumed"] is True
        assert not (outside_dir / "via_res.jsonl").exists()

        # Inside orchestrator.work_dir: valid stream gets execution_resumed ONCE; symlink inside work_dir is refused!
        orch_work = env["supervisor"].orchestrator.work_dir
        orch_work.mkdir(parents=True, exist_ok=True)
        confined_stream = orch_work / "exec-confined.stream.jsonl"
        _seed_execution(env, exec_id="exec-confined", status="running", event_log_path=str(confined_stream))
        _seed_wait(store, wait_id="w-confined", exec_id="exec-confined")
        r_conf = tc.post("/api/v1/waits/w-confined/resolve", headers=bob_h, json={"response": {"approved": True}})
        assert r_conf.status_code == 200 and r_conf.json()["resumed"] is True
        assert confined_stream.read_text(encoding="utf-8").count("execution_resumed") == 1

        orch_sym_inner = orch_work / "sym_inner"
        orch_sym_inner.symlink_to(orch_work)
        _seed_execution(
            env,
            exec_id="exec-sym-inner",
            status="running",
            event_log_path=str(orch_sym_inner / "via_inner_sym.jsonl"),
        )
        _seed_wait(store, wait_id="w-sym-inner", exec_id="exec-sym-inner")
        r_si = tc.post("/api/v1/waits/w-sym-inner/resolve", headers=bob_h, json={"response": {"approved": True}})
        assert r_si.status_code == 200 and r_si.json()["resumed"] is True
        assert not (orch_work / "via_inner_sym.jsonl").exists()

        # Lone UTF-16 surrogates and non-finite floats (NaN/Infinity) return 400/422 (never 500)!
        _seed_execution(env, exec_id="exec-surr", status="running")
        _seed_wait(store, wait_id="w-surr", exec_id="exec-surr")
        r_nan_extra = tc.post(
            "/api/v1/waits/w-surr/resolve",
            headers={**bob_h, "Content-Type": "application/json"},
            content=b'{"response":{},"extra":NaN}',
        )
        assert r_nan_extra.status_code == 422
        r_inf_extra = tc.post(
            "/api/v1/waits/w-surr/resolve",
            headers={**bob_h, "Content-Type": "application/json"},
            content=b'{"response":{},"extra":Infinity}',
        )
        assert r_inf_extra.status_code == 422
        r_surr_cancel = tc.post(
            "/api/v1/waits/w-surr/resolve",
            headers={**bob_h, "Content-Type": "application/json"},
            content=b'{"decision":"cancelled","response":{"a":"\\ud800"}}',
        )
        assert r_surr_cancel.status_code == 400
        r_surr_key = tc.post(
            "/api/v1/waits/w-surr/resolve",
            headers={**bob_h, "Content-Type": "application/json"},
            content=b'{"decision":"cancelled","response":{"\\ud800":"v"}}',
        )
        assert r_surr_key.status_code == 400
        r_surr_val = tc.post(
            "/api/v1/waits/w-surr/resolve",
            headers={**bob_h, "Content-Type": "application/json"},
            content=b'{"response":{"approved":true,"comment":"\\ud800"}}',
        )
        assert r_surr_val.status_code == 400

        # Concurrent CAS double-resolve race: 4 threads -> exactly 1x 200 and 3x 409!
        def _hit_race(_: int) -> int:
            return tc.post(
                "/api/v1/waits/w-race/resolve",
                headers=bob_h,
                json={"response": {"approved": True}},
            ).status_code

        with ThreadPoolExecutor(max_workers=4) as pool:
            race_codes = list(pool.map(_hit_race, range(4)))
        assert race_codes.count(200) == 1 and race_codes.count(409) == 3

        # Direct won=False branch (concurrent race after active check) returns 409 with refreshed status.
        _seed_execution(env, exec_id="exec-lost-cas", status="running")
        w_lc = _seed_wait(store, wait_id="w-lost-cas", exec_id="exec-lost-cas")
        orig_rw = store.resolve_wait
        store.resolve_wait = lambda *a, **kw: (w_lc, False, None)  # type: ignore[method-assign]
        try:
            r_lc = tc.post("/api/v1/waits/w-lost-cas/resolve", headers=bob_h, json={"response": {"approved": True}})
            assert r_lc.status_code == 409 and r_lc.json()["detail"]["wait_id"] == "w-lost-cas"
        finally:
            store.resolve_wait = orig_rw  # type: ignore[method-assign]

        # Resume error after resolve returns 200 with resolved=True, resumed=False, resume_error populated.
        _seed_execution(env, exec_id="exec-res-err", status="running")
        _seed_wait(store, wait_id="w-res-err", exec_id="exec-res-err")
        orig_resume = env["supervisor"].resume_execution

        async def _fail_resume(_eid: str) -> ExecutionHandle:
            raise ExecutionFencedError("fenced during resume")

        env["supervisor"].resume_execution = _fail_resume  # type: ignore[method-assign]
        try:
            r_re = tc.post("/api/v1/waits/w-res-err/resolve", headers=bob_h, json={"response": {"approved": True}})
            assert r_re.status_code == 200
            assert r_re.json()["resolved"] is True and r_re.json()["resumed"] is False
            assert "fenced during resume" in r_re.json()["resume_error"]
        finally:
            env["supervisor"].resume_execution = orig_resume  # type: ignore[method-assign]

        # Form wait checks.
        assert (
            tc.post(
                "/api/v1/waits/w-form/resolve",
                headers=bob_h,
                json={"decision": "approved", "response": {"reason": "ok"}},
            ).status_code
            == 400
        )
        r_form = tc.post(
            "/api/v1/waits/w-form/resolve",
            headers=bob_h,
            json={"response": {"reason": "verified"}, "resume": False},
        )
        assert (
            r_form.status_code == 200
            and r_form.json()["wait"]["status"] == "answered"
            and r_form.json()["resumed"] is False
        )

        # Overdue wait -> 409 timed_out.
        r_due = tc.post("/api/v1/waits/w-due/resolve", headers=bob_h, json={"response": {"approved": True}})
        assert r_due.status_code == 409 and r_due.json()["detail"]["status"] == "timed_out"

        # Cancelled decision validation: NaN -> 400, >256 KiB -> 400, non-dict -> 400, valid dict & None -> 200!
        r_nan = tc.post(
            "/api/v1/waits/w-cancel/resolve",
            headers={**bob_h, "Content-Type": "application/json"},
            content=b'{"decision":"cancelled","response":{"x":NaN}}',
        )
        assert r_nan.status_code == 400
        r_big = tc.post(
            "/api/v1/waits/w-cancel/resolve",
            headers=bob_h,
            json={"decision": "cancelled", "response": {"note": "a" * (300 * 1024)}},
        )
        assert r_big.status_code == 400
        r_list_resp = tc.post(
            "/api/v1/waits/w-cancel/resolve",
            headers=bob_h,
            json={"decision": "cancelled", "response": ["not-an-object"]},
        )
        assert r_list_resp.status_code == 400
        r_can = tc.post("/api/v1/waits/w-cancel/resolve", headers=bob_h, json={"decision": "cancelled"})
        assert (
            r_can.status_code == 200
            and r_can.json()["wait"]["status"] == "cancelled"
            and r_can.json()["resumed"] is False
        )
        r_can2 = tc.post(
            "/api/v1/waits/w-cancel2/resolve",
            headers=bob_h,
            json={"decision": "cancelled", "response": {"reason": "superseded"}},
        )
        assert r_can2.status_code == 200 and r_can2.json()["wait"]["response"] == {"reason": "superseded"}

        # Blank requested_by_principal_id AND blank requested_by_actor separately fail closed on forbid_self_approval!
        _seed_execution(env, exec_id="exec-blank-p", status="running")
        w_bp = _seed_wait(store, wait_id="w-blank-p", exec_id="exec-blank-p", forbid_self_approval=True)
        object.__setattr__(w_bp, "requested_by_principal_id", "")
        _seed_execution(env, exec_id="exec-blank-a", status="running")
        w_ba = _seed_wait(store, wait_id="w-blank-a", exec_id="exec-blank-a", forbid_self_approval=True)
        object.__setattr__(w_ba, "requested_by_actor", "   ")
        orig_gw = store.get_wait
        store.get_wait = lambda wid: {"w-blank-p": w_bp, "w-blank-a": w_ba}.get(wid) or orig_gw(wid)  # type: ignore[method-assign]
        try:
            r_bp = tc.post("/api/v1/waits/w-blank-p/resolve", headers=bob_h, json={"response": {"approved": True}})
            assert r_bp.status_code == 403 and "requester identity is missing" in r_bp.text
            r_ba = tc.post("/api/v1/waits/w-blank-a/resolve", headers=bob_h, json={"response": {"approved": True}})
            assert r_ba.status_code == 403 and "requester identity is missing" in r_ba.text
        finally:
            store.get_wait = orig_gw  # type: ignore[method-assign]

        # Wait on terminal execution -> 409.
        _seed_execution(env, exec_id="exec-term", status="running")
        _seed_wait(store, wait_id="w-term", exec_id="exec-term")
        cur_t = store.get("exec-term")
        assert cur_t is not None
        store.upsert(ExecutionHandle(**{**cur_t.__dict__, "status": "completed"}))
        assert (
            tc.post("/api/v1/waits/w-term/resolve", headers=bob_h, json={"response": {"approved": True}}).status_code
            == 409
        )


def test_steer_idempotency_isolation_concurrency_rate_limit_and_resume(tmp_path: Path) -> None:
    """POST/GET /steer and POST /resume enforce limits, scoped idempotency, concurrent replay, and active waits."""
    broker = _RecordingPolicyBroker(denied_pairs={("evidence.bodies", "exec-steer-nb")})
    env = _make_auth_and_env(tmp_path, broker=broker)
    store: SqliteExecutionStore = env["store"]
    env["app"].state.steer_rate_limit_max = 3
    env["app"].state.steer_rate_limit_window_s = 0.25

    _seed_execution(env, exec_id="exec-done", status="completed")
    _seed_execution(env, exec_id="exec-paused", status="paused")
    _seed_execution(env, exec_id="exec-act-w", status="running", active_wait_id="w-act")
    _seed_wait(store, wait_id="w-act", exec_id="exec-act-w")

    env["supervisor"].dispatch = lambda: []  # type: ignore[method-assign]
    bob_h = env["headers"]("bob", "bob-secret")
    alice_h = env["headers"]("alice", "alice-secret")

    # Nonexistent readonly store returns None on get_steer_message.
    assert SqliteExecutionStore(tmp_path / "no_db_yet.sqlite", create=False).get_steer_message("k1") is None

    with TestClient(env["app"]) as tc:
        _seed_execution(env, exec_id="exec-st", status="running")
        _seed_execution(env, exec_id="exec-st2", status="running")
        _seed_execution(env, exec_id="exec-st-race", status="running")
        _seed_execution(env, exec_id="exec-steer-nb", status="running")

        assert (
            tc.post("/api/v1/executions/exec-st/steer", headers=bob_h, json={"body_text": "bad\x00msg"}).status_code
            == 400
        )
        assert (
            tc.post(
                "/api/v1/executions/exec-st/steer",
                headers={**bob_h, "Content-Type": "application/json"},
                content=b'{"body_text":"hi\\ud800"}',
            ).status_code
            == 422
        )
        assert tc.post("/api/v1/executions/exec-st/steer", headers=bob_h, json={"body_text": 123}).status_code == 422
        assert (
            tc.post(
                "/api/v1/executions/exec-st/steer",
                headers={**bob_h, "Content-Type": "application/json"},
                content=b'{"body_text":NaN}',
            ).status_code
            == 422
        )
        assert tc.post("/api/v1/executions/exec-st/steer", headers=bob_h, json={"body_text": "   "}).status_code == 400
        assert (
            tc.post(
                "/api/v1/executions/exec-st/steer",
                headers=bob_h,
                json={"body_text": "x" * (MAX_STEER_BODY_BYTES + 1)},
            ).status_code
            == 413
        )
        assert tc.post("/api/v1/executions/exec-done/steer", headers=bob_h, json={"body_text": "hi"}).status_code == 409
        assert (
            tc.post("/api/v1/executions/exec-missing/steer", headers=bob_h, json={"body_text": "hi"}).status_code == 404
        )

        # Scoped Idempotency-Key: same key on exec-st, exec-st2, and by another author all succeed (no cross-exec leak)!
        r1 = tc.post(
            "/api/v1/executions/exec-st/steer",
            headers={**bob_h, "Idempotency-Key": "shared-idem-1"},
            json={"body_text": "Focus on EMEA."},
        )
        assert r1.status_code == 201 and r1.json()["idempotent_replay"] is False
        assert store.get_steer_message(r1.json()["steer"]["steer_id"]) is not None
        assert store.get_steer_message("does-not-exist") is None

        r_other_exec = tc.post(
            "/api/v1/executions/exec-st2/steer",
            headers={**bob_h, "Idempotency-Key": "shared-idem-1"},
            json={"body_text": "Different exec same key."},
        )
        assert r_other_exec.status_code == 201

        r_other_author = tc.post(
            "/api/v1/executions/exec-st/steer",
            headers={**alice_h, "Idempotency-Key": "shared-idem-1"},
            json={"body_text": "Alice same key."},
        )
        assert r_other_author.status_code == 201

        # Exact retry by bob on exec-st -> 200 idempotent replay; different body -> 409 conflict.
        r1_retry = tc.post(
            "/api/v1/executions/exec-st/steer",
            headers={**bob_h, "Idempotency-Key": "shared-idem-1"},
            json={"body_text": "Focus on EMEA."},
        )
        assert r1_retry.status_code == 200 and r1_retry.json()["idempotent_replay"] is True
        assert r1_retry.json()["steer"]["seq"] == r1.json()["steer"]["seq"]

        r1_conflict = tc.post(
            "/api/v1/executions/exec-st/steer",
            headers={**bob_h, "Idempotency-Key": "shared-idem-1"},
            json={"body_text": "Different text"},
        )
        assert r1_conflict.status_code == 409

        # 6 concurrent identical POSTs with same Idempotency-Key -> 1x 201 + 5x 200, 0x 409!
        env["app"].state.steer_rate_limit_max = 10

        def _send_concurrent(_: int) -> int:
            return tc.post(
                "/api/v1/executions/exec-st-race/steer",
                headers={**bob_h, "Idempotency-Key": "conc-key-1"},
                json={"body_text": "Concurrent steer."},
            ).status_code

        with ThreadPoolExecutor(max_workers=6) as pool:
            conc_codes = list(pool.map(_send_concurrent, range(6)))
        assert conc_codes.count(201) == 1 and conc_codes.count(200) == 5 and 409 not in conc_codes
        env["app"].state.steer_rate_limit_max = 3

        # Rate limit (max 3 per 0.25s window): exec-st already has 2 (bob + alice); 1 more succeeds, 4th gets 429,
        # then after window expires next request succeeds (covering sliding-window popleft!).
        assert tc.post("/api/v1/executions/exec-st/steer", headers=bob_h, json={"body_text": "m3"}).status_code == 201
        r_rl = tc.post("/api/v1/executions/exec-st/steer", headers=bob_h, json={"body_text": "m4"})
        assert r_rl.status_code == 429 and "Retry-After" in r_rl.headers
        time.sleep(0.3)
        assert (
            tc.post("/api/v1/executions/exec-st/steer", headers=bob_h, json={"body_text": "m4-after"}).status_code
            == 201
        )

        # GET /steer lists unconsumed messages and redacts bodies when evidence.bodies is denied.
        r_list = tc.get("/api/v1/executions/exec-st/steer", headers=bob_h)
        assert r_list.status_code == 200
        assert [m["body_text"] for m in r_list.json()["messages"]] == [
            "Focus on EMEA.",
            "Alice same key.",
            "m3",
            "m4-after",
        ]

        assert (
            tc.post("/api/v1/executions/exec-steer-nb/steer", headers=bob_h, json={"body_text": "secret"}).status_code
            == 201
        )
        r_nb = tc.get("/api/v1/executions/exec-steer-nb/steer", headers=bob_h)
        assert r_nb.status_code == 200 and r_nb.json()["messages"][0]["bodies_redacted"] is True
        assert "body_text" not in r_nb.json()["messages"][0] and "author_actor" not in r_nb.json()["messages"][0]

        # ExecutionFencedError from enqueue_steer without client key -> 409.
        orig_enq = store.enqueue_steer

        def _fenced_enq(*a: Any, **kw: Any) -> Any:
            raise ExecutionFencedError("fenced steer")

        store.enqueue_steer = _fenced_enq  # type: ignore[method-assign]
        try:
            assert (
                tc.post("/api/v1/executions/exec-st2/steer", headers=bob_h, json={"body_text": "boom"}).status_code
                == 409
            )
        finally:
            store.enqueue_steer = orig_enq  # type: ignore[method-assign]

        # POST /resume checks.
        assert tc.post("/api/v1/executions/exec-act-w/resume", headers=bob_h).status_code == 409
        r_res = tc.post("/api/v1/executions/exec-paused/resume", headers=bob_h)
        assert r_res.status_code == 202 and r_res.json()["status"] == "queued"
        assert tc.post("/api/v1/executions/exec-done/resume", headers=bob_h).status_code == 409
        assert tc.post("/api/v1/executions/exec-missing/resume", headers=bob_h).status_code == 404


def test_execution_and_run_events_sse_park_termination_background_sweep_and_web_guard(tmp_path: Path) -> None:
    """/executions/{id}/events and /runs/{id}/events handle parked runs cleanly; periodic sweep expires waits."""
    broker = _RecordingPolicyBroker(denied_pairs={("evidence.bodies", "exec-wh-nb")})
    env = _make_auth_and_env(tmp_path, broker=broker, sweep_interval=0.05)
    store: SqliteExecutionStore = env["store"]
    ev_store: SqliteStore = env["evidence_store"]

    h_wh = _seed_execution(env, exec_id="exec-wh", status="running", with_stream=True)
    _seed_wait(store, wait_id="w-wh", exec_id="exec-wh", prompt_text="DO NOT LEAK IN EXEC SSE")
    assert h_wh.event_log_path is not None
    Path(h_wh.event_log_path).write_text(
        json.dumps({"n": 1, "type": "status", "status": "running"}) + "\n", encoding="utf-8"
    )

    _seed_execution(env, exec_id="exec-wh-meta", status="waiting_human", active_wait_id="w-meta-only", with_stream=True)
    _seed_execution(env, exec_id="exec-wh-nb", status="waiting_human", active_wait_id="w-nb-only", with_stream=True)
    _seed_execution(env, exec_id="exec-p", status="paused", with_stream=True)

    # Seed a parked execution whose run_id IS already in evidence_store (tests fallthrough to replay + row scope).
    h_sealed = _seed_execution(
        env,
        exec_id="exec-sealed-park",
        status="paused",
        app_uri=None,
        surface=None,
        with_stream=True,
    )
    sealed_rid = h_sealed.run_ids[0]
    ev_folder = env["runs_root"] / sealed_rid / "evidence"
    ev_folder.mkdir(parents=True, exist_ok=True)
    writer = ev_store.open_run(sealed_rid, ev_folder)
    try:
        writer.append(
            EvidenceEvent(
                run_id=sealed_rid,
                seq=1,
                time=_iso_offset(-30),
                type="run_created",
                component="runner",
                actor="alice@acme.test",
                confidence="observed",
                data={
                    "org": "acme",
                    "domain": "ops",
                    "env": "dev",
                    "app_instance": "app://acme/ops/dev/vendor/portal",
                    "surface": "react_app",
                    "spec": {},
                },
            ).line()
        )
        writer.append(
            EvidenceEvent(
                run_id=sealed_rid,
                seq=2,
                time=_iso_offset(-20),
                type="run_paused",
                component="runner",
                actor="alice@acme.test",
                confidence="observed",
                data={"reason": "waiting_human"},
            ).line()
        )
    finally:
        writer.close()

    bob_h = env["headers"]("bob", "bob-secret")
    with TestClient(env["app"]) as tc:
        # 1. /executions/{id}/events waiting_human (DB wait + metadata active_wait_id fallback) and paused.
        r_wh = tc.get("/api/v1/executions/exec-wh/events", headers=bob_h)
        assert r_wh.status_code == 200 and "DO NOT LEAK IN EXEC SSE" not in r_wh.text
        frames = _parse_sse(r_wh.text)
        assert frames[-1]["data"]["type"] == "waiting_human" and frames[-1]["data"]["wait_id"] == "w-wh"

        r_meta = tc.get("/api/v1/executions/exec-wh-meta/events", headers=bob_h)
        assert r_meta.status_code == 200
        assert _parse_sse(r_meta.text)[-1]["data"]["wait_id"] == "w-meta-only"

        r_p = tc.get("/api/v1/executions/exec-p/events", headers=bob_h)
        assert r_p.status_code == 200 and _parse_sse(r_p.text)[-1]["data"]["type"] == "paused"

        # 2. /runs/{run_id}/events for parked run WITHOUT evidence row -> streams waiting_human and closes!
        r_run_live = tc.get("/api/v1/runs/run-exec-wh/events", headers=bob_h, params={"level": "bodies"})
        assert r_run_live.status_code == 200
        assert _parse_sse(r_run_live.text)[-1]["data"]["type"] == "waiting_human"
        assert (
            tc.get("/api/v1/runs/run-exec-wh-nb/events", headers=bob_h, params={"level": "bodies"}).status_code == 403
        )

        # 3. /runs/{run_id}/events for parked run WITH evidence row -> falls through to replay without hanging,
        # AND enforces _check_handle_access + row app_uri/surface scope (no RBAC bypass on parked+ev_row)!
        ev_row = ev_store.run(sealed_rid)
        assert ev_row is not None and ev_row.get("app_uri") == "app://acme/ops/dev/vendor/portal"
        assert tc.get("/api/v1/executions/exec-sealed-park", headers=bob_h).status_code == 200
        r_run_sealed = tc.get(f"/api/v1/runs/{sealed_rid}/events", headers=bob_h)
        assert r_run_sealed.status_code == 200
        assert any(
            f["data"].get("event") == "run_paused" or f["data"].get("type") == "done"
            for f in _parse_sse(r_run_sealed.text)
        )
        portal_reqs = [
            req
            for req in broker.seen
            if req.action == "evidence.read" and req.resource == "app://acme/ops/dev/vendor/portal"
        ]
        assert portal_reqs
        assert portal_reqs[-1].scope.get("app") == "app://acme/ops/dev/vendor/portal"
        assert portal_reqs[-1].scope.get("surface") == "react_app"

        # Denying evidence.read/bodies on active_exec.execution_id blocks /runs/{id}/events even with ev row!
        broker.denied_pairs.add(("evidence.read", "exec-sealed-park"))
        try:
            assert tc.get(f"/api/v1/runs/{sealed_rid}/events", headers=bob_h).status_code == 403
        finally:
            broker.denied_pairs.discard(("evidence.read", "exec-sealed-park"))
        broker.denied_pairs.add(("evidence.bodies", "exec-sealed-park"))
        try:
            assert (
                tc.get(f"/api/v1/runs/{sealed_rid}/events", headers=bob_h, params={"level": "bodies"}).status_code
                == 403
            )
        finally:
            broker.denied_pairs.discard(("evidence.bodies", "exec-sealed-park"))

        # 4. Seed overdue wait AFTER startup so periodic _expiry_loop() (NOT startup reconcile) genuinely expires it!
        _seed_execution(env, exec_id="exec-bg-exp", status="running")
        _seed_wait(store, wait_id="w-bg-exp", exec_id="exec-bg-exp", deadline_at=_iso_offset(-2))
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline:
            w = store.get_wait("w-bg-exp")
            if w is not None and w.status == "timed_out":
                break
            time.sleep(0.03)
        w_after = store.get_wait("w-bg-exp")
        assert w_after is not None and w_after.status == "timed_out"

    assert "waits" in DECLARED_SPA_PREFIXES
    verify_web_route_coverage()
    assert resolve_web_route_requirements("/waits") == [("run.read", "*")]
    assert resolve_web_route_requirements("/waits/w-123") == [("run.read", "w-123")]
    assert waits_api_router is not None


def test_waits_api_handle_access_docker_resume_and_edge_branches(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify _check_handle_access on app_uri, Docker resume work_dir/journal wiring, and secondary error branches."""
    env = _make_auth_and_env(tmp_path / "main")
    store: SqliteExecutionStore = env["store"]
    bob_h = env["headers"]("bob", "bob-secret")

    with TestClient(env["app"]) as tc:
        _seed_execution(env, exec_id="exec-edge", status="running")
        assert (
            tc.post(
                "/api/v1/executions/exec-edge/steer",
                headers={**bob_h, "Idempotency-Key": "bad..key"},
                json={"body_text": "hi"},
            ).status_code
            == 400
        )

        # Malformed response_schema_json on custom WaitRecord -> 500 on resolve.
        _seed_execution(env, exec_id="exec-bad-sch", status="running")
        w_bad_sch = _seed_wait(store, wait_id="w-bad-sch", exec_id="exec-bad-sch")
        object.__setattr__(w_bad_sch, "response_schema_json", "[]")
        orig_gw = store.get_wait
        store.get_wait = lambda wid: w_bad_sch if wid == "w-bad-sch" else orig_gw(wid)  # type: ignore[method-assign]
        try:
            assert tc.post("/api/v1/waits/w-bad-sch/resolve", headers=bob_h, json={"response": {}}).status_code == 500
        finally:
            store.get_wait = orig_gw  # type: ignore[method-assign]

        # Approval wait whose schema lacks bool approved -> 400 on resolve.
        _seed_execution(env, exec_id="exec-nb-app", status="running")
        _seed_wait(
            store,
            wait_id="w-nb-app",
            exec_id="exec-nb-app",
            kind="approval",
            schema={"type": "object", "properties": {"note": {"type": "string"}}},
            ui_doc=None,
        )
        assert (
            tc.post("/api/v1/waits/w-nb-app/resolve", headers=bob_h, json={"response": {"note": "x"}}).status_code
            == 400
        )

        # Missing wait / execution -> 404.
        assert tc.post("/api/v1/waits/w-nope/resolve", headers=bob_h, json={"response": {}}).status_code == 404
        assert tc.get("/api/v1/executions/exec-nope/steer", headers=bob_h).status_code == 404

    # Deny the owning app_uri (NOT execution_id) so @require passes and _check_handle_access() executes and denies!
    denied_app = "app://acme/ops/dev/vendor/restricted"
    broker_app_deny = _RecordingPolicyBroker(denied_resources={denied_app})
    env_deny = _make_auth_and_env(tmp_path / "deny", broker=broker_app_deny)
    _seed_execution(env_deny, exec_id="exec-app-deny", status="running", app_uri=denied_app, surface="api")
    _seed_wait(env_deny["store"], wait_id="w-app-deny", exec_id="exec-app-deny")
    h_deny = env_deny["headers"]("bob", "bob-secret")
    with TestClient(env_deny["app"]) as tc_d:
        assert (
            tc_d.post(
                "/api/v1/waits/w-app-deny/resolve", headers=h_deny, json={"response": {"approved": True}}
            ).status_code
            == 403
        )
        assert tc_d.get("/api/v1/executions/exec-app-deny/steer", headers=h_deny).status_code == 403
        assert (
            tc_d.post("/api/v1/executions/exec-app-deny/steer", headers=h_deny, json={"body_text": "hi"}).status_code
            == 403
        )
        assert tc_d.post("/api/v1/executions/exec-app-deny/resume", headers=h_deny).status_code == 403
        assert tc_d.get("/api/v1/runs/run-exec-app-deny/events", headers=h_deny).status_code == 403
    for act in ("run.approve", "run.read", "run.steer", "run.resume", "evidence.read"):
        matched = [r for r in broker_app_deny.seen if r.action == act and r.resource == denied_app]
        assert matched and matched[-1].scope.get("app") == denied_app and matched[-1].scope.get("surface") == "api"

    # JobSupervisor.resume_execution missing exec -> ProvrunError; Docker fallback forwards work_dir & journal!
    with pytest.raises(ProvrunError, match="not found"):
        asyncio.run(env["supervisor"].resume_execution("exec-missing-direct"))

    docker_stream = env["supervisor"].orchestrator.work_dir / "exec-docker-p.stream.jsonl"
    _seed_execution(
        env,
        exec_id="exec-docker-p",
        status="paused",
        orchestrator_name=LocalDockerOrchestrator.name,
        event_log_path=str(docker_stream),
    )
    captured_docker: dict[str, Any] = {}
    orig_ldo_resume = LocalDockerOrchestrator.resume

    async def _spy_ldo_resume(self_ldo: LocalDockerOrchestrator, handle_or_id: Any) -> ExecutionHandle:
        captured_docker["work_dir"] = self_ldo.work_dir
        captured_docker["journal"] = self_ldo.journal
        captured_docker["worker_node_id"] = self_ldo.worker_node_id
        return await orig_ldo_resume(self_ldo, handle_or_id)

    monkeypatch.setattr(LocalDockerOrchestrator, "resume", _spy_ldo_resume)
    env["supervisor"].dispatch = lambda: []  # type: ignore[method-assign]
    resumed_docker = asyncio.run(env["supervisor"].resume_execution("exec-docker-p"))
    assert resumed_docker.status == "queued"
    assert captured_docker["work_dir"] == env["supervisor"].orchestrator.work_dir
    assert captured_docker["journal"] is env["supervisor"].orchestrator.journal
    assert captured_docker["worker_node_id"] == env["supervisor"].orchestrator.worker_node_id
    assert "execution_resumed" in docker_stream.read_text(encoding="utf-8")

    # Docker fallback resume_execution must also refuse unconfined outside event_log_path!
    outside_docker = tmp_path / "outside_docker.jsonl"
    _seed_execution(
        env,
        exec_id="exec-dock-esc",
        status="paused",
        orchestrator_name=LocalDockerOrchestrator.name,
        event_log_path=str(outside_docker),
    )
    resumed_dock_esc = asyncio.run(env["supervisor"].resume_execution("exec-dock-esc"))
    assert resumed_dock_esc.status == "queued"
    assert not outside_docker.exists()
