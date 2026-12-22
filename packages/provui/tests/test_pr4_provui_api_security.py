"""Regression tests for PR 4: provui API security, images_api, jobs, noun_api, eval_api, web_guard, catalog_api."""

from __future__ import annotations

import asyncio
import json
import subprocess
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
import yaml
from fastapi import HTTPException
from fastapi.testclient import TestClient
from provcat import (
    Catalog,
    ConfigError,
    ImageAttestation,
    ImageManifest,
    ImageSource,
    YamlConfig,
    write_image,
)
from provevi import SqliteStore
from provrun import AgentSpec
from provrun.code_pkg import write_code_pkg
from provrun.evidence import EvidenceRecorder
from provrun.orchestrator import ExecutionHandle, SqliteExecutionStore
from provui import create_app
from provui.auth import PasswordFileAuthProvider, UserRecord, hash_password, save_users_file
from provui.broker import ActionRequest, PermissionBroker
from provui.catalog_api import _canonical_uri_str
from provui.identity import Principal
from provui.images_api import (
    _image_body_resource,
    _image_query_resource,
    _images_list_resource,
    _open_image_catalog,
    _prepare_web_image_secrets,
    _strip_image_resource_slashes,
    _web_image_secrets_manager,
)
from provui.jobs import JobSupervisor
from provui.jobs_api import _sanitize_body_value, _tail_execution_sse
from provui.noun_api import _compatibility_basis, _resolve_principal_tenant, _validate_surface
from provui.web_guard import request_canonical_segments

DIG_A = "sha256:" + "a" * 64
DIG_B = "sha256:" + "b" * 64
IMG_ID_A = "sha256:" + "1" * 64


class _AllowAllBroker(PermissionBroker):
    """Test broker granting all actions unless a resource starts with a denied prefix."""

    name = "allow-all-test"

    def __init__(self, deny_prefixes: tuple[str, ...] = ()) -> None:
        self.deny_prefixes = deny_prefixes

    def decide_action(self, request: ActionRequest) -> Any:
        """Grant unless resource matches a denied prefix."""
        from provrun.access import Grant

        if any(request.resource.startswith(p) for p in self.deny_prefixes):
            return Grant("g-d", request.resource, request.action, "deny", "denied", None, "test")
        return Grant("g-a", request.resource, request.action, "grant", "ok", None, "test")

    def effective_permissions(self, resource: str, roles: Any, *, read_only: bool = False) -> list[Any]:
        """Return empty permissions matrix for tests."""
        return []


def _make_provui_client(
    tmp_path: Path,
    *,
    extra_config: dict[str, Any] | None = None,
    broker: PermissionBroker | None = None,
    evidence_db: Path | None = None,
) -> tuple[TestClient, Any, Path, Catalog]:
    """Create a configured provui TestClient logged in as systems/researcher user alice."""
    root = tmp_path / "store_root"
    root.mkdir(parents=True, exist_ok=True)
    cfg_path = tmp_path / "provcat.yaml"
    cfg: dict[str, Any] = {
        "stores": {
            "local": {"driver": "file", "root": str(root)},
            "runs": {"driver": "file", "root": str(root)},
        },
        "schemes": {
            "image": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "local:///images/{org}/{domain}/{env}/{path}",
            },
            "code": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "local:///code/{org}/{domain}/{env}/{path}",
            },
            "code+pkg": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "local:///code_pkg/{org}/{domain}/{env}/{path}",
            },
            "data": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "local:///data/{org}/{domain}/{env}/{path}",
            },
            "model": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "local:///models/{org}/{domain}/{env}/{path}",
            },
            "agent": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "local:///agents/{org}/{domain}/{env}/{path}",
            },
            "profile": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "local:///profiles/{org}/{domain}/{env}/{path}",
            },
            "run": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "runs:///runs/{org}/{domain}/{env}/{path}",
            },
        },
    }
    if extra_config:
        cfg.update(extra_config)
    cfg_path.write_text(yaml.safe_dump(cfg, sort_keys=False), encoding="utf-8")

    users_file = tmp_path / "users.yaml"
    save_users_file(
        users_file,
        {
            "alice": UserRecord(
                principal=Principal(
                    id="alice",
                    actor="alice@acme.test",
                    display_name="Alice",
                    org="acme",
                    roles=("systems", "researcher"),
                ),
                password_hash=hash_password("secret-pass-123"),
            )
        },
    )
    provider = PasswordFileAuthProvider(
        users_file=users_file,
        session_secret="test-secret-0123456789abcdef0123456789",
    )
    ev_store = SqliteStore(evidence_db) if evidence_db is not None else None
    sup = JobSupervisor(
        work_dir=tmp_path / "jobs",
        catalog_config=str(cfg_path),
        catalog_cache=tmp_path / "cache",
        evidence_db=evidence_db,
        runs_root=tmp_path / "runs_root",
    )
    app = create_app(
        auth_provider=provider,
        broker=broker or _AllowAllBroker(),
        catalog_source=YamlConfig(cfg_path, writable=True),
        catalog_cache=tmp_path / "cache",
        evidence_store=ev_store,
        job_supervisor=sup,
    )
    client = TestClient(app)
    resp = client.post("/auth/login", json={"username": "alice", "password": "secret-pass-123"})
    assert resp.status_code == 200
    cat = Catalog(YamlConfig(cfg_path).load())
    return client, app, cfg_path, cat


def test_images_api_prefix_secrets_mirrors_open_catalog_and_refresh_guards(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Cover images_api root preservation, username_ref, mirrors, open_catalog, policy, and refresh guards."""
    # 1. Scheme root preservation
    assert _strip_image_resource_slashes("image://") == "image://"
    assert _strip_image_resource_slashes("image:///") == "image://"
    assert _strip_image_resource_slashes("image://?at=stage:active") == "image://"
    assert _strip_image_resource_slashes("image://acme/fin/dev/worker/") == "image://acme/fin/dev/worker"
    fake_req_list = SimpleNamespace(query_params={"prefix": "image:///"})
    assert _images_list_resource(fake_req_list) == "image://"  # type: ignore[arg-type]
    fake_req_q = SimpleNamespace(query_params={"uri": "image:///"})
    assert _image_query_resource(fake_req_q) == "image://"  # type: ignore[arg-type]

    async def _body_bytes() -> bytes:
        return json.dumps({"uri": "image:///"}).encode("utf-8")

    fake_req_body = SimpleNamespace(body=_body_bytes)
    assert asyncio.run(_image_body_resource(fake_req_body)) == "image://"  # type: ignore[arg-type]

    # 2. username_ref allowlist + mapped mirrors in _prepare_web_image_secrets
    client, app, cfg_path, cat = _make_provui_client(
        tmp_path,
        extra_config={
            "registries": {
                "ghcr.io": {
                    "credential_ref": "env:MY_GHCR_PASS",
                    "username_ref": "env:MY_GHCR_USER",
                    "mirrors": ["mirror.internal/cache"],
                },
                "mirror.internal": {
                    "credential_ref": "env:MIRROR_PASS",
                    "username_ref": "env:PROVUI_FORBIDDEN_USER",
                },
            }
        },
    )
    img_uri = "image://acme/fin/dev/worker"
    write_image(
        cat,
        img_uri,
        ImageManifest(
            uri=img_uri,
            name="worker",
            kind="worker",
            origin="own",
            source=ImageSource(kind="registry", ref="ghcr.io/acme/worker:1.0"),
            digest=DIG_A,
            user="1000:1000",
            attestation=ImageAttestation(kind="mounted_source"),
        ),
        message="seed worker",
    )
    req_stub = SimpleNamespace(app=app)
    sm = _prepare_web_image_secrets(req_stub, cat, (img_uri, "ghcr.io/acme/other:1.0"), org="acme", mode="lenient")  # type: ignore[arg-type]
    assert sm._is_permitted("env:MY_GHCR_PASS")  # type: ignore[attr-defined]
    assert sm._is_permitted("env:MY_GHCR_USER")  # type: ignore[attr-defined]
    assert sm._is_permitted("env:MIRROR_PASS")  # type: ignore[attr-defined]
    assert not sm._is_permitted("env:PROVUI_FORBIDDEN_USER")  # type: ignore[attr-defined]

    # Unknown host with no registry config skips gracefully
    sm_empty = _web_image_secrets_manager(req_stub, cat, org="acme", registry_hosts=("unconfigured.example",))  # type: ignore[arg-type]
    assert not sm_empty._is_permitted("env:MY_GHCR_PASS")  # type: ignore[attr-defined]

    # 3. _open_image_catalog selects tenant, denies unknown org for non-systems, and fails closed on raw() error
    mt_client, mt_app, _, _ = _make_provui_client(tmp_path / "mt", extra_config={"tenants": {"acme": {}}})
    principal = Principal(id="alice", actor="alice@acme.test", display_name="Alice", org="acme", roles=("researcher",))
    mt_cat, _ = _open_image_catalog(SimpleNamespace(app=mt_app), principal, "acme")  # type: ignore[arg-type]
    assert mt_cat.tenant == "acme"
    with pytest.raises(HTTPException) as exc_unk:
        _open_image_catalog(SimpleNamespace(app=mt_app), principal, "unknown-org")  # type: ignore[arg-type]
    assert exc_unk.value.status_code == 403 and "acme" not in str(exc_unk.value.detail)
    with pytest.raises(HTTPException) as exc_none:
        _open_image_catalog(SimpleNamespace(app=mt_app), principal, None)  # type: ignore[arg-type]
    assert exc_none.value.status_code == 403
    sys_principal = Principal(id="sys", actor="sys@acme.test", display_name="Sys", org="root", roles=("systems",))
    sys_cat, _ = _open_image_catalog(SimpleNamespace(app=mt_app), sys_principal, None)  # type: ignore[arg-type]
    assert sys_cat.tenant is None
    bad_source = SimpleNamespace(raw=lambda: (_ for _ in ()).throw(ConfigError("corrupt provcat.yaml")))
    bad_req = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(catalog_source=bad_source)))
    with pytest.raises(ConfigError, match="corrupt provcat.yaml"):
        _open_image_catalog(bad_req, principal, "acme")  # type: ignore[arg-type]

    # 4. register & refresh pass policy=policy_obj to write_image; refresh enforces non-root user & tagged ref
    seen_policies: list[Any] = []
    orig_write_image = write_image

    def _spy_write_image(*args: Any, **kwargs: Any) -> Any:
        seen_policies.append(kwargs.get("policy"))
        return orig_write_image(*args, **kwargs)

    monkeypatch.setattr("provui.images_api.write_image", _spy_write_image)
    monkeypatch.setattr("provui.images_api._resolve_registry_digest", lambda *_a, **_kw: DIG_B)

    r_reg = client.post(
        "/api/v1/images/register",
        json={
            "uri": "image://acme/fin/dev/appworker",
            "from_registry": f"ghcr.io/acme/appworker:1.0@{DIG_A}",
            "user": "1000:1000",
        },
    )
    assert r_reg.status_code == 200, r_reg.text
    assert len(seen_policies) == 1

    r_ref = client.post("/api/v1/images/refresh", json={"uri": "image://acme/fin/dev/appworker"})
    assert r_ref.status_code == 200, r_ref.text
    assert r_ref.json()["changed"] is True
    assert len(seen_policies) == 2

    # Refresh rejects digest-only / untagged registry ref
    dig_uri = "image://acme/fin/dev/untagged"
    write_image(
        cat,
        dig_uri,
        ImageManifest(
            uri=dig_uri,
            name="untagged",
            kind="worker",
            origin="own",
            source=ImageSource(kind="registry", ref=f"ghcr.io/acme/untagged@{DIG_A}"),
            digest=DIG_A,
            user="1000:1000",
            attestation=ImageAttestation(kind="mounted_source"),
        ),
        message="seed untagged",
    )
    r_untagged = client.post("/api/v1/images/refresh", json={"uri": dig_uri})
    assert r_untagged.status_code == 400
    assert "digest-only untagged" in r_untagged.text

    # Refresh rejects root user
    root_uri = "image://acme/fin/dev/rootimg"
    write_image(
        cat,
        root_uri,
        ImageManifest(
            uri=root_uri,
            name="rootimg",
            kind="worker",
            origin="own",
            source=ImageSource(kind="registry", ref="ghcr.io/acme/rootimg:1.0"),
            digest=DIG_A,
            user="0:0",
            attestation=ImageAttestation(kind="mounted_source"),
        ),
        message="seed root",
    )
    r_root = client.post("/api/v1/images/refresh", json={"uri": root_uri})
    assert r_root.status_code == 400


def test_noun_api_surface_compatibility_tenant_and_web_guard_root_path() -> None:
    """Cover _validate_surface control chars, _compatibility_basis project alias, tenant check, and root_path."""
    # 1. Control chars rejected BEFORE strip (trailing \n or \t must fail)
    with pytest.raises(HTTPException) as exc_nl:
        _validate_surface("cli\n")
    assert exc_nl.value.status_code == 400
    with pytest.raises(HTTPException) as exc_tab:
        _validate_surface("\tweb")
    assert exc_tab.value.status_code == 400
    with pytest.raises(HTTPException) as exc_long:
        _validate_surface("a" * 129)
    assert exc_long.value.status_code == 400
    assert _validate_surface("  web  ") == "web"

    # 2. _compatibility_basis prefers same_project when app aliases project
    proj_uri = "project://acme/fin/dev/demo"
    assert (
        _compatibility_basis(
            [
                {"project": proj_uri, "app": proj_uri, "type": None},
                {"project": proj_uri, "app": proj_uri, "type": None},
            ]
        )
        == "same_project"
    )
    assert (
        _compatibility_basis(
            [
                {"project": proj_uri, "app": proj_uri, "type": "rag"},
                {"project": proj_uri, "app": proj_uri, "type": "rag"},
            ]
        )
        == "same_project_and_type"
    )
    assert (
        _compatibility_basis(
            [
                {"project": proj_uri, "app": "app://acme/fin/dev/demo/web", "type": None},
                {"project": proj_uri, "app": "app://acme/fin/dev/demo/web", "type": None},
            ]
        )
        == "same_app"
    )

    # 3. _resolve_principal_tenant fails closed on unknown org (403 without tenant list) and on source.raw() error
    mt_source = SimpleNamespace(raw=lambda: {"tenants": {"acme": {}}})
    p_known = Principal(id="al", actor="al@acme.test", display_name="Al", org="acme", roles=("researcher",))
    p_unknown_res = Principal(id="bob", actor="bob@evil.test", display_name="Bob", org="other", roles=("researcher",))
    p_unknown_sys = Principal(id="sys", actor="sys@root.test", display_name="Sys", org="root", roles=("systems",))
    assert _resolve_principal_tenant(mt_source, p_known) == "acme"
    with pytest.raises(HTTPException) as exc_t:
        _resolve_principal_tenant(mt_source, p_unknown_res)
    assert exc_t.value.status_code == 403 and "acme" not in str(exc_t.value.detail)
    assert _resolve_principal_tenant(mt_source, p_unknown_sys) is None
    bad_mt = SimpleNamespace(raw=lambda: (_ for _ in ()).throw(ConfigError("raw boom")))
    with pytest.raises(ConfigError, match="raw boom"):
        _resolve_principal_tenant(bad_mt, p_known)

    # 4. web_guard root_path respects segment boundary
    req_sibling = SimpleNamespace(scope={"raw_path": b"/apps/foo", "root_path": "/app"})
    assert request_canonical_segments(req_sibling) == ["apps", "foo"]  # type: ignore[arg-type]
    req_child = SimpleNamespace(scope={"raw_path": b"/app/runs/1", "root_path": "/app"})
    assert request_canonical_segments(req_child) == ["runs", "1"]  # type: ignore[arg-type]
    req_exact = SimpleNamespace(scope={"raw_path": b"/app", "root_path": "/app"})
    assert request_canonical_segments(req_exact) == []  # type: ignore[arg-type]


def test_eval_api_transitive_code_pkg_outside_list_setups_and_surface_bounds(tmp_path: Path) -> None:
    """Lint checks code_pkg_transitive even when setups is not a list; sweeps/judges reject invalid surface."""
    ev_db = tmp_path / "evidence.db"
    SqliteStore(ev_db)
    broker = _AllowAllBroker(deny_prefixes=("image://acme/fin/dev/secret-img",))
    client, _app, _cfg, cat = _make_provui_client(tmp_path, broker=broker, evidence_db=ev_db)

    # Seed a code+pkg manifest pointing at a denied image:// URI
    write_code_pkg(
        cat,
        "code+pkg://acme/fin/dev/demo",
        {
            "api_version": "provrun.code/v1",
            "name": "demo",
            "kind": "workflow",
            "source": {"repo": "code://acme/fin/dev/repo", "commit": "a" * 40},
            "runtime": {
                "container": {
                    "image": "image://acme/fin/dev/secret-img",
                    "entrypoint": ["python", "main.py"],
                }
            },
        },
        message="seed pkg",
    )

    # Top-level models without setups list must still enforce transitive image:// broker denial
    yaml_text = yaml.safe_dump(
        {
            "run": {"org": "acme", "domain": "fin", "env": "dev"},
            "models": ["code+pkg://acme/fin/dev/demo"],
            "questions": [{"id": "q1", "prompt": "hi"}],
        }
    )
    r_lint = client.post("/api/v1/evals/lint", json={"sweep_yaml": yaml_text, "check_catalog": True})
    assert r_lint.status_code == 403

    # When broker permits image://, transitive confinement check runs cleanly
    allow_client, _, _, allow_cat = _make_provui_client(tmp_path / "allow_lint", evidence_db=ev_db)
    write_code_pkg(
        allow_cat,
        "code+pkg://acme/fin/dev/demo",
        {
            "api_version": "provrun.code/v1",
            "name": "demo",
            "kind": "workflow",
            "source": {"repo": "code://acme/fin/dev/repo", "commit": "a" * 40},
            "runtime": {
                "container": {
                    "image": "image://acme/fin/dev/secret-img",
                    "entrypoint": ["python", "main.py"],
                }
            },
        },
        message="seed pkg",
    )
    r_lint_ok = allow_client.post("/api/v1/evals/lint", json={"sweep_yaml": yaml_text, "check_catalog": True})
    assert r_lint_ok.status_code == 200

    # POST /api/v1/evals/sweeps and /judges reject control-char and >128-char surface (wrptvumt #2)
    valid_sweep = yaml.safe_dump(
        {
            "run": {"org": "acme", "domain": "fin", "env": "dev"},
            "setups": [{"name": "s1", "backend": "mock", "model": "mock"}],
            "questions": [{"id": "q1", "prompt": "hi"}],
        }
    )
    for bad_surface in ("web\n", "a\x00b", "x" * 129):
        r_sw = client.post("/api/v1/evals/sweeps", json={"sweep_yaml": valid_sweep, "surface": bad_surface})
        assert r_sw.status_code == 400, f"expected 400 for sweep surface {bad_surface!r}, got {r_sw.status_code}"
        r_jg = client.post(
            "/api/v1/evals/judges",
            json={"run_ids": ["r1"], "metric_name": "acc", "surface": bad_surface},
        )
        assert r_jg.status_code == 400, f"expected 400 for judge surface {bad_surface!r}, got {r_jg.status_code}"


def test_jobs_api_sanitization_sse_judge_pass_and_supervisor_hardening(tmp_path: Path) -> None:
    """Cover _URL_USERINFO_RE, judge_pass SSE synth done, list-form setups, _terminate_proc, and _cancel_local_proc."""
    # 1. _URL_USERINFO_RE excludes ? and # while still scrubbing real userinfo
    assert _sanitize_body_value("https://user:pass@example.com/p") == "https://***@example.com/p"
    assert (
        _sanitize_body_value("https://example.com/p?email=alice@acme.test#ref@1")
        == "https://example.com/p?email=alice@acme.test#ref@1"
    )

    # 2. _tail_execution_sse omits run_id on terminal judge_pass
    ev_db = tmp_path / "ev.db"
    SqliteStore(ev_db)
    exec_store = SqliteExecutionStore(tmp_path / "exec.db")
    sup = JobSupervisor(work_dir=tmp_path / "work", evidence_db=ev_db, execution_store=exec_store)
    h_judge = ExecutionHandle(
        execution_id="exec-20261222T000000Z-abcdef01",
        kind="judge_pass",
        orchestrator_name="local-process",
        topology="subprocess",
        status="completed",
        run_ids=("r_target_1",),
        requested_by="alice",
        metadata={"source": "provui"},
    )
    exec_store.upsert(h_judge)

    async def _collect_sse() -> list[str]:
        async def _not_disc() -> bool:
            return False

        req = SimpleNamespace(
            is_disconnected=_not_disc, app=SimpleNamespace(state=SimpleNamespace(evidence_store=None))
        )
        return [
            chunk
            async for chunk in _tail_execution_sse(req, sup, h_judge.execution_id, after=0)  # type: ignore[arg-type]
        ]

    frames = asyncio.run(_collect_sse())
    assert len(frames) == 1
    assert '"type": "done"' in frames[0]
    assert "run_id" not in frames[0]

    # 3. enqueue_sweep handles list-form setups and non-collection setups
    h_list = sup.enqueue_sweep(
        actor="alice",
        sweep_dict={"setups": [{"name": "alpha"}, {"backend": "mock"}], "questions": [{"id": "q1"}]},
        dispatch_now=False,
    )
    assert h_list.metadata["params"]["setups"] == ["alpha", "setup-1"]
    h_other = sup.enqueue_sweep(
        actor="alice",
        sweep_dict={"setups": "unexpected", "questions": []},
        dispatch_now=False,
    )
    assert h_other.metadata["params"]["setups"] == []

    # 4. _terminate_proc handles OSError/TypeError/TimeoutExpired from custom proc.wait
    for exc_obj in (
        subprocess.TimeoutExpired(["x"], 1.0),
        OSError("gone"),
        TypeError("no timeout kw"),
    ):
        terminated = False

        class _FakeProc:
            pid = None

            def terminate(self) -> None:
                nonlocal terminated
                terminated = True

            def wait(self, timeout: float = 1.0) -> int:
                raise exc_obj

        sup._terminate_proc(_FakeProc())
        assert terminated is True

    # 5. _cancel_local_proc transitions first and reads updated run_ids under _terminal_lock
    h_run = sup.enqueue_sweep(
        actor="alice",
        sweep_dict={"setups": {"s1": {}}, "questions": []},
        dispatch_now=False,
    )
    exec_store.transition_status(h_run.execution_id, "running", run_ids=("r_live_99",))
    Path(h_run.event_log_path).write_text("", encoding="utf-8")  # type: ignore[arg-type]

    class _DoneProc:
        pid = None

        def terminate(self) -> None:
            return None

        def wait(self, timeout: float = 1.0) -> int:
            return 0

    stale_cur = h_run  # stale handle had empty run_ids
    cancelled = sup._cancel_local_proc(h_run.execution_id, stale_cur, _DoneProc())  # type: ignore[arg-type]
    assert cancelled.status == "cancelled"
    assert cancelled.run_ids == ("r_live_99",)
    stream_lines = [
        json.loads(ln)
        for ln in Path(cancelled.event_log_path).read_text(encoding="utf-8").splitlines()  # type: ignore[arg-type]
        if ln.strip()
    ]
    assert any(ev.get("type") == "done" and ev.get("run_id") == "r_live_99" for ev in stream_lines)

    # 6. _watch_process transitions status and writes done serialized under _terminal_lock
    h_watch = sup.enqueue_sweep(
        actor="alice",
        sweep_dict={"setups": {"s1": {}}, "questions": []},
        dispatch_now=False,
    )
    exec_store.transition_status(h_watch.execution_id, "running", run_ids=("r_watch_1",))
    watch_stream = Path(h_watch.event_log_path)  # type: ignore[arg-type]
    watch_stream.write_text("", encoding="utf-8")
    sup._watch_process(h_watch.execution_id, _DoneProc(), watch_stream)  # type: ignore[arg-type]
    after_watch = exec_store.get(h_watch.execution_id)
    assert after_watch is not None and after_watch.status == "completed"
    watch_lines = [json.loads(ln) for ln in watch_stream.read_text(encoding="utf-8").splitlines() if ln.strip()]
    assert any(ev.get("type") == "done" and ev.get("run_id") == "r_watch_1" for ev in watch_lines)


def test_catalog_api_canonical_utf8_cat_locked_errors_pin_narrowing_and_lineage_limit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Cover _canonical_uri_str fallback, UTF-8 boundary cat, locked() inside _domain_errors, fs.pin, lineage limit."""
    # 1. _canonical_uri_str unquotes & strips ? on UriError fallback
    assert _canonical_uri_str(":::bad%20uri?at=stage:dev/") == ":::bad uri"

    ev_db = tmp_path / "evidence.db"
    store = SqliteStore(ev_db)
    for rid in ("r_lin_1", "r_lin_2"):
        ev_dir = tmp_path / "runs" / rid / "evidence"
        ev_dir.mkdir(parents=True)
        rec = EvidenceRecorder(rid, "alice", ev_dir, store=store)
        spec = AgentSpec(name="a1", backend="mock", model="mock", prompt="hi")
        rec.emit("run_created", "runner", data={"org": "acme", "domain": "fin", "env": "dev", "spec": spec.to_dict()})
        rec.emit(
            "input_staged",
            "stager",
            refs=["data://acme/fin/dev/doc.txt"],
            data={"uri": "data://acme/fin/dev/doc.txt", "pinned": "data://acme/fin/dev/doc.txt", "sha256": "0" * 64},
        )
        rec.emit("run_completed", "runner", data={"status": "completed"})
        rec.close()

    client, app, _cfg, cat = _make_provui_client(tmp_path, evidence_db=ev_db)

    # 2. /catalog/cat handles UTF-8 multi-byte boundary split when truncated=True, and rejects invalid trailing binary
    cat.put("data://acme/fin/dev/utf8.txt", "abécd".encode("utf-8"))  # 'é' is 2 bytes at indices 2..3
    r_split = client.get("/api/v1/catalog/cat", params={"uri": "data://acme/fin/dev/utf8.txt", "max_bytes": 3})
    assert r_split.status_code == 200
    body_split = r_split.json()
    assert body_split["truncated"] is True
    assert body_split["is_text"] is True
    assert body_split["text"] == "ab"
    assert body_split["bytes_read"] == 2

    # Invalid byte 0xfe at truncation boundary must NOT be silently dropped as text
    cat.put("data://acme/fin/dev/bin_tail.dat", b"hello\xfe\xfd\xfc")
    r_bin_tail = client.get("/api/v1/catalog/cat", params={"uri": "data://acme/fin/dev/bin_tail.dat", "max_bytes": 6})
    assert r_bin_tail.status_code == 200
    assert r_bin_tail.json()["is_text"] is False
    assert r_bin_tail.json()["text"] is None

    cat.put("data://acme/fin/dev/bin.dat", b"\xff\xfe\xfd\xfc\xfb")
    r_bin = client.get("/api/v1/catalog/cat", params={"uri": "data://acme/fin/dev/bin.dat", "max_bytes": 4})
    assert r_bin.status_code == 200
    assert r_bin.json()["is_text"] is False

    # Also verify evidence_api endpoints pass catalog_source to _domain_errors (404 on missing run covers wrappers)
    assert client.get(f"/api/v1/evidence/runs/r_lin_1/payloads/{'0' * 64}").status_code == 404
    assert client.get("/api/v1/evidence/runs/r_lin_1/outputs/missing.txt").status_code == 404
    assert client.post("/api/v1/evidence/runs/r_lin_1/verify", json={}).status_code == 200
    assert client.get("/api/v1/evidence/runs/r_lin_1/replay").status_code == 200

    # 3. /evidence/lineage enforces limit pagination parameter
    r_lin = client.get("/api/v1/evidence/lineage", params={"uri": "data://acme/fin/dev/doc.txt", "limit": 1})
    assert r_lin.status_code == 200
    assert len(r_lin.json()["runs"]) == 1

    # 4. /models/show and /agents/show catch (ProvcatError, OSError, ValueError) on fs.pin
    cat.put(
        "model://acme/fin/dev/m1/model.yaml",
        b"api_version: provrun.model/v1\nname: m1\nprovider: mock\nmodel_id: mock\n",
    )
    cat.put(
        "agent://acme/fin/dev/a1/agent.yaml",
        b"api_version: provrun.agent/v1\nname: a1\nmodel: mock\n",
    )
    from provcat.fs import CatalogFileSystem

    monkeypatch.setattr(CatalogFileSystem, "pin", lambda self, _u: (_ for _ in ()).throw(OSError("no pin")))
    assert client.get("/api/v1/models/show", params={"uri": "model://acme/fin/dev/m1"}).status_code == 200
    assert client.get("/api/v1/agents/manifests/show", params={"uri": "agent://acme/fin/dev/a1"}).status_code == 200

    # 5. source.locked() inside _domain_errors maps ConfigError to HTTP 400 across all write routes
    @contextmanager
    def _failing_lock() -> Iterator[None]:
        raise ConfigError("lock timeout")
        yield  # pragma: no cover

    monkeypatch.setattr(app.state.catalog_source, "locked", _failing_lock)
    for method, url, kwargs in [
        ("POST", "/api/v1/catalog/elements", {"json": {"kind": "entry", "prefix": "x://a", "target": "local://a"}}),
        (
            "POST",
            "/api/v1/catalog/elements",
            {"json": {"kind": "stage", "uri": "data://a", "stage": "dev", "target": "v1"}},
        ),
        (
            "POST",
            "/api/v1/catalog/elements",
            {"json": {"kind": "scheme", "name": "demo", "parts": ["org"], "target": "local://{org}"}},
        ),
        (
            "POST",
            "/api/v1/catalog/elements",
            {"json": {"kind": "store", "name": "s2", "driver": "s3", "options": {}}},
        ),
        (
            "POST",
            "/api/v1/projects",
            {"json": {"uri": "project://acme/fin/dev/p1", "kind": "agent", "description": "demo"}},
        ),
        ("DELETE", "/api/v1/projects", {"params": {"uri": "project://acme/fin/dev/p1"}}),
        ("POST", "/api/v1/projects/tours", {"json": {"org": "acme"}}),
        (
            "POST",
            "/api/v1/projects/apps",
            {"json": {"app_uri": "app://acme/fin/dev/p1/web", "name": "web", "description": "demo"}},
        ),
        ("DELETE", "/api/v1/projects/apps", {"params": {"uri": "app://acme/fin/dev/p1/web"}}),
    ]:
        r = client.request(method, url, **kwargs)
        assert r.status_code == 400, f"{method} {url} {kwargs} returned {r.status_code}: {r.text}"
        assert "lock timeout" in r.text
