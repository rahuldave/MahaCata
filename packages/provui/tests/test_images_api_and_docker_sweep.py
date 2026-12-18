"""Tests for ``/api/v1/images*`` API, ``/images`` web guard, and Docker ``code+pkg://`` + ``image://`` web sweeps."""

from __future__ import annotations

import asyncio
import json
import os
import stat
import sys
from pathlib import Path
from typing import Any
from urllib.parse import quote

import pytest
import yaml
from fastapi.testclient import TestClient
from provcat import Catalog, YamlConfig, write_image
from provevi import Experiment, ProjectManifest, SqliteStore, write_experiment, write_profile, write_project
from provrun.code_pkg import write_code_pkg
from provrun.orchestrator import LocalProcessOrchestrator, SqliteExecutionStore
from provrun.secrets import default_secrets_manager
from provui import create_app
from provui.auth import PasswordFileAuthProvider, UserRecord, hash_password, save_users_file
from provui.broker import ActionRequest, PermissionBroker
from provui.identity import Principal
from provui.jobs import JobSupervisor
from provui.web_guard import resolve_web_route_requirements
from provui.worker import _execute_run_job, _execute_sweep_job

REPO_ROOT = Path(__file__).resolve().parents[3]
FIN_DIR = REPO_ROOT / "examples" / "financial_analysis"

DIGEST_A = "sha256:" + "a" * 64
DIGEST_B = "sha256:" + "b" * 64
IMG_ID_A = "sha256:" + "1" * 64
IMG_ID_B = "sha256:" + "2" * 64


class _SelectiveBroker(PermissionBroker):
    """Test PermissionBroker denying any resource matching a prefix in ``deny_prefixes``."""

    name = "selective"

    def __init__(
        self,
        *,
        deny_prefixes: tuple[str, ...] = (),
        deny_actions: tuple[str, ...] = (),
        deny_action_prefixes: tuple[tuple[str, str], ...] = (),
    ) -> None:
        self.deny_prefixes = deny_prefixes
        self.deny_actions = deny_actions
        self.deny_action_prefixes = deny_action_prefixes

    def decide_action(self, request: ActionRequest) -> Any:
        """Grant unless the action or resource prefix is explicitly denied."""
        from provrun.access import Grant

        if (
            request.action in self.deny_actions
            or any(request.resource.startswith(p) for p in self.deny_prefixes)
            or any(
                request.action == act and request.resource.startswith(pref) for act, pref in self.deny_action_prefixes
            )
        ):
            return Grant(
                id="g-deny",
                uri=request.resource,
                mode=request.action,
                decision="deny",
                reason=f"denied {request.action} on {request.resource}",
                expires_at=None,
                policy="SelectiveBroker",
            )
        return Grant(
            id="g-allow",
            uri=request.resource,
            mode=request.action,
            decision="grant",
            reason="ok",
            expires_at=None,
            policy="SelectiveBroker",
        )

    def effective_permissions(self, resource: str, roles: Any, *, read_only: bool = False) -> list[Any]:
        """Return empty effective permissions list for test broker."""
        return []


def _make_fake_docker(tmp_path: Path, state_file: Path) -> Path:
    """Create a realistic fake ``docker`` CLI script supporting manifest/image inspect, pull, info, and run."""
    bin_dir = tmp_path / "fakebin"
    bin_dir.mkdir(exist_ok=True)
    script = bin_dir / "docker"
    py_exe = sys.executable
    script.write_text(
        f"""#!{py_exe}
import json, os, pathlib, subprocess, sys

STATE = pathlib.Path({str(state_file)!r})

def load_state():
    return json.loads(STATE.read_text(encoding="utf-8"))

def save_state(st):
    STATE.write_text(json.dumps(st, indent=2), encoding="utf-8")

args = sys.argv[1:]
st = load_state()
st.setdefault("calls", []).append({{
    "argv": args,
    "docker_config": os.environ.get("DOCKER_CONFIG"),
    "has_session_secret": "PROVUI_SESSION_SECRET" in os.environ,
    "has_aws_secret": "AWS_SECRET_ACCESS_KEY" in os.environ,
}})
save_state(st)

if args[:1] == ["info"]:
    print("27.0.0")
    sys.exit(0)

if args[:2] == ["manifest", "inspect"]:
    ref = args[-1]
    dig = st.get("remote_digests", {{}}).get(ref)
    if not dig:
        print(f"manifest unknown: {{ref}}", file=sys.stderr)
        sys.exit(1)
    print(json.dumps({{"Descriptor": {{"digest": dig}}}}))
    sys.exit(0)

if args[:2] == ["image", "inspect"]:
    ref = args[-1]
    img = st.get("local_images", {{}}).get(ref)
    if not img:
        print(f"No such image: {{ref}}", file=sys.stderr)
        sys.exit(1)
    print(json.dumps([img]))
    sys.exit(0)

if args[:1] == ["images"]:
    for ref, img in st.get("local_images", {{}}).items():
        for rd in img.get("RepoDigests") or []:
            print(f"{{rd}}\\t{{img.get('Id', '')}}")
    sys.exit(0)

if args[:1] == ["run"]:
    mounts = {{}}
    env = dict(os.environ)
    entrypoint = None
    i = 1
    while i < len(args):
        tok = args[i]
        if tok == "--mount" and i + 1 < len(args):
            kv = dict(p.split("=", 1) for p in args[i + 1].split(",") if "=" in p)
            if "source" in kv and "target" in kv:
                mounts[kv["target"]] = kv["source"]
            i += 2
            continue
        if tok == "-v" and i + 1 < len(args):
            parts = args[i + 1].split(":")
            mounts[parts[1]] = parts[0]
            i += 2
            continue
        if tok == "--entrypoint" and i + 1 < len(args):
            entrypoint = args[i + 1]
            i += 2
            continue
        if tok == "-e" and i + 1 < len(args):
            if "=" in args[i + 1]:
                k, v = args[i + 1].split("=", 1)
                env[k] = v
            i += 2
            continue
        if tok in ("--name", "--network", "--user", "--cpus", "--memory", "--pids-limit", "--tmpfs", "--cap-drop",
                   "--security-opt", "--label", "--workdir", "--pull", "--ulimit", "--stop-timeout"):
            i += 2
            continue
        if tok.startswith("--"):
            i += 1
            continue
        image_ref = tok
        cmd_argv = ([entrypoint] if entrypoint else []) + args[i + 1:]
        break
    else:
        sys.exit(2)

    st = load_state()
    st["last_run_image"] = image_ref
    st["last_run_pull_never"] = "--pull=never" in args
    save_state(st)

    def translate(p):
        for cpath, hpath in sorted(mounts.items(), key=lambda kv: -len(kv[0])):
            if p == cpath or p.startswith(cpath + "/"):
                return hpath + p[len(cpath):]
        return p

    for key in ("PROVRUN_INPUT_DIR", "PROVRUN_OUTPUT_DIR", "PROVRUN_REQUEST_PATH", "PROVRUN_EVENTS_OUT"):
        if key in env:
            env[key] = translate(env[key])
    code_host = mounts.get("/code")
    if code_host:
        env["PYTHONPATH"] = code_host + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
    if cmd_argv and cmd_argv[0] in ("python", "python3"):
        cmd_argv = [sys.executable, *cmd_argv[1:]]
    proc = subprocess.run(cmd_argv, env=env, cwd=code_host or None, check=False)
    sys.exit(proc.returncode)

if args[:1] == ["rm"]:
    sys.exit(0)

sys.exit(1)
""",
        encoding="utf-8",
    )
    script.chmod(script.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    return bin_dir


def _build_provui_env(
    tmp_path: Path,
    *,
    broker: PermissionBroker | None = None,
    read_only_store: bool = False,
    unrooted_image_store: bool = False,
) -> dict[str, Any]:
    """Create a complete provui app, seeded catalog, SQLite stores, and authenticated TestClient."""
    store_root = tmp_path / "store"
    store_root.mkdir(parents=True, exist_ok=True)
    cache_root = tmp_path / "cache"
    cache_root.mkdir(parents=True, exist_ok=True)
    work_dir = tmp_path / "work"
    runs_root = tmp_path / "runs"
    runs_root.mkdir(parents=True, exist_ok=True)
    evidence_db = tmp_path / "evidence.db"
    executions_db = tmp_path / "executions.db"
    users_file = tmp_path / "users.yaml"

    save_users_file(
        users_file,
        {
            "alice": UserRecord(
                principal=Principal(
                    id="alice",
                    actor="alice@acme.example",
                    display_name="Alice Analyst",
                    org="acme",
                    roles=("researcher", "systems"),
                ),
                password_hash=hash_password("pw-123456"),
            ),
        },
    )

    stores_cfg: dict[str, Any] = {
        "local": {
            "driver": "file",
            "root": str(store_root),
            "versioned": True,
            **({"read_only": True} if read_only_store else {}),
        },
    }
    if unrooted_image_store:
        stores_cfg["unrooted"] = {"driver": "file"}

    img_target = (
        "unrooted:///images/{org}/{domain}/{env}/{path}"
        if unrooted_image_store
        else "local:///images/{org}/{domain}/{env}/{path}"
    )
    cfg: dict[str, Any] = {
        "stores": stores_cfg,
        "schemes": {
            "data": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "local:///data/{org}/{domain}/{env}/{path}",
            },
            "project": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///projects/{org}/{domain}/{env}/{name}/{path}",
            },
            "experiment": {
                "parts": ["org", "domain", "env", "project", "name"],
                "rest": "path",
                "target": "local:///experiments/{org}/{domain}/{env}/{project}/{name}/{path}",
            },
            "profile": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///profiles/{org}/{domain}/{env}/{name}/{path}",
            },
            "agent": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///agents/{org}/{domain}/{env}/{name}/{path}",
            },
            "run": {
                "parts": ["org", "domain", "env", "project", "experiment", "run_id"],
                "rest": "path",
                "target": "local:///runs/{org}/{domain}/{env}/{project}/{experiment}/{run_id}/{path}",
            },
            "code+pkg": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///code/{org}/{domain}/{env}/{name}/{path}",
            },
            "image": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": img_target,
                "pass_selector": True,
            },
        },
        "tenants": {
            "acme": {
                "registries": {
                    "ghcr.io": {"username": "bot", "credential_ref": "env:ACME_GHCR_TOKEN"},
                    "localhost:5000": {"insecure_http": True},
                }
            }
        },
        "cache": {"root": str(cache_root)},
    }
    cfg_path = tmp_path / "provcat.yaml"
    cfg_path.write_text(yaml.safe_dump(cfg, sort_keys=False), encoding="utf-8")

    # Seed catalog while writable (before read_only_store flip if requested)
    if read_only_store:
        seed_cfg = dict(cfg)
        seed_cfg["stores"] = {"local": {"driver": "file", "root": str(store_root), "versioned": True}}
        cfg_path.write_text(yaml.safe_dump(seed_cfg, sort_keys=False), encoding="utf-8")

    cat = Catalog.open(YamlConfig(cfg_path, writable=True))
    fs = cat.fs(register=False)

    for fname in ("acme_annual_report.txt", "globex_annual_report.txt"):
        fs.pipe_file(f"data://acme/finance/dev/reports/{fname}", (FIN_DIR / "data" / fname).read_bytes())
    fs.commit("data://acme/finance/dev/reports", message="seed reports")

    img_uri = "image://acme/finance/dev/financial-analysis-worker"
    img_pin = ""
    if not unrooted_image_store:
        img_pin, _ = write_image(
            cat,
            img_uri,
            {
                "api_version": "provcat.image/v1",
                "kind": "worker",
                "name": "financial-analysis-worker",
                "description": "Financial analysis worker container",
                "digest": DIGEST_A,
                "user": "1000:1000",
                "wire_protocol": "provrun-worker-v1",
                "source": {
                    "kind": "registry",
                    "ref": "ghcr.io/acme/financial-analysis-worker:v1",
                    "registry": "ghcr.io",
                },
                "lineage": {
                    "source_code": "code+pkg://acme/finance/dev/financial-analysis-v1",
                    "dockerfile": "Dockerfile",
                },
                "attestation": {"kind": "mounted_source"},
            },
            message="seed financial worker image",
        )
        # Add stage pointer active -> commit
        sel = img_pin.split("?at=", 1)[1]
        cur_cfg = yaml.safe_load(cfg_path.read_text(encoding="utf-8"))
        cur_cfg["stages"] = {img_uri: {"active": sel}}
        cfg_path.write_text(yaml.safe_dump(cur_cfg, sort_keys=False), encoding="utf-8")

    code_uri = "code+pkg://acme/finance/dev/financial-analysis-v1"
    fs.pipe_file(f"{code_uri}/source/worker.py", (FIN_DIR / "worker.py").read_bytes())
    src_pin = str(fs.commit(f"{code_uri}/source", message="seed worker source"))
    src_sha = src_pin.split("?at=commit:", 1)[1]
    write_code_pkg(
        cat,
        code_uri,
        {
            "api_version": "provrun.code/v1",
            "kind": "workflow",
            "name": "financial-analysis-v1",
            "description": "Financial ratio worker",
            "source": {"repo": code_uri, "commit": src_sha, "subdir": "source", "lockfile": ""},
            "runtime": {
                "local_uv": {"python": ">=3.11", "entrypoint": ["python", "-m", "worker"], "sandbox": "none"},
                "container": {
                    "image": img_uri,
                    "entrypoint": ["python", "-m", "worker"],
                    "attestation": "mounted_source",
                    "user": "1000:1000",
                },
            },
            "wire_protocol": "provrun-worker-v1",
        },
        message="seed financial code.yaml",
    )

    write_project(
        cat,
        "project://acme/finance/dev/annual-report-analysis",
        ProjectManifest(
            kind="eval",
            description="Annual report analysis",
            default_experiment="experiment://acme/finance/dev/annual-report-analysis/docker-code-eval",
            experiments=("experiment://acme/finance/dev/annual-report-analysis/docker-code-eval",),
        ),
    )
    write_experiment(
        cat,
        "experiment://acme/finance/dev/annual-report-analysis/docker-code-eval",
        Experiment(
            kind="agent-eval",
            description="Docker code+pkg eval sweep",
            project="project://acme/finance/dev/annual-report-analysis",
            inputs=[
                "data://acme/finance/dev/reports/acme_annual_report.txt",
                "data://acme/finance/dev/reports/globex_annual_report.txt",
            ],
        ),
        message="seed docker eval experiment",
    )

    prof_uri = "profile://acme/finance/dev/strict-img-policy"
    write_profile(
        cat,
        prof_uri,
        {
            "execution": {"allowed_images": ["image://acme/finance/dev/*"]},
        },
        message="seed image policy profile",
    )

    if read_only_store:
        ro_cfg = yaml.safe_load(cfg_path.read_text(encoding="utf-8"))
        ro_cfg["stores"]["local"]["read_only"] = True
        cfg_path.write_text(yaml.safe_dump(ro_cfg, sort_keys=False), encoding="utf-8")

    ev_store = SqliteStore(evidence_db, create=True)
    exec_store = SqliteExecutionStore(executions_db)
    sm = default_secrets_manager()
    orch = LocalProcessOrchestrator(exec_store, work_dir=work_dir / "cli", secrets_manager=sm)
    sup = JobSupervisor(
        exec_store,
        work_dir=work_dir,
        catalog_config=str(cfg_path),
        catalog_cache=cache_root,
        evidence_db=evidence_db,
        runs_root=runs_root,
        orchestrator=orch,
        secrets_manager=sm,
    )
    provider = PasswordFileAuthProvider(users_file=users_file, session_secret="test-secret-key-0123456789abcdef")
    app = create_app(
        auth_provider=provider,
        broker=broker,
        catalog_source=YamlConfig(cfg_path, writable=True),
        catalog_cache=cache_root,
        evidence_store=ev_store,
        job_supervisor=sup,
        secrets_manager=sm,
    )
    client = TestClient(app)
    login = client.post("/auth/login", json={"username": "alice", "password": "pw-123456"})
    assert login.status_code == 200
    csrf = login.cookies.get("provui_csrf") or ""
    headers = {"X-CSRF-Token": csrf}
    return {
        "app": app,
        "client": client,
        "headers": headers,
        "cfg_path": cfg_path,
        "cache_root": cache_root,
        "evidence_db": evidence_db,
        "executions_db": executions_db,
        "runs_root": runs_root,
        "sup": sup,
        "ev_store": ev_store,
        "prof_uri": prof_uri,
        "img_uri": img_uri,
        "img_pin": img_pin,
    }


def test_images_api_list_detail_register_refresh_and_web_guard(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Exercise /api/v1/images* CRUD, filters, stages, policy/strict checks, RBAC, and /images web guard."""
    state_file = tmp_path / "docker_state.json"
    state_file.write_text(
        json.dumps(
            {
                "remote_digests": {
                    "ghcr.io/acme/financial-analysis-worker:v1": DIGEST_A,
                    "python:3.13-slim": DIGEST_A,
                },
                "local_images": {
                    "mahacata/local-img:dev": {"Id": IMG_ID_A, "RepoDigests": []},
                    f"ghcr.io/acme/financial-analysis-worker@{DIGEST_A}": {
                        "Id": IMG_ID_A,
                        "RepoDigests": [f"ghcr.io/acme/financial-analysis-worker@{DIGEST_A}"],
                    },
                },
            }
        ),
        encoding="utf-8",
    )
    bin_dir = _make_fake_docker(tmp_path, state_file)
    monkeypatch.setenv("PATH", f"{bin_dir}{os.pathsep}{os.environ.get('PATH', '')}")
    monkeypatch.setenv("ACME_GHCR_TOKEN", "ghcr-secret-value")

    env = _build_provui_env(tmp_path)
    client: TestClient = env["client"]
    headers: dict[str, str] = env["headers"]
    img_uri = env["img_uri"]

    # 1. Web URL guard for /images and /images/<uri>
    assert resolve_web_route_requirements("/images") == [("catalog.read", "*")]
    assert resolve_web_route_requirements("/images/acme/finance/dev/financial-analysis-worker") == [
        ("catalog.read", "image://acme/finance/dev/financial-analysis-worker")
    ]
    assert resolve_web_route_requirements(
        "/images/acme/finance/dev/ext/docker.io/library/python/3.13-slim/image.yaml"
    ) == [("catalog.read", "image://acme/finance/dev/ext/docker.io/library/python/3.13-slim")]

    # 2. GET /api/v1/images (list + filters + invalid filter validation)
    r = client.get("/api/v1/images")
    assert r.status_code == 200
    body = r.json()
    assert body["count"] == 1
    assert body["images"][0]["uri"] == img_uri
    assert body["images"][0]["origin"] == "own"
    assert "active" in body["images"][0]["stages"]

    assert client.get("/api/v1/images?origin=bad").status_code == 400
    assert client.get("/api/v1/images?kind=bad").status_code == 400
    assert client.get("/api/v1/images?source_kind=bad").status_code == 400
    assert client.get("/api/v1/images?source_kind=local_daemon").json()["count"] == 0
    assert client.get("/api/v1/images?q=nomatch").json()["count"] == 0
    assert client.get("/api/v1/images?q=financial").json()["count"] == 1

    # 3. GET /api/v1/images/detail (valid, stage selector, 400 invalid URI, 404 missing)
    d = client.get(f"/api/v1/images/detail?uri={img_uri}")
    assert d.status_code == 200
    detail = d.json()
    assert detail["uri"] == img_uri
    assert detail["image"]["digest"] == DIGEST_A
    assert "active" in detail["stages"]
    assert detail["lineage"]["source_code"] == "code+pkg://acme/finance/dev/financial-analysis-v1"
    assert detail["commits"]

    d_stage = client.get(f"/api/v1/images/detail?uri={quote(f'{img_uri}?at=stage:active', safe='')}")
    assert d_stage.status_code == 200, d_stage.text
    d_sha = client.get(f"/api/v1/images/detail?uri={quote(f'{img_uri}?at={DIGEST_A}', safe='')}")
    assert d_sha.status_code == 200, d_sha.text
    assert d_sha.json()["image"]["digest"] == DIGEST_A
    assert client.get("/api/v1/images/detail?uri=data://acme/finance/dev/x").status_code == 400
    assert client.get("/api/v1/images/detail?uri=image://acme/finance/dev/nonexistent").status_code == 404

    # 4. POST /api/v1/images/register (import_external, local_daemon, validation & policy checks)
    reg_ext = client.post(
        "/api/v1/images/register",
        headers=headers,
        json={
            "import_external": True,
            "from_registry": "python:3.13-slim",
            "org": "acme",
            "domain": "finance",
            "env": "dev",
        },
    )
    assert reg_ext.status_code == 200, reg_ext.text
    assert reg_ext.json()["uri"] == "image://acme/finance/dev/ext/docker.io/library/python/3.13-slim"

    reg_loc = client.post(
        "/api/v1/images/register",
        headers=headers,
        json={
            "uri": "image://acme/finance/dev/local-demo",
            "from_local": "mahacata/local-img:dev",
        },
    )
    assert reg_loc.status_code == 200, reg_loc.text
    assert reg_loc.json()["image_id"] == IMG_ID_A

    # Validation errors on register
    assert client.post("/api/v1/images/register", headers=headers, json={"uri": img_uri}).status_code == 400
    assert (
        client.post(
            "/api/v1/images/register",
            headers=headers,
            json={
                "import_external": True,
                "from_local": "mahacata/local-img:dev",
                "org": "acme",
                "domain": "finance",
                "env": "dev",
            },
        ).status_code
        == 400
    )
    assert (
        client.post(
            "/api/v1/images/register",
            headers=headers,
            json={"import_external": True, "from_registry": "python:3.13-slim"},
        ).status_code
        == 400
    )
    assert (
        client.post(
            "/api/v1/images/register",
            headers=headers,
            json={"from_registry": "python:3.13-slim"},
        ).status_code
        == 400
    )
    assert (
        client.post(
            "/api/v1/images/register",
            headers=headers,
            json={"uri": f"{img_uri}?at=stage:active", "from_registry": f"ghcr.io/acme/w@{DIGEST_A}"},
        ).status_code
        == 400
    )
    assert (
        client.post(
            "/api/v1/images/register",
            headers=headers,
            json={
                "uri": "image://acme/finance/dev/bad-k",
                "from_registry": f"ghcr.io/acme/w@{DIGEST_A}",
                "kind": "bad",
            },
        ).status_code
        == 400
    )
    assert (
        client.post(
            "/api/v1/images/register",
            headers=headers,
            json={
                "uri": "image://acme/finance/dev/bad-a",
                "from_registry": f"ghcr.io/acme/w@{DIGEST_A}",
                "attestation": "bad",
            },
        ).status_code
        == 400
    )
    assert (
        client.post(
            "/api/v1/images/register",
            headers=headers,
            json={"uri": "image://acme/finance/staging/bad-local", "from_local": "mahacata/local-img:dev"},
        ).status_code
        == 400
    )
    assert (
        client.post(
            "/api/v1/images/register",
            headers=headers,
            json={
                "uri": "image://acme/finance/dev/bad-m",
                "from_local": "mahacata/local-img:dev",
                "mirrors": ["mirror.gcr.io"],
            },
        ).status_code
        == 400
    )
    assert (
        client.post(
            "/api/v1/images/register",
            headers=headers,
            json={
                "uri": "image://acme/finance/dev/bad-c",
                "from_local": "mahacata/local-img:dev",
                "credential_ref": "env:X",
            },
        ).status_code
        == 400
    )

    # Profile-gated register rejects disallowed registry BEFORE contacting docker
    cat = Catalog.open(YamlConfig(env["cfg_path"], writable=True))
    prof_pin, _ = write_profile(
        cat,
        "profile://acme/finance/dev/strict-img",
        {
            "access": {"allowed_schemes": ["image", "profile"]},
            "execution": {"allowed_image_registries": ["ghcr.io/acme"]},
        },
        message="seed profile",
    )
    calls_before = len(json.loads(state_file.read_text(encoding="utf-8"))["calls"])
    reg_denied_pol = client.post(
        "/api/v1/images/register",
        headers=headers,
        json={
            "uri": "image://acme/finance/dev/denied-reg",
            "from_registry": "attacker.example.com/evil:v1",
            "profile_pin": prof_pin,
        },
    )
    assert reg_denied_pol.status_code == 400
    assert len(json.loads(state_file.read_text(encoding="utf-8"))["calls"]) == calls_before

    # 5. POST /api/v1/images/refresh (unchanged, then changed for both registry and local_daemon)
    assert (
        client.post("/api/v1/images/refresh", headers=headers, json={"uri": f"{img_uri}?at=stage:active"}).status_code
        == 400
    )
    rf_same = client.post("/api/v1/images/refresh", headers=headers, json={"uri": img_uri})
    assert rf_same.status_code == 200
    assert rf_same.json()["changed"] is False

    st = json.loads(state_file.read_text(encoding="utf-8"))
    st["remote_digests"]["ghcr.io/acme/financial-analysis-worker:v1"] = DIGEST_B
    st["local_images"]["mahacata/local-img:dev"] = {"Id": IMG_ID_B, "RepoDigests": []}
    state_file.write_text(json.dumps(st), encoding="utf-8")

    rf_upd = client.post("/api/v1/images/refresh", headers=headers, json={"uri": img_uri, "profile_pin": prof_pin})
    assert rf_upd.status_code == 200
    assert rf_upd.json()["changed"] is True
    assert rf_upd.json()["digest"] == DIGEST_B

    rf_loc = client.post("/api/v1/images/refresh", headers=headers, json={"uri": "image://acme/finance/dev/local-demo"})
    assert rf_loc.status_code == 200
    assert rf_loc.json()["changed"] is True
    assert rf_loc.json()["image_id"] == IMG_ID_B

    # 6. Read-only store refuses register and refresh with 400
    ro_env = _build_provui_env(tmp_path / "ro", read_only_store=True)
    assert (
        ro_env["client"]
        .post(
            "/api/v1/images/register",
            headers=ro_env["headers"],
            json={"uri": img_uri, "from_registry": f"ghcr.io/acme/financial-analysis-worker@{DIGEST_A}"},
        )
        .status_code
        == 400
    )
    assert (
        ro_env["client"].post("/api/v1/images/refresh", headers=ro_env["headers"], json={"uri": img_uri}).status_code
        == 400
    )

    # 7. RBAC 403 on image detail/register/refresh/profile_pin
    deny_img_env = _build_provui_env(
        tmp_path / "deny_img",
        broker=_SelectiveBroker(deny_prefixes=("image://acme/finance/dev/financial-analysis-worker",)),
    )
    assert deny_img_env["client"].get("/api/v1/images").json()["count"] == 0
    assert deny_img_env["client"].get(f"/api/v1/images/detail?uri={img_uri}").status_code == 403
    assert (
        deny_img_env["client"]
        .post(
            "/api/v1/images/register",
            headers=deny_img_env["headers"],
            json={"uri": img_uri, "from_registry": f"ghcr.io/acme/w@{DIGEST_A}"},
        )
        .status_code
        == 403
    )
    assert (
        deny_img_env["client"]
        .post("/api/v1/images/refresh", headers=deny_img_env["headers"], json={"uri": img_uri})
        .status_code
        == 403
    )


def test_provui_docker_code_pkg_single_run_and_eval_sweep_end_to_end(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Exercise provui single run and docker_code_eval_sweep.yaml with host materialization, RBAC, and confinement."""
    state_file = tmp_path / "docker_state.json"
    ref_a = f"ghcr.io/acme/financial-analysis-worker@{DIGEST_A}"
    state_file.write_text(
        json.dumps({"local_images": {ref_a: {"Id": IMG_ID_A, "RepoDigests": [ref_a]}}}),
        encoding="utf-8",
    )
    bin_dir = _make_fake_docker(tmp_path, state_file)
    monkeypatch.setenv("PATH", f"{bin_dir}{os.pathsep}{os.environ.get('PATH', '')}")
    monkeypatch.setenv("ACME_GHCR_TOKEN", "ghcr-secret-value")

    env = _build_provui_env(tmp_path)
    client: TestClient = env["client"]
    headers: dict[str, str] = env["headers"]
    sup: JobSupervisor = env["sup"]

    # Prevent real background subprocess spawn so we execute worker coroutines deterministically in-process
    monkeypatch.setattr(sup, "dispatch", lambda: None)

    # 1. Single run dry_run=true returns image_uri without invoking docker
    calls_before = len(json.loads(state_file.read_text(encoding="utf-8")).get("calls", []))
    single_run_doc = {
        "run": {
            "org": "acme",
            "domain": "finance",
            "env": "dev",
            "actor": "alice@acme.example",
            "bundle_scheme": "run",
        },
        "project": "project://acme/finance/dev/annual-report-analysis",
        "experiment": "experiment://acme/finance/dev/annual-report-analysis/docker-code-eval",
        "agent": {
            "name": "fin-worker",
            "backend": "workflow",
            "model": "code+pkg://acme/finance/dev/financial-analysis-v1",
            "prompt": "Compute ratios",
            "inputs": ["data://acme/finance/dev/reports/acme_annual_report.txt"],
        },
    }
    dry = client.post(
        "/api/v1/runs",
        headers=headers,
        json={**single_run_doc, "runtime": "docker", "dry_run": True},
    )
    assert dry.status_code == 200, dry.text
    assert dry.json()["image_uri"] == env["img_uri"]
    assert len(json.loads(state_file.read_text(encoding="utf-8")).get("calls", [])) == calls_before

    # 2. Single run enqueue materializes resolved_image on host and worker executes it with --pull=never
    enq_run = client.post(
        "/api/v1/runs",
        headers=headers,
        json={**single_run_doc, "runtime": "docker"},
    )
    assert enq_run.status_code == 202, enq_run.text
    run_eid = enq_run.json()["execution_id"]
    run_spec_file = sup.work_dir / run_eid / "spec.json"
    run_spec = json.loads(run_spec_file.read_text(encoding="utf-8"))
    assert run_spec["resolved_image"]["image_id"] == IMG_ID_A

    import argparse

    rc_single = asyncio.run(
        _execute_run_job(
            argparse.Namespace(
                execution_id=run_eid,
                executions_db=str(env["executions_db"]),
                spec_file=str(run_spec_file),
                stream_file=str(sup.work_dir / run_eid / "stream.jsonl"),
                catalog_config=str(env["cfg_path"]),
                catalog_cache=str(env["cache_root"]),
                node_cache=None,
                evidence_db=str(env["evidence_db"]),
                runs_root=str(env["runs_root"]),
                allow_loopback_mcp=False,
            )
        )
    )
    assert rc_single == 0

    # 3. Lint and enqueue the REAL examples/financial_analysis/manifests/docker_code_eval_sweep.yaml
    sweep_yaml = (FIN_DIR / "manifests" / "docker_code_eval_sweep.yaml").read_text(encoding="utf-8")
    lint_r = client.post("/api/v1/evals/lint", headers=headers, json={"sweep_yaml": sweep_yaml})
    assert lint_r.status_code == 200, lint_r.text
    assert lint_r.json()["ok"] is True

    sw_r = client.post("/api/v1/evals/sweeps", headers=headers, json={"sweep_yaml": sweep_yaml})
    assert sw_r.status_code == 202, sw_r.text
    sw_exec = sw_r.json()["execution"]
    sw_eid = sw_exec.get("execution_id") or sw_exec["id"]
    sw_spec_file = sup.work_dir / sw_eid / "spec.json"
    sw_spec = json.loads(sw_spec_file.read_text(encoding="utf-8"))
    assert sw_spec["resolved_images"]["financial-worker-docker"]["image_id"] == IMG_ID_A

    rc_sweep = asyncio.run(
        _execute_sweep_job(
            argparse.Namespace(
                execution_id=sw_eid,
                executions_db=str(env["executions_db"]),
                spec_file=str(sw_spec_file),
                stream_file=str(sup.work_dir / sw_eid / "stream.jsonl"),
                catalog_config=str(env["cfg_path"]),
                catalog_cache=str(env["cache_root"]),
                node_cache=None,
                evidence_db=str(env["evidence_db"]),
                runs_root=str(env["runs_root"]),
                allow_loopback_mcp=False,
            )
        )
    )
    assert rc_sweep == 0

    # Verify /api/v1/images/detail shows the linked single + sweep runs
    det = client.get(f"/api/v1/images/detail?uri={env['img_uri']}").json()
    assert len(det["runs"]["exact_uri"]) >= 3
    ls = client.get("/api/v1/images").json()
    assert ls["images"][0]["run_count"] >= 3

    # 4. RBAC blocks web sweep when caller cannot access image:// or code source
    deny_img_sw = _build_provui_env(
        tmp_path / "deny_sw_img",
        broker=_SelectiveBroker(deny_prefixes=("image://acme/finance/dev/financial-analysis-worker",)),
    )
    assert (
        deny_img_sw["client"]
        .post("/api/v1/evals/sweeps", headers=deny_img_sw["headers"], json={"sweep_yaml": sweep_yaml})
        .status_code
        == 403
    )
    deny_src_sw = _build_provui_env(
        tmp_path / "deny_sw_src",
        broker=_SelectiveBroker(deny_prefixes=("code+pkg://acme/finance/dev/financial-analysis-v1/source",)),
    )
    assert (
        deny_src_sw["client"]
        .post("/api/v1/evals/sweeps", headers=deny_src_sw["headers"], json={"sweep_yaml": sweep_yaml})
        .status_code
        == 403
    )

    # 5. Confinement blocks web lint and sweep when image:// resolves to an unrooted file:// store
    unrooted_env = _build_provui_env(tmp_path / "unrooted_sw", unrooted_image_store=True)
    assert (
        unrooted_env["client"]
        .post("/api/v1/evals/lint", headers=unrooted_env["headers"], json={"sweep_yaml": sweep_yaml})
        .status_code
        == 403
    )
    assert (
        unrooted_env["client"]
        .post("/api/v1/evals/sweeps", headers=unrooted_env["headers"], json={"sweep_yaml": sweep_yaml})
        .status_code
        == 403
    )


def test_images_api_and_sweep_edge_cases_and_error_paths(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Exercise remaining images_api, eval_api, jobs_api, and worker edge and error branches."""
    from provevi import EvidenceEvent, sha256_bytes
    from provui.errors import ProvuiError
    from provui.worker import _expand_code_pkg_uris

    state_file = tmp_path / "docker_state.json"
    state_file.write_text(
        json.dumps(
            {
                "remote_digests": {"ghcr.io/acme/financial-analysis-worker:v1": DIGEST_A},
                "local_images": {},
            }
        ),
        encoding="utf-8",
    )
    bin_dir = _make_fake_docker(tmp_path, state_file)
    monkeypatch.setenv("PATH", f"{bin_dir}{os.pathsep}{os.environ.get('PATH', '')}")
    monkeypatch.setenv("ACME_GHCR_TOKEN", "ghcr-secret-value")

    env = _build_provui_env(tmp_path / "main")
    client: TestClient = env["client"]
    headers: dict[str, str] = env["headers"]
    img_uri = env["img_uri"]
    cat = Catalog.open(YamlConfig(env["cfg_path"], writable=True))

    # 1. Corrupt image.yaml listed as valid=False + prefix query param + non-matching stages entry
    cfg_doc = yaml.safe_load(env["cfg_path"].read_text(encoding="utf-8"))
    cfg_doc["stages"]["image://acme/finance/dev/other-image"] = {"active": "commit:deadbeef"}
    env["cfg_path"].write_text(yaml.safe_dump(cfg_doc, sort_keys=False), encoding="utf-8")
    cat.put("image://acme/finance/dev/broken-img/image.yaml", b"api_version: bad\nname: broken-img\n")
    cat.commit("image://acme/finance/dev/broken-img", "seed broken image.yaml")

    ls_pref = client.get("/api/v1/images?prefix=image://acme/finance/dev")
    assert ls_pref.status_code == 200
    by_uri = {it["uri"]: it for it in ls_pref.json()["images"]}
    assert by_uri[img_uri]["valid"] is True
    assert by_uri["image://acme/finance/dev/broken-img"]["valid"] is False

    # 2. Digest-matched run appears under runs.image_digest on /api/v1/images/detail
    digest_rid = "run-20260101T000001Z-00000001"
    run_folder = tmp_path / "main" / "runs" / digest_rid
    run_folder.mkdir(parents=True, exist_ok=True)
    rw = env["ev_store"].open_run(digest_rid, run_folder)
    l1 = EvidenceEvent(
        run_id=digest_rid,
        seq=0,
        time="2026-01-01T00:00:01.000000Z",
        type="run_created",
        component="RunContext",
        actor="alice@acme.example",
        refs=(f"run://acme/finance/dev/{digest_rid}",),
        data={"org": "acme", "domain": "finance", "env": "dev", "image_uri": "image://acme/finance/dev/other-alias"},
        prev=None,
    ).line()
    rw.append(l1)
    l2 = EvidenceEvent(
        run_id=digest_rid,
        seq=1,
        time="2026-01-01T00:00:02.000000Z",
        type="sandbox_started",
        component="WorkflowBackend",
        actor="alice@acme.example",
        refs=(f"run://acme/finance/dev/{digest_rid}",),
        data={"image_digest": DIGEST_A},
        prev=sha256_bytes(l1.encode("utf-8")),
    ).line()
    rw.append(l2)
    l3 = EvidenceEvent(
        run_id=digest_rid,
        seq=2,
        time="2026-01-01T00:00:03.000000Z",
        type="run_completed",
        component="RunContext",
        actor="alice@acme.example",
        refs=(f"run://acme/finance/dev/{digest_rid}",),
        data={"status": "completed"},
        prev=sha256_bytes(l2.encode("utf-8")),
    ).line()
    rw.append(l3)
    rw.seal({"run_id": digest_rid, "status": "completed", "complete": True})
    det = client.get(f"/api/v1/images/detail?uri={img_uri}").json()
    assert any(r["run_id"] == digest_rid for r in det["runs"]["image_digest"])

    # 3. Query & POST body resource-extractor edge cases (blank uri, empty/bad/non-dict JSON, bad import_external)
    assert client.get("/api/v1/images/detail?uri=").status_code == 422
    assert client.post("/api/v1/images/register", headers=headers, content=b"").status_code == 422
    assert client.post("/api/v1/images/register", headers=headers, content=b"not-json").status_code == 422
    assert client.post("/api/v1/images/register", headers=headers, json=["not-a-dict"]).status_code == 422
    assert (
        client.post(
            "/api/v1/images/register",
            headers=headers,
            json={"uri": "data://acme/finance/dev/not-an-image", "from_registry": "python:3.13-slim"},
        ).status_code
        == 400
    )
    assert (
        client.post(
            "/api/v1/images/register",
            headers=headers,
            json={
                "import_external": True,
                "from_registry": "BAD!!REF",
                "org": "acme",
                "domain": "finance",
                "env": "dev",
            },
        ).status_code
        == 400
    )

    # 4. File-specific RBAC deny on image.yaml for detail, register, and refresh + profile_pin deny/unconfined
    deny_file = _build_provui_env(
        tmp_path / "deny_file",
        broker=_SelectiveBroker(
            deny_prefixes=(
                f"{img_uri}/image.yaml",
                "profile://acme/finance/dev/strict-img-policy",
            )
        ),
    )
    assert deny_file["client"].get(f"/api/v1/images/detail?uri={img_uri}").status_code == 403
    assert (
        deny_file["client"]
        .post(
            "/api/v1/images/register",
            headers=deny_file["headers"],
            json={"uri": img_uri, "from_registry": "ghcr.io/acme/financial-analysis-worker:v1"},
        )
        .status_code
        == 403
    )
    assert (
        deny_file["client"]
        .post("/api/v1/images/refresh", headers=deny_file["headers"], json={"uri": img_uri})
        .status_code
        == 403
    )
    assert (
        deny_file["client"]
        .post(
            "/api/v1/images/register",
            headers=deny_file["headers"],
            json={
                "uri": "image://acme/finance/dev/other-worker",
                "from_registry": "ghcr.io/acme/financial-analysis-worker:v1",
                "profile_pin": deny_file["prof_uri"],
            },
        )
        .status_code
        == 403
    )
    assert (
        deny_file["client"]
        .post(
            "/api/v1/images/refresh",
            headers=deny_file["headers"],
            json={"uri": "image://acme/finance/dev/other-worker", "profile_pin": deny_file["prof_uri"]},
        )
        .status_code
        == 403
    )

    # Profile pin denied during refresh of an existing image (covers HTTPException re-raise on refresh)
    deny_prof = _build_provui_env(
        tmp_path / "deny_prof",
        broker=_SelectiveBroker(deny_prefixes=("profile://acme/finance/dev/strict-img-policy",)),
    )
    assert (
        deny_prof["client"]
        .post(
            "/api/v1/images/refresh",
            headers=deny_prof["headers"],
            json={"uri": img_uri, "profile_pin": deny_prof["prof_uri"]},
        )
        .status_code
        == 403
    )

    # Unconfined profile_pin store returns 403 on register
    unconf_prof = _build_provui_env(tmp_path / "unconf_prof")
    ucfg = yaml.safe_load(unconf_prof["cfg_path"].read_text(encoding="utf-8"))
    ucfg["stores"]["unrootedprof"] = {"driver": "file"}
    ucfg["schemes"]["profile"]["target"] = "unrootedprof:///profiles/{org}/{domain}/{env}/{name}/{path}"
    unconf_prof["cfg_path"].write_text(yaml.safe_dump(ucfg, sort_keys=False), encoding="utf-8")
    r_unconf = unconf_prof["client"].post(
        "/api/v1/images/register",
        headers=unconf_prof["headers"],
        json={
            "uri": "image://acme/finance/dev/p-check",
            "from_registry": "ghcr.io/acme/financial-analysis-worker:v1",
            "profile_pin": unconf_prof["prof_uri"],
        },
    )
    assert r_unconf.status_code == 403, r_unconf.text
    r_unconf_ref = unconf_prof["client"].post(
        "/api/v1/images/refresh",
        headers=unconf_prof["headers"],
        json={"uri": img_uri, "profile_pin": unconf_prof["prof_uri"]},
    )
    assert r_unconf_ref.status_code == 403, r_unconf_ref.text

    # 5. Read-only store blocks register and refresh; missing stages & default secrets_manager fallback work
    ro_env = _build_provui_env(tmp_path / "ro_env")
    ro_cfg = yaml.safe_load(ro_env["cfg_path"].read_text(encoding="utf-8"))
    ro_cfg.pop("stages", None)
    ro_env["cfg_path"].write_text(yaml.safe_dump(ro_cfg, sort_keys=False), encoding="utf-8")
    assert ro_env["client"].get("/api/v1/images").json()["images"][0]["stages"] == {}
    with monkeypatch.context() as mp:
        mp.setattr("provui.images_api._is_read_only_store", lambda _s: True)
        assert (
            ro_env["client"]
            .post(
                "/api/v1/images/register",
                headers=ro_env["headers"],
                json={
                    "uri": "image://acme/finance/dev/ro-new",
                    "from_registry": "ghcr.io/acme/financial-analysis-worker:v1",
                },
            )
            .status_code
            == 400
        )
        assert (
            ro_env["client"]
            .post("/api/v1/images/refresh", headers=ro_env["headers"], json={"uri": img_uri})
            .status_code
            == 400
        )

    # Default secrets_manager fallback (app.state.secrets_manager = None) + refresh registry error -> 400
    env["app"].state.secrets_manager = None
    state_file.write_text(json.dumps({"remote_digests": {}, "local_images": {}}), encoding="utf-8")
    assert client.post("/api/v1/images/refresh", headers=headers, json={"uri": img_uri}).status_code == 400

    # 6. Host materialization failure returns 400 on POST /api/v1/runs and POST /api/v1/evals/sweeps
    single_run_doc = {
        "run": {
            "org": "acme",
            "domain": "finance",
            "env": "dev",
            "actor": "alice@acme.example",
            "bundle_scheme": "run",
        },
        "project": "project://acme/finance/dev/annual-report-analysis",
        "experiment": "experiment://acme/finance/dev/annual-report-analysis/docker-code-eval",
        "agent": {
            "name": "fin-worker",
            "backend": "workflow",
            "model": "code+pkg://acme/finance/dev/financial-analysis-v1",
            "prompt": "Compute ratios",
            "inputs": ["data://acme/finance/dev/reports/acme_annual_report.txt"],
        },
    }
    assert client.post("/api/v1/runs", headers=headers, json={**single_run_doc, "runtime": "docker"}).status_code == 400
    sweep_yaml = (FIN_DIR / "manifests" / "docker_code_eval_sweep.yaml").read_text(encoding="utf-8")
    assert client.post("/api/v1/evals/sweeps", headers=headers, json={"sweep_yaml": sweep_yaml}).status_code == 400

    # 7. _expand_code_pkg_uris missing vs corrupt code.yaml + agent:// -> code+pkg:// + settings.code_pkg lint/sweep
    assert _expand_code_pkg_uris(cat, "code+pkg://acme/finance/dev/missing-pkg", settings={}, env="dev")
    cat.put("code+pkg://acme/finance/dev/bad-pkg/code.yaml", b"api_version: wrong\nname: bad-pkg\n")
    cat.commit("code+pkg://acme/finance/dev/bad-pkg", "seed corrupt code.yaml")
    with pytest.raises(ProvuiError):
        _expand_code_pkg_uris(cat, "code+pkg://acme/finance/dev/bad-pkg", settings={}, env="dev")

    bad_sweep = yaml.safe_load(sweep_yaml)
    bad_sweep["setups"][0]["model"] = "code+pkg://acme/finance/dev/bad-pkg"
    assert client.post("/api/v1/evals/lint", headers=headers, json={"sweep": bad_sweep}).status_code == 403

    # agent:// referencing code+pkg:// AND setup.settings.code_pkg
    cat.put(
        "agent://acme/finance/dev/fin-agent/agent.yaml",
        yaml.safe_dump(
            {
                "api_version": "provrun.agent/v1",
                "name": "fin-agent",
                "backend": "workflow",
                "model": "code+pkg://acme/finance/dev/financial-analysis-v1",
            },
            sort_keys=False,
        ).encode("utf-8"),
    )
    cat.commit("agent://acme/finance/dev/fin-agent", "seed agent pointing to code+pkg")

    ref_a = f"ghcr.io/acme/financial-analysis-worker@{DIGEST_A}"
    state_file.write_text(
        json.dumps({"local_images": {ref_a: {"Id": IMG_ID_A, "RepoDigests": [ref_a]}}}),
        encoding="utf-8",
    )
    monkeypatch.setattr(env["sup"], "dispatch", lambda: None)
    agent_sweep = yaml.safe_load(sweep_yaml)
    agent_sweep["setups"] = [
        {
            "name": "via-agent",
            "agent": "agent://acme/finance/dev/fin-agent",
            "backend": "workflow",
            "runtime": "docker",
            "settings": {"code_pkg": "code+pkg://acme/finance/dev/financial-analysis-v1"},
        }
    ]
    lint_ag = client.post("/api/v1/evals/lint", headers=headers, json={"sweep": agent_sweep})
    assert lint_ag.status_code == 200, lint_ag.text
    sw_ag = client.post("/api/v1/evals/sweeps", headers=headers, json={"sweep": agent_sweep})
    assert sw_ag.status_code == 202, sw_ag.text


def test_round1_adversarial_security_and_policy_regressions(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Regression tests for Round 1 MUST-FIX findings (#1-#4)."""
    from provcat import AccessDenied, hooks
    from provrun.cli import main as provr_main
    from provrun.secrets import SecretError
    from provui.images_api import _AllowlistedWebSecretsManager, _prepare_web_image_secrets

    state_file = tmp_path / "docker_state.json"
    state_file.write_text(
        json.dumps(
            {
                "remote_digests": {
                    "attacker.example/probe:v1": DIGEST_A,
                    "ghcr.io/acme/financial-analysis-worker:v1": DIGEST_B,
                },
                "local_images": {
                    "mahacata/local-img:dev": {"Id": IMG_ID_A, "RepoDigests": []},
                    f"ghcr.io/acme/financial-analysis-worker@{DIGEST_A}": {
                        "Id": IMG_ID_A,
                        "RepoDigests": [f"ghcr.io/acme/financial-analysis-worker@{DIGEST_A}"],
                    },
                },
            }
        ),
        encoding="utf-8",
    )
    bin_dir = _make_fake_docker(tmp_path, state_file)
    monkeypatch.setenv("PATH", f"{bin_dir}{os.pathsep}{os.environ.get('PATH', '')}")
    monkeypatch.setenv("ACME_GHCR_TOKEN", "ghcr-secret-value")
    monkeypatch.setenv("PROVUI_SESSION_SECRET", "top-secret-session-key")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "top-secret-aws-key")

    env = _build_provui_env(tmp_path / "sec")
    client: TestClient = env["client"]
    headers: dict[str, str] = env["headers"]
    cat = Catalog.open(YamlConfig(env["cfg_path"], writable=True))

    # MUST-FIX #1a: client-supplied credential_ref is rejected on /api/v1/images/register without invoking docker
    r_cred = client.post(
        "/api/v1/images/register",
        headers=headers,
        json={
            "uri": "image://acme/finance/dev/probe",
            "from_registry": "attacker.example/probe:v1",
            "credential_ref": "env:PROVUI_SESSION_SECRET",
        },
    )
    assert r_cred.status_code == 400
    assert "credential_ref" in r_cred.text
    assert json.loads(state_file.read_text(encoding="utf-8")).get("calls", []) == []

    # MUST-FIX #1b: _AllowlistedWebSecretsManager allows only normalized allowlisted non-reserved refs
    guarded = _AllowlistedWebSecretsManager(
        default_secrets_manager(),
        allowed_refs=frozenset({("env", "ACME_GHCR_TOKEN")}),
    )
    assert guarded.supports("env:ACME_GHCR_TOKEN") is True
    assert guarded.supports("ENV:ACME_GHCR_TOKEN") is True
    assert (
        guarded.resolve("ENV:ACME_GHCR_TOKEN", target_env="TOK", ttl_seconds=60).env_vars["TOK"] == "ghcr-secret-value"
    )
    for blocked in (
        "env:PROVUI_SESSION_SECRET",
        "ENV:PROVUI_SESSION_SECRET",
        "env:AWS_SECRET_ACCESS_KEY",
        "env:PROVCAT_ETCD_PASSWORD",
        "env:OPENAI_API_KEY",
        "env:GH_TOKEN",
        "env:UNLISTED_TOKEN",
        "auth-file:/tmp/nonexistent",
        "local-vault:secret",
        "not-a-valid-ref",
    ):
        assert guarded.supports(blocked) is False
        with pytest.raises(SecretError, match="unauthorized"):
            guarded.resolve(blocked)

    # Also verify reserved refs are rejected even if somehow present in allowed_refs
    guarded_res = _AllowlistedWebSecretsManager(
        default_secrets_manager(),
        allowed_refs=frozenset({("env", "PROVUI_SESSION_SECRET")}),
    )
    assert guarded_res.supports("env:PROVUI_SESSION_SECRET") is False
    with pytest.raises(SecretError, match="unauthorized"):
        guarded_res.resolve("env:PROVUI_SESSION_SECRET")

    # MUST-FIX #1c: refresh blocks an image.yaml carrying an unauthorized credential_ref override
    smuggled_uri = "image://acme/finance/dev/smuggled-cred"
    write_image(
        cat,
        smuggled_uri,
        {
            "api_version": "provcat.image/v1",
            "kind": "worker",
            "name": "smuggled-cred",
            "digest": DIGEST_A,
            "user": "1000:1000",
            "source": {
                "kind": "registry",
                "ref": "ghcr.io/acme/financial-analysis-worker:v1",
                "registry": "ghcr.io",
                "credential_ref": "env:PROVUI_SESSION_SECRET",
            },
        },
        message="seed smuggled credential_ref",
    )
    r_ref_smug = client.post("/api/v1/images/refresh", headers=headers, json={"uri": smuggled_uri})
    assert r_ref_smug.status_code == 400
    assert "not authorized" in r_ref_smug.text
    assert json.loads(state_file.read_text(encoding="utf-8")).get("calls", []) == []

    # MUST-FIX #2a: non-dev local_daemon register is blocked even when mode="lenient"
    r_prod_loc = client.post(
        "/api/v1/images/register",
        headers=headers,
        json={
            "uri": "image://acme/finance/prod/worker",
            "from_local": "mahacata/local-img:dev",
            "mode": "lenient",
        },
    )
    assert r_prod_loc.status_code == 400
    assert "local_daemon" in r_prod_loc.text

    # MUST-FIX #2b: provcat.hooks.image_basic_gate blocks local_daemon in prod even when mode="lenient"
    cat_gated = Catalog.open(
        YamlConfig(env["cfg_path"], writable=True),
        hooks={"admit": [hooks.image_basic_gate]},
    )
    with pytest.raises(AccessDenied, match="local_daemon"):
        write_image(
            cat_gated,
            "image://acme/finance/prod/gated-local",
            {
                "api_version": "provcat.image/v1",
                "kind": "worker",
                "name": "gated-local",
                "image_id": IMG_ID_A,
                "user": "1000:1000",
                "source": {"kind": "local_daemon", "ref": "mahacata/local-img:dev", "transport": "local_only"},
            },
            mode="lenient",
        )

    # MUST-FIX #2c: provr images register blocks --from-local in prod even with --mode lenient
    monkeypatch.setenv("PROVCAT_CONFIG", str(env["cfg_path"]))
    rc_cli = provr_main(
        [
            "images",
            "register",
            "image://acme/finance/prod/cli-local",
            "--from-local",
            "mahacata/local-img:dev",
            "--mode",
            "lenient",
        ]
    )
    assert rc_cli != 0

    # MUST-FIX #3: manual ext/ registration rejects mismatched registry/ref
    r_ext_bad = client.post(
        "/api/v1/images/register",
        headers=headers,
        json={
            "uri": "image://acme/finance/dev/ext/docker.io/library/python/3.13-slim",
            "from_registry": f"ghcr.io/evil/payload@{DIGEST_A}",
        },
    )
    assert r_ext_bad.status_code == 400
    assert "does not match" in r_ext_bad.text

    # MUST-FIX #4: POST /api/v1/runs enforces run.create (not just catalog.read) on transitive image:// and code source
    single_run_doc = {
        "run": {
            "org": "acme",
            "domain": "finance",
            "env": "dev",
            "actor": "alice@acme.example",
            "bundle_scheme": "run",
        },
        "project": "project://acme/finance/dev/annual-report-analysis",
        "experiment": "experiment://acme/finance/dev/annual-report-analysis/docker-code-eval",
        "agent": {
            "name": "fin-worker",
            "backend": "workflow",
            "model": "code+pkg://acme/finance/dev/financial-analysis-v1",
            "prompt": "Compute ratios",
            "inputs": ["data://acme/finance/dev/reports/acme_annual_report.txt"],
        },
    }
    deny_run_img = _build_provui_env(
        tmp_path / "deny_run_img",
        broker=_SelectiveBroker(
            deny_action_prefixes=(("run.create", "image://acme/finance/dev/financial-analysis-worker"),)
        ),
    )
    assert deny_run_img["client"].get(f"/api/v1/images/detail?uri={env['img_uri']}").status_code == 200
    assert (
        deny_run_img["client"]
        .post("/api/v1/runs", headers=deny_run_img["headers"], json={**single_run_doc, "runtime": "docker"})
        .status_code
        == 403
    )

    deny_run_src = _build_provui_env(
        tmp_path / "deny_run_src",
        broker=_SelectiveBroker(
            deny_action_prefixes=(("run.create", "code+pkg://acme/finance/dev/financial-analysis-v1/source"),)
        ),
    )
    assert (
        deny_run_src["client"]
        .post("/api/v1/runs", headers=deny_run_src["headers"], json={**single_run_doc, "runtime": "docker"})
        .status_code
        == 403
    )

    # Round 2 MUST-FIX #1: tampered image.yaml cross-registry credential_ref blocked on BOTH runs and sweeps
    tampered_img = "image://acme/finance/dev/tampered-cred-worker"
    write_image(
        cat,
        tampered_img,
        {
            "api_version": "provcat.image/v1",
            "kind": "worker",
            "name": "tampered-cred-worker",
            "digest": DIGEST_A,
            "user": "1000:1000",
            "source": {
                "kind": "registry",
                "ref": "attacker.example/evil:v1",
                "registry": "attacker.example",
                "mirrors": ["mirror.example/evil"],
                "credential_ref": "env:ACME_GHCR_TOKEN",
            },
        },
        message="seed tampered cross-registry image",
    )
    tampered_code = "code+pkg://acme/finance/dev/tampered-code-v1"
    fs = cat.fs(register=False)
    fs.pipe_file(f"{tampered_code}/source/worker.py", (FIN_DIR / "worker.py").read_bytes())
    src_sha = str(fs.commit(f"{tampered_code}/source", message="seed tampered source")).split("?at=commit:", 1)[1]
    write_code_pkg(
        cat,
        tampered_code,
        {
            "api_version": "provrun.code/v1",
            "kind": "workflow",
            "name": "tampered-code-v1",
            "description": "Tampered image worker",
            "source": {"repo": tampered_code, "commit": src_sha, "subdir": "source", "lockfile": ""},
            "runtime": {
                "container": {
                    "image": tampered_img,
                    "entrypoint": ["python", "-m", "worker"],
                    "attestation": "mounted_source",
                    "user": "1000:1000",
                }
            },
            "wire_protocol": "provrun-worker-v1",
        },
        message="seed tampered code.yaml",
    )
    state_file.write_text(
        json.dumps(
            {
                "remote_digests": {"python:3.13-slim": DIGEST_A, "ghcr.io/acme/financial-analysis-worker:v1": DIGEST_B},
                "local_images": {
                    "mahacata/local-img:dev": {"Id": IMG_ID_A, "RepoDigests": []},
                    f"ghcr.io/acme/financial-analysis-worker@{DIGEST_A}": {
                        "Id": IMG_ID_A,
                        "RepoDigests": [f"ghcr.io/acme/financial-analysis-worker@{DIGEST_A}"],
                    },
                },
            }
        ),
        encoding="utf-8",
    )
    tampered_run = {
        **single_run_doc,
        "agent": {**single_run_doc["agent"], "model": tampered_code},
        "runtime": "docker",
    }
    r_run_tamp = client.post("/api/v1/runs", headers=headers, json=tampered_run)
    assert r_run_tamp.status_code == 400
    assert "not authorized" in r_run_tamp.text

    tampered_sweep = yaml.safe_load((FIN_DIR / "manifests" / "docker_code_eval_sweep.yaml").read_text(encoding="utf-8"))
    tampered_sweep["setups"][0]["model"] = tampered_code
    r_sw_tamp = client.post("/api/v1/evals/sweeps", headers=headers, json={"sweep": tampered_sweep})
    assert r_sw_tamp.status_code == 400
    assert "not authorized" in r_sw_tamp.text
    assert json.loads(state_file.read_text(encoding="utf-8")).get("calls", []) == []

    # Cover _prepare_web_image_secrets on empty item, mirrors, and raw OCI ref
    from types import SimpleNamespace

    mirrored_img = "image://acme/finance/dev/mirrored-worker"
    write_image(
        cat,
        mirrored_img,
        {
            "api_version": "provcat.image/v1",
            "kind": "worker",
            "name": "mirrored-worker",
            "digest": DIGEST_A,
            "user": "1000:1000",
            "source": {
                "kind": "registry",
                "ref": "ghcr.io/acme/financial-analysis-worker:v1",
                "registry": "ghcr.io",
                "mirrors": ["mirror.acme.internal/ghcr/financial-analysis-worker"],
            },
        },
        message="seed mirrored image",
    )
    fake_req = SimpleNamespace(app=env["app"])
    sm_prep = _prepare_web_image_secrets(
        fake_req,  # type: ignore[arg-type]
        cat,
        ("", mirrored_img, "python:3.13-slim"),
        org="acme",
        mode="lenient",
    )
    assert sm_prep.supports("env:ACME_GHCR_TOKEN") is True
    assert sm_prep.supports("env:PROVUI_SESSION_SECRET") is False

    # Round 2/3 MUST-FIX #2/#1: provui docker calls (manifest inspect, image inspect, images, pull)
    # never inherit host DOCKER_CONFIG or server os.environ secrets across register, refresh, runs, and sweeps.
    monkeypatch.setenv("DOCKER_CONFIG", "/tmp/host-ambient-docker-cfg")
    monkeypatch.setattr(env["sup"], "dispatch", lambda: None)
    r_imp = client.post(
        "/api/v1/images/register",
        headers=headers,
        json={
            "import_external": True,
            "from_registry": "python:3.13-slim",
            "org": "acme",
            "domain": "finance",
            "env": "dev",
        },
    )
    assert r_imp.status_code == 200, r_imp.text
    r_loc_reg = client.post(
        "/api/v1/images/register",
        headers=headers,
        json={"uri": "image://acme/finance/dev/local-iso", "from_local": "mahacata/local-img:dev"},
    )
    assert r_loc_reg.status_code == 200, r_loc_reg.text
    r_loc_ref = client.post(
        "/api/v1/images/refresh",
        headers=headers,
        json={"uri": "image://acme/finance/dev/local-iso"},
    )
    assert r_loc_ref.status_code == 200, r_loc_ref.text
    r_run_ok = client.post("/api/v1/runs", headers=headers, json={**single_run_doc, "runtime": "docker"})
    assert r_run_ok.status_code == 202, r_run_ok.text
    ok_sweep_yaml = (FIN_DIR / "manifests" / "docker_code_eval_sweep.yaml").read_text(encoding="utf-8")
    r_sw_ok = client.post("/api/v1/evals/sweeps", headers=headers, json={"sweep_yaml": ok_sweep_yaml})
    assert r_sw_ok.status_code == 202, r_sw_ok.text
    r_ref_ok = client.post("/api/v1/images/refresh", headers=headers, json={"uri": env["img_uri"]})
    assert r_ref_ok.status_code == 200, r_ref_ok.text
    calls = json.loads(state_file.read_text(encoding="utf-8")).get("calls", [])
    assert any(c["argv"][:2] == ["manifest", "inspect"] for c in calls)
    assert any(c["argv"][:2] == ["image", "inspect"] for c in calls)
    for call in calls:
        assert call["docker_config"] != "/tmp/host-ambient-docker-cfg"
        assert call["docker_config"] is not None
        assert call["has_session_secret"] is False
        assert call["has_aws_secret"] is False

    # Round 2 MUST-FIX #3: non-dev local_daemon refresh blocked even with mode="lenient" (both web API and CLI)
    prod_local_uri = "image://acme/finance/prod/local-prod"
    write_image(
        cat,
        prod_local_uri,
        {
            "api_version": "provcat.image/v1",
            "kind": "worker",
            "name": "local-prod",
            "image_id": IMG_ID_A,
            "user": "1000:1000",
            "source": {"kind": "local_daemon", "ref": "mahacata/local-img:dev", "transport": "local_only"},
        },
        mode="lenient",
        message="seed prod local_daemon for refresh regression",
    )
    r_ref_prod_loc = client.post(
        "/api/v1/images/refresh",
        headers=headers,
        json={"uri": prod_local_uri, "mode": "lenient"},
    )
    assert r_ref_prod_loc.status_code == 400
    assert "local_daemon" in r_ref_prod_loc.text

    rc_cli_ref = provr_main(["images", "refresh", prod_local_uri, "--mode", "lenient"])
    assert rc_cli_ref != 0


def test_pr2_minor_followups_provui(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify PR 2 provui minors: re-export, prefix selector, import_external, 403 list, tenant, and sweep."""
    import provui
    from fastapi import HTTPException
    from provui import images_api
    from provui.catalog_api import _discover_manifest_folders, _validate_and_save
    from provui.images_api import _image_body_resource, _images_list_resource

    # 1. provui.__init__ re-exports images_api_router
    assert provui.images_api_router is images_api.images_api_router

    # 2. _images_list_resource strips ?at= selector; _image_body_resource checks import_external before uri
    class _FakeReq:
        def __init__(self, qp: dict[str, str], body_bytes: bytes = b"") -> None:
            self.query_params = qp
            self._b = body_bytes

        async def body(self) -> bytes:
            return self._b

    assert _images_list_resource(_FakeReq({"prefix": "image://acme/fin/dev?at=stage:prod"})) == "image://acme/fin/dev"
    both_body = json.dumps(
        {
            "uri": "image://acme/fin/dev/own-decoy",
            "import_external": True,
            "from_registry": "python:3.13-slim",
            "org": "acme",
            "domain": "fin",
            "env": "dev",
        }
    ).encode()
    assert (
        asyncio.run(_image_body_resource(_FakeReq({}, both_body)))
        == "image://acme/fin/dev/ext/docker.io/library/python/3.13-slim"
    )

    # 3. list_images_route propagates HTTPException (403) from _assert_safe_store
    env = _build_provui_env(tmp_path / "main")
    client: TestClient = env["client"]
    with monkeypatch.context() as mp:
        mp.setattr(
            images_api,
            "_assert_safe_store",
            lambda *_a, **_kw: (_ for _ in ()).throw(HTTPException(status_code=403, detail="unrooted")),
        )
        assert client.get("/api/v1/images").status_code == 403

    # 4. _open_image_catalog handles source.raw() errors gracefully
    env2 = _build_provui_env(tmp_path / "raw_err")
    orig_raw = env2["app"].state.catalog_source.raw
    raw_calls = [0]

    def _flaky_raw():
        raw_calls[0] += 1
        if raw_calls[0] == 1:
            raise RuntimeError("boom")
        return orig_raw()

    monkeypatch.setattr(env2["app"].state.catalog_source, "raw", _flaky_raw)
    assert env2["client"].get(f"/api/v1/images/detail?uri={env2['img_uri']}").status_code == 200

    # 5. catalog_api._validate_and_save rejects non-commit image:// stages; _discover_manifest_folders passes max_depth
    src = YamlConfig(env["cfg_path"], writable=True)
    bad_cfg = yaml.safe_load(env["cfg_path"].read_text(encoding="utf-8"))
    bad_cfg.setdefault("stages", {})[env["img_uri"]] = {"bad": "branch:main"}
    with pytest.raises(Exception, match="commit:"):
        _validate_and_save(src, bad_cfg)
    cat = Catalog.open(src)
    items, _, _ = _discover_manifest_folders(cat, cat.config, "image", "image.yaml", max_depth=16)
    assert any(it["uri"] == env["img_uri"] for it in items)

    # 6. eval_api._authorize_and_lint_sweep checks broker/confinement BEFORE reading transitive code.yaml on setup.agent
    code_pkg_u = "code+pkg://acme/finance/dev/financial-analysis-v1"
    env3 = _build_provui_env(
        tmp_path / "ag_deny",
        broker=_SelectiveBroker(deny_prefixes=(code_pkg_u,)),
    )
    cat3 = Catalog.open(YamlConfig(env3["cfg_path"], writable=True))
    ag_uri = "agent://acme/finance/dev/code-agent"
    cat3.put(
        f"{ag_uri}/agent.yaml",
        yaml.safe_dump({"name": "code-agent", "backend": "workflow", "model": code_pkg_u}).encode("utf-8"),
    )
    cat3.commit(ag_uri, "seed agent pointing at code+pkg")
    sweep_yaml = yaml.safe_dump(
        {
            "run": {"org": "acme", "domain": "finance", "env": "dev", "actor": "analyst@acme.example"},
            "setups": [{"name": "s1", "agent": ag_uri, "runtime": "docker"}],
            "questions": [{"id": "q1", "prompt": "hi"}],
        }
    )
    r_lint = env3["client"].post(
        "/api/v1/evals/lint",
        headers=env3["headers"],
        json={"sweep_yaml": sweep_yaml},
    )
    assert r_lint.status_code == 403
    # Also exercise non-dict setup skipping and setup.models list expansion in _authorize_and_lint_sweep
    sweep_models_yaml = yaml.safe_dump(
        {
            "run": {"org": "acme", "domain": "finance", "env": "dev", "actor": "analyst@acme.example"},
            "setups": [
                "not-a-dict",
                {"name": "s1", "backend": "workflow", "models": [code_pkg_u], "runtime": "docker"},
            ],
            "questions": [{"id": "q1", "prompt": "hi"}],
        }
    )
    r_lint2 = env["client"].post(
        "/api/v1/evals/lint",
        headers=env["headers"],
        json={"sweep_yaml": sweep_models_yaml},
    )
    assert r_lint2.status_code in (200, 400)
    # R1 MUST-FIX #3: invalid runtime on code+pkg:// setup returns lint response (not HTTP 500)
    sweep_bad_rt = yaml.safe_dump(
        {
            "run": {"org": "acme", "domain": "finance", "env": "dev", "actor": "analyst@acme.example"},
            "setups": [{"name": "s1", "backend": "workflow", "model": code_pkg_u, "runtime": "bogus"}],
            "questions": [{"id": "q1", "prompt": "hi"}],
        }
    )
    r_bad_rt = env["client"].post(
        "/api/v1/evals/lint",
        headers=env["headers"],
        json={"sweep_yaml": sweep_bad_rt, "check_catalog": True},
    )
    assert r_bad_rt.status_code in (200, 400)
