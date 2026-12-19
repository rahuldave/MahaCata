"""Unit and integration tests for ImageResolver, ephemeral DOCKER_CONFIG, admission hooks, and container runtime."""

from __future__ import annotations

import asyncio
import base64
import json
import os
import stat
import subprocess
import sys
import textwrap
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from provcat import (
    AccessDenied as ProvcatAccessDenied,
    Catalog,
    Hooks,
    ImageAttestation,
    ImageManifest,
    ImageSource,
    image_basic_gate,
    read_image,
    write_image,
)
from provevi import SqliteStore, compile_profile_policy
from provrun import (
    AgentSpec,
    ChainedSecretsManager,
    CodeManifest,
    CodeSource,
    ContainerRuntime,
    DagRunExecutor,
    ExecutionPlan,
    Grant,
    ImageResolver,
    LocalDockerOrchestrator,
    LocalEnvSecretsManager,
    ProvrunError,
    ResolvedImageContext,
    ResourceBroker,
    RunFile,
    RunSettingError,
    RunSettings,
    RuntimeConfig,
    SecretError,
    SecretLease,
    StubBroker,
    SweepSpec,
    WorkflowBackend,
    build_docker_run_command,
    ephemeral_docker_config,
    extract_credentials_from_lease,
    image_attestation_gate,
    image_registry_gate,
    map_ref_to_mirror,
    probe_docker,
    read_events,
    resolve_container_runtime,
    resolve_registry_host,
    run_agent,
    run_container_worker,
    run_sweep,
    verify_container_attestation,
    write_code_pkg,
)
from provrun.access import RunScope
from provrun.image_resolver import (
    DOCKER_HUB_AUTH_KEYS,
    _sanitized_host_env,
    _write_docker_config_atomic,
)
from provrun.orchestrator_worker import run_worker_payload
from provrun.runner import preflight_isolated_run, preflight_isolated_sweep
from provrun.worker_protocol import WorkerRequest

DIGEST_A = "sha256:" + "a" * 64
DIGEST_B = "sha256:" + "b" * 64
IMG_ID_1 = "sha256:" + "1" * 64
IMG_ID_2 = "sha256:" + "2" * 64


def _make_catalog(tmp_path: Path, *, extra_yaml: str = "") -> tuple[Catalog, Path]:
    root = tmp_path / "cat"
    root.mkdir(parents=True, exist_ok=True)
    cfg = tmp_path / "provcat.yaml"
    cfg.write_text(
        "stores:\n"
        "  local:\n"
        "    driver: file\n"
        f"    root: {root}\n"
        "    versioned: true\n"
        "schemes:\n"
        "  image:\n"
        "    parts: [org, domain, env]\n"
        "    rest: path\n"
        "    pass_selector: true\n"
        "    target: local:///images/{org}/{domain}/{env}/{path}\n"
        "  code+pkg:\n"
        "    parts: [org, domain, env]\n"
        "    rest: path\n"
        "    pass_selector: true\n"
        "    target: local:///code/{org}/{domain}/{env}/{path}\n"
        "  code:\n"
        "    parts: [org, domain, env]\n"
        "    rest: path\n"
        "    pass_selector: true\n"
        "    target: local:///repos/{org}/{domain}/{env}/{path}\n"
        "  data:\n"
        "    parts: [org, domain, env]\n"
        "    rest: path\n"
        "    pass_selector: true\n"
        "    target: local:///data/{org}/{domain}/{env}/{path}\n"
        "  profile:\n"
        "    parts: [org, domain, env]\n"
        "    rest: path\n"
        "    pass_selector: true\n"
        "    target: local:///profiles/{org}/{domain}/{env}/{path}\n" + extra_yaml,
        encoding="utf-8",
    )
    return Catalog.open(str(cfg), hooks=Hooks({"admit": [image_basic_gate]})), cfg


def _seed_code_source(cat: Catalog, repo_uri: str, _tmp_path: Path) -> str:
    cat.put(f"{repo_uri}/worker.py", b"print('ok')\n")
    cat.put(f"{repo_uri}/pyproject.toml", b"[project]\nname='w'\nversion='0.1.0'\n")
    pinned = cat.commit(repo_uri, message="seed worker source")
    assert "?at=commit:" in str(pinned)
    return str(pinned).split("?at=commit:", 1)[1]


def _write_fake_executable(path: Path, script: str) -> str:
    path.write_text(f"#!{sys.executable}\n{textwrap.dedent(script)}", encoding="utf-8")
    path.chmod(0o755)
    return str(path)


# ---------------------------------------------------------------------------
# 1. SecretsManager.revoke() & ephemeral_docker_config & credentials
# ---------------------------------------------------------------------------


def test_secrets_manager_revoke_cleans_temp_auth_dir_and_chains(tmp_path: Path) -> None:
    """SecretsManager.revoke() deletes registered temp auth dirs and ChainedSecretsManager delegates."""
    sm = LocalEnvSecretsManager(environ={"DOCKER_HUB_TOKEN": "hubuser:hubpass"})
    chain = ChainedSecretsManager([sm])
    lease = chain.resolve("env:DOCKER_HUB_TOKEN")
    assert not chain.is_revoked(lease)

    auth_dir = tmp_path / "mc-auth-dir"
    auth_dir.mkdir(mode=0o700)
    (auth_dir / "config.json").write_text('{"auths":{}}', encoding="utf-8")
    chain.register_temp_path(lease.lease_id, auth_dir)

    # Also test symlink guard: symlinked path is unlinked (not followed into target dir).
    real_dir = tmp_path / "real-target"
    real_dir.mkdir()
    (real_dir / "keep.txt").write_text("keep", encoding="utf-8")
    sym_path = tmp_path / "sym-auth"
    sym_path.symlink_to(real_dir)
    chain.register_temp_path(lease.lease_id, sym_path)

    # Plain file cleanup path too.
    plain_file = tmp_path / "temp-token.txt"
    plain_file.write_text("secret", encoding="utf-8")
    chain.register_temp_path(lease.lease_id, plain_file)

    chain.revoke(lease)
    assert chain.is_revoked(lease)
    assert sm.is_revoked(lease)
    assert not auth_dir.exists()
    assert not sym_path.exists()
    assert not plain_file.exists()
    assert (real_dir / "keep.txt").exists()


def test_ephemeral_docker_config_permissions_keys_and_cleanup(tmp_path: Path) -> None:
    """ephemeral_docker_config creates 0o700/0o600 config.json with Docker Hub or custom keys and cleans up."""
    sm = LocalEnvSecretsManager(environ={"HUB_CRED": "alice:secret123"})
    lease = sm.resolve("env:HUB_CRED")

    with ephemeral_docker_config(
        registry_host="docker.io",
        credentials=("alice", "secret123"),
        secrets_manager=sm,
        lease_id=lease.lease_id,
    ) as cfg_dir:
        assert cfg_dir.is_dir()
        assert stat.S_IMODE(cfg_dir.stat().st_mode) == 0o700
        cfg_file = cfg_dir / "config.json"
        assert stat.S_IMODE(cfg_file.stat().st_mode) == 0o600
        doc = json.loads(cfg_file.read_text(encoding="utf-8"))
        expected_b64 = base64.b64encode(b"alice:secret123").decode("ascii")
        for key in DOCKER_HUB_AUTH_KEYS:
            assert doc["auths"][key]["auth"] == expected_b64
        saved_dir = cfg_dir
    assert not saved_dir.exists()

    # Non-hub custom host and empty mirror config.
    with ephemeral_docker_config(registry_host="localhost:5000", credentials=("u", "p")) as custom_dir:
        doc = json.loads((custom_dir / "config.json").read_text(encoding="utf-8"))
        assert list(doc["auths"].keys()) == ["localhost:5000"]

    with ephemeral_docker_config(registry_host=None, credentials=None) as empty_dir:
        doc = json.loads((empty_dir / "config.json").read_text(encoding="utf-8"))
        assert doc == {"auths": {}}

    # Symlink refusal on atomic writer.
    real_d = tmp_path / "real"
    real_d.mkdir()
    sym_d = tmp_path / "sym"
    sym_d.symlink_to(real_d)
    with pytest.raises(ProvrunError, match="symlink"):
        _write_docker_config_atomic(sym_d, {"auths": {}})
    (real_d / "config.json").symlink_to(tmp_path / "nowhere")
    with pytest.raises(ProvrunError, match="symlink"):
        _write_docker_config_atomic(real_d, {"auths": {}})


def test_extract_credentials_and_mirror_mapping(tmp_path: Path) -> None:
    """Credential extraction handles JSON, user:pass, default_username, ghcr.io, auth-file, and errors."""
    # JSON format
    l_json = SecretLease("l1", "env:X", env_vars={"X": '{"username":"u1","password":"p1"}'})
    assert extract_credentials_from_lease(l_json) == ("u1", "p1")

    l_bad_json = SecretLease("l2", "env:X", env_vars={"X": '{"username":"only"}'})
    with pytest.raises(SecretError, match="JSON registry secret"):
        extract_credentials_from_lease(l_bad_json)

    # default_username + raw token
    l_raw = SecretLease("l3", "env:X", env_vars={"X": "tok123"})
    assert extract_credentials_from_lease(l_raw, default_username="ci-bot") == ("ci-bot", "tok123")
    assert extract_credentials_from_lease(l_raw, registry_host="ghcr.io") == ("x-access-token", "tok123")
    with pytest.raises(SecretError, match="needs a username"):
        extract_credentials_from_lease(l_raw, registry_host="docker.io")

    # user:pass format
    l_up = SecretLease("l4", "env:X", env_vars={"X": "bob:pw:with:colons"})
    assert extract_credentials_from_lease(l_up) == ("bob", "pw:with:colons")

    # auth-file mount_paths
    tok_file = tmp_path / "auth.txt"
    tok_file.write_text("fileuser:filepass\n", encoding="utf-8")
    l_mount = SecretLease("l5", "auth-file:x", mount_paths=((tok_file, "/unused"),))
    assert extract_credentials_from_lease(l_mount) == ("fileuser", "filepass")

    l_bad_mount = SecretLease("l6", "auth-file:x", mount_paths=((tmp_path / "missing", "/unused"),))
    with pytest.raises(SecretError, match="cannot read auth-file"):
        extract_credentials_from_lease(l_bad_mount)

    l_empty = SecretLease("l7", "env:EMPTY")
    with pytest.raises(SecretError, match="carries no secret"):
        extract_credentials_from_lease(l_empty)

    # resolve_registry_host & map_ref_to_mirror
    assert resolve_registry_host("python:3.13-slim") == "docker.io"
    assert resolve_registry_host("index.docker.io/library/python:3.13-slim") == "docker.io"
    assert resolve_registry_host("myorg/myimg:v1") == "docker.io"
    assert resolve_registry_host("ghcr.io/acme/worker:v2") == "ghcr.io"
    assert resolve_registry_host("localhost:5000/app:latest") == "localhost:5000"

    assert (
        map_ref_to_mirror("docker.io/library/python:3.13-slim", "mirror.gcr.io", digest=DIGEST_A)
        == f"mirror.gcr.io/library/python@{DIGEST_A}"
    )
    assert (
        map_ref_to_mirror(
            "docker.io/library/python:3.13-slim",
            "mirror.gcr.io/library/python:3.13-slim",
            digest=DIGEST_A,
        )
        == f"mirror.gcr.io/library/python@{DIGEST_A}"
    )
    assert map_ref_to_mirror("python:3.13-slim", "mirror.gcr.io") == "mirror.gcr.io/library/python"
    with pytest.raises(RunSettingError, match="mirror entry"):
        map_ref_to_mirror("python:3.13-slim", "   ")

    # _sanitized_host_env strips unrelated ambient secrets when ambient_credentials_allowed=False
    env_clean = _sanitized_host_env(tmp_path, ambient_credentials_allowed=False, base_env={"SECRET_KEY": "nope"})
    assert "SECRET_KEY" not in env_clean
    assert env_clean["DOCKER_CONFIG"] == str(tmp_path)
    env_amb = _sanitized_host_env(None, ambient_credentials_allowed=True, base_env={"KEEP": "1"})
    assert env_amb["KEEP"] == "1"


# ---------------------------------------------------------------------------
# 2. ImageResolver (auto_register, ensure_image, mirror fallback, cosign/slsa)
# ---------------------------------------------------------------------------


def test_image_resolver_mirror_fallback_no_hub_cred_leak_and_cosign(tmp_path: Path) -> None:
    """Mirror receives empty DOCKER_CONFIG; canonical pull uses Hub creds; cosign & slsa verify cleanly."""
    cat, _ = _make_catalog(
        tmp_path,
        extra_yaml=(
            "registries:\n"
            "  docker.io:\n"
            "    username: hubuser\n"
            "    credential_ref: env:TEST_HUB_TOKEN\n"
            "    mirrors:\n"
            "      - mirror.gcr.io\n"
        ),
    )
    manifest_in = ImageManifest(
        kind="worker",
        name="python",
        digest=DIGEST_A,
        user="1000:1000",
        source=ImageSource(kind="registry", ref="docker.io/library/python:3.13-slim", registry="docker.io"),
        attestation=ImageAttestation(
            kind="slsa",
            issuer="https://token.actions.githubusercontent.com",
            subject="https://github.com/acme/.*",
        ),
    )
    pinned, _ = write_image(cat, "image://acme/fin/prod/python", manifest_in)
    img_manifest = read_image(cat, pinned, mode="strict")

    log_file = tmp_path / "docker_calls.jsonl"
    state_file = tmp_path / "pulled.txt"
    fake_docker = _write_fake_executable(
        tmp_path / "fake-docker",
        f"""
        import json, os, sys
        from pathlib import Path

        args = sys.argv[1:]
        log = Path({str(log_file)!r})
        state = Path({str(state_file)!r})
        cfg_dir = os.environ.get("DOCKER_CONFIG", "")
        cfg_json = None
        if cfg_dir and (Path(cfg_dir) / "config.json").is_file():
            cfg_json = json.loads((Path(cfg_dir) / "config.json").read_text())
        with log.open("a") as fh:
            fh.write(json.dumps({{"args": args, "cfg": cfg_json}}) + "\\n")

        if args[:2] == ["image", "inspect"]:
            ref = args[2]
            if state.exists() and ref in state.read_text().splitlines():
                print(json.dumps([{{"Id": {IMG_ID_1!r}, "RepoDigests": [ref]}}]))
                sys.exit(0)
            sys.exit(1)
        if args[:1] == ["images"]:
            print("")
            sys.exit(0)
        if args[:2] == ["pull", "-q"]:
            ref = args[2]
            if ref.startswith("mirror.gcr.io/"):
                # Simulate mirror failure to verify fallback to canonical with Hub creds.
                sys.stderr.write("mirror unavailable\\n")
                sys.exit(1)
            with state.open("a") as fh:
                fh.write(ref + "\\n")
            sys.exit(0)
        sys.exit(0)
        """,
    )
    fake_cosign = _write_fake_executable(
        tmp_path / "fake-cosign",
        """
        import base64, json, os, sys
        args = sys.argv[1:]
        assert args[0] == "verify-attestation"
        assert "--certificate-oidc-issuer" in args
        assert "--certificate-identity-regexp" in args
        payload = base64.b64encode(json.dumps({"commit": "deadbeef1234"}).encode()).decode()
        print(json.dumps({"payload": payload}))
        sys.exit(0)
        """,
    )

    sm = LocalEnvSecretsManager(environ={"TEST_HUB_TOKEN": "s3cr3t"})
    lease = sm.resolve("env:TEST_HUB_TOKEN")
    grant = Grant("g1", img_manifest.uri, "pinned_read", "grant", "ok", None, "test", lease_id=lease.lease_id)
    pol = compile_profile_policy(
        {
            "execution": {
                "allowed_images": ["image://acme/fin/prod/*"],
                "allowed_image_registries": ["docker.io/library", "mirror.gcr.io/library"],
            }
        }
    )

    resolver = ImageResolver(docker_bin=fake_docker, cosign_bin=fake_cosign)
    ctx_img = resolver.ensure_image(
        grant,
        img_manifest,
        lease,
        catalog=cat,
        env="prod",
        secrets_manager=sm,
        policy=pol,
        mode="strict",
        expected_source_commit="deadbeef1234",
    )
    assert ctx_img.image_id == IMG_ID_1
    assert ctx_img.image_digest == DIGEST_A
    assert ctx_img.image_resolved_ref == f"docker.io/library/python@{DIGEST_A}"
    assert ctx_img.attestation_verified is True
    assert ctx_img.registry_lease_id == lease.lease_id
    # Lease must be revoked immediately after ensure_image returns!
    assert sm.is_revoked(lease)

    # Verify mirror pull received empty auths (NO Hub credentials leaked), while canonical pull received Hub creds!
    calls = [json.loads(line) for line in log_file.read_text(encoding="utf-8").splitlines()]
    pull_calls = [c for c in calls if c["args"][:2] == ["pull", "-q"]]
    assert len(pull_calls) == 2
    assert pull_calls[0]["args"][2].startswith("mirror.gcr.io/")
    assert pull_calls[0]["cfg"] == {"auths": {}}
    assert pull_calls[1]["args"][2].startswith("docker.io/")
    assert "https://index.docker.io/v1/" in pull_calls[1]["cfg"]["auths"]

    # Round-trip serialization and evidence field projections.
    rt = ResolvedImageContext.from_dict(ctx_img.to_dict())
    assert rt == ctx_img
    rc_fields = ctx_img.run_created_fields()
    assert rc_fields["image_digest"] == DIGEST_A
    assert rc_fields["image_source_kind"] == "registry"
    assert rc_fields["admission_checks"]
    sb_fields = ctx_img.sandbox_started_fields()
    assert sb_fields["image_id"] == IMG_ID_1
    assert sb_fields["registry_lease_id"] == lease.lease_id


def test_image_resolver_mirror_success_digest_mismatch_local_daemon_and_auto_register(tmp_path: Path) -> None:
    """Cover mirror hit, digest mismatch rejection, local_daemon checks, and auto_register_external_image."""
    cat, _ = _make_catalog(tmp_path)
    # 1. Mirror succeeds directly with matching RepoDigest
    m_in = ImageManifest(
        kind="base",
        name="py",
        digest=DIGEST_A,
        source=ImageSource(
            kind="registry",
            ref="docker.io/library/python:3.13-slim",
            registry="docker.io",
            mirrors=("mirror.gcr.io/library/python:3.13-slim",),
        ),
    )
    pin, _ = write_image(cat, "image://acme/fin/dev/py", m_in)
    img_m = read_image(cat, pin, mode="lenient")

    docker_mirror_ok = _write_fake_executable(
        tmp_path / "docker-mirror-ok",
        f"""
        import json, sys
        args = sys.argv[1:]
        state = {str(tmp_path / "mirror_pulled.flag")!r}
        if args[:2] == ["image", "inspect"]:
            if __import__("pathlib").Path(state).exists() and args[2].startswith("mirror.gcr.io/"):
                print(json.dumps([{{"Id": {IMG_ID_2!r}, "RepoDigests": [args[2]]}}]))
                sys.exit(0)
            sys.exit(1)
        if args[:2] == ["pull", "-q"]:
            __import__("pathlib").Path(state).write_text("ok")
            sys.exit(0)
        if args[:1] == ["images"]:
            print("")
            sys.exit(0)
        """,
    )
    grant = Grant("g", img_m.uri, "pinned_read", "grant", "ok", None, "test")
    res = ImageResolver(docker_bin=docker_mirror_ok).ensure_image(grant, img_m, None, catalog=cat, mode="lenient")
    assert res.image_resolved_ref == f"mirror.gcr.io/library/python@{DIGEST_A}"
    assert res.image_id == IMG_ID_2

    # 2. Canonical digest mismatch fails closed
    docker_bad_digest = _write_fake_executable(
        tmp_path / "docker-bad-digest",
        f"""
        import json, sys
        args = sys.argv[1:]
        if args[:2] == ["image", "inspect"]:
            if args[2].startswith("docker.io/"):
                print(json.dumps([{{"Id": {IMG_ID_1!r}, "RepoDigests": ["docker.io/library/python@{DIGEST_B}"]}}]))
                sys.exit(0)
            sys.exit(1)
        if args[:2] == ["pull", "-q"]:
            sys.exit(0)
        if args[:1] == ["images"]:
            print("")
            sys.exit(0)
        """,
    )
    m_no_mirror = ImageManifest(
        kind="base",
        name="py2",
        digest=DIGEST_A,
        source=ImageSource(kind="registry", ref="docker.io/library/python:3.13-slim", registry="docker.io"),
    )
    pin2, _ = write_image(cat, "image://acme/fin/dev/py2", m_no_mirror)
    img_m2 = read_image(cat, pin2, mode="lenient")
    with pytest.raises(ProvrunError, match="digest mismatch"):
        ImageResolver(docker_bin=docker_bad_digest).ensure_image(grant, img_m2, None, catalog=cat, mode="lenient")

    # 3. local_daemon: rejected in strict, ID mismatch rejected in lenient, match succeeds
    local_m = ImageManifest(
        kind="worker",
        name="devimg",
        image_id=IMG_ID_1,
        source=ImageSource(kind="local_daemon", ref="local/devimg:v1"),
    )
    lpin, _ = write_image(cat, "image://acme/fin/dev/devimg", local_m)
    l_manifest = read_image(cat, lpin, mode="lenient")
    docker_local = _write_fake_executable(
        tmp_path / "docker-local",
        f"""
        import json, sys
        if sys.argv[1:3] == ["image", "inspect"]:
            print(json.dumps([{{"Id": {IMG_ID_1!r}}}]))
            sys.exit(0)
        """,
    )
    with pytest.raises(RunSettingError, match="local_daemon"):
        ImageResolver(docker_bin=docker_local).ensure_image(grant, l_manifest, None, mode="strict")
    ok_local = ImageResolver(docker_bin=docker_local).ensure_image(grant, l_manifest, None, mode="lenient")
    assert ok_local.image_source_kind == "local_daemon"
    assert ok_local.image_id == IMG_ID_1

    # 4. auto_register_external_image resolves remote digest via docker manifest inspect and commits image.yaml
    docker_manifest = _write_fake_executable(
        tmp_path / "docker-manifest",
        f"""
        import json, sys
        if sys.argv[1:3] == ["image", "inspect"]:
            sys.exit(1)
        if sys.argv[1:4] == ["manifest", "inspect", "--verbose"]:
            print(json.dumps({{"Descriptor": {{"digest": {DIGEST_A!r}}}}}))
            sys.exit(0)
        """,
    )
    minted = ImageResolver(docker_bin=docker_manifest).auto_register_external_image(
        cat,
        "python:3.13-slim",
        org="acme",
        domain="fin",
        env="dev",
        mode="lenient",
    )
    assert minted.origin == "ext"
    assert minted.digest == DIGEST_A
    assert minted.admission.admitted_at is not None
    assert minted.admission.checks
    # Second call hits existing catalog entry without needing remote lookup.
    again = ImageResolver(docker_bin=docker_manifest).auto_register_external_image(
        cat,
        "python:3.13-slim",
        org="acme",
        domain="fin",
        env="dev",
        mode="lenient",
    )
    assert again.digest == DIGEST_A


# ---------------------------------------------------------------------------
# 3. Admission hooks: image_registry_gate & image_attestation_gate
# ---------------------------------------------------------------------------


def test_admission_hooks_registry_and_attestation_gates(tmp_path: Path) -> None:
    """provrun.image_registry_gate and image_attestation_gate enforce policy and cosign checks on admit."""
    cat, _ = _make_catalog(tmp_path)
    pol = compile_profile_policy({"execution": {"allowed_image_registries": ["ghcr.io/acme"]}})

    class _Req:
        def __init__(self, logical: str, manifest_doc: dict[str, Any], extra: dict[str, Any]) -> None:
            self.spot = "admit"
            self.logical = logical
            self.args = {"kind": "image", "manifest": manifest_doc, "checks": [], **extra}

    good_doc = {
        "api_version": "provcat.image/v1",
        "kind": "worker",
        "name": "w",
        "digest": DIGEST_A,
        "user": "1000:1000",
        "source": {"kind": "registry", "ref": "ghcr.io/acme/w:v1", "registry": "ghcr.io"},
        "attestation": {"kind": "cosign", "issuer": "https://issuer", "subject": "https://sub"},
    }
    bad_doc = {
        **good_doc,
        "source": {"kind": "registry", "ref": "docker.io/evil/w:v1", "registry": "docker.io"},
    }

    # image_registry_gate allows matching registry and records passing check
    req_ok = _Req("image://acme/fin/prod/w", good_doc, {"policy": pol, "mode": "strict"})
    assert image_registry_gate(None, req_ok, lambda r: "next-ok") == "next-ok"
    assert req_ok.args["checks"][0]["hook"] == "provrun.image_registry_gate"

    # image_registry_gate blocks disallowed registry with ProvcatAccessDenied
    req_bad = _Req("image://acme/fin/prod/w", bad_doc, {"policy": pol, "mode": "strict"})
    with pytest.raises(ProvcatAccessDenied, match="allowed registries"):
        image_registry_gate(None, req_bad, lambda r: "never")

    # image_attestation_gate runs custom verifier and stamps check; blocks on failure
    req_att_ok = _Req("image://acme/fin/prod/w", good_doc, {"attestation_verifier": lambda ref: DIGEST_A in ref})
    assert image_attestation_gate(None, req_att_ok, lambda r: "att-ok") == "att-ok"
    assert req_att_ok.args["checks"][0]["hook"] == "provrun.image_attestation_gate"

    req_att_fail = _Req("image://acme/fin/prod/w", good_doc, {"attestation_verifier": lambda _ref: False})
    with pytest.raises(ProvcatAccessDenied, match="verification failed"):
        image_attestation_gate(None, req_att_fail, lambda r: "never")

    # Non-admit spot passes straight through
    passthrough = SimpleNamespace(spot="read", logical=None, args={})
    assert image_registry_gate(None, passthrough, lambda r: "pass") == "pass"
    assert image_attestation_gate(None, passthrough, lambda r: "pass") == "pass"


# ---------------------------------------------------------------------------
# 4. Broker.authorize_container_image() & ?at=sha256: pins & ContainerRuntime
# ---------------------------------------------------------------------------


def test_broker_authorize_container_image_and_sha256_selector(tmp_path: Path) -> None:
    """Broker.authorize_container_image enforces ProfilePolicy, ?at=sha256: pins, and leases registry creds."""
    cat, _ = _make_catalog(
        tmp_path,
        extra_yaml=("registries:\n  ghcr.io:\n    username: bot\n    credential_ref: env:GHCR_TOKEN\n"),
    )
    img_m = ImageManifest(
        kind="worker",
        name="finworker",
        digest=DIGEST_A,
        user="1000:1000",
        source=ImageSource(kind="registry", ref="ghcr.io/acme/finworker:v1", registry="ghcr.io"),
        attestation=ImageAttestation(kind="mounted_source"),
    )
    write_image(cat, "image://acme/fin/prod/finworker", img_m)

    pol = compile_profile_policy(
        {
            "execution": {
                "allowed_images": ["image://acme/fin/prod/*"],
                "allowed_image_registries": ["ghcr.io/acme"],
                "require_cataloged_images": True,
            }
        }
    )
    sm = LocalEnvSecretsManager(environ={"GHCR_TOKEN": "ghp_secret"})
    uri_sha = f"image://acme/fin/prod/finworker?at={DIGEST_A}"
    broker = ResourceBroker([uri_sha], profile=pol, secrets_manager=sm)
    scope = RunScope("run-1", "acme", "fin", "prod", "alice")

    # ResourceBroker.decide accepts ?at=sha256:<64 hex> immutable selector!
    g_decide = broker.decide(scope, uri_sha, "pinned_read", "image")
    assert g_decide.granted

    # StubBroker also accepts ?at=sha256:<64 hex>
    stub = StubBroker([uri_sha], physical_schemes=cat.stores.keys())
    assert stub.decide(scope, uri_sha, "pinned_read", "image").granted

    grant, manifest, lease = broker.authorize_container_image(
        scope,
        uri_sha,
        catalog=cat,
        env="prod",
        mode="strict",
    )
    assert grant.granted
    assert manifest is not None and manifest.digest == DIGEST_A
    assert lease is not None and lease.ref == "env:GHCR_TOKEN"
    sm.revoke(lease)

    # Raw ref rejected when require_cataloged_images is True
    raw_grant, raw_m, raw_lease = broker.authorize_container_image(
        scope,
        f"ghcr.io/acme/finworker@{DIGEST_A}",
        catalog=cat,
        env="prod",
        mode="strict",
    )
    assert not raw_grant.granted and raw_m is None and raw_lease is None

    # Disallowed image:// URI denied by broker ACL/policy
    bad_grant, bad_m, _ = broker.authorize_container_image(
        scope,
        "image://acme/fin/prod/ext/docker.io/library/python/3.13-slim",
        catalog=cat,
        env="prod",
        mode="strict",
    )
    assert not bad_grant.granted and bad_m is None


def test_resolve_container_runtime_inheritance_and_strict_enforcement(tmp_path: Path) -> None:
    """code.yaml inherits user & attestation from image.yaml; strict blocks root user or attestation weakening."""
    cat, _ = _make_catalog(tmp_path)
    img_m = ImageManifest(
        kind="worker",
        name="signed",
        digest=DIGEST_A,
        user="2000:2000",
        source=ImageSource(kind="registry", ref="ghcr.io/acme/signed:v1", registry="ghcr.io"),
        attestation=ImageAttestation(kind="cosign", issuer="https://iss", subject="https://sub"),
    )
    pin, _ = write_image(cat, "image://acme/fin/prod/signed", img_m)

    # Omitted user & attestation stay None on ContainerRuntime for image:// and inherit from image.yaml.
    ct_inherit = ContainerRuntime(image=pin, entrypoint=("python", "-m", "worker"))
    assert ct_inherit.user is None
    assert ct_inherit.attestation is None
    cm_inherit = CodeManifest(
        kind="workflow",
        name="fin",
        source=CodeSource(repo="code://acme/fin/prod/fin", commit="a" * 40),
        container=ct_inherit,
    )
    resolved = resolve_container_runtime(cm_inherit, catalog=cat, mode="strict")
    assert resolved.user == "2000:2000"
    assert resolved.attestation == "cosign"
    assert resolved.digest == DIGEST_A
    assert resolved.resolved_ref == f"ghcr.io/acme/signed@{DIGEST_A}"

    # Raw string defaults remain 1000:1000 and mounted_source.
    ct_raw = ContainerRuntime(image=f"ghcr.io/acme/raw@{DIGEST_A}", entrypoint=("python",))
    assert ct_raw.user == "1000:1000"
    assert ct_raw.attestation == "mounted_source"

    # Strict forbids user mismatch against image.yaml
    cm_bad_user = CodeManifest(
        kind="workflow",
        name="fin",
        source=CodeSource(repo="code://acme/fin/prod/fin", commit="a" * 40),
        container=ContainerRuntime(image=pin, entrypoint=("python",), user="1000:1000"),
    )
    with pytest.raises(RunSettingError, match="must match|to match"):
        resolve_container_runtime(cm_bad_user, catalog=cat, mode="strict")

    # Strict forbids weakening attestation from cosign -> mounted_source
    cm_weak_att = CodeManifest(
        kind="workflow",
        name="fin",
        source=CodeSource(repo="code://acme/fin/prod/fin", commit="a" * 40),
        container=ContainerRuntime(image=pin, entrypoint=("python",), attestation="mounted_source"),
    )
    with pytest.raises(RunSettingError, match="weakening"):
        resolve_container_runtime(cm_weak_att, catalog=cat, mode="strict")

    # Strict forbids attestation="none" inherited from image.yaml
    img_none = ImageManifest(
        kind="base",
        name="unsigned",
        digest=DIGEST_A,
        user="1000:1000",
        source=ImageSource(kind="registry", ref="ghcr.io/acme/unsigned:v1", registry="ghcr.io"),
        attestation=ImageAttestation(kind="none"),
    )
    pin_none, _ = write_image(cat, "image://acme/fin/prod/unsigned", img_none)
    cm_none = CodeManifest(
        kind="workflow",
        name="fin",
        source=CodeSource(repo="code://acme/fin/prod/fin", commit="a" * 40),
        container=ContainerRuntime(image=pin_none, entrypoint=("python",)),
    )
    with pytest.raises(RunSettingError, match="attestation"):
        resolve_container_runtime(cm_none, catalog=cat, mode="strict")


# ---------------------------------------------------------------------------
# 5. docker_orchestrator: verify_container_attestation, --pull=never, LocalDockerOrchestrator
# ---------------------------------------------------------------------------


def test_docker_orchestrator_attestation_pull_never_and_plan_validation(tmp_path: Path) -> None:
    """verify_container_attestation fails closed on none, build_docker_run_command emits --pull=never."""
    cm = CodeManifest(
        kind="workflow",
        name="fin",
        source=CodeSource(repo="code://acme/fin/prod/fin", commit="d" * 40),
        container=ContainerRuntime(image=f"ghcr.io/acme/fin@{DIGEST_A}", entrypoint=("python", "-c", "pass")),
    )
    # Fail closed on attestation_override="none" in strict mode
    with pytest.raises(RunSettingError, match="forbids container attestation"):
        verify_container_attestation(cm, mode="strict", attestation_override="none")

    # Unresolved image:// refused
    with pytest.raises(RunSettingError, match="must be resolved"):
        verify_container_attestation(cm, mode="strict", resolved_image_ref="image://acme/fin/prod/fin")

    # certificate_identity_regexp + custom env forwarded to cosign
    fake_cosign = _write_fake_executable(
        tmp_path / "cosign-regexp",
        """
        import os, sys
        assert "--certificate-identity-regexp" in sys.argv
        assert "--certificate-oidc-issuer" in sys.argv
        assert os.environ.get("DOCKER_CONFIG") == "/tmp/custom-cfg"
        sys.exit(0)
        """,
    )
    dig = verify_container_attestation(
        cm,
        mode="strict",
        attestation_override="cosign",
        cosign_bin=fake_cosign,
        certificate_identity_regexp="https://github.com/acme/.*",
        certificate_oidc_issuer="https://token.actions.githubusercontent.com",
        env={"DOCKER_CONFIG": "/tmp/custom-cfg", "PATH": os.environ.get("PATH", "")},
    )
    assert dig == DIGEST_A

    # build_docker_run_command supports pull_policy="never" and refuses unresolved image://
    in_d, out_d, scr_d = tmp_path / "in", tmp_path / "out", tmp_path / "scr"
    for d in (in_d, out_d, scr_d):
        d.mkdir()
    ev_f = tmp_path / "events.ndjson"
    cmd = build_docker_run_command(
        image=f"ghcr.io/acme/fin@{DIGEST_A}",
        entrypoint=("python", "-c", "pass"),
        container_name="mc-test",
        execution_id="exec-1",
        run_id="run-1",
        input_dir=in_d,
        output_dir=out_d,
        scratch_dir=scr_d,
        events_file=ev_f,
        pull_policy="never",
    )
    assert "--pull" in cmd and cmd[cmd.index("--pull") + 1] == "never"

    with pytest.raises(RunSettingError, match="must be resolved"):
        build_docker_run_command(
            image="image://acme/fin/prod/fin",
            entrypoint=("python",),
            container_name="mc-test",
            execution_id="exec-1",
            run_id="run-1",
            input_dir=in_d,
            output_dir=out_d,
            scratch_dir=scr_d,
            events_file=ev_f,
        )
    with pytest.raises(RunSettingError, match="pull_policy"):
        build_docker_run_command(
            image=f"ghcr.io/acme/fin@{DIGEST_A}",
            entrypoint=("python",),
            container_name="mc-test",
            execution_id="exec-1",
            run_id="run-1",
            input_dir=in_d,
            output_dir=out_d,
            scratch_dir=scr_d,
            events_file=ev_f,
            pull_policy="invalid",
        )

    # LocalDockerOrchestrator._validate_plan resolves image:// via catalog or pre-resolved payload
    cat, _ = _make_catalog(tmp_path)
    img_m = ImageManifest(
        kind="worker",
        name="fin",
        digest=DIGEST_A,
        source=ImageSource(kind="registry", ref="ghcr.io/acme/fin:v1", registry="ghcr.io"),
        attestation=ImageAttestation(kind="mounted_source"),
    )
    pin, _ = write_image(cat, "image://acme/fin/prod/fin", img_m)
    pol = compile_profile_policy(
        {
            "execution": {
                "allowed_runtimes": ["single_container"],
                "allowed_images": ["image://acme/fin/prod/*"],
                "allowed_image_registries": ["ghcr.io/acme"],
            }
        }
    )
    settings = RunSettings(org="acme", domain="fin", env="prod", actor="alice")
    plan = ExecutionPlan(
        kind="single_run",
        run_settings=settings,
        runtime_config=RuntimeConfig(topology="single_container", image=pin),
        profile=pol,
        payload={"mode": "strict"},
    )
    # Without catalog or resolved_image payload -> fails clearly
    orch_no_cat = LocalDockerOrchestrator(work_dir=tmp_path / "execs1")
    with pytest.raises(RunSettingError, match="requires catalog or pre-resolved"):
        orch_no_cat._validate_plan(plan)

    # With catalog -> validates cleanly
    orch_cat = LocalDockerOrchestrator(work_dir=tmp_path / "execs2", catalog=cat)
    orch_cat._validate_plan(plan)

    # With pre-resolved resolved_image in payload -> validates cleanly even without catalog
    pre_plan = ExecutionPlan(
        kind="single_run",
        run_settings=settings,
        runtime_config=RuntimeConfig(topology="single_container", image=pin),
        profile=pol,
        payload={
            "mode": "strict",
            "resolved_image": ResolvedImageContext(
                image_resolved_ref=f"ghcr.io/acme/fin@{DIGEST_A}",
                image_id=IMG_ID_1,
                image_uri="image://acme/fin/prod/fin",
                image_pinned_uri=pin,
                image_digest=DIGEST_A,
            ).to_dict(),
        },
    )
    orch_no_cat._validate_plan(pre_plan)


# ---------------------------------------------------------------------------
# 6. End-to-end runner, preflight, WorkflowBackend, DagRunExecutor, orchestrator_worker
# ---------------------------------------------------------------------------


def test_preflight_run_agent_evidence_and_sweep_with_cataloged_image(tmp_path: Path) -> None:
    """End-to-end check: preflight (read-only), run_agent evidence split, runs_of_image, and DagRunExecutor."""
    asyncio.run(_async_test_preflight_run_agent_evidence(tmp_path))


async def _async_test_preflight_run_agent_evidence(tmp_path: Path) -> None:
    cat, cfg_path = _make_catalog(tmp_path)
    repo_uri = "code://acme/fin/dev/worker-src"
    src_commit = _seed_code_source(cat, repo_uri, tmp_path)

    img_m = ImageManifest(
        kind="worker",
        name="finworker",
        digest=DIGEST_A,
        user=f"{os.getuid()}:{os.getgid()}",
        source=ImageSource(kind="registry", ref="ghcr.io/acme/finworker:v1", registry="ghcr.io"),
        attestation=ImageAttestation(kind="mounted_source"),
    )
    img_pin, _ = write_image(cat, "image://acme/fin/dev/finworker", img_m)
    img_rec = read_image(cat, img_pin, mode="lenient")

    code_m = CodeManifest(
        kind="workflow",
        name="fin-pkg",
        source=CodeSource(repo=repo_uri, commit=src_commit),
        container=ContainerRuntime(image=img_pin, entrypoint=("python", "/code/worker.py")),
    )
    code_pin, _ = write_code_pkg(cat, "code+pkg://acme/fin/dev/fin-pkg", code_m)

    # 1. preflight_isolated_run & preflight_isolated_sweep invoke on_image_uri and stay read-only
    rf = RunFile(
        settings=RunSettings(org="acme", domain="fin", env="dev", actor="alice"),
        agent=AgentSpec(
            name="fin", backend="workflow", model=code_pin, prompt="analyze", settings={"runtime": "docker"}
        ),
    )
    seen_images: list[str] = []
    pf = preflight_isolated_run(cat, rf, on_image_uri=seen_images.append)
    assert pf.runtime == "single_container"
    assert pf.image == f"ghcr.io/acme/finworker@{DIGEST_A}"
    assert pf.image_uri == img_pin
    assert seen_images == [img_pin]

    sw_spec = SweepSpec.from_dict(
        {
            "run": {"org": "acme", "domain": "fin", "env": "dev", "actor": "alice"},
            "setups": [{"name": "s1", "backend": "workflow", "model": code_pin, "runtime": "single_container"}],
            "questions": [{"id": "q1", "prompt": "check revenue"}],
        }
    )
    seen_sw_images: list[str] = []
    pf_sw = preflight_isolated_sweep(cat, sw_spec, on_image_uri=seen_sw_images.append)
    assert pf_sw.setup_images == (("s1", img_pin),)
    assert seen_sw_images == [img_pin]

    # 2. Fake docker binary simulating --pull=never container worker execution
    fake_docker = _write_fake_executable(
        tmp_path / "fake-docker-run",
        f"""
        import json, sys
        from pathlib import Path
        args = sys.argv[1:]
        if args[:1] == ["info"]:
            print("27.0.0")
            sys.exit(0)
        if args[:2] == ["image", "inspect"]:
            print(json.dumps([{{"Id": {IMG_ID_1!r}, "RepoDigests": [args[2]]}}]))
            sys.exit(0)
        if args[:1] == ["run"]:
            assert "--pull" in args and args[args.index("--pull") + 1] == "never"
            # Find host bind-mount for /output and events.ndjson
            out_dir = None
            ev_file = None
            for i, tok in enumerate(args):
                if tok == "-v" and i + 1 < len(args):
                    spec = args[i + 1]
                    host, cont = spec.split(":", 2)[:2]
                    if cont == "/output":
                        out_dir = Path(host)
                    elif cont == "/run/provrun-events/events.ndjson":
                        ev_file = Path(host)
            assert out_dir is not None and ev_file is not None
            (out_dir / "response.txt").write_text("docker-ok", encoding="utf-8")
            ev_file.write_text(
                json.dumps(
                    {{"schema": "provrun-worker-v1", "seq": 1, "kind": "tool_called", "data": {{"tool": "calc"}}}}
                )
                + "\\n"
            )
            sys.exit(0)
        sys.exit(0)
        """,
    )

    resolved_ctx = ResolvedImageContext(
        image_resolved_ref=f"ghcr.io/acme/finworker@{DIGEST_A}",
        image_id=IMG_ID_1,
        image_uri=img_rec.uri,
        image_pinned_uri=img_rec.pinned_uri,
        image_yaml_sha256=img_rec.sha256,
        image_source_kind="registry",
        image_digest=DIGEST_A,
        user=img_rec.user,
        attestation_kind="mounted_source",
        attestation_verified=True,
        admission_checks=tuple(c.to_dict() for c in img_rec.admission.checks),
        registry_lease_id="lease-abc",
    )

    db_path = tmp_path / "evidence.db"
    ev_store = SqliteStore(db_path)
    runs_root = tmp_path / "runs"

    outcome = await run_agent(
        rf.agent,
        catalog=cat,
        org="acme",
        domain="fin",
        env="dev",
        actor="alice",
        backend=WorkflowBackend(docker_bin=fake_docker),
        runs_root=runs_root,
        store=ev_store,
        resolved_image=resolved_ctx,
    )
    assert outcome.status == "completed", outcome.error
    assert outcome.result is not None and outcome.result.output == "docker-ok"

    # Check split evidence fields on run_created and sandbox_started
    events = read_events(outcome.folder / "evidence")
    ev_created = next(e for e in events if e.type == "run_created")
    ev_sandbox = next(e for e in events if e.type == "sandbox_started")
    assert ev_created.data["image_uri"] == img_rec.pinned_uri
    assert ev_created.data["image_yaml_sha256"] == img_rec.sha256
    assert ev_created.data["image_source_kind"] == "registry"
    assert ev_created.data["image_digest"] == DIGEST_A
    assert ev_created.data["admission_checks"]

    assert ev_sandbox.data["image_resolved_ref"] == f"ghcr.io/acme/finworker@{DIGEST_A}"
    assert ev_sandbox.data["image_id"] == IMG_ID_1
    assert ev_sandbox.data["attestation_verified"] is True
    assert ev_sandbox.data["registry_lease_id"] == "lease-abc"

    # Query back via SqliteStore.runs_of_image()
    found = ev_store.runs_of_image(img_rec.uri)
    assert outcome.run_id in found["exact_uri"]

    # 3. Verify run_agent direct path (resolved_image=None) auto-resolves via ImageResolver before _supervise()
    outcome2 = await run_agent(
        rf.agent,
        catalog=cat,
        org="acme",
        domain="fin",
        env="dev",
        actor="alice",
        backend=WorkflowBackend(docker_bin=fake_docker),
        runs_root=runs_root,
        store=ev_store,
    )
    assert outcome2.status == "completed", outcome2.error
    ev2_sb = next(e for e in read_events(outcome2.folder / "evidence") if e.type == "sandbox_started")
    assert ev2_sb.data["image_id"] == IMG_ID_1


def test_dag_executor_and_orchestrator_worker_forward_resolved_images(tmp_path: Path, monkeypatch: Any) -> None:
    """DagRunExecutor and orchestrator_worker forward per-setup resolved_images and gap-fill image:// cells."""
    payload_file, result_path = asyncio.run(_async_test_dag_executor_and_orchestrator_worker(tmp_path, monkeypatch))
    rc = run_worker_payload(payload_file)
    assert rc == 0
    out_doc = json.loads(result_path.read_text(encoding="utf-8"))
    assert out_doc["completed"] == 1 and out_doc["skipped"] == 1


async def _async_test_dag_executor_and_orchestrator_worker(tmp_path: Path, monkeypatch: Any) -> tuple[Path, Path]:
    cat, cfg_path = _make_catalog(tmp_path)
    repo_uri = "code://acme/fin/dev/worker-src"
    src_commit = _seed_code_source(cat, repo_uri, tmp_path)

    img_m = ImageManifest(
        kind="worker",
        name="finworker",
        digest=DIGEST_A,
        user=f"{os.getuid()}:{os.getgid()}",
        source=ImageSource(kind="registry", ref="ghcr.io/acme/finworker:v1", registry="ghcr.io"),
        attestation=ImageAttestation(kind="mounted_source"),
    )
    img_pin, _ = write_image(cat, "image://acme/fin/dev/finworker", img_m)
    img_rec = read_image(cat, img_pin, mode="lenient")

    code_m = CodeManifest(
        kind="workflow",
        name="fin-pkg",
        source=CodeSource(repo=repo_uri, commit=src_commit),
        container=ContainerRuntime(image=img_pin, entrypoint=("python", "/code/worker.py")),
    )
    code_pin, _ = write_code_pkg(cat, "code+pkg://acme/fin/dev/fin-pkg", code_m)

    _write_fake_executable(
        tmp_path / "docker",
        f"""
        import json, sys
        from pathlib import Path
        args = sys.argv[1:]
        if args[:1] == ["info"]:
            print("27.0.0")
            sys.exit(0)
        if args[:2] == ["image", "inspect"]:
            print(json.dumps([{{"Id": {IMG_ID_1!r}, "RepoDigests": [args[2]]}}]))
            sys.exit(0)
        if args[:1] == ["run"]:
            assert "--pull" in args and args[args.index("--pull") + 1] == "never"
            for i, tok in enumerate(args):
                if tok == "-v" and i + 1 < len(args):
                    host, cont = args[i + 1].split(":", 2)[:2]
                    if cont == "/output":
                        Path(host, "response.txt").write_text("sweep-docker-ok", encoding="utf-8")
            sys.exit(0)
        sys.exit(0)
        """,
    )
    monkeypatch.setenv("PATH", f"{tmp_path}{os.pathsep}{os.environ.get('PATH', '')}")

    resolved_ctx = ResolvedImageContext(
        image_resolved_ref=f"ghcr.io/acme/finworker@{DIGEST_A}",
        image_id=IMG_ID_1,
        image_uri=img_rec.uri,
        image_pinned_uri=img_rec.pinned_uri,
        image_yaml_sha256=img_rec.sha256,
        image_source_kind="registry",
        image_digest=DIGEST_A,
        user=img_rec.user,
        attestation_kind="mounted_source",
        attestation_verified=True,
    )

    ev_store = SqliteStore(tmp_path / "evidence.db")
    runs_root = tmp_path / "runs"
    sw_doc = {
        "run": {"org": "acme", "domain": "fin", "env": "dev", "actor": "alice"},
        "setups": [{"name": "s1", "backend": "workflow", "model": code_pin, "runtime": "single_container"}],
        "questions": [{"id": "q1", "prompt": "check revenue"}],
    }
    sw_spec = SweepSpec.from_dict(sw_doc)

    # First sweep executes the container cell
    res1 = await DagRunExecutor(
        sw_spec,
        catalog=cat,
        runs_root=runs_root,
        store=ev_store,
        resolved_images={"s1": resolved_ctx},
    ).execute()
    assert res1.completed == 1 and res1.executed == 1 and res1.skipped == 0

    # Second sweep gap-fills via image:// digest resolution in _find_existing_cell_run!
    res2 = await run_sweep(
        sw_spec,
        catalog=cat,
        runs_root=runs_root,
        store=ev_store,
        resolved_images={"s1": resolved_ctx},
    )
    assert res2.completed == 1 and res2.executed == 0 and res2.skipped == 1

    # Test orchestrator_worker.py deserialization for both single_run and dag_sweep!
    from provrun.orchestrator import ExecutionHandle, SqliteExecutionStore

    exec_db = tmp_path / "exec.db"
    SqliteExecutionStore(exec_db).upsert(
        ExecutionHandle(
            execution_id="exec-sw-1",
            orchestrator_name="local_process",
            kind="dag_sweep",
            status="queued",
            topology="local_process",
        )
    )
    ev_log = tmp_path / "exec.events.jsonl"
    result_path = tmp_path / "result.json"
    worker_payload = {
        "execution_id": "exec-sw-1",
        "kind": "dag_sweep",
        "executions_db": str(exec_db),
        "event_log_path": str(ev_log),
        "result_path": str(result_path),
        "max_parallel": 1,
        "payload": {
            "sweep_doc": sw_doc,
            "catalog_config": str(cfg_path),
            "evidence_store": f"sqlite:///{tmp_path / 'evidence.db'}",
            "runs_root": str(runs_root),
            "resolved_images": {"s1": resolved_ctx.to_dict()},
        },
    }
    payload_file = tmp_path / "worker_sweep.json"
    payload_file.write_text(json.dumps(worker_payload), encoding="utf-8")
    return payload_file, result_path


def test_run_container_worker_local_image_id_mismatch_fails_closed(tmp_path: Path) -> None:
    """run_container_worker rejects a tampered/mismatched local Docker image ID without pulling."""
    asyncio.run(_async_test_run_container_worker_mismatch(tmp_path))


async def _async_test_run_container_worker_mismatch(tmp_path: Path) -> None:
    from provrun.context import RunContext
    from provrun.spec import RunSpec

    cat, _ = _make_catalog(tmp_path)
    cm = CodeManifest(
        kind="workflow",
        name="fin",
        source=CodeSource(repo="code://acme/fin/dev/fin", commit="a" * 40),
        container=ContainerRuntime(image=f"ghcr.io/acme/fin@{DIGEST_A}", entrypoint=("python", "-c", "pass")),
    )
    fake_docker = _write_fake_executable(
        tmp_path / "docker-mismatch",
        f"""
        import json, sys
        if sys.argv[1:2] == ["info"]:
            print("27.0.0")
            sys.exit(0)
        if sys.argv[1:3] == ["image", "inspect"]:
            print(json.dumps([{{"Id": {IMG_ID_2!r}}}]))
            sys.exit(0)
        """,
    )
    ctx = RunContext.open(
        org="acme",
        domain="fin",
        env="dev",
        actor="alice",
        broker=StubBroker([], physical_schemes=cat.stores.keys()),
        resolver=None,  # type: ignore[arg-type]
        catalog=cat,
        runs_root=tmp_path / "runs",
    )
    in_d, out_d, scr_d = tmp_path / "in", tmp_path / "out", tmp_path / "scr"
    for d in (in_d, out_d, scr_d):
        d.mkdir()
    run_spec = RunSpec(run_id=ctx.run_id, inputs=[], input_dir=in_d, output_dir=out_d, scratch_dir=scr_d)
    req = WorkerRequest(run_id=ctx.run_id, prompt="hi", instructions="")
    resolved_ctx = ResolvedImageContext(
        image_resolved_ref=f"ghcr.io/acme/fin@{DIGEST_A}",
        image_id=IMG_ID_1,
        image_digest=DIGEST_A,
        attestation_kind="mounted_source",
        attestation_verified=True,
    )
    with pytest.raises(ProvrunError, match="image ID mismatch"):
        await run_container_worker(
            ctx,
            run_spec,
            req,
            manifest=cm,
            code_dir=in_d,
            mode="strict",
            docker_bin=fake_docker,
            resolved_image=resolved_ctx,
        )
    ctx.finish()


# ---------------------------------------------------------------------------
# 7. Live local registry:2 integration test (runs when Docker & registry:2 are present)
# ---------------------------------------------------------------------------


def _docker_has_registry_and_base() -> bool:
    p = probe_docker()
    if not p.ok or not p.binary:
        return False
    for img in ("registry:2", "python:3.13-slim"):
        chk = subprocess.run([p.binary, "image", "inspect", img], capture_output=True, text=True, check=False)
        if chk.returncode != 0:
            return False
    return True


@pytest.mark.skipif(
    not _docker_has_registry_and_base(),
    reason="requires live Docker daemon with cached registry:2 and python:3.13-slim images",
)
def test_live_local_registry_pull_with_ephemeral_docker_config(tmp_path: Path) -> None:
    """Pull a digest-pinned image from a live local registry:2 container via ImageResolver + --pull=never."""
    p = probe_docker()
    assert p.binary is not None
    docker_bin = p.binary
    reg_name = f"mc-test-reg-{os.getpid()}"
    subprocess.run(
        [docker_bin, "run", "-d", "--rm", "--name", reg_name, "-p", "127.0.0.1::5000", "registry:2"],
        check=True,
        capture_output=True,
        text=True,
    )
    try:
        port_proc = subprocess.run(
            [docker_bin, "port", reg_name, "5000/tcp"], check=True, capture_output=True, text=True
        )
        host_port = port_proc.stdout.strip().splitlines()[0].rsplit(":", 1)[-1]
        local_ref = f"127.0.0.1:{host_port}/mc/test-py:3.13"
        subprocess.run([docker_bin, "tag", "python:3.13-slim", local_ref], check=True, capture_output=True, text=True)
        push_proc = subprocess.run([docker_bin, "push", local_ref], check=True, capture_output=True, text=True)
        digest_line = next(line for line in push_proc.stdout.splitlines() if "digest: sha256:" in line)
        pushed_digest = "sha256:" + digest_line.split("digest: sha256:", 1)[1].split()[0].strip()

        # Remove local tag so ImageResolver genuinely pulls from 127.0.0.1:<port>
        subprocess.run([docker_bin, "rmi", local_ref], check=False, capture_output=True, text=True)

        cat, _ = _make_catalog(tmp_path)
        m_in = ImageManifest(
            kind="base",
            name="test-py",
            digest=pushed_digest,
            source=ImageSource(kind="registry", ref=local_ref, registry=f"127.0.0.1:{host_port}"),
        )
        pin, _ = write_image(cat, "image://acme/fin/dev/test-py", m_in)
        img_rec = read_image(cat, pin, mode="lenient")
        grant = Grant("g-live", img_rec.uri, "pinned_read", "grant", "ok", None, "test")

        resolved = ImageResolver(docker_bin=docker_bin).ensure_image(
            grant, img_rec, None, catalog=cat, env="dev", mode="lenient"
        )
        assert resolved.image_digest == pushed_digest
        assert resolved.image_id.startswith("sha256:")
        assert pushed_digest in resolved.image_resolved_ref
    finally:
        subprocess.run([docker_bin, "rm", "-f", reg_name], check=False, capture_output=True, text=True)


# ---------------------------------------------------------------------------
# 8. R1 adversarial security regressions (#4-#11) & full branch coverage
# ---------------------------------------------------------------------------


def test_r1_cosign_option_injection_and_hub_repodigest_normalization(tmp_path: Path) -> None:
    """Regressions #4, #8, #11: reject cosign flag injection, scope local digest scan, normalize Hub RepoDigests."""
    cat, _ = _make_catalog(tmp_path)
    # #4: option injection in attestation.issuer / cosign_key refused before invoking cosign
    bad_iss_m = ImageManifest(
        kind="worker",
        name="inj",
        digest=DIGEST_A,
        source=ImageSource(kind="registry", ref="ghcr.io/acme/inj:v1", registry="ghcr.io"),
        attestation=ImageAttestation(
            kind="cosign",
            issuer="--insecure-ignore-tlog",
            subject="https://github.com/acme/.*",
        ),
    )
    pin_inj, _ = write_image(cat, "image://acme/fin/prod/inj", bad_iss_m)
    rec_inj = read_image(cat, pin_inj, mode="strict")
    fake_docker = _write_fake_executable(
        tmp_path / "docker-r1",
        f"""
        import json, sys
        args = sys.argv[1:]
        if args[:2] == ["image", "inspect"]:
            ref = args[2]
            if ref.startswith("docker.io/library/python@"):
                # Simulate real Docker Engine stripping docker.io/library/ in RepoDigests!
                print(json.dumps([{{"Id": {IMG_ID_1!r}, "RepoDigests": ["python@{DIGEST_A}"]}}]))
                sys.exit(0)
            sys.exit(1)
        if args[:1] == ["images"]:
            # Simulate a disallowed repo sharing the same digest in local daemon (#8)
            print("evil.io/cache@{DIGEST_B}\\t{IMG_ID_2}")
            sys.exit(0)
        if args[:2] == ["pull", "-q"]:
            sys.exit(0)
        """,
    )
    fake_cosign = _write_fake_executable(tmp_path / "cosign-never", "import sys; sys.exit(0)")
    grant = Grant("g", rec_inj.uri, "pinned_read", "grant", "ok", None, "test")
    with pytest.raises(RunSettingError, match="invalid attestation.issuer"):
        ImageResolver(docker_bin=fake_docker, cosign_bin=fake_cosign).ensure_image(
            grant, rec_inj, None, catalog=cat, env="prod", mode="strict"
        )
    with pytest.raises(RunSettingError, match="invalid cosign_key"):
        ImageResolver(docker_bin=fake_docker, cosign_bin=fake_cosign, cosign_key="--bad").ensure_image(
            grant, rec_inj, None, catalog=cat, env="prod", mode="strict"
        )

    # #11: Docker Hub short RepoDigest ('python@sha256:...') normalizes back to docker.io/library/python@sha256:...
    hub_m = ImageManifest(
        kind="base",
        name="py",
        digest=DIGEST_A,
        source=ImageSource(kind="registry", ref="docker.io/library/python:3.13-slim", registry="docker.io"),
        attestation=ImageAttestation(kind="mounted_source"),
    )
    pin_hub, _ = write_image(cat, "image://acme/fin/prod/py", hub_m)
    rec_hub = read_image(cat, pin_hub, mode="strict")
    pol_hub = compile_profile_policy(
        {
            "execution": {
                "allowed_images": [rec_hub.pinned_uri],
                "allowed_image_registries": ["docker.io/library"],
            }
        }
    )
    g_hub = Grant("g-hub", rec_hub.uri, "pinned_read", "grant", "ok", None, "test")
    res_hub = ImageResolver(docker_bin=fake_docker).ensure_image(
        g_hub, rec_hub, None, catalog=cat, env="prod", policy=pol_hub, mode="strict"
    )
    assert res_hub.image_resolved_ref == f"docker.io/library/python@{DIGEST_A}"

    # #8: _find_local_image_by_digest must NOT match evil.io/cache@DIGEST_B for ghcr.io/acme/good
    good_m = ImageManifest(
        kind="base",
        name="good",
        digest=DIGEST_B,
        source=ImageSource(kind="registry", ref="ghcr.io/acme/good:v1", registry="ghcr.io"),
    )
    pin_good, _ = write_image(cat, "image://acme/fin/dev/good", good_m)
    rec_good = read_image(cat, pin_good, mode="lenient")
    pol_deny = compile_profile_policy({"execution": {"allowed_image_registries": ["docker.io/library"]}})
    with pytest.raises(Exception, match="allowed registries"):
        ImageResolver(docker_bin=fake_docker).ensure_image(
            Grant("g-d", rec_good.uri, "pinned_read", "grant", "ok", None, "test"),
            rec_good,
            None,
            catalog=cat,
            env="dev",
            policy=pol_deny,
            mode="lenient",
        )
    # Without policy deny, evil.io/cache is ignored so pull fails because fake_docker inspect fails after pull
    with pytest.raises(ProvrunError, match="not found in local Docker"):
        ImageResolver(docker_bin=fake_docker).ensure_image(
            Grant("g-g", rec_good.uri, "pinned_read", "grant", "ok", None, "test"),
            rec_good,
            None,
            catalog=cat,
            env="dev",
            mode="lenient",
        )


def test_r1_broker_raw_validation_insecure_http_and_auto_register_guards(tmp_path: Path) -> None:
    """Regressions #5, #7: raw OCI validation, insecure_http in prod/strict, auto_register ACL & strict checks."""
    cat, _ = _make_catalog(
        tmp_path,
        extra_yaml=(
            "registries:\n  local.reg:\n    insecure_http: true\n    username: dev\n    credential_ref: env:REG_TOK\n"
        ),
    )
    sm = LocalEnvSecretsManager(environ={"REG_TOK": "tok"})
    scope_prod = RunScope("r1", "acme", "fin", "prod", "alice")
    scope_dev = RunScope("r2", "acme", "fin", "dev", "alice")
    broker = ResourceBroker([], secrets_manager=sm)

    # #5.1: flag-injection raw ref "--privileged" denied
    g_flag, _, _ = broker.authorize_container_image(scope_dev, "--privileged", catalog=cat, env="dev", mode="lenient")
    assert not g_flag.granted

    # #5.2: insecure_http refused on raw OCI refs outside dev/lenient
    g_http, _, _ = broker.authorize_container_image(
        scope_prod, f"local.reg/app@{DIGEST_A}", catalog=cat, env="prod", mode="strict"
    )
    assert not g_http.granted and "insecure_http" in g_http.reason

    # #5.3: auto_register refused in strict mode when no profile enables it
    g_strict_auto, _, _ = broker.authorize_container_image(
        scope_prod,
        "python:3.13-slim",
        catalog=cat,
        env="prod",
        mode="strict",
        auto_register=True,
    )
    assert not g_strict_auto.granted and "auto-registration" in g_strict_auto.reason

    # #5.3: auto_register enforces broker decide() ACL BEFORE writing to catalog
    g_acl_auto, _, _ = broker.authorize_container_image(
        scope_dev,
        "python:3.13-slim",
        catalog=cat,
        env="dev",
        mode="lenient",
        auto_register=True,
    )
    assert not g_acl_auto.granted

    # #5.2 in auto_register_external_image directly
    with pytest.raises(RunSettingError, match="insecure_http"):
        ImageResolver().auto_register_external_image(
            cat, "local.reg/app:v1", org="acme", domain="fin", env="prod", mode="strict"
        )

    # #7: local_daemon succeeds in lenient even when allowed_image_registries is configured
    local_m = ImageManifest(
        kind="worker",
        name="devlocal",
        image_id=IMG_ID_1,
        source=ImageSource(kind="local_daemon", ref="local/devlocal:v1"),
    )
    lpin, _ = write_image(cat, "image://acme/fin/dev/devlocal", local_m)
    pol_reg_only = compile_profile_policy(
        {"execution": {"allowed_image_registries": ["ghcr.io/acme"], "allowed_runtimes": ["single_container"]}}
    )
    b_local = ResourceBroker([lpin], profile=pol_reg_only)
    g_loc, m_loc, _ = b_local.authorize_container_image(scope_dev, lpin, catalog=cat, env="dev", mode="lenient")
    assert g_loc.granted and m_loc is not None


def test_r1_preflight_whitespace_preread_and_resolved_image_consistency(tmp_path: Path) -> None:
    """Regressions #2, #6, #7, #9: whitespace, pre-read checks, tampered resolved_image, strict local_daemon."""
    cat, _ = _make_catalog(tmp_path)
    repo_uri = "code://acme/fin/prod/worker-src"
    src_commit = _seed_code_source(cat, repo_uri, tmp_path)

    img_m = ImageManifest(
        kind="worker",
        name="finworker",
        digest=DIGEST_A,
        user="1000:1000",
        source=ImageSource(kind="registry", ref="ghcr.io/acme/finworker:v1", registry="ghcr.io"),
        attestation=ImageAttestation(kind="mounted_source"),
    )
    img_pin, _ = write_image(cat, "image://acme/fin/prod/finworker", img_m)
    img_rec = read_image(cat, img_pin, mode="strict")
    code_m = CodeManifest(
        kind="workflow",
        name="fin-pkg",
        source=CodeSource(repo=repo_uri, commit=src_commit),
        container=ContainerRuntime(image=img_pin, entrypoint=("python", "/code/worker.py")),
    )
    code_pin, _ = write_code_pkg(cat, "code+pkg://acme/fin/prod/fin-pkg", code_m)

    # #9: leading whitespace on container_image STILL invokes on_image_uri and check_image pre-read
    rf = RunFile(
        settings=RunSettings(org="acme", domain="fin", env="prod", actor="alice"),
        agent=AgentSpec(name="fin", backend="workflow", model=code_pin, prompt="hi", settings={"runtime": "docker"}),
    )
    seen: list[str] = []
    pf = preflight_isolated_run(cat, rf, mode="strict", container_image=f"  {img_pin}", on_image_uri=seen.append)
    assert seen == [img_pin] and pf.image_uri == img_pin

    # #7: commit-pinned allowed_images succeeds in preflight and LocalDockerOrchestrator
    pol_pinned = compile_profile_policy(
        {
            "execution": {
                "allowed_runtimes": ["single_container"],
                "allowed_images": [img_rec.pinned_uri],
                "allowed_image_registries": ["ghcr.io/acme"],
            }
        }
    )
    plan_ok = ExecutionPlan(
        kind="single_run",
        run_settings=rf.settings,
        runtime_config=RuntimeConfig(topology="single_container", image=img_pin),
        profile=pol_pinned,
        payload={"mode": "strict"},
    )
    LocalDockerOrchestrator(work_dir=tmp_path / "ex1", catalog=cat)._validate_plan(plan_ok)

    # #2: %65xt URI in LocalDockerOrchestrator._validate_plan with pre-resolved payload is classified as ext and denied!
    pol_no_ext = compile_profile_policy(
        {"execution": {"allowed_runtimes": ["single_container"], "allow_external_images": False}}
    )
    plan_pct = ExecutionPlan(
        kind="single_run",
        run_settings=rf.settings,
        runtime_config=RuntimeConfig(
            topology="single_container",
            image="image://acme/fin/prod/%65xt/docker.io/library/python/3.13-slim",
        ),
        profile=pol_no_ext,
        payload={
            "mode": "strict",
            "resolved_image": ResolvedImageContext(
                image_resolved_ref=f"docker.io/library/python@{DIGEST_A}",
                image_id=IMG_ID_1,
                image_uri="image://acme/fin/prod/%65xt/docker.io/library/python/3.13-slim",
                image_digest=DIGEST_A,
            ).to_dict(),
        },
    )
    with pytest.raises(RunSettingError, match="external"):
        LocalDockerOrchestrator(work_dir=tmp_path / "ex2")._validate_plan(plan_pct)

    # #6: LocalDockerOrchestrator rejects empty image_id and strict local_daemon in pre-resolved payload
    plan_empty_id = ExecutionPlan(
        kind="single_run",
        run_settings=rf.settings,
        runtime_config=RuntimeConfig(topology="single_container", image=img_pin),
        payload={
            "mode": "strict",
            "resolved_image": ResolvedImageContext(
                image_resolved_ref=f"ghcr.io/acme/finworker@{DIGEST_A}",
                image_id="",
                image_uri=img_rec.uri,
                image_digest=DIGEST_A,
            ).to_dict(),
        },
    )
    with pytest.raises(RunSettingError, match="valid sha256 image_id"):
        LocalDockerOrchestrator(work_dir=tmp_path / "ex3")._validate_plan(plan_empty_id)

    plan_local_strict = ExecutionPlan(
        kind="single_run",
        run_settings=rf.settings,
        runtime_config=RuntimeConfig(topology="single_container", image=img_pin),
        payload={
            "mode": "strict",
            "resolved_image": ResolvedImageContext(
                image_resolved_ref=IMG_ID_1,
                image_id=IMG_ID_1,
                image_uri=img_rec.uri,
                image_source_kind="local_daemon",
                image_digest=DIGEST_A,
            ).to_dict(),
        },
    )
    with pytest.raises(RunSettingError, match="local_daemon"):
        LocalDockerOrchestrator(work_dir=tmp_path / "ex4")._validate_plan(plan_local_strict)

    # #6: run_agent rejects tampered resolved_image (empty image_uri, wrong user, wrong attestation, wrong sha256)
    tampered_cases = [
        ResolvedImageContext(
            image_resolved_ref=f"ghcr.io/acme/finworker@{DIGEST_A}",
            image_id=IMG_ID_1,
            image_uri="",
            image_digest=DIGEST_A,
            user="1000:1000",
            attestation_kind="mounted_source",
        ),
        ResolvedImageContext(
            image_resolved_ref=f"ghcr.io/acme/finworker@{DIGEST_A}",
            image_id=IMG_ID_1,
            image_uri=img_rec.uri,
            image_pinned_uri=img_rec.pinned_uri,
            image_yaml_sha256="0" * 64,
            image_digest=DIGEST_A,
            user="1000:1000",
            attestation_kind="mounted_source",
        ),
        ResolvedImageContext(
            image_resolved_ref=f"ghcr.io/acme/finworker@{DIGEST_A}",
            image_id=IMG_ID_1,
            image_uri=img_rec.uri,
            image_pinned_uri=img_rec.pinned_uri,
            image_yaml_sha256=img_rec.sha256,
            image_digest=DIGEST_A,
            user="0:0",
            attestation_kind="mounted_source",
        ),
        ResolvedImageContext(
            image_resolved_ref=f"ghcr.io/acme/finworker@{DIGEST_A}",
            image_id=IMG_ID_1,
            image_uri=img_rec.uri,
            image_pinned_uri=img_rec.pinned_uri,
            image_yaml_sha256=img_rec.sha256,
            image_digest=DIGEST_A,
            user="1000:1000",
            attestation_kind="none",
        ),
    ]
    for bad_ctx in tampered_cases:
        with pytest.raises(RunSettingError, match="conflicts with|forbids"):
            asyncio.run(
                run_agent(
                    rf.agent,
                    catalog=cat,
                    org="acme",
                    domain="fin",
                    env="prod",
                    actor="alice",
                    mode="strict",
                    runs_root=tmp_path / "runs",
                    resolved_image=bad_ctx,
                )
            )


def test_r2_security_regressions_forged_ref_registry_mismatch_mirrors_and_strict_raw(tmp_path: Path) -> None:
    """Regressions for R2 #1-#7: forged image_resolved_ref, source.registry mismatch, mirrors, strict raw, provui."""
    cat, _ = _make_catalog(
        tmp_path,
        extra_yaml=("registries:\n  docker.io:\n    mirrors:\n      - mirror.gcr.io\n"),
    )
    repo_uri = "code://acme/fin/prod/worker-src"
    src_commit = _seed_code_source(cat, repo_uri, tmp_path)

    # #1: forged image_resolved_ref pointing to evil.io/backdoor is rejected in runner & LocalDockerOrchestrator
    img_m = ImageManifest(
        kind="worker",
        name="finworker",
        digest=DIGEST_A,
        user="1000:1000",
        source=ImageSource(kind="registry", ref="ghcr.io/acme/finworker:v1", registry="ghcr.io"),
        attestation=ImageAttestation(kind="mounted_source"),
    )
    img_pin, _ = write_image(cat, "image://acme/fin/prod/finworker", img_m)
    img_rec = read_image(cat, img_pin, mode="strict")
    code_m = CodeManifest(
        kind="workflow",
        name="fin-pkg",
        source=CodeSource(repo=repo_uri, commit=src_commit),
        container=ContainerRuntime(image=img_pin, entrypoint=("python", "/code/worker.py")),
    )
    code_pin, _ = write_code_pkg(cat, "code+pkg://acme/fin/prod/fin-pkg", code_m)
    rf = RunFile(
        settings=RunSettings(org="acme", domain="fin", env="prod", actor="alice"),
        agent=AgentSpec(name="fin", backend="workflow", model=code_pin, prompt="hi", settings={"runtime": "docker"}),
    )

    forged_ref_ctx = ResolvedImageContext(
        image_resolved_ref=f"evil.io/backdoor@{DIGEST_A}",
        image_id=IMG_ID_1,
        image_uri=img_rec.uri,
        image_pinned_uri=img_rec.pinned_uri,
        image_yaml_sha256=img_rec.sha256,
        image_source_kind="registry",
        image_digest=DIGEST_A,
        user="1000:1000",
        attestation_kind="mounted_source",
        attestation_verified=True,
    )
    with pytest.raises(RunSettingError, match="does not match catalog image source"):
        asyncio.run(
            run_agent(
                rf.agent,
                catalog=cat,
                org="acme",
                domain="fin",
                env="prod",
                actor="alice",
                mode="strict",
                runs_root=tmp_path / "runs",
                resolved_image=forged_ref_ctx,
            )
        )
    # LocalDockerOrchestrator._validate_plan with catalog also rejects forged ref and empty image_uri
    forged_plan = ExecutionPlan(
        kind="single_run",
        run_settings=rf.settings,
        runtime_config=RuntimeConfig(topology="single_container", image=img_pin),
        payload={"mode": "strict", "resolved_image": forged_ref_ctx.to_dict()},
    )
    with pytest.raises(RunSettingError, match="does not match catalog image source"):
        LocalDockerOrchestrator(work_dir=tmp_path / "ex-forged", catalog=cat)._validate_plan(forged_plan)

    empty_uri_plan = ExecutionPlan(
        kind="single_run",
        run_settings=rf.settings,
        runtime_config=RuntimeConfig(topology="single_container", image=img_pin),
        payload={
            "mode": "strict",
            "resolved_image": ResolvedImageContext(
                image_resolved_ref=f"ghcr.io/acme/finworker@{DIGEST_A}",
                image_id=IMG_ID_1,
                image_uri="",
                image_pinned_uri=img_rec.pinned_uri,
                image_digest=DIGEST_A,
            ).to_dict(),
        },
    )
    with pytest.raises(RunSettingError, match="conflicts with container image URI"):
        LocalDockerOrchestrator(work_dir=tmp_path / "ex-empty")._validate_plan(empty_uri_plan)

    # #3: source.registry != resolve_registry_host(source.ref) is rejected upfront by ImageSource and Broker/Resolver
    from provcat import ConfigError as ProvcatConfigError

    with pytest.raises(ProvcatConfigError, match="does not match source.ref host"):
        ImageSource(kind="registry", ref="local.reg:5000/app:v1", registry="docker.io")
    mismatched_src = ImageSource(kind="registry", ref="local.reg:5000/app:v1", registry="local.reg:5000")
    object.__setattr__(mismatched_src, "registry", "docker.io")
    mismatched_m = ImageManifest(
        kind="worker",
        name="mismatch",
        digest=DIGEST_A,
        source=mismatched_src,
        attestation=ImageAttestation(kind="mounted_source"),
    )
    # Bypass write_image/read_image validation with an in-memory forged manifest to verify downstream defense-in-depth
    from dataclasses import replace as dc_replace

    scope_prod = RunScope("r1", "acme", "fin", "prod", "alice")
    mis_rec = dc_replace(
        mismatched_m, uri="image://acme/fin/prod/mismatch", pinned_uri="image://acme/fin/prod/mismatch"
    )
    with pytest.raises(RunSettingError, match="does not match source.ref host"):
        ImageResolver(docker_bin="/bin/true").ensure_image(
            Grant("g", mis_rec.uri, "pinned_read", "grant", "ok", None, "test"),
            mis_rec,
            None,
            catalog=cat,
            env="prod",
            mode="strict",
        )

    # #5: Broker.authorize_container_image maps config mirrors before check_image so path-scoped registries pass!
    hub_m = ImageManifest(
        kind="base",
        name="py",
        digest=DIGEST_A,
        source=ImageSource(kind="registry", ref="docker.io/library/python:3.13-slim", registry="docker.io"),
        attestation=ImageAttestation(kind="mounted_source"),
    )
    hub_pin, _ = write_image(cat, "image://acme/fin/prod/py", hub_m)
    pol_mirrors = compile_profile_policy(
        {
            "execution": {
                "allowed_images": ["image://acme/fin/prod/*"],
                "allowed_image_registries": ["docker.io/library", "mirror.gcr.io/library"],
            }
        }
    )
    b_mir = ResourceBroker([hub_pin], profile=pol_mirrors)
    g_mir, m_mir, _ = b_mir.authorize_container_image(scope_prod, hub_pin, catalog=cat, env="prod", mode="strict")
    assert g_mir.granted and m_mir is not None

    # #6: Raw OCI refs in strict mode require @sha256: digest in both Broker and ImageResolver.ensure_image
    b_raw = ResourceBroker([])
    g_raw, _, _ = b_raw.authorize_container_image(
        scope_prod, "python:3.13-slim", catalog=cat, env="prod", mode="strict"
    )
    assert not g_raw.granted and "digest-pinned" in g_raw.reason
    with pytest.raises(RunSettingError, match="digest-pinned"):
        ImageResolver(docker_bin="/bin/true").ensure_image(
            Grant("g-r", "python:3.13-slim", "pinned_read", "grant", "ok", None, "test"),
            None,
            None,
            catalog=cat,
            env="prod",
            mode="strict",
            raw_image_ref="python:3.13-slim",
        )

    # #7: provui/worker.py confinement checks image:// and source.repo even when code.yaml omits attestation
    from provui.worker import _assert_run_file_confined

    _assert_run_file_confined(cat, rf, mode="strict", runtime="single_container")


def test_r3_unified_validation_non_container_guard_cli_and_repodigest_scoping(tmp_path: Path) -> None:
    """Regressions for R3 #2-#7: catalog=None pinned_uri forge, strict raw tag, non-container, _validate_plan, CLI."""
    from provrun.cli import _dry_run_preflight
    from provrun.context import RunContext
    from provrun.spec import RunSpec

    cat, _ = _make_catalog(
        tmp_path,
        extra_yaml=("registries:\n  docker.io:\n    mirrors:\n      - mirror.gcr.io\n"),
    )
    repo_uri = "code://acme/fin/prod/worker-src"
    src_commit = _seed_code_source(cat, repo_uri, tmp_path)

    img_m = ImageManifest(
        kind="worker",
        name="finworker",
        digest=DIGEST_A,
        user="1000:1000",
        source=ImageSource(kind="registry", ref="docker.io/library/python:3.13-slim", registry="docker.io"),
        attestation=ImageAttestation(kind="mounted_source"),
    )
    img_pin, _ = write_image(cat, "image://acme/fin/prod/finworker", img_m)
    img_rec = read_image(cat, img_pin, mode="strict")
    code_m = CodeManifest(
        kind="workflow",
        name="fin-pkg",
        source=CodeSource(repo=repo_uri, commit=src_commit),
        container=ContainerRuntime(image=img_pin, entrypoint=("python", "/code/worker.py")),
    )
    code_pin, _ = write_code_pkg(cat, "code+pkg://acme/fin/prod/fin-pkg", code_m)
    rf = RunFile(
        settings=RunSettings(org="acme", domain="fin", env="prod", actor="alice"),
        agent=AgentSpec(name="fin", backend="workflow", model=code_pin, prompt="hi", settings={"runtime": "docker"}),
    )

    # #2: run_container_worker with catalog=None rejects forged image_pinned_uri pointing to a different image!
    ext_cm = CodeManifest(
        kind="workflow",
        name="ext-pkg",
        source=CodeSource(repo=repo_uri, commit=src_commit),
        container=ContainerRuntime(
            image="image://acme/fin/prod/ext/docker.io/library/python/3.13-slim",
            entrypoint=("python", "/code/worker.py"),
        ),
    )
    ctx = RunContext.open(
        org="acme",
        domain="fin",
        env="prod",
        actor="alice",
        broker=StubBroker([], physical_schemes=cat.stores.keys()),
        resolver=None,  # type: ignore[arg-type]
        catalog=cat,
        runs_root=tmp_path / "runs",
    )
    in_d, out_d, scr_d = tmp_path / "in", tmp_path / "out", tmp_path / "scr"
    for d in (in_d, out_d, scr_d):
        d.mkdir()
    rs = RunSpec(run_id=ctx.run_id, inputs=[], input_dir=in_d, output_dir=out_d, scratch_dir=scr_d)
    forged_pin_ctx = ResolvedImageContext(
        image_resolved_ref=f"docker.io/library/python@{DIGEST_A}",
        image_id=IMG_ID_1,
        image_uri="image://acme/fin/prod/ext/docker.io/library/python/3.13-slim",
        image_pinned_uri="image://acme/fin/prod/finworker?at=commit:1111111",
        image_digest=DIGEST_A,
        user="1000:1000",
        attestation_kind="mounted_source",
        attestation_verified=True,
    )
    pol_strict = compile_profile_policy(
        {"execution": {"allowed_images": ["image://acme/fin/prod/*"], "allow_external_images": False}}
    )
    with pytest.raises(RunSettingError, match="conflicts with"):
        asyncio.run(
            run_container_worker(
                ctx,
                rs,
                WorkerRequest(run_id=ctx.run_id, prompt="hi", instructions=""),
                manifest=ext_cm,
                code_dir=in_d,
                mode="strict",
                profile=pol_strict,
                resolved_image=forged_pin_ctx,
                catalog=None,
            )
        )
    ctx.finish()

    # #3: strict raw :tag image cannot bypass digest pinning by passing a forged ResolvedImageContext
    raw_tag_cm = CodeManifest(
        kind="workflow",
        name="raw-tag",
        source=CodeSource(repo=repo_uri, commit=src_commit),
        container=ContainerRuntime(image="python:3.13-slim", entrypoint=("python", "/code/worker.py")),
    )
    raw_tag_pin, _ = write_code_pkg(cat, "code+pkg://acme/fin/prod/raw-tag", raw_tag_cm)
    raw_rf = RunFile(
        settings=rf.settings,
        agent=AgentSpec(name="fin", backend="workflow", model=raw_tag_pin, prompt="hi", settings={"runtime": "docker"}),
    )
    forged_raw_ctx = ResolvedImageContext(
        image_resolved_ref="python:3.13-slim",
        image_id=IMG_ID_1,
        image_digest=DIGEST_A,
        user="1000:1000",
        attestation_kind="mounted_source",
        attestation_verified=True,
    )
    with pytest.raises(RunSettingError, match="digest-pinned"):
        asyncio.run(
            run_agent(
                raw_rf.agent,
                catalog=cat,
                org="acme",
                domain="fin",
                env="prod",
                actor="alice",
                mode="strict",
                runs_root=tmp_path / "runs",
                resolved_image=forged_raw_ctx,
            )
        )

    # #4: non-container run rejects resolved_image so sandbox_started never gets forged container provenance
    non_cont_agent = AgentSpec(
        name="llm",
        backend="litellm",
        model="gpt-4o-mini",
        prompt="hi",
        settings={"mock_response": "hello"},
    )
    valid_ctx = ResolvedImageContext(
        image_resolved_ref=f"docker.io/library/python@{DIGEST_A}",
        image_id=IMG_ID_1,
        image_uri=img_rec.uri,
        image_pinned_uri=img_rec.pinned_uri,
        image_yaml_sha256=img_rec.sha256,
        image_digest=DIGEST_A,
        user="1000:1000",
        attestation_kind="mounted_source",
        attestation_verified=True,
    )
    with pytest.raises(RunSettingError, match="single_container"):
        asyncio.run(
            run_agent(
                non_cont_agent,
                catalog=cat,
                org="acme",
                domain="fin",
                env="dev",
                actor="alice",
                runs_root=tmp_path / "runs",
                resolved_image=valid_ctx,
            )
        )

    # #5: LocalDockerOrchestrator._validate_plan checks mapped mirrors, user, attestation, and bad resolved_image
    pol_bad_mirror = compile_profile_policy(
        {
            "execution": {
                "allowed_runtimes": ["single_container"],
                "allowed_image_registries": ["docker.io/library"],  # omits mirror.gcr.io/library!
            }
        }
    )
    plan_mirror_fail = ExecutionPlan(
        kind="single_run",
        run_settings=rf.settings,
        runtime_config=RuntimeConfig(topology="single_container", image=img_pin),
        profile=pol_bad_mirror,
        payload={"mode": "strict"},
    )
    with pytest.raises(RunSettingError, match="allowed registries"):
        LocalDockerOrchestrator(work_dir=tmp_path / "ex-m", catalog=cat)._validate_plan(plan_mirror_fail)

    plan_bad_pre = ExecutionPlan(
        kind="single_run",
        run_settings=rf.settings,
        runtime_config=RuntimeConfig(topology="single_container", image=img_pin),
        payload={"mode": "strict", "resolved_image": {"image_id": IMG_ID_1}},  # missing image_resolved_ref
    )
    with pytest.raises(RunSettingError, match="non-empty image_resolved_ref"):
        LocalDockerOrchestrator(work_dir=tmp_path / "ex-b", catalog=cat)._validate_plan(plan_bad_pre)

    # #6: cli._dry_run_preflight resolves image:// digest cleanly in strict mode
    dry = _dry_run_preflight(
        rf,
        catalog=cat,
        store=None,
        store_uri=None,
        mode="strict",
        bundle_scheme=None,
        app=None,
        project=None,
        profile_pin=None,
        runtime="single_container",
    )
    assert dry["agent"]["image_digest"] == DIGEST_A
    assert dry["agent"]["container_image"] == f"docker.io/library/python@{DIGEST_A}"

    # #7: ensure_image pull filters RepoDigests by _repo_aliases so unrelated repo with same digest is ignored
    docker_multi_rd = _write_fake_executable(
        tmp_path / "docker-multi-rd",
        f"""
        import json, sys
        state = {str(tmp_path / "multi_pulled.flag")!r}
        args = sys.argv[1:]
        if args[:2] == ["image", "inspect"]:
            if __import__("pathlib").Path(state).exists():
                print(json.dumps([{{
                    "Id": {IMG_ID_1!r},
                    "RepoDigests": [
                        "unrelated.io/other@{DIGEST_A}",
                        "mirror.gcr.io/library/python@{DIGEST_A}",
                    ],
                }}]))
                sys.exit(0)
            sys.exit(1)
        if args[:1] == ["images"]:
            print("")
            sys.exit(0)
        if args[:2] == ["pull", "-q"]:
            __import__("pathlib").Path(state).write_text("ok")
            sys.exit(0)
        """,
    )
    res_multi = ImageResolver(docker_bin=docker_multi_rd).ensure_image(
        Grant("gm", img_rec.uri, "pinned_read", "grant", "ok", None, "test"),
        img_rec,
        None,
        catalog=cat,
        env="prod",
        mode="strict",
    )
    assert res_multi.image_resolved_ref == f"mirror.gcr.io/library/python@{DIGEST_A}"


def test_r4_cross_tenant_registry_and_provcat_error_guards(tmp_path: Path) -> None:
    """R4 #1: Broker uses ctx.org for tenant registry lookup and catches ProvcatError cleanly."""
    from provcat import Catalog, ResolveError, YamlConfig

    from provrun.access import Broker
    from provrun.image_resolver import _safe_registry_config

    # Multi-tenant catalog with separate acme and globex registries:
    cfg = tmp_path / "tenants_provcat.yaml"
    img_scheme = {
        "parts": ["org", "domain", "env"],
        "rest": "path",
        "pass_selector": True,
        "tenant": "org",
        "match": {"org": "[a-z0-9]{1,20}"},
        "target": "local-{org}:///images/{org}/{domain}/{env}/{path}",
    }
    YamlConfig(cfg, writable=True).save(
        {
            "schemes": {"image": img_scheme},
            "admin": {
                "stores": {
                    "local-shared": {"driver": "file", "root": str(tmp_path / "shared_store"), "versioned": True}
                },
            },
            "tenants": {
                "acme": {
                    "stores": {
                        "local-acme": {"driver": "file", "root": str(tmp_path / "acme_store"), "versioned": True}
                    },
                    "registries": {
                        "ghcr.io": {"username": "acme-user", "credential_ref": "env:ACME_REG_TOK"},
                    },
                },
                "globex": {
                    "stores": {
                        "local-globex": {"driver": "file", "root": str(tmp_path / "globex_store"), "versioned": True}
                    },
                    "registries": {
                        "ghcr.io": {"username": "globex-secret-user", "credential_ref": "env:GLOBEX_REG_TOK"},
                    },
                },
            },
        }
    )
    admin_cat = Catalog.open(str(cfg))
    img_m = ImageManifest(
        kind="worker",
        name="shared",
        digest=DIGEST_A,
        source=ImageSource(kind="registry", ref="ghcr.io/globex/shared:v1", registry="ghcr.io"),
        attestation=ImageAttestation(kind="mounted_source"),
    )
    img_pin, _ = write_image(admin_cat, "image://globex/fin/prod/shared", img_m)
    acme_cat = Catalog.open(str(cfg), tenant="acme")
    acme_pin, _ = write_image(acme_cat, "image://acme/fin/prod/shared", img_m)

    sm = LocalEnvSecretsManager(environ={"ACME_REG_TOK": "acme-secret", "GLOBEX_REG_TOK": "globex-secret"})

    class _CrossOrgBroker(Broker):
        def decide(self, ctx, uri, access, kind):  # type: ignore[override]
            return Grant("g-allow", uri, access, "grant", "cross-org test", None, "cross_org")

    # 1a. Admin catalog + ctx.org='acme' reading image://globex/... MUST lease acme's credential, never globex's
    broker_admin = _CrossOrgBroker()
    scope_acme = RunScope("r-acme", "acme", "fin", "prod", "alice")
    g_ok, _m_ok, lease = broker_admin.authorize_container_image(
        scope_acme, img_pin, catalog=admin_cat, env="prod", mode="strict", secrets_manager=sm
    )
    assert g_ok.granted
    assert lease is not None
    assert lease.ref == "env:ACME_REG_TOK"
    assert lease.env_vars["ACME_REG_TOK"] == "acme-secret"
    sm.revoke(lease)

    # 1b. Tenant-scoped catalog ('acme') receiving ctx.org='globex' raises ResolveError inside registry_config ->
    #     Broker.authorize_container_image MUST translate ProvcatError to a clean deny Grant (not unhandled crash).
    scope_globex = RunScope("r-globex", "globex", "fin", "prod", "bob")
    g_deny, _, _ = broker_admin.authorize_container_image(
        scope_globex, acme_pin, catalog=acme_cat, env="prod", mode="strict", secrets_manager=sm
    )
    assert not g_deny.granted
    assert "tenant" in g_deny.reason.lower() or "globex" in g_deny.reason.lower()

    # 1c. Raw ref with cross-tenant ctx.org on tenant-scoped catalog also denies cleanly
    g_raw_deny, _, _ = broker_admin.authorize_container_image(
        scope_globex,
        f"ghcr.io/globex/shared@{DIGEST_A}",
        catalog=acme_cat,
        env="prod",
        mode="strict",
        secrets_manager=sm,
    )
    assert not g_raw_deny.granted

    # 1d. _safe_registry_config translates ProvcatError -> RunSettingError
    with pytest.raises(ResolveError):
        acme_cat.registry_config("ghcr.io", tenant="globex")
    with pytest.raises(RunSettingError):
        _safe_registry_config(acme_cat, "ghcr.io", tenant="globex")


def test_r4_mirrors_uri_scheme_sha256_selector_and_dirty_strict(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """R4 #2-#5: cmd_sweep SM, mapped mirrors in gate/worker, image scheme, ?at=sha256:, strict dirty."""
    from provcat import AccessDenied
    from provcat.hooks import Context as HookContext
    from provcat.hooks import Request as HookRequest

    from provrun.docker_orchestrator import run_container_worker
    from provrun.image_resolver import _verify_resolved_image_matches_runtime

    cat, cfg_path = _make_catalog(tmp_path)
    repo_uri = "code://acme/fin/prod/worker-src"
    src_commit = _seed_code_source(cat, repo_uri, tmp_path)

    img_m = ImageManifest(
        kind="worker",
        name="mirrored",
        digest=DIGEST_A,
        user="1000:1000",
        source=ImageSource(
            kind="registry",
            ref="python:3.13-slim",
            registry="docker.io",
            mirrors=("mirror.gcr.io",),
        ),
        attestation=ImageAttestation(kind="mounted_source"),
    )
    img_pin, _ = write_image(cat, "image://acme/fin/prod/mirrored", img_m)
    img_rec = read_image(cat, img_pin, mode="strict")
    code_m = CodeManifest(
        kind="workflow",
        name="mir-pkg",
        source=CodeSource(repo=repo_uri, commit=src_commit),
        container=ContainerRuntime(image=img_pin, entrypoint=("python", "/code/worker.py")),
    )
    code_pin, _ = write_code_pkg(cat, "code+pkg://acme/fin/prod/mir-pkg", code_m)

    # R4 #3a: image_registry_gate maps bare mirror host 'mirror.gcr.io' -> 'mirror.gcr.io/library/python@...'
    pol_allow_mir = compile_profile_policy(
        {
            "execution": {
                "allowed_runtimes": ["single_container"],
                "allowed_image_registries": ["docker.io/library", "mirror.gcr.io/library"],
            }
        }
    )
    pol_deny_mir = compile_profile_policy(
        {
            "execution": {
                "allowed_runtimes": ["single_container"],
                "allowed_image_registries": ["docker.io/library"],
            }
        }
    )
    raw_dict = img_m.to_dict()
    req_ok = HookRequest(
        spot="admit",
        logical=img_rec.uri,
        args={"kind": "image", "manifest": raw_dict, "policy": pol_allow_mir, "mode": "strict", "checks": []},
    )
    hctx = HookContext(app=None, principal="alice", tenant="acme")
    assert image_registry_gate(hctx, req_ok, lambda _r: "ok") == "ok"
    req_bad = HookRequest(
        spot="admit",
        logical=img_rec.uri,
        args={"kind": "image", "manifest": raw_dict, "policy": pol_deny_mir, "mode": "strict", "checks": []},
    )
    with pytest.raises(AccessDenied, match="allowed registries"):
        image_registry_gate(hctx, req_bad, lambda _r: "ok")

    # R4 #4a: LocalDockerOrchestrator._validate_plan enforces profile.check_uri_scheme('image')
    pol_no_img_scheme = compile_profile_policy(
        {
            "execution": {"allowed_runtimes": ["single_container"]},
            "access": {"allowed_schemes": ["data", "code+pkg", "code", "run"]},
        }
    )
    plan_no_scheme = ExecutionPlan(
        kind="single_run",
        run_settings=RunSettings(org="acme", domain="fin", env="prod", actor="alice"),
        runtime_config=RuntimeConfig(topology="single_container", image=img_pin),
        profile=pol_no_img_scheme,
        payload={"mode": "strict"},
    )
    with pytest.raises(RunSettingError, match="scheme.*image|image.*not allowed"):
        LocalDockerOrchestrator(work_dir=tmp_path / "ex-s", catalog=cat)._validate_plan(plan_no_scheme)

    # R4 #5a: _verify_resolved_image_matches_runtime enforces ?at=sha256: and ?at=commit: even when catalog=None
    good_ctx = ResolvedImageContext(
        image_resolved_ref=f"docker.io/library/python@{DIGEST_A}",
        image_id=IMG_ID_1,
        image_uri=img_rec.uri,
        image_pinned_uri=img_rec.pinned_uri,
        image_yaml_sha256=img_rec.sha256,
        image_source_kind="registry",
        image_digest=DIGEST_A,
        user="1000:1000",
        attestation_kind="mounted_source",
        attestation_verified=True,
    )
    with pytest.raises(RunSettingError, match="selector"):
        _verify_resolved_image_matches_runtime(
            good_ctx,
            None,
            image_ref_or_uri=f"{img_rec.uri}?at={DIGEST_B}",
            catalog=None,
            mode="strict",
        )
    unpinned_ctx = ResolvedImageContext(
        image_resolved_ref=f"docker.io/library/python@{DIGEST_A}",
        image_id=IMG_ID_1,
        image_uri=img_rec.uri,
        image_pinned_uri="",
        image_source_kind="registry",
        image_digest=DIGEST_A,
        user="1000:1000",
        attestation_kind="mounted_source",
        attestation_verified=True,
    )
    with pytest.raises(RunSettingError, match="missing for commit-pinned"):
        _verify_resolved_image_matches_runtime(
            unpinned_ctx,
            None,
            image_ref_or_uri=img_pin,
            catalog=None,
            mode="strict",
        )

    # R4 #3b, #4b, #5b: run_container_worker checks uri scheme, mapped mirrors, and strict+dirty
    from provrun.context import RunContext
    from provrun.resolve import ProvcatResolver
    from provrun.spec import RunSpec

    in_d = tmp_path / "wk_in"
    out_d = tmp_path / "wk_out"
    scr_d = tmp_path / "wk_scr"
    for d in (in_d, out_d, scr_d):
        d.mkdir()
    ctx = RunContext.open(
        org="acme",
        domain="fin",
        env="prod",
        actor="alice",
        broker=ResourceBroker([img_pin, code_pin]),
        resolver=ProvcatResolver(cat),
        runs_root=tmp_path / "runs",
        catalog=cat,
        mode="strict",
    )
    wk_spec = RunSpec(
        run_id=ctx.run_id,
        inputs=[],
        input_dir=in_d,
        output_dir=out_d,
        scratch_dir=scr_d,
    )
    wk_req = WorkerRequest(run_id=ctx.run_id, prompt="hi", instructions="")
    try:
        # #4b: check_uri_scheme('image') on both resolved_image=good_ctx and resolved_image=None
        with pytest.raises(RunSettingError, match="scheme.*image|image.*not allowed"):
            asyncio.run(
                run_container_worker(
                    ctx,
                    wk_spec,
                    wk_req,
                    manifest=code_m,
                    code_dir=tmp_path,
                    profile=pol_no_img_scheme,
                    mode="strict",
                    catalog=cat,
                    resolved_image=good_ctx,
                )
            )
        with pytest.raises(RunSettingError, match="scheme.*image|image.*not allowed"):
            asyncio.run(
                run_container_worker(
                    ctx,
                    wk_spec,
                    wk_req,
                    manifest=code_m,
                    code_dir=tmp_path,
                    profile=pol_no_img_scheme,
                    mode="strict",
                    catalog=cat,
                    resolved_image=None,
                )
            )
        # #3b: mapped mirror 'mirror.gcr.io/library/python@...' denied by pol_deny_mir before docker runs
        with pytest.raises(RunSettingError, match="allowed registries"):
            asyncio.run(
                run_container_worker(
                    ctx,
                    wk_spec,
                    wk_req,
                    manifest=code_m,
                    code_dir=tmp_path,
                    profile=pol_deny_mir,
                    mode="strict",
                    catalog=cat,
                    resolved_image=None,
                )
            )
        # #5b: strict + dirty=True rejected in run_container_worker when resolved_image is None + image_manifest present
        fake_docker = _write_fake_executable(
            tmp_path / "docker-r4-dirty",
            f"""
            import json, sys
            args = sys.argv[1:]
            if args[:2] == ["image", "inspect"]:
                print(json.dumps([{{"Id": {IMG_ID_1!r}, "RepoDigests": ["docker.io/library/python@{DIGEST_A}"]}}]))
                sys.exit(0)
            sys.exit(1)
            """,
        )
        with pytest.raises(RunSettingError, match="dirty local code"):
            asyncio.run(
                run_container_worker(
                    ctx,
                    wk_spec,
                    wk_req,
                    manifest=code_m,
                    code_dir=tmp_path,
                    dirty=True,
                    mode="strict",
                    catalog=cat,
                    docker_bin=fake_docker,
                    resolved_image=None,
                )
            )
    finally:
        ctx.finish("test cleanup")

    # R4 #2: cmd_sweep creates a SecretsManager for code+pkg:// / single_container setups
    from provrun.cli import cmd_sweep

    sweep_yaml = tmp_path / "sweep_code.yaml"
    sweep_yaml.write_text(
        "run:\n"
        "  org: acme\n"
        "  domain: fin\n"
        "  env: prod\n"
        "  actor: alice\n"
        "setups:\n"
        "  - name: s1\n"
        "    backend: workflow\n"
        f"    model: {code_pin}\n"
        "    runtime: docker\n"
        "questions:\n"
        "  - id: q1\n"
        "    prompt: hi\n",
        encoding="utf-8",
    )
    captured_sm: list[Any] = []

    class _FakeSweepResult:
        failed = 0
        skipped_dependency = 0

        def to_dict(self) -> dict[str, Any]:
            return {"failed": 0, "skipped_dependency": 0}

    async def _fake_run_sweep(*_a: Any, **kw: Any) -> Any:
        captured_sm.append(kw.get("secrets_manager"))
        return _FakeSweepResult()

    import provrun.sweep as sweep_mod

    monkeypatch.setattr(sweep_mod, "run_sweep", _fake_run_sweep)
    ns = type(
        "Args",
        (),
        {
            "sweepfile": str(sweep_yaml),
            "config": str(cfg_path),
            "tenant": None,
            "store": None,
            "runs": str(tmp_path / "runs"),
            "mode": "lenient",
            "bundle_scheme": None,
            "policy": None,
            "app": None,
            "project": None,
            "profile_pin": None,
            "no_skip_existing": False,
            "max_parallel": 1,
            "runtime": None,
            "surface": None,
            "external_facing": False,
            "code_dir": None,
            "session_id": None,
            "allow_loopback_mcp": False,
            "tools_dir": None,
            "node_cache": None,
            "executions_db": str(tmp_path / "exec.db"),
            "isolated": False,
        },
    )()
    assert cmd_sweep(ns) == 0
    assert captured_sm and captured_sm[0] is not None


def test_prb_provrun_module_branch_coverage(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Cover remaining PR B branches across secrets, sweep, executors, worker, code_pkg, access, docker, runner."""
    from provrun.code_pkg import _validate_oci_image_ref
    from provrun.context import RunContext
    from provrun.docker_orchestrator import run_container_worker
    from provrun.executors import DagRunExecutor
    from provrun.resolve import ProvcatResolver
    from provrun.runner import _own_resource_uri
    from provrun.spec import RunSpec
    from provrun.sweep import _find_existing_cell_run

    # 1. secrets.py (lines 153, 157): double revoke + register_temp_path after already revoked
    sm_sec = LocalEnvSecretsManager(environ={"K": "v"})
    lease_sec = sm_sec.resolve("env:K")
    sm_sec.revoke(lease_sec)
    sm_sec.revoke(lease_sec)  # already_revoked = True (line 153)
    late_tmp = tmp_path / "late_auth_dir"
    late_tmp.mkdir()
    (late_tmp / "config.json").write_text("{}", encoding="utf-8")
    sm_sec.register_temp_path(lease_sec.lease_id, late_tmp)  # immediately purged (line 157)
    assert not late_tmp.exists()

    cat, cfg_path = _make_catalog(
        tmp_path,
        extra_yaml=(
            "registries:\n"
            "  local.reg:\n"
            "    insecure_http: true\n"
            "    username: dev\n"
            "    credential_ref: env:LOCAL_REG_TOK\n"
            "  ghcr.io:\n"
            "    username: bot\n"
            "    credential_ref: env:MISSING_REG_TOK\n"
            "    mirrors:\n"
            "      - mirror.gcr.io\n"
        ),
    )
    repo_uri = "code://acme/fin/prod/cov-src"
    src_commit = _seed_code_source(cat, repo_uri, tmp_path)

    img_reg = ImageManifest(
        kind="worker",
        name="cov-img",
        digest=DIGEST_A,
        user="1000:1000",
        source=ImageSource(kind="registry", ref="ghcr.io/acme/cov:v1", registry="ghcr.io"),
        attestation=ImageAttestation(kind="mounted_source"),
    )
    img_pin, _ = write_image(cat, "image://acme/fin/prod/cov-img", img_reg)
    img_rec = read_image(cat, img_pin, mode="strict")

    img_local = ImageManifest(
        kind="worker",
        name="cov-local",
        image_id=IMG_ID_1,
        source=ImageSource(kind="local_daemon", ref="local/cov:dev"),
        attestation=ImageAttestation(kind="none"),
    )
    img_local_pin, _ = write_image(cat, "image://acme/fin/dev/cov-local", img_local)

    img_unpinned = ImageManifest(
        kind="worker",
        name="cov-unpinned",
        source=ImageSource(kind="registry", ref="ghcr.io/acme/cov:latest", registry="ghcr.io"),
        attestation=ImageAttestation(kind="none"),
    )
    img_unpinned_pin, _ = write_image(cat, "image://acme/fin/dev/cov-unpinned", img_unpinned)

    img_insec = ImageManifest(
        kind="worker",
        name="cov-insec",
        digest=DIGEST_A,
        source=ImageSource(kind="registry", ref="local.reg/acme/cov:v1", registry="local.reg"),
        attestation=ImageAttestation(kind="mounted_source"),
    )
    img_insec_pin, _ = write_image(cat, "image://acme/fin/prod/cov-insec", img_insec)

    code_m = CodeManifest(
        kind="workflow",
        name="cov-pkg",
        source=CodeSource(repo=repo_uri, commit=src_commit),
        container=ContainerRuntime(image=img_pin, entrypoint=("python", "/code/worker.py")),
    )
    code_pin, _ = write_code_pkg(cat, "code+pkg://acme/fin/prod/cov-pkg", code_m)

    # 2. code_pkg.py (lines 195-196, 204, 227, 238, 251, 255, 292, 310, 315-316, 325, 331, 339, 357)
    with pytest.raises(RunSettingError, match="invalid image:// URI"):
        _validate_oci_image_ref("image://bad", field_name="image")
    with pytest.raises(RunSettingError, match="valid image ref"):
        _validate_oci_image_ref("not a valid ref!", field_name="image")
    with pytest.raises(RunSettingError, match="attestation"):
        ContainerRuntime(image="ghcr.io/acme/x:v1", entrypoint=("python",), attestation="bogus")
    ct_cat_none_user = ContainerRuntime(image=img_pin, entrypoint=("python",), user=None)
    assert ct_cat_none_user.user is None
    assert ct_cat_none_user.is_catalog_image() is True
    assert ct_cat_none_user.has_digest_pin() is False
    assert ContainerRuntime(image=f"image://acme/fin/prod/cov-img?at={DIGEST_A}", entrypoint=("p",)).has_digest_pin()
    from provrun.code_pkg import LocalUvRuntime

    no_ct_m = CodeManifest(
        kind="workflow",
        name="no-ct",
        source=CodeSource(repo=repo_uri, commit=src_commit),
        local_uv=LocalUvRuntime(entrypoint=("python", "worker.py")),
    )
    with pytest.raises(RunSettingError, match="no runtime.container"):
        resolve_container_runtime(no_ct_m, catalog=cat, mode="lenient")
    with pytest.raises(RunSettingError, match="catalog is required"):
        resolve_container_runtime(code_m, catalog=None, mode="lenient")
    missing_ct_m = CodeManifest(
        kind="workflow",
        name="miss-ct",
        source=CodeSource(repo=repo_uri, commit=src_commit),
        container=ContainerRuntime(image="image://acme/fin/prod/does-not-exist", entrypoint=("p",)),
    )
    with pytest.raises(RunSettingError, match="cannot resolve container image"):
        resolve_container_runtime(missing_ct_m, catalog=cat, mode="lenient")
    override_ct_m = CodeManifest(
        kind="workflow",
        name="ovr-ct",
        source=CodeSource(repo=repo_uri, commit=src_commit),
        container=ContainerRuntime(image=img_pin, entrypoint=("p",), user="2000:2000", attestation="cosign"),
    )
    ovr_rt = resolve_container_runtime(override_ct_m, catalog=cat, mode="lenient")
    assert ovr_rt.user == "2000:2000" and ovr_rt.attestation == "cosign"
    img_root_m = ImageManifest(
        kind="worker",
        name="cov-root",
        digest=DIGEST_A,
        user="0:0",
        source=ImageSource(kind="registry", ref="ghcr.io/acme/root:v1", registry="ghcr.io"),
        attestation=ImageAttestation(kind="mounted_source"),
    )
    import yaml as _yaml

    root_yaml = tmp_path / "root_image.yaml"
    root_yaml.write_text(_yaml.safe_dump(img_root_m.to_dict()), encoding="utf-8")
    cat.put("image://acme/fin/prod/cov-root/image.yaml", root_yaml)
    root_commit = cat.commit("image://acme/fin/prod/cov-root", "seed").selector.value
    img_root_pin = f"image://acme/fin/prod/cov-root?at=commit:{root_commit}"
    root_ct_m = CodeManifest(
        kind="workflow",
        name="root-ct",
        source=CodeSource(repo=repo_uri, commit=src_commit),
        container=ContainerRuntime(image=img_root_pin, entrypoint=("p",)),
    )
    with pytest.raises(RunSettingError, match="forbids root container user"):
        resolve_container_runtime(root_ct_m, catalog=cat, mode="strict")
    local_ct_m = CodeManifest(
        kind="workflow",
        name="loc-ct",
        source=CodeSource(repo=repo_uri, commit=src_commit),
        container=ContainerRuntime(image=img_local_pin, entrypoint=("p",)),
    )
    loc_rt = resolve_container_runtime(local_ct_m, catalog=cat, mode="lenient")
    assert loc_rt.resolved_ref == IMG_ID_1

    # 3. sweep.py (lines 912-913): unresolvable image:// in _find_existing_cell_run returns None safely
    miss_code_pin, _ = write_code_pkg(cat, "code+pkg://acme/fin/prod/miss-ct", missing_ct_m)
    assert (
        _find_existing_cell_run(
            None,  # type: ignore[arg-type]
            agent_id="m",
            spec_hash="h",
            experiment=None,
            app=None,
            mode="lenient",
            bundle_scheme=None,
            parent_run=None,
            prompt="hi",
            expected_inputs=(),
            catalog=cat,
            env="prod",
            agent_spec=AgentSpec(name="m", backend="workflow", model=miss_code_pin, prompt="hi"),
            expected_runtime="single_container",
        )
        is None
    )

    # 4. executors.py (lines 338, 340): DagRunExecutor.run with raw OCI image in runtime_config
    mock_sw = SweepSpec.from_dict(
        {
            "run": {"org": "acme", "domain": "fin", "env": "dev", "actor": "alice"},
            "setups": [{"name": "s1", "backend": "litellm", "model": "mock/m", "settings": {"mock_response": "ok"}}],
            "questions": [{"id": "q1", "prompt": "hi"}],
        }
    )
    exec_dag = DagRunExecutor(
        mock_sw,
        catalog=cat,
        runs_root=tmp_path / "dag_runs",
        runtime_config=RuntimeConfig(topology="single_container", image=f"ghcr.io/acme/cov@{DIGEST_A}"),
    )
    dag_res = asyncio.run(exec_dag.execute())
    assert dag_res.executed == 1

    # 5. orchestrator_worker.py (lines 104, 106, 140, 142): resolved_image deserialization for single_run & dag_sweep
    good_ctx = ResolvedImageContext(
        image_resolved_ref=f"ghcr.io/acme/cov@{DIGEST_A}",
        image_id=IMG_ID_1,
        image_uri=img_rec.uri,
        image_pinned_uri=img_rec.pinned_uri,
        image_yaml_sha256=img_rec.sha256,
        image_source_kind="registry",
        image_digest=DIGEST_A,
        user="1000:1000",
        attestation_kind="mounted_source",
        attestation_verified=True,
    )
    seen_ow: list[Any] = []

    import provrun.orchestrator_worker as ow_mod

    class _FakeSingleExec:
        def __init__(self, *_a: Any, **kw: Any) -> None:
            seen_ow.append(("run", kw.get("resolved_image")))

        def execute_sync(self) -> Any:
            return type("O", (), {"status": "completed", "error": None, "run_id": "r-ow", "to_dict": lambda s: {}})()

    class _FakeDagExec:
        def __init__(self, *_a: Any, **kw: Any) -> None:
            seen_ow.append(("sweep", kw.get("resolved_image")))

        def execute_sync(self) -> Any:
            return type(
                "S",
                (),
                {"failed": 0, "skipped_dependency": 0, "cells": (), "dag_run_id": None, "to_dict": lambda s: {}},
            )()

    monkeypatch.setattr(ow_mod, "SingleRunExecutor", _FakeSingleExec)
    monkeypatch.setattr(ow_mod, "DagRunExecutor", _FakeDagExec)
    rf_min = {
        "run": {"org": "acme", "domain": "fin", "env": "prod", "actor": "alice"},
        "agent": {"name": "a", "backend": "workflow", "model": code_pin, "prompt": "hi"},
    }
    sw_min = {
        "run": {"org": "acme", "domain": "fin", "env": "prod", "actor": "alice"},
        "setups": [{"name": "s1", "backend": "workflow", "model": code_pin}],
        "questions": [{"id": "q1", "prompt": "hi"}],
    }
    from provrun.orchestrator import ExecutionHandle, SqliteExecutionStore

    ow_store = SqliteExecutionStore(tmp_path / "ow_exec.db")
    ow_store.upsert(
        ExecutionHandle(
            execution_id="exec-ow-1",
            orchestrator_name="local_process",
            kind="single_run",
            status="queued",
            topology="local_process",
        )
    )
    ow_store.upsert(
        ExecutionHandle(
            execution_id="exec-ow-2",
            orchestrator_name="local_process",
            kind="dag_sweep",
            status="queued",
            topology="local_process",
        )
    )
    p1 = tmp_path / "ow_run.json"
    p1.write_text(
        json.dumps(
            {
                "execution_id": "exec-ow-1",
                "kind": "single_run",
                "executions_db": str(tmp_path / "ow_exec.db"),
                "event_log_path": str(tmp_path / "ow1.events.jsonl"),
                "result_path": str(tmp_path / "ow1.result.json"),
                "payload": {
                    "catalog_config": str(cfg_path),
                    "runs_root": str(tmp_path / "ow_runs"),
                    "run_file": rf_min,
                    "resolved_image": good_ctx.to_dict(),
                },
            }
        ),
        encoding="utf-8",
    )
    p2 = tmp_path / "ow_sweep.json"
    p2.write_text(
        json.dumps(
            {
                "execution_id": "exec-ow-2",
                "kind": "dag_sweep",
                "executions_db": str(tmp_path / "ow_exec.db"),
                "event_log_path": str(tmp_path / "ow2.events.jsonl"),
                "result_path": str(tmp_path / "ow2.result.json"),
                "payload": {
                    "catalog_config": str(cfg_path),
                    "runs_root": str(tmp_path / "ow_runs"),
                    "sweep_doc": sw_min,
                    "resolved_image": good_ctx.to_dict(),
                },
            }
        ),
        encoding="utf-8",
    )
    run_worker_payload(p1)
    run_worker_payload(p2)
    assert len(seen_ow) == 2 and all(isinstance(x[1], ResolvedImageContext) for x in seen_ow)

    # 6. access.py (Broker.authorize_container_image + _ProfileBoundBroker.authorize_container_image)
    scope_prod = RunScope("r-acc", "acme", "fin", "prod", "alice")
    scope_dev = RunScope("r-acc-d", "acme", "fin", "dev", "alice")
    b_all = ResourceBroker([img_pin, img_insec_pin, img_local_pin, "image://acme/fin/dev/ext/**"])
    # empty ref (387), bad image:// (397-398), decide deny (408), no catalog (410), missing manifest (413-414)
    assert not b_all.authorize_container_image(scope_prod, "", catalog=cat)[0].granted
    assert not b_all.authorize_container_image(scope_prod, "image://bad", catalog=cat)[0].granted
    assert not ResourceBroker([]).authorize_container_image(scope_prod, img_pin, catalog=cat)[0].granted
    assert not b_all.authorize_container_image(scope_prod, img_pin, catalog=None)[0].granted
    assert (
        not ResourceBroker(["image://acme/fin/prod/nope"])
        .authorize_container_image(scope_prod, "image://acme/fin/prod/nope", catalog=cat)[0]
        .granted
    )
    # second check_image deny (456-457) and insecure_http on image:// (460)
    pol_no_mir = compile_profile_policy(
        {"execution": {"allowed_runtimes": ["single_container"], "allowed_image_registries": ["ghcr.io/acme"]}}
    )
    assert (
        not ResourceBroker([img_pin], profile=pol_no_mir)
        .authorize_container_image(scope_prod, img_pin, catalog=cat, env="prod", mode="strict")[0]
        .granted
    )
    assert not b_all.authorize_container_image(scope_prod, img_insec_pin, catalog=cat, env="prod", mode="strict")[
        0
    ].granted
    # auto_register branches (497, 506-591)
    assert not b_all.authorize_container_image(scope_dev, "python:3.13", catalog=None, env="dev", auto_register=True)[
        0
    ].granted
    assert not b_all.authorize_container_image(
        scope_dev, "ghcr.io/acme/x:latest", catalog=cat, env="dev", auto_register=True, mode="lenient"
    )[0].granted  # not in allowlist
    pol_auto_deny = compile_profile_policy({"execution": {"allow_external_images": False}})
    assert (
        not ResourceBroker(["image://acme/fin/dev/ext/**"], profile=pol_auto_deny)
        .authorize_container_image(
            scope_dev, "python:3.13", catalog=cat, env="dev", auto_register=True, mode="lenient"
        )[0]
        .granted
    )
    # canonicalize_external_image_uri ConfigError (506-507)
    import provcat as _provcat

    orig_canon = _provcat.canonicalize_external_image_uri

    def _raise_canon(*_a: Any, **_kw: Any) -> str:
        raise _provcat.ConfigError("bad canon")

    monkeypatch.setattr(_provcat, "canonicalize_external_image_uri", _raise_canon)
    assert not b_all.authorize_container_image(scope_dev, "python:3.13", catalog=cat, env="dev", auto_register=True)[
        0
    ].granted
    monkeypatch.setattr(_provcat, "canonicalize_external_image_uri", orig_canon)
    # auto_register_external_image failure (540-541), registry success (543-591), insecure_http (552-553),
    # local_daemon (575-578), post-manifest profile deny (589-590), effective_registry_host error (546-547)
    sm_tok = LocalEnvSecretsManager(environ={"LOCAL_REG_TOK": "t"})
    pol_auto_ok = compile_profile_policy(
        {
            "execution": {
                "allow_external_images": True,
                "image_auto_register": True,
                "allowed_image_sources": ["registry", "local_daemon"],
                "allowed_image_registries": ["ghcr.io/acme", "mirror.gcr.io/acme", "docker.io/library"],
            }
        }
    )
    ext_py_dev = "image://acme/fin/dev/ext/docker.io/library/python/3.13"
    ext_py_prod = _provcat.canonicalize_external_image_uri(
        f"docker.io/library/python@{DIGEST_A}", org="acme", domain="fin", env="prod", mode="strict"
    )
    b_auto = ResourceBroker([ext_py_dev], profile=pol_auto_ok, secrets_manager=sm_tok)
    monkeypatch.setattr(
        ImageResolver,
        "auto_register_external_image",
        lambda *a, **kw: (_ for _ in ()).throw(ProvrunError("boom")),
    )
    assert not b_auto.authorize_container_image(scope_dev, "python:3.13", catalog=cat, env="dev", auto_register=True)[
        0
    ].granted
    monkeypatch.setattr(ImageResolver, "auto_register_external_image", lambda *a, **kw: img_rec)
    # img_rec has ghcr.io/acme + mirror.gcr.io -> hits 543-591 and then SecretError on MISSING_REG_TOK (613-614)!
    g_sec_err, _, _ = b_auto.authorize_container_image(
        scope_dev, "python:3.13", catalog=cat, env="dev", auto_register=True
    )
    assert not g_sec_err.granted and "credential resolution failed" in g_sec_err.reason
    # Same with no SecretsManager -> hits line 610
    b_auto_nosm = ResourceBroker([ext_py_dev], profile=pol_auto_ok)
    g_nosm, _, _ = b_auto_nosm.authorize_container_image(
        scope_dev, "python:3.13", catalog=cat, env="dev", auto_register=True
    )
    assert not g_nosm.granted and "no SecretsManager" in g_nosm.reason
    # local_daemon returned from pre-existing auto_register -> hits 575-578 & succeeds!
    img_local_rec = read_image(cat, img_local_pin, mode="lenient")
    monkeypatch.setattr(ImageResolver, "auto_register_external_image", lambda *a, **kw: img_local_rec)
    g_ar_loc, m_ar_loc, _ = b_auto.authorize_container_image(
        scope_dev, "python:3.13", catalog=cat, env="dev", auto_register=True
    )
    assert g_ar_loc.granted and m_ar_loc is img_local_rec
    # insecure_http on pre-existing manifest in prod/strict -> hits 552-553
    pol_auto_insec = compile_profile_policy({"execution": {"allow_external_images": True, "image_auto_register": True}})
    b_auto_insec = ResourceBroker([ext_py_prod], profile=pol_auto_insec)
    monkeypatch.setattr(ImageResolver, "auto_register_external_image", lambda *a, **kw: img_insec)
    assert not b_auto_insec.authorize_container_image(
        scope_prod, f"docker.io/library/python@{DIGEST_A}", catalog=cat, env="prod", mode="strict", auto_register=True
    )[0].granted
    # Post-manifest profile deny -> hits 589-590
    pol_auto_tight = compile_profile_policy(
        {
            "execution": {
                "allow_external_images": True,
                "image_auto_register": True,
                "allowed_image_registries": ["docker.io/library"],
            }
        }
    )
    monkeypatch.setattr(ImageResolver, "auto_register_external_image", lambda *a, **kw: img_rec)
    assert (
        not ResourceBroker([ext_py_dev], profile=pol_auto_tight)
        .authorize_container_image(scope_dev, "python:3.13", catalog=cat, env="dev", auto_register=True)[0]
        .granted
    )
    # _effective_registry_host failure inside auto_register -> hits 546-547
    bad_host_src = ImageSource(kind="registry", ref="ghcr.io/acme/x:v1", registry="ghcr.io")
    object.__setattr__(bad_host_src, "registry", "evil.io")
    bad_host_m = ImageManifest(
        kind="worker",
        name="badh",
        digest=DIGEST_A,
        source=bad_host_src,
    )
    monkeypatch.setattr(ImageResolver, "auto_register_external_image", lambda *a, **kw: bad_host_m)
    assert not b_auto.authorize_container_image(scope_dev, "python:3.13", catalog=cat, env="dev", auto_register=True)[
        0
    ].granted
    # Raw ref credential_ref lookup (605) & _ProfileBoundBroker.authorize_container_image (1280)
    g_raw_sm, _, l_raw = b_all.with_profile(
        compile_profile_policy({"execution": {"allowed_runtimes": ["single_container"]}})
    ).authorize_container_image(
        scope_dev, "local.reg/acme/x:v1", catalog=cat, env="dev", mode="lenient", secrets_manager=sm_tok
    )
    assert g_raw_sm.granted and l_raw is not None
    sm_tok.revoke(l_raw)

    # 7. docker_orchestrator.py (lines 765, 771, 785, 787, 887, 893-894, 901-947, 968, 973-977, 1252-1334)
    in_d, out_d, scr_d = tmp_path / "d_in", tmp_path / "d_out", tmp_path / "d_scr"
    for d in (in_d, out_d, scr_d):
        d.mkdir()
    sm_good = LocalEnvSecretsManager(environ={"MISSING_REG_TOK": "ok-tok"})
    ctx_d = RunContext.open(
        org="acme",
        domain="fin",
        env="prod",
        actor="alice",
        broker=ResourceBroker([img_pin, code_pin], secrets_manager=sm_good),
        resolver=ProvcatResolver(cat),
        runs_root=tmp_path / "d_runs",
        catalog=cat,
        mode="strict",
    )
    wk_spec = RunSpec(run_id=ctx_d.run_id, inputs=[], input_dir=in_d, output_dir=out_d, scratch_dir=scr_d)
    wk_req = WorkerRequest(run_id=ctx_d.run_id, prompt="hi", instructions="")
    pol_ok_all = compile_profile_policy(
        {
            "execution": {
                "allowed_runtimes": ["single_container"],
                "allowed_image_registries": ["ghcr.io/acme", "mirror.gcr.io/acme"],
            },
            "access": {"ambient_credentials_allowed": False},
        }
    )
    try:
        # 765, 771, 785: resolved_image + profile + strict dirty
        with pytest.raises(RunSettingError, match="dirty local code"):
            asyncio.run(
                run_container_worker(
                    ctx_d,
                    wk_spec,
                    wk_req,
                    manifest=code_m,
                    code_dir=tmp_path,
                    dirty=True,
                    profile=pol_ok_all,
                    mode="strict",
                    catalog=cat,
                    resolved_image=good_ctx,
                )
            )
        # 787: resolved_image + strict mounted_source missing code_dir
        with pytest.raises(RunSettingError, match="verified source snapshot"):
            asyncio.run(
                run_container_worker(
                    ctx_d,
                    wk_spec,
                    wk_req,
                    manifest=code_m,
                    code_dir=None,
                    profile=pol_ok_all,
                    mode="strict",
                    catalog=cat,
                    resolved_image=good_ctx,
                )
            )
        # 887 + 893-894: resolved_image=None + image:// with lease revoked + missing code_dir in strict
        fake_d_ok = _write_fake_executable(
            tmp_path / "docker-cov-ok",
            f"""
            import json, sys
            args = sys.argv[1:]
            if args[:1] == ["info"]:
                print("ok"); sys.exit(0)
            if args[:2] == ["image", "inspect"]:
                if args[-1] == {IMG_ID_1!r} or args[-1].startswith("ghcr.io/acme/cov"):
                    print(json.dumps([{{"Id": {IMG_ID_1!r}, "RepoDigests": ["ghcr.io/acme/cov@{DIGEST_A}"]}}]))
                    sys.exit(0)
                sys.exit(1)
            sys.exit(1)
            """,
        )
        with pytest.raises(RunSettingError, match="verified source snapshot"):
            asyncio.run(
                run_container_worker(
                    ctx_d,
                    wk_spec,
                    wk_req,
                    manifest=code_m,
                    code_dir=None,
                    mode="strict",
                    catalog=cat,
                    docker_bin=fake_d_ok,
                    secrets_manager=sm_good,
                    env_name="prod",
                )
            )
        # 901-947: raw OCI ref + ambient_credentials_allowed=False + fallback to image_id (973-975) & absent (977)
        raw_code_m = CodeManifest(
            kind="workflow",
            name="raw-pkg",
            source=CodeSource(repo=repo_uri, commit=src_commit),
            container=ContainerRuntime(
                image=f"ghcr.io/acme/cov@{DIGEST_A}",
                entrypoint=("python", "/code/worker.py"),
                attestation="mounted_source",
            ),
        )
        fake_d_id_only = _write_fake_executable(
            tmp_path / "docker-cov-id",
            f"""
            import json, sys
            args = sys.argv[1:]
            if args[:1] == ["info"]:
                print("ok"); sys.exit(0)
            if args[:2] == ["image", "inspect"]:
                if args[-1] == {IMG_ID_1!r}:
                    print(json.dumps([{{"Id": {IMG_ID_1!r}, "RepoDigests": ["ghcr.io/acme/cov@{DIGEST_A}"]}}]))
                    sys.exit(0)
                sys.exit(1)
            if args[:1] == ["run"]:
                sys.exit(1)
            sys.exit(1)
            """,
        )
        # Absent from local Docker -> hits 977
        fake_d_absent = _write_fake_executable(
            tmp_path / "docker-cov-abs",
            """
            import sys
            if sys.argv[1:2] == ["info"]:
                print("ok"); sys.exit(0)
            sys.exit(1)
            """,
        )
        with pytest.raises(ProvrunError, match="absent from local Docker"):
            asyncio.run(
                run_container_worker(
                    ctx_d,
                    wk_spec,
                    wk_req,
                    manifest=code_m,
                    code_dir=tmp_path,
                    mode="strict",
                    catalog=cat,
                    docker_bin=fake_d_absent,
                    resolved_image=good_ctx,
                )
            )
        # Fallback inspect by image_id (973-975), then docker run exits 1
        with pytest.raises(ProvrunError):
            asyncio.run(
                run_container_worker(
                    ctx_d,
                    wk_spec,
                    wk_req,
                    manifest=code_m,
                    code_dir=tmp_path,
                    mode="strict",
                    catalog=cat,
                    docker_bin=fake_d_id_only,
                    resolved_image=good_ctx,
                )
            )
        # Raw OCI + ambient_credentials_allowed=False (901-947) + invalid image_id returned by docker (968)
        fake_d_bad_id = _write_fake_executable(
            tmp_path / "docker-cov-badid",
            f"""
            import json, sys
            args = sys.argv[1:]
            if args[:1] == ["info"]:
                print("ok"); sys.exit(0)
            if args[:2] == ["image", "inspect"]:
                print(json.dumps([{{"Id": "not-a-sha", "RepoDigests": ["ghcr.io/acme/cov@{DIGEST_A}"]}}]))
                sys.exit(0)
            sys.exit(1)
            """,
        )
        with pytest.raises(ProvrunError, match="invalid image_id"):
            asyncio.run(
                run_container_worker(
                    ctx_d,
                    wk_spec,
                    wk_req,
                    manifest=raw_code_m,
                    code_dir=tmp_path,
                    profile=pol_ok_all,
                    mode="strict",
                    catalog=cat,
                    docker_bin=fake_d_bad_id,
                    secrets_manager=sm_good,
                    env_name="prod",
                )
            )
    finally:
        ctx_d.finish("cleanup")

    # LocalDockerOrchestrator._validate_plan edges (1252-1253, 1279-1280, 1287, 1291, 1296, 1304, 1334)
    orch = LocalDockerOrchestrator(work_dir=tmp_path / "orch-cov", catalog=cat)
    rs_prod = RunSettings(org="acme", domain="fin", env="prod", actor="alice")
    rs_dev = RunSettings(org="acme", domain="fin", env="dev", actor="alice")
    for bad_plan, pat in [
        (
            ExecutionPlan(
                kind="single_run",
                run_settings=rs_prod,
                runtime_config=RuntimeConfig(topology="single_container", image="image://acme/fin/prod/missing"),
                payload={"mode": "strict", "resolved_image": good_ctx.to_dict()},
            ),
            "cannot resolve image",
        ),
        (
            ExecutionPlan(
                kind="single_run",
                run_settings=rs_prod,
                runtime_config=RuntimeConfig(topology="single_container", image="image://acme/fin/prod/missing"),
                payload={"mode": "strict"},
            ),
            "cannot resolve image",
        ),
        (
            ExecutionPlan(
                kind="single_run",
                run_settings=rs_prod,
                runtime_config=RuntimeConfig(topology="single_container", image=img_local_pin),
                payload={"mode": "strict"},
            ),
            "local_daemon",
        ),
        (
            ExecutionPlan(
                kind="single_run",
                run_settings=rs_prod,
                runtime_config=RuntimeConfig(topology="single_container", image=img_unpinned_pin),
                payload={"mode": "strict"},
            ),
            "digest",
        ),
        (
            ExecutionPlan(
                kind="single_run",
                run_settings=rs_prod,
                runtime_config=RuntimeConfig(topology="single_container", image=img_insec_pin),
                payload={"mode": "strict"},
            ),
            "insecure_http",
        ),
    ]:
        with pytest.raises(RunSettingError, match=pat):
            orch._validate_plan(bad_plan)
    # strict attestation='none' with digest -> hits 1296
    img_none_att = ImageManifest(
        kind="worker",
        name="cov-none-att",
        digest=DIGEST_A,
        source=ImageSource(kind="registry", ref="ghcr.io/acme/noneatt:v1", registry="ghcr.io"),
        attestation=ImageAttestation(kind="none"),
    )
    img_none_pin, _ = write_image(cat, "image://acme/fin/prod/cov-none-att", img_none_att)
    with pytest.raises(RunSettingError, match="forbids container attestation"):
        orch._validate_plan(
            ExecutionPlan(
                kind="single_run",
                run_settings=rs_prod,
                runtime_config=RuntimeConfig(topology="single_container", image=img_none_pin),
                payload={"mode": "strict"},
            )
        )
    # lenient local_daemon passes (hits 1334)
    orch._validate_plan(
        ExecutionPlan(
            kind="single_run",
            run_settings=rs_dev,
            runtime_config=RuntimeConfig(topology="single_container", image=img_local_pin),
            payload={"mode": "lenient"},
        )
    )

    # 8. runner.py edges (349, 433, 652-692, 919-921, 1665-1747, 1812-1830, 2464)
    assert _own_resource_uri(f"image://acme/fin/prod/cov-img?at={DIGEST_A}") == [
        f"image://acme/fin/prod/cov-img?at={DIGEST_A}"
    ]
    with pytest.raises(RunSettingError, match="ResolvedImageContext"):
        asyncio.run(
            run_agent(
                AgentSpec(name="a", backend="workflow", model=code_pin, prompt="hi"),
                catalog=cat,
                org="acme",
                domain="fin",
                env="prod",
                actor="alice",
                runs_root=tmp_path / "r_bad_ctx",
                resolved_image="not-a-ctx",  # type: ignore[arg-type]
            )
        )
    # preflight_isolated_run with profile + image:// mirrors + local_daemon (652-692, 919-921)
    prof_uri = "profile://acme/fin/prod/cov-prof"
    prof_file = tmp_path / "prof.yaml"
    prof_file.write_text(
        "execution:\n"
        "  allowed_runtimes: [single_container]\n"
        "  allowed_image_registries:\n"
        "    - ghcr.io/acme\n"
        "    - mirror.gcr.io/acme\n",
        encoding="utf-8",
    )
    cat.put(f"{prof_uri}/profile.yaml", prof_file)
    prof_commit = cat.commit(prof_uri, "seed prof").selector.value
    prof_pin = f"{prof_uri}?at=commit:{prof_commit}"
    rf_prof = RunFile(
        settings=RunSettings(org="acme", domain="fin", env="prod", actor="alice", profile_pin=prof_pin),
        agent=AgentSpec(name="a", backend="workflow", model=code_pin, prompt="hi", settings={"runtime": "docker"}),
    )
    pf_ok = preflight_isolated_run(cat, rf_prof, mode="strict")
    assert pf_ok.image_uri == img_pin
    # Local daemon in lenient preflight hits 919, 921
    loc_code_pin, _ = write_code_pkg(cat, "code+pkg://acme/fin/dev/loc-ct", local_ct_m)
    rf_loc = RunFile(
        settings=RunSettings(org="acme", domain="fin", env="dev", actor="alice"),
        agent=AgentSpec(name="a", backend="workflow", model=loc_code_pin, prompt="hi", settings={"runtime": "docker"}),
    )
    pf_loc = preflight_isolated_run(cat, rf_loc, mode="lenient")
    assert pf_loc.image_uri == img_local_pin
    # run_agent with profile + code+pkg://: non-container runtime deny (1665-1673), image scheme deny (1678-1682),
    # early_denied on image grant (1688-1689), mirror check in active_policies (1711-1747), dirty code_dir (1812-1815),
    # denied src_uri (1823), failed snapshot (1827-1828), non-folder snapshot (1830)
    with pytest.raises(RunSettingError):
        asyncio.run(
            run_agent(
                AgentSpec(name="a", backend="workflow", model=code_pin, prompt="hi", settings={"runtime": "bwrap"}),
                catalog=cat,
                org="acme",
                domain="fin",
                env="prod",
                actor="alice",
                runs_root=tmp_path / "r_p1",
                profile_pin=prof_pin,
            )
        )
    prof_no_img_uri = "profile://acme/fin/prod/no-img"
    prof_no_img_f = tmp_path / "prof_no_img.yaml"
    prof_no_img_f.write_text(
        "execution:\n  allowed_runtimes: [single_container]\naccess:\n  denied_schemes: [image]\n",
        encoding="utf-8",
    )
    cat.put(f"{prof_no_img_uri}/profile.yaml", prof_no_img_f)
    prof_no_img_pin = f"{prof_no_img_uri}?at=commit:{cat.commit(prof_no_img_uri, 'seed').selector.value}"
    with pytest.raises(RunSettingError, match="denies URI scheme 'image'"):
        asyncio.run(
            run_agent(
                AgentSpec(name="a", backend="workflow", model=code_pin, prompt="hi", settings={"runtime": "docker"}),
                catalog=cat,
                org="acme",
                domain="fin",
                env="prod",
                actor="alice",
                runs_root=tmp_path / "r_p2",
                profile_pin=prof_no_img_pin,
            )
        )
    # Denied image grant -> early_denied (1688-1689)
    out_den_img = asyncio.run(
        run_agent(
            AgentSpec(name="a", backend="workflow", model=code_pin, prompt="hi", settings={"runtime": "docker"}),
            catalog=cat,
            org="acme",
            domain="fin",
            env="prod",
            actor="alice",
            runs_root=tmp_path / "r_p3",
            broker=ResourceBroker([code_pin]),  # omits img_pin!
        )
    )
    assert out_den_img.status == "failed"
    # Profile denies mirror in active_policies (1711-1747)
    prof_no_mir_uri = "profile://acme/fin/prod/no-mir"
    prof_no_mir_f = tmp_path / "prof_no_mir.yaml"
    prof_no_mir_f.write_text(
        "execution:\n  allowed_runtimes: [single_container]\n  allowed_image_registries: [ghcr.io/acme]\n",
        encoding="utf-8",
    )
    cat.put(f"{prof_no_mir_uri}/profile.yaml", prof_no_mir_f)
    prof_no_mir_pin = f"{prof_no_mir_uri}?at=commit:{cat.commit(prof_no_mir_uri, 'seed').selector.value}"
    with pytest.raises(RunSettingError, match="allowed registries"):
        asyncio.run(
            run_agent(
                AgentSpec(name="a", backend="workflow", model=code_pin, prompt="hi", settings={"runtime": "docker"}),
                catalog=cat,
                org="acme",
                domain="fin",
                env="prod",
                actor="alice",
                runs_root=tmp_path / "r_p4",
                profile_pin=prof_no_mir_pin,
            )
        )
    # Denied code source -> early_denied (1823)
    out_den_src = asyncio.run(
        run_agent(
            AgentSpec(name="a", backend="workflow", model=code_pin, prompt="hi", settings={"runtime": "docker"}),
            catalog=cat,
            org="acme",
            domain="fin",
            env="prod",
            actor="alice",
            runs_root=tmp_path / "r_p5",
            broker=ResourceBroker([code_pin, img_pin]),  # omits repo_uri!
            profile_pin=prof_pin,
        )
    )
    assert out_den_src.status == "failed"
    # Dirty code_dir with code_pin (1812-1815) -> fails at strict dirty check inside docker worker or runs
    dirty_d = tmp_path / "dirty_src"
    dirty_d.mkdir()
    (dirty_d / "worker.py").write_text("print('hi')\n", encoding="utf-8")
    with pytest.raises(RunSettingError, match="dirty"):
        asyncio.run(
            run_agent(
                AgentSpec(name="a", backend="workflow", model=code_pin, prompt="hi", settings={"runtime": "docker"}),
                catalog=cat,
                org="acme",
                domain="fin",
                env="prod",
                actor="alice",
                runs_root=tmp_path / "r_p6",
                code_dir=dirty_d,
                mode="strict",
                resolved_image=good_ctx,
            )
        )
    # Snapshot error (1827-1828) and non-folder snapshot (1830)
    orig_snap = cat.snapshot

    def _fail_code_src_snap(u: str) -> Any:
        if str(u).startswith("code://"):
            raise OSError("snap fail")
        return orig_snap(u)

    def _file_code_src_snap(u: str) -> Any:
        if str(u).startswith("code://"):
            return type("Snap", (), {"kind": "file", "path": dirty_d})()
        return orig_snap(u)

    monkeypatch.setattr(cat, "snapshot", _fail_code_src_snap)
    with pytest.raises(RunSettingError, match="cannot snapshot code source"):
        asyncio.run(
            run_agent(
                AgentSpec(name="a", backend="workflow", model=code_pin, prompt="hi", settings={"runtime": "docker"}),
                catalog=cat,
                org="acme",
                domain="fin",
                env="prod",
                actor="alice",
                runs_root=tmp_path / "r_p7",
            )
        )
    monkeypatch.setattr(cat, "snapshot", _file_code_src_snap)
    with pytest.raises(RunSettingError, match="must be a folder"):
        asyncio.run(
            run_agent(
                AgentSpec(name="a", backend="workflow", model=code_pin, prompt="hi", settings={"runtime": "docker"}),
                catalog=cat,
                org="acme",
                domain="fin",
                env="prod",
                actor="alice",
                runs_root=tmp_path / "r_p8",
            )
        )
    monkeypatch.setattr(cat, "snapshot", orig_snap)


def test_prb_image_resolver_and_final_coverage(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Cover remaining branches in image_resolver.py plus final edge branches in access/code_pkg/docker/runner."""
    import shutil

    import provcat as _provcat
    from provcat import AccessDenied, ResolveError
    from provcat.hooks import Context as HookContext
    from provcat.hooks import Request as HookRequest

    from provrun.code_pkg import LocalUvRuntime, ResolvedContainerRuntime, _validate_oci_image_ref
    from provrun.context import RunContext
    from provrun.docker_orchestrator import run_container_worker
    from provrun.image_resolver import (
        _canonical_repo_path,
        _docker_inspect_json,
        _find_local_image_by_digest,
        _normalize_repo_digest,
        _resolve_remote_digest_via_docker,
        _safe_registry_config,
        _verify_cosign_or_slsa,
        _verify_resolved_image_matches_runtime,
    )
    from provrun.resolve import ProvcatResolver
    from provrun.spec import RunSpec

    cat, _ = _make_catalog(
        tmp_path,
        extra_yaml=(
            "registries:\n"
            "  local.reg:\n"
            "    insecure_http: true\n"
            "    username: dev\n"
            "    credential_ref: env:REG_K\n"
            "  ghcr.io:\n"
            "    username: bot\n"
            "    credential_ref: env:REG_K\n"
            "    mirrors:\n"
            "      - mirror.gcr.io\n"
        ),
    )
    sm = LocalEnvSecretsManager(environ={"REG_K": "secret-tok"})
    repo_uri = "code://acme/fin/prod/ir-src"
    src_commit = _seed_code_source(cat, repo_uri, tmp_path)

    img_reg = ImageManifest(
        kind="worker",
        name="ir-img",
        digest=DIGEST_A,
        user="1000:1000",
        source=ImageSource(kind="registry", ref="ghcr.io/acme/ir:v1", registry="ghcr.io"),
        attestation=ImageAttestation(kind="mounted_source"),
    )
    img_pin, _ = write_image(cat, "image://acme/fin/prod/ir-img", img_reg)
    img_rec = read_image(cat, img_pin, mode="strict")

    img_unp = ImageManifest(
        kind="worker",
        name="ir-unp",
        user="1000:1000",
        source=ImageSource(kind="registry", ref="ghcr.io/acme/ir:v1", registry="ghcr.io"),
        attestation=ImageAttestation(kind="none"),
    )
    img_unp_pin, _ = write_image(cat, "image://acme/fin/dev/ir-unp", img_unp)
    img_unp_rec = read_image(cat, img_unp_pin, mode="lenient")

    img_loc = ImageManifest(
        kind="worker",
        name="ir-loc",
        image_id=IMG_ID_1,
        source=ImageSource(kind="local_daemon", ref="local/ir:dev"),
        attestation=ImageAttestation(kind="none"),
    )
    img_loc_pin, _ = write_image(cat, "image://acme/fin/dev/ir-loc", img_loc)
    img_loc_rec = read_image(cat, img_loc_pin, mode="lenient")

    img_insec = ImageManifest(
        kind="worker",
        name="ir-insec",
        digest=DIGEST_A,
        source=ImageSource(kind="registry", ref="local.reg/acme/ir:v1", registry="local.reg"),
        attestation=ImageAttestation(kind="mounted_source"),
    )
    img_insec_pin, _ = write_image(cat, "image://acme/fin/prod/ir-insec", img_insec)
    img_insec_rec = read_image(cat, img_insec_pin, mode="strict")

    # --- 1. _safe_registry_config(None, ...) (112) & _verify_resolved_image_matches_runtime branches ---
    assert _safe_registry_config(None, "ghcr.io") == {}

    def _ctx(**ov: Any) -> ResolvedImageContext:
        base: dict[str, Any] = {
            "image_resolved_ref": f"ghcr.io/acme/ir@{DIGEST_A}",
            "image_id": IMG_ID_1,
            "image_uri": img_rec.uri,
            "image_pinned_uri": img_rec.pinned_uri,
            "image_yaml_sha256": img_rec.sha256,
            "image_source_kind": "registry",
            "image_digest": DIGEST_A,
            "user": "1000:1000",
            "attestation_kind": "mounted_source",
            "attestation_verified": True,
        }
        base.update(ov)
        return ResolvedImageContext(**base)

    # 141, 151, 155, 167, 184, 189, 193
    with pytest.raises(RunSettingError, match="invalid resolved_image source_kind"):
        _verify_resolved_image_matches_runtime(_ctx(image_source_kind="bogus"), image_ref_or_uri=img_pin)
    with pytest.raises(RunSettingError, match="image_digest must be sha256"):
        _verify_resolved_image_matches_runtime(_ctx(image_digest="bad-dig"), image_ref_or_uri=img_pin)
    with pytest.raises(RunSettingError, match="requires a SHA-256 digest"):
        _verify_resolved_image_matches_runtime(_ctx(image_digest=""), image_ref_or_uri=img_pin, mode="strict")
    with pytest.raises(RunSettingError, match="conflicts with container runtime user"):
        _verify_resolved_image_matches_runtime(
            _ctx(user="2000:2000"), image_ref_or_uri=img_pin, expected_user="1000:1000", mode="strict"
        )
    with pytest.raises(RunSettingError, match="forbids weakening attestation"):
        _verify_resolved_image_matches_runtime(
            _ctx(attestation_kind="mounted_source"),
            image_ref_or_uri=img_pin,
            expected_attestation="cosign",
            mode="strict",
        )
    with pytest.raises(RunSettingError, match="forbids container attestation kind"):
        _verify_resolved_image_matches_runtime(_ctx(attestation_kind="none"), image_ref_or_uri=img_pin, mode="strict")
    with pytest.raises(RunSettingError, match="requires host-verified cosign"):
        _verify_resolved_image_matches_runtime(
            _ctx(attestation_kind="cosign", attestation_verified=False), image_ref_or_uri=img_pin, mode="strict"
        )
    # 222, 232, 242, 248, 253-254, 258-262, 274, 290-292, 303, 307
    with pytest.raises(RunSettingError, match="selector conflicts"):
        _verify_resolved_image_matches_runtime(
            _ctx(image_pinned_uri=f"{img_rec.uri}?at=commit:{'0' * 64}"), image_ref_or_uri=img_pin, mode="strict"
        )
    with pytest.raises(RunSettingError, match="conflicts with container image pinned URI"):
        _verify_resolved_image_matches_runtime(
            _ctx(image_pinned_uri=""), image_ref_or_uri=img_rec.uri, image_manifest=img_rec, mode="strict"
        )
    with pytest.raises(RunSettingError, match="source_kind"):
        _verify_resolved_image_matches_runtime(
            _ctx(image_source_kind="local_daemon"), image_ref_or_uri=img_pin, image_manifest=img_rec, mode="lenient"
        )
    with pytest.raises(RunSettingError, match="conflicts with container image digest"):
        _verify_resolved_image_matches_runtime(
            _ctx(image_digest=DIGEST_B), image_ref_or_uri=img_pin, image_manifest=img_rec, mode="strict"
        )
    # local_daemon manifest checks (253-254, 258-262)
    with pytest.raises(RunSettingError, match="image_id"):
        _verify_resolved_image_matches_runtime(
            _ctx(
                image_uri=img_loc_rec.uri,
                image_pinned_uri=img_loc_rec.pinned_uri,
                image_yaml_sha256=img_loc_rec.sha256,
                image_source_kind="local_daemon",
                image_digest="",
                image_id=IMG_ID_2,
                image_resolved_ref=IMG_ID_2,
                attestation_kind="none",
            ),
            image_ref_or_uri=img_loc_pin,
            image_manifest=img_loc_rec,
            mode="lenient",
        )
    with pytest.raises(RunSettingError, match="conflicts with local_daemon manifest"):
        _verify_resolved_image_matches_runtime(
            _ctx(
                image_uri=img_loc_rec.uri,
                image_pinned_uri=img_loc_rec.pinned_uri,
                image_yaml_sha256=img_loc_rec.sha256,
                image_source_kind="local_daemon",
                image_digest="",
                image_id=IMG_ID_1,
                image_resolved_ref="evil/other:v1",
                attestation_kind="none",
            ),
            image_ref_or_uri=img_loc_pin,
            image_manifest=img_loc_rec,
            mode="lenient",
        )
    # insecure_http in _verify_resolved_image_matches_runtime (274)
    with pytest.raises(RunSettingError, match="insecure_http"):
        _verify_resolved_image_matches_runtime(
            _ctx(
                image_uri=img_insec_rec.uri,
                image_pinned_uri=img_insec_rec.pinned_uri,
                image_yaml_sha256=img_insec_rec.sha256,
                image_resolved_ref=f"local.reg/acme/ir@{DIGEST_A}",
            ),
            image_ref_or_uri=img_insec_pin,
            image_manifest=img_insec_rec,
            catalog=cat,
            org="acme",
            env="prod",
            mode="strict",
        )
    # ref missing @digest (290) & unexpected @digest on unpinned manifest (291-292)
    with pytest.raises(RunSettingError, match="must be pinned"):
        _verify_resolved_image_matches_runtime(
            _ctx(image_resolved_ref="ghcr.io/acme/ir:v1"),
            image_ref_or_uri=img_pin,
            image_manifest=img_rec,
            mode="strict",
        )
    with pytest.raises(RunSettingError, match="unexpected digest"):
        _verify_resolved_image_matches_runtime(
            _ctx(
                image_uri=img_unp_rec.uri,
                image_pinned_uri=img_unp_rec.pinned_uri,
                image_yaml_sha256=img_unp_rec.sha256,
                image_digest="",
                image_resolved_ref=f"ghcr.io/acme/ir@{DIGEST_A}",
                attestation_kind="none",
            ),
            image_ref_or_uri=img_unp_pin,
            image_manifest=img_unp_rec,
            mode="lenient",
        )
    # No img_m: ref missing @digest (303) & unexpected @digest when digest empty (307)
    with pytest.raises(RunSettingError, match="must be pinned"):
        _verify_resolved_image_matches_runtime(
            _ctx(image_resolved_ref="ghcr.io/acme/ir:v1"), image_ref_or_uri=img_pin, mode="strict"
        )
    with pytest.raises(RunSettingError, match="unexpected digest"):
        _verify_resolved_image_matches_runtime(
            _ctx(image_digest="", image_resolved_ref=f"ghcr.io/acme/ir@{DIGEST_A}", attestation_kind="none"),
            image_ref_or_uri=img_pin,
            mode="lenient",
        )
    # Legacy raw OCI path errors (317, 321, 328, 332, 339-341, 343)
    raw_ref_pin = f"ghcr.io/acme/ir@{DIGEST_A}"
    with pytest.raises(RunSettingError, match="cannot claim cataloged"):
        _verify_resolved_image_matches_runtime(_ctx(), image_ref_or_uri=raw_ref_pin, mode="strict")
    with pytest.raises(RunSettingError, match="requires image_source_kind='registry'"):
        _verify_resolved_image_matches_runtime(
            _ctx(image_uri="", image_pinned_uri="", image_source_kind="local_daemon"),
            image_ref_or_uri=raw_ref_pin,
            mode="lenient",
        )
    with pytest.raises(RunSettingError, match="digest-pinned"):
        _verify_resolved_image_matches_runtime(
            _ctx(image_uri="", image_pinned_uri=""), image_ref_or_uri="ghcr.io/acme/ir:v1", mode="strict"
        )
    with pytest.raises(RunSettingError, match="conflicts with container image digest"):
        _verify_resolved_image_matches_runtime(
            _ctx(image_uri="", image_pinned_uri="", image_digest=DIGEST_B),
            image_ref_or_uri=raw_ref_pin,
            mode="strict",
        )
    with pytest.raises(RunSettingError, match="must be pinned"):
        _verify_resolved_image_matches_runtime(
            _ctx(image_uri="", image_pinned_uri="", image_resolved_ref="ghcr.io/acme/ir:v1"),
            image_ref_or_uri=raw_ref_pin,
            mode="strict",
        )
    with pytest.raises(RunSettingError, match="unexpected digest"):
        _verify_resolved_image_matches_runtime(
            _ctx(image_uri="", image_pinned_uri="", image_digest="", image_resolved_ref=raw_ref_pin),
            image_ref_or_uri="ghcr.io/acme/ir:v1",
            mode="lenient",
        )
    with pytest.raises(RunSettingError, match="conflicts with container image"):
        _verify_resolved_image_matches_runtime(
            _ctx(image_uri="", image_pinned_uri="", image_resolved_ref=f"evil.io/acme/ir@{DIGEST_A}"),
            image_ref_or_uri=raw_ref_pin,
            mode="strict",
        )

    # --- 2. Small helper edge cases (370, 372, 422-423, 558, 631-635, 658, 684, 703, 723-745, 778-836) ---
    assert _canonical_repo_path("docker.io/python:3.13") == ("docker.io", "library/python")
    assert _canonical_repo_path("myorg/app:v1") == ("docker.io", "myorg/app")
    l_bad_json = SecretLease(ref="env:RAW", scheme="env", env_vars={"RAW": "{not-json"})
    assert extract_credentials_from_lease(l_bad_json, default_username="u") == ("u", "{not-json")
    with pytest.raises(RunSettingError, match="must be a mapping"):
        ResolvedImageContext.from_dict("not-a-dict")  # type: ignore[arg-type]
    fake_bad_json = _write_fake_executable(tmp_path / "d-badj", "print('not-json')")
    assert _docker_inspect_json(fake_bad_json, "x") is None
    fake_empty_list = _write_fake_executable(tmp_path / "d-emptyl", "print('[]')")
    assert _docker_inspect_json(fake_empty_list, "x") is None
    assert _normalize_repo_digest("plain-ref", "docker.io", DIGEST_A) == "plain-ref"
    fake_find = _write_fake_executable(
        tmp_path / "d-find",
        f"""
        import json, sys
        args = sys.argv[1:]
        if args[:2] == ["image", "inspect"]:
            t = args[-1]
            if t == "ghcr.io/acme/ir@{DIGEST_A}":
                print(json.dumps([{{"Id": {DIGEST_A!r}, "RepoDigests": []}}]))
                sys.exit(0)
            sys.exit(1)
        if args[:1] == ["images"]:
            print("python@{DIGEST_B}\\t{IMG_ID_2}")
            sys.exit(0)
        """,
    )
    assert _find_local_image_by_digest(fake_find, DIGEST_A, (f"ghcr.io/acme/ir@{DIGEST_A}",)) == (
        f"ghcr.io/acme/ir@{DIGEST_A}",
        DIGEST_A,
    )
    assert _find_local_image_by_digest(fake_find, DIGEST_B, (f"docker.io/library/python@{DIGEST_B}",)) == (
        f"docker.io/library/python@{DIGEST_B}",
        IMG_ID_2,
    )

    # _resolve_remote_digest_via_docker (723-724, 728-729, 736-745)
    fake_mi_fail = _write_fake_executable(tmp_path / "d-mif", "import sys; sys.stderr.write('err'); sys.exit(1)")
    with pytest.raises(ProvrunError, match="cannot resolve remote digest"):
        _resolve_remote_digest_via_docker(fake_mi_fail, "ghcr.io/a/b:v1", env=os.environ)
    fake_mi_list = _write_fake_executable(
        tmp_path / "d-mil",
        f'import json; print(json.dumps([{{"Descriptor": {{"digest": {DIGEST_A!r}}}}}]))',
    )
    assert _resolve_remote_digest_via_docker(fake_mi_list, "ghcr.io/a/b:v1", env=os.environ) == DIGEST_A
    fake_mi_raw = _write_fake_executable(tmp_path / "d-mir", f"print('Digest: {DIGEST_B}')")
    with pytest.raises(ProvrunError, match="returned no structured sha256 digest"):
        _resolve_remote_digest_via_docker(fake_mi_raw, "ghcr.io/a/b:v1", env=os.environ)
    fake_mi_none = _write_fake_executable(tmp_path / "d-min", "print('no digest here')")
    with pytest.raises(ProvrunError, match="returned no structured sha256 digest"):
        _resolve_remote_digest_via_docker(fake_mi_none, "ghcr.io/a/b:v1", env=os.environ)

    # _verify_cosign_or_slsa (778, 795, 800, 805-806, 811)
    orig_which = shutil.which
    monkeypatch.setattr(shutil, "which", lambda _name: None)
    with pytest.raises(RunSettingError, match="cosign is not installed"):
        _verify_cosign_or_slsa(
            attestation_kind="cosign",
            canonical_digest_ref=f"ghcr.io/a/b@{DIGEST_A}",
            issuer=None,
            subject=None,
            expected_source_commit=None,
            cosign_bin=None,
            cosign_key="k.pub",
            env=os.environ,
        )
    with pytest.raises(ProvrunError, match="docker CLI is not installed"):
        ImageResolver()._docker()
    monkeypatch.setattr(shutil, "which", orig_which)
    fake_cos_fail = _write_fake_executable(tmp_path / "cos-fail", "import sys; sys.stderr.write('bad'); sys.exit(1)")
    with pytest.raises(RunSettingError, match="requires cosign_key"):
        _verify_cosign_or_slsa(
            attestation_kind="cosign",
            canonical_digest_ref=f"ghcr.io/a/b@{DIGEST_A}",
            issuer=None,
            subject=None,
            expected_source_commit=None,
            cosign_bin=fake_cos_fail,
            cosign_key=None,
            env=os.environ,
        )
    with pytest.raises(RunSettingError, match="cosign verification failed"):
        _verify_cosign_or_slsa(
            attestation_kind="cosign",
            canonical_digest_ref=f"ghcr.io/a/b@{DIGEST_A}",
            issuer=None,
            subject=None,
            expected_source_commit=None,
            cosign_bin=fake_cos_fail,
            cosign_key="k.pub",
            env=os.environ,
        )
    fake_cos_slsa_bad = _write_fake_executable(
        tmp_path / "cos-slsa-bad",
        'import json; print(json.dumps({"payload": "e30="}))',
    )
    with pytest.raises(RunSettingError, match="does not match source.commit"):
        _verify_cosign_or_slsa(
            attestation_kind="slsa",
            canonical_digest_ref=f"ghcr.io/a/b@{DIGEST_A}",
            issuer=None,
            subject=None,
            expected_source_commit="a" * 40,
            cosign_bin=fake_cos_slsa_bad,
            cosign_key="k.pub",
            env=os.environ,
        )

    # --- 3. auto_register_external_image (870, 895-898, 910-911, 929) ---
    pol_ar = compile_profile_policy(
        {
            "execution": {
                "allow_external_images": True,
                "image_auto_register": True,
                "allowed_image_registries": ["ghcr.io/acme", "mirror.gcr.io/acme", "docker.io/library"],
            }
        }
    )
    fake_d_ar_local = _write_fake_executable(
        tmp_path / "d-ar-loc",
        f"""
        import json, sys
        if sys.argv[1:3] == ["image", "inspect"]:
            print(json.dumps([{{"Id": {IMG_ID_1!r}, "RepoDigests": ["docker.io/library/alpine@{DIGEST_A}"]}}]))
            sys.exit(0)
        sys.exit(1)
        """,
    )
    m_ar_loc = ImageResolver(docker_bin=fake_d_ar_local).auto_register_external_image(
        cat, "alpine:3.20", org="acme", domain="fin", env="dev", mode="lenient", policy=pol_ar
    )
    assert m_ar_loc.digest == DIGEST_A
    fake_d_ar_remote = _write_fake_executable(
        tmp_path / "d-ar-rem",
        f"""
        import json, sys
        if sys.argv[1:3] == ["manifest", "inspect"]:
            print(json.dumps({{"Descriptor": {{"digest": {DIGEST_B!r}}}}}))
            sys.exit(0)
        sys.exit(1)
        """,
    )
    m_ar_rem = ImageResolver(docker_bin=fake_d_ar_remote).auto_register_external_image(
        cat, "ghcr.io/acme/rem:v2", org="acme", domain="fin", env="dev", mode="lenient", secrets_manager=sm
    )
    assert m_ar_rem.digest == DIGEST_B

    # --- 4. ensure_image edge branches (970-1276) ---
    deny_g = Grant("gd", img_rec.uri, "pinned_read", "deny", "nope", None, "test")
    ok_g = Grant("go", img_rec.uri, "pinned_read", "grant", "ok", None, "test")
    l_den = sm.resolve("env:REG_K")
    with pytest.raises(ProvrunError, match="denied by broker"):
        ImageResolver(docker_bin=fake_d_ar_local).ensure_image(deny_g, img_rec, l_den, secrets_manager=sm)
    assert sm.is_revoked(l_den)
    with pytest.raises(RunSettingError, match="requires either an ImageManifest"):
        ImageResolver(docker_bin=fake_d_ar_local).ensure_image(ok_g, None, None)
    with pytest.raises(RunSettingError, match="unresolved image://"):
        ImageResolver(docker_bin=fake_d_ar_local).ensure_image(ok_g, None, None, raw_image_ref=img_pin)
    with pytest.raises(RunSettingError, match="insecure_http"):
        ImageResolver(docker_bin=fake_d_ar_local).ensure_image(
            ok_g, None, None, catalog=cat, env="prod", mode="strict", raw_image_ref=f"local.reg/a/b@{DIGEST_A}"
        )
    # Raw pull failure (1009-1035) & raw pull succeeded but absent on inspect (1036-1038)
    fake_raw_pfail = _write_fake_executable(
        tmp_path / "d-rpfail",
        "import sys\nif sys.argv[1:2] == ['pull']: sys.stderr.write('denied'); sys.exit(1)\nsys.exit(1)\n",
    )
    with pytest.raises(ProvrunError, match="docker pull failed"):
        ImageResolver(docker_bin=fake_raw_pfail).ensure_image(
            ok_g,
            None,
            sm.resolve("env:REG_K"),
            catalog=cat,
            env="dev",
            mode="lenient",
            raw_image_ref="ghcr.io/acme/x:1",
        )
    fake_raw_pmiss = _write_fake_executable(
        tmp_path / "d-rpmiss",
        "import sys\nif sys.argv[1:2] == ['pull']: sys.exit(0)\nsys.exit(1)\n",
    )
    with pytest.raises(ProvrunError, match="not found in local Docker"):
        ImageResolver(docker_bin=fake_raw_pmiss).ensure_image(
            ok_g, None, None, catalog=cat, env="dev", mode="lenient", raw_image_ref="ghcr.io/acme/x:1"
        )
    # local_daemon ensure_image (1061, 1072, 1074, 1079)
    pol_loc_ok = compile_profile_policy({"execution": {"allowed_image_sources": ["registry", "local_daemon"]}})
    fake_loc_id_only = _write_fake_executable(
        tmp_path / "d-locid",
        f"""
        import json, sys
        if sys.argv[1:3] == ["image", "inspect"] and sys.argv[-1] == {IMG_ID_1!r}:
            print(json.dumps([{{"Id": {IMG_ID_1!r}}}]))
            sys.exit(0)
        sys.exit(1)
        """,
    )
    res_loc = ImageResolver(docker_bin=fake_loc_id_only).ensure_image(
        ok_g, img_loc_rec, None, policy=pol_loc_ok, mode="lenient"
    )
    assert res_loc.image_id == IMG_ID_1
    with pytest.raises(ProvrunError, match="not present in Docker"):
        ImageResolver(docker_bin=fake_raw_pfail).ensure_image(ok_g, img_loc_rec, None, mode="lenient")
    fake_loc_mismatch = _write_fake_executable(
        tmp_path / "d-locmis",
        f'import json, sys; print(json.dumps([{{"Id": {IMG_ID_2!r}}}]))',
    )
    with pytest.raises(ProvrunError, match="has Id"):
        ImageResolver(docker_bin=fake_loc_mismatch).ensure_image(ok_g, img_loc_rec, None, mode="lenient")
    # Manifest insecure_http (1104), strict missing digest (1110), cosign missing digest (1146), unknown source (1172)
    with pytest.raises(RunSettingError, match="insecure_http"):
        ImageResolver(docker_bin=fake_d_ar_local).ensure_image(
            ok_g, img_insec_rec, None, catalog=cat, env="prod", mode="strict"
        )
    with pytest.raises(RunSettingError, match="requires a sha256 digest"):
        ImageResolver(docker_bin=fake_d_ar_local).ensure_image(
            ok_g, img_unp_rec, None, catalog=cat, env="prod", mode="strict"
        )
    with pytest.raises(RunSettingError, match="cosign verification requires a sha256 digest"):
        ImageResolver(docker_bin=fake_d_ar_local).ensure_image(
            ok_g, img_unp_rec, None, catalog=cat, env="dev", mode="lenient", effective_attestation="cosign"
        )
    with pytest.raises(RunSettingError, match="forbids attestation kind"):
        ImageResolver(docker_bin=fake_d_ar_local).ensure_image(
            ok_g, img_rec, None, catalog=cat, env="prod", mode="strict", effective_attestation="none"
        )
    # Unpinned lenient local inspect (1184-1187) & unpinned lenient pull fallback (1276)
    fake_unp_hit = _write_fake_executable(
        tmp_path / "d-unphit",
        f'import json; print(json.dumps([{{"Id": {IMG_ID_1!r}, "RepoDigests": []}}]))',
    )
    assert (
        ImageResolver(docker_bin=fake_unp_hit).ensure_image(ok_g, img_unp_rec, None, mode="lenient").image_id
        == IMG_ID_1
    )
    unp_flag = tmp_path / "unp_pulled.flag"
    fake_unp_pull = _write_fake_executable(
        tmp_path / "d-unppull",
        f"""
        import json, pathlib, sys
        f = pathlib.Path({str(unp_flag)!r})
        if sys.argv[1:2] == ["pull"]:
            f.write_text("1"); sys.exit(0)
        if sys.argv[1:3] == ["image", "inspect"] and f.exists():
            print(json.dumps([{{"Id": {IMG_ID_1!r}, "RepoDigests": []}}]))
            sys.exit(0)
        sys.exit(1)
        """,
    )
    res_unp_p = ImageResolver(docker_bin=fake_unp_pull).ensure_image(ok_g, img_unp_rec, None, mode="lenient")
    assert res_unp_p.image_resolved_ref == "ghcr.io/acme/ir:v1"
    # Mirror digest mismatch (1227) + primary pull fail with mirror_note (1251-1253)
    fake_mir_bad = _write_fake_executable(
        tmp_path / "d-mirbad",
        f"""
        import json, sys
        args = sys.argv[1:]
        if args[:2] == ["pull", "-q"]:
            if "mirror.gcr.io" in args[-1]:
                sys.exit(0)
            sys.stderr.write("primary fail"); sys.exit(1)
        if args[:2] == ["image", "inspect"] and "mirror.gcr.io" in args[-1]:
            print(json.dumps([{{"Id": {IMG_ID_1!r}, "RepoDigests": ["mirror.gcr.io/acme/ir@{DIGEST_B}"]}}]))
            sys.exit(0)
        sys.exit(1)
        """,
    )
    with pytest.raises(ProvrunError, match="mirror attempts"):
        ImageResolver(docker_bin=fake_mir_bad).ensure_image(ok_g, img_rec, None, catalog=cat, env="prod", mode="strict")

    # --- 5. Admission gate edge branches (1312, 1315, 1319-1320, 1364, 1368-1369, 1373, 1375, 1380-1381) ---
    hctx = HookContext(app=None, principal="alice", tenant="acme")
    pol_gate = compile_profile_policy({"execution": {"allowed_image_registries": ["ghcr.io/acme"]}})
    assert (
        image_registry_gate(hctx, HookRequest(spot="read", logical=img_rec.uri, args={}), lambda _r: "pass") == "pass"
    )
    assert (
        image_registry_gate(
            hctx, HookRequest(spot="admit", logical=img_rec.uri, args={"kind": "image"}), lambda _r: "pass"
        )
        == "pass"
    )
    with pytest.raises(AccessDenied, match="requires logical URI"):
        image_registry_gate(
            hctx, HookRequest(spot="admit", logical=None, args={"kind": "image", "policy": pol_gate}), lambda _r: "x"
        )
    with pytest.raises(AccessDenied, match="invalid image manifest"):
        image_registry_gate(
            hctx,
            HookRequest(
                spot="admit", logical="image://bad", args={"kind": "image", "policy": pol_gate, "manifest": {}}
            ),
            lambda _r: "x",
        )
    with pytest.raises(AccessDenied, match="requires logical URI"):
        image_attestation_gate(hctx, HookRequest(spot="admit", logical=None, args={"kind": "image"}), lambda _r: "x")
    with pytest.raises(AccessDenied, match="invalid image manifest"):
        image_attestation_gate(
            hctx,
            HookRequest(spot="admit", logical="image://bad", args={"kind": "image", "manifest": {}}),
            lambda _r: "x",
        )
    # Non-cosign/slsa passes through (1373)
    assert (
        image_attestation_gate(
            hctx,
            HookRequest(spot="admit", logical=img_rec.uri, args={"kind": "image", "manifest": img_reg.to_dict()}),
            lambda _r: "pass",
        )
        == "pass"
    )
    # Cosign without digest (1375) and cosign verify failure (1380-1381)
    cos_nodig = ImageManifest(
        kind="worker",
        name="ir-img",
        source=ImageSource(kind="registry", ref="ghcr.io/acme/ir:v1", registry="ghcr.io"),
        attestation=ImageAttestation(kind="cosign", issuer="https://issuer", subject="https://subj"),
    )
    with pytest.raises(AccessDenied, match="requires a sha256 digest"):
        image_attestation_gate(
            hctx,
            HookRequest(spot="admit", logical=img_rec.uri, args={"kind": "image", "manifest": cos_nodig.to_dict()}),
            lambda _r: "x",
        )
    cos_dig = ImageManifest(
        kind="worker",
        name="ir-img",
        digest=DIGEST_A,
        source=ImageSource(kind="registry", ref="ghcr.io/acme/ir:v1", registry="ghcr.io"),
        attestation=ImageAttestation(kind="cosign", issuer="https://issuer", subject="https://subj"),
    )
    with pytest.raises(AccessDenied):
        image_attestation_gate(
            hctx,
            HookRequest(
                spot="admit",
                logical=img_rec.uri,
                args={"kind": "image", "manifest": cos_dig.to_dict(), "cosign_bin": str(fake_cos_fail)},
            ),
            lambda _r: "x",
        )
    cos_bad_src = ImageSource(kind="registry", ref="ghcr.io/acme/ir:v1", registry="ghcr.io")
    object.__setattr__(cos_bad_src, "registry", "evil.io")
    cos_bad_host = ImageManifest(
        kind="worker",
        name="ir-img",
        digest=DIGEST_A,
        source=cos_bad_src,
        attestation=ImageAttestation(kind="cosign", issuer="https://issuer", subject="https://subj"),
    )
    with pytest.raises(AccessDenied):
        image_attestation_gate(
            hctx,
            HookRequest(spot="admit", logical=img_rec.uri, args={"kind": "image", "manifest": cos_bad_host.to_dict()}),
            lambda _r: "x",
        )

    # --- 6. Final 22 edge lines across access.py, code_pkg.py, docker_orchestrator.py, runner.py ---
    # access.py 1280 (_ProfileBoundBroker.authorize_container_image) & 550-551 (ProvcatError in auto_register)
    scope_dev = RunScope("r-fin", "acme", "fin", "dev", "alice")
    pol_fin = compile_profile_policy({"execution": {"allowed_runtimes": ["single_container"]}})
    g_pb, _, _ = (
        StubBroker([img_pin], physical_schemes=frozenset())
        .with_profile(pol_fin)
        .authorize_container_image(
            scope_dev, "ghcr.io/acme/x:1", catalog=cat, env="dev", mode="lenient", secrets_manager=sm
        )
    )
    assert g_pb.granted
    ext_py = "image://acme/fin/dev/ext/docker.io/library/python/3.13"
    orig_rc = cat.registry_config
    monkeypatch.setattr(ImageResolver, "auto_register_external_image", lambda *a, **kw: img_rec)
    monkeypatch.setattr(
        cat,
        "registry_config",
        lambda host, tenant=None: (
            (_ for _ in ()).throw(ResolveError("denied")) if host == "ghcr.io" else orig_rc(host, tenant=tenant)
        ),
    )
    assert (
        not ResourceBroker(
            [ext_py],
            profile=compile_profile_policy({"execution": {"allow_external_images": True, "image_auto_register": True}}),
        )
        .authorize_container_image(scope_dev, "python:3.13", catalog=cat, env="dev", auto_register=True)[0]
        .granted
    )
    monkeypatch.setattr(cat, "registry_config", orig_rc)

    # code_pkg.py 204, 238, 331
    with pytest.raises(RunSettingError, match="valid image ref"):
        _validate_oci_image_ref("ghcr.io/acme/../evil:v1", field_name="image")
    assert ContainerRuntime(image=img_pin, entrypoint=("p",), user="   ").user is None
    code_m = CodeManifest(
        kind="workflow",
        name="ir-pkg",
        source=CodeSource(repo=repo_uri, commit=src_commit),
        container=ContainerRuntime(image=img_pin, entrypoint=("python", "/code/worker.py")),
    )
    code_pin, _ = write_code_pkg(cat, "code+pkg://acme/fin/prod/ir-pkg", code_m)
    root_m_obj = ImageManifest(
        kind="worker",
        name="ir-img",
        digest=DIGEST_A,
        user="0:0",
        source=ImageSource(kind="registry", ref="ghcr.io/acme/ir:v1", registry="ghcr.io"),
        attestation=ImageAttestation(kind="mounted_source"),
    )
    orig_read_img = _provcat.read_image
    monkeypatch.setattr(_provcat, "read_image", lambda *a, **kw: root_m_obj)
    with pytest.raises(RunSettingError, match="forbids root container user"):
        resolve_container_runtime(code_m, catalog=cat, mode="strict")
    # docker_orchestrator.py 1287 & 1291 (defense-in-depth behind read_image)
    orch_f = LocalDockerOrchestrator(work_dir=tmp_path / "orch-f", catalog=cat)
    rs_prod = RunSettings(org="acme", domain="fin", env="prod", actor="alice")
    monkeypatch.setattr(_provcat, "read_image", lambda *a, **kw: img_loc_rec)
    with pytest.raises(RunSettingError, match="forbids 'local_daemon'"):
        orch_f._validate_plan(
            ExecutionPlan(
                kind="single_run",
                run_settings=rs_prod,
                runtime_config=RuntimeConfig(topology="single_container", image=img_pin),
                payload={"mode": "strict"},
            )
        )
    monkeypatch.setattr(_provcat, "read_image", lambda *a, **kw: img_unp_rec)
    with pytest.raises(RunSettingError, match="digest-pinned"):
        orch_f._validate_plan(
            ExecutionPlan(
                kind="single_run",
                run_settings=rs_prod,
                runtime_config=RuntimeConfig(topology="single_container", image=img_pin),
                payload={"mode": "strict"},
            )
        )
    monkeypatch.setattr(_provcat, "read_image", orig_read_img)

    # docker_orchestrator.py 785 (dirty+strict with profile=None) & 850 (image_manifest with catalog=None)
    in_d, out_d, scr_d = tmp_path / "f_in", tmp_path / "f_out", tmp_path / "f_scr"
    for d in (in_d, out_d, scr_d):
        d.mkdir()
    ctx_f = RunContext.open(
        org="acme",
        domain="fin",
        env="prod",
        actor="alice",
        broker=ResourceBroker([img_pin, code_pin]),
        resolver=ProvcatResolver(cat),
        runs_root=tmp_path / "f_runs",
        catalog=cat,
        mode="strict",
    )
    try:
        wk_spec = RunSpec(run_id=ctx_f.run_id, inputs=[], input_dir=in_d, output_dir=out_d, scratch_dir=scr_d)
        wk_req = WorkerRequest(run_id=ctx_f.run_id, prompt="hi", instructions="")
        with pytest.raises(RunSettingError, match="dirty local code"):
            asyncio.run(
                run_container_worker(
                    ctx_f,
                    wk_spec,
                    wk_req,
                    manifest=code_m,
                    code_dir=tmp_path,
                    dirty=True,
                    profile=None,
                    mode="strict",
                    catalog=cat,
                    resolved_image=_ctx(),
                )
            )
        import provrun.docker_orchestrator as do_mod

        orig_rcr = do_mod.resolve_container_runtime
        monkeypatch.setattr(
            do_mod,
            "resolve_container_runtime",
            lambda *a, **kw: ResolvedContainerRuntime(
                image=img_pin,
                resolved_ref=f"ghcr.io/acme/ir@{DIGEST_A}",
                digest=DIGEST_A,
                entrypoint=("python",),
                attestation="mounted_source",
                user="1000:1000",
                image_manifest=img_rec,
            ),
        )
        with pytest.raises(RunSettingError, match="catalog is required"):
            asyncio.run(
                run_container_worker(
                    ctx_f, wk_spec, wk_req, manifest=code_m, code_dir=tmp_path, mode="strict", catalog=None
                )
            )
        monkeypatch.setattr(do_mod, "resolve_container_runtime", orig_rcr)
    finally:
        ctx_f.finish("cleanup")

    # runner.py 919, 921 (preflight_isolated_run with code_dir + code.yaml + profile), 1665-1673 (bwrap profile deny),
    # 1812-1815 (dirty code_dir + code_pin in lenient), 1823 (denied src_uri), 2464 (revoke img_lease in run_agent)
    import yaml as _yaml

    cd_dir = tmp_path / "local_cd"
    cd_dir.mkdir()
    (cd_dir / "worker.py").write_text("print('hi')\n", encoding="utf-8")
    (cd_dir / "code.yaml").write_text(_yaml.safe_dump(code_m.to_dict()), encoding="utf-8")
    prof_uri = "profile://acme/fin/dev/fin-prof"
    prof_f = tmp_path / "fin_prof.yaml"
    prof_f.write_text(
        "execution:\n"
        "  allowed_runtimes: [single_container]\n"
        "  allow_dirty_code: true\n"
        "  allowed_image_registries: [ghcr.io/acme, mirror.gcr.io/acme]\n",
        encoding="utf-8",
    )
    cat.put(f"{prof_uri}/profile.yaml", prof_f)
    prof_pin = f"{prof_uri}?at=commit:{cat.commit(prof_uri, 'seed').selector.value}"
    rf_cd = RunFile(
        settings=RunSettings(org="acme", domain="fin", env="dev", actor="alice", profile_pin=prof_pin),
        agent=AgentSpec(name="a", backend="workflow", model="workflow", prompt="hi", settings={"runtime": "docker"}),
    )
    pf_cd = preflight_isolated_run(cat, rf_cd, mode="lenient", code_dir=str(cd_dir))
    assert pf_cd.image_uri == img_pin

    # 1665-1673: local_uv code_pkg with profile forbidding bwrap
    luv_m = CodeManifest(
        kind="workflow",
        name="luv-pkg",
        source=CodeSource(repo=repo_uri, commit=src_commit),
        local_uv=LocalUvRuntime(entrypoint=("python", "worker.py")),
    )
    luv_pin, _ = write_code_pkg(cat, "code+pkg://acme/fin/dev/luv-pkg", luv_m)
    with pytest.raises(RunSettingError, match="runtime"):
        asyncio.run(
            run_agent(
                AgentSpec(name="a", backend="workflow", model=luv_pin, prompt="hi", settings={"runtime": "bwrap"}),
                catalog=cat,
                org="acme",
                domain="fin",
                env="dev",
                actor="alice",
                runs_root=tmp_path / "r_luv",
                profile_pin=prof_pin,
            )
        )
    # 1812-1815: dirty code_dir + code_pin in lenient + 2464 (revoke img_lease in run_agent)
    out_dirty = asyncio.run(
        run_agent(
            AgentSpec(name="a", backend="workflow", model=code_pin, prompt="hi", settings={"runtime": "docker"}),
            catalog=cat,
            org="acme",
            domain="fin",
            env="prod",
            actor="alice",
            runs_root=tmp_path / "r_dirty_ok",
            code_dir=cd_dir,
            mode="lenient",
            secrets_manager=sm,
            broker=ResourceBroker([code_pin, img_pin], secrets_manager=sm),
        )
    )
    assert out_dirty.status == "failed"
    # 1823: broker allows code_pin and img_pin but denies code:// source!
    out_src_deny = asyncio.run(
        run_agent(
            AgentSpec(name="a", backend="workflow", model=code_pin, prompt="hi", settings={"runtime": "docker"}),
            catalog=cat,
            org="acme",
            domain="fin",
            env="prod",
            actor="alice",
            runs_root=tmp_path / "r_src_deny",
            broker=ResourceBroker([code_pin, img_pin]),
        )
    )
    assert out_src_deny.status == "failed"

    # cli.py:551: cmd_run instantiates LocalDockerOrchestrator(proc_orch.store, catalog=catalog) for single_container
    from provrun.cli import main as provr_main

    rf_cli_path = tmp_path / "cli_docker_run.yaml"
    rf_cli_path.write_text(
        "run:\n"
        "  org: acme\n"
        "  domain: fin\n"
        "  env: prod\n"
        "  actor: alice\n"
        "agent:\n"
        "  name: a\n"
        "  backend: workflow\n"
        f"  model: {code_pin}\n"
        "  prompt: hi\n"
        "  settings:\n"
        "    runtime: docker\n",
        encoding="utf-8",
    )
    cat_cfg = tmp_path / "provcat.yaml"
    seen_cli_orch: list[Any] = []

    async def _fake_cli_submit(self: Any, plan: Any, callable_fn: Any = None) -> Any:
        seen_cli_orch.append((self.catalog, plan.runtime_config.topology))
        return type("H", (), {"execution_id": "ex-cli", "status": "completed"})()

    async def _fake_cli_wait(self: Any, _h: Any) -> Any:
        return type(
            "Out",
            (),
            {"result": type("R", (), {"status": "completed", "to_dict": lambda s: {"status": "completed"}})()},
        )()

    monkeypatch.setattr(LocalDockerOrchestrator, "submit", _fake_cli_submit)
    monkeypatch.setattr(LocalDockerOrchestrator, "wait", _fake_cli_wait)
    cmd_run_ok = (
        provr_main(
            [
                "run",
                str(rf_cli_path),
                "--config",
                str(cat_cfg),
                "--runs",
                str(tmp_path / "cli_runs"),
                "--executions-db",
                str(tmp_path / "cli_exec.db"),
                "--mode",
                "strict",
            ]
        )
        == 0
    )
    assert cmd_run_ok
    assert seen_cli_orch and seen_cli_orch[0][0] is not None and seen_cli_orch[0][1] == "single_container"
    # cli.py:138-156: _dry_run_preflight with code_dir + code.yaml and with plain model (non-code)
    from provrun.cli import _dry_run_preflight

    dry_cd = _dry_run_preflight(
        rf_cd,
        catalog=cat,
        store=None,
        store_uri=None,
        mode="lenient",
        bundle_scheme=None,
        app=None,
        project=None,
        profile_pin=None,
        runtime="docker",
        code_dir=str(cd_dir),
    )
    assert dry_cd["agent"]["image_digest"] == DIGEST_A
    rf_plain = RunFile(
        settings=RunSettings(org="acme", domain="fin", env="dev", actor="alice"),
        agent=AgentSpec(name="p", backend="litellm", model="openai/gpt-4o-mini", prompt="hi"),
    )
    dry_plain = _dry_run_preflight(
        rf_plain,
        catalog=cat,
        store=None,
        store_uri=None,
        mode="lenient",
        bundle_scheme=None,
        app=None,
        project=None,
        profile_pin=None,
        runtime=None,
    )
    assert dry_plain["agent"]["image_digest"] is None
