"""Regression tests for PR 1B sandbox, secrets, cache, transport, and execution hardening."""

from __future__ import annotations

import asyncio
import base64
import errno
import hashlib
import hmac
import io
import json
import os
import stat
import sys
import threading
import urllib.error
import urllib.request
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch

import pytest

from provcat import Catalog, NodeBlobCache
from provevi import ProveviError, SqliteStore, compile_profile_policy, resolve_profile
from provevi.profiles import _check_control_loosening
from provrun.access import ResourceBroker, RunScope, check_mcp_uri
from provrun.backends.pydantic_ai import _accepts_provider_factory, _build_provider_factory, _infer_model_with_env
from provrun.docker_orchestrator import _validate_mount_path, build_docker_run_command, run_container_worker
from provrun.errors import ProvrunError, RunSettingError
from provrun.mcp_gateway import validate_mcp_and_paged_preflight
from provrun.orchestrator import (
    ExecutionPlan,
    LocalProcessOrchestrator,
    RuntimeConfig,
    SqliteExecutionStore,
    _atomic_write_json,
)
from provrun.runner import run_agent
from provrun.sandbox_uv import (
    _build_unisolated_command,
    _is_blocked_extra_env,
    _sanitized_uv_env,
    _validate_events_path,
    build_bwrap_command,
    build_sandbox_exec_command,
    run_sandboxed_worker,
)
from provrun.secrets import LocalEncryptedSecretsManager, SecretError, _ctr_xor, _derive_keys
from provrun.spec import AgentSpec, RunSettings
from provrun.stagers import InputCheckError
from provrun.staging_transport import (
    RemoteStagingTransport,
    StagingFileRef,
    _ValidatedRedirectHandler,
)


def _make_git_catalog(root: Path) -> Catalog:
    """Create a minimal single-tenant git-backed provcat Catalog for tests."""
    repo = root / "cat-repo"
    repo.mkdir(parents=True, exist_ok=True)
    cfg = {
        "stores": {"g": {"driver": "file", "root": str(repo)}},
        "schemes": {
            "profile": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "g:///profiles/{org}/{domain}/{env}/{name}/{path}",
            },
            "mcp": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "g:///mcps/{org}/{domain}/{env}/{name}/{path}",
            },
            "data": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "g:///data/{org}/{domain}/{env}/{path}",
            },
        },
    }
    return Catalog(cfg)


def test_cross_env_mcp_opt_in_across_policy_broker_and_preflight(tmp_path: Path) -> None:
    """ProfilePolicy.allowed_cross_env_mcps permits explicit same-org cross-env MCPs while denying others."""
    cross_uri = "mcp://acme/shared/prod/lookup"
    other_org_uri = "mcp://other/shared/prod/lookup"
    pol = compile_profile_policy(
        {
            "access": {
                "allowed_schemes": ["data", "mcp", "profile"],
                "allowed_mcp_servers": [cross_uri, "mcp://acme/fin/dev/local-tool"],
                "allowed_cross_env_mcps": [cross_uri],
            }
        }
    )
    assert pol.allows_cross_env_mcp(cross_uri)
    assert pol.allows_cross_env_mcp(cross_uri + "/")
    assert not pol.allows_cross_env_mcp("mcp://acme/shared/staging/lookup")
    assert pol.as_dict()["allowed_cross_env_mcps"] == [cross_uri]

    # Child profile adding a cross-env MCP outside parent triggers loosening warning
    warnings = _check_control_loosening(
        {"access": {"allowed_cross_env_mcps": [cross_uri]}},
        {"access": {"allowed_cross_env_mcps": [cross_uri, "mcp://acme/shared/staging/extra"]}},
    )
    assert any("allowed_cross_env_mcps" in w for w in warnings)

    # Default-deny opt-in: child enabling allowed_cross_env_mcps when parent omitted it warns; clearing does NOT warn
    res_add = resolve_profile(
        {"access": {"allowed_cross_env_mcps": [cross_uri]}},
        {"access": {"allowed_schemes": ["mcp"]}},
    )
    assert any("allowed_cross_env_mcps" in w for w in res_add.warnings)
    res_clear = resolve_profile(
        {"access": {"allowed_cross_env_mcps": []}},
        {"access": {"allowed_cross_env_mcps": [cross_uri]}},
    )
    assert not any("allowed_cross_env_mcps" in w for w in res_clear.warnings)
    with pytest.raises(ProveviError, match="strict parent profile forbids enabling access.allowed_cross_env_mcps"):
        resolve_profile(
            {"access": {"allowed_cross_env_mcps": [cross_uri]}},
            {"inheritance": {"override_policy": "strict"}, "access": {"allowed_schemes": ["mcp"]}},
        )
    with pytest.raises(ProveviError, match="strict parent profile forbids enabling access.allowed_cross_env_mcps"):
        resolve_profile(
            {"access": {"allowed_cross_env_mcps": [cross_uri]}},
            {"inheritance": {"override_policy": "strict"}},
        )

    # ResourceBroker + check_mcp_uri allow explicit same-org cross-env MCP, deny other env & other org
    from provcat.uri import parse as parse_uri

    scope = RunScope("run-20260101T000000Z-11111111", "acme", "fin", "dev", "alice")
    assert check_mcp_uri(parse_uri(cross_uri), scope, profile=pol) is None
    assert "not this run's env" in (
        check_mcp_uri(parse_uri("mcp://acme/shared/staging/lookup"), scope, profile=pol) or ""
    )
    assert "not this run's org" in (check_mcp_uri(parse_uri(other_org_uri), scope, profile=pol) or "")

    rb = ResourceBroker(allow=[cross_uri, "mcp://acme/shared/staging/lookup"], profile=pol)
    assert rb.decide(scope, cross_uri, "api", "mcp").granted
    assert not rb.decide(scope, "mcp://acme/shared/staging/lookup", "api", "mcp").granted

    # Preflight allows the opted-in cross-env MCP manifest and denies non-opted-in cross-env MCP
    cat = _make_git_catalog(tmp_path)
    cat.fs(register=False).pipe_file(
        f"{cross_uri}/mcp.yaml",
        b"name: lookup\nkind: external_mcp\nurl: https://example.com/mcp\npolicy:\n  read_only: true\n",
    )
    cat.commit(cross_uri, "seed cross-env mcp")
    cred_refs = validate_mcp_and_paged_preflight(
        cat,
        mcp_servers=(cross_uri,),
        provcat_ro_prefixes=(),
        org="acme",
        domain="fin",
        env="dev",
        profile=pol,
    )
    assert cred_refs == []

    with pytest.raises(ProveviError, match="does not match run scope"):
        validate_mcp_and_paged_preflight(
            cat,
            mcp_servers=("mcp://acme/shared/staging/other",),
            provcat_ro_prefixes=(),
            org="acme",
            domain="fin",
            env="dev",
            profile=pol,
        )


def test_denied_profile_pin_omitted_from_lineage_and_records_access_denied_in_strict_net(tmp_path: Path) -> None:
    """Broker-denied leaf profile_pin is omitted from run_created and still writes access_denied under strict net."""
    cat = _make_git_catalog(tmp_path)
    prof_uri = "profile://acme/fin/dev/restricted"
    cat.fs(register=False).pipe_file(
        f"{prof_uri}/profile.yaml",
        b"sandbox:\n  network_mode: host\n",
    )
    committed = str(cat.commit(prof_uri, "seed restricted profile"))
    prof_pin = f"{prof_uri}?at={committed.split('?at=', 1)[1]}"

    ev_store = SqliteStore(tmp_path / "evidence.db")
    # Broker explicitly excludes the profile_pin so preflight denies it
    broker = ResourceBroker(allow=["data://acme/fin/dev/unused"])

    outcome = asyncio.run(
        run_agent(
            AgentSpec(
                name="denied-prof",
                backend="litellm",
                model="openai/gpt-4o-mini",
                prompt="hi",
                settings={"network_mode": "host"},
            ),
            catalog=cat,
            org="acme",
            domain="fin",
            env="dev",
            actor="alice",
            runs_root=tmp_path / "runs",
            store=ev_store,
            broker=broker,
            profile_pin=prof_pin,
            mode="strict",
        )
    )
    assert outcome.status == "failed"
    events = [json.loads(line) for line in ev_store.read_run(outcome.run_id).lines()]
    created = next(ev for ev in events if ev["type"] == "run_created")
    assert "profile_pin" not in created["data"]
    assert any(ev["type"] == "access_denied" and prof_pin in ev.get("refs", []) for ev in events)

    # When project is denied before profile authorization, unchecked profile_pin is NOT stamped and
    # strict network_mode != 'none' still lets access_denied evidence for project be recorded.
    proj_uri = "project://acme/fin/dev/p1"
    broker_proj_deny = ResourceBroker(allow=[prof_pin])
    outcome_proj = asyncio.run(
        run_agent(
            AgentSpec(
                name="denied-proj",
                backend="litellm",
                model="openai/gpt-4o-mini",
                prompt="hi",
                settings={"network_mode": "host"},
            ),
            catalog=cat,
            org="acme",
            domain="fin",
            env="dev",
            actor="alice",
            runs_root=tmp_path / "runs",
            store=ev_store,
            broker=broker_proj_deny,
            project=proj_uri,
            profile_pin=prof_pin,
            mode="strict",
        )
    )
    assert outcome_proj.status == "failed"
    ev_proj = [json.loads(line) for line in ev_store.read_run(outcome_proj.run_id).lines()]
    created_proj = next(ev for ev in ev_proj if ev["type"] == "run_created")
    assert "profile_pin" not in created_proj["data"]
    assert any(ev["type"] == "access_denied" and proj_uri in ev.get("refs", []) for ev in ev_proj)


def test_sandbox_and_docker_env_blocklist_and_symlink_guards(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Expanded loader/shell/Python env vars are stripped and symlinked event/mount paths are rejected."""
    for blocked in (
        "LD_PRELOAD",
        "LD_AUDIT",
        "LD_DEBUG",
        "DYLD_INSERT_LIBRARIES",
        "DYLD_LIBRARY_PATH",
        "PYTHONHOME",
        "PYTHONEXECUTABLE",
        "PYTHONPLATLIBDIR",
        "PYTHONBREAKPOINT",
        "BASH_ENV",
        "ENV",
    ):
        assert _is_blocked_extra_env(blocked)
    assert not _is_blocked_extra_env("MY_APP_FLAG")

    # _sanitized_uv_env drops ambient secrets and LD_*/DYLD_* vars
    monkeypatch.setenv("OPENAI_API_KEY", "sk-ambient-secret")
    monkeypatch.setenv("LD_AUDIT", "/tmp/evil.so")
    uv_env = _sanitized_uv_env(tmp_path / "venv")
    assert "OPENAI_API_KEY" not in uv_env
    assert "LD_AUDIT" not in uv_env
    assert uv_env["UV_PROJECT_ENVIRONMENT"] == str(tmp_path / "venv")

    # Symlink rejection on _validate_events_path and sandbox command builders
    real_dir = tmp_path / "real"
    real_dir.mkdir()
    real_file = tmp_path / "outside.ndjson"
    real_file.write_text("", encoding="utf-8")
    sym_dir = tmp_path / "sym-dir"
    sym_dir.symlink_to(real_dir)
    with pytest.raises(ProvrunError, match="symlink"):
        _validate_events_path(sym_dir)

    sym_file = real_dir / "events.ndjson"
    sym_file.symlink_to(real_file)
    with pytest.raises(ProvrunError, match="symlink"):
        _validate_events_path(real_dir)

    dir_events = tmp_path / "dir-as-file"
    (dir_events / "events.ndjson").mkdir(parents=True)
    with pytest.raises(ProvrunError, match="regular file"):
        _validate_events_path(dir_events)

    # bwrap, sandbox_exec, none, and docker all drop blocked extra_env and reject symlinked paths
    in_dir = tmp_path / "input"
    out_dir = tmp_path / "output"
    scr_dir = tmp_path / "scratch"
    code_dir = tmp_path / "code"
    ev_dir = tmp_path / "events"
    venv_dir = tmp_path / "venv"
    for d in (in_dir, out_dir, scr_dir, code_dir, ev_dir, venv_dir / "bin"):
        d.mkdir(parents=True, exist_ok=True)
    (venv_dir / "bin" / "python").write_text("#!/bin/sh\n", encoding="utf-8")

    extra = {"LD_AUDIT": "/x", "DYLD_FOO": "/y", "PYTHONHOME": "/z", "BASH_ENV": "/w", "SAFE_VAR": "1"}
    bwrap_cmd = build_bwrap_command(
        bwrap_bin="/usr/bin/bwrap",
        venv_dir=venv_dir,
        code_dir=code_dir,
        input_dir=in_dir,
        output_dir=out_dir,
        scratch_dir=scr_dir,
        events_dir=ev_dir,
        entrypoint=("python", "-c", "pass"),
        extra_env=extra,
    )
    bwrap_joined = " ".join(bwrap_cmd)
    assert "LD_AUDIT" not in bwrap_joined and "DYLD_FOO" not in bwrap_joined and "PYTHONHOME" not in bwrap_joined
    assert "SAFE_VAR" in bwrap_joined

    sym_in = tmp_path / "sym-in"
    sym_in.symlink_to(in_dir)
    with pytest.raises(ProvrunError, match="symlink"):
        build_bwrap_command(
            bwrap_bin="/usr/bin/bwrap",
            venv_dir=venv_dir,
            code_dir=code_dir,
            input_dir=sym_in,
            output_dir=out_dir,
            scratch_dir=scr_dir,
            events_dir=ev_dir,
            entrypoint=("python", "-c", "pass"),
        )

    _, se_env = build_sandbox_exec_command(
        sandbox_exec_bin="/usr/bin/sandbox-exec",
        venv_dir=venv_dir,
        code_dir=code_dir,
        input_dir=in_dir,
        output_dir=out_dir,
        scratch_dir=scr_dir,
        events_dir=ev_dir,
        entrypoint=("python", "-c", "pass"),
        extra_env=extra,
    )
    assert "LD_AUDIT" not in se_env and "BASH_ENV" not in se_env and se_env["SAFE_VAR"] == "1"

    _, none_env = _build_unisolated_command(
        venv_dir=venv_dir,
        code_dir=code_dir,
        input_dir=in_dir,
        output_dir=out_dir,
        scratch_dir=scr_dir,
        events_dir=ev_dir,
        skills_dir=None,
        entrypoint=("python", "-c", "pass"),
        extra_env=extra,
        python_executable=None,
    )
    assert "LD_AUDIT" not in none_env and "PYTHONBREAKPOINT" not in none_env and none_env["SAFE_VAR"] == "1"

    docker_cmd = build_docker_run_command(
        docker_bin="/usr/bin/docker",
        image="ghcr.io/example/worker@sha256:" + "a" * 64,
        container_name="mc-test-env",
        run_id="run-20260101T000000Z-12345678",
        execution_id="exec-20260101T000000Z-12345678",
        input_dir=in_dir,
        output_dir=out_dir,
        scratch_dir=scr_dir,
        events_file=ev_dir / "events.ndjson",
        entrypoint=("python", "-c", "pass"),
        extra_env=extra,
    )
    docker_joined = " ".join(docker_cmd)
    assert "LD_AUDIT=" not in docker_joined and "DYLD_FOO=" not in docker_joined and "SAFE_VAR=1" in docker_joined

    # Docker _validate_mount_path rejects symlinks and non-directories when must_be_dir=True
    with pytest.raises(RunSettingError, match="symlink"):
        _validate_mount_path(sym_in, label="host_input")
    not_dir = tmp_path / "plain.txt"
    not_dir.write_text("hi", encoding="utf-8")
    with pytest.raises(RunSettingError, match="directory"):
        _validate_mount_path(not_dir, label="host_input", must_be_dir=True)


def test_node_blob_cache_containment_and_atomic_corrupt_repair(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """NodeBlobCache confines folder_done, handles EISDIR races, and repairs corrupt trees atomically."""
    cache = NodeBlobCache(tmp_path / "cache")
    outside = tmp_path / "outside-tree"
    outside.mkdir()
    (outside / "a.txt").write_text("hi", encoding="utf-8")
    # Forged done record pointing outside cache root is rejected
    cache._write_json(
        cache._record("done", "s1", ["ds"]),
        {"store": "s1", "key": ["ds"], "version": "v1", "path": str(outside)},
    )
    assert cache.folder_done("s1", ["ds"], "v1") is None

    # Corrupt tree repair replaces atomically without leaving an empty gap
    src = tmp_path / "src"
    src.mkdir()
    (src / "f.txt").write_text("hello", encoding="utf-8")
    dest, digest = cache.snapshot(src, "ds")
    assert dest.is_dir() and (dest / "f.txt").read_text(encoding="utf-8") == "hello"

    # Corrupt the cached tree (thaw and alter file) and re-snapshot -> atomically repaired
    os.chmod(dest, 0o755)
    os.chmod(dest / "f.txt", 0o644)
    (dest / "f.txt").write_text("corrupted", encoding="utf-8")
    repaired, digest2 = cache.snapshot(src, "ds")
    assert repaired == dest and digest2 == digest
    assert (repaired / "f.txt").read_text(encoding="utf-8") == "hello"

    # Simulate concurrent file->dir race (EISDIR on unlink) during install_folder
    f_dest = cache._version_folder_path("s1", ["race"], "v2")
    f_dest.parent.mkdir(parents=True, exist_ok=True)
    f_dest.write_text("stale-file", encoding="utf-8")
    real_unlink = os.unlink

    def _flaky_unlink(path: Any, *args: Any, **kwargs: Any) -> None:
        if Path(path) == f_dest:
            real_unlink(path)
            f_dest.mkdir(parents=True, exist_ok=True)
            (f_dest / "f.txt").write_text("hello", encoding="utf-8")
            raise OSError(errno.EISDIR, "Is a directory")
        real_unlink(path, *args, **kwargs)

    monkeypatch.setattr(os, "unlink", _flaky_unlink)
    installed = cache.install_folder(
        "s1", ["race"], "v2", lambda d: (d / "f.txt").write_text("hello", encoding="utf-8")
    )
    assert cache.folder_done("s1", ["race"], "v2") == installed


def test_staging_transport_redirect_downgrade_userinfo_and_streaming(tmp_path: Path) -> None:
    """Staging transport blocks userinfo URLs, blocks HTTPS->HTTP redirects, and streams blobs with caps."""
    cache = NodeBlobCache(tmp_path / "cache")
    transport = RemoteStagingTransport(cache, max_blob_bytes=1500, allow_http_loopback=True)
    with pytest.raises(InputCheckError, match="userinfo"):
        transport._validate_download_url("https://user:pass@example.com/blob")

    handler = _ValidatedRedirectHandler(transport._validate_download_url)
    req = urllib.request.Request("https://example.com/start")
    with pytest.raises(InputCheckError, match="downgrade"):
        handler.redirect_request(req, io.BytesIO(), 302, "Found", {}, "http://127.0.0.1/downgraded")

    # Streaming fetch verifies size cap and writes content directly to disk
    payload = b"streamed-chunk-" * 50
    expected_sha = hashlib.sha256(payload).hexdigest()

    class _FakeResp(io.BytesIO):
        def __enter__(self) -> _FakeResp:
            return self

        def __exit__(self, *_a: Any) -> None:
            self.close()

    class _FakeOpener:
        def open(self, _req: Any, timeout: float = 30.0) -> _FakeResp:
            return _FakeResp(payload)

    with patch("provrun.staging_transport.urllib.request.build_opener", return_value=_FakeOpener()):
        dest = tmp_path / "streamed.bin"
        size, digest = transport._stream_fetch_to_file("https://example.com/blob", dest, expected_size=len(payload))
        assert size == len(payload) and digest == expected_sha and dest.read_bytes() == payload

        small_transport = RemoteStagingTransport(cache, max_blob_bytes=10, allow_http_loopback=True)
        with pytest.raises(InputCheckError, match="exceeds max_blob_bytes"):
            small_transport._stream_fetch_to_file("https://example.com/blob", tmp_path / "too_big.bin")


def test_local_encrypted_vault_v2_mac_framing_flock_and_symlinks(tmp_path: Path) -> None:
    """LocalEncryptedSecretsManager writes v2 framed MAC, reads v1, rejects symlinks, and serializes writes."""
    vault = tmp_path / "vault.json"
    mgr = LocalEncryptedSecretsManager(vault, "master-passphrase")
    mgr.set_secret("k1", "v1")
    doc = json.loads(vault.read_text(encoding="utf-8"))
    assert doc["v"] == 2
    assert stat.S_IMODE(vault.stat().st_mode) == 0o600

    # Tampering version from 2 -> 1 breaks the framed MAC
    doc["v"] = 1
    vault.write_text(json.dumps(doc), encoding="utf-8")
    with pytest.raises(SecretError, match="authentication failed"):
        mgr.list_keys()

    # Valid legacy v1 vault still decrypts cleanly
    salt = b"s" * 16
    nonce = b"n" * 16
    enc_key, mac_key = _derive_keys("master-passphrase", salt)
    ct = _ctr_xor(enc_key, nonce, json.dumps({"legacy": "ok"}).encode("utf-8"))
    v1_mac = hmac.new(mac_key, salt + nonce + ct, hashlib.sha256).digest()
    v1_doc = {
        "v": 1,
        "salt": base64.b64encode(salt).decode("ascii"),
        "nonce": base64.b64encode(nonce).decode("ascii"),
        "ciphertext": base64.b64encode(ct).decode("ascii"),
        "mac": base64.b64encode(v1_mac).decode("ascii"),
    }
    vault.write_text(json.dumps(v1_doc), encoding="utf-8")
    assert mgr.resolve("local-vault:legacy").env_vars["LEGACY"] == "ok"

    # Bad salt/nonce length is rejected
    v1_doc["salt"] = base64.b64encode(b"short").decode("ascii")
    vault.write_text(json.dumps(v1_doc), encoding="utf-8")
    with pytest.raises(SecretError, match="salt or nonce length"):
        mgr.list_keys()

    # Symlink rejection on vault path and lock file
    sym_vault = tmp_path / "sym-vault.json"
    sym_vault.symlink_to(vault)
    with pytest.raises(SecretError, match="symlink"):
        LocalEncryptedSecretsManager(sym_vault, "master-passphrase")

    vault2 = tmp_path / "vault2.json"
    lock2 = tmp_path / "vault2.json.lock"
    lock2.symlink_to(tmp_path / "nowhere")
    mgr2 = LocalEncryptedSecretsManager(vault2, "master-passphrase")
    with pytest.raises(SecretError, match="lock path must not be a symlink"):
        mgr2.set_secret("a", "b")

    # Concurrent flock-serialized set_secret preserves every key
    conc_vault = tmp_path / "conc.json"
    conc_mgr = LocalEncryptedSecretsManager(conc_vault, "master-passphrase")
    errors: list[BaseException] = []

    def _writer(idx: int) -> None:
        try:
            conc_mgr.set_secret(f"key_{idx}", f"val_{idx}")
        except BaseException as exc:  # pragma: no cover
            errors.append(exc)

    threads = [threading.Thread(target=_writer, args=(i,)) for i in range(6)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not errors
    assert conc_mgr.list_keys() == [f"key_{i}" for i in range(6)]

    # Read-only vault directory succeeds on list_keys()/resolve(), and flock OSError wraps into SecretError
    ro_dir = tmp_path / "ro-vault-dir"
    ro_dir.mkdir()
    ro_vault = ro_dir / "vault.json"
    ro_mgr = LocalEncryptedSecretsManager(ro_vault, "master-passphrase")
    ro_mgr.set_secret("ro_key", "ro_val")
    (ro_dir / "vault.json.lock").unlink(missing_ok=True)
    ro_dir.chmod(0o555)
    try:
        assert ro_mgr.list_keys() == ["ro_key"]
        assert ro_mgr.resolve("local-vault:ro_key").env_vars["RO_KEY"] == "ro_val"
    finally:
        ro_dir.chmod(0o755)

    with (
        patch("provrun.secrets.fcntl.flock", side_effect=PermissionError("flock blocked")),
        pytest.raises(SecretError, match="cannot lock encrypted vault"),
    ):
        conc_mgr.list_keys()


def test_orchestrator_atomic_json_and_immediate_cancel_sigkill(tmp_path: Path) -> None:
    """_atomic_write_json creates 0600 files and immediate cancel escalates SIGTERM to SIGKILL."""
    target = tmp_path / "payload.json"
    _atomic_write_json(target, {"a": 1}, mode=0o600)
    assert json.loads(target.read_text(encoding="utf-8")) == {"a": 1}
    assert stat.S_IMODE(target.stat().st_mode) == 0o600

    # Immediate cancel escalation on a subprocess ignoring SIGTERM
    store = SqliteExecutionStore(tmp_path / "executions.db")
    orch = LocalProcessOrchestrator(store, work_dir=tmp_path / "work")

    async def _run_cancel_race() -> None:
        plan = ExecutionPlan(
            kind="single_run",
            run_settings=RunSettings(org="acme", domain="fin", env="dev", actor="alice"),
            runtime_config=RuntimeConfig(topology="subprocess"),
            payload={"run_file": {}},
        )
        # Spawn a tiny python process that traps SIGTERM so SIGKILL escalation triggers
        orig_exec = asyncio.create_subprocess_exec

        async def _spawn_trapped(*_args: Any, **kwargs: Any) -> asyncio.subprocess.Process:
            return await orig_exec(
                sys.executable,
                "-c",
                "import signal, time; signal.signal(signal.SIGTERM, lambda *_: None); time.sleep(30)",
                start_new_session=True,
                stdout=kwargs.get("stdout"),
                stderr=kwargs.get("stderr"),
            )

        orig_update = store.update_status

        def _force_cancelled(eid: str, status: str, **kwargs: Any) -> Any:
            if status == "running":
                # Simulate concurrent cancel arriving before running transition
                orig_update(eid, "cancelled", error="cancelled before start")
            return orig_update(eid, status, **kwargs)

        async def _timeout_wait_for(coro: Any, timeout: float) -> Any:
            coro.close()
            raise asyncio.TimeoutError

        with (
            patch("asyncio.create_subprocess_exec", side_effect=_spawn_trapped),
            patch.object(store, "update_status", side_effect=_force_cancelled),
            patch("provrun.orchestrator.asyncio.wait_for", side_effect=_timeout_wait_for),
        ):
            handle = await orch.submit(plan)
            assert handle.status == "cancelled"
            assert plan.execution_id not in orch._procs

    asyncio.run(_run_cancel_race())


def test_pydantic_ai_provider_factory_avoids_os_environ_mutation() -> None:
    """_infer_model_with_env passes leased OpenAI API keys via provider_factory without mutating os.environ."""
    os.environ.pop("OPENAI_API_KEY", None)
    seen_env_during_infer: list[str | None] = []

    def _fake_infer_with_factory(model_name: str, provider_factory: Any = None) -> Any:
        seen_env_during_infer.append(os.environ.get("OPENAI_API_KEY"))
        assert provider_factory is not None
        prov = provider_factory("openai")
        seen_env_during_infer.append(os.environ.get("OPENAI_API_KEY"))
        return SimpleNamespace(model_name=model_name, provider=prov)

    res = _infer_model_with_env(
        _fake_infer_with_factory,
        "openai:gpt-4o-mini",
        {"OPENAI_API_KEY": "sk-leased-never-in-environ"},
    )
    assert seen_env_during_infer == [None, None]
    assert "OPENAI_API_KEY" not in os.environ
    assert res.provider.client.api_key == "sk-leased-never-in-environ"

    # LiteLLMProvider consumes api_base (not base_url) for LITELLM_API_BASE without mutating os.environ
    os.environ.pop("LITELLM_API_KEY", None)
    os.environ.pop("LITELLM_API_BASE", None)

    def _fake_infer_litellm(model_name: str, provider_factory: Any = None) -> Any:
        assert provider_factory is not None
        prov = provider_factory("litellm")
        return SimpleNamespace(model_name=model_name, provider=prov)

    res_ll = _infer_model_with_env(
        _fake_infer_litellm,
        "litellm:gpt-4o-mini",
        {"LITELLM_API_KEY": "sk-ll", "LITELLM_API_BASE": "https://proxy.example/v1"},
    )
    assert "LITELLM_API_KEY" not in os.environ and "LITELLM_API_BASE" not in os.environ
    assert str(res_ll.provider.base_url).rstrip("/") == "https://proxy.example/v1"
    assert res_ll.provider.client.api_key == "sk-ll"


def test_provui_jobs_nul_guard_roots_flock_and_watch_race(tmp_path: Path) -> None:
    """provui JobSupervisor guards NULs, narrows allowed_log_roots, locks done append, and holds _procs."""
    from provui.jobs import JobSupervisor, _append_done_if_missing, _safe_execution_log_path

    store = SqliteExecutionStore(tmp_path / "executions.db")
    sup = JobSupervisor(store, work_dir=tmp_path / "work", runs_root=tmp_path / "runs")

    # NUL byte rejected
    assert _safe_execution_log_path(str(tmp_path / "work" / "bad\x00.log"), sup.allowed_log_roots()) is None

    # allowed_log_roots excludes executions.db parent while redact_roots still includes it
    assert tmp_path.resolve() not in sup.allowed_log_roots()
    assert (tmp_path / "executions").resolve() in sup.allowed_log_roots()
    assert tmp_path.resolve() in sup.redact_roots()
    assert _safe_execution_log_path(str(tmp_path / "executions.db"), sup.allowed_log_roots()) is None

    # Concurrent _append_done_if_missing emits exactly one done line and ignores symlinks
    stream = tmp_path / "work" / "race.jsonl"
    threads = [
        threading.Thread(target=_append_done_if_missing, args=(stream,), kwargs={"status": "completed"})
        for _ in range(8)
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    lines = [json.loads(ln) for ln in stream.read_text(encoding="utf-8").splitlines() if ln.strip()]
    assert len(lines) == 1 and lines[0]["type"] == "done"

    sym_stream = tmp_path / "work" / "sym.jsonl"
    sym_stream.symlink_to(stream)
    _append_done_if_missing(sym_stream, status="failed")
    assert len(stream.read_text(encoding="utf-8").splitlines()) == 1

    # _watch_process keeps execution_id in _procs until transition_status completes
    j = sup.enqueue_run(
        actor="alice@example.com",
        run_file_dict={
            "run": {"org": "acme", "domain": "fin", "env": "dev", "actor": "alice"},
            "agent": {"name": "a", "backend": "litellm", "model": "m", "prompt": "p"},
        },
        dispatch_now=False,
    )
    spec_path = sup.work_dir / j.execution_id / "spec.json"
    assert stat.S_IMODE(spec_path.stat().st_mode) == 0o600
    store.transition_status(j.execution_id, "running", external_ref="pid:12345")

    in_procs_during_transition: list[bool] = []
    orig_transition = store.transition_status

    def _spy_transition(eid: str, status: str, **kwargs: Any) -> Any:
        if eid == j.execution_id:
            in_procs_during_transition.append(eid in sup._procs)
        return orig_transition(eid, status, **kwargs)

    class _DoneProc:
        def wait(self) -> int:
            return 0

    fake_proc = _DoneProc()
    sup._procs[j.execution_id] = fake_proc  # type: ignore[assignment]
    with patch.object(store, "transition_status", side_effect=_spy_transition):
        sup._watch_process(j.execution_id, fake_proc, sup.work_dir / j.execution_id / "stream.jsonl")  # type: ignore[arg-type]
    assert in_procs_during_transition == [True]
    assert j.execution_id not in sup._procs


def test_benefits_navigator_v2_tight_acls_and_missing_paged_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Benefits Navigator v2 restricts allowed_callers/MCP URIs and raises _McpProtocolError on missing /paged file."""
    sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "examples" / "benefits_navigator" / "src"))
    from benefits_navigator import bootstrap, worker_v2

    # worker_v2 raises _McpProtocolError (RuntimeError), NOT FileNotFoundError, when staged /paged file is missing
    in_dir = tmp_path / "input"
    out_dir = tmp_path / "output"
    paged_dir = tmp_path / "paged"
    for d in (in_dir, out_dir, paged_dir):
        d.mkdir()
    for fname, content in bootstrap.SYNTHETIC_TABLES.items():
        (in_dir / fname).write_text(content, encoding="utf-8")
    (in_dir / "_request.json").write_text(
        json.dumps(
            {
                "prompt": json.dumps(
                    {
                        "question": "Is physical therapy covered?",
                        "inputs": {
                            "member_id": "M003",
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

    monkeypatch.setenv("PROVRUN_PAGED_DIR", str(paged_dir))
    with (
        patch.object(
            worker_v2,
            "_call_mcp",
            return_value={"agent_path": "/paged/missing_digest.txt", "uri": "data://acme/benefits/staging/plans/x.txt"},
        ),
        pytest.raises(worker_v2._McpProtocolError, match="missing paged file"),
    ):
        worker_v2.run_worker_v2(
            input_dir=in_dir,
            output_dir=out_dir,
            paged_dir=paged_dir,
            mcp_call_bin="/bin/true",
        )

    # Verify tightened ACL constants in bootstrap source
    src_text = Path(bootstrap.__file__).read_text(encoding="utf-8")
    assert "allowed_callers=(APP_V2_URI,)" in src_text
    assert '[PROVIDER_MCP_URI, "mcp://acme/benefits/staging/provcat-ro"]' in src_text


def test_pr1b_defensive_error_branches(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Exercise all defensive OSError, fallback, and mismatch branches introduced in PR 1B."""
    from provcat.errors import StoreError
    from provrun.code_pkg import CodeManifest, CodeSource, ContainerRuntime
    from provrun.worker_protocol import WorkerRequest

    # 1. profiles.py: non-mcp:// URI returns False
    pol = compile_profile_policy({"access": {"allowed_cross_env_mcps": ["mcp://acme/shared/prod/x"]}})
    assert not pol.allows_cross_env_mcp("data://acme/shared/prod/x")

    # 2. node_cache.py: folder_done OSError on resolve, _is_valid_tree exception, install_folder unlink errors
    cache = NodeBlobCache(tmp_path / "nc")
    cache._write_json(
        cache._record("done", "s1", ["bad"]),
        {"store": "s1", "key": ["bad"], "version": "v1", "path": str(cache.root / "x")},
    )
    with patch.object(Path, "resolve", side_effect=OSError("resolve boom")):
        assert cache.folder_done("s1", ["bad"], "v1") is None

    some_tree = tmp_path / "tree_err"
    some_tree.mkdir()
    with patch("provcat.node_cache.kind_of", side_effect=StoreError("corrupt")):
        assert not cache._is_valid_tree(some_tree, "dir", "a" * 64)

    # install_folder: non-EISDIR/EPERM OSError propagates as StoreError
    d_err = cache._version_folder_path("s1", ["k_err"], "v1")
    d_err.parent.mkdir(parents=True, exist_ok=True)
    d_err.write_text("x", encoding="utf-8")
    with (
        patch("os.unlink", side_effect=OSError(errno.EACCES, "denied")),
        pytest.raises(StoreError, match="cannot write"),
    ):
        cache.install_folder("s1", ["k_err"], "v1", lambda _d: None)

    # install_folder: EPERM where dest disappears before lstat -> proceeds to fresh rename
    d_vanish = cache._version_folder_path("s1", ["k_van"], "v1")
    d_vanish.parent.mkdir(parents=True, exist_ok=True)
    d_vanish.write_text("x", encoding="utf-8")
    real_unlink = os.unlink

    def _vanish_unlink(p: Any, *args: Any, **kwargs: Any) -> None:
        if Path(p) == d_vanish:
            real_unlink(p)
            raise OSError(errno.EPERM, "vanished")
        real_unlink(p, *args, **kwargs)

    with patch("os.unlink", side_effect=_vanish_unlink):
        out_v = cache.install_folder("s1", ["k_van"], "v1", lambda d: (d / "a.txt").write_text("ok", encoding="utf-8"))
        assert (out_v / "a.txt").read_text(encoding="utf-8") == "ok"

    # install_folder: EPERM where dest is still a regular file -> re-raises StoreError
    d_still = cache._version_folder_path("s1", ["k_still"], "v1")
    d_still.parent.mkdir(parents=True, exist_ok=True)
    d_still.write_text("still-file", encoding="utf-8")
    with (
        patch("os.unlink", side_effect=OSError(errno.EPERM, "still file")),
        pytest.raises(StoreError, match="cannot write"),
    ):
        cache.install_folder("s1", ["k_still"], "v1", lambda _d: None)

    # 3. pydantic_ai.py: non-callable, unmatched kwarg, unmatched env, empty env value, unmapped provider
    assert not _accepts_provider_factory(123)  # type: ignore[arg-type]

    class _MinProv:
        def __init__(self, api_key: str | None = None) -> None:
            self.api_key = api_key
            self.seen_extra = os.environ.get("EXTRA_KEY")

    def _call_factory(name: str, env: dict[str, str]) -> Any:
        return _infer_model_with_env(lambda _m, provider_factory=None: provider_factory(name), f"{name}:m", env)

    with patch("pydantic_ai.providers.infer_provider_class", return_value=_MinProv):
        # base_url not in _MinProv.__init__ (hits continue), plus EXTRA_KEY unmatched_env -> overlay path
        p1 = _call_factory("openai", {"OPENAI_API_KEY": "k", "OPENAI_BASE_URL": "https://x", "EXTRA_KEY": "ex"})
        assert p1.api_key == "k" and p1.seen_extra == "ex" and "EXTRA_KEY" not in os.environ
        # Empty env dict directly to _build_provider_factory hits bare provider_cls()
        p2 = _build_provider_factory({})("openai")
        assert p2.api_key is None
    with patch("pydantic_ai.providers.infer_provider", side_effect=lambda n: (n, os.environ.get("BEDROCK_KEY"))):
        p3 = _call_factory("bedrock", {"BEDROCK_KEY": "bk"})
        assert p3 == ("bedrock", "bk") and "BEDROCK_KEY" not in os.environ

    # 4. secrets.py: post-init symlink, chmod error, non-RO open error, RO fallback error, missing keys
    v_path = tmp_path / "post_sym.json"
    v_mgr = LocalEncryptedSecretsManager(v_path, "pw")
    assert v_mgr.delete_secret("nope") is False
    with pytest.raises(SecretError, match="not found"):
        v_mgr.resolve("local-vault:nope")
    v_mgr.set_secret("k1", "v1")
    assert v_mgr.delete_secret("nope") is False

    # Exclusive lock chmod failure closes fd and raises SecretError
    with (
        patch("provrun.secrets.os.chmod", side_effect=PermissionError("no chmod")),
        pytest.raises(SecretError, match="cannot open encrypted vault lock file"),
    ):
        v_mgr.set_secret("k2", "v2")

    # Shared lock non-RO error raises SecretError
    with (
        patch("provrun.secrets.os.open", side_effect=OSError(errno.ENFILE, "too many")),
        pytest.raises(SecretError, match="cannot open encrypted vault lock file"),
    ):
        v_mgr.list_keys()

    # Shared lock RO fallback OSError raises SecretError
    open_calls = 0

    def _ro_then_eloop(*_args: Any, **_kwargs: Any) -> int:
        nonlocal open_calls
        open_calls += 1
        if open_calls == 1:
            raise OSError(errno.EROFS, "read-only fs")
        raise OSError(errno.ELOOP, "symlink race")

    with (
        patch("provrun.secrets.os.open", side_effect=_ro_then_eloop),
        pytest.raises(SecretError, match="cannot open encrypted vault lock file"),
    ):
        v_mgr.list_keys()

    # Post-init vault symlink rejected on _check_not_symlink
    v_path.unlink()
    v_path.symlink_to(tmp_path / "elsewhere")
    with pytest.raises(SecretError, match="symlink"):
        v_mgr.list_keys()

    # 5. staging_transport.py: expected_size exceeded, short download, SHA mismatch via fetch_blob
    tr = RemoteStagingTransport(cache, max_blob_bytes=1024, allow_http_loopback=True)

    class _BytesResp(io.BytesIO):
        def __enter__(self) -> _BytesResp:
            return self

        def __exit__(self, *_a: Any) -> None:
            self.close()

    class _Opener:
        def __init__(self, data: bytes) -> None:
            self._data = data

        def open(self, _req: Any, timeout: float = 30.0) -> _BytesResp:
            return _BytesResp(self._data)

    with patch("provrun.staging_transport.urllib.request.build_opener", return_value=_Opener(b"0123456789")):
        with pytest.raises(InputCheckError, match="exceeds expected size"):
            tr._stream_fetch_to_file("https://example.com/b", tmp_path / "exp.bin", expected_size=4)

    with patch("provrun.staging_transport.urllib.request.build_opener", return_value=_Opener(b"short")):
        ref_short = StagingFileRef(
            rel_path="a.txt",
            size=10,
            sha256=hashlib.sha256(b"0123456789").hexdigest(),
            presigned_url="https://example.com/b",
        )
        with pytest.raises(InputCheckError, match="downloaded 5 bytes != expected 10"):
            tr.fetch_blob(ref_short)

    with patch("provrun.staging_transport.urllib.request.build_opener", return_value=_Opener(b"wrong-body")):
        ref_bad_sha = StagingFileRef(
            rel_path="a.txt",
            size=10,
            sha256=hashlib.sha256(b"0123456789").hexdigest(),
            presigned_url="https://example.com/b",
        )
        with pytest.raises(InputCheckError, match="SHA-256 mismatch"):
            tr.fetch_blob(ref_bad_sha)

    # 6. docker_orchestrator.py & sandbox_uv.py: symlinked worker_events dir/file and dir-as-events.ndjson
    fake_ctx_dir = tmp_path / "run_ctx"
    fake_ctx_dir.mkdir()
    fake_in = tmp_path / "d_in"
    fake_out = tmp_path / "d_out"
    fake_scr = tmp_path / "d_scr"
    fake_code = tmp_path / "d_code"
    for d in (fake_in, fake_out, fake_scr, fake_code):
        d.mkdir()
    fake_ctx = SimpleNamespace(folder=fake_ctx_dir, run_id="run-20260101T000000Z-abcdef01")
    fake_run = SimpleNamespace(input_dir=fake_in, output_dir=fake_out, scratch_dir=fake_scr)
    fake_req = WorkerRequest(
        run_id="run-20260101T000000Z-abcdef01",
        prompt="hi",
        instructions="",
        settings={},
    )
    fake_manifest = CodeManifest(
        kind="workflow",
        name="demo",
        source=CodeSource(repo="github://acme/demo", commit="a" * 40),
        container=ContainerRuntime(
            image="ghcr.io/acme/demo@sha256:" + "a" * 64,
            entrypoint=("python", "-c", "pass"),
        ),
    )

    real_ev_dir = tmp_path / "real_ev_dir"
    real_ev_dir.mkdir()
    (fake_ctx_dir / "worker_events").symlink_to(real_ev_dir)
    with (
        patch("provrun.docker_orchestrator.probe_docker", return_value=SimpleNamespace(ok=True, binary="/bin/true")),
        pytest.raises(ProvrunError, match="worker events directory must not be a symlink"),
    ):
        asyncio.run(run_container_worker(fake_ctx, fake_run, fake_req, manifest=fake_manifest))  # type: ignore[arg-type]

    with (
        patch("provrun.sandbox_uv.ensure_uv_venv", return_value=None),
        pytest.raises(ProvrunError, match="worker events directory must not be a symlink"),
    ):
        asyncio.run(
            run_sandboxed_worker(
                fake_ctx,  # type: ignore[arg-type]
                fake_run,  # type: ignore[arg-type]
                fake_req,
                code_dir=fake_code,
                entrypoint=("python", "-c", "pass"),
                sandbox="none",
            )
        )

    (fake_ctx_dir / "worker_events").unlink()
    (fake_ctx_dir / "worker_events").mkdir()
    (fake_ctx_dir / "worker_events" / "events.ndjson").symlink_to(tmp_path / "target.ndjson")
    with (
        patch("provrun.docker_orchestrator.probe_docker", return_value=SimpleNamespace(ok=True, binary="/bin/true")),
        pytest.raises(ProvrunError, match="worker events path must not be a symlink"),
    ):
        asyncio.run(run_container_worker(fake_ctx, fake_run, fake_req, manifest=fake_manifest))  # type: ignore[arg-type]

    (fake_ctx_dir / "worker_events" / "events.ndjson").unlink()
    (fake_ctx_dir / "worker_events" / "events.ndjson").mkdir()
    with (
        patch("provrun.docker_orchestrator.probe_docker", return_value=SimpleNamespace(ok=True, binary="/bin/true")),
        pytest.raises(ProvrunError, match="worker events path must be a regular file"),
    ):
        asyncio.run(run_container_worker(fake_ctx, fake_run, fake_req, manifest=fake_manifest))  # type: ignore[arg-type]
