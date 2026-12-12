"""Comprehensive tests for Phase 0A: SecretsManager, Orchestrator, ExecutionStore, wavefront DAG and CLI."""

from __future__ import annotations

import asyncio
import json
import os
import stat
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

from provcat import Catalog, YamlConfig
from provevi import open_store
from provrun import (
    AzureKeyVaultSecretsManager,
    ChainedSecretsManager,
    DagNodePlan,
    DagRunExecutor,
    ExecutionHandle,
    ExecutionPlan,
    LocalEncryptedSecretsManager,
    LocalEnvSecretsManager,
    LocalProcessOrchestrator,
    ModelEndpoint,
    ProvrunError,
    RunFileError,
    RunSettingError,
    RunSettings,
    RuntimeConfig,
    SqliteExecutionStore,
    SecretError,
    SecretLease,
    SweepQuestion,
    SweepSpec,
    build_sweep_dag,
    default_executions_db,
    default_secrets_manager,
    new_execution_id,
    parse_credential_ref,
    run_sweep,
    wavefront_questions,
)
from provrun.cli import _open_cli_orchestrator, main as cli_main
from provrun.orchestrator import _build_worker_env, _extract_run_ids, _is_pid_alive, _pid_from_ref
from provrun.orchestrator_worker import run_worker_payload
from provrun.backends import InProcessBackend, RunResult
from provrun.stagers import RunSpec


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_catalog(tmp_path: Path, *, with_runs_bundle: bool = False) -> tuple[Catalog, Path]:
    """Create a local provcat Catalog and write its YAML config to disk."""
    data_root = tmp_path / "cat_data"
    (data_root / "data").mkdir(parents=True, exist_ok=True)
    (data_root / "runs").mkdir(parents=True, exist_ok=True)
    stores: dict[str, dict[str, object]] = {"local": {"driver": "file", "root": str(data_root)}}
    schemes: dict[str, dict[str, object]] = {
        "data": {
            "parts": ["org", "domain", "env"],
            "rest": "path",
            "target": "local:///data/{org}/{domain}/{env}/{path}",
            "tenant": "org",
        }
    }
    if with_runs_bundle:
        schemes["run"] = {
            "parts": ["org", "domain", "env", "run_id"],
            "rest": "path",
            "target": "local:///runs/{org}/{domain}/{env}/{run_id}/{path}",
            "tenant": "org",
        }
    cfg_doc = {"stores": stores, "schemes": schemes}
    cfg_path = tmp_path / "catalog.yaml"
    cfg_path.write_text(yaml.safe_dump(cfg_doc), encoding="utf-8")
    cat = Catalog.open(YamlConfig(cfg_path))
    return cat, cfg_path


def _write_run_file(tmp_path: Path, *, store_path: Path, name: str = "agent1", mock_resp: str = "hello") -> Path:
    """Write a minimal mock-backed provrun RunFile YAML."""
    doc = {
        "run": {
            "org": "acme",
            "domain": "demo",
            "env": "dev",
            "actor": "tester@local",
            "store": f"sqlite:///{store_path}",
        },
        "agent": {
            "name": name,
            "backend": "litellm",
            "model": "openai/gpt-4o-mini",
            "prompt": "Say hello",
            "instructions": "Be brief",
            "settings": {"mock_response": mock_resp},
        },
    }
    p = tmp_path / f"{name}.run.yaml"
    p.write_text(yaml.safe_dump(doc), encoding="utf-8")
    return p


def _write_sweep_file(tmp_path: Path, *, store_path: Path, with_cross_setup: bool = False) -> Path:
    """Write a small diamond DAG SweepSpec YAML."""
    q2_deps = ["setup_a:q1a", "q1b"] if with_cross_setup else ["q1a", "q1b"]
    doc = {
        "run": {
            "org": "acme",
            "domain": "demo",
            "env": "dev",
            "actor": "tester@local",
            "store": f"sqlite:///{store_path}",
        },
        "setups": [
            {"name": "setup_a", "backend": "litellm", "model": "openai/gpt-4o-mini"},
            {"name": "setup_b", "backend": "litellm", "model": "openai/gpt-4o"},
        ],
        "questions": [
            {"id": "q0", "prompt": "Root step", "mock_response": "root-answer"},
            {"id": "q1a", "prompt": "Branch A", "depends_on": ["q0"], "mock_response": "branch-a"},
            {"id": "q1b", "prompt": "Branch B", "depends_on": ["q0"], "mock_response": "branch-b"},
            {"id": "q2", "prompt": "Join", "depends_on": q2_deps, "mock_response": "join-answer"},
        ],
    }
    p = tmp_path / "diamond.sweep.yaml"
    p.write_text(yaml.safe_dump(doc), encoding="utf-8")
    return p


# ---------------------------------------------------------------------------
# SecretsManager tests
# ---------------------------------------------------------------------------


def test_parse_credential_ref_and_lease_redaction() -> None:
    """parse_credential_ref validates schemes and SecretLease never exposes secret values."""
    assert parse_credential_ref("env:OPENAI_API_KEY") == ("env", "OPENAI_API_KEY")
    assert parse_credential_ref("  LOCAL-VAULT : my_key ") == ("local-vault", "my_key")
    assert parse_credential_ref("azure-kv:myvault/mysecret") == ("azure-kv", "myvault/mysecret")
    assert parse_credential_ref("auth-file:/tmp/cred.json") == ("auth-file", "/tmp/cred.json")

    for bad in ("", "no_colon", "badscheme:foo", "env:   ", 123):  # type: ignore[arg-type]
        with pytest.raises(SecretError):
            parse_credential_ref(bad)

    lease = SecretLease(
        ref="env:API_KEY",
        scheme="env",
        env_vars={"API_KEY": "super-secret-value-123"},
        mount_paths=((Path("/tmp/auth.json"), "/run/secrets/auth.json"),),
        expires_at="2026-01-01T00:00:00Z",
        backend="local_env",
        metadata={"read_only": True},
    )
    assert "super-secret-value-123" not in repr(lease)
    assert "API_KEY" in repr(lease)
    redacted = lease.redacted_dict()
    assert "super-secret-value-123" not in json.dumps(redacted)
    assert redacted["env_keys"] == ["API_KEY"]
    assert redacted["mount_targets"] == ["/run/secrets/auth.json"]
    assert redacted["backend"] == "local_env"


def test_local_env_secrets_manager_env_and_auth_file(tmp_path: Path) -> None:
    """LocalEnvSecretsManager resolves env: and auth-file: with root confinement checks."""
    auth_dir = tmp_path / "auth"
    auth_dir.mkdir()
    auth_file = auth_dir / "creds.json"
    auth_file.write_text('{"token":"abc"}', encoding="utf-8")
    outside_file = tmp_path / "outside.json"
    outside_file.write_text("{}", encoding="utf-8")

    mgr = LocalEnvSecretsManager(
        environ={"OPENAI_API_KEY": "sk-test-secret", "EMPTY_KEY": ""},
        allowed_auth_roots=[auth_dir],
    )
    assert mgr.supports("env:OPENAI_API_KEY")
    assert mgr.supports(f"auth-file:{auth_file}")
    assert not mgr.supports("local-vault:foo")
    assert not mgr.supports("malformed")

    lease = mgr.resolve("env:OPENAI_API_KEY")
    assert lease.env_vars == {"OPENAI_API_KEY": "sk-test-secret"}
    assert lease.backend == "local_env"
    mgr.revoke(lease)  # static lease revoke is a safe no-op

    aliased = mgr.resolve("env:OPENAI_API_KEY", target_env="CUSTOM_KEY", ttl_seconds=60)
    assert aliased.env_vars == {"CUSTOM_KEY": "sk-test-secret"}

    with pytest.raises(SecretError, match="ttl_seconds"):
        mgr.resolve("env:OPENAI_API_KEY", ttl_seconds=0)
    with pytest.raises(SecretError, match="not set or empty"):
        mgr.resolve("env:MISSING_KEY")
    with pytest.raises(SecretError, match="not set or empty"):
        mgr.resolve("env:EMPTY_KEY")
    with pytest.raises(SecretError, match="does not support"):
        mgr.resolve("local-vault:foo")

    # auth-file default target and explicit -> target
    mount_lease = mgr.resolve(f"auth-file:{auth_file}")
    assert mount_lease.mount_paths == ((auth_file.resolve(), "/run/secrets/creds.json"),)
    assert mount_lease.metadata["read_only"] is True

    custom_mount = mgr.resolve(f"auth-file:{auth_file}->/root/.claude/creds.json")
    assert custom_mount.mount_paths == ((auth_file.resolve(), "/root/.claude/creds.json"),)

    with pytest.raises(SecretError, match="does not exist or is not a regular file"):
        mgr.resolve(f"auth-file:{auth_dir / 'missing.json'}")
    with pytest.raises(SecretError, match="does not exist or is not a regular file"):
        mgr.resolve(f"auth-file:{auth_dir}")
    with pytest.raises(SecretError, match="is empty"):
        mgr.resolve("auth-file:->/etc/passwd")
    with pytest.raises(SecretError, match="requires explicit allowed_auth_roots"):
        LocalEnvSecretsManager(environ={}).resolve(f"auth-file:{auth_file}")
    with pytest.raises(SecretError, match="outside allowed_auth_roots"):
        mgr.resolve(f"auth-file:{outside_file}")
    with pytest.raises(SecretError, match="normalized absolute POSIX path"):
        mgr.resolve(f"auth-file:{auth_file}->relative/path.json")
    with pytest.raises(SecretError, match="normalized absolute POSIX path"):
        mgr.resolve(f"auth-file:{auth_file}->/run/secrets/../../etc/shadow")
    with pytest.raises(SecretError, match="normalized absolute POSIX path"):
        mgr.resolve(f"auth-file:{auth_file}->/run/secrets/bad\nname")


def test_local_encrypted_secrets_manager_roundtrip_and_tamper(tmp_path: Path) -> None:
    """LocalEncryptedSecretsManager encrypts at rest (0600) and rejects wrong passphrases or tampering."""
    vault_path = tmp_path / "vault" / "secrets.enc.json"
    with pytest.raises(SecretError, match="passphrase"):
        LocalEncryptedSecretsManager(vault_path, "")

    mgr = LocalEncryptedSecretsManager(vault_path, "correct-horse-battery-staple")
    assert mgr.supports("local-vault:openai")
    assert not mgr.supports("env:OPENAI_API_KEY")
    assert not mgr.supports("not-a-ref")
    assert mgr.list_keys() == []
    assert mgr.delete_secret("nope") is False

    with pytest.raises(SecretError, match="non-empty"):
        mgr.set_secret("", "val")
    with pytest.raises(SecretError, match="non-empty"):
        mgr.set_secret("k", "")

    mgr.set_secret("openai-api/key", "sk-vault-secret-999")
    mgr.set_secret("anthropic", "sk-ant-111")
    assert mgr.list_keys() == ["anthropic", "openai-api/key"]

    # File exists with 0600 permissions and ciphertext does not contain plaintext.
    mode = stat.S_IMODE(vault_path.stat().st_mode)
    assert mode == 0o600
    raw_text = vault_path.read_text(encoding="utf-8")
    assert "sk-vault-secret-999" not in raw_text

    lease = mgr.resolve("local-vault:openai-api/key")
    assert lease.env_vars == {"OPENAI_API_KEY": "sk-vault-secret-999"}
    assert "sk-vault-secret-999" not in repr(lease)

    custom_lease = mgr.resolve("local-vault:anthropic", target_env="ANTHROPIC_KEY")
    assert custom_lease.env_vars == {"ANTHROPIC_KEY": "sk-ant-111"}

    with pytest.raises(SecretError, match="does not support"):
        mgr.resolve("env:FOO")
    with pytest.raises(SecretError, match="was not found"):
        mgr.resolve("local-vault:missing")

    # Wrong passphrase rejected by HMAC verification.
    wrong = LocalEncryptedSecretsManager(vault_path, "wrong-passphrase")
    with pytest.raises(SecretError, match="authentication failed"):
        wrong.list_keys()

    # Delete secret works and updates encrypted file.
    assert mgr.delete_secret("anthropic") is True
    assert mgr.list_keys() == ["openai-api/key"]

    # Corrupt envelope checks (tampered ciphertext, bad version, missing fields, invalid JSON).
    envelope = json.loads(vault_path.read_text(encoding="utf-8"))
    bad_ct = dict(envelope)
    bad_ct["ciphertext"] = "AAAA" + bad_ct["ciphertext"][4:]
    vault_path.write_text(json.dumps(bad_ct), encoding="utf-8")
    with pytest.raises(SecretError, match="authentication failed"):
        mgr.list_keys()

    bad_fields = {"v": 1, "salt": envelope["salt"]}
    vault_path.write_text(json.dumps(bad_fields), encoding="utf-8")
    with pytest.raises(SecretError, match="missing required cryptographic fields"):
        mgr.list_keys()

    vault_path.write_text(json.dumps({"v": 99}), encoding="utf-8")
    with pytest.raises(SecretError, match="unsupported format or version"):
        mgr.list_keys()

    vault_path.write_text("{not-json", encoding="utf-8")
    with pytest.raises(SecretError, match="cannot read encrypted vault"):
        mgr.list_keys()


def test_azure_key_vault_and_chained_secrets_manager(tmp_path: Path) -> None:
    """AzureKeyVaultSecretsManager caches clients per vault and ChainedSecretsManager routes across backends."""
    calls: list[str] = []

    class FakeClient:
        """Fake Azure SecretClient for unit testing without network."""

        def __init__(self, url: str) -> None:
            self.url = url

        def get_secret(self, name: str) -> SimpleNamespace:
            """Return deterministic secret value or simulate empty/error states."""
            if name == "boom":
                raise RuntimeError("vault unreachable")
            if name == "empty":
                return SimpleNamespace(value="")
            return SimpleNamespace(value=f"secret-for-{name}")

    def factory(url: str) -> FakeClient:
        """Record vault URL and construct a FakeClient."""
        calls.append(url)
        return FakeClient(url)

    az = AzureKeyVaultSecretsManager(client_factory=factory)
    assert az.supports("azure-kv:prod-vault/openai-key")
    assert not az.supports("env:OPENAI_API_KEY")
    assert not az.supports("bad")

    lease1 = az.resolve("azure-kv:prod-vault/openai-key")
    assert lease1.env_vars == {"OPENAI_KEY": "secret-for-openai-key"}
    assert lease1.metadata == {"vault": "prod-vault"}
    lease2 = az.resolve("azure-kv:prod-vault/other-key", target_env="MY_KEY")
    assert lease2.env_vars == {"MY_KEY": "secret-for-other-key"}
    assert calls == ["https://prod-vault.vault.azure.net"]  # cached client reused

    with pytest.raises(SecretError, match="does not support"):
        az.resolve("env:FOO")
    with pytest.raises(SecretError, match="invalid azure-kv reference"):
        az.resolve("azure-kv:no-slash")
    with pytest.raises(SecretError, match="failed to fetch"):
        az.resolve("azure-kv:prod-vault/boom")
    with pytest.raises(SecretError, match="is empty"):
        az.resolve("azure-kv:prod-vault/empty")

    # default_secrets_manager & ChainedSecretsManager routing.
    vault_file = tmp_path / "v.enc.json"
    LocalEncryptedSecretsManager(vault_file, "pw123").set_secret("db-pass", "s3cr3t")
    chained = default_secrets_manager(
        environ={
            "MY_ENV": "env-val",
            "PROVRUN_VAULT_PATH": str(vault_file),
            "PROVRUN_VAULT_PASSPHRASE": "pw123",
        },
        azure_client_factory=factory,
    )
    assert isinstance(chained, ChainedSecretsManager)
    assert chained.supports("env:MY_ENV")
    assert chained.supports("local-vault:db-pass")
    assert chained.supports("azure-kv:prod-vault/k1")
    assert not chained.supports("role:aws-exec")

    assert chained.resolve("env:MY_ENV").env_vars == {"MY_ENV": "env-val"}
    assert chained.resolve("local-vault:db-pass").env_vars == {"DB_PASS": "s3cr3t"}
    assert chained.resolve("azure-kv:prod-vault/k1").env_vars == {"K1": "secret-for-k1"}
    with pytest.raises(SecretError, match="no configured SecretsManager supports"):
        chained.resolve("role:aws-exec")

    # ModelEndpoint.from_dict accepts new credential_ref prefixes.
    for ref in ("local-vault:openai", "azure-kv:myvault/openai", "auth-file:/tmp/claude.json"):
        ep = ModelEndpoint.from_dict({"provider": "openai", "model": "gpt-4o-mini", "credential_ref": ref}, "test")
        assert ep.credential_ref == ref


# ---------------------------------------------------------------------------
# ExecutionStore & Orchestrator helpers
# ---------------------------------------------------------------------------


def test_execution_store_and_helper_functions(tmp_path: Path) -> None:
    """ExecutionStore CRUD, NDJSON events, default_executions_db and helper utilities work cleanly."""
    # default_executions_db resolution order
    explicit = tmp_path / "custom" / "exec.db"
    assert default_executions_db(environ={"PROVEVI_EXECUTIONS_DB": str(explicit)}) == explicit.resolve()
    ev_db = tmp_path / "data" / "evidence.db"
    assert default_executions_db(ev_db, environ={}) == (tmp_path / "data" / "executions.db").resolve()
    assert default_executions_db(tmp_path, environ={}) == (tmp_path / "executions.db").resolve()
    assert (
        default_executions_db(environ={"PROVEVI_STORE": str(ev_db)}) == (tmp_path / "data" / "executions.db").resolve()
    )
    assert default_executions_db(environ={}).name == "executions.db"

    assert new_execution_id().startswith("exec-")

    # Validation errors on RuntimeConfig & ExecutionPlan
    with pytest.raises(RunSettingError, match="runtime topology"):
        RuntimeConfig(topology="invalid_topo")
    settings = RunSettings(org="acme", domain="demo", env="dev", actor="a@b")
    with pytest.raises(RunSettingError, match="execution kind"):
        ExecutionPlan(kind="bad_kind", run_settings=settings)
    with pytest.raises(RunSettingError, match="max_parallel"):
        ExecutionPlan(kind="single_run", run_settings=settings, max_parallel=0)

    # Store CRUD
    store = SqliteExecutionStore(tmp_path / "executions.db")
    h1 = ExecutionHandle(
        execution_id="exec-1",
        kind="single_run",
        orchestrator_name="local_process",
        topology="in_process",
        status="running",
        requested_by="alice",
        metadata={"a": 1},
    )
    store.upsert(h1)
    assert store.get("exec-1") == h1
    assert store.get("missing") is None
    assert h1.to_dict()["execution_id"] == "exec-1"

    h2 = ExecutionHandle(
        execution_id="exec-2",
        kind="dag_sweep",
        orchestrator_name="local_process",
        topology="subprocess",
        status="completed",
        run_ids=("r1", "r2"),
    )
    store.upsert(h2)
    assert len(store.list()) == 2
    assert [h.execution_id for h in store.list(status="completed")] == ["exec-2"]
    assert [h.execution_id for h in store.list(kind="single_run")] == ["exec-1"]

    upd = store.update_status("exec-1", "completed", run_ids=["r9"], metadata={"b": 2})
    assert upd is not None
    assert upd.run_ids == ("r9",)
    assert upd.metadata == {"a": 1, "b": 2}
    assert store.update_status("missing", "failed") is None
    with pytest.raises(RunSettingError, match="invalid execution status"):
        store.update_status("exec-1", "bogus")

    # NDJSON event append & read
    log_path = tmp_path / "events" / "e1.ndjson"
    assert store.read_events(None) == []
    assert store.read_events(log_path) == []
    store.append_event(log_path, {"type": "step", "n": 1})
    with log_path.open("a", encoding="utf-8") as fh:
        fh.write("\n")
    store.append_event(log_path, {"type": "step", "n": 2})
    ev_all = store.read_events(log_path)
    assert [e["n"] for e in ev_all] == [1, 2]
    ev_tail = store.read_events(log_path, offset=2)
    assert [e["n"] for e in ev_tail] == [2]

    # Helper functions: _extract_run_ids, _pid_from_ref, _is_pid_alive, _build_worker_env
    assert _extract_run_ids(None) == ()
    assert _extract_run_ids(SimpleNamespace(run_id="r-single")) == ("r-single",)
    assert _extract_run_ids(
        SimpleNamespace(dag_run_id="dag-1", cells=[SimpleNamespace(run_id="c1"), SimpleNamespace(run_id="c2")])
    ) == ("dag-1", "c1", "c2")
    assert _extract_run_ids({"run_ids": ["x", "y"]}) == ("x", "y")
    assert _extract_run_ids({"run_id": "only-one"}) == ("only-one",)
    assert _extract_run_ids([{"target_id": "t1"}, {"run_id": "t2"}, {"target_id": "t1"}]) == ("t1", "t2")
    assert _extract_run_ids(42) == ()

    assert _pid_from_ref(None) is None
    assert _pid_from_ref("container:abc") is None
    assert _pid_from_ref("pid:notanint") is None
    assert _pid_from_ref("pid:-5") is None
    assert _pid_from_ref("pid:1234") == 1234
    assert _is_pid_alive(os.getpid()) is True
    assert _is_pid_alive(999_999_999) is False

    # Zombie detection in _is_pid_alive: spawn a fast child and check before reaping.
    zombie = subprocess.Popen([sys.executable, "-c", "pass"])
    try:
        # Wait briefly until child enters zombie state in /proc/<pid>/stat.
        import time

        for _ in range(50):
            stat_file = Path(f"/proc/{zombie.pid}/stat")
            if stat_file.is_file() and ") Z " in stat_file.read_text(encoding="utf-8", errors="replace"):
                break
            time.sleep(0.01)
        assert _is_pid_alive(zombie.pid) is False
    finally:
        zombie.wait()

    # _build_worker_env strips ambient secrets (including vault passphrase and PROVCAT_* tokens)
    # and injects only explicit safe base/config keys, env_allowlist, and leased vars.
    rc = RuntimeConfig(topology="subprocess", env_allowlist=("SAFE_CUSTOM",))
    lease = SecretLease(ref="env:LEASED_TOKEN", scheme="env", env_vars={"LEASED_TOKEN": "tok-123"})
    env = _build_worker_env(
        rc,
        [lease],
        base_environ={
            "PATH": "/usr/bin",
            "XDG_CACHE_HOME": "/tmp/cache",
            "XDG_DATA_HOME": "/tmp/data",
            "PROVCAT_CONFIG": "/tmp/c.yaml",
            "PROVCAT_GITHUB_TOKEN": "ghp-must-not-leak",
            "PROVRUN_VAULT_PASSPHRASE": "master-vault-pw-must-not-leak",
            "PROVRUN_VAULT_PATH": "/tmp/vault.enc.json",
            "SAFE_CUSTOM": "yes",
            "OPENAI_API_KEY": "sk-ambient-must-not-leak",
            "AWS_SECRET_ACCESS_KEY": "aws-secret-must-not-leak",
        },
    )
    assert env["PATH"] == "/usr/bin"
    assert env["XDG_CACHE_HOME"] == "/tmp/cache"
    assert env["XDG_DATA_HOME"] == "/tmp/data"
    assert env["PROVCAT_CONFIG"] == "/tmp/c.yaml"
    assert env["SAFE_CUSTOM"] == "yes"
    assert env["LEASED_TOKEN"] == "tok-123"
    assert "OPENAI_API_KEY" not in env
    assert "AWS_SECRET_ACCESS_KEY" not in env
    assert "PROVRUN_VAULT_PASSPHRASE" not in env
    assert "PROVRUN_VAULT_PATH" not in env
    assert "PROVCAT_GITHUB_TOKEN" not in env


# ---------------------------------------------------------------------------
# LocalProcessOrchestrator: in_process, subprocess, cancel, reconcile
# ---------------------------------------------------------------------------


def test_local_process_orchestrator_in_process_lifecycle(tmp_path: Path) -> None:
    """LocalProcessOrchestrator tracks in_process submit, stream_events, wait, fail, cancel and redacts secrets."""

    async def _scenario() -> None:
        store = SqliteExecutionStore(tmp_path / "executions.db")
        sm = LocalEnvSecretsManager(environ={"MODEL_TOKEN": "secret-tok-xyz"})
        orch = LocalProcessOrchestrator(store, work_dir=tmp_path / "work", secrets_manager=sm)
        settings = RunSettings(org="acme", domain="demo", env="dev", actor="tester@local")

        # Unsupported topology rejected.
        with pytest.raises(RunSettingError, match="supports 'in_process' and 'subprocess'"):
            await orch.submit(
                ExecutionPlan(
                    kind="single_run",
                    run_settings=settings,
                    runtime_config=RuntimeConfig(topology="single_container"),
                )
            )

        # Missing callable_fn rejected.
        with pytest.raises(RunSettingError, match="requires callable_fn"):
            await orch.submit(
                ExecutionPlan(
                    kind="single_run",
                    run_settings=settings,
                    runtime_config=RuntimeConfig(topology="in_process"),
                )
            )

        # Happy path with credential_refs + stream_events.
        plan = ExecutionPlan(
            kind="single_run",
            run_settings=settings,
            nodes=(DagNodePlan(node_id="single", setup_name="a", question_id="single"),),
            runtime_config=RuntimeConfig(topology="in_process", credential_refs=("env:MODEL_TOKEN",)),
        )

        async def _ok_task() -> SimpleNamespace:
            await asyncio.sleep(0.02)
            return SimpleNamespace(run_id="run-ok-1")

        handle = await orch.submit(plan, callable_fn=_ok_task)
        events: list[dict[str, object]] = []
        async for ev in orch.stream_events(handle):
            events.append(ev)
        outcome = await orch.wait(handle)
        assert outcome.handle.status == "completed"
        assert outcome.handle.run_ids == ("run-ok-1",)
        assert "secret-tok-xyz" not in json.dumps(outcome.handle.to_dict())
        assert outcome.handle.metadata["leases"][0]["env_keys"] == ["MODEL_TOKEN"]
        assert [e["type"] for e in events] == ["execution_started", "execution_completed"]

        # Terminal cancel is idempotent.
        assert (await orch.cancel(handle)).status == "completed"

        # Unknown status/cancel raises ProvrunError.
        with pytest.raises(ProvrunError, match="not found"):
            await orch.status("exec-does-not-exist")
        with pytest.raises(ProvrunError, match="not found"):
            await orch.cancel("exec-does-not-exist")

        # Failing task records failed status and error.
        fail_plan = ExecutionPlan(kind="single_run", run_settings=settings)

        async def _fail_task() -> None:
            raise RuntimeError("boom in task")

        fh = await orch.submit(fail_plan, callable_fn=_fail_task)
        fo = await orch.wait(fh)
        assert fo.handle.status == "failed"
        assert "boom in task" in (fo.error or "")

        # Cancelling live in-process task marks cancelled.
        cancel_plan = ExecutionPlan(kind="single_run", run_settings=settings)
        started = asyncio.Event()

        async def _slow_task() -> None:
            started.set()
            await asyncio.sleep(10)

        ch = await orch.submit(cancel_plan, callable_fn=_slow_task)
        await started.wait()
        cancelled = await orch.cancel(ch)
        assert cancelled.status == "cancelled"
        assert (await orch.wait(ch)).handle.status == "cancelled"

        listed = await orch.list_executions()
        assert len(listed) >= 3

    asyncio.run(_scenario())


def test_local_process_orchestrator_subprocess_isolation_cancel_and_reconcile(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Isolated subprocess executes single_run & dag_sweep without ambient secrets, supports cancel and reconcile."""
    _, cfg_path = _make_catalog(tmp_path)
    ev_db = tmp_path / "evidence.db"
    runs_root = tmp_path / "runs"
    store = SqliteExecutionStore(tmp_path / "executions.db")

    # Put an ambient secret in os.environ and confirm the isolated subprocess does NOT receive it.
    monkeypatch.setenv("OPENAI_API_KEY", "sk-ambient-secret-do-not-leak")
    monkeypatch.setenv("ALLOWLIST_MARKER", "allowed-value-42")

    async def _scenario() -> None:
        orch = LocalProcessOrchestrator(store, work_dir=tmp_path / "work")
        settings = RunSettings(org="acme", domain="demo", env="dev", actor="tester@local")

        # Empty payload rejected.
        with pytest.raises(RunSettingError, match="non-empty plan.payload"):
            await orch.submit(
                ExecutionPlan(
                    kind="single_run",
                    run_settings=settings,
                    runtime_config=RuntimeConfig(topology="subprocess"),
                )
            )

        # 1. Isolated single_run subprocess
        run_payload = {
            "run_file": {
                "run": {
                    "org": "acme",
                    "domain": "demo",
                    "env": "dev",
                    "actor": "tester@local",
                    "store": f"sqlite:///{ev_db}",
                },
                "agent": {
                    "name": "iso-agent",
                    "backend": "litellm",
                    "model": "openai/gpt-4o-mini",
                    "prompt": "Hello isolated",
                    "instructions": "Be brief",
                    "settings": {"mock_response": "isolated-ok"},
                },
            },
            "catalog_config": str(cfg_path),
            "evidence_store": f"sqlite:///{ev_db}",
            "runs_root": str(runs_root),
        }
        plan_single = ExecutionPlan(
            kind="single_run",
            run_settings=settings,
            runtime_config=RuntimeConfig(topology="subprocess", env_allowlist=("ALLOWLIST_MARKER",)),
            payload=run_payload,
        )
        h_single = await orch.submit(plan_single)
        assert h_single.external_ref is not None and h_single.external_ref.startswith("pid:")
        out_single = await orch.wait(h_single)
        assert out_single.handle.status == "completed", out_single.error
        assert len(out_single.handle.run_ids) == 1
        assert isinstance(out_single.result, dict) and out_single.result["status"] == "completed"

        # 2. Isolated dag_sweep subprocess with max_parallel=2
        sweep_file = _write_sweep_file(tmp_path, store_path=ev_db)
        sweep_doc = yaml.safe_load(sweep_file.read_text(encoding="utf-8"))
        plan_sweep = ExecutionPlan(
            kind="dag_sweep",
            run_settings=settings,
            runtime_config=RuntimeConfig(topology="subprocess"),
            max_parallel=2,
            payload={
                "sweep_doc": sweep_doc,
                "catalog_config": str(cfg_path),
                "evidence_store": f"sqlite:///{ev_db}",
                "runs_root": str(runs_root),
            },
        )
        h_sweep = await orch.submit(plan_sweep)
        out_sweep = await orch.wait(h_sweep)
        assert out_sweep.handle.status == "completed"
        assert len(out_sweep.handle.run_ids) >= 9  # 1 coordinator + 8 cells
        assert out_sweep.result["completed"] == 8

        # 3. Failing subprocess worker (unsupported kind)
        bad_payload_path = tmp_path / "bad.payload.json"
        bad_handle = ExecutionHandle(
            execution_id="exec-bad-kind",
            kind="judge_pass",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
            event_log_path=str(tmp_path / "work" / "exec-bad-kind.ndjson"),
        )
        store.upsert(bad_handle)
        bad_payload_path.write_text(
            json.dumps(
                {
                    "execution_id": "exec-bad-kind",
                    "kind": "judge_pass",
                    "executions_db": str(store.path),
                    "event_log_path": str(tmp_path / "work" / "exec-bad-kind.ndjson"),
                    "result_path": str(tmp_path / "work" / "exec-bad-kind.result.json"),
                    "payload": {"catalog_config": str(cfg_path)},
                }
            ),
            encoding="utf-8",
        )
        assert run_worker_payload(bad_payload_path) == 1
        assert store.get("exec-bad-kind").status == "failed"  # type: ignore[union-attr]

        # 4. Managed subprocess cancellation (live proc in orch._procs)
        sleeper = await asyncio.create_subprocess_exec(
            sys.executable,
            "-c",
            "import time; time.sleep(30)",
            start_new_session=True,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        managed_h = ExecutionHandle(
            execution_id="exec-managed-cancel",
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
            external_ref=f"pid:{sleeper.pid}",
            event_log_path=str(tmp_path / "work" / "exec-managed-cancel.ndjson"),
        )
        store.upsert(managed_h)
        orch._procs["exec-managed-cancel"] = sleeper
        orch._proc_waiters["exec-managed-cancel"] = asyncio.create_task(
            orch._watch_subprocess("exec-managed-cancel", sleeper)
        )
        # Reconcile skips active managed subprocesses.
        assert all(h.execution_id != "exec-managed-cancel" for h in await orch.reconcile())
        cancelled_managed = await orch.cancel("exec-managed-cancel")
        assert cancelled_managed.status == "cancelled"
        assert sleeper.returncode is not None

        # 5. Subprocess finalization when process exits without updating DB itself
        quick_fail = await asyncio.create_subprocess_exec(
            sys.executable,
            "-c",
            "import sys; sys.stderr.write('raw worker crash'); sys.exit(2)",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        crash_h = ExecutionHandle(
            execution_id="exec-raw-crash",
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
            external_ref=f"pid:{quick_fail.pid}",
            event_log_path=str(tmp_path / "work" / "exec-raw-crash.ndjson"),
        )
        store.upsert(crash_h)
        orch._procs["exec-raw-crash"] = quick_fail
        orch._proc_waiters["exec-raw-crash"] = asyncio.create_task(orch._watch_subprocess("exec-raw-crash", quick_fail))
        reaped = (await orch.wait("exec-raw-crash")).handle
        assert reaped.status == "failed"
        assert "raw worker crash" in (reaped.error or "")

        # 6. Cross-process PID cancellation via external_ref (separate orchestrator instance)
        ext_proc = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
        try:
            ext_h = ExecutionHandle(
                execution_id="exec-ext-cancel",
                kind="single_run",
                orchestrator_name="local_process",
                topology="subprocess",
                status="running",
                external_ref=f"pid:{ext_proc.pid}",
                event_log_path=str(tmp_path / "work" / "exec-ext-cancel.ndjson"),
            )
            store.upsert(ext_h)
            orch2 = LocalProcessOrchestrator(store, work_dir=tmp_path / "work")
            ext_cancelled = await orch2.cancel("exec-ext-cancel")
            assert ext_cancelled.status == "cancelled"
            ext_proc.wait(timeout=5)
        finally:
            if ext_proc.poll() is None:
                ext_proc.kill()
                ext_proc.wait()

        # 7. reconcile(): transitions dead PID & missing PID, skips foreign orchestrator, active task & alive PID
        store.upsert(
            ExecutionHandle(
                execution_id="exec-dead-pid",
                kind="single_run",
                orchestrator_name="local_process",
                topology="subprocess",
                status="running",
                external_ref="pid:999999999",
                event_log_path=str(tmp_path / "work" / "exec-dead-pid.ndjson"),
            )
        )
        store.upsert(
            ExecutionHandle(
                execution_id="exec-no-pid",
                kind="single_run",
                orchestrator_name="local_process",
                topology="subprocess",
                status="queued",
                external_ref=None,
            )
        )
        store.upsert(
            ExecutionHandle(
                execution_id="exec-alive-pid",
                kind="single_run",
                orchestrator_name="local_process",
                topology="in_process",
                status="running",
                external_ref=f"pid:{os.getpid()}",
            )
        )
        store.upsert(
            ExecutionHandle(
                execution_id="exec-foreign",
                kind="single_run",
                orchestrator_name="remote_k8s",
                topology="remote",
                status="running",
                external_ref="pod:xyz",
            )
        )
        active_ev = asyncio.Event()
        active_task_handle = await orch.submit(
            ExecutionPlan(kind="single_run", run_settings=settings),
            callable_fn=lambda: active_ev.wait(),
        )
        try:
            reconciled = await orch.reconcile()
            reconciled_ids = {h.execution_id for h in reconciled}
            assert reconciled_ids == {"exec-dead-pid", "exec-no-pid"}
            assert store.get("exec-alive-pid").status == "running"  # type: ignore[union-attr]
            assert store.get("exec-foreign").status == "running"  # type: ignore[union-attr]
            assert store.get(active_task_handle.execution_id).status == "running"  # type: ignore[union-attr]
        finally:
            active_ev.set()
            await orch.wait(active_task_handle)

    asyncio.run(_scenario())


def test_subprocess_actually_strips_ambient_secret(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify the spawned subprocess worker truly cannot read ambient OPENAI_API_KEY."""
    monkeypatch.setenv("OPENAI_API_KEY", "sk-super-secret-ambient")
    rc = RuntimeConfig(topology="subprocess")
    clean_env = _build_worker_env(rc, [])
    proc = subprocess.run(
        [sys.executable, "-c", "import os; print(os.environ.get('OPENAI_API_KEY', 'ABSENT'))"],
        env=clean_env,
        capture_output=True,
        text=True,
        check=True,
    )
    assert proc.stdout.strip() == "ABSENT"


# ---------------------------------------------------------------------------
# Wavefront DAG, max_parallel, cross-setup depends_on & stage_all_outputs
# ---------------------------------------------------------------------------


def test_wavefront_questions_and_cross_setup_validation() -> None:
    """wavefront_questions groups diamond DAG layers and SweepSpec validates cross-setup depends_on."""
    qs = [
        SweepQuestion(id="q0", prompt="root"),
        SweepQuestion(id="q1a", prompt="a", depends_on=("q0",)),
        SweepQuestion(id="q1b", prompt="b", depends_on=("q0",)),
        SweepQuestion(id="q2", prompt="join", depends_on=("setup_a:q1a", "q1b")),
    ]
    waves = wavefront_questions(qs)
    assert [[q.id for q in w] for w in waves] == [["q0"], ["q1a", "q1b"], ["q2"]]

    spec = SweepSpec.from_dict(
        {
            "run": {"org": "acme", "domain": "demo", "env": "dev", "actor": "t@local"},
            "setups": [
                {"name": "setup_a", "backend": "litellm", "model": "mock/a"},
                {"name": "setup_b", "backend": "litellm", "model": "mock/b"},
            ],
            "questions": [
                {"id": "q0", "prompt": "root"},
                {"id": "q1", "prompt": "child", "depends_on": ["setup_a:q0"]},
            ],
        }
    )
    dag = build_sweep_dag(spec)
    assert dag["edges"] == [{"from": "q0", "to": "q1", "from_setup": "setup_a"}]

    with pytest.raises(RunFileError, match="depends_on unknown setup 'ghost'"):
        SweepSpec.from_dict(
            {
                "run": {"org": "acme", "domain": "demo", "env": "dev", "actor": "t@local"},
                "setups": [{"name": "setup_a", "backend": "litellm", "model": "mock/a"}],
                "questions": [
                    {"id": "q0", "prompt": "root"},
                    {"id": "q1", "prompt": "child", "depends_on": ["ghost:q0"]},
                ],
            }
        )


def test_dag_executor_max_parallel_cross_setup_and_stage_all_outputs(tmp_path: Path) -> None:
    """DagRunExecutor runs wavefronts concurrently, supports cross-setup depends_on and stages extra /output/ files."""
    cat, _ = _make_catalog(tmp_path, with_runs_bundle=True)
    ev_db = tmp_path / "evidence.db"
    ev_store = open_store(f"sqlite:///{ev_db}")
    runs_root = tmp_path / "runs"

    # Invalid max_parallel raises RunSettingError.
    spec_bad = SweepSpec.from_dict(
        {
            "run": {"org": "acme", "domain": "demo", "env": "dev", "actor": "t@local"},
            "setups": [{"name": "s1", "backend": "litellm", "model": "mock/a"}],
            "questions": [{"id": "q0", "prompt": "p"}],
        }
    )
    with pytest.raises(RunSettingError, match="max_parallel"):
        DagRunExecutor(spec_bad, catalog=cat, max_parallel=0)

    # Custom backend that writes an extra nested file in output/ and records staged input names + concurrency.
    active_count = 0
    peak_concurrency = 0
    staged_by_prompt: dict[str, list[str]] = {}

    class MultiOutputBackend(InProcessBackend):
        """Test backend that sleeps briefly to test wavefront concurrency and writes extra /output/ files."""

        name = "multi-test"

        async def execute(self, ctx, agent, run: RunSpec) -> RunResult:  # type: ignore[override]
            """Simulate concurrent work and emit an extra nested CSV output file."""
            nonlocal active_count, peak_concurrency
            active_count += 1
            peak_concurrency = max(peak_concurrency, active_count)
            try:
                await asyncio.sleep(0.04)
                staged_by_prompt[f"{agent.name}:{agent.prompt}"] = sorted(s.name for s in run.inputs)
                resp_text = f"resp:{agent.name}:{agent.prompt}"
                (run.output_dir / "response.txt").write_text(resp_text, encoding="utf-8")
                extra_dir = run.output_dir / "tables"
                extra_dir.mkdir(parents=True, exist_ok=True)
                (extra_dir / "metrics.csv").write_text(f"setup,{agent.name}\n", encoding="utf-8")
                return RunResult(output=resp_text, duration=0.04)
            finally:
                active_count -= 1

    from provrun import runner as runner_mod

    orig_load = runner_mod.load_backend

    def _fake_load(name: str) -> InProcessBackend:
        """Return MultiOutputBackend for our test sweep."""
        if name == "multi-test":
            return MultiOutputBackend()
        return orig_load(name)

    monkeypatch = pytest.MonkeyPatch()
    monkeypatch.setattr(runner_mod, "load_backend", _fake_load)
    try:
        # Case 1: dev mode with file:// staging + cross-setup depends_on + max_parallel=4 + stage_all_outputs=True
        spec_dev = SweepSpec.from_dict(
            {
                "run": {"org": "acme", "domain": "demo", "env": "dev", "actor": "t@local"},
                "setups": [
                    {"name": "setup_a", "backend": "multi-test", "model": "mock/a"},
                    {"name": "setup_b", "backend": "multi-test", "model": "mock/b"},
                ],
                "questions": [
                    {"id": "q0", "prompt": "p0"},
                    {"id": "q1a", "prompt": "p1a", "depends_on": ["q0"]},
                    {"id": "q1b", "prompt": "p1b", "depends_on": ["q0"]},
                    {"id": "q2", "prompt": "p2", "depends_on": ["setup_a:q1a", "q1b"]},
                ],
            }
        )
        res_dev = asyncio.run(
            run_sweep(
                spec_dev,
                catalog=cat,
                runs_root=runs_root,
                store=ev_store,
                max_parallel=4,
                stage_all_outputs=True,
            )
        )
        assert res_dev.completed == 8
        assert res_dev.failed == 0
        assert peak_concurrency >= 2
        # setup_b:p2 depends on setup_a:q1a and own q1b, and receives both response.txt AND tables/metrics.csv!
        b_p2_inputs = staged_by_prompt["setup_b:p2"]
        assert "setup_a_q1a_response.txt" in b_p2_inputs
        assert "setup_a_q1a__tables__metrics.csv" in b_p2_inputs
        assert "q1b_response.txt" in b_p2_inputs
        assert "q1b__tables__metrics.csv" in b_p2_inputs

        # Case 2: pinned bundle_scheme="run" (versioned S3 via moto) with stage_all_outputs=True
        import boto3
        from moto import mock_aws

        monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
        monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
        monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
        staged_by_prompt.clear()
        with mock_aws():
            s3 = boto3.client("s3", region_name="us-east-1")
            s3.create_bucket(Bucket="runs-bucket")
            s3.put_bucket_versioning(Bucket="runs-bucket", VersioningConfiguration={"Status": "Enabled"})
            s3_cfg_path = tmp_path / "s3_catalog.yaml"
            s3_cfg_path.write_text(
                yaml.safe_dump(
                    {
                        "stores": {"s3runs": {"driver": "s3", "region": "us-east-1"}},
                        "schemes": {
                            "run": {
                                "parts": ["org", "domain", "env"],
                                "rest": "path",
                                "target": "s3runs://runs-bucket/{ref}/{org}/{domain}/{env}/{path}",
                                "ref": "main",
                                "tenant": "org",
                            }
                        },
                    }
                ),
                encoding="utf-8",
            )
            s3_cat = Catalog.open(YamlConfig(s3_cfg_path))
            spec_pinned = SweepSpec.from_dict(
                {
                    "run": {
                        "org": "acme",
                        "domain": "demo",
                        "env": "staging",
                        "actor": "t@local",
                        "bundle_scheme": "run",
                    },
                    "setups": [{"name": "s1", "backend": "multi-test", "model": "mock/a"}],
                    "questions": [
                        {"id": "q0", "prompt": "p0"},
                        {"id": "q1", "prompt": "p1", "depends_on": ["q0"]},
                    ],
                }
            )
            res_pinned = asyncio.run(
                run_sweep(
                    spec_pinned,
                    catalog=s3_cat,
                    runs_root=runs_root,
                    store=ev_store,
                    mode="lenient",
                    max_parallel=2,
                    stage_all_outputs=True,
                )
            )
            assert res_pinned.completed == 2
            assert "q0_response.txt" in staged_by_prompt["s1:p1"]
            assert "q0__tables__metrics.csv" in staged_by_prompt["s1:p1"]
    finally:
        monkeypatch.undo()


# ---------------------------------------------------------------------------
# CLI wiring: provr run/sweep/judge + provr executions list|show|cancel|reconcile
# ---------------------------------------------------------------------------


def test_cli_orchestrator_wiring_and_executions_commands(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """provr run, sweep, judge record handles in executions.db and provr executions manages them."""
    _, cfg_path = _make_catalog(tmp_path)
    ev_db = tmp_path / "evidence.db"
    exec_db = tmp_path / "executions.db"
    runs_root = tmp_path / "runs"

    # Cover _open_cli_orchestrator branches
    assert _open_cli_orchestrator(str(exec_db), None, None).store.path == exec_db.resolve()
    assert _open_cli_orchestrator(None, f"sqlite:///{ev_db}", None).store.path == exec_db.resolve()
    assert _open_cli_orchestrator(None, None, str(runs_root)).store.path == (runs_root / "executions.db").resolve()
    fallback_db = tmp_path / "fallback" / "executions.db"
    monkeypatch.setenv("PROVEVI_EXECUTIONS_DB", str(fallback_db))
    assert _open_cli_orchestrator(None, None, None).store.path == fallback_db.resolve()
    monkeypatch.delenv("PROVEVI_EXECUTIONS_DB", raising=False)

    run_file = _write_run_file(tmp_path, store_path=ev_db)
    sweep_file = _write_sweep_file(tmp_path, store_path=ev_db)

    # 1. provr run (in-process)
    rc = cli_main(
        [
            "run",
            str(run_file),
            "--config",
            str(cfg_path),
            "--runs",
            str(runs_root),
            "--executions-db",
            str(exec_db),
        ]
    )
    assert rc == 0
    out_run = json.loads(capsys.readouterr().out)
    assert out_run["status"] == "completed"

    # 2. provr run --isolated (subprocess)
    rc = cli_main(
        [
            "run",
            str(run_file),
            "--config",
            str(cfg_path),
            "--runs",
            str(runs_root),
            "--executions-db",
            str(exec_db),
            "--isolated",
        ]
    )
    assert rc == 0
    out_iso = json.loads(capsys.readouterr().out)
    assert out_iso["status"] == "completed"

    # 3. provr sweep --max-parallel 2 (in-process)
    rc = cli_main(
        [
            "sweep",
            str(sweep_file),
            "--config",
            str(cfg_path),
            "--runs",
            str(runs_root),
            "--executions-db",
            str(exec_db),
            "--max-parallel",
            "2",
        ]
    )
    assert rc == 0
    out_sw = json.loads(capsys.readouterr().out)
    assert out_sw["completed"] == 8

    # 4. provr sweep --isolated --max-parallel 2 --no-skip-existing (subprocess)
    rc = cli_main(
        [
            "sweep",
            str(sweep_file),
            "--config",
            str(cfg_path),
            "--runs",
            str(runs_root),
            "--executions-db",
            str(exec_db),
            "--max-parallel",
            "2",
            "--no-skip-existing",
            "--isolated",
        ]
    )
    assert rc == 0
    out_sw_iso = json.loads(capsys.readouterr().out)
    assert out_sw_iso["completed"] == 8

    # 5. provr judge --kind code --contains hello (records judge_pass handle)
    rc = cli_main(
        [
            "judge",
            out_run["run_id"],
            "--store",
            f"sqlite:///{ev_db}",
            "--runs",
            str(runs_root),
            "--executions-db",
            str(exec_db),
            "--metric",
            "greeting",
            "--kind",
            "code",
            "--contains",
            "hello",
        ]
    )
    assert rc == 0
    out_judge = json.loads(capsys.readouterr().out)
    assert out_judge["count"] == 1

    # 6. provr executions list (JSON & text)
    rc = cli_main(["executions", "list", "--executions-db", str(exec_db), "--json"])
    assert rc == 0
    listed = json.loads(capsys.readouterr().out)
    assert len(listed) == 5
    kinds = {row["kind"] for row in listed}
    assert kinds == {"single_run", "dag_sweep", "judge_pass"}
    topologies = {row["topology"] for row in listed}
    assert topologies == {"in_process", "subprocess"}

    rc = cli_main(["executions", "list", "--executions-db", str(exec_db)])
    assert rc == 0
    assert listed[0]["execution_id"] in capsys.readouterr().out

    # 7. provr executions show (JSON & text)
    first_id = listed[0]["execution_id"]
    rc = cli_main(["executions", "show", first_id, "--executions-db", str(exec_db), "--json"])
    assert rc == 0
    assert json.loads(capsys.readouterr().out)["execution_id"] == first_id

    rc = cli_main(["executions", "show", first_id, "--executions-db", str(exec_db)])
    assert rc == 0
    assert first_id in capsys.readouterr().out

    # 8. provr executions cancel & reconcile (JSON & text)
    store = SqliteExecutionStore(exec_db)
    store.upsert(
        ExecutionHandle(
            execution_id="exec-cli-cancel",
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
            external_ref="pid:999999999",
        )
    )
    rc = cli_main(["executions", "cancel", "exec-cli-cancel", "--executions-db", str(exec_db), "--json"])
    assert rc == 0
    assert json.loads(capsys.readouterr().out)["status"] == "cancelled"

    rc = cli_main(["executions", "cancel", "exec-cli-cancel", "--executions-db", str(exec_db)])
    assert rc == 0
    assert "cancelled" in capsys.readouterr().out

    store.upsert(
        ExecutionHandle(
            execution_id="exec-cli-orphan",
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
            external_ref="pid:999999999",
        )
    )
    rc = cli_main(["executions", "reconcile", "--executions-db", str(exec_db), "--json"])
    assert rc == 0
    rec_json = json.loads(capsys.readouterr().out)
    assert [r["execution_id"] for r in rec_json] == ["exec-cli-orphan"]

    rc = cli_main(["executions", "reconcile", "--executions-db", str(exec_db)])
    assert rc == 0
    assert "reconciled 0 execution(s)" in capsys.readouterr().out


def test_orchestrator_worker_direct_in_process_coverage(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Call run_worker_payload directly for single_run, dag_sweep and default catalog discovery."""
    _, cfg_path = _make_catalog(tmp_path)
    ev_db = tmp_path / "evidence.db"
    exec_db = tmp_path / "executions.db"
    runs_root = tmp_path / "runs"
    store = SqliteExecutionStore(exec_db)

    monkeypatch.setenv("PROVCAT_CONFIG", str(cfg_path))
    p_single = tmp_path / "worker_single.json"
    store.upsert(
        ExecutionHandle(
            execution_id="exec-direct-single",
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
            event_log_path=str(tmp_path / "direct_single.ndjson"),
        )
    )
    p_single.write_text(
        json.dumps(
            {
                "execution_id": "exec-direct-single",
                "kind": "single_run",
                "executions_db": str(exec_db),
                "event_log_path": str(tmp_path / "direct_single.ndjson"),
                "result_path": str(tmp_path / "direct_single.result.json"),
                "payload": {
                    "run_file": {
                        "run": {
                            "org": "acme",
                            "domain": "demo",
                            "env": "dev",
                            "actor": "t@local",
                            "store": f"sqlite:///{ev_db}",
                        },
                        "agent": {
                            "name": "direct-agent",
                            "backend": "litellm",
                            "model": "openai/gpt-4o-mini",
                            "prompt": "Hi",
                            "instructions": "Be brief",
                            "settings": {"mock_response": "direct-ok"},
                        },
                    },
                    "evidence_store": f"sqlite:///{ev_db}",
                    "runs_root": str(runs_root),
                    "mode": "lenient",
                },
            }
        ),
        encoding="utf-8",
    )
    assert run_worker_payload(p_single) == 0
    assert store.get("exec-direct-single").status == "completed"  # type: ignore[union-attr]

    sweep_file = _write_sweep_file(tmp_path, store_path=ev_db)
    sweep_doc = yaml.safe_load(sweep_file.read_text(encoding="utf-8"))
    p_sweep = tmp_path / "worker_sweep.json"
    store.upsert(
        ExecutionHandle(
            execution_id="exec-direct-sweep",
            kind="dag_sweep",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
            event_log_path=str(tmp_path / "direct_sweep.ndjson"),
        )
    )
    p_sweep.write_text(
        json.dumps(
            {
                "execution_id": "exec-direct-sweep",
                "kind": "dag_sweep",
                "executions_db": str(exec_db),
                "event_log_path": str(tmp_path / "direct_sweep.ndjson"),
                "result_path": str(tmp_path / "direct_sweep.result.json"),
                "max_parallel": 2,
                "payload": {
                    "sweep_doc": sweep_doc,
                    "catalog_config": str(cfg_path),
                    "evidence_store": f"sqlite:///{ev_db}",
                    "runs_root": str(runs_root),
                    "mode": "lenient",
                },
            }
        ),
        encoding="utf-8",
    )
    assert run_worker_payload(p_sweep) == 0
    assert store.get("exec-direct-sweep").status == "completed"  # type: ignore[union-attr]

    # Exercise _run_file_to_payload_dict with all optional fields populated
    from provrun.cli import _run_file_to_payload_dict
    from provrun.spec import RunFile

    full_rf = RunFile.from_dict(
        {
            "run": {
                "org": "acme",
                "domain": "demo",
                "env": "dev",
                "actor": "t@local",
                "allow": ["data://acme/demo/dev/a.txt"],
                "bundle_scheme": "run",
                "store": f"sqlite:///{ev_db}",
                "profile_pin": "profile://acme/demo/dev/base?at=commit:abc1234",
            },
            "agent": {
                "name": "full",
                "backend": "litellm",
                "model": "openai/gpt-4o-mini",
                "prompt": "hi",
                "output_schema": {"type": "object"},
            },
            "telemetry": {"live": None},
            "experiment": "experiment://acme/demo/dev/p/e",
            "app": "app://acme/demo/dev/p/a",
            "project": "project://acme/demo/dev/p",
        }
    )
    ser = _run_file_to_payload_dict(full_rf)
    assert ser["telemetry"] == {"live": None}
    assert ser["experiment"] == "experiment://acme/demo/dev/p/e"
    assert ser["app"] == "app://acme/demo/dev/p/a"
    assert ser["project"] == "project://acme/demo/dev/p"
    assert ser["agent"]["output_schema"] == {"type": "object"}


def test_phase0a_adversarial_r1_regressions(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Regression suite covering all 12 MUST-FIX findings from Phase 0A adversarial review."""
    from provevi import EvidenceError
    from provrun.orchestrator import _is_handle_pid_alive, _pid_start_ticks, _utc_now

    # 1. default_executions_db strips sqlite:/// and ignores 'file' / 'file:' / non-sqlite URIs
    ev_db = tmp_path / "evdir" / "evidence.db"
    assert default_executions_db(f"sqlite:///{ev_db}", environ={}) == (tmp_path / "evdir" / "executions.db").resolve()
    assert default_executions_db("file", environ={}).name == "executions.db"
    assert default_executions_db("file:///tmp/x", environ={}).name == "executions.db"
    assert default_executions_db("postgresql://host/db", environ={}).name == "executions.db"
    assert default_executions_db("sqlite:///", environ={}).name == "executions.db"

    # 2. _open_cli_orchestrator honors PROVEVI_EXECUTIONS_DB even when runs_root is passed,
    # and create=False never creates missing directories or DB files on read-only list/show.
    missing_db = tmp_path / "no_such_dir" / "executions.db"
    monkeypatch.setenv("PROVEVI_EXECUTIONS_DB", str(missing_db))
    ro_orch = _open_cli_orchestrator(None, None, tmp_path / "runs", create=False)
    assert ro_orch.store.path == missing_db.resolve()
    assert ro_orch.store.list() == []
    assert ro_orch.store.get("exec-none") is None
    assert not missing_db.parent.exists()
    assert cli_main(["executions", "list", "--json"]) == 0
    assert json.loads(capsys.readouterr().out) == []
    monkeypatch.delenv("PROVEVI_EXECUTIONS_DB", raising=False)

    # 3. Atomic update_status refuses to clobber terminal rows unless allow_from_terminal=True
    store = SqliteExecutionStore(tmp_path / "executions.db")
    store.upsert(
        ExecutionHandle(
            execution_id="exec-term",
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="completed",
            run_ids=("r1",),
        )
    )
    still_done = store.update_status("exec-term", "running", external_ref="pid:12345")
    assert still_done is not None and still_done.status == "completed" and still_done.run_ids == ("r1",)
    forced = store.update_status("exec-term", "cancelled", allow_from_terminal=True)
    assert forced is not None and forced.status == "cancelled"

    # 4. PID reuse detection via pid_start_ticks
    cur_ticks = _pid_start_ticks(os.getpid())
    assert cur_ticks is not None
    stale_ticks_handle = ExecutionHandle(
        execution_id="exec-reused",
        kind="single_run",
        orchestrator_name="local_process",
        topology="subprocess",
        status="running",
        external_ref=f"pid:{os.getpid()}",
        metadata={"pid_start_ticks": cur_ticks + 999_999},
    )
    assert _is_handle_pid_alive(stale_ticks_handle) is False
    assert _pid_start_ticks(999_999_999) is None

    # 5. LocalProcessOrchestrator refuses auth-file: leases, refuses cross-process in_process cancel,
    # handles BaseException (KeyboardInterrupt) & spawn failure without leaking leases,
    # handles >128KiB subprocess output without pipe deadlock, supports concurrent & cross-process wait(),
    # skips recently queued handles during reconcile(), and preserves NDJSON line offsets with blank lines.
    auth_dir = tmp_path / "auth"
    auth_dir.mkdir()
    auth_file = auth_dir / "cred.json"
    auth_file.write_text("{}", encoding="utf-8")

    # 5b. BaseException (SystemExit) inside in_process task seals cancelled & revokes lease
    sm_se = LocalEnvSecretsManager(environ={"T": "val"}, allowed_auth_roots=[auth_dir])
    orch_se = LocalProcessOrchestrator(store, work_dir=tmp_path / "work", secrets_manager=sm_se)
    se_plan = ExecutionPlan(
        kind="single_run",
        run_settings=RunSettings(org="acme", domain="demo", env="dev", actor="t@local"),
        runtime_config=RuntimeConfig(topology="in_process", credential_refs=("env:T",)),
    )

    async def _run_se() -> None:
        async def _raise_se() -> None:
            raise SystemExit(1)

        h = await orch_se.submit(se_plan, callable_fn=_raise_se)
        await orch_se._tasks[h.execution_id]

    with pytest.raises(SystemExit):
        asyncio.run(_run_se())
    assert store.get(se_plan.execution_id).status == "cancelled"  # type: ignore[union-attr]
    assert se_plan.execution_id not in orch_se._leases

    async def _orch_checks() -> None:
        sm = LocalEnvSecretsManager(environ={"T": "val"}, allowed_auth_roots=[auth_dir])
        orch = LocalProcessOrchestrator(store, work_dir=tmp_path / "work", secrets_manager=sm)
        settings = RunSettings(org="acme", domain="demo", env="dev", actor="t@local")

        # 5a. auth-file: lease rejected by LocalProcessOrchestrator
        with pytest.raises(RunSettingError, match="cannot mount auth-file"):
            await orch.submit(
                ExecutionPlan(
                    kind="single_run",
                    run_settings=settings,
                    runtime_config=RuntimeConfig(topology="in_process", credential_refs=(f"auth-file:{auth_file}",)),
                ),
                callable_fn=lambda: asyncio.sleep(0),
            )

        # 5c. Cleanup exception during cancel() does not crash cancel()
        started = asyncio.Event()

        async def _cleanup_boom() -> None:
            started.set()
            try:
                await asyncio.sleep(10)
            except asyncio.CancelledError:
                raise RuntimeError("cleanup boom")

        cb_h = await orch.submit(ExecutionPlan(kind="single_run", run_settings=settings), callable_fn=_cleanup_boom)
        await started.wait()
        cb_res = await orch.cancel(cb_h)
        assert cb_res.status == "failed"

        # 5d. Cross-process cancel on in_process handle raises ProvrunError instead of killing host PID
        orch2 = LocalProcessOrchestrator(store, work_dir=tmp_path / "work")
        store.upsert(
            ExecutionHandle(
                execution_id="exec-inproc-foreign",
                kind="single_run",
                orchestrator_name="local_process",
                topology="in_process",
                status="running",
                external_ref=f"pid:{os.getpid()}",
            )
        )
        with pytest.raises(ProvrunError, match="cannot cancel in_process"):
            await orch2.cancel("exec-inproc-foreign")

        # 5e. Spawn failure in submit() marks handle failed & revokes leases
        bad_payload = ExecutionPlan(
            kind="single_run",
            run_settings=settings,
            runtime_config=RuntimeConfig(topology="subprocess", credential_refs=("env:T",)),
            payload={"unserializable": object()},
        )
        with pytest.raises(TypeError):
            await orch.submit(bad_payload)
        assert (await orch.status(bad_payload.execution_id)).status == "failed"
        assert bad_payload.execution_id not in orch._leases

        # 5f. Large stdout/stderr (>128 KiB) subprocess drains without pipe deadlock + concurrent wait()
        big_proc = await asyncio.create_subprocess_exec(
            sys.executable,
            "-c",
            "import sys; sys.stdout.write('A' * 150000); sys.stderr.write('B' * 150000); sys.stdout.flush()",
            start_new_session=True,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        store.upsert(
            ExecutionHandle(
                execution_id="exec-big-pipe",
                kind="single_run",
                orchestrator_name="local_process",
                topology="subprocess",
                status="running",
                external_ref=f"pid:{big_proc.pid}",
                event_log_path=str(tmp_path / "work" / "exec-big-pipe.ndjson"),
            )
        )
        orch._procs["exec-big-pipe"] = big_proc
        orch._proc_waiters["exec-big-pipe"] = asyncio.create_task(orch._watch_subprocess("exec-big-pipe", big_proc))
        o1, o2 = await asyncio.gather(orch.wait("exec-big-pipe"), orch.wait("exec-big-pipe"))
        assert o1.handle.status == "completed" and o2.handle.status == "completed"

        # 5g. Cross-process wait() waits until remote process exits & reads result.json if present
        short_proc = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(0.15)"])
        (tmp_path / "work" / "exec-xproc-wait.result.json").write_text('{"status": "ok"}', encoding="utf-8")
        store.upsert(
            ExecutionHandle(
                execution_id="exec-xproc-wait",
                kind="single_run",
                orchestrator_name="local_process",
                topology="subprocess",
                status="running",
                external_ref=f"pid:{short_proc.pid}",
                event_log_path=str(tmp_path / "work" / "exec-xproc-wait.ndjson"),
            )
        )
        x_out = await orch2.wait("exec-xproc-wait")
        short_proc.wait()
        assert x_out.handle.status == "failed"
        assert x_out.result == {"status": "ok"}

        # 5h. reconcile() skips recently queued handle and handles managed proc
        store.upsert(
            ExecutionHandle(
                execution_id="exec-fresh-queued",
                kind="single_run",
                orchestrator_name="local_process",
                topology="subprocess",
                status="queued",
                started_at=_utc_now(),
            )
        )
        rec = await orch.reconcile()
        assert all(h.execution_id != "exec-fresh-queued" for h in rec)

        # 5i. stream_events does not duplicate on blank lines
        blank_log = tmp_path / "work" / "exec-blanks.ndjson"
        blank_log.parent.mkdir(parents=True, exist_ok=True)
        blank_log.write_text('{"type":"a"}\n\n{"type":"b"}\n', encoding="utf-8")
        store.upsert(
            ExecutionHandle(
                execution_id="exec-blanks",
                kind="single_run",
                orchestrator_name="local_process",
                topology="in_process",
                status="completed",
                event_log_path=str(blank_log),
            )
        )
        seen = [ev["type"] async for ev in orch.stream_events("exec-blanks")]
        assert seen == ["a", "b"]

    asyncio.run(_orch_checks())

    # 6. CLI --isolated: preserves InputSpec.mode (rejecting pinned_read), preserves RunFile app/project,
    # prints error to stderr with empty stdout, and exits 2 on EvidenceError!
    _, cfg_path = _make_catalog(tmp_path)
    ev_db_iso = tmp_path / "iso_ev.db"
    exec_db_iso = tmp_path / "iso_exec.db"
    runs_iso = tmp_path / "iso_runs"

    bad_mode_rf = tmp_path / "bad_mode.run.yaml"
    bad_mode_rf.write_text(
        yaml.safe_dump(
            {
                "run": {"org": "acme", "domain": "demo", "env": "dev", "actor": "t@local"},
                "agent": {
                    "name": "bad-mode",
                    "backend": "litellm",
                    "model": "openai/gpt-4o-mini",
                    "prompt": "hi",
                    "inputs": [{"uri": f"file://{auth_file}", "mode": "pinned_read"}],
                    "settings": {"mock_response": "ok"},
                },
            }
        ),
        encoding="utf-8",
    )
    rc_bad = cli_main(
        [
            "run",
            str(bad_mode_rf),
            "--config",
            str(cfg_path),
            "--runs",
            str(runs_iso),
            "--executions-db",
            str(exec_db_iso),
            "--isolated",
        ]
    )
    cap = capsys.readouterr()
    assert rc_bad == 1
    assert cap.out == ""
    assert "provr:" in cap.err

    # Worker exit code 2 on EvidenceError
    ev_err_payload = tmp_path / "ev_err.payload.json"
    store_iso = SqliteExecutionStore(exec_db_iso)
    store_iso.upsert(
        ExecutionHandle(
            execution_id="exec-ev-err",
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
            event_log_path=str(tmp_path / "ev_err.ndjson"),
        )
    )
    ev_err_payload.write_text(
        json.dumps(
            {
                "execution_id": "exec-ev-err",
                "kind": "single_run",
                "executions_db": str(exec_db_iso),
                "event_log_path": str(tmp_path / "ev_err.ndjson"),
                "result_path": str(tmp_path / "ev_err.result.json"),
                "payload": {
                    "catalog_config": str(cfg_path),
                    "run_file": {
                        "run": {"org": "acme", "domain": "demo", "env": "dev", "actor": "t@local"},
                        "agent": {
                            "name": "a",
                            "backend": "litellm",
                            "model": "openai/gpt-4o-mini",
                            "prompt": "hi",
                        },
                    },
                },
            }
        ),
        encoding="utf-8",
    )
    from provrun import orchestrator_worker as worker_mod

    def _boom_exec(self):
        raise EvidenceError("seal failed")

    monkeypatch.setattr(worker_mod.SingleRunExecutor, "execute_sync", _boom_exec)
    assert run_worker_payload(ev_err_payload) == 2
    assert store_iso.get("exec-ev-err").metadata["exit_code"] == 2  # type: ignore[union-attr]
    monkeypatch.undo()

    # 7. DagRunExecutor: collision-free stage_all_outputs (a/b.txt + a__b.txt + space filename)
    # and cancelling sibling tasks when a parallel wave cell raises an exception!
    cat_dag, _ = _make_catalog(tmp_path / "dag_cat")
    ev_store_dag = open_store(f"sqlite:///{ev_db_iso}")
    cancelled_siblings: list[str] = []
    staged_names_coll: list[str] = []
    slow_entered: asyncio.Event | None = None

    class CollisionAndCancelBackend(InProcessBackend):
        """Test backend emitting colliding output names and exercising parallel wave cancellation."""

        name = "coll-test"

        async def execute(self, ctx, agent, run: RunSpec) -> RunResult:  # type: ignore[override]
            """Write colliding files on q0 or sleep on cancel test."""
            if agent.prompt == "SLOW":
                if slow_entered is not None:
                    slow_entered.set()
                try:
                    await asyncio.sleep(10)
                except asyncio.CancelledError:
                    cancelled_siblings.append(agent.name)
                    raise
            staged_names_coll.extend(sorted(s.name for s in run.inputs))
            (run.output_dir / "response.txt").write_text("ok", encoding="utf-8")
            (run.output_dir / "a").mkdir(exist_ok=True)
            (run.output_dir / "a" / "b.txt").write_text("nested", encoding="utf-8")
            (run.output_dir / "a__b.txt").write_text("flat", encoding="utf-8")
            (run.output_dir / "my report #1.txt").write_text("spaced", encoding="utf-8")
            return RunResult(output="ok", duration=0.01)

    from provrun import runner as runner_mod

    orig_load = runner_mod.load_backend
    monkeypatch.setattr(
        runner_mod,
        "load_backend",
        lambda n: CollisionAndCancelBackend() if n == "coll-test" else orig_load(n),
    )

    spec_coll = SweepSpec.from_dict(
        {
            "run": {"org": "acme", "domain": "demo", "env": "dev", "actor": "t@local"},
            "setups": [{"name": "s1", "backend": "coll-test", "model": "mock/a"}],
            "questions": [
                {"id": "q0", "prompt": "p0"},
                {"id": "q1", "prompt": "p1", "depends_on": ["q0"]},
            ],
        }
    )
    res_coll = asyncio.run(
        run_sweep(
            spec_coll,
            catalog=cat_dag,
            runs_root=runs_iso,
            store=ev_store_dag,
            stage_all_outputs=True,
        )
    )
    assert res_coll.completed == 2
    assert len(staged_names_coll) == 4  # response.txt + a/b.txt + a__b.txt (disambiguated!) + my report #1.txt

    # Force an uncaught exception in one parallel wave task via monkeypatched SingleRunExecutor.execute
    from provrun import executors as exec_mod

    orig_single_exec = exec_mod.SingleRunExecutor.execute

    async def _fail_one(self):
        if getattr(self.target, "prompt", "") == "BOOM":
            assert slow_entered is not None
            await asyncio.wait_for(slow_entered.wait(), timeout=5.0)
            raise RuntimeError("uncaught wave error")
        return await orig_single_exec(self)

    monkeypatch.setattr(exec_mod.SingleRunExecutor, "execute", _fail_one)
    spec_cancel = SweepSpec.from_dict(
        {
            "run": {"org": "acme", "domain": "demo", "env": "dev", "actor": "t@local"},
            "setups": [{"name": "s1", "backend": "coll-test", "model": "mock/a"}],
            "questions": [
                {"id": "q_boom", "prompt": "BOOM"},
                {"id": "q_slow", "prompt": "SLOW"},
            ],
        }
    )

    async def _run_cancel_wave() -> None:
        nonlocal slow_entered
        slow_entered = asyncio.Event()
        await run_sweep(
            spec_cancel,
            catalog=cat_dag,
            runs_root=runs_iso,
            store=ev_store_dag,
            max_parallel=2,
        )

    with pytest.raises(RuntimeError, match="uncaught wave error"):
        asyncio.run(_run_cancel_wave())
    assert cancelled_siblings == ["s1"]


def test_phase0a_adversarial_r2_regressions(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Regression suite covering all 4 MUST-FIX findings from Phase 0A Round 2 adversarial review."""
    import boto3
    from moto import mock_aws
    from provcat import StoreError

    # MF-4: AzureKeyVaultSecretsManager rejects SSRF / URL-authority injection and invalid names
    az = AzureKeyVaultSecretsManager(client_factory=lambda _u: (_ for _ in ()).throw(AssertionError("must not call")))
    for bad_vault in (
        "azure-kv:attacker.example?/api-key",
        "azure-kv:user@attacker.example#/api-key",
        "azure-kv:ab/api-key",
        "azure-kv:-bad/api-key",
    ):
        with pytest.raises(SecretError, match="invalid Azure Key Vault name"):
            az.resolve(bad_vault)
    for bad_secret in (
        "azure-kv:prod-vault/bad/secret",
        "azure-kv:prod-vault/bad?x=1",
        "azure-kv:prod-vault/bad_key",
    ):
        with pytest.raises(SecretError, match="invalid Azure Key Vault secret name"):
            az.resolve(bad_secret)

    # MF-1 & MF-2: Orchestrator immediate cancel, cancel vs _watch_subprocess race, queued-cancel orphan guard
    store = SqliteExecutionStore(tmp_path / "r2_exec.db")
    sm = LocalEnvSecretsManager(environ={"TOK": "secret-val"})

    async def _orch_r2() -> None:
        orch = LocalProcessOrchestrator(store, work_dir=tmp_path / "r2_work", secrets_manager=sm)
        settings = RunSettings(org="acme", domain="demo", env="dev", actor="t@local")

        # MF-1: Immediate cancel() before event loop yields to _runner()
        imm_plan = ExecutionPlan(
            kind="single_run",
            run_settings=settings,
            runtime_config=RuntimeConfig(topology="in_process", credential_refs=("env:TOK",)),
        )
        imm_h = await orch.submit(imm_plan, callable_fn=lambda: asyncio.sleep(10))
        imm_cancelled = await orch.cancel(imm_h)  # NO yield before cancel!
        assert imm_cancelled.status == "cancelled"
        assert imm_h.execution_id not in orch._leases
        imm_events = store.read_events(imm_cancelled.event_log_path)
        assert [e["type"] for e in imm_events] == ["execution_started", "execution_cancelled"]

        # MF-2a: Managed subprocess cancel emits execution_cancelled (not execution_failed) and wait() sees cancelled
        sleeper = await asyncio.create_subprocess_exec(
            sys.executable,
            "-c",
            "import time; time.sleep(30)",
            start_new_session=True,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        ev_log = tmp_path / "r2_work" / "exec-sub-cancel.ndjson"
        store.upsert(
            ExecutionHandle(
                execution_id="exec-sub-cancel",
                kind="single_run",
                orchestrator_name="local_process",
                topology="subprocess",
                status="running",
                external_ref=f"pid:{sleeper.pid}",
                event_log_path=str(ev_log),
            )
        )
        orch._procs["exec-sub-cancel"] = sleeper
        orch._proc_waiters["exec-sub-cancel"] = asyncio.create_task(orch._watch_subprocess("exec-sub-cancel", sleeper))
        wait_task = asyncio.create_task(orch.wait("exec-sub-cancel"))
        await asyncio.sleep(0.02)
        c_handle = await orch.cancel("exec-sub-cancel")
        w_out = await wait_task
        assert c_handle.status == "cancelled"
        assert w_out.handle.status == "cancelled"
        c_types = [e["type"] for e in store.read_events(ev_log)]
        assert c_types == ["execution_cancelled"]

        # MF-2b: Managed subprocess cancel never overwrites an already-completed run
        fast_ok = await asyncio.create_subprocess_exec(
            sys.executable,
            "-c",
            "import time; time.sleep(0.05)",
            start_new_session=True,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        ok_log = tmp_path / "r2_work" / "exec-fast-ok.ndjson"
        store.upsert(
            ExecutionHandle(
                execution_id="exec-fast-ok",
                kind="single_run",
                orchestrator_name="local_process",
                topology="subprocess",
                status="running",
                external_ref=f"pid:{fast_ok.pid}",
                event_log_path=str(ok_log),
            )
        )
        orch._procs["exec-fast-ok"] = fast_ok
        orch._proc_waiters["exec-fast-ok"] = asyncio.create_task(orch._watch_subprocess("exec-fast-ok", fast_ok))
        # Simulate worker already sealing completed before cancel() finishes waiting
        store.update_status("exec-fast-ok", "completed", run_ids=("r-done",))
        after_cancel = await orch.cancel("exec-fast-ok")
        assert after_cancel.status == "completed"
        await orch.wait("exec-fast-ok")

        # MF-2c: Queued handle cancelled concurrently while submit() spawns subprocess terminates proc cleanly
        orig_exec = asyncio.create_subprocess_exec

        async def _cancel_during_spawn(*cmd, **kw):
            proc = await orig_exec(
                sys.executable,
                "-c",
                "import time; time.sleep(30)",
                start_new_session=True,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            store.update_status("exec-queued-race", "cancelled", error="cancelled")
            return proc

        monkeypatch.setattr(asyncio, "create_subprocess_exec", _cancel_during_spawn)
        try:
            q_plan = ExecutionPlan(
                execution_id="exec-queued-race",
                kind="single_run",
                run_settings=settings,
                runtime_config=RuntimeConfig(topology="subprocess", credential_refs=("env:TOK",)),
                payload={"dummy": True},
            )
            q_res = await orch.submit(q_plan)
            assert q_res.status == "cancelled"
            assert "exec-queued-race" not in orch._procs
            assert "exec-queued-race" not in orch._leases
        finally:
            monkeypatch.setattr(asyncio, "create_subprocess_exec", orig_exec)

    asyncio.run(_orch_r2())

    # MF-3: Pinned bundle_scheme="run" with # / ? / %20 output names + catalog StoreError failing dependency
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    staged_special: list[str] = []

    class SpecialCharsBackend(InProcessBackend):
        """Backend writing output filenames with '#', '?', '%20' and nested special folders."""

        name = "special-chars"

        async def execute(self, ctx, agent, run: RunSpec) -> RunResult:  # type: ignore[override]
            """Write outputs with special URI characters and record downstream staged inputs."""
            staged_special.extend(sorted(s.name for s in run.inputs))
            (run.output_dir / "response.txt").write_text("ok", encoding="utf-8")
            sub = run.output_dir / "part#1"
            sub.mkdir(parents=True, exist_ok=True)
            (sub / "report #1?v=100%20.txt").write_text("special", encoding="utf-8")
            return RunResult(output="ok", duration=0.01)

    from provrun import runner as runner_mod

    orig_load = runner_mod.load_backend
    monkeypatch.setattr(
        runner_mod,
        "load_backend",
        lambda n: SpecialCharsBackend() if n == "special-chars" else orig_load(n),
    )

    with mock_aws():
        s3 = boto3.client("s3", region_name="us-east-1")
        s3.create_bucket(Bucket="r2-runs")
        s3.put_bucket_versioning(Bucket="r2-runs", VersioningConfiguration={"Status": "Enabled"})
        s3_cfg = tmp_path / "r2_s3.yaml"
        s3_cfg.write_text(
            yaml.safe_dump(
                {
                    "stores": {"s3runs": {"driver": "s3", "region": "us-east-1"}},
                    "schemes": {
                        "run": {
                            "parts": ["org", "domain", "env"],
                            "rest": "path",
                            "target": "s3runs://r2-runs/{ref}/{org}/{domain}/{env}/{path}",
                            "ref": "main",
                            "tenant": "org",
                        }
                    },
                }
            ),
            encoding="utf-8",
        )
        s3_cat = Catalog.open(YamlConfig(s3_cfg))
        ev_store_r2 = open_store(f"sqlite:///{tmp_path / 'r2_ev.db'}")
        spec_sp = SweepSpec.from_dict(
            {
                "run": {
                    "org": "acme",
                    "domain": "demo",
                    "env": "staging",
                    "actor": "t@local",
                    "bundle_scheme": "run",
                },
                "setups": [{"name": "s1", "backend": "special-chars", "model": "mock/a"}],
                "questions": [
                    {"id": "q0", "prompt": "p0"},
                    {"id": "q1", "prompt": "p1", "depends_on": ["q0"]},
                ],
            }
        )
        res_sp = asyncio.run(
            run_sweep(
                spec_sp,
                catalog=s3_cat,
                runs_root=tmp_path / "r2_runs",
                store=ev_store_r2,
                mode="lenient",
                stage_all_outputs=True,
            )
        )
        assert res_sp.completed == 2
        assert "q0_response.txt" in staged_special
        assert any("report #1?v=100%20.txt" in n for n in staged_special)

        # StoreError during catalog.list fails downstream cell as skipped_dependency (never silent empty inputs)
        orig_list = s3_cat.list

        def _boom_list(uri: str):
            if "/output" in uri:
                raise StoreError("transient s3 outage")
            return orig_list(uri)

        monkeypatch.setattr(s3_cat, "list", _boom_list)
        res_err = asyncio.run(
            run_sweep(
                spec_sp,
                catalog=s3_cat,
                runs_root=tmp_path / "r2_runs2",
                store=ev_store_r2,
                mode="lenient",
                skip_existing=False,
                stage_all_outputs=True,
            )
        )
        assert res_err.completed == 1
        assert res_err.skipped_dependency == 1
        assert "failed to list pinned outputs" in (res_err.cells[1].error or "")

    # R3 MF-1: _open_worker_catalog forwards etcd:// URIs directly to Catalog.open (not wrapped in YamlConfig)
    from provrun import orchestrator_worker as worker_mod

    seen_open_args: list[tuple[object, object]] = []

    def _fake_open(src=None, *, tenant=None):
        seen_open_args.append((src, tenant))
        return "fake-cat"

    monkeypatch.setattr(worker_mod.Catalog, "open", staticmethod(_fake_open))
    assert worker_mod._open_worker_catalog("etcd://localhost:2379/provcat", tenant="acme") == "fake-cat"
    assert seen_open_args == [("etcd://localhost:2379/provcat", "acme")]


def test_phase0a_coverage_edges(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Cover remaining edge branches in cli, executors and orchestrator for 100% diff coverage."""
    import boto3
    from moto import mock_aws
    from provcat import Entry, NotFound, parse as parse_uri
    from provrun import ExecutionOutcome
    from provrun import cli as cli_mod
    from provrun import orchestrator as orch_mod

    # 1. cli.py:208 — _open_cli_orchestrator fallback to default_executions_db()
    monkeypatch.delenv("PROVEVI_EXECUTIONS_DB", raising=False)
    def_db = tmp_path / "default_fallback.db"
    monkeypatch.setattr(orch_mod, "default_executions_db", lambda *a, **kw: def_db)
    assert _open_cli_orchestrator(None, None, None).store.path == def_db.resolve()

    # 2. cli.py:485-487, 492 — cmd_sweep in-process propagates RunSettingError via exc_box
    _, cfg_path = _make_catalog(tmp_path)
    ev_db = tmp_path / "cov_ev.db"
    exec_db = tmp_path / "cov_exec.db"
    sweep_file = _write_sweep_file(tmp_path, store_path=ev_db)
    rc_bad_pol = cli_main(
        [
            "sweep",
            str(sweep_file),
            "--config",
            str(cfg_path),
            "--runs",
            str(tmp_path / "runs"),
            "--executions-db",
            str(exec_db),
            "--policy",
            str(tmp_path / "no_such_policy.yaml"),
        ]
    )
    assert rc_bad_pol == 1
    assert "provr:" in capsys.readouterr().err

    # 3. cli.py:446-447 and 452 — cmd_sweep --isolated with result=None and result dict without 'failed'
    class _FakeIsoOrch:
        def __init__(self, outcome: ExecutionOutcome) -> None:
            self._outcome = outcome

        async def submit(self, plan):
            return self._outcome.handle

        async def wait(self, handle):
            return self._outcome

    none_outcome = ExecutionOutcome(
        handle=ExecutionHandle(
            execution_id="exec-f1",
            kind="dag_sweep",
            orchestrator_name="local_process",
            topology="subprocess",
            status="failed",
            metadata={"exit_code": 2},
        ),
        result=None,
        error="boom sweep",
    )
    monkeypatch.setattr(cli_mod, "_open_cli_orchestrator", lambda *a, **kw: _FakeIsoOrch(none_outcome))
    rc_none = cli_main(["sweep", str(sweep_file), "--config", str(cfg_path), "--isolated"])
    cap = capsys.readouterr()
    assert rc_none == 2 and cap.out == "" and "boom sweep" in cap.err

    custom_outcome = ExecutionOutcome(
        handle=ExecutionHandle(
            execution_id="exec-f2",
            kind="dag_sweep",
            orchestrator_name="local_process",
            topology="subprocess",
            status="completed",
        ),
        result={"custom": True},
    )
    monkeypatch.setattr(cli_mod, "_open_cli_orchestrator", lambda *a, **kw: _FakeIsoOrch(custom_outcome))
    rc_custom = cli_main(["sweep", str(sweep_file), "--config", str(cfg_path), "--isolated"])
    assert rc_custom == 0 and '"custom": true' in capsys.readouterr().out

    # 4. orchestrator.py:1064, 1065, 1068 — cancel() on managed proc without _proc_waiters entry
    store = SqliteExecutionStore(tmp_path / "cov_orch.db")

    async def _cancel_no_waiter() -> None:
        orch = LocalProcessOrchestrator(store, work_dir=tmp_path / "cov_work")
        p = await asyncio.create_subprocess_exec(
            sys.executable,
            "-c",
            "import time; time.sleep(30)",
            start_new_session=True,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        ev_log = tmp_path / "cov_work" / "exec-no-waiter.ndjson"
        store.upsert(
            ExecutionHandle(
                execution_id="exec-no-waiter",
                kind="single_run",
                orchestrator_name="local_process",
                topology="subprocess",
                status="running",
                external_ref=f"pid:{p.pid}",
                event_log_path=str(ev_log),
            )
        )
        orch._procs["exec-no-waiter"] = p
        res = await orch.cancel("exec-no-waiter")
        assert res.status == "cancelled"
        assert [e["type"] for e in store.read_events(ev_log)] == ["execution_cancelled"]

    asyncio.run(_cancel_no_waiter())

    # 5. executors.py:375, 378, 399, 409 — _pinned_output_relpaths empty segment, NotFound fallback, missing dir & None
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    with mock_aws():
        s3 = boto3.client("s3", region_name="us-east-1")
        s3.create_bucket(Bucket="cov-runs")
        s3.put_bucket_versioning(Bucket="cov-runs", VersioningConfiguration={"Status": "Enabled"})
        s3_cfg = tmp_path / "cov_s3.yaml"
        s3_cfg.write_text(
            yaml.safe_dump(
                {
                    "stores": {"s3runs": {"driver": "s3", "region": "us-east-1"}},
                    "schemes": {
                        "run": {
                            "parts": ["org", "domain", "env"],
                            "rest": "path",
                            "target": "s3runs://cov-runs/{ref}/{org}/{domain}/{env}/{path}",
                            "ref": "main",
                            "tenant": "org",
                        }
                    },
                }
            ),
            encoding="utf-8",
        )
        s3_cat = Catalog.open(YamlConfig(s3_cfg))
        ev_st = open_store(f"sqlite:///{tmp_path / 'cov_s3_ev.db'}")
        orig_list = s3_cat.list

        # 5a. Empty-segment Entry skipped cleanly (line 399)
        def _list_with_empty(uri: str):
            entries = list(orig_list(uri))
            if "/output" in uri:
                entries.insert(0, Entry(uri=parse_uri("s3runs://cov-runs"), kind="file"))
            return entries

        monkeypatch.setattr(s3_cat, "list", _list_with_empty)
        spec_nf = SweepSpec.from_dict(
            {
                "run": {
                    "org": "acme",
                    "domain": "demo",
                    "env": "staging",
                    "actor": "t@local",
                    "bundle_scheme": "run",
                },
                "setups": [{"name": "s1", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
                "questions": [
                    {"id": "q0", "prompt": "p0", "mock_response": "r0"},
                    {"id": "q1", "prompt": "p1", "depends_on": ["q0"], "mock_response": "r1"},
                ],
            }
        )
        res_empty = asyncio.run(
            run_sweep(
                spec_nf,
                catalog=s3_cat,
                runs_root=tmp_path / "cov_r1",
                store=ev_st,
                mode="lenient",
                skip_existing=False,
                stage_all_outputs=True,
            )
        )
        assert res_empty.completed == 2

        # 5b. NotFound fallback (line 409) when local output_path parent does not exist (line 378) or is None (line 375)
        def _list_not_found(uri: str):
            if "/output" in uri:
                raise NotFound("missing output dir")
            return orig_list(uri)

        monkeypatch.setattr(s3_cat, "list", _list_not_found)
        from provrun import sweep as sweep_mod

        orig_safe_resp = sweep_mod._safe_response_path
        # First pass: _safe_response_path returns a non-existent path -> hits line 378
        monkeypatch.setattr(sweep_mod, "_safe_response_path", lambda _f: tmp_path / "gone_dir" / "response.txt")
        res_nf1 = asyncio.run(
            run_sweep(
                spec_nf,
                catalog=s3_cat,
                runs_root=tmp_path / "cov_r2",
                store=ev_st,
                mode="lenient",
                skip_existing=False,
                stage_all_outputs=True,
            )
        )
        assert res_nf1.completed == 2
        # Second pass: _safe_response_path returns None -> hits line 375
        monkeypatch.setattr(sweep_mod, "_safe_response_path", lambda _f: None)
        res_nf2 = asyncio.run(
            run_sweep(
                spec_nf,
                catalog=s3_cat,
                runs_root=tmp_path / "cov_r3",
                store=ev_st,
                mode="lenient",
                skip_existing=False,
                stage_all_outputs=True,
            )
        )
        assert res_nf2.completed == 2
        monkeypatch.setattr(sweep_mod, "_safe_response_path", orig_safe_resp)
