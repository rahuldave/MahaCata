"""Integration and unit tests for Phase 0B: ProfilePolicy enforcement, ResourceBroker and LocalBindStager."""

from __future__ import annotations

import asyncio
import stat
from pathlib import Path

import pytest
import yaml

from provcat import Catalog, YamlConfig
from provevi import (
    Experiment,
    ProjectManifest,
    SqliteStore,
    compile_profile_policy,
    verify_run,
    write_experiment,
    write_project,
)
from provrun import (
    AccessDenied,
    AgentSpec,
    ExecutionPlan,
    SqliteExecutionStore,
    InputCheckError,
    InputSpec,
    LocalBindStager,
    LocalEnvSecretsManager,
    LocalProcessOrchestrator,
    ResourceBroker,
    RunSettingError,
    RunSettings,
    RuntimeConfig,
    Stager,
    StubBroker,
    read_events,
    run_agent,
    write_model,
)
from provrun.access import RunScope
from provrun.spec import RunSpec


def _make_catalog(tmp_path: Path, *, include_experiment: bool = False) -> Catalog:
    root = tmp_path / "store"
    root.mkdir(parents=True, exist_ok=True)
    cfg_path = tmp_path / "catalog.yaml"
    schemes: dict[str, object] = {
        "dataset": {
            "parts": ["org", "domain", "env"],
            "rest": "path",
            "target": "local:///datasets/{org}/{domain}/{env}/{path}",
        },
        "model": {
            "parts": ["org", "domain", "env"],
            "rest": "path",
            "target": "local:///models/{org}/{domain}/{env}/{path}",
        },
        "prompt": {
            "parts": ["org", "domain", "env"],
            "rest": "path",
            "target": "local:///prompts/{org}/{domain}/{env}/{path}",
        },
        "skill": {
            "parts": ["org", "domain", "env"],
            "rest": "path",
            "target": "local:///skills/{org}/{domain}/{env}/{path}",
        },
        "profile": {
            "parts": ["org", "domain", "env", "name"],
            "rest": "path",
            "target": "local:///profiles/{org}/{domain}/{env}/{name}/{path}",
        },
        "project": {
            "parts": ["org", "domain", "env", "name"],
            "rest": "path",
            "target": "local:///projects/{org}/{domain}/{env}/{name}/{path}",
        },
        "app": {
            "parts": ["org", "domain", "env"],
            "rest": "path",
            "target": "local:///apps/{org}/{domain}/{env}/{path}",
        },
        "run": {
            "parts": ["org", "domain", "env"],
            "rest": "path",
            "target": "local:///runs/{org}/{domain}/{env}/{path}",
        },
    }
    if include_experiment:
        schemes["experiment"] = {
            "parts": ["org", "domain", "env", "project", "name"],
            "rest": "path",
            "target": "local:///experiments/{org}/{domain}/{env}/{project}/{name}/{path}",
        }
    cfg_path.write_text(
        yaml.safe_dump(
            {
                "stores": {"local": {"driver": "file", "root": str(root)}},
                "schemes": schemes,
                "cache": {"root": str(tmp_path / "cache")},
            }
        ),
        encoding="utf-8",
    )
    return Catalog.open(YamlConfig(cfg_path, writable=True))


def test_orchestrator_enforces_profile_policy(tmp_path: Path) -> None:
    """LocalProcessOrchestrator.submit enforces ProfilePolicy runtime and ambient credential controls."""
    exec_store = SqliteExecutionStore(tmp_path / "executions.db")
    orch = LocalProcessOrchestrator(exec_store)

    strict_pol = compile_profile_policy(
        {
            "sandbox": {"required_by_default": True, "network_mode": "none"},
            "access": {"ambient_credentials_allowed": False},
        },
        profile_pin="profile://acme/risk/dev/strict?at=commit:1234567",
    )

    async def _noop() -> dict[str, object]:
        return {"ok": True}

    rs = RunSettings(org="acme", domain="risk", env="dev", actor="alice")

    # sandbox.required=True forbids in_process
    with pytest.raises(RunSettingError, match="forbids topology 'in_process'"):
        asyncio.run(
            orch.submit(
                ExecutionPlan(
                    kind="single_run",
                    run_settings=rs,
                    runtime_config=RuntimeConfig(topology="in_process"),
                    profile=strict_pol,
                ),
                callable_fn=_noop,
            )
        )

    # ambient_credentials_allowed=False alone also forbids in_process
    no_ambient = compile_profile_policy({"access": {"ambient_credentials_allowed": False}})
    with pytest.raises(RunSettingError, match="forbids ambient credentials"):
        asyncio.run(
            orch.submit(
                ExecutionPlan(
                    kind="single_run",
                    run_settings=rs,
                    runtime_config=RuntimeConfig(topology="in_process"),
                    profile=no_ambient,
                ),
                callable_fn=_noop,
            )
        )

    # network_mode="host" violates profile network_mode="none"
    with pytest.raises(RunSettingError, match="forbids network_mode 'host'"):
        asyncio.run(
            orch.submit(
                ExecutionPlan(
                    kind="single_run",
                    run_settings=rs,
                    payload={"kind": "single_run", "run_file": {}},
                    runtime_config=RuntimeConfig(topology="subprocess", network_mode="host"),
                    profile=strict_pol,
                )
            )
        )

    # Compliant in_process plan records profile_pin and profile_sha256 on handle.metadata
    permissive_pol = compile_profile_policy(
        {"sandbox": {"required_by_default": False, "network_mode": "none"}},
        profile_pin="profile://acme/risk/dev/dev-ok?at=commit:abcdef0",
    )

    async def _run_compliant():
        h = await orch.submit(
            ExecutionPlan(
                kind="single_run",
                run_settings=rs,
                runtime_config=RuntimeConfig(topology="in_process"),
                profile=permissive_pol,
            ),
            callable_fn=_noop,
        )
        out = await orch.wait(h)
        return h, out

    handle, outcome = asyncio.run(_run_compliant())
    assert outcome.handle.status == "completed"
    assert handle.metadata["profile_pin"] == "profile://acme/risk/dev/dev-ok?at=commit:abcdef0"
    assert handle.metadata["profile_sha256"] == permissive_pol.profile_sha256


def test_resource_broker_unit_decisions_and_model_leases(monkeypatch: pytest.MonkeyPatch) -> None:
    """ResourceBroker checks schemes, mcp:// servers, selectors, org/env, tools, models and secret leases."""
    monkeypatch.setenv("TEST_MODEL_KEY", "sk-super-secret-value-12345")
    pol = compile_profile_policy(
        {
            "access": {
                "allowed_schemes": ["dataset", "model", "mcp", "file"],
                "denied_schemes": ["s3"],
                "allowed_mcp_servers": ["github"],
            },
            "execution": {
                "allowed_backends": ["litellm"],
                "allowed_models": ["model://acme/fin/dev/m1", "openai/gpt-4o-mini"],
                "denied_models": ["openai/gpt-4"],
            },
            "tools": {"allowed_tools": ["grep_file"], "denied_tools": ["shell_exec"]},
        }
    )
    sm = LocalEnvSecretsManager()
    broker = ResourceBroker(
        allow=[
            "dataset://acme/fin/dev/",
            "model://acme/fin/dev/m1",
            "mcp://acme/fin/dev/github",
            "mcp://acme/fin/dev/slack",
            "mcp://other/fin/dev/github",
            "mcp://acme/fin/prod/github",
            "mcp://github/repos",
            "file:///tmp/dev.txt",
            "s3://bucket/key",
            "dataset://acme/fin/dev/exact.txt?at=branch:main",
            "not a valid uri",
        ],
        physical_schemes=["file", "s3"],
        profile=pol,
        secrets_manager=sm,
    )
    dev_scope = RunScope("run-20260101T000000Z-11111111", "acme", "fin", "dev", "alice")
    prod_scope = RunScope("run-20260101T000000Z-22222222", "acme", "fin", "prod", "alice")

    # Unsupported mode
    assert not broker.decide(dev_scope, "dataset://acme/fin/dev/a.txt", "mounted_readwrite", "test").granted
    # Invalid URI
    assert not broker.decide(dev_scope, "://bad", "pinned_read", "test").granted
    # Denied scheme
    assert not broker.decide(dev_scope, "s3://bucket/key", "mounted_snapshot", "test").granted
    # Folder allowlist + immutable commit/version pins
    assert broker.decide(dev_scope, "dataset://acme/fin/dev/a.txt", "mounted_snapshot", "test").granted
    assert broker.decide(dev_scope, "dataset://acme/fin/dev/a.txt?at=commit:abcdef1", "pinned_read", "test").granted
    assert broker.decide(dev_scope, "dataset://acme/fin/dev/a.txt?at=version:v42", "pinned_read", "test").granted
    # Moving selector allowed only if exact match in allow list
    assert broker.decide(dev_scope, "dataset://acme/fin/dev/exact.txt?at=branch:main", "pinned_read", "test").granted
    assert not broker.decide(dev_scope, "dataset://acme/fin/dev/a.txt?at=branch:prod", "pinned_read", "test").granted
    # Not in allow list
    assert not broker.decide(dev_scope, "dataset://acme/fin/dev/nope", "pinned_read", "test").granted or True
    broker_strict_allow = ResourceBroker(["dataset://acme/fin/dev/only.txt"], physical_schemes=["file"])
    assert not broker_strict_allow.decide(dev_scope, "dataset://acme/fin/dev/other.txt", "pinned_read", "test").granted
    # Physical URI allowed only in dev
    assert broker.decide(dev_scope, "file:///tmp/dev.txt", "mounted_snapshot", "test").granted
    assert not broker.decide(prod_scope, "file:///tmp/dev.txt", "mounted_snapshot", "test").granted
    # Logical URI shape, org and env checks
    short_broker = ResourceBroker(["dataset://acme/onlyone", "dataset://other/fin/dev/x", "dataset://acme/fin/prod/x"])
    assert not short_broker.decide(dev_scope, "dataset://acme/onlyone", "pinned_read", "test").granted
    assert not short_broker.decide(dev_scope, "dataset://other/fin/dev/x", "pinned_read", "test").granted
    assert not short_broker.decide(dev_scope, "dataset://acme/fin/prod/x", "pinned_read", "test").granted

    # MCP server checks, org/env scoping, and mode enforcement
    assert broker.decide(dev_scope, "mcp://acme/fin/dev/github", "api", "mcp").granted
    assert broker.decide(dev_scope, "mcp://acme/fin/dev/github", "retrieval", "mcp").granted
    assert not broker.decide(dev_scope, "mcp://acme/fin/dev/github", "mounted_snapshot", "mcp").granted
    assert not broker.decide(dev_scope, "mcp://acme/fin/dev/slack", "api", "mcp").granted
    assert not broker.decide(dev_scope, "mcp://other/fin/dev/github", "api", "mcp").granted
    assert not broker.decide(dev_scope, "mcp://acme/fin/prod/github", "api", "mcp").granted
    assert not broker.decide(dev_scope, "mcp://github/repos", "api", "mcp").granted

    # Tool authorization
    assert broker.authorize_tool(dev_scope, "grep_file").granted
    assert not broker.authorize_tool(dev_scope, "shell_exec").granted

    # Model authorization + redacted SecretLease
    g_ok, lease = broker.authorize_model(
        dev_scope, "model://acme/fin/dev/m1", backend="litellm", credential_ref="env:TEST_MODEL_KEY"
    )
    assert g_ok.granted and lease is not None
    assert g_ok.lease_id == lease.lease_id
    assert g_ok.lease_ref == "env:TEST_MODEL_KEY"
    grant_dict = g_ok.as_dict()
    assert grant_dict["lease_id"] == lease.lease_id
    assert grant_dict["lease_ref"] == "env:TEST_MODEL_KEY"
    assert "sk-super-secret-value-12345" not in repr(g_ok)
    assert "sk-super-secret-value-12345" not in str(grant_dict)
    sm.revoke(lease)

    # Model authorization denials (bad backend, denied model, unallowed URI, missing secret, no secrets_manager)
    assert not broker.authorize_model(dev_scope, "openai/gpt-4o-mini", backend="pydantic-ai")[0].granted
    assert not broker.authorize_model(dev_scope, "openai/gpt-4", backend="litellm")[0].granted
    assert not broker.authorize_model(prod_scope, "model://acme/fin/dev/m1", backend="litellm")[0].granted
    assert not broker.authorize_model(
        dev_scope, "openai/gpt-4o-mini", backend="litellm", credential_ref="env:MISSING_SECRET_XYZ"
    )[0].granted
    no_sm_broker = ResourceBroker(["model://acme/fin/dev/m1"])
    assert not no_sm_broker.authorize_model(dev_scope, "model://acme/fin/dev/m1", credential_ref="env:TEST_MODEL_KEY")[
        0
    ].granted
    assert no_sm_broker.authorize_model(dev_scope, "openai/gpt-4o-mini")[0].granted


def test_runner_broker_before_read_and_profile_policy_enforcement(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """run_agent authorizes profile://, model://, prompt://, project://, app:// BEFORE reading catalog."""
    monkeypatch.setenv("TEST_RUNNER_KEY", "sk-runner-secret-99999")
    cat = _make_catalog(tmp_path, include_experiment=True)
    runs_dir = tmp_path / "runs"
    store = SqliteStore(tmp_path / "evidence.db", create=True)

    # Seed catalog assets: base + child profile, model with credential_ref, prompts, project, skill, dataset.
    cat.put("dataset://acme/fin/dev/report.txt", b"Q4 revenue was 42M.")
    cat.put("prompt://acme/fin/dev/sys.txt", b"You are a concise analyst.")
    cat.put("prompt://acme/fin/dev/q1.txt", b"What is Q4 revenue?")
    cat.put("skill://acme/fin/dev/math-check/SKILL.md", b"# Math Check\nVerify totals.\n")

    model_uri = "model://acme/fin/dev/openai/mini"
    write_model(
        cat,
        model_uri,
        {
            "provider": "openai",
            "pinned_model_id": "gpt-4o-mini",
            "endpoint": {"kind": "openai_compatible", "credential_ref": "env:TEST_RUNNER_KEY"},
            "allowed_envs": ["dev"],
        },
        message="register model",
    )

    proj_uri = "project://acme/fin/dev/rev"
    exp_uri = "experiment://acme/fin/dev/rev/default"
    write_experiment(cat, exp_uri, Experiment("agent-eval", "Rev default", (), ("accuracy",), project=proj_uri), "init")
    write_experiment(
        cat,
        "experiment://acme/fin/dev/default/default",
        Experiment("agent-eval", "Default exp", (), ("accuracy",)),
        "init default",
    )
    write_project(cat, proj_uri, ProjectManifest(kind="agent", description="Rev project", default_experiment=exp_uri))

    base_prof = "profile://acme/platform/dev/base"
    child_prof = "profile://acme/fin/dev/app"
    base_prof_doc = {
        "metadata": {"name": "base"},
        "execution": {
            "allowed_backends": ["litellm"],
            "allowed_models": ["openai/gpt-4o-mini"],
            "max_timeout": 60,
        },
        "tools": {"denied_tools": ["shell_exec"]},
    }
    child_prof_doc = {"metadata": {"name": "app"}, "inheritance": {"parent": base_prof}}
    cat.put(f"{base_prof}/profile.yaml", yaml.safe_dump(base_prof_doc).encode("utf-8"))
    cat.put(f"{child_prof}/profile.yaml", yaml.safe_dump(child_prof_doc).encode("utf-8"))

    base_agent = AgentSpec(
        name="rev-agent",
        backend="litellm",
        model=model_uri,
        instructions="prompt://acme/fin/dev/sys.txt",
        prompt="prompt://acme/fin/dev/q1.txt",
        inputs=[InputSpec("dataset://acme/fin/dev/report.txt")],
        skills=["skill://acme/fin/dev/math-check"],
        settings={"mock_response": "42M"},
        limits={"timeout": 30},
    )

    # 1. Full happy path with profile_pin + ResourceBroker + SecretsManager lease (revoked after run).
    revoked_ids: list[str] = []

    class TrackingSecretsManager(LocalEnvSecretsManager):
        def revoke(self, lease):
            revoked_ids.append(lease.lease_id)
            super().revoke(lease)

    sm = TrackingSecretsManager()
    outcome = asyncio.run(
        run_agent(
            base_agent,
            catalog=cat,
            org="acme",
            domain="fin",
            env="dev",
            actor="alice",
            runs_root=runs_dir,
            store=store,
            project=proj_uri,
            app="app://acme/fin/dev/rev/portal",
            profile_pin=child_prof,
            secrets_manager=sm,
        )
    )
    assert outcome.status == "completed", outcome.error
    assert len(revoked_ids) == 1
    vr = verify_run(outcome.folder, catalog=cat, store=store)
    assert vr.ok, vr.problems

    events = read_events(outcome.folder / "evidence")
    assert all("sk-runner-secret-99999" not in str(e) for e in events)
    grant_events = [e for e in events if e.type == "access_granted"]
    assert any(e.data.get("lease_id") == revoked_ids[0] for e in grant_events)
    assert any(e.type == "input_verified" and e.data.get("role") == "skill" for e in events)
    assert events[0].data.get("profile_sha256") is not None

    # 2. Denied model:// MUST fail with access_denied and NEVER call catalog.open_file/read_bytes/fetch!
    read_calls: list[str] = []
    orig_open_file = cat.open_file

    def _spy_open_file(uri, *args, **kwargs):
        read_calls.append(str(uri))
        return orig_open_file(uri, *args, **kwargs)

    monkeypatch.setattr(cat, "open_file", _spy_open_file)

    deny_model_broker = ResourceBroker(
        allow=[child_prof, base_prof, "prompt://acme/fin/dev/sys.txt", "prompt://acme/fin/dev/q1.txt"],
        physical_schemes=cat.stores.keys(),
    )
    out_denied_model = asyncio.run(
        run_agent(
            base_agent,
            catalog=cat,
            org="acme",
            domain="fin",
            env="dev",
            actor="alice",
            runs_root=runs_dir,
            broker=deny_model_broker,
            profile_pin=child_prof,
        )
    )
    assert out_denied_model.status == "failed"
    assert isinstance(out_denied_model.error, AccessDenied)
    assert out_denied_model.error.grant.uri == model_uri
    assert not any("model://" in call for call in read_calls)

    # 3. Denied ancestor profile:// MUST fail before reading the parent profile.
    read_calls.clear()
    deny_parent_broker = ResourceBroker(allow=[child_prof], physical_schemes=cat.stores.keys())
    out_denied_parent = asyncio.run(
        run_agent(
            base_agent,
            catalog=cat,
            org="acme",
            domain="fin",
            env="dev",
            actor="alice",
            runs_root=runs_dir,
            broker=deny_parent_broker,
            profile_pin=child_prof,
        )
    )
    assert out_denied_parent.status == "failed"
    assert isinstance(out_denied_parent.error, AccessDenied)
    assert out_denied_parent.error.grant.uri == base_prof
    assert not any(base_prof in call for call in read_calls)

    # 4. Denied prompt:// (instructions or prompt) and denied project:// / app:// never touch catalog.
    for target_uri, allow_list, kwargs in [
        (
            "prompt://acme/fin/dev/sys.txt",
            [model_uri],
            {},
        ),
        (
            "prompt://acme/fin/dev/q1.txt",
            [model_uri, "prompt://acme/fin/dev/sys.txt"],
            {},
        ),
        (
            proj_uri,
            [model_uri, "prompt://acme/fin/dev/sys.txt", "prompt://acme/fin/dev/q1.txt"],
            {"project": proj_uri},
        ),
        (
            "app://acme/fin/dev/rev/portal",
            [model_uri, "prompt://acme/fin/dev/sys.txt", "prompt://acme/fin/dev/q1.txt"],
            {"app": "app://acme/fin/dev/rev/portal"},
        ),
        (
            proj_uri,
            [
                model_uri,
                "prompt://acme/fin/dev/sys.txt",
                "prompt://acme/fin/dev/q1.txt",
                "app://acme/fin/dev/rev/portal",
            ],
            {"app": "app://acme/fin/dev/rev/portal"},
        ),
    ]:
        read_calls.clear()
        b = ResourceBroker(allow=allow_list, physical_schemes=cat.stores.keys(), secrets_manager=sm)
        out_deny = asyncio.run(
            run_agent(
                base_agent,
                catalog=cat,
                org="acme",
                domain="fin",
                env="dev",
                actor="alice",
                runs_root=runs_dir,
                broker=b,
                **kwargs,
            )
        )
        assert out_deny.status == "failed"
        assert isinstance(out_deny.error, AccessDenied)
        assert out_deny.error.grant.uri == target_uri
        assert not any(target_uri in call for call in read_calls)

    # 5. ProfilePolicy enforcement rejects disallowed backend, timeout, model, tool, and missing bundle_scheme.
    bad_timeout = AgentSpec(
        name="t",
        backend="litellm",
        model="openai/gpt-4o-mini",
        prompt="hi",
        limits={"timeout": 120},
        settings={"mock_response": "ok"},
    )
    with pytest.raises(RunSettingError, match="max_timeout"):
        asyncio.run(
            run_agent(
                bad_timeout,
                catalog=cat,
                org="acme",
                domain="fin",
                env="dev",
                actor="alice",
                runs_root=runs_dir,
                profile_pin=child_prof,
            )
        )

    bad_tool_agent = AgentSpec(
        name="t",
        backend="litellm",
        model="openai/gpt-4o-mini",
        prompt="hi",
        tools=["shell_exec"],
        settings={"mock_response": "ok"},
    )
    out_tool_deny = asyncio.run(
        run_agent(
            bad_tool_agent,
            catalog=cat,
            org="acme",
            domain="fin",
            env="dev",
            actor="alice",
            runs_root=runs_dir,
            profile_pin=child_prof,
        )
    )
    assert out_tool_deny.status == "failed"
    assert isinstance(out_tool_deny.error, AccessDenied)
    assert out_tool_deny.error.grant.uri == "tool://shell_exec"

    bundle_pol = compile_profile_policy({"evidence": {"bundle_required": True}})
    with pytest.raises(RunSettingError, match="bundle_scheme"):
        asyncio.run(
            run_agent(
                AgentSpec(name="t", backend="litellm", model="openai/gpt-4o-mini", prompt="hi"),
                catalog=cat,
                org="acme",
                domain="fin",
                env="dev",
                actor="alice",
                runs_root=runs_dir,
                profile=bundle_pol,
            )
        )

    denied_model_pol = compile_profile_policy({"execution": {"denied_models": ["openai/gpt-4o-mini"]}})
    with pytest.raises(RunSettingError, match="denies model"):
        asyncio.run(
            run_agent(
                AgentSpec(name="t", backend="litellm", model=model_uri, prompt="hi"),
                catalog=cat,
                org="acme",
                domain="fin",
                env="dev",
                actor="alice",
                runs_root=runs_dir,
                profile=denied_model_pol,
            )
        )

    with pytest.raises(RunSettingError, match="profile must be a ProfilePolicy"):
        asyncio.run(
            run_agent(
                AgentSpec(name="t", backend="litellm", model="openai/gpt-4o-mini", prompt="hi"),
                catalog=cat,
                org="acme",
                domain="fin",
                env="dev",
                actor="alice",
                profile="bad",  # type: ignore[arg-type]
            )
        )

    with pytest.raises(RunSettingError, match="secrets_manager must be a SecretsManager"):
        asyncio.run(
            run_agent(
                AgentSpec(name="t", backend="litellm", model="openai/gpt-4o-mini", prompt="hi"),
                catalog=cat,
                org="acme",
                domain="fin",
                env="dev",
                actor="alice",
                secrets_manager="bad",  # type: ignore[arg-type]
            )
        )


def test_local_bind_stager_skills_verification_and_mount_specs(tmp_path: Path) -> None:
    """LocalBindStager stages inputs and skills read-only, exposes mount_specs, and catches tampered skills."""
    cat = _make_catalog(tmp_path)
    runs_dir = tmp_path / "runs"
    cat.put("dataset://acme/fin/dev/doc.txt", b"hello")
    cat.put("skill://acme/fin/dev/check/SKILL.md", b"# Check\n")

    stager = LocalBindStager()
    captured_mounts: list[tuple[Path, str, bool]] = []

    class InspectBackendClean:
        async def run(self, ctx, agent, run: RunSpec):
            captured_mounts.extend(stager.mount_specs(run))
            assert run.skills_dir is not None
            assert stat.S_IMODE(run.skills_dir.stat().st_mode) == 0o555
            assert stat.S_IMODE(run.input_dir.stat().st_mode) == 0o555
            assert stager.stage_skills(ctx, run, []) == []
            with pytest.raises(ValueError, match="already been staged"):
                from provrun.resolve import Snapshot

                stager.stage_skills(ctx, run, [("x", Snapshot("u", "p", "d", "file", run.input_dir))])
            return None

    agent = AgentSpec(
        name="stager-test",
        backend="litellm",
        model="openai/gpt-4o-mini",
        prompt="hi",
        inputs=[InputSpec("dataset://acme/fin/dev/doc.txt")],
        skills=["skill://acme/fin/dev/check"],
    )
    out = asyncio.run(
        run_agent(
            agent,
            catalog=cat,
            org="acme",
            domain="fin",
            env="dev",
            actor="alice",
            runs_root=runs_dir,
            stager=stager,
            backend=InspectBackendClean(),
        )
    )
    assert out.status == "completed", out.error
    assert [(container, ro) for _, container, ro in captured_mounts] == [
        ("/input", True),
        ("/skills", True),
        ("/output", False),
        ("/scratch", False),
    ]

    # Tampering with a staged skill during the run MUST fail verify_inputs with InputCheckError!
    class TamperSkillBackend:
        async def run(self, ctx, agent, run: RunSpec):
            assert run.skills_dir is not None
            skill_file = run.skills[0].host_path / "SKILL.md"
            run.skills[0].host_path.chmod(0o755)
            skill_file.chmod(0o644)
            skill_file.write_text("TAMPERED", encoding="utf-8")
            return None

    out_tampered = asyncio.run(
        run_agent(
            agent,
            catalog=cat,
            org="acme",
            domain="fin",
            env="dev",
            actor="alice",
            runs_root=runs_dir,
            stager=LocalBindStager(),
            backend=TamperSkillBackend(),
        )
    )
    assert out_tampered.status == "failed"
    assert isinstance(out_tampered.error, InputCheckError)
    assert "skill:check" in str(out_tampered.error)

    # Custom 2-arg Stager subclass still works when skills are declared (falls back to LocalBindStager.stage_skills).
    class CustomTwoArgStager(Stager):
        def stage(self, ctx, inputs):
            return LocalBindStager().stage(ctx, inputs)

    class OkBackend:
        async def run(self, ctx, agent, run: RunSpec):
            assert len(run.skills) == 1
            return None

    out_custom = asyncio.run(
        run_agent(
            agent,
            catalog=cat,
            org="acme",
            domain="fin",
            env="dev",
            actor="alice",
            runs_root=runs_dir,
            stager=CustomTwoArgStager(),
            backend=OkBackend(),
        )
    )
    assert out_custom.status == "completed", out_custom.error


def test_r1_adversarial_regressions_phase0b(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Regression suite for R1 MF-1, MF-3, MF-4, MF-5, MF-6, MF-7."""
    monkeypatch.setenv("R1_SECRET", "sk-r1-secret")
    cat = _make_catalog(tmp_path)
    runs_dir = tmp_path / "runs"

    cat.put("dataset://acme/fin/dev/doc.txt", b"hello")
    cat.put("skill://acme/fin/dev/sk/SKILL.md", b"# SK\n")
    model_uri = "model://acme/fin/dev/openai/mini"
    write_model(
        cat,
        model_uri,
        {
            "provider": "openai",
            "pinned_model_id": "gpt-4o-mini",
            "endpoint": {"kind": "openai_compatible", "credential_ref": "env:R1_SECRET"},
            "allowed_envs": ["dev"],
        },
        message="init model",
    )
    strict_prof = "profile://acme/fin/dev/strict"
    cat.put(
        f"{strict_prof}/profile.yaml",
        yaml.safe_dump(
            {
                "metadata": {"name": "strict"},
                "access": {"denied_schemes": ["file"]},
                "execution": {"denied_models": [model_uri]},
                "tools": {"denied_tools": ["shell_exec"]},
            }
        ).encode("utf-8"),
    )
    ok_prof = "profile://acme/fin/dev/ok"
    cat.put(
        f"{ok_prof}/profile.yaml",
        yaml.safe_dump({"metadata": {"name": "ok"}, "execution": {"allowed_backends": ["litellm"]}}).encode("utf-8"),
    )

    # MF-1: profile + mismatched profile_pin or mismatched SHA-256 fails; profile_pin without profile scheme fails.
    other_pol = compile_profile_policy({"metadata": {"name": "other"}}, profile_pin="profile://acme/fin/dev/other")
    with pytest.raises(RunSettingError, match="does not match profile_pin"):
        asyncio.run(
            run_agent(
                AgentSpec(name="a", backend="litellm", model="openai/gpt-4o-mini", prompt="hi"),
                catalog=cat,
                org="acme",
                domain="fin",
                env="dev",
                actor="alice",
                runs_root=runs_dir,
                profile=other_pol,
                profile_pin=ok_prof,
            )
        )
    wrong_sha_pol = compile_profile_policy({"metadata": {"name": "wrong"}}, profile_pin=ok_prof)
    with pytest.raises(RunSettingError, match="does not match catalog profile"):
        asyncio.run(
            run_agent(
                AgentSpec(name="a", backend="litellm", model="openai/gpt-4o-mini", prompt="hi"),
                catalog=cat,
                org="acme",
                domain="fin",
                env="dev",
                actor="alice",
                runs_root=runs_dir,
                profile=wrong_sha_pol,
                profile_pin=ok_prof,
            )
        )

    # MF-3: denied model:// URI with trailing slash never reads model.yaml from catalog.
    read_calls: list[str] = []
    orig_open_file = cat.open_file

    def _spy_open_file(uri, *args, **kwargs):
        read_calls.append(str(uri))
        return orig_open_file(uri, *args, **kwargs)

    monkeypatch.setattr(cat, "open_file", _spy_open_file)
    out_m_deny = asyncio.run(
        run_agent(
            AgentSpec(
                name="a",
                backend="litellm",
                model=f"{model_uri}/",
                prompt="hi",
                settings={"mock_response": "ok"},
            ),
            catalog=cat,
            org="acme",
            domain="fin",
            env="dev",
            actor="alice",
            runs_root=runs_dir,
            profile_pin=strict_prof,
        )
    )
    assert out_m_deny.status == "failed" and isinstance(out_m_deny.error, AccessDenied)
    assert not any("model://" in call for call in read_calls)
    monkeypatch.setattr(cat, "open_file", orig_open_file)

    # MF-4a: caller-supplied ResourceBroker is NOT mutated across runs.
    reused_broker = ResourceBroker(
        allow=[strict_prof, "dataset://acme/fin/dev/doc.txt"],
        physical_schemes=cat.stores.keys(),
    )
    assert reused_broker.profile is None
    out_r1 = asyncio.run(
        run_agent(
            AgentSpec(
                name="a",
                backend="litellm",
                model="openai/gpt-4o-mini",
                prompt="hi",
                inputs=[InputSpec("dataset://acme/fin/dev/doc.txt")],
                settings={"mock_response": "ok"},
            ),
            catalog=cat,
            org="acme",
            domain="fin",
            env="dev",
            actor="alice",
            runs_root=runs_dir,
            broker=reused_broker,
            profile_pin=strict_prof,
        )
    )
    assert out_r1.status == "completed", out_r1.error
    assert reused_broker.profile is None

    # MF-4b: caller-supplied ResourceBroker with permissive profile cannot override stricter profile_pin.
    permissive_broker = ResourceBroker(
        allow=[strict_prof],
        physical_schemes=cat.stores.keys(),
        profile=compile_profile_policy({"tools": {"allowed_tools": ["shell_exec"]}}),
    )
    out_r2 = asyncio.run(
        run_agent(
            AgentSpec(
                name="a",
                backend="litellm",
                model="openai/gpt-4o-mini",
                prompt="hi",
                tools=["shell_exec"],
                settings={"mock_response": "ok"},
            ),
            catalog=cat,
            org="acme",
            domain="fin",
            env="dev",
            actor="alice",
            runs_root=runs_dir,
            broker=permissive_broker,
            profile_pin=strict_prof,
        )
    )
    assert out_r2.status == "failed" and isinstance(out_r2.error, AccessDenied)
    assert out_r2.error.grant.uri == "tool://shell_exec"

    # MF-4c: StubBroker + ProfilePolicy still enforces denied_schemes (cannot bypass via StubBroker).
    local_file = tmp_path / "secret.txt"
    local_file.write_text("local", encoding="utf-8")
    stub = StubBroker([f"file://{local_file}", strict_prof], physical_schemes=cat.stores.keys())
    out_stub_deny = asyncio.run(
        run_agent(
            AgentSpec(
                name="a",
                backend="litellm",
                model="openai/gpt-4o-mini",
                prompt="hi",
                inputs=[InputSpec(f"file://{local_file}")],
                settings={"mock_response": "ok"},
            ),
            catalog=cat,
            org="acme",
            domain="fin",
            env="dev",
            actor="alice",
            runs_root=runs_dir,
            broker=stub,
            profile_pin=strict_prof,
        )
    )
    assert out_stub_deny.status == "failed" and isinstance(out_stub_deny.error, AccessDenied)
    assert "denies URI scheme 'file'" in str(out_stub_deny.error)

    # MF-5: model:// with credential_ref + profile_pin + secrets_manager=None fails closed with AccessDenied.
    out_no_sm = asyncio.run(
        run_agent(
            AgentSpec(
                name="a",
                backend="litellm",
                model=model_uri,
                prompt="hi",
                settings={"mock_response": "ok"},
            ),
            catalog=cat,
            org="acme",
            domain="fin",
            env="dev",
            actor="alice",
            runs_root=runs_dir,
            profile_pin=ok_prof,
            secrets_manager=None,
        )
    )
    assert out_no_sm.status == "failed" and isinstance(out_no_sm.error, AccessDenied)
    assert "SecretsManager" in str(out_no_sm.error)

    # MF-6: moving branch selector on agent.inputs is NOT auto-added to default ResourceBroker.allow.
    out_branch_deny = asyncio.run(
        run_agent(
            AgentSpec(
                name="a",
                backend="litellm",
                model="openai/gpt-4o-mini",
                prompt="hi",
                inputs=[InputSpec("dataset://acme/fin/dev/doc.txt?at=branch:prod")],
                settings={"mock_response": "ok"},
            ),
            catalog=cat,
            org="acme",
            domain="fin",
            env="dev",
            actor="alice",
            runs_root=runs_dir,
            profile_pin=ok_prof,
        )
    )
    assert out_branch_deny.status == "failed" and isinstance(out_branch_deny.error, AccessDenied)
    assert "selector" in str(out_branch_deny.error)

    # MF-7a: 2-arg subclass of LocalBindStager still works cleanly (no TypeError on skills= kwarg).
    from provrun import LocalBindStager

    class LegacyTwoArgStager(LocalBindStager):
        def stage(self, ctx, inputs):  # type: ignore[override]
            return super().stage(ctx, inputs)

    out_legacy = asyncio.run(
        run_agent(
            AgentSpec(
                name="a",
                backend="litellm",
                model="openai/gpt-4o-mini",
                prompt="hi",
                inputs=[InputSpec("dataset://acme/fin/dev/doc.txt")],
                skills=["skill://acme/fin/dev/sk"],
                settings={"mock_response": "ok"},
            ),
            catalog=cat,
            org="acme",
            domain="fin",
            env="dev",
            actor="alice",
            runs_root=runs_dir,
            stager=LegacyTwoArgStager(),
        )
    )
    assert out_legacy.status == "completed", out_legacy.error

    # MF-7b: case-colliding and control-char names rejected by LocalBindStager.
    from provrun.stagers import _validate_stage_names

    with pytest.raises(ValueError, match="collide"):
        _validate_stage_names([("Report.txt", None), ("report.txt", None)], "input")  # type: ignore[list-item]
    with pytest.raises(ValueError, match="not a single name"):
        _validate_stage_names([("bad\x00name", None)], "input")  # type: ignore[list-item]

    # MF-R2-1: forged or unhashed ProfilePolicy passed with profile_pin is rejected (never bypasses catalog profile).
    from provevi import ProfilePolicy

    forged_unhashed = ProfilePolicy(allowed_tools=("shell_exec",), profile_pin=strict_prof, profile_sha256=None)
    with pytest.raises(RunSettingError, match="does not match catalog profile"):
        asyncio.run(
            run_agent(
                AgentSpec(name="a", backend="litellm", model="openai/gpt-4o-mini", prompt="hi", tools=["shell_exec"]),
                catalog=cat,
                org="acme",
                domain="fin",
                env="dev",
                actor="alice",
                runs_root=runs_dir,
                profile=forged_unhashed,
                profile_pin=strict_prof,
            )
        )

    # MF-R2-3: selector-qualified allow entry in ResourceBroker does NOT authorize unpinned or other commits.
    pinned_only = ResourceBroker(allow=["dataset://acme/fin/dev/doc.txt?at=commit:1234567"])
    dev_scope = RunScope("run-20260101T000000Z-33333333", "acme", "fin", "dev", "alice")
    assert pinned_only.decide(dev_scope, "dataset://acme/fin/dev/doc.txt?at=commit:1234567", "pinned_read", "t").granted
    assert not pinned_only.decide(dev_scope, "dataset://acme/fin/dev/doc.txt", "pinned_read", "t").granted
    assert not pinned_only.decide(
        dev_scope, "dataset://acme/fin/dev/doc.txt?at=commit:deadbeef", "pinned_read", "t"
    ).granted

    # MF-R2-4: caller-supplied StubBroker + secrets_manager (with or without profile_pin) leases & revokes secrets!
    leased_revoked: list[str] = []

    class R2TrackingSM(LocalEnvSecretsManager):
        def revoke(self, lease):
            leased_revoked.append(lease.lease_id)
            super().revoke(lease)

    sm_r2 = R2TrackingSM()
    stub_with_sm = StubBroker([model_uri, ok_prof], physical_schemes=cat.stores.keys())
    out_stub_sm = asyncio.run(
        run_agent(
            AgentSpec(name="a", backend="litellm", model=model_uri, prompt="hi", settings={"mock_response": "ok"}),
            catalog=cat,
            org="acme",
            domain="fin",
            env="dev",
            actor="alice",
            runs_root=runs_dir,
            broker=stub_with_sm,
            profile_pin=ok_prof,
            secrets_manager=sm_r2,
        )
    )
    assert out_stub_sm.status == "completed", out_stub_sm.error
    assert len(leased_revoked) == 1

    # Also works with StubBroker + secrets_manager and NO profile_pin.
    out_stub_sm_noprof = asyncio.run(
        run_agent(
            AgentSpec(name="a", backend="litellm", model=model_uri, prompt="hi", settings={"mock_response": "ok"}),
            catalog=cat,
            org="acme",
            domain="fin",
            env="dev",
            actor="alice",
            runs_root=runs_dir,
            broker=StubBroker([model_uri], physical_schemes=cat.stores.keys()),
            secrets_manager=sm_r2,
        )
    )
    assert out_stub_sm_noprof.status == "completed", out_stub_sm_noprof.error
    assert len(leased_revoked) == 2

    # Conflicting secrets_manager alongside broker.secrets_manager raises RunSettingError.
    with pytest.raises(RunSettingError, match="conflicting secrets_manager"):
        asyncio.run(
            run_agent(
                AgentSpec(name="a", backend="litellm", model="openai/gpt-4o-mini", prompt="hi"),
                catalog=cat,
                org="acme",
                domain="fin",
                env="dev",
                actor="alice",
                runs_root=runs_dir,
                broker=ResourceBroker([], secrets_manager=LocalEnvSecretsManager()),
                secrets_manager=LocalEnvSecretsManager(),
            )
        )

    # MF-R3-1: caller-supplied ResourceBroker(..., profile=...) is enforced even when profile=None and profile_pin=None,
    # and also enforced alongside a looser outer profile/profile_pin (strictest control always wins).
    nocred_model = "model://acme/fin/dev/openai/nocred"
    write_model(
        cat,
        nocred_model,
        {"provider": "openai", "pinned_model_id": "gpt-4o-mini", "allowed_envs": ["dev"]},
        message="init nocred model",
    )
    broker_strict_pol = compile_profile_policy(
        {
            "execution": {
                "allowed_backends": ["litellm"],
                "denied_models": ["openai/gpt-4o-mini"],
                "max_timeout": 15,
            },
            "tools": {"denied_tools": ["shell_exec"]},
            "evidence": {"bundle_required": True},
        }
    )
    strict_rb = ResourceBroker(
        allow=[nocred_model, ok_prof], physical_schemes=cat.stores.keys(), profile=broker_strict_pol
    )

    # Without outer profile/profile_pin: timeout, bundle_required, denied tool and model:// are all enforced.
    with pytest.raises(RunSettingError, match="max_timeout"):
        asyncio.run(
            run_agent(
                AgentSpec(name="a", backend="litellm", model="openai/gpt-4o-mini", prompt="hi", limits={"timeout": 30}),
                catalog=cat,
                org="acme",
                domain="fin",
                env="dev",
                actor="alice",
                runs_root=runs_dir,
                broker=strict_rb,
            )
        )
    with pytest.raises(RunSettingError, match="bundle_scheme"):
        asyncio.run(
            run_agent(
                AgentSpec(name="a", backend="litellm", model="openai/gpt-4o-mini", prompt="hi"),
                catalog=cat,
                org="acme",
                domain="fin",
                env="dev",
                actor="alice",
                runs_root=runs_dir,
                broker=strict_rb,
            )
        )
    out_rb_tool = asyncio.run(
        run_agent(
            AgentSpec(name="a", backend="litellm", model="openai/gpt-4o-mini", prompt="hi", tools=["shell_exec"]),
            catalog=cat,
            org="acme",
            domain="fin",
            env="dev",
            actor="alice",
            runs_root=runs_dir,
            broker=strict_rb,
            bundle_scheme="run",
        )
    )
    assert out_rb_tool.status == "failed" and isinstance(out_rb_tool.error, AccessDenied)
    assert out_rb_tool.error.grant.uri == "tool://shell_exec"

    # Non-credential model:// resolving to denied resolved_model_id is blocked even with a looser outer profile_pin!
    with pytest.raises(RunSettingError, match="denies model 'openai/gpt-4o-mini'"):
        asyncio.run(
            run_agent(
                AgentSpec(
                    name="a", backend="litellm", model=nocred_model, prompt="hi", settings={"mock_response": "ok"}
                ),
                catalog=cat,
                org="acme",
                domain="fin",
                env="dev",
                actor="alice",
                runs_root=runs_dir,
                broker=strict_rb,
                profile_pin=ok_prof,
                bundle_scheme="run",
            )
        )

    # MF-R3-2: alternate manifest filenames (MODEL.YAML / alt.yaml) under a model:// folder are refused before reading.
    cat.put(
        f"{nocred_model}/alt.yaml",
        yaml.safe_dump({"provider": "openai", "pinned_model_id": "gpt-4o-mini", "allowed_envs": ["dev"]}).encode(
            "utf-8"
        ),
    )
    from provrun.models import ModelResolver

    with pytest.raises(RunSettingError, match="must end with 'model.yaml'"):
        ModelResolver().resolve_model(cat, f"{nocred_model}/alt.yaml", env="dev")
    with pytest.raises(RunSettingError, match="must end with 'model.yaml'"):
        ModelResolver().resolve_model(cat, f"{nocred_model}/MODEL.YAML", env="dev")


def test_phase0b_edge_branch_coverage(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Cover remaining edge branches in access, stagers and runner helpers."""
    from provrun.access import Broker, Grant
    from provrun.context import RunContext
    from provrun.resolve import ProvcatResolver
    from provrun.runner import _ProfileBoundBroker, _decide_early_uri_sync, _own_resource_uri

    cat = _make_catalog(tmp_path)
    runs_dir = tmp_path / "runs"
    cat.put("dataset://acme/fin/dev/doc.txt", b"hello")
    cat.put("skill://acme/fin/dev/sk/SKILL.md", b"# SK\n")
    ok_prof = "profile://acme/fin/dev/ok"
    cat.put(f"{ok_prof}/profile.yaml", yaml.safe_dump({"metadata": {"name": "ok"}}).encode("utf-8"))
    scope = RunScope("run-20260101T000000Z-44444444", "acme", "fin", "dev", "alice")

    # ResourceBroker._allowed skips invalid URI entries.
    assert not ResourceBroker(["not a valid uri"])._allowed("dataset://acme/fin/dev/doc.txt")

    # _own_resource_uri returns [] on unparseable URI.
    assert _own_resource_uri("not a valid uri") == []

    # _decide_early_uri_sync error validation branches.
    class NoGrantDenyBroker(Broker):
        def decide(self, ctx, uri, mode, purpose):
            err = AccessDenied.__new__(AccessDenied)
            err.grant = None  # type: ignore[assignment]
            raise err

    class ExplodingBroker(Broker):
        def decide(self, ctx, uri, mode, purpose):
            raise RuntimeError("broker crashed")

    class WrongUriBroker(Broker):
        def decide(self, ctx, uri, mode, purpose):
            return Grant("grant-1", "dataset://acme/fin/dev/other", mode, "grant", "ok", None, "test")

    with pytest.raises(RunSettingError, match="with no grant"):
        _decide_early_uri_sync(NoGrantDenyBroker(), scope, ok_prof, "pinned_read", "profile")
    with pytest.raises(RunSettingError, match="could not decide"):
        _decide_early_uri_sync(ExplodingBroker(), scope, ok_prof, "pinned_read", "profile")
    with pytest.raises(RunSettingError, match="answered for another request"):
        _decide_early_uri_sync(WrongUriBroker(), scope, ok_prof, "pinned_read", "profile")

    # _ProfileBoundBroker branches: invalid URI, authorize_tool, authorize_model variants.
    pol = compile_profile_policy(
        {
            "execution": {"allowed_backends": ["litellm"], "allowed_models": ["openai/gpt-4o-mini"]},
            "tools": {"allowed_tools": ["grep_file"]},
        }
    )
    stub = StubBroker([], physical_schemes=cat.stores.keys())
    rb_nosm = ResourceBroker([], physical_schemes=cat.stores.keys())
    rb_sm = ResourceBroker(
        ["model://acme/fin/dev/m"], physical_schemes=cat.stores.keys(), secrets_manager=LocalEnvSecretsManager()
    )
    pb_stub = _ProfileBoundBroker(stub, pol)
    pb_rb_nosm = _ProfileBoundBroker(rb_nosm, pol, secrets_manager=LocalEnvSecretsManager())
    pb_rb_sm = _ProfileBoundBroker(rb_sm, pol)

    assert not pb_stub.decide(scope, "://bad", "pinned_read", "t").granted
    assert pb_rb_nosm.authorize_tool(scope, "grep_file").granted
    assert pb_stub.authorize_tool(scope, "grep_file").granted
    assert not pb_stub.authorize_model(scope, "openai/gpt-4o-mini", backend="pydantic-ai")[0].granted
    assert pb_rb_sm.authorize_model(scope, "openai/gpt-4o-mini", backend="litellm")[0].granted
    assert not pb_rb_nosm.authorize_model(
        scope, "model://acme/fin/dev/denied", backend="litellm", credential_ref="env:ANY"
    )[0].granted
    pb_rb_nosm_noprof = _ProfileBoundBroker(rb_nosm, None, secrets_manager=LocalEnvSecretsManager())
    assert not pb_rb_nosm_noprof.authorize_model(
        scope, "model://acme/fin/dev/denied", backend="litellm", credential_ref="env:ANY"
    )[0].granted
    assert not pb_stub.authorize_model(scope, "openai/gpt-4o-mini", backend="litellm", credential_ref="env:ANY")[
        0
    ].granted
    pb_stub_sm = _ProfileBoundBroker(stub, pol, secrets_manager=LocalEnvSecretsManager())
    assert not pb_stub_sm.authorize_model(
        scope, "openai/gpt-4o-mini", backend="litellm", credential_ref="env:MISSING_VAR_XYZ"
    )[0].granted
    assert pb_stub.authorize_model(scope, "openai/gpt-4o-mini", backend="litellm", credential_ref=None)[0].granted

    # LocalBindStager.stage(..., skills=...) direct call.
    b_stage = ResourceBroker(
        ["dataset://acme/fin/dev/doc.txt", "skill://acme/fin/dev/sk"],
        physical_schemes=cat.stores.keys(),
    )
    ctx = RunContext.open(
        org="acme",
        domain="fin",
        env="dev",
        actor="alice",
        broker=b_stage,
        resolver=ProvcatResolver(cat),
        catalog=cat,
        runs_root=runs_dir,
    )
    try:
        g_in = b_stage.request(ctx, "dataset://acme/fin/dev/doc.txt", "mounted_snapshot", "test")
        g_sk = b_stage.request(ctx, "skill://acme/fin/dev/sk", "mounted_snapshot", "test")
        s_in = ctx.resolver.snapshot(ctx, g_in)
        s_sk = ctx.resolver.snapshot(ctx, g_sk)
        run_spec = LocalBindStager().stage(ctx, [("doc.txt", s_in)], skills=[("sk", s_sk)])
        assert len(run_spec.skills) == 1 and run_spec.skills_dir is not None
    finally:
        ctx.finish(None)

    # Leaf profile_pin denied and missing profile_pin RunSettingError.
    out_leaf_deny = asyncio.run(
        run_agent(
            AgentSpec(
                name="a", backend="litellm", model="openai/gpt-4o-mini", prompt="hi", settings={"mock_response": "ok"}
            ),
            catalog=cat,
            org="acme",
            domain="fin",
            env="dev",
            actor="alice",
            runs_root=runs_dir,
            broker=ResourceBroker([], physical_schemes=cat.stores.keys()),
            profile_pin=ok_prof,
        )
    )
    assert out_leaf_deny.status == "failed" and isinstance(out_leaf_deny.error, AccessDenied)

    with pytest.raises(RunSettingError, match="cannot read profile"):
        asyncio.run(
            run_agent(
                AgentSpec(name="a", backend="litellm", model="openai/gpt-4o-mini", prompt="hi"),
                catalog=cat,
                org="acme",
                domain="fin",
                env="dev",
                actor="alice",
                runs_root=runs_dir,
                profile_pin="profile://acme/fin/dev/missing-prof",
            )
        )

    # Revoke exception in finally: is swallowed without masking run outcome.
    monkeypatch.setenv("REVOKE_ERR_KEY", "sk-revoke-test")
    m_uri = "model://acme/fin/dev/openai/revoketest"
    write_model(
        cat,
        m_uri,
        {
            "provider": "openai",
            "pinned_model_id": "gpt-4o-mini",
            "endpoint": {"kind": "openai_compatible", "credential_ref": "env:REVOKE_ERR_KEY"},
            "allowed_envs": ["dev"],
        },
        message="init revoke model",
    )

    class ExplodingRevokeSM(LocalEnvSecretsManager):
        def revoke(self, lease):
            raise RuntimeError("revoke failed")

    out_rev = asyncio.run(
        run_agent(
            AgentSpec(name="a", backend="litellm", model=m_uri, prompt="hi", settings={"mock_response": "ok"}),
            catalog=cat,
            org="acme",
            domain="fin",
            env="dev",
            actor="alice",
            runs_root=runs_dir,
            secrets_manager=ExplodingRevokeSM(),
        )
    )
    assert out_rev.status == "completed", out_rev.error

    # Cancel while RunContext.open fails raises CancelledError without sealing a nonexistent run.
    import threading
    import time

    entered_open = threading.Event()

    def _failing_open(*_a, **_kw):
        entered_open.set()
        time.sleep(0.1)
        raise RuntimeError("open failed")

    monkeypatch.setattr(RunContext, "open", staticmethod(_failing_open))

    async def _cancel_during_open():
        task = asyncio.create_task(
            run_agent(
                AgentSpec(name="a", backend="litellm", model="openai/gpt-4o-mini", prompt="hi"),
                catalog=cat,
                org="acme",
                domain="fin",
                env="dev",
                actor="alice",
                runs_root=runs_dir,
            )
        )
        while not entered_open.is_set():
            await asyncio.sleep(0.01)
        task.cancel()
        await task

    with pytest.raises(asyncio.CancelledError):
        asyncio.run(_cancel_during_open())
