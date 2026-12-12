"""Phase A runtime & security hardening tests for provrun."""

from __future__ import annotations

import asyncio
import json
import os
import sys
import types
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest

from provcat import Catalog, YamlConfig
import yaml
from provevi import (
    AppManifest,
    Experiment,
    ProfilePolicy,
    ProjectManifest,
    SqliteStore,
    write_app,
    write_experiment,
    write_profile,
    write_project,
)
from provrun import (
    AgentSpec,
    DagRunExecutor,
    ExecutionHandle,
    SqliteExecutionStore,
    LocalEnvSecretsManager,
    LocalProcessOrchestrator,
    ResourceBroker,
    RunSettingError,
    RuntimeConfig,
    SecretError,
    SecretLease,
    SweepSpec,
    build_worker_env,
    read_events,
    run_agent,
    worker_secrets_manager,
    write_model,
)
from provrun.access import RunScope
from provrun.spec import RunSpec
from provrun.backends.litellm import _leased_api_key
from provrun.backends.pydantic_ai import _infer_model_with_env
from provrun.runner import _ProfileBoundBroker


def _make_catalog(tmp_path: Path) -> Catalog:
    """Create a commit-capable rooted FileStore catalog covering all standard schemes."""
    root = tmp_path / "store"
    root.mkdir(parents=True, exist_ok=True)
    schemes: dict[str, Any] = {
        "data": {
            "parts": ["org", "domain", "env"],
            "rest": "path",
            "target": "local:///data/{org}/{domain}/{env}/{path}",
        },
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
        "agent": {
            "parts": ["org", "domain", "env"],
            "rest": "path",
            "target": "local:///agents/{org}/{domain}/{env}/{path}",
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
        "experiment": {
            "parts": ["org", "domain", "env", "project", "name"],
            "rest": "path",
            "target": "local:///experiments/{org}/{domain}/{env}/{project}/{name}/{path}",
        },
        "run": {
            "parts": ["org", "domain", "env"],
            "rest": "path",
            "target": "local:///runs/{org}/{domain}/{env}/{path}",
        },
        "mcp": {
            "parts": ["org", "domain", "env", "name"],
            "rest": "path",
            "target": "local:///mcp/{org}/{domain}/{env}/{name}/{path}",
        },
    }
    cfg = {
        "stores": {"local": {"driver": "file", "root": str(root)}},
        "schemes": schemes,
        "cache": {"root": str(tmp_path / "cache")},
    }
    cfg_path = tmp_path / "provcat.yaml"
    cfg_path.write_text(yaml.safe_dump(cfg, sort_keys=False), encoding="utf-8")
    return Catalog.open(YamlConfig(cfg_path, writable=True))


def _seed_project_exp_profile(
    cat: Catalog,
    *,
    env: str = "dev",
    profile_doc: dict[str, Any] | None = None,
) -> tuple[str, str, str, str]:
    """Seed a project, default experiment, canary experiment, and committed profile."""
    proj_uri = f"project://acme/fin/{env}/nav"
    exp_default = f"experiment://acme/fin/{env}/nav/default"
    exp_canary = f"experiment://acme/fin/{env}/nav/canary"
    prof_uri = f"profile://acme/fin/{env}/nav-profile"

    write_project(
        cat,
        proj_uri,
        ProjectManifest(
            kind="agent",
            description="Navigator project",
            owner="alice@acme.example",
            default_experiment=exp_default,
            experiments=(exp_default, exp_canary),
        ),
    )
    for e_uri in (exp_default, exp_canary):
        write_experiment(
            cat,
            e_uri,
            Experiment(kind="agent-eval", description="Nav exp", project=proj_uri),
            "seed exp",
        )
    prof_pin, _ = write_profile(
        cat,
        prof_uri,
        profile_doc
        or {
            "metadata": {"name": "Nav Profile"},
            "surfaces": {"allowed_surface_types": ["react_app", "cli"]},
            "access": {"allowed_mcp_servers": ["github", f"mcp://acme/fin/{env}/billing"]},
        },
        message="seed profile",
    )
    return proj_uri, exp_default, exp_canary, prof_pin


def test_run_spec_repr_hides_leased_env_and_backends_consume_leases(tmp_path: Path) -> None:
    """RunSpec.env is excluded from repr; LiteLLM and PydanticAI consume leased keys without leaking."""
    # 1. RunSpec.__repr__ excludes env secret values
    spec = RunSpec(
        run_id="run-20260101T000000Z-11111111",
        inputs=[],
        input_dir=tmp_path,
        output_dir=tmp_path,
        scratch_dir=tmp_path,
        env={"OPENAI_API_KEY": "sk-super-secret-value"},
    )
    assert "sk-super-secret-value" not in repr(spec)
    assert "OPENAI_API_KEY" not in repr(spec)

    # 2. _leased_api_key provider mapping + single-key fallback + empty env
    assert _leased_api_key("openai/gpt-4o-mini", {}) is None
    assert _leased_api_key("openai/gpt-4o-mini", {"OPENAI_API_KEY": "k-oa"}) == "k-oa"
    assert _leased_api_key("anthropic/claude-sonnet-4", {"ANTHROPIC_API_KEY": "k-an"}) == "k-an"
    assert _leased_api_key("gemini/gemini-2.5-pro", {"GOOGLE_API_KEY": "k-go"}) == "k-go"
    assert _leased_api_key("gemini/gemini-2.5-pro", {"GEMINI_API_KEY": "k-ge"}) == "k-ge"
    assert _leased_api_key("groq/llama-3", {"GROQ_API_KEY": "k-gr"}) == "k-gr"
    assert _leased_api_key("mistral/mistral-large", {"MISTRAL_API_KEY": "k-mi"}) == "k-mi"
    assert _leased_api_key("deepseek/deepseek-chat", {"DEEPSEEK_API_KEY": "k-ds"}) == "k-ds"
    assert _leased_api_key("cohere/command-r", {"COHERE_API_KEY": "k-co"}) == "k-co"
    assert _leased_api_key("xai/grok-2", {"XAI_API_KEY": "k-xa"}) == "k-xa"
    assert _leased_api_key("custom/local-model", {"CUSTOM_KEY": "k-single"}) == "k-single"
    assert _leased_api_key("custom/local-model", {"K1": "a", "K2": "b"}) is None

    # 3. LiteLLMBackend delivers leased api_key in both non-stream and stream modes without logging it
    captured_calls: list[dict[str, Any]] = []

    async def _fake_acompletion(**kwargs: Any) -> Any:
        captured_calls.append(dict(kwargs))
        if kwargs.get("stream"):

            async def _gen():
                yield types.SimpleNamespace(
                    choices=[types.SimpleNamespace(delta=types.SimpleNamespace(content="streamed ok"))],
                    usage=None,
                )
                yield types.SimpleNamespace(
                    choices=[],
                    usage=types.SimpleNamespace(prompt_tokens=3, completion_tokens=2),
                )

            return _gen()
        return types.SimpleNamespace(
            choices=[types.SimpleNamespace(message=types.SimpleNamespace(content="plain ok"))],
            usage=types.SimpleNamespace(prompt_tokens=4, completion_tokens=2),
        )

    fake_litellm = types.SimpleNamespace(acompletion=_fake_acompletion)

    cat = _make_catalog(tmp_path)
    proj_uri, exp_default, _, prof_pin = _seed_project_exp_profile(cat)
    model_uri = "model://acme/fin/dev/openai/gpt-4o-mini"
    model_pin, _ = write_model(
        cat,
        model_uri,
        {
            "provider": "openai",
            "pinned_model_id": "gpt-4o-mini-2024-07-18",
            "backend": "litellm",
            "endpoint": {"kind": "direct", "credential_ref": "env:OPENAI_API_KEY"},
        },
        message="seed model",
    )
    sm = LocalEnvSecretsManager({"OPENAI_API_KEY": "sk-leased-never-in-evidence"})

    with patch.dict(sys.modules, {"litellm": fake_litellm}):
        for do_stream in (False, True):
            out = asyncio.run(
                run_agent(
                    AgentSpec(
                        name="leased-agent",
                        backend="litellm",
                        model=model_pin,
                        prompt="hello",
                        stream=do_stream,
                    ),
                    catalog=cat,
                    org="acme",
                    domain="fin",
                    env="dev",
                    actor="alice",
                    runs_root=tmp_path / "runs",
                    project=proj_uri,
                    experiment=exp_default,
                    profile_pin=prof_pin,
                    secrets_manager=sm,
                    surface="cli",
                )
            )
            assert out.status == "completed", out.error
            assert out.folder is not None
            for fpath in out.folder.rglob("*"):
                if fpath.is_file():
                    assert "sk-leased-never-in-evidence" not in fpath.read_text(encoding="utf-8", errors="replace")

    assert len(captured_calls) == 2
    assert captured_calls[0]["api_key"] == "sk-leased-never-in-evidence"
    assert captured_calls[1]["api_key"] == "sk-leased-never-in-evidence"

    # Also check LiteLLMBackend via run_agent when run.env has no leased key -> api_key omitted
    captured_calls.clear()
    with patch.dict(sys.modules, {"litellm": fake_litellm}):
        out_nokey = asyncio.run(
            run_agent(
                AgentSpec(name="a", backend="litellm", model="openai/gpt-4o-mini", prompt="hi"),
                catalog=cat,
                org="acme",
                domain="fin",
                env="dev",
                actor="alice",
                runs_root=tmp_path / "runs",
                project=proj_uri,
                experiment=exp_default,
            )
        )
    assert out_nokey.status == "completed", out_nokey.error
    assert "api_key" not in captured_calls[0]

    # 4. _infer_model_with_env & PydanticAIBackend overlay/restore os.environ safely
    seen_env: dict[str, str | None] = {}
    with patch.dict(os.environ, {"EXISTING_K": "orig-val"}, clear=False):
        os.environ.pop("NEW_LEASED_K", None)

        def _fake_infer(model_name: str) -> str:
            seen_env["EXISTING_K"] = os.environ.get("EXISTING_K")
            seen_env["NEW_LEASED_K"] = os.environ.get("NEW_LEASED_K")
            return f"inferred:{model_name}"

        res = _infer_model_with_env(_fake_infer, "openai:gpt-4o-mini", {"EXISTING_K": "over", "NEW_LEASED_K": "new"})
        assert res == "inferred:openai:gpt-4o-mini"
        assert seen_env == {"EXISTING_K": "over", "NEW_LEASED_K": "new"}
        assert os.environ["EXISTING_K"] == "orig-val"
        assert "NEW_LEASED_K" not in os.environ

        # Empty env short-circuit
        assert _infer_model_with_env(_fake_infer, "openai:gpt-4o-mini", {}) == "inferred:openai:gpt-4o-mini"

        # Exception during infer_model still restores os.environ
        def _boom(_model_name: str) -> str:
            raise RuntimeError("boom")

        with pytest.raises(RuntimeError, match="boom"):
            _infer_model_with_env(_boom, "openai:gpt-4o-mini", {"EXISTING_K": "temp", "NEW_LEASED_K": "temp2"})
        assert os.environ["EXISTING_K"] == "orig-val"
        assert "NEW_LEASED_K" not in os.environ

    # Full PydanticAIBackend.execute with leased run.env (verifying env restored before await pa.run)
    from pydantic_ai.models.test import TestModel

    infer_saw_key: list[str | None] = []
    run_saw_key: list[str | None] = []

    class _EnvCheckTestModel(TestModel):
        async def request(self, *args: Any, **kwargs: Any) -> Any:
            run_saw_key.append(os.environ.get("PROVRUN_TEST_PA_KEY"))
            return await super().request(*args, **kwargs)

    def _fake_infer_pa(model_name: str) -> Any:
        infer_saw_key.append(os.environ.get("PROVRUN_TEST_PA_KEY"))
        return _EnvCheckTestModel(call_tools=[], custom_output_text="pa ok")

    os.environ.pop("PROVRUN_TEST_PA_KEY", None)
    pa_model_pin, _ = write_model(
        cat,
        "model://acme/fin/dev/openai/pa-gpt4o",
        {
            "provider": "openai",
            "pinned_model_id": "gpt-4o-mini-2024-07-18",
            "backend": "pydantic-ai",
            "endpoint": {"kind": "direct", "credential_ref": "env:PROVRUN_TEST_PA_KEY"},
        },
        message="seed pa model",
    )
    pa_sm = LocalEnvSecretsManager({"PROVRUN_TEST_PA_KEY": "sk-pa-leased"})
    with patch("pydantic_ai.models.infer_model", side_effect=_fake_infer_pa):
        out_pa = asyncio.run(
            run_agent(
                AgentSpec(name="pa", backend="pydantic-ai", model=pa_model_pin, prompt="hi"),
                catalog=cat,
                org="acme",
                domain="fin",
                env="dev",
                actor="alice",
                runs_root=tmp_path / "runs",
                project=proj_uri,
                experiment=exp_default,
                profile_pin=prof_pin,
                secrets_manager=pa_sm,
                surface="cli",
            )
        )
    assert out_pa.status == "completed", out_pa.error
    assert infer_saw_key[0] == "sk-pa-leased"
    assert all(k is None for k in infer_saw_key[1:])
    assert run_saw_key == [None]
    assert "PROVRUN_TEST_PA_KEY" not in os.environ


def test_app_runtime_invariants_and_surface_in_runner(tmp_path: Path) -> None:
    """Runner enforces app status, surface, profile_pin inheritance/mismatch, strict pin, and experiment allowlist."""
    cat = _make_catalog(tmp_path)
    proj_uri, exp_default, exp_canary, prof_pin = _seed_project_exp_profile(cat, env="dev")
    other_exp = "experiment://acme/fin/dev/nav/unlinked"
    write_experiment(cat, other_exp, Experiment(kind="agent-eval", description="Other", project=proj_uri), "seed")
    other_prof_pin, _ = write_profile(
        cat, "profile://acme/fin/dev/other", {"metadata": {"name": "Other"}}, message="seed"
    )

    # Active app with profile_pin and surfaces=("react_app", "cli", "slack_bot") where profile only allows react_app/cli
    active_app = "app://acme/fin/dev/nav/web"
    write_app(
        cat,
        active_app,
        AppManifest(
            name="Nav Web",
            description="Active web app",
            owner="alice@acme.example",
            status="active",
            surfaces=("react_app", "cli", "slack_bot"),
            default_experiment=exp_default,
            canary_experiments=(exp_canary,),
            experiments=(exp_default,),
            profile_uri="profile://acme/fin/dev/nav-profile",
            profile_pin=prof_pin,
        ),
    )

    spec = AgentSpec(
        name="nav-agent", backend="litellm", model="openai/gpt-4o-mini", prompt="hi", settings={"mock_response": "ok"}
    )
    runs_dir = tmp_path / "runs"

    # 1. Valid surface + inherited profile_pin + canary experiment succeeds and stamps surface + profile_pin
    out_ok = asyncio.run(
        run_agent(
            spec,
            catalog=cat,
            org="acme",
            domain="fin",
            env="dev",
            actor="alice",
            runs_root=runs_dir,
            app=active_app,
            experiment=exp_canary,
            surface="cli",
        )
    )
    assert out_ok.status == "completed", out_ok.error
    assert out_ok.folder is not None
    events = read_events(out_ok.folder / "evidence")
    created = next(ev for ev in events if ev.type == "run_created").data
    assert created["surface"] == "cli"
    assert created["profile_pin"] == prof_pin

    # 2. Blank surface rejected
    with pytest.raises(RunSettingError, match="non-empty string"):
        asyncio.run(
            run_agent(
                spec, catalog=cat, org="acme", domain="fin", env="dev", actor="alice", runs_root=runs_dir, surface="  "
            )
        )

    # 2b. Omitting surface when app.surfaces is non-empty is rejected (MF-5)
    with pytest.raises(RunSettingError, match="pass an explicit surface"):
        asyncio.run(
            run_agent(
                spec,
                catalog=cat,
                org="acme",
                domain="fin",
                env="dev",
                actor="alice",
                runs_root=runs_dir,
                app=active_app,
            )
        )

    # 2c. Profile with external_facing_allowed=False rejects external_facing=True (MF-5)
    no_ext_pin, _ = write_profile(
        cat,
        "profile://acme/fin/dev/no-ext",
        {"surfaces": {"allowed_surface_types": ["react_app"], "external_facing_allowed": False}},
        message="seed no-ext",
    )
    with pytest.raises(RunSettingError, match="forbids external-facing"):
        asyncio.run(
            run_agent(
                spec,
                catalog=cat,
                org="acme",
                domain="fin",
                env="dev",
                actor="alice",
                runs_root=runs_dir,
                project=proj_uri,
                experiment=exp_default,
                profile_pin=no_ext_pin,
                surface="react_app",
                external_facing=True,
            )
        )
    with pytest.raises(RunSettingError, match="requires an explicit surface"):
        asyncio.run(
            run_agent(
                spec,
                catalog=cat,
                org="acme",
                domain="fin",
                env="dev",
                actor="alice",
                runs_root=runs_dir,
                project=proj_uri,
                experiment=exp_default,
                profile_pin=no_ext_pin,
            )
        )

    # 3. Surface not in app.surfaces rejected
    with pytest.raises(RunSettingError, match="does not allow surface"):
        asyncio.run(
            run_agent(
                spec,
                catalog=cat,
                org="acme",
                domain="fin",
                env="dev",
                actor="alice",
                runs_root=runs_dir,
                app=active_app,
                surface="api",
            )
        )

    # 4. Surface on app.surfaces ("slack_bot") but forbidden by inherited profile_pin rejected!
    with pytest.raises(RunSettingError, match="profile policy forbids surface"):
        asyncio.run(
            run_agent(
                spec,
                catalog=cat,
                org="acme",
                domain="fin",
                env="dev",
                actor="alice",
                runs_root=runs_dir,
                app=active_app,
                surface="slack_bot",
            )
        )

    # 5. Mismatched explicit profile_pin rejected
    with pytest.raises(RunSettingError, match="does not match app"):
        asyncio.run(
            run_agent(
                spec,
                catalog=cat,
                org="acme",
                domain="fin",
                env="dev",
                actor="alice",
                runs_root=runs_dir,
                app=active_app,
                profile_pin=other_prof_pin,
                surface="cli",
            )
        )

    # 5b. Passing ProfilePolicy whose profile_pin mismatches inherited app.profile_pin rejected
    with pytest.raises(RunSettingError, match="does not match app profile_pin"):
        asyncio.run(
            run_agent(
                spec,
                catalog=cat,
                org="acme",
                domain="fin",
                env="dev",
                actor="alice",
                runs_root=runs_dir,
                app=active_app,
                profile=ProfilePolicy(profile_pin=other_prof_pin),
                surface="cli",
            )
        )

    # 6. Unlinked explicit experiment rejected, and moving ?at=branch: selector rejected (MF-6)
    with pytest.raises(RunSettingError, match="not linked to app"):
        asyncio.run(
            run_agent(
                spec,
                catalog=cat,
                org="acme",
                domain="fin",
                env="dev",
                actor="alice",
                runs_root=runs_dir,
                app=active_app,
                experiment=other_exp,
                surface="cli",
            )
        )
    with pytest.raises(RunSettingError, match="disallowed moving selector"):
        asyncio.run(
            run_agent(
                spec,
                catalog=cat,
                org="acme",
                domain="fin",
                env="dev",
                actor="alice",
                runs_root=runs_dir,
                app=active_app,
                experiment=f"{exp_default}?at=branch:rogue",
                surface="cli",
            )
        )
    # Non-hex commit selector is also rejected (R2 MF-4)
    with pytest.raises(RunSettingError, match="disallowed moving selector"):
        asyncio.run(
            run_agent(
                spec,
                catalog=cat,
                org="acme",
                domain="fin",
                env="dev",
                actor="alice",
                runs_root=runs_dir,
                app=active_app,
                experiment=f"{exp_default}?at=commit:rogue_branch",
                surface="cli",
            )
        )
    # App with default_experiment=None & canary_experiments refuses inherited project default_experiment (R2 MF-4)
    canary_only_app = "app://acme/fin/dev/nav/canary-only"
    write_app(
        cat,
        canary_only_app,
        AppManifest(
            name="Canary Only",
            description="test",
            owner="alice@acme.example",
            status="active",
            default_experiment=None,
            canary_experiments=(exp_canary,),
        ),
    )
    with pytest.raises(RunSettingError, match="not linked to app"):
        asyncio.run(
            run_agent(
                spec,
                catalog=cat,
                org="acme",
                domain="fin",
                env="dev",
                actor="alice",
                runs_root=runs_dir,
                app=canary_only_app,
            )
        )

    # 7. Paused and retired apps rejected
    for bad_status in ("paused", "retired"):
        bad_app = f"app://acme/fin/dev/nav/{bad_status}"
        write_app(
            cat,
            bad_app,
            AppManifest(
                name=f"{bad_status} app",
                description="test",
                owner="alice@acme.example",
                status=bad_status,
                default_experiment=exp_default,
            ),
        )
        with pytest.raises(RunSettingError, match=f"has status {bad_status!r}"):
            asyncio.run(
                run_agent(
                    spec,
                    catalog=cat,
                    org="acme",
                    domain="fin",
                    env="dev",
                    actor="alice",
                    runs_root=runs_dir,
                    app=bad_app,
                )
            )

    # 8. Draft app allowed in dev, rejected in staging; strict mode rejects profile_uri without profile_pin
    draft_dev = "app://acme/fin/dev/nav/draft-dev"
    write_app(
        cat,
        draft_dev,
        AppManifest(
            name="Draft Dev",
            description="test",
            owner="alice@acme.example",
            status="draft",
            default_experiment=exp_default,
        ),
    )
    out_draft = asyncio.run(
        run_agent(
            spec, catalog=cat, org="acme", domain="fin", env="dev", actor="alice", runs_root=runs_dir, app=draft_dev
        )
    )
    assert out_draft.status == "completed", out_draft.error

    st_proj, st_exp, _, _ = _seed_project_exp_profile(cat, env="staging")
    draft_stg = "app://acme/fin/staging/nav/draft-stg"
    write_app(
        cat,
        draft_stg,
        AppManifest(
            name="Draft Staging",
            description="test",
            owner="alice@acme.example",
            status="draft",
            default_experiment=st_exp,
        ),
    )
    with pytest.raises(RunSettingError, match="has status 'draft' and is allowed only in dev"):
        asyncio.run(
            run_agent(
                spec,
                catalog=cat,
                org="acme",
                domain="fin",
                env="staging",
                actor="alice",
                runs_root=runs_dir,
                app=draft_stg,
            )
        )

    unpinned_stg = "app://acme/fin/staging/nav/unpinned"
    write_app(
        cat,
        unpinned_stg,
        AppManifest(
            name="Unpinned Staging",
            description="test",
            owner="alice@acme.example",
            status="active",
            default_experiment=st_exp,
            profile_uri="profile://acme/fin/staging/nav-profile",
            profile_pin=None,
        ),
    )
    with pytest.raises(RunSettingError, match="without a committed profile_pin in strict mode"):
        asyncio.run(
            run_agent(
                spec,
                catalog=cat,
                org="acme",
                domain="fin",
                env="staging",
                actor="alice",
                runs_root=runs_dir,
                app=unpinned_stg,
            )
        )

    # Strict mode cannot be bypassed with mode="lenient" OR an arbitrary caller profile_pin (MF-6)
    with pytest.raises(RunSettingError, match="without a committed profile_pin in strict mode"):
        asyncio.run(
            run_agent(
                spec,
                catalog=cat,
                org="acme",
                domain="fin",
                env="staging",
                actor="alice",
                runs_root=runs_dir,
                app=unpinned_stg,
                mode="lenient",
                profile_pin=other_prof_pin,
            )
        )

    # In dev, unbound profile_uri still refuses an unrelated caller profile_pin (MF-6)
    unpinned_dev = "app://acme/fin/dev/nav/unpinned-dev"
    write_app(
        cat,
        unpinned_dev,
        AppManifest(
            name="Unpinned Dev",
            description="test",
            owner="alice@acme.example",
            status="active",
            default_experiment=exp_default,
            profile_uri="profile://acme/fin/dev/nav-profile",
            profile_pin=None,
        ),
    )
    with pytest.raises(RunSettingError, match="does not match app .* profile_uri"):
        asyncio.run(
            run_agent(
                spec,
                catalog=cat,
                org="acme",
                domain="fin",
                env="dev",
                actor="alice",
                runs_root=runs_dir,
                app=unpinned_dev,
                profile_pin=other_prof_pin,
            )
        )
    # Explicit mode="strict" in dev enforces committed profile_pin on unbound app.profile_uri (R2 MF-4)
    with pytest.raises(RunSettingError, match="without a committed profile_pin in strict mode"):
        asyncio.run(
            run_agent(
                spec,
                catalog=cat,
                org="acme",
                domain="fin",
                env="dev",
                actor="alice",
                runs_root=runs_dir,
                app=unpinned_dev,
                mode="strict",
            )
        )

    # 9. DagRunExecutor enforces app invariants BEFORE gap-fill (MF-7) and inherits profile_pin
    sw = SweepSpec.from_dict(
        {
            "run": {"org": "acme", "domain": "fin", "env": "dev", "actor": "alice", "bundle_scheme": "run"},
            "project": proj_uri,
            "app": active_app,
            "experiment": exp_default,
            "setups": [{"name": "s1", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
            "questions": [{"id": "q1", "prompt": "hi", "mock_response": "ok"}],
        }
    )
    ev_store = SqliteStore(tmp_path / "ev.db", create=True)
    with pytest.raises(RunSettingError, match="non-empty string"):
        DagRunExecutor(sw, catalog=cat, runs_root=runs_dir, store=ev_store, surface="   ")
    with pytest.raises(RunSettingError, match="pass an explicit surface"):
        DagRunExecutor(sw, catalog=cat, runs_root=runs_dir, store=ev_store).execute_sync()
    with pytest.raises(RunSettingError, match="forbids surface"):
        DagRunExecutor(sw, catalog=cat, runs_root=runs_dir, store=ev_store, surface="slack_bot").execute_sync()

    sw_res = DagRunExecutor(
        sw,
        catalog=cat,
        runs_root=runs_dir,
        store=ev_store,
        secrets_manager=LocalEnvSecretsManager({}),
        surface="react_app",
    ).execute_sync()
    assert sw_res.completed == 1
    assert sw_res.cells[0].run_id is not None
    row = ev_store.run(sw_res.cells[0].run_id)
    assert row is not None and row["profile_pin"] == prof_pin

    # Paused app sweep fails even when skip_existing=True would hit cache!
    sw_paused = SweepSpec.from_dict(
        {
            "run": {"org": "acme", "domain": "fin", "env": "dev", "actor": "alice", "bundle_scheme": "run"},
            "project": proj_uri,
            "app": "app://acme/fin/dev/nav/paused",
            "experiment": exp_default,
            "setups": [{"name": "s1", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
            "questions": [{"id": "q1", "prompt": "hi", "mock_response": "ok"}],
        }
    )
    with pytest.raises(RunSettingError, match="has status 'paused'"):
        DagRunExecutor(sw_paused, catalog=cat, runs_root=runs_dir, store=ev_store, skip_existing=True).execute_sync()

    # 10. Defensive URI helpers, external_facing surface-less policy check, and corrupt AppManifest fail-closed
    from provevi import ProveviError
    from provrun.runner import (
        _canon_uri,
        _canon_uri_base,
        _check_policy_surfaces,
        _resolve_project_and_app,
        validate_app_runtime,
    )

    assert _canon_uri("bad uri\x00") == "bad uri\x00"
    assert _canon_uri_base("bad uri\x00?at=1") == "bad uri\x00"
    fake_app_rec = types.SimpleNamespace(
        uri="app://acme/fin/dev/nav/fake",
        app=types.SimpleNamespace(
            status="active",
            surfaces=(),
            profile_pin=None,
            profile_uri=None,
            default_experiment="bad uri\x00",
            canary_experiments=(),
            experiments=(),
        ),
    )
    with pytest.raises(RunSettingError, match="not a valid URI"):
        validate_app_runtime(fake_app_rec, env="dev", experiment="bad uri\x00")
    with pytest.raises(ProveviError, match="forbids external-facing invocations"):
        _check_policy_surfaces([ProfilePolicy(external_facing_allowed=False)], None, external_facing=True)

    # Corrupt AppManifest raises RunSettingError both with and without explicit project
    cfg_p = tmp_path / "provcat.yaml"
    raw_cfg = yaml.safe_load(cfg_p.read_text(encoding="utf-8"))
    raw_cfg.setdefault("apps", {})["app://acme/fin/dev/nav/broken"] = {"status": "invalid_status"}
    cfg_p.write_text(yaml.safe_dump(raw_cfg, sort_keys=False), encoding="utf-8")
    cat_broken = Catalog.open(YamlConfig(cfg_p, writable=True))
    with pytest.raises(RunSettingError, match="invalid app manifest"):
        _resolve_project_and_app(cat_broken, proj_uri, "app://acme/fin/dev/nav/broken")
    with pytest.raises(RunSettingError, match="invalid app manifest"):
        _resolve_project_and_app(cat_broken, None, "app://acme/fin/dev/nav/broken")


def test_mcp_four_segment_broker_and_profile_bound_broker() -> None:
    """Both ResourceBroker and _ProfileBoundBroker enforce exact 4-segment mcp://org/domain/env/name + scope."""
    pol = ProfilePolicy(allowed_mcp_servers=("github", "mcp://acme/fin/dev/billing", "mcp://acme/fin/dev/my%20server"))
    scope = RunScope("run-20260101T000000Z-22222222", "acme", "fin", "dev", "alice")

    rb = ResourceBroker(
        allow=[
            "mcp://acme/fin/dev/github",
            "mcp://acme/fin/dev/github/",
            "mcp://acme/fin/dev/billing",
            "mcp://acme/fin/dev/my%20server",
        ],
        profile=pol,
    )
    assert rb.decide(scope, "mcp://acme/fin/dev/github", "api", "tool").granted
    assert rb.decide(scope, "mcp://acme/fin/dev/billing", "api", "tool").granted
    assert rb.decide(scope, "mcp://acme/fin/dev/my%20server", "api", "tool").granted
    assert not rb.decide(scope, "mcp://github/repos", "api", "tool").granted
    assert not rb.decide(scope, "mcp://acme/fin/dev/github/extra-tool", "api", "tool").granted
    assert not rb.decide(scope, "mcp:///fin/dev/github", "api", "tool").granted
    assert not rb.decide(scope, "mcp://other/fin/dev/github", "api", "tool").granted
    assert not rb.decide(scope, "mcp://acme/fin/prod/github", "api", "tool").granted
    assert not rb.decide(scope, "mcp://acme/fin/dev/unlisted", "api", "tool").granted

    from provrun import StubBroker

    inner = StubBroker(
        allow=[
            "mcp://acme/fin/dev/github",
            "mcp://acme/fin/dev/billing",
            "mcp://acme/fin/dev/github/extra-tool",
            "mcp:///fin/dev/github",
            "mcp://other/fin/dev/github",
            "mcp://github/repos",
            "mcp://acme/fin/dev/unlisted",
        ],
        physical_schemes=(),
    )
    pbb = _ProfileBoundBroker(inner, pol)
    assert pbb.decide(scope, "mcp://acme/fin/dev/github", "pinned_read", "tool").granted
    assert pbb.decide(scope, "mcp://acme/fin/dev/billing", "pinned_read", "tool").granted
    short_deny = pbb.decide(scope, "mcp://github/repos", "pinned_read", "tool")
    assert not short_deny.granted and "mcp://org/domain/env/name" in short_deny.reason
    assert not pbb.decide(scope, "mcp://acme/fin/dev/github/extra-tool", "pinned_read", "tool").granted
    assert not pbb.decide(scope, "mcp:///fin/dev/github", "pinned_read", "tool").granted
    assert not pbb.decide(scope, "mcp://other/fin/dev/github", "pinned_read", "tool").granted
    assert not pbb.decide(scope, "mcp://acme/fin/dev/unlisted", "pinned_read", "tool").granted
    # Even when profile=None, _ProfileBoundBroker still enforces 4-segment MCP shape and org/env (MF-8)
    pbb_noprof = _ProfileBoundBroker(inner, None)
    assert not pbb_noprof.decide(scope, "mcp://acme/fin/dev/github/extra-tool", "pinned_read", "tool").granted
    assert not pbb_noprof.decide(scope, "mcp://other/fin/dev/github", "pinned_read", "tool").granted


def test_build_worker_env_worker_secrets_and_launch_claimed(tmp_path: Path) -> None:
    """build_worker_env blocks server secrets; worker_secrets_manager & launch_claimed manage leases."""
    # 1. build_worker_env blocks server and vault secrets even if explicitly allowlisted or in lease.env_vars (MF-1)
    base_env = {
        "PATH": "/usr/bin",
        "OPENAI_API_KEY": "sk-ambient-host",
        "AWS_SECRET_ACCESS_KEY": "aws-ambient-storage-secret",
        "PROVUI_SESSION_SECRET": "server-sess-secret",
        "PROVUI_USERS_FILE": "/etc/users.yaml",
        "PROVRUN_VAULT_PASSPHRASE": "vault-pass",
        "PROVRUN_VAULT_PATH": "/tmp/vault.enc",
        "AZURE_CLIENT_SECRET": "az-secret",
        "PROVRUN_LEASED_REFS": '{"spoof": ["PATH"]}',
        "ALLOWED_VAR": "ok-val",
    }
    lease = SecretLease(
        ref="local-vault:openai",
        scheme="local-vault",
        env_vars={"OPENAI_API_KEY": "sk-leased-vault", "PROVUI_SESSION_SECRET": "blocked"},
        backend="local_vault",
    )
    rc = RuntimeConfig(
        topology="subprocess",
        env_allowlist=(
            "ALLOWED_VAR",
            "AWS_SECRET_ACCESS_KEY",
            "PROVUI_SESSION_SECRET",
            "PROVUI_USERS_FILE",
            "PROVRUN_VAULT_PASSPHRASE",
            "PROVRUN_VAULT_PATH",
            "AZURE_CLIENT_SECRET",
            "PROVRUN_LEASED_REFS",
        ),
    )
    w_env = build_worker_env(rc, [lease], base_environ=base_env)
    assert w_env["PYTHONUNBUFFERED"] == "1"
    assert w_env["ALLOWED_VAR"] == "ok-val"
    assert w_env["OPENAI_API_KEY"] == "sk-leased-vault"
    for blocked in (
        "PROVUI_SESSION_SECRET",
        "PROVUI_USERS_FILE",
        "PROVRUN_VAULT_PASSPHRASE",
        "PROVRUN_VAULT_PATH",
        "AZURE_CLIENT_SECRET",
    ):
        assert blocked not in w_env
    assert json.loads(w_env["PROVRUN_LEASED_REFS"]) == {"local-vault:openai": ["OPENAI_API_KEY"]}

    # 2. worker_secrets_manager resolves ONLY pre-leased refs; rejects unleased env:AWS_SECRET_ACCESS_KEY (MF-1)
    wsm = worker_secrets_manager(w_env)
    assert wsm.supports("local-vault:openai")
    assert not wsm.supports("local-vault:other")
    assert not wsm.supports("env:AWS_SECRET_ACCESS_KEY")
    with pytest.raises(SecretError, match="not pre-leased"):
        wsm.resolve("env:AWS_SECRET_ACCESS_KEY")
    resolved = wsm.resolve("local-vault:openai")
    assert resolved.env_vars == {"OPENAI_API_KEY": "sk-leased-vault"}
    resolved_renamed = wsm.resolve("local-vault:openai", target_env="CUSTOM_TARGET")
    assert resolved_renamed.env_vars == {"CUSTOM_TARGET": "sk-leased-vault"}

    # Missing pre-leased env var raises SecretError
    bad_w_env = {"PROVRUN_LEASED_REFS": json.dumps({"local-vault:missing": ["MISSING_VAR"]})}
    with pytest.raises(SecretError, match="pre-leased environment variable"):
        worker_secrets_manager(bad_w_env).resolve("local-vault:missing")

    # Malformed PROVRUN_LEASED_REFS JSON degrades cleanly
    assert not worker_secrets_manager({"PROVRUN_LEASED_REFS": "{bad-json"}).supports("local-vault:openai")

    # 3. LocalProcessOrchestrator.launch_claimed + release_leases + failure revocation
    revoked_refs: list[str] = []

    class _TrackingSM(LocalEnvSecretsManager):
        def revoke(self, lease: SecretLease) -> None:
            revoked_refs.append(lease.ref)

    auth_file = tmp_path / "auth.json"
    auth_file.write_text("{}", encoding="utf-8")
    sm = _TrackingSM({"LEASED_KEY": "sk-secret-123"}, allowed_auth_roots=[tmp_path])
    exec_store = SqliteExecutionStore(tmp_path / "executions.db")
    orch = LocalProcessOrchestrator(
        exec_store, work_dir=tmp_path / "work", secrets_manager=sm, environ={"PATH": os.environ.get("PATH", "")}
    )

    def _new_handle(eid: str) -> ExecutionHandle:
        h = ExecutionHandle(
            execution_id=eid,
            kind="single_run",
            orchestrator_name=orch.name,
            topology="subprocess",
            status="queued",
            requested_by="alice",
        )
        exec_store.upsert(h)
        return h

    # 3a. auth-file: lease rejected and prior lease revoked
    h_auth = _new_handle("exec-20260101T000001Z-aaaaaaaa")
    with pytest.raises(RunSettingError, match="cannot mount auth-file:"):
        orch.launch_claimed(
            h_auth,
            cmd=[sys.executable, "-c", "pass"],
            runtime_config=RuntimeConfig(
                topology="subprocess",
                credential_refs=("env:LEASED_KEY", f"auth-file:{auth_file}"),
            ),
            log_path=tmp_path / "auth.log",
            event_log_path=tmp_path / "auth.jsonl",
        )
    assert "env:LEASED_KEY" in revoked_refs
    revoked_refs.clear()

    # 3b. Spawn failure revokes leases and closes log handle
    h_fail = _new_handle("exec-20260101T000002Z-bbbbbbbb")
    with pytest.raises(FileNotFoundError):
        orch.launch_claimed(
            h_fail,
            cmd=["/nonexistent-binary-provrun-phase-a"],
            runtime_config=RuntimeConfig(topology="subprocess", credential_refs=("env:LEASED_KEY",)),
            log_path=tmp_path / "fail.log",
            event_log_path=tmp_path / "fail.jsonl",
        )
    assert revoked_refs == ["env:LEASED_KEY"]
    revoked_refs.clear()

    # 3b2. Partial lease failure revokes earlier lease (MF-3)
    h_part = _new_handle("exec-20260101T000002Z-bbbb1111")
    with pytest.raises(SecretError):
        orch.launch_claimed(
            h_part,
            cmd=[sys.executable, "-c", "pass"],
            runtime_config=RuntimeConfig(topology="subprocess", credential_refs=("env:LEASED_KEY", "env:MISSING_REF")),
            log_path=tmp_path / "part.log",
            event_log_path=tmp_path / "part.jsonl",
        )
    assert revoked_refs == ["env:LEASED_KEY"]
    revoked_refs.clear()

    # 3b3. DB transition_status error after Popen kills worker proc and revokes leases (MF-3)
    h_db_err = _new_handle("exec-20260101T000002Z-bbbb2222")
    with patch.object(exec_store, "transition_status", side_effect=RuntimeError("db locked")):
        with pytest.raises(RuntimeError, match="db locked"):
            orch.launch_claimed(
                h_db_err,
                cmd=[sys.executable, "-c", "import time; time.sleep(30)"],
                runtime_config=RuntimeConfig(topology="subprocess", credential_refs=("env:LEASED_KEY",)),
                log_path=tmp_path / "dberr.log",
                event_log_path=tmp_path / "dberr.jsonl",
            )
    assert revoked_refs == ["env:LEASED_KEY"]
    revoked_refs.clear()

    # 3c. Launch records pid_start_ticks + redacted leases (no secret value in SQLite); release_leases revokes
    h_ok = _new_handle("exec-20260101T000003Z-cccccccc")
    log_p = tmp_path / "ok.log"
    ev_p = tmp_path / "ok.jsonl"
    proc, updated, transitioned = orch.launch_claimed(
        h_ok,
        cmd=[sys.executable, "-c", "import os; print(os.environ.get('LEASED_KEY', ''))"],
        runtime_config=RuntimeConfig(topology="subprocess", credential_refs=("env:LEASED_KEY",)),
        log_path=log_p,
        event_log_path=ev_p,
        extra_metadata={"custom_tag": "ok"},
    )
    proc.wait(timeout=10)
    assert transitioned is True
    assert updated is not None and updated.status == "running"
    assert updated.metadata.get("custom_tag") == "ok"
    assert isinstance(updated.metadata.get("leases"), list)
    assert "sk-secret-123" not in json.dumps(updated.metadata)
    assert log_p.read_text(encoding="utf-8").strip() == "sk-secret-123"
    orch.release_leases(h_ok.execution_id)
    assert revoked_refs == ["env:LEASED_KEY"]

    # 3d. _revoke_leases attempts every lease even when an earlier revoke() raises (R2 MF-3)
    revoked_second: list[str] = []

    class _FlakySM(LocalEnvSecretsManager):
        def revoke(self, lease: SecretLease) -> None:
            if lease.ref == "env:K1":
                raise RuntimeError("transient revoke error")
            revoked_second.append(lease.ref)

    flaky_orch = LocalProcessOrchestrator(
        exec_store,
        work_dir=tmp_path / "flaky_work",
        secrets_manager=_FlakySM({"K1": "v1", "K2": "v2"}),
    )
    flaky_orch._leases["exec-flaky"] = [
        SecretLease(ref="env:K1", scheme="env", env_vars={"K1": "v1"}),
        SecretLease(ref="env:K2", scheme="env", env_vars={"K2": "v2"}),
    ]
    flaky_orch.release_leases("exec-flaky")
    assert revoked_second == ["env:K2"]

    # 3e. submit(subprocess) kills proc and revokes leases if update_status("running") raises (R2 MF-3)
    from provrun import ExecutionPlan, RunSettings

    revoked_refs.clear()
    sub_plan = ExecutionPlan(
        kind="single_run",
        run_settings=RunSettings(org="acme", domain="fin", env="dev", actor="alice"),
        runtime_config=RuntimeConfig(topology="subprocess", credential_refs=("env:LEASED_KEY",)),
        payload={"dummy": True},
    )
    with patch.object(exec_store, "update_status", side_effect=RuntimeError("db fail after spawn")):
        with pytest.raises(RuntimeError, match="db fail after spawn"):
            asyncio.run(orch.submit(sub_plan))
    assert revoked_refs == ["env:LEASED_KEY"]
    assert sub_plan.execution_id not in orch._procs

    # 3f. submit() revokes leases if store.upsert() raises before spawning (MF-3)
    revoked_refs.clear()
    sub_plan2 = ExecutionPlan(
        kind="single_run",
        run_settings=RunSettings(org="acme", domain="fin", env="dev", actor="alice"),
        runtime_config=RuntimeConfig(topology="subprocess", credential_refs=("env:LEASED_KEY",)),
        payload={"dummy": True},
    )
    with patch.object(exec_store, "upsert", side_effect=RuntimeError("upsert boom")):
        with pytest.raises(RuntimeError, match="upsert boom"):
            asyncio.run(orch.submit(sub_plan2))
    assert revoked_refs == ["env:LEASED_KEY"]

    # 4. orchestrator_worker.run_worker_payload threads surface + worker_secrets_manager in-process
    from provrun import collect_model_credential_refs, write_agent
    from provrun.orchestrator_worker import run_worker_payload

    cat_w = _make_catalog(tmp_path / "wcat")
    proj_w, exp_w, _, prof_w = _seed_project_exp_profile(cat_w)
    m_w_pin, _ = write_model(
        cat_w,
        "model://acme/fin/dev/openai/gpt-4o-mini",
        {
            "provider": "openai",
            "pinned_model_id": "gpt-4o-mini-2024-07-18",
            "backend": "litellm",
            "endpoint": {"kind": "direct", "credential_ref": "env:OPENAI_API_KEY"},
        },
        message="seed model",
    )
    a_w_pin, _ = write_agent(
        cat_w,
        "agent://acme/fin/dev/w-agent",
        {"model": m_w_pin, "system_prompt": "hi"},
        message="seed agent",
    )
    assert collect_model_credential_refs(cat_w, [m_w_pin], [a_w_pin]) == ["env:OPENAI_API_KEY"]
    w_runs = tmp_path / "wruns"
    w_ev = tmp_path / "wev.db"
    SqliteStore(w_ev, create=True)
    w_exec_db = tmp_path / "wexec.db"
    w_store = SqliteExecutionStore(w_exec_db)
    w_eid = "exec-20260101T000004Z-dddddddd"
    w_store.upsert(
        ExecutionHandle(
            execution_id=w_eid,
            kind="single_run",
            orchestrator_name="local_process",
            topology="subprocess",
            status="running",
            requested_by="alice",
        )
    )
    payload_p = tmp_path / "worker_payload.json"
    payload_p.write_text(
        json.dumps(
            {
                "execution_id": w_eid,
                "kind": "single_run",
                "executions_db": str(w_exec_db),
                "event_log_path": str(tmp_path / "w_ev.jsonl"),
                "result_path": str(tmp_path / "w_res.json"),
                "max_parallel": 1,
                "payload": {
                    "catalog_config": str(tmp_path / "wcat" / "provcat.yaml"),
                    "evidence_store": f"sqlite:///{w_ev}",
                    "runs_root": str(w_runs),
                    "profile_pin": prof_w,
                    "surface": "cli",
                    "run_file": {
                        "run": {"org": "acme", "domain": "fin", "env": "dev", "actor": "alice"},
                        "project": proj_w,
                        "experiment": exp_w,
                        "agent": {
                            "name": "w-agent",
                            "backend": "litellm",
                            "model": "openai/gpt-4o-mini",
                            "prompt": "hi",
                            "settings": {"mock_response": "ok"},
                        },
                    },
                },
            }
        ),
        encoding="utf-8",
    )
    assert run_worker_payload(payload_p) == 0
