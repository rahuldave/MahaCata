"""Tests for Stage 1.5B provui confinement, broker checks, and mock_response rejection for Code Mode."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
import yaml
from fastapi.testclient import TestClient

from provcat import Catalog
from provrun import AgentSpec, RunFile, RunSettings, SweepQuestion, SweepSetup, SweepSpec, write_agent
from provui.app import create_app_from_env
from provui.auth import save_users_file
from provui.errors import ProvuiError
from provui.eval_api import _extract_sweep_referenced_uris
from provui.worker import (
    _assert_run_file_confined,
    _assert_sweep_confined,
    _expand_agent_manifest_uris,
)


def _make_catalog(tmp_path: Path) -> tuple[Catalog, Path]:
    cfg = {
        "stores": {"local": {"driver": "file", "root": str(tmp_path / "store")}},
        "schemes": {
            "agent": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///agents/{org}/{domain}/{env}/{name}/{path}",
            },
            "image": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///images/{org}/{domain}/{env}/{name}/{path}",
            },
            "code+pkg": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///codepkgs/{org}/{domain}/{env}/{name}/{path}",
            },
            "model": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///models/{org}/{domain}/{env}/{name}/{path}",
            },
            "data": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "local:///data/{org}/{domain}/{env}/{path}",
            },
        },
    }
    cfg_path = tmp_path / "catalog.yaml"
    cfg_path.write_text(yaml.safe_dump(cfg), encoding="utf-8")
    return Catalog.open(str(cfg_path)), cfg_path


def test_expand_agent_manifest_uris_includes_code_mode_uris_with_overrides(tmp_path: Path) -> None:
    """_expand_agent_manifest_uris returns inherited Code Mode URIs unless explicitly overridden."""
    cat, _ = _make_catalog(tmp_path)
    ag_uri = "agent://acme/risk/dev/coder"
    write_agent(
        cat,
        ag_uri,
        {
            "model": "model://acme/risk/dev/main",
            "tool_mode": "code",
            "code_runtime_image": "image://acme/risk/dev/py313",
            "rlm_default_model": "model://acme/risk/dev/fast",
            "llm_models": ["model://acme/risk/dev/fast"],
        },
    )

    expanded = _expand_agent_manifest_uris(cat, ag_uri)
    assert "image://acme/risk/dev/py313" in expanded
    assert "model://acme/risk/dev/fast" in expanded

    expanded_ovr = _expand_agent_manifest_uris(
        cat,
        ag_uri,
        has_code_runtime_image_override=True,
        has_rlm_default_model_override=True,
        has_llm_models_override=True,
    )
    assert "image://acme/risk/dev/py313" not in expanded_ovr
    assert "model://acme/risk/dev/fast" not in expanded_ovr

    # Also test code_pkg_uri inheritance & override
    ag2_uri = "agent://acme/risk/dev/coder-uv"
    write_agent(
        cat,
        ag2_uri,
        {
            "model": "model://acme/risk/dev/main",
            "tool_mode": "code",
            "code_pkg_uri": "code+pkg://acme/risk/dev/env",
        },
    )
    assert "code+pkg://acme/risk/dev/env" in _expand_agent_manifest_uris(cat, ag2_uri)
    assert "code+pkg://acme/risk/dev/env" not in _expand_agent_manifest_uris(
        cat, ag2_uri, has_code_pkg_uri_override=True
    )


def test_assert_run_file_and_sweep_confined_checks_code_mode_uris(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """_assert_run_file_confined and _assert_sweep_confined validate Code Mode URI fields."""
    cat, _ = _make_catalog(tmp_path)
    seen_uris: list[str] = []

    import provui.worker as worker_mod

    orig_check = worker_mod._assert_uri_confined

    def _spy(catalog: Any, uri: str) -> None:
        seen_uris.append(uri)
        orig_check(catalog, uri)

    monkeypatch.setattr(worker_mod, "_assert_uri_confined", _spy)

    rf = RunFile(
        settings=RunSettings(org="acme", domain="risk", env="dev", actor="alice"),
        agent=AgentSpec(
            name="coder",
            backend="pydantic-ai",
            model="model://acme/risk/dev/main",
            prompt="solve",
            tool_mode="code",
            code_runtime_image="image://acme/risk/dev/py313",
            rlm_default_model="model://acme/risk/dev/fast",
            llm_models=["model://acme/risk/dev/fast"],
        ),
    )
    _assert_run_file_confined(cat, rf)
    assert "image://acme/risk/dev/py313" in seen_uris
    assert "model://acme/risk/dev/fast" in seen_uris

    seen_uris.clear()
    rf_pkg = RunFile(
        settings=RunSettings(org="acme", domain="risk", env="dev", actor="alice"),
        agent=AgentSpec(
            name="coder-pkg",
            backend="pydantic-ai",
            model="model://acme/risk/dev/main",
            prompt="solve",
            tool_mode="code",
            code_pkg_uri="code+pkg://acme/risk/dev/env",
        ),
    )
    _assert_run_file_confined(cat, rf_pkg)
    assert "code+pkg://acme/risk/dev/env" in seen_uris

    seen_uris.clear()
    sweep = SweepSpec(
        settings=RunSettings(org="acme", domain="risk", env="dev", actor="alice"),
        setups=(
            SweepSetup(
                name="s1",
                backend="pydantic-ai",
                model="model://acme/risk/dev/main",
                tool_mode="code",
                code_runtime_image="image://acme/risk/dev/py313",
                rlm_default_model="model://acme/risk/dev/fast",
                llm_models=("model://acme/risk/dev/fast",),
            ),
            SweepSetup(
                name="s2",
                backend="pydantic-ai",
                model="model://acme/risk/dev/main",
                tool_mode="code",
                code_pkg_uri="code+pkg://acme/risk/dev/env",
            ),
        ),
        questions=(SweepQuestion(id="q1", prompt="hi"),),
    )
    _assert_sweep_confined(cat, sweep)
    assert "image://acme/risk/dev/py313" in seen_uris
    assert "code+pkg://acme/risk/dev/env" in seen_uris
    assert "model://acme/risk/dev/fast" in seen_uris

    # Unrooted file:// inherited from agent manifest fails confinement in sweep
    monkeypatch.setattr(worker_mod, "_expand_agent_manifest_uris", lambda *_a, **_k: ["file:///etc/passwd"])
    bad_sweep = SweepSpec(
        settings=RunSettings(org="acme", domain="risk", env="dev", actor="alice"),
        setups=(SweepSetup(name="bad", agent="agent://acme/risk/dev/a"),),
        questions=(SweepQuestion(id="q1", prompt="hi"),),
    )
    with pytest.raises(ProvuiError):
        _assert_sweep_confined(cat, bad_sweep)


def test_http_runs_and_evals_endpoints_enforce_code_mode_mock_and_uris(tmp_path: Path) -> None:
    """FastAPI runs & evals endpoints reject mock_response with Code Mode and extract Code Mode URIs."""
    cat, cfg_path = _make_catalog(tmp_path)
    ag_uri = "agent://acme/risk/dev/coder"
    write_agent(
        cat,
        ag_uri,
        {
            "model": "model://acme/risk/dev/main",
            "tool_mode": "code",
            "code_runtime_image": "image://acme/risk/dev/py313",
            "rlm_default_model": "model://acme/risk/dev/fast",
            "llm_models": ["model://acme/risk/dev/fast"],
        },
    )

    # _extract_sweep_referenced_uris includes Code Mode URI fields
    extracted = _extract_sweep_referenced_uris(
        {
            "setups": [
                {
                    "name": "s1",
                    "code_runtime_image": "image://acme/risk/dev/py313",
                    "code_pkg_uri": "code+pkg://acme/risk/dev/env",
                    "rlm_default_model": "model://acme/risk/dev/fast",
                }
            ]
        }
    )
    assert "image://acme/risk/dev/py313" in extracted
    assert "code+pkg://acme/risk/dev/env" in extracted
    assert "model://acme/risk/dev/fast" in extracted

    from provevi import SqliteStore
    from provui.auth import Principal, UserRecord, hash_password

    ev_db = tmp_path / "ev.db"
    SqliteStore(ev_db)
    auth_db = tmp_path / "users.json"
    save_users_file(
        auth_db,
        {
            "alice": UserRecord(
                principal=Principal(
                    id="alice",
                    actor="alice",
                    display_name="Alice",
                    org="acme",
                    roles=("systems", "researcher"),
                ),
                password_hash=hash_password("secret-password"),
            )
        },
    )
    app = create_app_from_env(
        {
            "PROVUI_CATALOG_CONFIG": str(cfg_path),
            "PROVUI_EVIDENCE_DB": str(tmp_path / "ev.db"),
            "PROVUI_USERS_FILE": str(auth_db),
            "PROVUI_SESSION_SECRET": "0123456789abcdef0123456789abcdef",
            "PROVUI_RUNS_ROOT": str(tmp_path / "runs"),
            "PROVUI_EXECUTIONS_DB": str(tmp_path / "exec.db"),
        }
    )
    with TestClient(app) as client:
        assert client.post("/auth/login", json={"username": "alice", "password": "secret-password"}).status_code == 200

        # POST /api/v1/runs rejects mock_response when tool_mode != 'direct'
        r1 = client.post(
            "/api/v1/runs",
            json={
                "run": {"org": "acme", "domain": "risk", "env": "dev"},
                "agent": {
                    "name": "c",
                    "backend": "pydantic-ai",
                    "model": "gpt-4o",
                    "prompt": "hi",
                    "tool_mode": "code",
                    "settings": {"mock_response": "nope"},
                },
            },
        )
        assert r1.status_code == 400
        assert "mock_response" in r1.text

        # POST /api/v1/runs with Code Mode URIs passes broker check up to preflight (fails cleanly on missing profile)
        r2 = client.post(
            "/api/v1/runs",
            json={
                "run": {"org": "acme", "domain": "risk", "env": "dev"},
                "agent": {
                    "name": "c2",
                    "backend": "pydantic-ai",
                    "model": "gpt-4o",
                    "prompt": "hi",
                    "tool_mode": "code",
                    "code_runtime_image": "image://acme/risk/dev/py313",
                    "rlm_default_model": "model://acme/risk/dev/fast",
                    "llm_models": ["model://acme/risk/dev/fast"],
                },
                "dry_run": True,
            },
        )
        assert r2.status_code in (400, 422)
        assert "ProfilePolicy" in r2.text or "allow_code_mode" in r2.text

        # POST /api/v1/evals/lint expands agent manifest Code Mode URIs
        r_lint = client.post(
            "/api/v1/evals/lint",
            json={
                "sweep_yaml": yaml.safe_dump(
                    {
                        "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
                        "setups": [
                            {
                                "name": "s1",
                                "agent": ag_uri,
                                "code_runtime_image": "image://acme/risk/dev/py313",
                                "rlm_default_model": "model://acme/risk/dev/fast",
                            }
                        ],
                        "questions": [{"id": "q1", "prompt": "hi"}],
                    }
                )
            },
        )
        assert r_lint.status_code == 200, r_lint.text

        # POST /api/v1/evals/sweeps rejects mock_response when tool_mode != 'direct'
        r_sw = client.post(
            "/api/v1/evals/sweeps",
            json={
                "sweep_yaml": yaml.safe_dump(
                    {
                        "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
                        "setups": [
                            {
                                "name": "s1",
                                "backend": "pydantic-ai",
                                "model": "gpt-4o",
                                "tool_mode": "code",
                                "code_runtime_image": "image://acme/risk/dev/py313",
                                "rlm_default_model": "model://acme/risk/dev/fast",
                                "llm_models": ["model://acme/risk/dev/fast"],
                            }
                        ],
                        "questions": [{"id": "q1", "prompt": "hi", "mock_response": "nope"}],
                    }
                )
            },
        )
        assert r_sw.status_code == 400, r_sw.text
        assert "mock_response" in r_sw.text

        # POST /api/v1/evals/sweeps without mock_response reaches direct_assets authorization for Code Mode URIs
        r_sw2 = client.post(
            "/api/v1/evals/sweeps",
            json={
                "sweep_yaml": yaml.safe_dump(
                    {
                        "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
                        "setups": [
                            {
                                "name": "s1",
                                "backend": "pydantic-ai",
                                "model": "gpt-4o",
                                "tool_mode": "code",
                                "code_runtime_image": "image://acme/risk/dev/py313",
                                "rlm_default_model": "model://acme/risk/dev/fast",
                                "llm_models": ["model://acme/risk/dev/fast"],
                            },
                            {
                                "name": "s2",
                                "backend": "pydantic-ai",
                                "model": "gpt-4o",
                                "tool_mode": "code",
                                "code_pkg_uri": "code+pkg://acme/risk/dev/env",
                            },
                        ],
                        "questions": [{"id": "q1", "prompt": "hi"}],
                    }
                )
            },
        )
        # Fails cleanly in preflight (no profile with allow_code_mode), after passing direct_assets broker checks
        assert r_sw2.status_code in (400, 422), r_sw2.text
