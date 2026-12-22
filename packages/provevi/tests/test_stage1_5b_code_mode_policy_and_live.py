"""Tests for Stage 1.5B Code Mode ProfilePolicy limits, live tiers, and trace mappings."""

from __future__ import annotations

import math

import pytest

from provevi import EvidenceEvent, ProveviError, compile_profile_policy, resolve_profile
from provevi._cli_ops import _TRACE_EVENTS
from provevi.live import shown_at
from provevi.mlflow_copy import _OPERATION as MLFLOW_OPERATION


def test_code_mode_profile_policy_defaults_and_dict() -> None:
    """Default ProfilePolicy disables Code Mode and applies documented conservative ceilings."""
    pol = compile_profile_policy({"api_version": "provevi.profile/v1"})
    assert pol.allow_code_mode is False
    assert pol.code_mode_max_turns == 16
    assert pol.code_mode_turn_timeout_s == 60.0
    assert pol.code_mode_inline_stdout_bytes == 4096
    assert pol.code_mode_max_turn_output_bytes == 16_777_216

    d = pol.as_dict()
    assert d["allow_code_mode"] is False
    assert d["code_mode_max_turns"] == 16
    assert d["code_mode_turn_timeout_s"] == 60.0
    assert d["code_mode_inline_stdout_bytes"] == 4096
    assert d["code_mode_max_turn_output_bytes"] == 16_777_216


def test_code_mode_profile_policy_custom_and_validation() -> None:
    """Explicit valid values compile cleanly; null, bool, non-positive, and non-finite fail closed."""
    pol = compile_profile_policy(
        {
            "api_version": "provevi.profile/v1",
            "execution": {
                "allow_code_mode": True,
                "code_mode_max_turns": 8,
                "code_mode_turn_timeout_s": 25.5,
                "code_mode_inline_stdout_bytes": 2048,
                "code_mode_max_turn_output_bytes": 1_048_576,
            },
        }
    )
    assert pol.allow_code_mode is True
    assert pol.code_mode_max_turns == 8
    assert pol.code_mode_turn_timeout_s == 25.5
    assert pol.code_mode_inline_stdout_bytes == 2048
    assert pol.code_mode_max_turn_output_bytes == 1_048_576

    with pytest.raises(ProveviError, match="allow_code_mode"):
        compile_profile_policy({"api_version": "provevi.profile/v1", "execution": {"allow_code_mode": None}})

    for bad_timeout in (True, False, 0, -5.0, math.nan, math.inf, "30"):
        with pytest.raises(ProveviError, match="code_mode_turn_timeout_s"):
            compile_profile_policy(
                {"api_version": "provevi.profile/v1", "execution": {"code_mode_turn_timeout_s": bad_timeout}}
            )

    for bad_int_field in (
        "code_mode_max_turns",
        "code_mode_inline_stdout_bytes",
        "code_mode_max_turn_output_bytes",
    ):
        with pytest.raises(ProveviError, match=bad_int_field):
            compile_profile_policy({"api_version": "provevi.profile/v1", "execution": {bad_int_field: 0}})


def test_code_mode_profile_inheritance_is_monotonic() -> None:
    """Strict parent profiles block enabling Code Mode or raising turn/timeout/output ceilings."""
    parent = {
        "api_version": "provevi.profile/v1",
        "inheritance": {"override_policy": "strict"},
        "execution": {},
    }
    child_enable = {
        "api_version": "provevi.profile/v1",
        "execution": {"allow_code_mode": True},
    }
    with pytest.raises(ProveviError, match="allow_code_mode"):
        resolve_profile(child_enable, parent_doc=parent)

    child_raise_turns = {
        "api_version": "provevi.profile/v1",
        "execution": {"code_mode_max_turns": 32},
    }
    with pytest.raises(ProveviError, match="code_mode_max_turns"):
        resolve_profile(child_raise_turns, parent_doc=parent)

    parent_enabled = {
        "api_version": "provevi.profile/v1",
        "inheritance": {"override_policy": "additive"},
        "execution": {
            "allow_code_mode": True,
            "code_mode_max_turns": 12,
            "code_mode_turn_timeout_s": 30.0,
            "code_mode_inline_stdout_bytes": 4096,
            "code_mode_max_turn_output_bytes": 2_000_000,
        },
    }
    # Tightening succeeds
    tight_child = {
        "api_version": "provevi.profile/v1",
        "execution": {
            "allow_code_mode": False,
            "code_mode_max_turns": 6,
            "code_mode_turn_timeout_s": 15.0,
            "code_mode_inline_stdout_bytes": 1024,
            "code_mode_max_turn_output_bytes": 500_000,
        },
    }
    resolved = resolve_profile(tight_child, parent_doc=parent_enabled)
    pol = compile_profile_policy(resolved.resolved)
    assert pol.allow_code_mode is False
    assert pol.code_mode_max_turns == 6
    assert pol.code_mode_turn_timeout_s == 15.0
    assert pol.code_mode_inline_stdout_bytes == 1024
    assert pol.code_mode_max_turn_output_bytes == 500_000

    # Loosening under additive emits control-loosening warnings
    for key, val in (
        ("code_mode_turn_timeout_s", 45.0),
        ("code_mode_inline_stdout_bytes", 8192),
        ("code_mode_max_turn_output_bytes", 4_000_000),
    ):
        res_loose = resolve_profile(
            {"api_version": "provevi.profile/v1", "execution": {key: val}}, parent_doc=parent_enabled
        )
        assert any(key in w for w in res_loose.warnings), res_loose.warnings


def test_live_shown_at_code_executed_and_runtime_inventory_tiers() -> None:
    """code_executed and sandbox_started enforce strict names/usage/bodies visibility tiers."""
    digest_a = "a" * 64
    digest_b = "b" * 64
    digest_c = "c" * 64

    def _ev(etype: str, data: dict) -> EvidenceEvent:
        return EvidenceEvent(
            run_id="run-1",
            seq=1,
            time="2026-12-22T00:00:00Z",
            type=etype,
            component="pydantic_ai",
            actor="alice",
            data=data,
        )

    ev = _ev(
        "code_executed",
        {
            "turn_index": 1,
            "exit_code": -9,
            "code_turn_id": "turn_1",
            "lang": "python",
            "timed_out": True,
            "duration_ms": 1234,
            "stdout_bytes": 128,
            "stderr_bytes": 64,
            "truncated_inline": False,
            "script_sha256": digest_a,
            "stdout_sha256": digest_b,
            "stderr_sha256": digest_c,
            "script_path": "/scratch/turns/turn_1.py",
            "stdout_path": "/scratch/turns/turn_1.stdout",
            "stderr_path": "/scratch/turns/turn_1.stderr",
            "warnings": ["secret path detail"],
            "trace_id": "1" * 32,
            "span_id": "2" * 16,
        },
    )
    at_names = shown_at(ev, "names")["data"]
    assert at_names == {
        "turn_index": 1,
        "exit_code": -9,
        "code_turn_id": "turn_1",
        "lang": "python",
        "timed_out": True,
        "trace_id": "1" * 32,
        "span_id": "2" * 16,
    }
    assert "script_path" not in at_names
    assert "duration_ms" not in at_names
    assert "script_sha256" not in at_names

    at_usage = shown_at(ev, "usage")["data"]
    assert at_usage["turn_index"] == 1
    assert at_usage["exit_code"] == -9
    assert at_usage["duration_ms"] == 1234
    assert at_usage["stdout_bytes"] == 128
    assert at_usage["stderr_bytes"] == 64
    assert at_usage["truncated_inline"] is False
    assert at_usage["script_sha256"] == digest_a
    assert at_usage["stdout_sha256"] == digest_b
    assert at_usage["stderr_sha256"] == digest_c
    assert "script_path" not in at_usage
    assert "stdout_path" not in at_usage
    assert "warnings" not in at_usage

    at_bodies = shown_at(ev, "bodies")["data"]
    assert at_bodies["script_path"] == "/scratch/turns/turn_1.py"
    assert at_bodies["warnings"] == ["secret path detail"]

    # Invalid sha256 or bool ints are stripped at names/usage
    bad_ev = _ev(
        "code_executed",
        {
            "turn_index": True,
            "exit_code": True,
            "duration_ms": -5,
            "script_sha256": "not-a-sha",
            "lang": 123,
            "timed_out": "yes",
            "truncated_inline": 1,
        },
    )
    assert shown_at(bad_ev, "names")["data"] == {}
    assert shown_at(bad_ev, "usage")["data"] == {}

    # sandbox_started exposes runtime_inventory_sha256 only at usage+ (and validates hex)
    sb_ev = _ev(
        "sandbox_started",
        {"agent": "a", "backend": "pydantic-ai", "runtime_inventory_sha256": digest_a},
    )
    assert "runtime_inventory_sha256" not in shown_at(sb_ev, "names")["data"]
    assert shown_at(sb_ev, "usage")["data"]["runtime_inventory_sha256"] == digest_a
    sb_bad = _ev("sandbox_started", {"runtime_inventory_sha256": "bad"})
    assert "runtime_inventory_sha256" not in shown_at(sb_bad, "usage")["data"]

    # tool_called and model_called pass code_turn_id at names
    assert (
        shown_at(_ev("tool_called", {"tool": "sql.query", "code_turn_id": "turn_1"}), "names")["data"]["code_turn_id"]
        == "turn_1"
    )
    assert (
        shown_at(_ev("model_called", {"model": "m", "code_turn_id": "turn_1"}), "names")["data"]["code_turn_id"]
        == "turn_1"
    )


def test_code_executed_trace_and_mlflow_mappings() -> None:
    """code_executed is registered in prove trace events and MLflow operation map."""
    assert "code_executed" in _TRACE_EVENTS
    assert MLFLOW_OPERATION["code_executed"] == "execute_code"
