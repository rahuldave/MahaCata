"""Tests for PR 1.5A RLM ProfilePolicy caps and OpenRouter model matching in provevi."""

from __future__ import annotations

import math

import pytest

from provevi.profiles import (
    ProfilePolicy,
    ProveviError,
    _model_matches_entry,
    compile_profile_policy,
    resolve_profile,
)


def _compile(*docs: dict) -> ProfilePolicy:
    res = resolve_profile(docs[0])
    for child in docs[1:]:
        res = resolve_profile(child, res.resolved)
    return compile_profile_policy(res)


def test_model_matches_entry_leading_separator_only() -> None:
    """OpenRouter IDs preserve inner '/' and ':' while matching leading provider separator."""
    assert _model_matches_entry("openrouter/anthropic/claude-3.5-sonnet", "openrouter:anthropic/claude-3.5-sonnet")
    assert _model_matches_entry("openrouter:anthropic/claude-3.5-sonnet", "openrouter/anthropic/claude-3.5-sonnet")
    assert _model_matches_entry("openrouter/openai/gpt-4o:free", "openrouter:openai/gpt-4o:free")
    assert not _model_matches_entry("openrouter/openai/gpt-4o:free", "openrouter/openai:gpt-4o/free")
    assert _model_matches_entry("google/gemini-2.5-flash", "google:gemini-2.5-flash")
    assert _model_matches_entry("openai/gpt-4o-mini", "openai:gpt-4o-mini")


def test_rlm_profile_policy_defaults_inheritance_and_disjoint_intersection() -> None:
    """Five RLM knobs enforce strict-default monotonicity, additive warnings, and disjoint fail-closed checks."""
    # Single default profile
    pol_default = _compile({"api_version": "provevi.profile/v1"})
    assert pol_default.rlm_allowed_models == ()
    assert pol_default.rlm_max_calls == 64
    assert pol_default.rlm_max_concurrency == 4
    assert pol_default.rlm_max_total_tokens is None
    assert pol_default.rlm_max_cost_usd is None
    d = pol_default.as_dict()
    assert d["rlm_max_calls"] == 64
    assert d["rlm_max_concurrency"] == 4
    assert d["rlm_allowed_models"] == []

    # Strict parent forbids child widening beyond strict defaults (64 calls / 4 concurrency) when parent omitted them
    with pytest.raises(ProveviError, match="rlm_max_calls"):
        _compile(
            {"api_version": "provevi.profile/v1", "inheritance": {"override_policy": "strict"}, "execution": {}},
            {"api_version": "provevi.profile/v1", "execution": {"rlm_max_calls": 100}},
        )
    with pytest.raises(ProveviError, match="rlm_max_concurrency"):
        _compile(
            {"api_version": "provevi.profile/v1", "inheritance": {"override_policy": "strict"}, "execution": {}},
            {"api_version": "provevi.profile/v1", "execution": {"rlm_max_concurrency": 8}},
        )
    # Explicit None and non-finite rejected in strict mode for numeric strict defaults
    with pytest.raises(ProveviError, match="rlm_max_calls"):
        _compile(
            {"api_version": "provevi.profile/v1", "inheritance": {"override_policy": "strict"}, "execution": {}},
            {"api_version": "provevi.profile/v1", "execution": {"rlm_max_calls": None}},
        )
    with pytest.raises(ProveviError, match="rlm_max_calls"):
        _compile(
            {"api_version": "provevi.profile/v1", "inheritance": {"override_policy": "strict"}, "execution": {}},
            {"api_version": "provevi.profile/v1", "execution": {"rlm_max_calls": math.inf}},
        )

    # Strict parent allows child adding tighter caps when parent omitted them
    pol_tight = _compile(
        {"api_version": "provevi.profile/v1", "inheritance": {"override_policy": "strict"}, "execution": {}},
        {
            "api_version": "provevi.profile/v1",
            "execution": {
                "rlm_allowed_models": ["openrouter:anthropic/claude-3.5-sonnet"],
                "rlm_max_calls": 10,
                "rlm_max_concurrency": 2,
                "rlm_max_total_tokens": 50_000,
                "rlm_max_cost_usd": 0.5,
            },
        },
    )
    assert pol_tight.rlm_max_calls == 10
    assert pol_tight.rlm_max_concurrency == 2
    assert pol_tight.rlm_max_total_tokens == 50_000
    assert pol_tight.rlm_max_cost_usd == 0.5
    pol_tight.check_rlm_model("openrouter/anthropic/claude-3.5-sonnet")
    with pytest.raises(ProveviError, match="rlm_allowed_models"):
        pol_tight.check_rlm_model("openai/gpt-4o-mini")

    # Additive child widening emits control-loosening warnings for all RLM caps
    res_loose = resolve_profile(
        {
            "api_version": "provevi.profile/v1",
            "execution": {
                "rlm_allowed_models": ["openai/gpt-4o-mini", "google/gemini-2.5-flash"],
                "rlm_max_calls": 100,
                "rlm_max_concurrency": 8,
                "rlm_max_total_tokens": 2000,
                "rlm_max_cost_usd": 2.0,
            },
        },
        {
            "api_version": "provevi.profile/v1",
            "execution": {
                "rlm_allowed_models": ["openai/gpt-4o-mini"],
                "rlm_max_calls": 32,
                "rlm_max_concurrency": 2,
                "rlm_max_total_tokens": 1000,
                "rlm_max_cost_usd": 1.0,
            },
        },
    )
    warn_text = "\n".join(res_loose.warnings)
    for field in (
        "rlm_allowed_models",
        "rlm_max_calls",
        "rlm_max_concurrency",
        "rlm_max_total_tokens",
        "rlm_max_cost_usd",
    ):
        assert field in warn_text

    # Layered policies with disjoint rlm_allowed_models reject EVERY model when checked together
    pol_p = ProfilePolicy(rlm_allowed_models=("openai/gpt-4o-mini",))
    pol_c = ProfilePolicy(rlm_allowed_models=("google/gemini-2.5-flash",))
    for cand in ("openai/gpt-4o-mini", "google/gemini-2.5-flash"):
        with pytest.raises(ProveviError, match="rlm_allowed_models"):
            for p in (pol_p, pol_c):
                p.check_rlm_model(cand)

    # Invalid types: bool, NaN, Inf, zero, negative
    for bad_val in (True, 0, -5, "10"):
        with pytest.raises(ProveviError):
            _compile({"api_version": "provevi.profile/v1", "execution": {"rlm_max_calls": bad_val}})
        with pytest.raises(ProveviError):
            _compile({"api_version": "provevi.profile/v1", "execution": {"rlm_max_concurrency": bad_val}})
        with pytest.raises(ProveviError):
            _compile({"api_version": "provevi.profile/v1", "execution": {"rlm_max_total_tokens": bad_val}})
    for bad_cost in (True, 0, -1.0, math.nan, math.inf, "0.5"):
        with pytest.raises(ProveviError):
            _compile({"api_version": "provevi.profile/v1", "execution": {"rlm_max_cost_usd": bad_cost}})

    # Direct check_rlm_model falls back to allowed_models when rlm_allowed_models is empty
    pol_base = ProfilePolicy(allowed_models=("openai/gpt-4o-mini",))
    pol_base.check_rlm_model(
        "model://acme/fin/dev/oa",
        pinned_model_uri="model://acme/fin/dev/oa?at=commit:" + "a" * 40,
        resolved_model_id="openai/gpt-4o-mini",
        extra_model_ids=("openai:gpt-4o-mini",),
    )
    with pytest.raises(ProveviError):
        pol_base.check_rlm_model("anthropic/claude-3-5-haiku")
    with pytest.raises(ProveviError):
        pol_tight.check_rlm_model("   ")

    # Matching via pinned_model_uri, resolved_model_id, and extra_model_ids
    pol_extra = ProfilePolicy(rlm_allowed_models=["extra-model"])
    pol_extra.check_rlm_model(
        "alias-name",
        pinned_model_uri="model://acme/fin/dev/m1@sha256:" + "a" * 64,
        resolved_model_id="resolved-1",
        extra_model_ids=("  extra-model  ",),
    )
