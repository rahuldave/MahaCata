"""Unit tests for declarative PolicyField inheritance checks in provevi.profiles."""

from __future__ import annotations

from pathlib import Path

import pytest

from provcat import Catalog
from provevi.errors import ProveviError
from provevi.profiles import (
    POLICY_FIELDS,
    _STRICT_OMITTED_FIELDS,
    PolicyField,
    _check_control_loosening,
    _check_strict_added_subtree,
    _check_strict_omitted_field,
    compile_profile_policy,
    read_profile_chain,
    write_profile,
)


def test_policy_fields_table_invariants() -> None:
    """POLICY_FIELDS entries declare recognized kinds and cover strict-default rules."""
    kinds = {pf.kind for pf in POLICY_FIELDS}
    assert kinds <= {"bool", "cap", "allowlist", "optin_list", "denylist"}
    by_path = {pf.path: pf for pf in POLICY_FIELDS}
    assert ("execution", "allow_external_images") in by_path
    assert ("execution", "max_timeout") in by_path
    assert ("execution", "allowed_image_sources") in by_path
    assert by_path[("execution", "allowed_image_sources")].strict_default == ("registry",)


def test_strict_omitted_field_and_added_subtree_checks(monkeypatch: pytest.MonkeyPatch) -> None:
    """Declarative strict-default checks reject loosening across bool, cap, optin_list, allowlist, and subtree."""
    # Bool strict_default=False cannot be set True
    with pytest.raises(ProveviError, match="forbids enabling execution.allow_external_images"):
        _check_strict_omitted_field(("execution", "allow_external_images"), True)

    # Opt-in list strict_default=() cannot be enabled
    with pytest.raises(ProveviError, match="forbids enabling execution.llm_proxy_allowed_hosts"):
        _check_strict_omitted_field(("execution", "llm_proxy_allowed_hosts"), ["api.openai.com"])

    # Allowlist strict_default=("registry",) cannot be widened
    with pytest.raises(ProveviError, match="forbids widening execution.allowed_image_sources"):
        _check_strict_omitted_field(("execution", "allowed_image_sources"), ["registry", "local_daemon"])

    # Numeric cap strict_default check branch
    synthetic_cap = PolicyField(("execution", "max_timeout"), "cap", strict_default=60)
    monkeypatch.setitem(_STRICT_OMITTED_FIELDS, ("execution", "max_timeout"), synthetic_cap)
    _check_strict_omitted_field(("execution", "max_timeout"), 30)
    with pytest.raises(ProveviError, match="forbids raising execution.max_timeout above default 60"):
        _check_strict_omitted_field(("execution", "max_timeout"), 120)

    # Added subtree recurses and enforces strict defaults
    with pytest.raises(ProveviError, match="forbids enabling execution.allow_external_images"):
        _check_strict_added_subtree(("execution",), {"allow_external_images": True})

    # Control loosening catches widening caps, bools, lists, denylists, and omitted strict cap defaults
    import provevi.profiles as profiles_mod

    patched_fields = tuple(
        synthetic_cap if pf.path == ("execution", "max_timeout") else pf for pf in profiles_mod.POLICY_FIELDS
    )
    monkeypatch.setattr(profiles_mod, "POLICY_FIELDS", patched_fields)
    omitted_cap_warnings = _check_control_loosening({}, {"execution": {"max_timeout": 120}})
    assert any("omitted strict default" in w for w in omitted_cap_warnings)

    warnings = _check_control_loosening(
        {
            "execution": {"max_timeout": 60, "allow_external_images": False},
            "tools": {"denied_tools": ["rm"]},
        },
        {
            "execution": {"max_timeout": 120, "allow_external_images": True},
            "tools": {"denied_tools": []},
        },
    )
    assert any("max_timeout" in w for w in warnings)
    assert any("allow_external_images" in w for w in warnings)
    assert any("denied_tools" in w for w in warnings)


def test_experiment_commit_reuses_pin_on_nothing_to_commit(tmp_path: Path) -> None:
    """_commit_if_supported handles typed NothingToCommit by reusing the existing folder pin."""
    from provevi.experiments import _commit_if_supported

    ver_root = tmp_path / "ver"
    folder = ver_root / "exp" / "acme" / "ops" / "dev" / "e1"
    folder.mkdir(parents=True)
    (folder / "experiment.yaml").write_text("name: e1\n", encoding="utf-8")
    cat = Catalog(
        {
            "stores": {"local": {"driver": "file", "root": str(ver_root)}},
            "schemes": {
                "experiment": {
                    "parts": ["org", "domain", "env"],
                    "rest": "path",
                    "target": "local:///exp/{org}/{domain}/{env}/{path}",
                }
            },
        }
    )
    first_pin = _commit_if_supported(
        cat,
        "experiment://acme/ops/dev/e1",
        "initial",
        fallback_uri="experiment://acme/ops/dev/e1/experiment.yaml",
    )
    second_pin = _commit_if_supported(
        cat,
        "experiment://acme/ops/dev/e1",
        "unchanged",
        fallback_uri="experiment://acme/ops/dev/e1/experiment.yaml",
    )
    assert "?at=commit:" in first_pin
    assert second_pin == first_pin


def test_profile_container_registry_normalizes_docker_hub_aliases(tmp_path: Path) -> None:
    """ProfilePolicy.check_image normalizes index.docker.io and registry-1.docker.io via provcat.shared."""
    cat = Catalog(
        {
            "stores": {"local": {"driver": "file", "root": str(tmp_path / "cat")}},
            "schemes": {
                "profile": {
                    "parts": ["org", "domain", "env"],
                    "rest": "path",
                    "target": "local:///profiles/{org}/{domain}/{env}/{path}",
                }
            },
        }
    )
    write_profile(
        cat,
        "profile://acme/ops/dev/base",
        {
            "api_version": "provevi.profile/v1",
            "kind": "governance_profile",
            "metadata": {"name": "base"},
            "execution": {
                "allowed_image_registries": ["index.docker.io"],
                "allowed_image_sources": ["registry"],
            },
        },
        message="add base profile",
    )
    resolved = read_profile_chain(cat, "profile://acme/ops/dev/base")
    pol = compile_profile_policy(resolved)
    pol.check_image(
        "image://acme/ops/dev/worker",
        origin="own",
        source_kind="registry",
        resolved_ref="registry-1.docker.io/library/python@sha256:" + "a" * 64,
        mode="strict",
    )
    with pytest.raises(ProveviError, match="allowed registries"):
        pol.check_image(
            "image://acme/ops/dev/worker",
            origin="own",
            source_kind="registry",
            resolved_ref="ghcr.io/acme/worker@sha256:" + "a" * 64,
            mode="strict",
        )
