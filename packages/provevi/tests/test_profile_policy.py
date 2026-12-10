"""Unit tests for recursive profile resolution, loosening warnings and ProfilePolicy enforcement."""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml

from provcat import Catalog, YamlConfig
from provevi import (
    NETWORK_MODES,
    ProfilePolicy,
    ProveviError,
    compile_profile_policy,
    read_profile_chain,
    resolve_profile,
)


def _profile_catalog(tmp_path: Path) -> Catalog:
    root = tmp_path / "store"
    root.mkdir(parents=True, exist_ok=True)
    cfg_path = tmp_path / "catalog.yaml"
    cfg_path.write_text(
        yaml.safe_dump(
            {
                "stores": {"local": {"driver": "file", "root": str(root)}},
                "schemes": {
                    "profile": {
                        "parts": ["org", "domain", "env", "name"],
                        "rest": "path",
                        "target": "local:///profiles/{org}/{domain}/{env}/{name}/{path}",
                    }
                },
                "cache": {"root": str(tmp_path / "cache")},
            }
        ),
        encoding="utf-8",
    )
    return Catalog.open(YamlConfig(cfg_path, writable=True))


def test_recursive_merge_nested_origins_and_strict_overrides() -> None:
    """resolve_profile deep-merges nested mappings, records dotted field_origins, and enforces strict parents."""
    parent = {
        "metadata": {"name": "enterprise-base"},
        "inheritance": {"override_policy": "additive"},
        "sandbox": {
            "required": True,
            "network": {"mode": "none", "egress_proxy": "http://proxy.internal"},
            "read_only_rootfs": True,
        },
        "data": {"db": {"read_only": True, "max_rows": 100}},
        "execution": {"allowed_models": ["openai/gpt-4o-mini"], "max_timeout": 60},
    }
    child = {
        "metadata": {"name": "child-tight"},
        "sandbox": {"network": {"mode": "none"}, "per_node_isolation": True},
        "data": {"db": {"max_rows": 50}},
        "execution": {"max_timeout": 30},
    }
    res = resolve_profile(child, parent, parent_uri="profile://acme/platform/dev/enterprise-base")
    assert res.resolved["sandbox"]["network"]["egress_proxy"] == "http://proxy.internal"
    assert res.resolved["sandbox"]["network"]["mode"] == "none"
    assert res.resolved["sandbox"]["read_only_rootfs"] is True
    assert res.resolved["sandbox"]["per_node_isolation"] is True
    assert res.resolved["data"]["db"] == {"read_only": True, "max_rows": 50}
    assert res.field_origins["sandbox.network.egress_proxy"] == "inherited"
    assert res.field_origins["sandbox.network.mode"] == "overridden"
    assert res.field_origins["data.db.read_only"] == "inherited"
    assert res.field_origins["data.db.max_rows"] == "overridden"
    assert res.warnings == ()

    # Child dict replacing parent scalar and scalar replacing parent dict work cleanly.
    mixed = resolve_profile(
        {"sandbox": {"network": "off", "extra": {"a": 1}}},
        {"sandbox": {"network": {"mode": "none"}, "extra": "scalar"}},
        parent_uri="profile://acme/platform/dev/p",
    )
    assert mixed.resolved["sandbox"]["network"] == "off"
    assert mixed.resolved["sandbox"]["extra"] == {"a": 1}

    # Strict parent rejects overriding any nested leaf key.
    strict_parent = {
        "inheritance": {"override_policy": "strict"},
        "data": {"db": {"read_only": True, "max_rows": 100}},
    }
    with pytest.raises(ProveviError, match="data.db.max_rows"):
        resolve_profile({"data": {"db": {"max_rows": 50}}}, strict_parent, parent_uri="profile://acme/p/dev/strict")

    # Strict parent allows identical nested values and adding brand-new sibling keys.
    strict_ok = resolve_profile(
        {"data": {"db": {"read_only": True, "timeout_s": 10}}},
        strict_parent,
        parent_uri="profile://acme/p/dev/strict",
    )
    assert strict_ok.resolved["data"]["db"] == {"read_only": True, "max_rows": 100, "timeout_s": 10}


def test_extended_control_loosening_warnings() -> None:
    """Loosening nested sandbox, data, numeric cap, allowlist and denylist controls emits warnings."""
    parent = {
        "inheritance": {"override_policy": "additive"},
        "sandbox": {
            "network_mode": "none",
            "read_only_rootfs": True,
            "allow_privileged": False,
            "per_node_isolation": True,
        },
        "data": {"db": {"read_only": True, "max_rows": 50}},
        "execution": {
            "max_timeout": 30,
            "max_request_limit": 10,
            "allowed_models": ["openai/gpt-4o-mini"],
            "denied_models": ["openai/gpt-4"],
            "allowed_backends": ["litellm"],
        },
        "tools": {"allowed_tools": ["grep_file"], "denied_tools": ["shell_exec"]},
        "access": {
            "allowed_schemes": ["dataset", "prompt"],
            "denied_schemes": ["file"],
            "allowed_mcp_servers": ["github"],
        },
    }
    child = {
        "sandbox": {
            "network_mode": "host",
            "read_only_rootfs": False,
            "allow_privileged": True,
            "per_node_isolation": False,
        },
        "data": {"db": {"read_only": False, "max_rows": None}},
        "execution": {
            "max_timeout": 120,
            "max_request_limit": None,
            "allowed_models": ["openai/gpt-4o-mini", "openai/gpt-4o"],
            "denied_models": [],
            "allowed_backends": None,
        },
        "tools": {"allowed_tools": [], "denied_tools": []},
        "access": {
            "allowed_schemes": ["dataset", "prompt", "file"],
            "denied_schemes": [],
            "allowed_mcp_servers": ["github", "slack"],
        },
    }
    res = resolve_profile(child, parent, parent_uri="profile://acme/platform/dev/base")
    joined = "\n".join(res.warnings)
    for expected in (
        "sandbox.network_mode",
        "sandbox.read_only_rootfs",
        "sandbox.allow_privileged",
        "sandbox.per_node_isolation",
        "data.db.read_only",
        "data.db.max_rows",
        "execution.max_timeout",
        "execution.max_request_limit",
        "execution.allowed_models",
        "execution.denied_models",
        "execution.allowed_backends",
        "tools.allowed_tools",
        "tools.denied_tools",
        "access.allowed_schemes",
        "access.denied_schemes",
        "access.allowed_mcp_servers",
    ):
        assert expected in joined, f"missing loosening warning for {expected}"


def test_compile_profile_policy_and_enforcement(tmp_path: Path) -> None:
    """compile_profile_policy builds ProfilePolicy from dicts, resolutions and chains and enforces all checks."""
    assert NETWORK_MODES == ("none", "internal", "host")

    cat = _profile_catalog(tmp_path)
    base_uri = "profile://acme/platform/dev/base"
    child_uri = "profile://acme/risk/dev/strict-app"
    base_doc = {
        "metadata": {"name": "base"},
        "sandbox": {
            "required_by_default": True,
            "network_mode": "internal",
            "read_only_rootfs": True,
            "allow_privileged": False,
            "per_node_isolation": True,
        },
        "access": {
            "access_broker_required": True,
            "ambient_credentials_allowed": False,
            "allowed_schemes": ["dataset", "model", "prompt", "mcp"],
            "denied_schemes": ["file"],
            "allowed_mcp_servers": ["github"],
        },
        "evidence": {"bundle_required": True},
        "data": {"db": {"read_only": True, "max_rows": 250}},
        "execution": {
            "allowed_models": ["openai/gpt-4o-mini"],
            "denied_models": ["openai/gpt-4"],
            "allowed_backends": ["litellm", "pydantic-ai"],
            "max_timeout": 45.0,
            "max_request_limit": 8,
        },
        "tools": {"allowed_tools": ["grep_file", "add_note"], "denied_tools": ["shell_exec"]},
    }
    child_doc = {
        "metadata": {"name": "strict-app"},
        "inheritance": {"parent": base_uri},
        "sandbox": {"network_mode": "none"},
    }
    cat.put(f"{base_uri}/profile.yaml", yaml.safe_dump(base_doc).encode("utf-8"))
    cat.put(f"{child_uri}/profile.yaml", yaml.safe_dump(child_doc).encode("utf-8"))
    chain = read_profile_chain(cat, child_uri)
    policy = compile_profile_policy(chain)
    assert isinstance(policy, ProfilePolicy)
    assert policy.network_mode == "none"
    assert policy.read_only_rootfs is True
    assert policy.allow_privileged is False
    assert policy.per_node_isolation is True
    assert policy.sandbox_required is True
    assert policy.access_broker_required is True
    assert policy.ambient_credentials_allowed is False
    assert policy.bundle_required is True
    assert policy.db_read_only is True
    assert policy.max_rows == 250
    assert policy.max_timeout == 45.0
    assert policy.max_request_limit == 8
    assert policy.profile_sha256 == chain.resolution.sha256
    assert policy.as_dict()["network_mode"] == "none"

    # Also compiles from ProfileResolution and raw Mapping.
    pol_from_res = compile_profile_policy(chain.resolution, profile_pin=child_uri)
    assert pol_from_res.profile_pin == child_uri
    pol_from_map = compile_profile_policy({"sandbox": {"network_mode": "internal"}, "data": {"db": {"max_rows": 10}}})
    assert pol_from_map.network_mode == "internal"
    assert pol_from_map.max_rows == 10

    # check_network_mode
    policy.check_network_mode("none")
    with pytest.raises(ProveviError, match="network_mode must be one of"):
        policy.check_network_mode("bridge")
    with pytest.raises(ProveviError, match="forbids network_mode 'host'"):
        policy.check_network_mode("host")

    # check_runtime
    policy.check_runtime(topology="subprocess", network_mode="none")
    policy.check_runtime(topology="compose", network_mode="none", read_only_rootfs=True, node_count=3)
    with pytest.raises(ProveviError, match="forbids topology 'in_process'"):
        policy.check_runtime(topology="in_process", network_mode="none")
    with pytest.raises(ProveviError, match="requires read_only_rootfs=True"):
        policy.check_runtime(topology="single_container", network_mode="none", read_only_rootfs=False)
    with pytest.raises(ProveviError, match="forbids privileged"):
        policy.check_runtime(topology="single_container", network_mode="none", read_only_rootfs=True, privileged=True)
    with pytest.raises(ProveviError, match="requires per_node_isolation"):
        policy.check_runtime(topology="single_container", network_mode="none", read_only_rootfs=True, node_count=2)

    # check_backend, check_model, check_tool
    policy.check_backend("litellm")
    with pytest.raises(ProveviError, match="forbids backend"):
        policy.check_backend("custom-backend")

    policy.check_model("openai/gpt-4o-mini")
    with pytest.raises(ProveviError, match="denies model"):
        policy.check_model("openai/gpt-4")
    with pytest.raises(ProveviError, match="forbids model"):
        policy.check_model("anthropic/claude-3-5-haiku")

    policy.check_tool("grep_file")
    with pytest.raises(ProveviError, match="denies tool"):
        policy.check_tool("shell_exec")
    with pytest.raises(ProveviError, match="forbids tool"):
        policy.check_tool("web_fetch")

    # check_uri_scheme
    policy.check_uri_scheme("dataset")
    policy.check_uri_scheme("mcp", mcp_server="github")
    with pytest.raises(ProveviError, match="denies URI scheme"):
        policy.check_uri_scheme("file")
    with pytest.raises(ProveviError, match="forbids URI scheme"):
        policy.check_uri_scheme("s3")
    with pytest.raises(ProveviError, match="forbids mcp server"):
        policy.check_uri_scheme("mcp", mcp_server="evil-server")

    # check_limits
    policy.check_limits({"timeout": 30, "request_limit": 5})
    with pytest.raises(ProveviError, match="max_timeout"):
        policy.check_limits({"timeout": 90})
    with pytest.raises(ProveviError, match="max_timeout"):
        policy.check_limits({"timeout": True})
    with pytest.raises(ProveviError, match="max_request_limit"):
        policy.check_limits({"request_limit": 99})
    with pytest.raises(ProveviError, match="max_request_limit"):
        policy.check_limits({"request_limit": True})

    # Validation errors on malformed inputs to compile_profile_policy
    with pytest.raises(ProveviError, match="cannot compile ProfilePolicy"):
        compile_profile_policy("not-a-profile")  # type: ignore[arg-type]
    with pytest.raises(ProveviError, match="sandbox.network_mode"):
        compile_profile_policy({"sandbox": {"network_mode": "invalid"}})
    with pytest.raises(ProveviError, match="must be true or false"):
        compile_profile_policy({"sandbox": {"read_only_rootfs": "yes"}})
    with pytest.raises(ProveviError, match="positive integer"):
        compile_profile_policy({"data": {"db": {"max_rows": -1}}})
    with pytest.raises(ProveviError, match="positive integer"):
        compile_profile_policy({"data": {"db": {"max_rows": True}}})
    with pytest.raises(ProveviError, match="positive number"):
        compile_profile_policy({"execution": {"max_timeout": 0}})
    with pytest.raises(ProveviError, match="list of non-empty strings"):
        compile_profile_policy({"tools": {"allowed_tools": "grep_file"}})


def test_r1_alias_bypass_case_schemes_and_model_uri_matching() -> None:
    """Canonical profile keys enforce strict/additive checks; legacy aliases are ignored; URIs normalize."""
    # Canonical keys: strict parent rejects overriding canonical keys directly.
    strict_parent = {
        "inheritance": {"override_policy": "strict"},
        "sandbox": {"network_mode": "none"},
        "data": {"db": {"max_rows": 100, "read_only": True}},
    }
    with pytest.raises(ProveviError, match="sandbox.network_mode"):
        resolve_profile({"sandbox": {"network_mode": "host"}}, strict_parent)
    with pytest.raises(ProveviError, match="data.db.max_rows"):
        resolve_profile({"data": {"db": {"max_rows": 1000}}}, strict_parent)
    with pytest.raises(ProveviError, match="data.db.read_only"):
        resolve_profile({"data": {"db": {"read_only": False}}}, strict_parent)

    # Canonical keys: additive parent warns on loosening and compile_profile_policy uses canonical keys only.
    add_parent = {
        "inheritance": {"override_policy": "additive"},
        "sandbox": {"network_mode": "none"},
        "data": {"db": {"max_rows": 100, "read_only": True}},
    }
    res = resolve_profile(
        {"sandbox": {"network_mode": "host"}, "data": {"db": {"max_rows": 1000, "read_only": False}}},
        add_parent,
    )
    joined = "\n".join(res.warnings)
    assert "sandbox.network_mode loosened from 'none' to 'host'" in joined
    assert "data.db.max_rows raised from 100 to 1000" in joined
    assert "data.db.read_only loosened from True to False" in joined
    compiled = compile_profile_policy(res)
    assert compiled.network_mode == "host"
    assert compiled.max_rows == 1000
    assert compiled.db_read_only is False

    # Retired alias keys are ignored by compile_profile_policy.
    legacy_only = compile_profile_policy(
        {"sandbox": {"network": {"mode": "internal"}}, "data": {"max_rows": 10, "read_only": True}}
    )
    assert legacy_only.network_mode is None
    assert legacy_only.max_rows is None
    assert legacy_only.db_read_only is False

    # MF-3: uppercase schemes are normalized both in compile_profile_policy and manual ProfilePolicy
    pol_schemes = compile_profile_policy({"access": {"allowed_schemes": ["DATASET"], "denied_schemes": ["S3"]}})
    assert pol_schemes.allowed_schemes == ("dataset",)
    assert pol_schemes.denied_schemes == ("s3",)
    pol_schemes.check_uri_scheme("dataset")
    with pytest.raises(ProveviError, match="denies URI scheme 's3'"):
        pol_schemes.check_uri_scheme("s3")
    manual_pol = ProfilePolicy(denied_schemes=("S3",), allowed_schemes=("DATASET",))
    manual_pol.check_uri_scheme("dataset")
    with pytest.raises(ProveviError, match="denies URI scheme 's3'"):
        manual_pol.check_uri_scheme("s3")

    # MF-3: model:// URI selector/trailing-slash/model.yaml canonicalization in check_model
    pol_models = compile_profile_policy(
        {
            "execution": {
                "denied_models": ["model://acme/fin/dev/bad"],
                "allowed_models": ["model://acme/fin/dev/good?at=commit:1234567", "model://acme/fin/dev/anyver"],
            }
        }
    )
    for denied_variant in (
        "model://acme/fin/dev/bad",
        "model://acme/fin/dev/bad/",
        "model://acme/fin/dev/bad/model.yaml",
        "model://acme/fin/dev/bad?at=commit:1234567",
    ):
        with pytest.raises(ProveviError, match="denies model"):
            pol_models.check_model(denied_variant)
    pol_models.check_model("model://acme/fin/dev/good?at=commit:1234567")
    pol_models.check_model("model://acme/fin/dev/good/?at=commit:1234567")
    pol_models.check_model("model://acme/fin/dev/good/model.yaml?at=commit:1234567")
    pol_models.check_model("model://acme/fin/dev/good?at=commit%3A1234567")
    with pytest.raises(ProveviError, match="forbids model"):
        pol_models.check_model("model://acme/fin/dev/good?at=commit:abcdef0")
    pol_models.check_model("model://acme/fin/dev/anyver?at=commit:abcdef0")

    # MF-R2-2: pinned denied_models cannot be bypassed via trailing /, /model.yaml, %3A or pinned_model_uri
    pol_pin_deny = compile_profile_policy(
        {"execution": {"denied_models": ["model://acme/fin/dev/bad?at=commit:1234567"]}}
    )
    for variant in (
        "model://acme/fin/dev/bad?at=commit:1234567",
        "model://acme/fin/dev/bad/?at=commit:1234567",
        "model://acme/fin/dev/bad/model.yaml?at=commit:1234567",
        "model://acme/fin/dev/bad/MODEL.YAML?at=commit:1234567",
        "model://acme/fin/dev/bad?at=commit%3A1234567",
    ):
        with pytest.raises(ProveviError, match="denies model"):
            pol_pin_deny.check_model(variant)
    # Unpinned model:// whose resolved pinned_model_uri matches the denied pin is blocked
    with pytest.raises(ProveviError, match="denies model"):
        pol_pin_deny.check_model(
            "model://acme/fin/dev/bad",
            pinned_model_uri="model://acme/fin/dev/bad/model.yaml?at=commit:1234567",
            resolved_model_id="openai/gpt-4o-mini",
        )
    # Different commit is not denied
    pol_pin_deny.check_model("model://acme/fin/dev/bad?at=commit:abcdef0")

    # Cover denylist cleared (non-list), _canonical_model_folder fallbacks and URI-only preread allowlist check.
    from provevi.profiles import _canonical_model_folder, _check_model_uri_preread

    res_cleared = resolve_profile(
        {"sandbox": {"network_mode": None}, "tools": {"denied_tools": None}},
        {
            "inheritance": {"override_policy": "additive"},
            "sandbox": {"network_mode": "none"},
            "tools": {"denied_tools": ["shell_exec"]},
        },
    )
    assert any("sandbox.network_mode cleared from 'none'" in w for w in res_cleared.warnings)
    assert any("tools.denied_tools denylist cleared" in w for w in res_cleared.warnings)
    assert _canonical_model_folder("openai/gpt-4o-mini") == ("openai/gpt-4o-mini", None)
    assert _canonical_model_folder("model://acme/bad uri\x00?at=commit:123") == (
        "model://acme/bad uri\x00",
        "at=commit:123",
    )
    with pytest.raises(ProveviError, match="forbids model"):
        _check_model_uri_preread(
            ProfilePolicy(allowed_models=("model://acme/fin/dev/only",)),
            "model://acme/fin/dev/other",
        )


def test_phase_a_surfaces_mcp_uri_and_convert_wrapped_profile() -> None:
    """ProfilePolicy enforces surfaces + canonical mcp:// URIs; convert_wrapped_profile unwraps metadata leaves."""
    from provevi import convert_wrapped_profile

    # 1. Surface allowlist & external_facing controls in compile_profile_policy + check_surface
    pol = compile_profile_policy(
        {
            "surfaces": {
                "allowed_surface_types": ["react_app", "cli"],
                "external_facing_allowed": False,
            },
            "access": {
                "allowed_mcp_servers": ["github", "mcp://acme/fin/dev/billing"],
            },
        }
    )
    assert pol.allowed_surface_types == ("react_app", "cli")
    assert pol.external_facing_allowed is False
    as_d = pol.as_dict()
    assert as_d["allowed_surface_types"] == ["react_app", "cli"]
    assert as_d["external_facing_allowed"] is False

    pol.check_surface("react_app")
    pol.check_surface("cli", external_facing=False)
    with pytest.raises(ProveviError, match="non-empty string"):
        pol.check_surface("   ")
    with pytest.raises(ProveviError, match="forbids surface 'slack_bot'"):
        pol.check_surface("slack_bot")
    with pytest.raises(ProveviError, match="forbids external-facing surface"):
        pol.check_surface("react_app", external_facing=True)

    ext_ok = compile_profile_policy({"surfaces": {"external_facing_allowed": True}})
    ext_ok.check_surface("react_app", external_facing=True)

    # 2. Inheritance control-loosening check on surfaces.allowed_surface_types
    parent = {
        "inheritance": {"override_policy": "additive"},
        "surfaces": {"allowed_surface_types": ["cli"]},
    }
    res_add = resolve_profile({"surfaces": {"allowed_surface_types": ["cli", "react_app"]}}, parent)
    assert any("surfaces.allowed_surface_types allowlist widened" in w for w in res_add.warnings)

    strict_parent = {
        "inheritance": {"override_policy": "strict"},
        "surfaces": {"allowed_surface_types": ["cli"]},
    }
    with pytest.raises(ProveviError, match="surfaces.allowed_surface_types"):
        resolve_profile({"surfaces": {"allowed_surface_types": ["cli", "react_app"]}}, strict_parent)

    # 3. Canonical mcp://org/domain/env/name matching alongside short server name matching
    pol.check_uri_scheme("mcp", mcp_server="github", mcp_uri="mcp://acme/fin/dev/github")
    pol.check_uri_scheme("mcp", mcp_server="billing", mcp_uri="mcp://acme/fin/dev/billing")
    with pytest.raises(ProveviError, match="forbids mcp server"):
        pol.check_uri_scheme("mcp", mcp_server="billing", mcp_uri="mcp://acme/fin/prod/billing")

    # 4. convert_wrapped_profile unwraps {value, type, description, ...} leaves and warns on dropped sections
    wrapped = {
        "metadata": {"name": {"value": "Navigator Profile", "type": "string", "description": "Display name"}},
        "sandbox": {
            "network_mode": {"value": "none", "type": "string", "allowed_values": ["none", "internal"]},
            "read_only_rootfs": {"value": True, "type": "boolean"},
        },
        "surfaces": {
            "allowed_surface_types": {
                "value": [{"value": "react_app", "type": "string"}, "api"],
                "type": "list",
            },
            "external_facing_allowed": {"value": True, "type": "boolean"},
        },
        "custom_extra_section": {"foo": {"value": "bar", "type": "string"}},
        "another_unknown": 42,
    }
    flat, warnings = convert_wrapped_profile(wrapped, where="imported.yaml")
    assert flat["metadata"] == {"name": "Navigator Profile"}
    assert flat["sandbox"] == {"network_mode": "none", "read_only_rootfs": True}
    assert flat["surfaces"] == {
        "allowed_surface_types": ["react_app", "api"],
        "external_facing_allowed": True,
    }
    assert "custom_extra_section" not in flat
    assert "another_unknown" not in flat
    assert len(warnings) == 2
    assert any("custom_extra_section" in w for w in warnings)
    assert any("another_unknown" in w for w in warnings)

    # 5. MF-5 & MF-9: external surface names, wrapper validation, and non-mapping section refusal
    no_ext_only = compile_profile_policy({"surfaces": {"external_facing_allowed": False}})
    with pytest.raises(ProveviError, match="forbids external-facing surface"):
        no_ext_only.check_surface("public_web")
    with pytest.raises(ProveviError, match="sandbox must be a mapping"):
        convert_wrapped_profile({"sandbox": {"value": "disabled", "type": "string"}})
    with pytest.raises(ProveviError, match="required profile field"):
        convert_wrapped_profile({"sandbox": {"network_mode": {"value": None, "required": True}}})
    with pytest.raises(ProveviError, match="declared wrapper type"):
        convert_wrapped_profile({"sandbox": {"read_only_rootfs": {"value": "yes", "type": "boolean"}}})
    with pytest.raises(ProveviError, match="not in allowed_values"):
        convert_wrapped_profile(
            {"sandbox": {"network_mode": {"value": "host", "type": "string", "allowed_values": ["none", "internal"]}}}
        )
    with pytest.raises(ProveviError, match="not in allowed_values"):
        convert_wrapped_profile(
            {
                "surfaces": {
                    "allowed_surface_types": {
                        "value": ["cli", "evil"],
                        "type": "list",
                        "allowed_values": ["cli", "api"],
                    }
                }
            }
        )
    with pytest.raises(ProveviError, match="unknown metadata keys"):
        convert_wrapped_profile({"sandbox": {"network_mode": {"value": "none", "bogus_meta": 1}}})
    flat_def, _ = convert_wrapped_profile(
        {"sandbox": {"network_mode": {"value": None, "default": "none", "type": "string"}}}
    )
    assert flat_def["sandbox"]["network_mode"] == "none"
    # Wrapped leaf without 'type' skips type checking cleanly
    flat_notype, _ = convert_wrapped_profile({"sandbox": {"network_mode": {"value": "none"}}})
    assert flat_notype["sandbox"]["network_mode"] == "none"

    with pytest.raises(ProveviError, match="must be a mapping"):
        convert_wrapped_profile(["not", "a", "mapping"])  # type: ignore[arg-type]
