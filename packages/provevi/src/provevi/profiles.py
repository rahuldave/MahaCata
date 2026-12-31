"""Inheritable governance and runtime profiles addressed by ``profile://`` URIs.

A profile is a YAML document (``profile.yaml``) stored in provcat under
``profile://org/domain/env/name``. A base profile defines organization
defaults, and a child profile overlays only the fields specific to a project
or user-facing app. ``resolve_profile()`` merges child over parent and emits a
field-level report flagging any loosened safety controls.
"""

from __future__ import annotations

import copy
import fnmatch
import math
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from urllib.parse import unquote

import yaml

from provcat import IMAGE_SOURCE_KINDS, normalize_registry_host
from .errors import ProveviError
from .events import sha256_bytes

if TYPE_CHECKING:
    from provcat import Catalog

__all__ = [
    "AUTHORITY_LEVELS",
    "DEFAULT_HITL_DEADLINE_SECONDS",
    "HITL_QUORUM_POLICIES",
    "NETWORK_MODES",
    "OVERRIDE_POLICIES",
    "POLICY_FIELDS",
    "ApprovalRule",
    "HumanInLoopPolicy",
    "PolicyField",
    "ProfileChainNode",
    "ProfileChainResult",
    "ProfilePolicy",
    "ProfileResolution",
    "compile_profile_policy",
    "convert_wrapped_profile",
    "read_profile",
    "read_profile_chain",
    "resolve_profile",
    "write_profile",
]

#: Ordered authority tiers from read-only retrieval to autonomous high-impact actions.
AUTHORITY_LEVELS: tuple[str, ...] = (
    "L0_RETRIEVE",
    "L1_DRAFT",
    "L2_RECOMMEND",
    "L3_LOW_RISK_ACTION",
    "L4_APPROVED_HIGH_IMPACT_ACTION",
    "L5_AUTONOMOUS_HIGH_IMPACT",
)

#: Ordered network isolation modes from strictest (none) to loosest (host).
NETWORK_MODES: tuple[str, ...] = ("none", "internal", "host")

#: Supported inheritance override modes on a base or child profile.
OVERRIDE_POLICIES: tuple[str, ...] = ("strict", "additive", "replace_allowed")

#: Supported approval quorum policies in ``human_in_loop.approval_rules``.
HITL_QUORUM_POLICIES: tuple[str, ...] = ("first",)

#: Default wait deadline in seconds when ``human_in_loop.default_deadline_seconds`` is omitted.
DEFAULT_HITL_DEADLINE_SECONDS: int = 86400

#: Maximum wait deadline in seconds accepted in ``human_in_loop`` policy fields (10 years).
MAX_HITL_DEADLINE_SECONDS: int = 315_360_000

_HITL_SECTION_KEYS = frozenset({"enabled", "default_deadline_seconds", "forbid_self_approval", "approval_rules"})
_HITL_RULE_KEYS = frozenset(
    {"id", "mcp_server", "tools", "required_roles", "forbid_self_approval", "quorum_policy", "deadline_seconds"}
)

_UNSET = object()


@dataclass(frozen=True)
class PolicyField:
    """Declarative inheritance and strict-default metadata for one profile policy field."""

    path: tuple[str, ...]  # Nested YAML path such as ("execution", "allow_external_images")
    kind: str  # "bool", "cap", "allowlist", "optin_list", or "denylist"
    looser_bool: bool | None = None  # For kind=="bool": value that loosens privilege (True or False)
    strict_default: Any = _UNSET  # Omitted-parent strict default (False, (), ("registry",), or numeric ceiling)
    strip_chars: str = "/"  # Trailing characters stripped when normalizing list items


#: Single declarative policy field table driving loosening checks and strict omitted-key guards.
POLICY_FIELDS: tuple[PolicyField, ...] = (
    PolicyField(("surfaces", "external_facing_allowed"), "bool", looser_bool=True),
    PolicyField(("access", "ambient_credentials_allowed"), "bool", looser_bool=True),
    PolicyField(("access", "access_broker_required"), "bool", looser_bool=False),
    PolicyField(("sandbox", "required_by_default"), "bool", looser_bool=False),
    PolicyField(("sandbox", "read_only_rootfs"), "bool", looser_bool=False),
    PolicyField(("sandbox", "allow_privileged"), "bool", looser_bool=True),
    PolicyField(("sandbox", "per_node_isolation"), "bool", looser_bool=False),
    PolicyField(("evidence", "bundle_required"), "bool", looser_bool=False),
    PolicyField(("data", "db", "read_only"), "bool", looser_bool=False),
    PolicyField(("execution", "allow_dirty_code"), "bool", looser_bool=True),
    PolicyField(("execution", "allow_code_mode"), "bool", looser_bool=True, strict_default=False),
    PolicyField(("execution", "allow_external_images"), "bool", looser_bool=True, strict_default=False),
    PolicyField(("execution", "image_auto_register"), "bool", looser_bool=True, strict_default=False),
    PolicyField(("execution", "require_cataloged_images"), "bool", looser_bool=False),
    PolicyField(("execution", "llm_proxy_enabled"), "bool", looser_bool=True),
    PolicyField(("delegation", "enabled"), "bool", looser_bool=True),
    PolicyField(("human_in_loop", "enabled"), "bool", looser_bool=False),
    PolicyField(("human_in_loop", "forbid_self_approval"), "bool", looser_bool=False),
    PolicyField(("data", "db", "max_rows"), "cap"),
    PolicyField(("human_in_loop", "default_deadline_seconds"), "cap", strict_default=DEFAULT_HITL_DEADLINE_SECONDS),
    PolicyField(("execution", "max_timeout"), "cap"),
    PolicyField(("execution", "max_request_limit"), "cap"),
    PolicyField(("execution", "rlm_max_calls"), "cap", strict_default=64),
    PolicyField(("execution", "rlm_max_concurrency"), "cap", strict_default=4),
    PolicyField(("execution", "rlm_max_total_tokens"), "cap"),
    PolicyField(("execution", "rlm_max_cost_usd"), "cap"),
    PolicyField(("execution", "code_mode_max_turns"), "cap", strict_default=16),
    PolicyField(("execution", "code_mode_turn_timeout_s"), "cap", strict_default=60.0),
    PolicyField(("execution", "code_mode_inline_stdout_bytes"), "cap", strict_default=4096),
    PolicyField(("execution", "code_mode_max_turn_output_bytes"), "cap", strict_default=16_777_216),
    PolicyField(("delegation", "max_depth"), "cap"),
    PolicyField(("delegation", "max_fanout"), "cap"),
    PolicyField(("delegation", "max_budget_usd"), "cap"),
    PolicyField(("surfaces", "allowed_surface_types"), "allowlist"),
    PolicyField(("tools", "allowed_tools"), "allowlist"),
    PolicyField(("execution", "allowed_models"), "allowlist"),
    PolicyField(("execution", "rlm_allowed_models"), "allowlist"),
    PolicyField(("execution", "allowed_backends"), "allowlist"),
    PolicyField(("execution", "allowed_code_uris"), "allowlist"),
    PolicyField(("execution", "allowed_runtimes"), "allowlist"),
    PolicyField(("execution", "allowed_images"), "allowlist"),
    PolicyField(("execution", "allowed_image_sources"), "allowlist", strict_default=("registry",)),
    PolicyField(("execution", "allowed_image_registries"), "allowlist"),
    PolicyField(("access", "allowed_schemes"), "allowlist"),
    PolicyField(("access", "allowed_mcp_servers"), "allowlist"),
    PolicyField(("access", "allowed_cross_env_mcps"), "optin_list", strict_default=(), strip_chars="/"),
    PolicyField(("execution", "llm_proxy_allowed_hosts"), "optin_list", strict_default=(), strip_chars="."),
    PolicyField(("tools", "denied_tools"), "denylist"),
    PolicyField(("execution", "denied_models"), "denylist"),
    PolicyField(("access", "denied_schemes"), "denylist"),
)

_STRICT_OMITTED_FIELDS: dict[tuple[str, ...], PolicyField] = {
    pf.path: pf for pf in POLICY_FIELDS if pf.strict_default is not _UNSET
}


def _check_strict_omitted_field(path: tuple[str, ...], val: Any) -> None:
    """Enforce a field's strict omitted-parent default when a child introduces a key missing from parent."""
    pf = _STRICT_OMITTED_FIELDS.get(path)
    if pf is None:
        return
    dotted = ".".join(path)
    if pf.kind == "bool" and pf.strict_default is False and val is True:
        raise ProveviError(f"strict parent profile forbids enabling {dotted}")
    if pf.kind == "optin_list" and pf.strict_default == () and val:
        raise ProveviError(f"strict parent profile forbids enabling {dotted}")
    if pf.kind == "allowlist" and isinstance(pf.strict_default, tuple) and isinstance(val, list):
        allowed = {str(x).strip().lower() for x in pf.strict_default}
        extra = [s for s in val if not isinstance(s, str) or s.strip().lower() not in allowed]
        if extra:
            raise ProveviError(f"strict parent profile forbids widening {dotted} with {extra!r}")
    if pf.kind == "cap" and isinstance(pf.strict_default, (int, float)) and not isinstance(pf.strict_default, bool):
        if val is None:
            raise ProveviError(f"strict parent profile forbids clearing {dotted} default {pf.strict_default!r}")
        if isinstance(val, (int, float)) and not isinstance(val, bool):
            if (isinstance(val, float) and not math.isfinite(val)) or val > pf.strict_default:
                val_desc = (
                    f"<int:{val.bit_length()}-bit>" if isinstance(val, int) and val.bit_length() > 1024 else repr(val)
                )
                raise ProveviError(
                    f"strict parent profile forbids raising {dotted} above default {pf.strict_default!r} to {val_desc}"
                )


def _check_strict_added_subtree(path: tuple[str, ...], val: Any) -> None:
    """Recursively enforce strict omitted-parent defaults across any subtree added by a child profile."""
    _check_strict_omitted_field(path, val)
    if isinstance(val, Mapping):
        for k, sub in val.items():
            _check_strict_added_subtree((*path, str(k)), sub)


_ALLOWED_TOP_KEYS = frozenset(
    {
        "api_version",
        "kind",
        "metadata",
        "inheritance",
        "catalog",
        "business",
        "surfaces",
        "users",
        "authority",
        "composition",
        "data",
        "access",
        "tools",
        "execution",
        "sandbox",
        "delegation",
        "human_in_loop",
        "evidence",
        "telemetry",
    }
)


def _canonical_profile_uri(uri: str) -> str:
    """Validate a profile:// logical URI (with optional ?at= selector)."""
    from provcat import UriError, parse

    if not isinstance(uri, str) or not uri.startswith("profile://"):
        raise ProveviError(f"{uri!r} is not a profile URI, which starts with profile://")
    try:
        parsed = parse(uri)
    except UriError as exc:
        raise ProveviError(f"{uri!r} is not a valid profile URI: {exc}") from exc
    if not parsed.authority or not parsed.segments:
        raise ProveviError(f"{uri}: a profile URI must include an org and name")
    return str(parsed)


_MAPPING_SECTIONS = frozenset(
    {
        "inheritance",
        "surfaces",
        "authority",
        "data",
        "access",
        "tools",
        "execution",
        "sandbox",
        "delegation",
        "human_in_loop",
        "evidence",
        "telemetry",
    }
)
_EXTERNAL_SURFACE_TYPES = frozenset({"public_web", "public_api", "external_web", "external_api"})


def _validate_profile_doc(doc: Any, where: str) -> dict[str, Any]:
    """Check that doc is a valid profile mapping with known top-level sections."""
    if not isinstance(doc, Mapping):
        raise ProveviError(f"{where}: profile document must be a mapping")
    unknown = sorted(set(doc) - _ALLOWED_TOP_KEYS, key=str)
    if unknown:
        raise ProveviError(f"{where}: unknown profile sections: {', '.join(map(str, unknown))}")
    for sec in _MAPPING_SECTIONS:
        sec_val = doc.get(sec)
        if sec_val is not None and not isinstance(sec_val, Mapping):
            raise ProveviError(f"{where}: {sec} must be a mapping")
    inh = doc.get("inheritance")
    if inh is not None:
        parent = inh.get("parent")
        if parent is not None:
            if not isinstance(parent, str) or not parent.strip():
                raise ProveviError(f"{where}: inheritance.parent must be null or a profile:// URI string")
            _split_profile_folder_and_file(_canonical_profile_uri(parent))
        pol = inh.get("override_policy")
        if pol is not None and pol not in OVERRIDE_POLICIES:
            raise ProveviError(f"{where}: override_policy must be one of {', '.join(OVERRIDE_POLICIES)}, not {pol!r}")
    auth = doc.get("authority")
    if isinstance(auth, Mapping) and auth.get("default_level") is not None:
        lvl = auth["default_level"]
        if lvl not in AUTHORITY_LEVELS:
            raise ProveviError(f"{where}: authority.default_level must be one of {', '.join(AUTHORITY_LEVELS)}")
    hil = doc.get("human_in_loop")
    if isinstance(hil, Mapping):
        _parse_human_in_loop_policy(hil, where=f"{where}: human_in_loop")
    return copy.deepcopy(dict(doc))


def _nested_get(doc: Mapping[str, Any], path: tuple[str, ...]) -> tuple[bool, Any]:
    """Fetch a nested key path from doc, returning (present, value)."""
    cur: Any = doc
    for part in path:
        if not isinstance(cur, Mapping) or part not in cur:
            return False, None
        cur = cur[part]
    return True, cur


def _check_control_loosening(
    parent: Mapping[str, Any],
    resolved: Mapping[str, Any],
) -> list[str]:
    """Return human-readable warnings for any safety control loosened relative to parent."""
    warnings: list[str] = []
    for guarded_sec in (
        "authority",
        "surfaces",
        "access",
        "sandbox",
        "delegation",
        "human_in_loop",
        "evidence",
        "data",
        "execution",
        "tools",
    ):
        if isinstance(parent.get(guarded_sec), Mapping) and not isinstance(resolved.get(guarded_sec), Mapping):
            warnings.append(f"{guarded_sec} mapping was replaced or cleared ({resolved.get(guarded_sec)!r})")
    p_auth = parent.get("authority") if isinstance(parent.get("authority"), Mapping) else {}
    r_auth = resolved.get("authority") if isinstance(resolved.get("authority"), Mapping) else {}
    p_lvl = p_auth.get("default_level")
    r_lvl = r_auth.get("default_level")
    if p_lvl in AUTHORITY_LEVELS and r_lvl in AUTHORITY_LEVELS:
        if AUTHORITY_LEVELS.index(r_lvl) > AUTHORITY_LEVELS.index(p_lvl):
            warnings.append(f"authority.default_level loosened from {p_lvl} to {r_lvl}")
    elif p_lvl in AUTHORITY_LEVELS and r_lvl is None and isinstance(resolved.get("authority"), Mapping):
        warnings.append(f"authority.default_level cleared from {p_lvl}")

    for pf in POLICY_FIELDS:
        if pf.kind != "bool" or pf.looser_bool is None:
            continue
        dotted = ".".join(pf.path)
        p_ok, p_val = _nested_get(parent, pf.path)
        if p_ok and p_val is not None:
            if p_val == pf.looser_bool:
                continue
            r_ok, r_val = _nested_get(resolved, pf.path)
            if not r_ok or r_val is None:
                if isinstance(resolved.get(pf.path[0]), Mapping):
                    warnings.append(f"{dotted} cleared from {p_val!r}")
            elif r_val == pf.looser_bool:
                warnings.append(f"{dotted} loosened from {p_val!r} to {r_val!r}")
        elif pf.strict_default is False:
            _, r_val = _nested_get(resolved, pf.path)
            if r_val is True:
                warnings.append(f"{dotted} enabled from omitted strict default (False) to True")

    net_path = ("sandbox", "network_mode")
    p_ok, p_net = _nested_get(parent, net_path)
    if p_ok and p_net in NETWORK_MODES:
        r_ok, r_net = _nested_get(resolved, net_path)
        if not r_ok or r_net is None:
            if isinstance(resolved.get("sandbox"), Mapping):
                warnings.append(f"sandbox.network_mode cleared from {p_net!r}")
        elif r_net in NETWORK_MODES and NETWORK_MODES.index(r_net) > NETWORK_MODES.index(p_net):
            warnings.append(f"sandbox.network_mode loosened from {p_net!r} to {r_net!r}")

    for pf in POLICY_FIELDS:
        if pf.kind != "cap":
            continue
        p_ok, p_cap = _nested_get(parent, pf.path)
        dotted = ".".join(pf.path)
        if p_ok and isinstance(p_cap, (int, float)) and not isinstance(p_cap, bool):
            r_ok, r_cap = _nested_get(resolved, pf.path)
            if not r_ok or r_cap is None:
                if isinstance(resolved.get(pf.path[0]), Mapping):
                    warnings.append(f"{dotted} cleared from {p_cap!r}")
            elif isinstance(r_cap, (int, float)) and not isinstance(r_cap, bool) and r_cap > p_cap:
                warnings.append(f"{dotted} raised from {p_cap!r} to {r_cap!r}")
        elif isinstance(pf.strict_default, (int, float)) and not isinstance(pf.strict_default, bool):
            _, r_cap = _nested_get(resolved, pf.path)
            if isinstance(r_cap, (int, float)) and not isinstance(r_cap, bool) and r_cap > pf.strict_default:
                warnings.append(f"{dotted} raised above omitted strict default ({pf.strict_default!r}) to {r_cap!r}")

    for pf in POLICY_FIELDS:
        if pf.kind != "allowlist":
            continue
        p_ok, p_items = _nested_get(parent, pf.path)
        dotted = ".".join(pf.path)
        if p_ok and isinstance(p_items, list) and p_items:
            r_ok, r_items = _nested_get(resolved, pf.path)
            if not r_ok or not isinstance(r_items, list) or not r_items:
                if isinstance(resolved.get(pf.path[0]), Mapping):
                    warnings.append(f"{dotted} allowlist cleared from {p_items!r}")
            else:
                if pf.path == ("access", "allowed_mcp_servers"):
                    p_norm = {
                        item.strip().split("?", 1)[0].rstrip("/").lower()
                        for item in p_items
                        if isinstance(item, str) and item.strip()
                    }
                    added = [
                        item
                        for item in r_items
                        if not isinstance(item, str) or item.strip().split("?", 1)[0].rstrip("/").lower() not in p_norm
                    ]
                else:
                    added = [item for item in r_items if item not in p_items]
                if added:
                    warnings.append(f"{dotted} allowlist widened with {added!r}")
        elif (not p_ok or p_items is None) and isinstance(pf.strict_default, tuple) and pf.strict_default:
            _, r_items = _nested_get(resolved, pf.path)
            if isinstance(r_items, list):
                allowed = {str(x).strip().lower() for x in pf.strict_default}
                extra = [s for s in r_items if isinstance(s, str) and s.strip().lower() not in allowed]
                if extra:
                    warnings.append(
                        f"{dotted} widened beyond omitted strict default {list(pf.strict_default)!r} with {extra!r}"
                    )

    for pf in POLICY_FIELDS:
        if pf.kind != "optin_list":
            continue
        _, p_items = _nested_get(parent, pf.path)
        _, r_items = _nested_get(resolved, pf.path)
        if isinstance(r_items, list) and r_items:
            p_norm = {
                item.strip().split("?", 1)[0].rstrip(pf.strip_chars).lower()
                for item in (p_items if isinstance(p_items, list) else [])
                if isinstance(item, str) and item.strip()
            }
            added = [
                item
                for item in r_items
                if isinstance(item, str)
                and item.strip()
                and item.strip().split("?", 1)[0].rstrip(pf.strip_chars).lower() not in p_norm
            ]
            if added:
                warnings.append(f"{'.'.join(pf.path)} widened with {added!r}")

    for pf in POLICY_FIELDS:
        if pf.kind != "denylist":
            continue
        p_ok, p_items = _nested_get(parent, pf.path)
        if p_ok and isinstance(p_items, list) and p_items:
            r_ok, r_items = _nested_get(resolved, pf.path)
            dotted = ".".join(pf.path)
            if not r_ok or not isinstance(r_items, list):
                if isinstance(resolved.get(pf.path[0]), Mapping):
                    warnings.append(f"{dotted} denylist cleared from {p_items!r}")
            else:
                removed = [item for item in p_items if item not in r_items]
                if removed:
                    warnings.append(f"{dotted} denylist dropped {removed!r}")

    p_hil = parent.get("human_in_loop")
    r_hil = resolved.get("human_in_loop")
    if isinstance(p_hil, Mapping) and isinstance(r_hil, Mapping):
        warnings.extend(_check_human_in_loop_rule_loosening(p_hil.get("approval_rules"), r_hil.get("approval_rules")))

    return warnings


@dataclass(frozen=True)
class ProfileChainNode:
    """One profile document in an ordered inheritance chain from root ancestor to leaf child."""

    uri: str  # Canonical selectorless profile:// folder URI
    pinned_uri: str  # Resolved pinned catalog URI, or requested file URI on unversioned stores
    sha256: str  # SHA-256 hex digest of raw profile.yaml bytes
    doc: dict[str, Any]  # Raw validated YAML mapping for this profile

    def as_dict(self) -> dict[str, Any]:  # JSON-serializable dictionary
        """Return a JSON-serializable representation of this profile chain node."""
        return {
            "uri": self.uri,
            "pinned_uri": self.pinned_uri,
            "sha256": self.sha256,
            "doc": self.doc,
        }


@dataclass(frozen=True)
class ProfileChainResult:
    """Full inheritance chain and merged resolution returned by ``read_profile_chain()``."""

    raw_doc: dict[str, Any]  # Raw validated YAML mapping of the leaf child profile
    chain: tuple[ProfileChainNode, ...]  # Ordered ancestor chain [root, ..., child]
    resolution: ProfileResolution  # Merged profile resolution with accumulated warnings
    raw_yaml: str = ""  # Raw UTF-8 YAML text of the leaf child profile

    def as_dict(self) -> dict[str, Any]:  # JSON-serializable dictionary
        """Return a JSON-serializable representation of this profile chain result."""
        return {
            "raw_doc": self.raw_doc,
            "chain": [node.as_dict() for node in self.chain],
            "resolution": self.resolution.as_dict(),
            "raw_yaml": self.raw_yaml,
        }


@dataclass(frozen=True)
class ProfileResolution:
    """Resolved profile dictionary with per-field inheritance origins and control warnings."""

    resolved: dict[str, Any]  # Final merged profile document
    field_origins: dict[str, str]  # Dotted field path -> "inherited" | "overridden" | "added"
    warnings: tuple[str, ...]  # Control-loosening warnings requiring review
    sha256: str  # SHA-256 hex digest of canonical resolved YAML bytes
    parent_uri: str | None = None  # Parent profile URI if inheritance was applied

    def as_dict(self) -> dict[str, Any]:  # JSON-serializable dictionary
        """Return a JSON-serializable representation of this profile resolution."""
        return {
            "resolved": self.resolved,
            "field_origins": self.field_origins,
            "warnings": list(self.warnings),
            "sha256": self.sha256,
            "parent_uri": self.parent_uri,
        }


def _record_leaf_origins(prefix: str, value: Any, status: str, origins: dict[str, str]) -> None:
    """Recursively record dotted leaf paths in field_origins."""
    if isinstance(value, Mapping) and value:
        for k, v in value.items():
            sub = f"{prefix}.{k}" if prefix else str(k)
            _record_leaf_origins(sub, v, status, origins)
    elif prefix:
        origins[prefix] = status


def _deep_merge_section(
    sec: str,
    path: tuple[str, ...],
    p_val: dict[str, Any],
    c_val: Mapping[str, Any],
    *,
    policy: str,
    origins: dict[str, str],
) -> None:
    """Recursively merge child mapping c_val into parent mapping p_val while enforcing strict rules."""
    for k, v in c_val.items():
        sub_path = (*path, str(k))
        dotted = ".".join(sub_path)
        if policy == "strict" and sec == "inheritance" and k == "override_policy" and v != "strict":
            raise ProveviError("strict parent profile forbids weakening inheritance.override_policy")
        if k in p_val and isinstance(p_val[k], dict) and isinstance(v, Mapping):
            _deep_merge_section(sec, sub_path, p_val[k], v, policy=policy, origins=origins)
            continue
        if policy == "strict" and k not in p_val:
            _check_strict_added_subtree(sub_path, v)
        if policy == "strict" and sec == "human_in_loop":
            if k in p_val and v != p_val[k]:
                _check_strict_human_in_loop_override(k, p_val[k], v)
        elif policy == "strict" and k in p_val and sec not in ("metadata", "inheritance") and v != p_val[k]:
            raise ProveviError(f"strict parent profile forbids overriding {dotted}")
        status = "overridden" if k in p_val else "added"
        if isinstance(p_val.get(k), dict) and not isinstance(v, Mapping):
            prefix_dot = f"{dotted}."
            for stale_key in [ok for ok in origins if ok.startswith(prefix_dot)]:
                del origins[stale_key]
        p_val[k] = copy.deepcopy(v)
        _record_leaf_origins(dotted, v, status, origins)


def resolve_profile(
    child_doc: Mapping[str, Any],  # Child (or standalone base) profile mapping
    parent_doc: Mapping[str, Any] | None = None,  # Optional parent profile mapping to inherit from
    *,
    parent_uri: str | None = None,  # Optional parent profile URI for metadata
) -> ProfileResolution:  # Resolved profile with origins and warnings
    """Recursively merge a child profile over an optional parent profile and emit a resolution report."""
    child = _validate_profile_doc(child_doc, "child profile")
    origins: dict[str, str] = {}

    if parent_doc is None:
        for sec, val in child.items():
            _record_leaf_origins(sec, val, "added", origins)
        raw_bytes = yaml.safe_dump(child, sort_keys=False, allow_unicode=True).encode("utf-8")
        return ProfileResolution(
            resolved=child,
            field_origins=origins,
            warnings=(),
            sha256=sha256_bytes(raw_bytes),
            parent_uri=parent_uri,
        )

    parent = _validate_profile_doc(parent_doc, "parent profile")
    policy = "additive"
    if isinstance(parent.get("inheritance"), Mapping) and parent["inheritance"].get("override_policy"):
        policy = str(parent["inheritance"]["override_policy"])

    merged = copy.deepcopy(parent)
    for sec, val in parent.items():
        _record_leaf_origins(sec, val, "inherited", origins)

    for sec, c_val in child.items():
        if sec not in merged:
            if policy == "strict":
                _check_strict_added_subtree((str(sec),), c_val)
            merged[sec] = copy.deepcopy(c_val)
            _record_leaf_origins(sec, c_val, "added", origins)
            continue
        p_val = merged[sec]
        if isinstance(p_val, dict) and isinstance(c_val, Mapping):
            _deep_merge_section(sec, (str(sec),), p_val, c_val, policy=policy, origins=origins)
        else:
            if policy == "strict" and sec != "metadata" and c_val != p_val:
                raise ProveviError(f"strict parent profile forbids overriding {sec}")
            if isinstance(p_val, dict) and not isinstance(c_val, Mapping):
                prefix_dot = f"{sec}."
                for stale_key in [ok for ok in origins if ok.startswith(prefix_dot)]:
                    del origins[stale_key]
            merged[sec] = copy.deepcopy(c_val)
            origins[sec] = "overridden"

    warnings = tuple(_check_control_loosening(parent, merged))
    raw_bytes = yaml.safe_dump(merged, sort_keys=False, allow_unicode=True).encode("utf-8")
    return ProfileResolution(
        resolved=merged,
        field_origins=origins,
        warnings=warnings,
        sha256=sha256_bytes(raw_bytes),
        parent_uri=parent_uri,
    )


def _as_bool_opt(doc: Mapping[str, Any], path: tuple[str, ...], default: bool) -> bool:
    """Validate an optional boolean field at path or return default."""
    present, val = _nested_get(doc, path)
    if not present or val is None:
        return default
    if not isinstance(val, bool):
        raise ProveviError(f"profile {'.'.join(path)} must be true or false, not {val!r}")
    return val


def _as_bool_nullable(doc: Mapping[str, Any], path: tuple[str, ...]) -> bool | None:
    """Validate an optional boolean field at path, preserving None when omitted."""
    present, val = _nested_get(doc, path)
    if not present or val is None:
        return None
    if not isinstance(val, bool):
        raise ProveviError(f"profile {'.'.join(path)} must be true or false, not {val!r}")
    return val


def _as_str_tuple(doc: Mapping[str, Any], path: tuple[str, ...]) -> tuple[str, ...]:
    """Validate an optional list of non-empty strings at path."""
    present, val = _nested_get(doc, path)
    if not present or val is None:
        return ()
    if not isinstance(val, list) or not all(isinstance(x, str) and x.strip() for x in val):
        raise ProveviError(f"profile {'.'.join(path)} must be a list of non-empty strings")
    return tuple(x.strip() for x in val)


def _as_str_tuple_nullable(doc: Mapping[str, Any], path: tuple[str, ...]) -> tuple[str, ...] | None:
    """Validate an optional list of non-empty strings at path, preserving None when omitted."""
    present, val = _nested_get(doc, path)
    if not present or val is None:
        return None
    if not isinstance(val, list) or not all(isinstance(x, str) and x.strip() for x in val):
        raise ProveviError(f"profile {'.'.join(path)} must be a list of non-empty strings")
    return tuple(x.strip() for x in val)


def _canonical_docker_hub_ref(ref: str) -> str:
    """Normalize short Docker Hub OCI refs (``python@sha256:...`` -> ``docker.io/library/python@sha256:...``)."""
    clean = ref.strip()
    head, sep, tail = clean.partition("@")
    if "/" not in head:
        return f"docker.io/library/{head}{sep}{tail}"
    first, rest = head.split("/", 1)
    first_low = first.lower()
    if "." in first or ":" in first or first_low == "localhost":
        if normalize_registry_host(first) == "docker.io":
            if "/" not in rest:
                return f"docker.io/library/{rest}{sep}{tail}"
            return f"docker.io/{rest}{sep}{tail}"
        return clean
    return f"docker.io/{head}{sep}{tail}"


def _canonical_registry_prefix(prefix: str) -> str:
    """Normalize legacy Docker Hub host aliases on a registry allowlist prefix."""
    clean = prefix.strip().rstrip("/")
    if not clean:
        return ""
    if "/" not in clean:
        return "docker.io" if normalize_registry_host(clean) == "docker.io" else clean
    first, rest = clean.split("/", 1)
    if normalize_registry_host(first) == "docker.io":
        return f"docker.io/{rest}"
    return clean


def _registry_prefix_matches(candidate: str, prefix: str) -> bool:
    """Return True when candidate equals prefix or continues with '/', '@', or an OCI ':tag' (not ':port/...')."""
    clean_cand = candidate.strip()
    clean_pref = prefix.strip().rstrip("/")
    if not clean_cand or not clean_pref:
        return False
    prefs = tuple(dict.fromkeys((clean_pref, _canonical_registry_prefix(clean_pref))))
    cands = tuple(dict.fromkeys((clean_cand, _canonical_docker_hub_ref(clean_cand))))
    for pref in prefs:
        for cand in cands:
            if cand == pref:
                return True
            if cand.startswith(pref + "/") or cand.startswith(pref + "@"):
                return True
            if cand.startswith(pref + ":"):
                # ':' is an OCI tag separator only if no '/' appears before any '@digest' suffix.
                after_colon = cand[len(pref) + 1 :]
                before_digest = after_colon.split("@", 1)[0]
                if "/" not in before_digest:
                    return True
    return False


def _split_image_uri_and_selector(raw: str) -> tuple[str, str | None]:
    """Normalize and percent-decode an image:// URI into ``(selectorless_folder_uri, selector_str_or_None)``."""
    text = raw.strip()
    base, sep, query = text.partition("?")
    clean_base = base.rstrip("/")
    if "://" in clean_base:
        scheme, rest = clean_base.split("://", 1)
        decoded_parts = [unquote(seg) for seg in rest.split("/") if seg]
        if decoded_parts and decoded_parts[-1].lower() == "image.yaml":
            decoded_parts = decoded_parts[:-1]
        clean_base = f"{scheme.lower()}://{'/'.join(decoded_parts)}"
    elif clean_base.lower().endswith("/image.yaml"):
        clean_base = clean_base[: -len("/image.yaml")]
    sel = unquote(query[3:]) if sep and query.startswith("at=") else (unquote(query) if sep else None)
    return clean_base, sel


def _image_uri_origin(base_uri: str, *, is_pattern: bool = False) -> str:
    """Return 'ext' when percent-decoded image://org/domain/env/ext/... (or pattern **/ext/...) else 'own'."""
    rest = base_uri.split("://", 1)[1] if "://" in base_uri else base_uri
    parts = [unquote(p) for p in rest.split("/") if p]
    if len(parts) >= 4 and parts[3].lower() == "ext":
        return "ext"
    if is_pattern:
        for idx, seg in enumerate(parts):
            if idx < 3 and seg == "**":
                if any(p.lower() == "ext" for p in parts[idx + 1 :]):
                    return "ext"
                break
    return "own"


def _segment_glob_matches(candidate: str, pattern: str) -> bool:
    """Match URI path segments where ``*`` matches within one segment and ``**`` spans zero or more segments."""
    cand_segs = candidate.split("/")
    pat_segs = pattern.split("/")
    memo: dict[tuple[int, int], bool] = {}

    def _match(ci: int, pi: int) -> bool:
        """Recursively match candidate segments starting at ``ci`` against pattern segments starting at ``pi``."""
        key = (ci, pi)
        cached = memo.get(key)
        if cached is not None:
            return cached
        if pi == len(pat_segs):
            res = ci == len(cand_segs)
        else:
            pseg = pat_segs[pi]
            if pseg == "**":
                res = _match(ci, pi + 1) or (ci < len(cand_segs) and _match(ci + 1, pi))
            elif ci == len(cand_segs):
                res = False
            elif fnmatch.fnmatchcase(cand_segs[ci], pseg):
                res = _match(ci + 1, pi + 1)
            else:
                res = False
        memo[key] = res
        return res

    return _match(0, 0)


def _image_uri_matches_pattern(candidate_uri: str, pattern: str) -> bool:
    """Match an image:// URI against an allowlist pattern while keeping own wildcards disjoint from /ext/."""
    cand_base, cand_sel = _split_image_uri_and_selector(candidate_uri)
    pat_base, pat_sel = _split_image_uri_and_selector(pattern)
    if not cand_base.startswith("image://") or not pat_base.startswith("image://"):
        return False
    cand_origin = _image_uri_origin(cand_base)
    pat_origin = _image_uri_origin(pat_base, is_pattern=True)
    if cand_origin != pat_origin:
        return False
    if not _segment_glob_matches(cand_base[len("image://") :], pat_base[len("image://") :]):
        return False
    if pat_sel is not None:
        return cand_sel is not None and fnmatch.fnmatchcase(cand_sel, pat_sel)
    return True


def _as_pos_int_default(doc: Mapping[str, Any], path: tuple[str, ...], default: int) -> int:
    """Validate a non-nullable positive integer field at path, returning default only when omitted."""
    present, val = _nested_get(doc, path)
    if not present:
        return default
    if val is None or isinstance(val, bool) or not isinstance(val, int) or val < 1:
        raise ProveviError(f"profile {'.'.join(path)} must be a positive integer, not {val!r}")
    return val


def _as_pos_int_opt(doc: Mapping[str, Any], path: tuple[str, ...]) -> int | None:
    """Validate an optional positive integer field at path."""
    present, val = _nested_get(doc, path)
    if not present or val is None:
        return None
    if isinstance(val, bool) or not isinstance(val, int) or val < 1:
        raise ProveviError(f"profile {'.'.join(path)} must be a positive integer, not {val!r}")
    return val


def _as_pos_float_opt(doc: Mapping[str, Any], path: tuple[str, ...]) -> float | None:
    """Validate an optional positive number field at path."""
    present, val = _nested_get(doc, path)
    if not present or val is None:
        return None
    if isinstance(val, bool) or not isinstance(val, (int, float)) or not math.isfinite(float(val)) or float(val) <= 0:
        raise ProveviError(f"profile {'.'.join(path)} must be a finite positive number, not {val!r}")
    return float(val)


def _as_pos_float_default(doc: Mapping[str, Any], path: tuple[str, ...], default: float) -> float:
    """Validate a non-nullable positive finite number field at path, rejecting explicit None."""
    present, val = _nested_get(doc, path)
    if not present:
        return default
    if (
        val is None
        or isinstance(val, bool)
        or not isinstance(val, (int, float))
        or not math.isfinite(float(val))
        or float(val) <= 0
    ):
        raise ProveviError(f"profile {'.'.join(path)} must be a finite positive number, not {val!r}")
    return float(val)


def _canonical_model_folder(raw: str) -> tuple[str, str | None]:
    """Return ``(canonical_ref, canonical_selector)`` for model:// URI matching."""
    text = raw.strip()
    if not text.startswith("model://"):
        return text, None
    from provcat import UriError, parse

    try:
        parsed = parse(text)
        base = str(parsed.without_selector()).rstrip("/")
        sel = str(parsed.selector) if parsed.selector is not None else None
    except UriError:
        base_part, sep, query = text.partition("?")
        base = base_part.rstrip("/")
        sel = query if sep else None
    if base.lower().endswith("/model.yaml"):
        base = base[: -len("/model.yaml")]
    return base, sel


def _normalize_model_id_sep(raw: str) -> str:
    """Normalize only a leading ``provider:model`` separator to ``provider/model``, preserving inner ``:tag``."""
    colon_idx = raw.find(":")
    slash_idx = raw.find("/")
    if colon_idx > 0 and (slash_idx < 0 or colon_idx < slash_idx):
        return f"{raw[:colon_idx]}/{raw[colon_idx + 1 :]}"
    return raw


def _model_matches_entry(candidate: str, entry: str) -> bool:
    """Return True if candidate model ID or model:// URI matches a policy allow/deny entry."""
    cand = candidate.strip()
    ent = entry.strip()
    if cand == ent:
        return True
    if not (cand.startswith("model://") or ent.startswith("model://")):
        return _normalize_model_id_sep(cand) == _normalize_model_id_sep(ent)
    if not (cand.startswith("model://") and ent.startswith("model://")):
        return False
    cand_base, cand_sel = _canonical_model_folder(cand)
    ent_base, ent_sel = _canonical_model_folder(ent)
    if cand_base != ent_base:
        return False
    return ent_sel is None or cand_sel == ent_sel


def _check_model_uri_preread(policy: ProfilePolicy, model_uri: str) -> None:
    """Fail fast before reading model.yaml if model_uri is denied or outside a URI-only allowlist."""
    if any(_model_matches_entry(model_uri, denied) for denied in policy.denied_models):
        raise ProveviError(f"profile policy denies model {model_uri!r}")
    if policy.allowed_models and all(a.strip().startswith("model://") for a in policy.allowed_models):
        if not any(_model_matches_entry(model_uri, allowed) for allowed in policy.allowed_models):
            raise ProveviError(f"profile policy forbids model {model_uri!r}; allowed: {list(policy.allowed_models)}")


def _normalize_mcp_ref(raw: str) -> str:
    """Normalize an MCP name or ``mcp://`` URI (strip fragments/queries, unquote, drop ``/mcp.yaml``)."""
    base = raw.strip().split("#", 1)[0].split("?", 1)[0].rstrip("/")
    if not base:
        return ""
    if "://" in base:
        scheme, rest = base.split("://", 1)
        decoded_rest = unquote(rest)
        segs = [seg for seg in decoded_rest.split("/") if seg]
        if segs and segs[-1].lower() == "mcp.yaml":
            segs = segs[:-1]
        return f"{scheme.lower()}://{'/'.join(s.lower() for s in segs)}"
    return unquote(base).rstrip("/").lower()


@dataclass(frozen=True)
class ApprovalRule:
    """One compiled ``human_in_loop.approval_rules`` entry gating matching MCP tool calls."""

    id: str  # Unique non-empty rule identifier recorded on waits and evidence events
    mcp_server: str  # MCP server name or ``mcp://`` URI glob pattern (such as ``mcp://acme/*/dev/sql-write``)
    tools: tuple[str, ...]  # Non-empty tuple of tool-name glob patterns (such as ``("export_*", "delete_*")``)
    required_roles: tuple[str, ...] = ()  # Optional allowlist of principal roles allowed to resolve the wait
    forbid_self_approval: bool | None = None  # Optional rule-level self-approval override (True narrows policy)
    quorum_policy: str = "first"  # Approval quorum mode (currently ``"first"``)
    deadline_seconds: int | None = None  # Optional per-rule deadline ceiling in seconds

    def matches(
        self,
        mcp_server: str,  # Candidate MCP server name or ``mcp://`` URI
        tool_name: str,  # Candidate MCP tool name
        *,
        mcp_uri: str | None = None,  # Optional canonical ``mcp://org/domain/env/name`` URI for the server
    ) -> bool:  # True when both server and tool match this rule
        """Return True when ``(mcp_server, tool_name)`` matches this approval rule."""
        clean_tool = tool_name.strip() if isinstance(tool_name, str) else ""
        if not clean_tool or not any(fnmatch.fnmatchcase(clean_tool, pat) for pat in self.tools):
            return False
        pat_srv = _normalize_mcp_ref(self.mcp_server)
        cand_uri = _normalize_mcp_ref(mcp_uri) if isinstance(mcp_uri, str) and mcp_uri.strip() else None
        cand_srv = _normalize_mcp_ref(mcp_server) if isinstance(mcp_server, str) else ""
        if pat_srv.startswith("mcp://"):
            uri_candidates = [c for c in (cand_uri, cand_srv) if c and c.startswith("mcp://")]
            pat_rest = pat_srv[len("mcp://") :]
            return any(_segment_glob_matches(u[len("mcp://") :], pat_rest) for u in uri_candidates)
        candidates: list[str] = []
        if cand_srv:
            candidates.append(cand_srv)
            if cand_srv.startswith("mcp://"):
                tail = cand_srv[len("mcp://") :].rsplit("/", 1)[-1]
                if tail:
                    candidates.append(tail)
        if cand_uri and cand_uri.startswith("mcp://"):
            tail = cand_uri[len("mcp://") :].rsplit("/", 1)[-1]
            if tail:
                candidates.append(tail)
        return any(fnmatch.fnmatchcase(c, pat_srv) for c in candidates)

    def as_dict(self) -> dict[str, Any]:  # JSON-serializable rule dictionary
        """Return a JSON-serializable dictionary representing this approval rule."""
        out: dict[str, Any] = {
            "id": self.id,
            "mcp_server": self.mcp_server,
            "tools": list(self.tools),
            "required_roles": list(self.required_roles),
            "forbid_self_approval": self.forbid_self_approval,
            "quorum_policy": self.quorum_policy,
        }
        if self.deadline_seconds is not None:
            out["deadline_seconds"] = self.deadline_seconds
        return out


@dataclass(frozen=True)
class HumanInLoopPolicy:
    """Compiled ``human_in_loop`` governance section on ``ProfilePolicy``."""

    enabled: bool = False  # True when profile-driven HITL approval gates are active
    default_deadline_seconds: int = DEFAULT_HITL_DEADLINE_SECONDS  # Default wait expiration ceiling in seconds
    forbid_self_approval: bool = False  # True to forbid the requesting principal from approving their own wait
    approval_rules: tuple[ApprovalRule, ...] = ()  # Ordered compiled MCP tool approval rules

    def matching_rules(
        self,
        mcp_server: str,  # Candidate MCP server name or ``mcp://`` URI
        tool_name: str,  # Candidate MCP tool name
        *,
        mcp_uri: str | None = None,  # Optional canonical ``mcp://org/domain/env/name`` URI
    ) -> tuple[ApprovalRule, ...]:  # All matching rules when ``enabled`` is True, else ``()``
        """Return all matching ``ApprovalRule`` entries when ``human_in_loop.enabled`` is True."""
        if not self.enabled:
            return ()
        return tuple(r for r in self.approval_rules if r.matches(mcp_server, tool_name, mcp_uri=mcp_uri))

    def effective_forbid_self_approval(
        self,
        rule: ApprovalRule | None = None,  # Optional matched rule to combine monotonically
    ) -> bool:  # True if either policy or rule forbids self-approval
        """Return whether self-approval is forbidden under this policy and optional matched ``rule``."""
        return self.forbid_self_approval or (rule is not None and rule.forbid_self_approval is True)

    def effective_deadline_seconds(
        self,
        rule: ApprovalRule | None = None,  # Optional matched rule with a tighter deadline
    ) -> int:  # Minimum deadline in seconds across policy default and matched rule
        """Return the effective deadline ceiling in seconds for this policy and optional ``rule``."""
        if rule is not None and rule.deadline_seconds is not None:
            return min(self.default_deadline_seconds, rule.deadline_seconds)
        return self.default_deadline_seconds

    def as_dict(self) -> dict[str, Any]:  # JSON-serializable summary of HITL policy
        """Return a JSON-serializable dictionary representing this ``HumanInLoopPolicy``."""
        return {
            "enabled": self.enabled,
            "default_deadline_seconds": self.default_deadline_seconds,
            "forbid_self_approval": self.forbid_self_approval,
            "approval_rules": [r.as_dict() for r in self.approval_rules],
        }


def _parse_approval_rule(raw: Any, *, where: str) -> ApprovalRule:
    """Validate and compile one entry of ``human_in_loop.approval_rules``."""
    if not isinstance(raw, Mapping):
        raise ProveviError(f"{where}: each approval rule must be a mapping")
    unknown = sorted(set(raw) - _HITL_RULE_KEYS, key=str)
    if unknown:
        raise ProveviError(f"{where}: unknown approval rule keys: {', '.join(map(str, unknown))}")
    rule_id = raw.get("id")
    if not isinstance(rule_id, str) or not rule_id.strip():
        raise ProveviError(f"{where}: approval rule id must be a non-empty string")
    mcp_server = raw.get("mcp_server")
    if not isinstance(mcp_server, str) or not mcp_server.strip():
        raise ProveviError(f"{where} ({rule_id!r}): mcp_server must be a non-empty string")
    raw_tools = raw.get("tools")
    if not isinstance(raw_tools, list) or not raw_tools or not all(isinstance(t, str) and t.strip() for t in raw_tools):
        raise ProveviError(f"{where} ({rule_id!r}): tools must be a non-empty list of non-empty strings")
    raw_roles = raw.get("required_roles")
    if raw_roles is None:
        roles: tuple[str, ...] = ()
    elif isinstance(raw_roles, list) and all(isinstance(r, str) and r.strip() for r in raw_roles):
        roles = tuple(dict.fromkeys(r.strip() for r in raw_roles))
    else:
        raise ProveviError(f"{where} ({rule_id!r}): required_roles must be a list of non-empty strings")
    raw_fsa = raw.get("forbid_self_approval")
    if raw_fsa is not None and not isinstance(raw_fsa, bool):
        raise ProveviError(f"{where} ({rule_id!r}): forbid_self_approval must be true, false, or null")
    raw_quorum = raw.get("quorum_policy", "first")
    if not isinstance(raw_quorum, str) or raw_quorum not in HITL_QUORUM_POLICIES:
        raise ProveviError(
            f"{where} ({rule_id!r}): quorum_policy must be one of {HITL_QUORUM_POLICIES}, not {raw_quorum!r}"
        )
    raw_dl = raw.get("deadline_seconds")
    if raw_dl is not None:
        if isinstance(raw_dl, bool) or not isinstance(raw_dl, int) or raw_dl < 1 or raw_dl > MAX_HITL_DEADLINE_SECONDS:
            dl_desc = (
                f"<int:{raw_dl.bit_length()}-bit>"
                if isinstance(raw_dl, int) and not isinstance(raw_dl, bool) and raw_dl.bit_length() > 1024
                else repr(raw_dl)
            )
            raise ProveviError(
                f"{where} ({rule_id!r}): deadline_seconds must be a positive integer <= {MAX_HITL_DEADLINE_SECONDS}, "
                f"not {dl_desc}"
            )
    return ApprovalRule(
        id=rule_id.strip(),
        mcp_server=mcp_server.strip(),
        tools=tuple(dict.fromkeys(t.strip() for t in raw_tools)),
        required_roles=roles,
        forbid_self_approval=raw_fsa,
        quorum_policy=raw_quorum,
        deadline_seconds=raw_dl,
    )


def _parse_human_in_loop_policy(raw: Mapping[str, Any] | None, *, where: str) -> HumanInLoopPolicy:
    """Validate and compile the ``human_in_loop`` mapping section of a profile."""
    if raw is None:
        return HumanInLoopPolicy()
    unknown = sorted(set(raw) - _HITL_SECTION_KEYS, key=str)
    if unknown:
        raise ProveviError(f"{where}: unknown human_in_loop keys: {', '.join(map(str, unknown))}")
    enabled = raw.get("enabled", False)
    if enabled is None:
        enabled = False
    if not isinstance(enabled, bool):
        raise ProveviError(f"{where}.enabled must be true or false, not {enabled!r}")
    fsa = raw.get("forbid_self_approval", False)
    if fsa is None:
        fsa = False
    if not isinstance(fsa, bool):
        raise ProveviError(f"{where}.forbid_self_approval must be true or false, not {fsa!r}")
    if "default_deadline_seconds" in raw:
        raw_dl = raw["default_deadline_seconds"]
        if (
            raw_dl is None
            or isinstance(raw_dl, bool)
            or not isinstance(raw_dl, int)
            or raw_dl < 1
            or raw_dl > MAX_HITL_DEADLINE_SECONDS
        ):
            dl_desc = (
                f"<int:{raw_dl.bit_length()}-bit>"
                if isinstance(raw_dl, int) and not isinstance(raw_dl, bool) and raw_dl.bit_length() > 1024
                else repr(raw_dl)
            )
            raise ProveviError(
                f"{where}.default_deadline_seconds must be a positive integer <= {MAX_HITL_DEADLINE_SECONDS}, "
                f"not {dl_desc}"
            )
        default_dl = raw_dl
    else:
        default_dl = DEFAULT_HITL_DEADLINE_SECONDS
    raw_rules = raw.get("approval_rules")
    rules: list[ApprovalRule] = []
    if raw_rules is not None:
        if not isinstance(raw_rules, list):
            raise ProveviError(f"{where}.approval_rules must be a list of approval rules")
        seen_ids: set[str] = set()
        for idx, item in enumerate(raw_rules):
            rule = _parse_approval_rule(item, where=f"{where}.approval_rules[{idx}]")
            if rule.id in seen_ids:
                raise ProveviError(f"{where}.approval_rules contains duplicate rule id {rule.id!r}")
            seen_ids.add(rule.id)
            rules.append(rule)
    return HumanInLoopPolicy(
        enabled=enabled,
        default_deadline_seconds=default_dl,
        forbid_self_approval=fsa,
        approval_rules=tuple(rules),
    )


def _check_human_in_loop_rule_loosening(parent_rules_raw: Any, child_rules_raw: Any) -> list[str]:
    """Return loosening warnings when child ``approval_rules`` drops or weakens any parent rule."""
    if not isinstance(parent_rules_raw, list) or not parent_rules_raw:
        return []
    parent_rules = [_parse_approval_rule(r, where="parent human_in_loop.approval_rules") for r in parent_rules_raw]
    if not isinstance(child_rules_raw, list):
        return [f"human_in_loop.approval_rules cleared from {[r.id for r in parent_rules]!r}"]
    child_rules = [_parse_approval_rule(r, where="child human_in_loop.approval_rules") for r in child_rules_raw]
    child_by_id = {r.id: r for r in child_rules}
    warnings: list[str] = []
    for p_rule in parent_rules:
        c_rule = child_by_id.get(p_rule.id)
        if c_rule is None:
            warnings.append(f"human_in_loop.approval_rules dropped parent rule {p_rule.id!r}")
            continue
        if c_rule.mcp_server.rstrip("/").lower() != p_rule.mcp_server.rstrip("/").lower():
            warnings.append(
                f"human_in_loop.approval_rules[{p_rule.id!r}].mcp_server changed from "
                f"{p_rule.mcp_server!r} to {c_rule.mcp_server!r}"
            )
        dropped_tools = [t for t in p_rule.tools if t not in c_rule.tools]
        if dropped_tools:
            warnings.append(f"human_in_loop.approval_rules[{p_rule.id!r}].tools dropped {dropped_tools!r}")
        if p_rule.required_roles:
            if not c_rule.required_roles:
                warnings.append(
                    f"human_in_loop.approval_rules[{p_rule.id!r}].required_roles cleared from "
                    f"{list(p_rule.required_roles)!r}"
                )
            else:
                widened_roles = [r for r in c_rule.required_roles if r not in p_rule.required_roles]
                if widened_roles:
                    warnings.append(
                        f"human_in_loop.approval_rules[{p_rule.id!r}].required_roles widened with {widened_roles!r}"
                    )
        if p_rule.forbid_self_approval is True and c_rule.forbid_self_approval is not True:
            warnings.append(
                f"human_in_loop.approval_rules[{p_rule.id!r}].forbid_self_approval loosened from True to "
                f"{c_rule.forbid_self_approval!r}"
            )
        if p_rule.deadline_seconds is not None:
            if c_rule.deadline_seconds is None or c_rule.deadline_seconds > p_rule.deadline_seconds:
                warnings.append(
                    f"human_in_loop.approval_rules[{p_rule.id!r}].deadline_seconds raised or cleared from "
                    f"{p_rule.deadline_seconds!r} to {c_rule.deadline_seconds!r}"
                )
    return warnings


def _check_strict_human_in_loop_override(key: str, parent_val: Any, child_val: Any) -> None:
    """Permit monotonic narrowing on ``human_in_loop`` in strict mode and fail closed on any loosening."""
    if key in ("enabled", "forbid_self_approval"):
        if parent_val is True and child_val is not True:
            raise ProveviError(
                f"strict parent profile forbids loosening human_in_loop.{key} from True to {child_val!r}"
            )
        return
    if key == "default_deadline_seconds":
        eff_parent = (
            parent_val
            if isinstance(parent_val, int) and not isinstance(parent_val, bool)
            else DEFAULT_HITL_DEADLINE_SECONDS
        )
        if child_val > eff_parent:
            raise ProveviError(
                f"strict parent profile forbids raising human_in_loop.default_deadline_seconds "
                f"from {eff_parent} to {child_val}"
            )
        return
    issues = _check_human_in_loop_rule_loosening(parent_val, child_val)
    if issues:
        raise ProveviError(f"strict parent profile forbids loosening {issues[0]}")


@dataclass(frozen=True)
class ProfilePolicy:
    """Compiled runtime and governance policy enforced by Orchestrator, ResourceBroker and run_agent."""

    network_mode: str | None = None  # Maximum allowed container network mode (none, internal, host)
    read_only_rootfs: bool = False  # Require read-only container root filesystem
    allow_privileged: bool = False  # Allow privileged container execution
    per_node_isolation: bool = False  # Require one container per DAG node instead of shared single_container
    sandbox_required: bool = False  # Require isolated execution (forbid in_process topology)
    access_broker_required: bool = False  # Require broker authorization for every resource read
    ambient_credentials_allowed: bool = True  # Allow ambient host environment credentials
    bundle_required: bool = False  # Require a committed catalog bundle for runs
    db_read_only: bool = False  # Enforce read-only database access on MCP/DB endpoints
    max_rows: int | None = None  # Maximum row limit on database queries
    allowed_models: tuple[str, ...] = ()  # Non-empty allowlist of model IDs or URIs
    denied_models: tuple[str, ...] = ()  # Denylist of forbidden model IDs or URIs
    llm_proxy_enabled: bool = True  # Permit BrokerGateway Host LLM Egress Proxy calls
    llm_proxy_allowed_hosts: tuple[str, ...] = ()  # Private/VPC HTTPS hostnames allowlisted for LLM egress proxy
    rlm_allowed_models: tuple[str, ...] = ()  # Optional narrower allowlist for /llm/complete sub-calls
    rlm_max_calls: int = 64  # Maximum /llm/complete (and capped passthrough) calls per run session
    rlm_max_concurrency: int = 4  # Maximum concurrent RLM LLM calls per run session
    rlm_max_total_tokens: int | None = None  # Optional cumulative token cap across RLM calls per run session
    rlm_max_cost_usd: float | None = None  # Optional cumulative USD spend cap across RLM calls per run session
    allow_code_mode: bool = False  # Opt-in flag allowing tool_mode='code' or 'hybrid' sandboxed code execution
    code_mode_max_turns: int = 16  # Maximum run_code turns per run session
    code_mode_turn_timeout_s: float = 60.0  # Maximum wall-clock seconds per Code Mode turn
    code_mode_inline_stdout_bytes: int = 4096  # Maximum combined stdout+stderr bytes returned inline to the model
    code_mode_max_turn_output_bytes: int = 16_777_216  # Maximum captured stdout+stderr bytes per turn before truncation
    allowed_tools: tuple[str, ...] = ()  # Non-empty allowlist of permitted tool names
    denied_tools: tuple[str, ...] = ()  # Denylist of forbidden tool names
    allowed_backends: tuple[str, ...] = ()  # Non-empty allowlist of permitted backend names
    allow_dirty_code: bool = False  # Allow unpinned local working-tree code runs in dev mode
    allowed_code_uris: tuple[str, ...] = ()  # Non-empty allowlist of permitted code+pkg:// URI patterns
    allowed_runtimes: tuple[str, ...] = ()  # Non-empty allowlist of permitted execution runtimes
    allowed_images: tuple[str, ...] = ()  # Non-empty segment-aware allowlist of permitted image:// URIs
    allow_external_images: bool | None = None  # Permit ext/ images; None resolves True in lenient, False in strict
    allowed_image_sources: tuple[str, ...] | None = None  # Permitted image sources; None -> registry+local / registry
    allowed_image_registries: tuple[str, ...] = ()  # Non-empty allowlist of permitted container image registry prefixes
    require_cataloged_images: bool = False  # Reject raw OCI image strings when True
    image_auto_register: bool | None = None  # On-the-fly catalog minting; None -> True in lenient, False in strict
    allowed_schemes: tuple[str, ...] = ()  # Non-empty allowlist of permitted URI schemes
    denied_schemes: tuple[str, ...] = ()  # Denylist of forbidden URI schemes
    allowed_mcp_servers: tuple[str, ...] = ()  # Non-empty allowlist of permitted mcp:// server names or URIs
    allowed_cross_env_mcps: tuple[str, ...] = ()  # Explicit full mcp:// URIs permitted across environments in same org
    allowed_surface_types: tuple[str, ...] = ()  # Non-empty allowlist of permitted app surface types
    external_facing_allowed: bool = True  # Allow external-facing web or API surfaces
    max_timeout: float | None = None  # Maximum allowed agent timeout in seconds
    max_request_limit: int | None = None  # Maximum allowed agent request_limit
    authority_default_level: str | None = None  # Compiled authority.default_level tier
    human_in_loop: HumanInLoopPolicy = HumanInLoopPolicy()  # Compiled HITL approval rules and deadlines
    profile_pin: str | None = None  # Pinned profile:// URI this policy came from
    profile_sha256: str | None = None  # Canonical SHA-256 of the resolved profile
    warnings: tuple[str, ...] = ()  # Accumulated inheritance control-loosening warnings

    def check_network_mode(
        self,
        requested_mode: str,  # Requested network mode (none, internal, host)
    ) -> None:  # Nothing; raises ProveviError when requested_mode widens network_mode
        """Verify that requested_mode does not exceed this policy's network_mode ceiling."""
        if requested_mode not in NETWORK_MODES:
            raise ProveviError(f"network_mode must be one of {NETWORK_MODES}, not {requested_mode!r}")
        if self.network_mode is not None and NETWORK_MODES.index(requested_mode) > NETWORK_MODES.index(
            self.network_mode
        ):
            raise ProveviError(
                f"profile policy forbids network_mode {requested_mode!r}; maximum allowed is {self.network_mode!r}"
            )

    def check_runtime(
        self,
        *,
        topology: str,  # Execution topology (in_process, subprocess, single_container, compose, remote)
        network_mode: str = "none",  # Requested network mode
        read_only_rootfs: bool = False,  # Whether container rootfs is mounted read-only
        privileged: bool = False,  # Whether privileged execution is requested
        node_count: int = 1,  # Number of DAG nodes in the plan
    ) -> None:  # Nothing; raises ProveviError on any runtime violation
        """Enforce sandbox and runtime isolation requirements against an execution plan."""
        self.check_network_mode(network_mode)
        if self.sandbox_required and topology == "in_process":
            raise ProveviError("profile policy requires sandbox isolation and forbids topology 'in_process'")
        if self.read_only_rootfs and topology in {"single_container", "compose"} and not read_only_rootfs:
            raise ProveviError("profile policy requires read_only_rootfs=True for container topologies")
        if privileged and not self.allow_privileged:
            raise ProveviError("profile policy forbids privileged execution")
        if self.per_node_isolation and topology == "single_container" and node_count > 1:
            raise ProveviError(
                "profile policy requires per_node_isolation and forbids running multiple nodes in 'single_container'"
            )

    def check_backend(
        self,
        backend: str,  # Backend name such as litellm or pydantic-ai
    ) -> None:  # Nothing; raises ProveviError if backend is not allowed
        """Verify that backend is permitted by allowed_backends."""
        if self.allowed_backends and backend not in self.allowed_backends:
            raise ProveviError(f"profile policy forbids backend {backend!r}; allowed: {list(self.allowed_backends)}")

    def check_code_pkg(
        self,
        code_uri: str | None = None,  # Optional code+pkg:// URI (base or pinned)
        *,
        dirty: bool = False,  # Whether code runs from an unpinned local working directory
        runtime: str | None = None,  # Optional execution runtime name (for example bwrap or single_container)
        image: str | None = None,  # Optional container image reference to validate against allowed_image_registries
    ) -> None:  # Nothing; raises ProveviError on any code package policy violation
        """Verify code+pkg:// URI allowlists, dirty-code policy, allowed runtimes and image registries."""
        if dirty and not self.allow_dirty_code:
            raise ProveviError(
                "profile policy forbids dirty local code execution (execution.allow_dirty_code is false)"
            )
        if code_uri is not None and self.allowed_code_uris:
            clean_full = code_uri.strip()
            clean_base = clean_full.split("?", 1)[0].rstrip("/")
            if clean_base.lower().endswith("/code.yaml"):
                clean_base = clean_base[: -len("/code.yaml")]
            matched = any(
                fnmatch.fnmatchcase(clean_full, pat.strip()) or fnmatch.fnmatchcase(clean_base, pat.strip().rstrip("/"))
                for pat in self.allowed_code_uris
            )
            if not matched:
                raise ProveviError(
                    f"profile policy forbids code package {code_uri!r}; allowed: {list(self.allowed_code_uris)}"
                )
        if runtime is not None and self.allowed_runtimes:
            clean_rt = runtime.strip()
            if clean_rt not in self.allowed_runtimes:
                raise ProveviError(
                    f"profile policy forbids runtime {clean_rt!r}; allowed: {list(self.allowed_runtimes)}"
                )
        if image is not None and self.allowed_image_registries:
            clean_img = image.strip()
            if not any(_registry_prefix_matches(clean_img, reg) for reg in self.allowed_image_registries):
                raise ProveviError(
                    f"profile policy forbids container image {clean_img!r}; "
                    f"allowed registries: {list(self.allowed_image_registries)}"
                )

    def effective_allow_external_images(
        self,
        *,
        mode: str = "lenient",  # Evidence mode: "lenient" or "strict"
    ) -> bool:  # Effective external-image allowance
        """Return whether external ``image://.../ext/...`` URIs are permitted in ``mode``."""
        if self.allow_external_images is not None:
            return self.allow_external_images
        return mode.strip().lower() != "strict"

    def effective_allowed_image_sources(
        self,
        *,
        mode: str = "lenient",  # Evidence mode: "lenient" or "strict"
    ) -> tuple[str, ...]:  # Permitted image source.kind values
        """Return the effective permitted ``source.kind`` tuple for ``mode``."""
        if self.allowed_image_sources is not None:
            return self.allowed_image_sources
        return ("registry",) if mode.strip().lower() == "strict" else IMAGE_SOURCE_KINDS

    def effective_image_auto_register(
        self,
        *,
        mode: str = "lenient",  # Evidence mode: "lenient" or "strict"
    ) -> bool:  # Whether on-the-fly catalog minting is permitted
        """Return whether on-the-fly external image registration is permitted in ``mode``."""
        if self.image_auto_register is not None:
            return self.image_auto_register
        return mode.strip().lower() != "strict"

    def check_image(
        self,
        image_uri: str | None = None,  # Optional cataloged image:// URI (with or without ?at= selector)
        *,
        raw_ref: str | None = None,  # Optional uncataloged raw OCI image string
        origin: str | None = None,  # Optional explicit image origin ("own" or "ext")
        source_kind: str | None = None,  # Optional source.kind ("registry" or "local_daemon")
        resolved_ref: str | None = None,  # Optional resolved OCI ref checked against allowed_image_registries
        mirrors: Sequence[str] = (),  # Optional mirror refs checked against allowed_image_registries
        mode: str = "lenient",  # Evidence mode: "lenient" or "strict"
        auto_register: bool = False,  # True when checking permission to mint a missing catalog image entry
    ) -> None:  # Nothing; raises ProveviError on any image policy violation
        """Verify cataloged and raw container image references, sources, registries, mirrors, and auto-registration."""
        clean_mode = mode.strip().lower() if isinstance(mode, str) else "lenient"
        if self.require_cataloged_images and (raw_ref is not None or image_uri is None):
            raise ProveviError(
                "profile policy requires cataloged image:// URIs and forbids raw image reference "
                f"{raw_ref or resolved_ref!r}"
            )
        if auto_register and not self.effective_image_auto_register(mode=clean_mode):
            raise ProveviError(
                "profile policy forbids on-the-fly image auto-registration (execution.image_auto_register is false)"
            )
        eff_origin = origin
        if image_uri is not None:
            clean_uri = image_uri.strip()
            norm_base, _ = _split_image_uri_and_selector(clean_uri)
            if not norm_base.startswith("image://"):
                raise ProveviError(f"profile policy expected an image:// URI, got {clean_uri!r}")
            inferred_origin = _image_uri_origin(norm_base)
            if eff_origin is None:
                eff_origin = inferred_origin
            elif eff_origin != inferred_origin:
                raise ProveviError(
                    f"profile policy image origin {eff_origin!r} conflicts with URI origin {inferred_origin!r} "
                    f"for {clean_uri!r}"
                )
            if eff_origin == "ext" and not self.effective_allow_external_images(mode=clean_mode):
                raise ProveviError(
                    f"profile policy forbids external image {clean_uri!r} (execution.allow_external_images is false)"
                )
            if self.allowed_images:
                if not any(_image_uri_matches_pattern(clean_uri, pat) for pat in self.allowed_images):
                    raise ProveviError(
                        f"profile policy forbids container image {clean_uri!r}; "
                        f"allowed images: {list(self.allowed_images)}"
                    )
        else:
            if self.allowed_images:
                raise ProveviError(
                    f"profile policy restricts execution.allowed_images {list(self.allowed_images)} and forbids "
                    f"uncataloged image reference {raw_ref or resolved_ref!r}"
                )
            if eff_origin == "ext" and not self.effective_allow_external_images(mode=clean_mode):
                raise ProveviError("profile policy forbids external images (execution.allow_external_images is false)")

        if source_kind is not None:
            clean_sk = source_kind.strip().lower()
            allowed_sources = tuple(s.strip().lower() for s in self.effective_allowed_image_sources(mode=clean_mode))
            if clean_sk not in allowed_sources:
                raise ProveviError(
                    f"profile policy forbids image source kind {clean_sk!r}; allowed: {list(allowed_sources)}"
                )

        if self.allowed_image_registries:
            refs_to_check: list[str] = []
            if resolved_ref is not None and resolved_ref.strip():
                refs_to_check.append(resolved_ref.strip())
            elif raw_ref is not None and raw_ref.strip():
                refs_to_check.append(raw_ref.strip())
            for m in mirrors:
                if isinstance(m, str) and m.strip():
                    refs_to_check.append(m.strip())
            if source_kind is not None and source_kind.strip().lower() == "registry" and not refs_to_check:
                raise ProveviError(
                    "profile policy restricts allowed_image_registries and requires a resolved registry image reference"
                )
            for ref in refs_to_check:
                if not any(_registry_prefix_matches(ref, reg) for reg in self.allowed_image_registries):
                    raise ProveviError(
                        f"profile policy forbids container image or mirror {ref!r}; "
                        f"allowed registries: {list(self.allowed_image_registries)}"
                    )

    def check_model(
        self,
        model: str,  # Model string or model:// URI
        *,
        resolved_model_id: str | None = None,  # Optional resolved backend model ID for model:// manifests
        pinned_model_uri: str | None = None,  # Optional pinned model:// URI returned by ModelResolver
        extra_model_ids: Sequence[str] = (),  # Optional additional provider-prefixed IDs to check
    ) -> None:  # Nothing; raises ProveviError if model is denied or outside allowed_models
        """Verify that model (and optional resolved ID or pinned URI) is not denied and matches allowed_models."""
        candidates = [model]
        if pinned_model_uri is not None:
            candidates.append(pinned_model_uri)
        if resolved_model_id is not None:
            candidates.append(resolved_model_id)
        for extra_id in extra_model_ids:
            if isinstance(extra_id, str) and extra_id.strip():
                candidates.append(extra_id.strip())
        for cand in candidates:
            if any(_model_matches_entry(cand, denied) for denied in self.denied_models):
                raise ProveviError(f"profile policy denies model {cand!r}")
        if self.allowed_models:
            if not any(_model_matches_entry(cand, allowed) for cand in candidates for allowed in self.allowed_models):
                raise ProveviError(f"profile policy forbids model {model!r}; allowed: {list(self.allowed_models)}")

    def check_rlm_model(
        self,
        model: str,  # Model string or model:// URI
        *,
        resolved_model_id: str | None = None,  # Optional resolved backend model ID for model:// manifests
        pinned_model_uri: str | None = None,  # Optional pinned model:// URI returned by ModelResolver
        extra_model_ids: Sequence[str] = (),  # Optional additional provider-prefixed IDs to check
    ) -> None:  # Nothing; raises ProveviError if model violates allowed_models, denied_models, or rlm_allowed_models
        """Verify that an RLM model call satisfies base model policy and optional ``rlm_allowed_models``."""
        self.check_model(
            model,
            resolved_model_id=resolved_model_id,
            pinned_model_uri=pinned_model_uri,
            extra_model_ids=extra_model_ids,
        )
        if not self.rlm_allowed_models:
            return
        candidates = [model]
        if pinned_model_uri is not None:
            candidates.append(pinned_model_uri)
        if resolved_model_id is not None:
            candidates.append(resolved_model_id)
        for extra_id in extra_model_ids:
            if isinstance(extra_id, str) and extra_id.strip():
                candidates.append(extra_id.strip())
        if not any(_model_matches_entry(cand, allowed) for cand in candidates for allowed in self.rlm_allowed_models):
            raise ProveviError(
                f"profile policy forbids RLM model {model!r}; rlm_allowed_models: {list(self.rlm_allowed_models)}"
            )

    def check_tool(
        self,
        tool_name: str,  # Tool name declared on an AgentSpec
    ) -> None:  # Nothing; raises ProveviError if tool_name is denied or outside allowed_tools
        """Verify that tool_name is permitted by denied_tools and allowed_tools."""
        if tool_name in self.denied_tools:
            raise ProveviError(f"profile policy denies tool {tool_name!r}")
        if self.allowed_tools and tool_name not in self.allowed_tools:
            raise ProveviError(f"profile policy forbids tool {tool_name!r}; allowed: {list(self.allowed_tools)}")

    def check_uri_scheme(
        self,
        scheme: str,  # URI scheme such as data, file, s3 or mcp
        *,
        mcp_server: str | None = None,  # Optional mcp:// server name segment
        mcp_uri: str | None = None,  # Optional canonical mcp://org/domain/env/name URI
    ) -> None:  # Nothing; raises ProveviError if scheme or mcp_server is forbidden
        """Verify that a URI scheme and optional MCP server satisfy profile access rules."""
        clean = scheme.strip().lower()
        denied = {s.strip().lower() for s in self.denied_schemes}
        allowed = {s.strip().lower() for s in self.allowed_schemes}
        if clean in denied:
            raise ProveviError(f"profile policy denies URI scheme {clean!r}")
        if allowed and clean not in allowed:
            raise ProveviError(f"profile policy forbids URI scheme {clean!r}; allowed: {sorted(allowed)}")
        if clean == "mcp" and self.allowed_mcp_servers:
            allowed_norm = {
                s.strip().split("?", 1)[0].rstrip("/").lower()
                for s in self.allowed_mcp_servers
                if isinstance(s, str) and s.strip()
            }
            srv_norm = mcp_server.strip().lower() if isinstance(mcp_server, str) and mcp_server.strip() else None
            uri_norm = (
                mcp_uri.strip().split("?", 1)[0].rstrip("/").lower()
                if isinstance(mcp_uri, str) and mcp_uri.strip()
                else None
            )
            matched = (srv_norm is not None and srv_norm in allowed_norm) or (
                uri_norm is not None and uri_norm in allowed_norm
            )
            if not matched:
                raise ProveviError(
                    f"profile policy forbids mcp server {mcp_server!r}; allowed: {list(self.allowed_mcp_servers)}"
                )

    def check_surface(
        self,
        surface: str,  # App surface type such as react_app, api, cli or internal_ui
        *,
        external_facing: bool = False,  # Whether this surface is exposed to external callers
    ) -> None:  # Nothing; raises ProveviError if the surface is forbidden
        """Verify that an app surface type satisfies surface allowlist and external-facing controls."""
        clean = surface.strip()
        if not clean:
            raise ProveviError("surface must be a non-empty string")
        if self.allowed_surface_types and clean not in self.allowed_surface_types:
            raise ProveviError(f"profile policy forbids surface {clean!r}; allowed: {list(self.allowed_surface_types)}")
        is_external = external_facing or (clean.lower() in _EXTERNAL_SURFACE_TYPES)
        if is_external and not self.external_facing_allowed:
            raise ProveviError(
                f"profile policy forbids external-facing surface {clean!r} (surfaces.external_facing_allowed is false)"
            )

    def check_limits(
        self,
        limits: Mapping[str, Any],  # Agent limits mapping (timeout, request_limit, ...)
    ) -> None:  # Nothing; raises ProveviError when limits exceed profile ceilings
        """Verify that agent timeout and request_limit stay within profile caps."""
        timeout = limits.get("timeout")
        if self.max_timeout is not None and timeout is not None:
            if (
                isinstance(timeout, bool)
                or not isinstance(timeout, (int, float))
                or not math.isfinite(float(timeout))
                or float(timeout) <= 0
                or float(timeout) > self.max_timeout
            ):
                raise ProveviError(
                    f"agent timeout {timeout!r} exceeds profile execution.max_timeout {self.max_timeout!r}"
                )
        req_limit = limits.get("request_limit")
        if self.max_request_limit is not None and req_limit is not None:
            if (
                isinstance(req_limit, bool)
                or not isinstance(req_limit, int)
                or req_limit < 1
                or req_limit > self.max_request_limit
            ):
                raise ProveviError(
                    f"agent request_limit {req_limit!r} exceeds profile execution.max_request_limit "
                    f"{self.max_request_limit!r}"
                )

    def check_db_access(
        self,
        *,
        read_only: bool = True,  # Whether the requested database operation is read-only
        rows: int | None = None,  # Optional requested or returned row count to check against max_rows
    ) -> None:  # Nothing; raises ProveviError when db_read_only or max_rows is violated
        """Verify that a database operation satisfies ``db_read_only`` and ``max_rows`` controls."""
        if self.db_read_only and not read_only:
            raise ProveviError("profile policy enforces data.db.read_only and forbids write database access")
        if self.max_rows is not None and rows is not None:
            if isinstance(rows, bool) or not isinstance(rows, int) or rows < 0 or rows > self.max_rows:
                raise ProveviError(f"database row count {rows!r} exceeds profile data.db.max_rows {self.max_rows!r}")

    def allows_cross_env_mcp(
        self,
        mcp_uri: str,  # Canonical selectorless mcp://org/domain/env/name URI
    ) -> bool:  # True when mcp_uri is explicitly listed in access.allowed_cross_env_mcps
        """Return True when mcp_uri is explicitly allowed across environments by this policy."""
        clean = mcp_uri.split("?", 1)[0].rstrip("/").lower()
        if not clean.startswith("mcp://"):
            return False
        for entry in self.allowed_cross_env_mcps:
            ent = entry.strip().split("?", 1)[0].rstrip("/").lower()
            if ent.startswith("mcp://") and ent == clean:
                return True
        return False

    def allows_llm_proxy_host(
        self,
        host: str,  # Normalized upstream hostname or IP literal
    ) -> bool:  # True when host is explicitly allowlisted for private/VPC LLM proxy egress
        """Return True when ``host`` matches an entry in ``llm_proxy_allowed_hosts``."""
        clean = host.strip().lower().rstrip(".")
        if not clean:
            return False
        for entry in self.llm_proxy_allowed_hosts:
            if entry.strip().lower().rstrip(".") == clean:
                return True
        return False

    def matching_approval_rules(
        self,
        mcp_server: str,  # Candidate MCP server name or ``mcp://`` URI
        tool_name: str,  # Candidate MCP tool name
        *,
        mcp_uri: str | None = None,  # Optional canonical ``mcp://org/domain/env/name`` URI
    ) -> tuple[ApprovalRule, ...]:  # Matching approval rules when HITL is enabled, else ``()``
        """Return all compiled ``human_in_loop.approval_rules`` matching ``(mcp_server, tool_name)``."""
        return self.human_in_loop.matching_rules(mcp_server, tool_name, mcp_uri=mcp_uri)

    def as_dict(self) -> dict[str, Any]:  # JSON-serializable summary of compiled policy controls
        """Return a JSON-serializable dictionary representing this compiled ProfilePolicy."""
        return {
            "network_mode": self.network_mode,
            "read_only_rootfs": self.read_only_rootfs,
            "allow_privileged": self.allow_privileged,
            "per_node_isolation": self.per_node_isolation,
            "sandbox_required": self.sandbox_required,
            "access_broker_required": self.access_broker_required,
            "ambient_credentials_allowed": self.ambient_credentials_allowed,
            "bundle_required": self.bundle_required,
            "db_read_only": self.db_read_only,
            "max_rows": self.max_rows,
            "allowed_models": list(self.allowed_models),
            "denied_models": list(self.denied_models),
            "llm_proxy_enabled": self.llm_proxy_enabled,
            "llm_proxy_allowed_hosts": list(self.llm_proxy_allowed_hosts),
            "rlm_allowed_models": list(self.rlm_allowed_models),
            "rlm_max_calls": self.rlm_max_calls,
            "rlm_max_concurrency": self.rlm_max_concurrency,
            "rlm_max_total_tokens": self.rlm_max_total_tokens,
            "rlm_max_cost_usd": self.rlm_max_cost_usd,
            "allow_code_mode": self.allow_code_mode,
            "code_mode_max_turns": self.code_mode_max_turns,
            "code_mode_turn_timeout_s": self.code_mode_turn_timeout_s,
            "code_mode_inline_stdout_bytes": self.code_mode_inline_stdout_bytes,
            "code_mode_max_turn_output_bytes": self.code_mode_max_turn_output_bytes,
            "allowed_tools": list(self.allowed_tools),
            "denied_tools": list(self.denied_tools),
            "allowed_backends": list(self.allowed_backends),
            "allow_dirty_code": self.allow_dirty_code,
            "allowed_code_uris": list(self.allowed_code_uris),
            "allowed_runtimes": list(self.allowed_runtimes),
            "allowed_images": list(self.allowed_images),
            "allow_external_images": self.allow_external_images,
            "allowed_image_sources": list(self.allowed_image_sources)
            if self.allowed_image_sources is not None
            else None,
            "allowed_image_registries": list(self.allowed_image_registries),
            "require_cataloged_images": self.require_cataloged_images,
            "image_auto_register": self.image_auto_register,
            "allowed_schemes": list(self.allowed_schemes),
            "denied_schemes": list(self.denied_schemes),
            "allowed_mcp_servers": list(self.allowed_mcp_servers),
            "allowed_cross_env_mcps": list(self.allowed_cross_env_mcps),
            "allowed_surface_types": list(self.allowed_surface_types),
            "external_facing_allowed": self.external_facing_allowed,
            "max_timeout": self.max_timeout,
            "max_request_limit": self.max_request_limit,
            "human_in_loop": self.human_in_loop.as_dict(),
            "profile_pin": self.profile_pin,
            "profile_sha256": self.profile_sha256,
            "warnings": list(self.warnings),
        }


def compile_profile_policy(
    source: ProfileResolution | ProfileChainResult | Mapping[str, Any],  # Resolved profile or raw profile mapping
    *,
    profile_pin: str | None = None,  # Optional pinned profile:// URI recorded on the policy
) -> ProfilePolicy:  # Validated compiled ProfilePolicy ready for runtime enforcement
    """Compile a resolved profile document into an enforceable `ProfilePolicy`."""
    warnings: tuple[str, ...] = ()
    sha: str | None = None
    eff_pin = profile_pin
    if isinstance(source, ProfileChainResult):
        doc = source.resolution.resolved
        warnings = source.resolution.warnings
        sha = source.resolution.sha256
        if eff_pin is None and source.chain:
            raw_pin = source.chain[-1].pinned_uri
            base_pin, sep_pin, query_pin = raw_pin.partition("?")
            clean_pin = base_pin.rstrip("/")
            if clean_pin.lower().endswith("/profile.yaml"):
                clean_pin = clean_pin[: -len("/profile.yaml")]
            eff_pin = f"{clean_pin}?{query_pin}" if sep_pin else clean_pin
    elif isinstance(source, ProfileResolution):
        doc = source.resolved
        warnings = source.warnings
        sha = source.sha256
    elif isinstance(source, Mapping):
        res = resolve_profile(source)
        doc = res.resolved
        sha = res.sha256
    else:
        raise ProveviError(f"cannot compile ProfilePolicy from {type(source).__name__}")

    present, raw_net = _nested_get(doc, ("sandbox", "network_mode"))
    net_mode: str | None = None
    if present and raw_net is not None:
        if not isinstance(raw_net, str) or raw_net not in NETWORK_MODES:
            raise ProveviError(f"profile sandbox.network_mode must be one of {NETWORK_MODES}, not {raw_net!r}")
        net_mode = raw_net

    db_ro = _as_bool_opt(doc, ("data", "db", "read_only"), False)
    max_rows = _as_pos_int_opt(doc, ("data", "db", "max_rows"))

    allowed_schemes = tuple(s.lower() for s in _as_str_tuple(doc, ("access", "allowed_schemes")))
    denied_schemes = tuple(s.lower() for s in _as_str_tuple(doc, ("access", "denied_schemes")))
    allowed_image_sources = _as_str_tuple_nullable(doc, ("execution", "allowed_image_sources"))
    if allowed_image_sources is not None:
        valid_sources = IMAGE_SOURCE_KINDS
        bad_sources = [s for s in allowed_image_sources if s not in valid_sources]
        if bad_sources:
            raise ProveviError(
                f"profile execution.allowed_image_sources contains unsupported source kind(s) "
                f"{bad_sources!r}; allowed: {valid_sources}"
            )

    present_lpe, raw_lpe = _nested_get(doc, ("execution", "llm_proxy_enabled"))
    if present_lpe and raw_lpe is None:
        raise ProveviError("profile execution.llm_proxy_enabled must be true or false, not None")
    present_acm, raw_acm = _nested_get(doc, ("execution", "allow_code_mode"))
    if present_acm and raw_acm is None:
        raise ProveviError("profile execution.allow_code_mode must be true or false, not None")

    raw_hil = doc.get("human_in_loop")
    compiled_hil = _parse_human_in_loop_policy(raw_hil, where="profile human_in_loop")

    return ProfilePolicy(
        network_mode=net_mode,
        read_only_rootfs=_as_bool_opt(doc, ("sandbox", "read_only_rootfs"), False),
        allow_privileged=_as_bool_opt(doc, ("sandbox", "allow_privileged"), False),
        per_node_isolation=_as_bool_opt(doc, ("sandbox", "per_node_isolation"), False),
        sandbox_required=_as_bool_opt(doc, ("sandbox", "required_by_default"), False),
        access_broker_required=_as_bool_opt(doc, ("access", "access_broker_required"), False),
        ambient_credentials_allowed=_as_bool_opt(doc, ("access", "ambient_credentials_allowed"), True),
        bundle_required=_as_bool_opt(doc, ("evidence", "bundle_required"), False),
        db_read_only=db_ro,
        max_rows=max_rows,
        allowed_models=_as_str_tuple(doc, ("execution", "allowed_models")),
        denied_models=_as_str_tuple(doc, ("execution", "denied_models")),
        llm_proxy_enabled=_as_bool_opt(doc, ("execution", "llm_proxy_enabled"), True),
        llm_proxy_allowed_hosts=tuple(
            h.strip().lower().rstrip(".")
            for h in _as_str_tuple(doc, ("execution", "llm_proxy_allowed_hosts"))
            if h.strip().rstrip(".")
        ),
        rlm_allowed_models=_as_str_tuple(doc, ("execution", "rlm_allowed_models")),
        rlm_max_calls=_as_pos_int_default(doc, ("execution", "rlm_max_calls"), 64),
        rlm_max_concurrency=_as_pos_int_default(doc, ("execution", "rlm_max_concurrency"), 4),
        rlm_max_total_tokens=_as_pos_int_opt(doc, ("execution", "rlm_max_total_tokens")),
        rlm_max_cost_usd=_as_pos_float_opt(doc, ("execution", "rlm_max_cost_usd")),
        allow_code_mode=_as_bool_opt(doc, ("execution", "allow_code_mode"), False),
        code_mode_max_turns=_as_pos_int_default(doc, ("execution", "code_mode_max_turns"), 16),
        code_mode_turn_timeout_s=_as_pos_float_default(doc, ("execution", "code_mode_turn_timeout_s"), 60.0),
        code_mode_inline_stdout_bytes=_as_pos_int_default(doc, ("execution", "code_mode_inline_stdout_bytes"), 4096),
        code_mode_max_turn_output_bytes=_as_pos_int_default(
            doc, ("execution", "code_mode_max_turn_output_bytes"), 16_777_216
        ),
        allowed_tools=_as_str_tuple(doc, ("tools", "allowed_tools")),
        denied_tools=_as_str_tuple(doc, ("tools", "denied_tools")),
        allowed_backends=_as_str_tuple(doc, ("execution", "allowed_backends")),
        allow_dirty_code=_as_bool_opt(doc, ("execution", "allow_dirty_code"), False),
        allowed_code_uris=_as_str_tuple(doc, ("execution", "allowed_code_uris")),
        allowed_runtimes=_as_str_tuple(doc, ("execution", "allowed_runtimes")),
        allowed_images=_as_str_tuple(doc, ("execution", "allowed_images")),
        allow_external_images=_as_bool_nullable(doc, ("execution", "allow_external_images")),
        allowed_image_sources=allowed_image_sources,
        allowed_image_registries=_as_str_tuple(doc, ("execution", "allowed_image_registries")),
        require_cataloged_images=_as_bool_opt(doc, ("execution", "require_cataloged_images"), False),
        image_auto_register=_as_bool_nullable(doc, ("execution", "image_auto_register")),
        allowed_schemes=allowed_schemes,
        denied_schemes=denied_schemes,
        allowed_mcp_servers=_as_str_tuple(doc, ("access", "allowed_mcp_servers")),
        allowed_cross_env_mcps=_as_str_tuple(doc, ("access", "allowed_cross_env_mcps")),
        allowed_surface_types=_as_str_tuple(doc, ("surfaces", "allowed_surface_types")),
        external_facing_allowed=_as_bool_opt(doc, ("surfaces", "external_facing_allowed"), True),
        max_timeout=_as_pos_float_opt(doc, ("execution", "max_timeout")),
        max_request_limit=_as_pos_int_opt(doc, ("execution", "max_request_limit")),
        authority_default_level=(
            doc.get("authority", {}).get("default_level")
            if isinstance(doc.get("authority"), Mapping)
            and isinstance(doc.get("authority", {}).get("default_level"), str)
            else None
        ),
        human_in_loop=compiled_hil,
        profile_pin=eff_pin,
        profile_sha256=sha,
        warnings=warnings,
    )


def _split_profile_folder_and_file(canon: str) -> tuple[str, str]:
    """Return ``(selectorless_folder_uri, profile_file_uri_with_selector)`` for a canonical profile:// URI."""
    from provcat import UriError, parse

    base, sep, query = canon.partition("?")
    clean_base = base.rstrip("/")
    if clean_base.endswith("/profile.yaml"):
        folder = clean_base[: -len("/profile.yaml")]
        try:
            parsed_folder = parse(folder)
        except UriError as exc:
            raise ProveviError(f"{canon!r} is not a valid profile URI: {exc}") from exc
        if not parsed_folder.authority or not parsed_folder.segments:
            raise ProveviError(f"{canon}: a profile URI must include an org and name")
    elif clean_base.lower().endswith((".yaml", ".yml")):
        raise ProveviError(f"{canon}: profile URI must name the profile folder or profile.yaml")
    else:
        folder = clean_base
    file_base = f"{folder}/profile.yaml"
    return folder, (f"{file_base}?{query}" if sep else file_base)


def _profile_file_uri(uri: str) -> str:
    """Resolve a profile folder or profile.yaml URI preserving any ?at= selector."""
    return _split_profile_folder_and_file(uri)[1]


def _read_profile_node(
    catalog: Catalog,
    canon: str,
    *,
    on_visit: Callable[[str], None] | None,
) -> tuple[ProfileChainNode, str]:
    """Read, parse and validate one profile node from provcat."""
    folder, file_uri = _split_profile_folder_and_file(canon)
    if on_visit is not None:
        on_visit(canon)

    fs = catalog.fs(register=False)
    try:
        with fs.open(file_uri, "rb") as fh:
            raw = fh.read()
    except Exception as exc:
        raise ProveviError(f"cannot read profile {canon}: {exc}") from exc
    try:
        raw_text = raw.decode("utf-8")
        parsed = yaml.safe_load(raw_text)
    except (UnicodeDecodeError, yaml.YAMLError) as exc:
        raise ProveviError(f"{canon} is not valid YAML: {exc}") from exc

    doc = _validate_profile_doc(parsed, canon)
    try:
        pinned = fs.pin(file_uri)
    except Exception:
        pinned = file_uri
    node = ProfileChainNode(
        uri=folder,
        pinned_uri=pinned,
        sha256=sha256_bytes(raw),
        doc=doc,
    )
    return node, raw_text


def read_profile_chain(
    catalog: Catalog,  # Open provcat Catalog used to fetch profile.yaml files
    uri: str,  # Logical profile:// URI (folder or profile.yaml, optional ?at= selector)
    *,
    on_visit: Callable[[str], None] | None = None,  # Optional hook called before reading each profile URI
    _seen: set[str] | None = None,  # Internal normalized folder cycle guard
) -> ProfileChainResult:  # Full ancestor chain, raw leaf document and accumulated resolution
    """Read a ``profile://`` inheritance chain from root ancestor to child and accumulate all hop warnings."""
    canon = _canonical_profile_uri(uri)
    folder, _ = _split_profile_folder_and_file(canon)
    seen = set() if _seen is None else _seen
    if folder in seen:
        raise ProveviError(f"profile inheritance cycle detected at {canon}")
    seen.add(folder)

    node, raw_text = _read_profile_node(catalog, canon, on_visit=on_visit)
    inh = node.doc.get("inheritance")
    parent_uri = inh.get("parent") if isinstance(inh, Mapping) else None
    if parent_uri:
        parent_chain = read_profile_chain(catalog, parent_uri, on_visit=on_visit, _seen=seen)
        merged_res = resolve_profile(node.doc, parent_chain.resolution.resolved, parent_uri=parent_uri)
        combined_warnings = tuple(dict.fromkeys([*parent_chain.resolution.warnings, *merged_res.warnings]))
        resolution = ProfileResolution(
            resolved=merged_res.resolved,
            field_origins=merged_res.field_origins,
            warnings=combined_warnings,
            sha256=merged_res.sha256,
            parent_uri=merged_res.parent_uri,
        )
        return ProfileChainResult(
            raw_doc=node.doc,
            chain=(*parent_chain.chain, node),
            resolution=resolution,
            raw_yaml=raw_text,
        )
    resolution = resolve_profile(node.doc, None, parent_uri=None)
    return ProfileChainResult(
        raw_doc=node.doc,
        chain=(node,),
        resolution=resolution,
        raw_yaml=raw_text,
    )


def read_profile(
    catalog: Catalog,  # Open provcat Catalog used to fetch profile.yaml
    uri: str,  # Logical profile:// URI (folder or profile.yaml, optional ?at= selector)
    *,
    resolve_parent: bool = True,  # When True, follow inheritance.parent chains
    on_visit: Callable[[str], None] | None = None,  # Optional hook called before reading each profile URI
    _seen: set[str] | None = None,  # Internal cycle guard
) -> ProfileResolution:  # Validated and optionally parent-resolved ProfileResolution
    """Read and optionally resolve a ``profile://`` YAML contract from provcat."""
    if resolve_parent:
        return read_profile_chain(catalog, uri, on_visit=on_visit, _seen=_seen).resolution
    canon = _canonical_profile_uri(uri)
    folder, _ = _split_profile_folder_and_file(canon)
    seen = set() if _seen is None else _seen
    if folder in seen:
        raise ProveviError(f"profile inheritance cycle detected at {canon}")
    seen.add(folder)
    node, _ = _read_profile_node(catalog, canon, on_visit=on_visit)
    inh = node.doc.get("inheritance")
    parent_uri = inh.get("parent") if isinstance(inh, Mapping) else None
    return resolve_profile(node.doc, None, parent_uri=parent_uri)


def write_profile(
    catalog: Catalog,  # Open provcat Catalog on a versioned store
    uri: str,  # Target logical profile:// folder URI (no ?at= selector)
    doc: Mapping[str, Any],  # Validated profile document mapping
    *,
    message: str = "commit profile",  # Folder commit message
) -> tuple[str, str]:  # (committed_pin_uri, sha256)
    """Validate, write and commit ``profile.yaml`` under a ``profile://`` folder URI."""
    canon = _canonical_profile_uri(uri)
    if "?" in canon:
        raise ProveviError(f"{canon}: write_profile requires an unpinned profile:// URI")
    clean_folder, file_uri = _split_profile_folder_and_file(canon)
    validated = _validate_profile_doc(doc, clean_folder)
    raw_bytes = yaml.safe_dump(validated, sort_keys=False, allow_unicode=True).encode("utf-8")
    digest = sha256_bytes(raw_bytes)
    fs = catalog.fs(register=False)
    with fs.transaction(commit_folder=clean_folder, message=message) as txn:
        with fs.open(file_uri, "wb") as fh:
            fh.write(raw_bytes)
    pinned = txn.committed_uri or clean_folder
    return pinned, digest


_WRAPPER_META_KEYS = frozenset({"value", "type", "description", "allowed_values", "required", "default", "notes"})


def _check_wrapper_type(val: Any, type_name: Any, path: str) -> None:
    """Validate an unwrapped leaf value against a wrapper's declared type name."""
    if not isinstance(type_name, str) or not type_name.strip():
        return
    t = type_name.strip().lower()
    checks: dict[str, bool] = {
        "string": isinstance(val, str),
        "str": isinstance(val, str),
        "boolean": isinstance(val, bool),
        "bool": isinstance(val, bool),
        "integer": isinstance(val, int) and not isinstance(val, bool),
        "int": isinstance(val, int) and not isinstance(val, bool),
        "number": isinstance(val, (int, float)) and not isinstance(val, bool),
        "float": isinstance(val, (int, float)) and not isinstance(val, bool),
        "list": isinstance(val, list),
        "array": isinstance(val, list),
        "object": isinstance(val, Mapping),
        "dict": isinstance(val, Mapping),
        "mapping": isinstance(val, Mapping),
    }
    if t in checks and not checks[t]:
        raise ProveviError(f"{path}: value {val!r} does not match declared wrapper type {type_name!r}")


def _unwrap_leaf(node: Any, path: str) -> Any:
    """Recursively unwrap and validate typed ``{value, type, ...}`` profile leaf wrappers."""
    if isinstance(node, Mapping):
        keys = set(node.keys())
        if "value" in keys:
            extra = sorted(keys - _WRAPPER_META_KEYS, key=str)
            if extra:
                raise ProveviError(f"{path}: wrapped profile field has unknown metadata keys: {', '.join(extra)}")
            raw_val = node["value"]
            if raw_val is None and "default" in node and node["default"] is not None:
                raw_val = node["default"]
            if node.get("required") is True and raw_val is None:
                raise ProveviError(f"{path}: required profile field is missing a value")
            unwrapped = _unwrap_leaf(raw_val, path)
            if unwrapped is not None:
                _check_wrapper_type(unwrapped, node.get("type"), path)
                allowed = node.get("allowed_values")
                if isinstance(allowed, list) and allowed:

                    def _matches_allowed(val: Any) -> bool:
                        """Compare val against allowed without conflating bool and int."""
                        return any(
                            (isinstance(val, bool) == isinstance(cand, bool)) and val == cand for cand in allowed
                        )

                    if isinstance(unwrapped, list):
                        bad = [item for item in unwrapped if not _matches_allowed(item)]
                        if bad:
                            raise ProveviError(f"{path}: value(s) {bad!r} not in allowed_values {allowed!r}")
                    elif not _matches_allowed(unwrapped):
                        raise ProveviError(f"{path}: value {unwrapped!r} not in allowed_values {allowed!r}")
            return unwrapped
        return {k: _unwrap_leaf(v, f"{path}.{k}") for k, v in node.items()}
    if isinstance(node, list):
        return [_unwrap_leaf(item, f"{path}[{idx}]") for idx, item in enumerate(node)]
    return copy.deepcopy(node)


def convert_wrapped_profile(
    doc: Mapping[str, Any],  # External profile document using typed {value, type, ...} leaf wrappers
    *,
    where: str = "wrapped profile",  # Label included in validation error messages
) -> tuple[dict[str, Any], tuple[str, ...]]:  # (flat_profile_doc, dropped_section_warnings)
    """Convert a typed-wrapper profile mapping into MahaCata's flat ``profile.yaml`` schema."""
    if not isinstance(doc, Mapping):
        raise ProveviError(f"{where}: profile document must be a mapping")
    flat: dict[str, Any] = {}
    warnings: list[str] = []
    for key, val in doc.items():
        if key not in _ALLOWED_TOP_KEYS:
            warnings.append(f"dropped unsupported top-level section {key!r}")
            continue
        flat[key] = _unwrap_leaf(val, f"{where}.{key}")
    validated = _validate_profile_doc(flat, where)
    compile_profile_policy(validated)
    return validated, tuple(warnings)
