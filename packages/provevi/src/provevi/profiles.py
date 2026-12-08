"""Inheritable governance and runtime profiles addressed by ``profile://`` URIs.

A profile is a YAML document (``profile.yaml``) stored in provcat under
``profile://org/domain/env/name``. A base profile defines organization
defaults, and a child profile overlays only the fields specific to a project
or user-facing app. ``resolve_profile()`` merges child over parent and emits a
field-level report flagging any loosened safety controls.
"""

from __future__ import annotations

import copy
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import yaml

from .errors import ProveviError
from .events import sha256_bytes

if TYPE_CHECKING:
    from provcat import Catalog

__all__ = [
    "AUTHORITY_LEVELS",
    "OVERRIDE_POLICIES",
    "ProfileChainNode",
    "ProfileChainResult",
    "ProfileResolution",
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

#: Supported inheritance override modes on a base or child profile.
OVERRIDE_POLICIES: tuple[str, ...] = ("strict", "additive", "replace_allowed")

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


def _validate_profile_doc(doc: Any, where: str) -> dict[str, Any]:
    """Check that doc is a valid profile mapping with known top-level sections."""
    if not isinstance(doc, Mapping):
        raise ProveviError(f"{where}: profile document must be a mapping")
    unknown = sorted(set(doc) - _ALLOWED_TOP_KEYS, key=str)
    if unknown:
        raise ProveviError(f"{where}: unknown profile sections: {', '.join(map(str, unknown))}")
    inh = doc.get("inheritance")
    if inh is not None:
        if not isinstance(inh, Mapping):
            raise ProveviError(f"{where}: inheritance must be a mapping")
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
    return copy.deepcopy(dict(doc))


def _check_control_loosening(
    parent: Mapping[str, Any],
    resolved: Mapping[str, Any],
) -> list[str]:
    """Return human-readable warnings for any safety control loosened relative to parent."""
    warnings: list[str] = []
    for guarded_sec in ("authority", "surfaces", "access", "sandbox", "human_in_loop", "evidence"):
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

    bool_rules = (
        ("surfaces", "external_facing_allowed", True),
        ("access", "ambient_credentials_allowed", True),
        ("access", "access_broker_required", False),
        ("sandbox", "required_by_default", False),
        ("evidence", "bundle_required", False),
    )
    for sec, key, looser_val in bool_rules:
        p_sec = parent.get(sec) if isinstance(parent.get(sec), Mapping) else {}
        r_sec = resolved.get(sec) if isinstance(resolved.get(sec), Mapping) else {}
        if key in p_sec and p_sec[key] != looser_val:
            if key in r_sec and r_sec[key] == looser_val:
                warnings.append(f"{sec}.{key} loosened from {p_sec[key]!r} to {r_sec[key]!r}")
            elif key in r_sec and r_sec[key] is None:
                warnings.append(f"{sec}.{key} cleared from {p_sec[key]!r}")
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


def resolve_profile(
    child_doc: Mapping[str, Any],  # Child (or standalone base) profile mapping
    parent_doc: Mapping[str, Any] | None = None,  # Optional parent profile mapping to inherit from
    *,
    parent_uri: str | None = None,  # Optional parent profile URI for metadata
) -> ProfileResolution:  # Resolved profile with origins and warnings
    """Merge a child profile over an optional parent profile and emit a resolution report."""
    child = _validate_profile_doc(child_doc, "child profile")
    origins: dict[str, str] = {}

    if parent_doc is None:
        for sec, val in child.items():
            if isinstance(val, Mapping):
                for k in val:
                    origins[f"{sec}.{k}"] = "added"
            else:
                origins[sec] = "added"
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
        if isinstance(val, Mapping):
            for k in val:
                origins[f"{sec}.{k}"] = "inherited"
        else:
            origins[sec] = "inherited"

    for sec, c_val in child.items():
        if sec not in merged:
            merged[sec] = copy.deepcopy(c_val)
            if isinstance(c_val, Mapping):
                for k in c_val:
                    origins[f"{sec}.{k}"] = "added"
            else:
                origins[sec] = "added"
            continue
        p_val = merged[sec]
        if isinstance(p_val, Mapping) and isinstance(c_val, Mapping):
            for k, v in c_val.items():
                if policy == "strict":
                    if sec == "inheritance" and k == "override_policy" and v != "strict":
                        raise ProveviError("strict parent profile forbids weakening inheritance.override_policy")
                    if k in p_val and sec not in ("metadata", "inheritance") and v != p_val[k]:
                        raise ProveviError(f"strict parent profile forbids overriding {sec}.{k}")
                origins[f"{sec}.{k}"] = "overridden" if k in p_val else "added"
                merged[sec][k] = copy.deepcopy(v)
        else:
            if policy == "strict" and sec != "metadata" and c_val != p_val:
                raise ProveviError(f"strict parent profile forbids overriding {sec}")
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
