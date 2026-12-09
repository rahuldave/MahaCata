"""Bounded discovery of logical catalog folders that hold a named manifest file.

``discover_manifest_folders`` is the shared catalog discovery routine used by
``provevi``, ``provrun`` and ``provui`` to locate manifest folders such as
``experiment.yaml``, ``model.yaml``, ``agent.yaml`` and ``profile.yaml`` under
a logical scheme without scanning unbounded trees.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any
from urllib.parse import quote

from .errors import ProvcatError
from .uri import parse

if TYPE_CHECKING:
    from .catalog import Catalog

__all__ = [
    "ManifestDiscovery",
    "discover_manifest_folders",
    "discover_manifest_folders_detailed",
]

_DEFAULT_MAX_ITEMS = 500
_DEFAULT_MAX_VISITS = 256
_DEFAULT_MAX_DEPTH = 8
_URI_SAFE = "-._~"
_PLACEHOLDER_RE = re.compile(r"\{([A-Za-z_][A-Za-z0-9_]*)\}")


@dataclass(frozen=True)
class ManifestDiscovery:
    """Result of a bounded manifest-folder discovery pass."""

    folders: tuple[str, ...]  # Sorted canonical logical folder URIs containing the manifest file
    roots: tuple[tuple[str, str], ...]  # Discovered candidate roots as (root_uri, source_kind) pairs
    truncated: bool = False  # True when discovery stopped at max_items or max_visits


def _matches_prefix(uri: str, prefix: str | None) -> bool:
    """Return True when uri equals prefix or is a child path under prefix."""
    if not prefix:
        return True
    clean = prefix.split("?", 1)[0].rstrip("/")
    return uri == clean or uri.startswith(clean + "/")


def _encode_logical_uri(scheme: str, segments: Iterable[str]) -> str:
    """Encode logical URI segments under scheme://."""
    encoded = [quote(str(seg), safe=_URI_SAFE) for seg in segments]
    if not encoded:
        return f"{scheme}://"
    if len(encoded) == 1:
        return f"{scheme}://{encoded[0]}"
    return f"{scheme}://{encoded[0]}/" + "/".join(encoded[1:])


def _scheme_static_root(
    target: str,
    *,
    default_ref: str | None = None,
    rest_name: str | None = None,
) -> tuple[str | None, list[str]]:
    """Return ``(static_prefix_uri, ordered_placeholders)`` for a scheme target template."""
    if not isinstance(target, str) or "://" not in target:
        return None, []
    clean_target = target.split("?", 1)[0]
    if "{ref}" in clean_target and isinstance(default_ref, str) and "{" not in default_ref:
        clean_target = clean_target.replace("{ref}", default_ref)
    if "{" not in clean_target:
        return clean_target.rstrip("/"), []
    scheme_part, rest = clean_target.split("://", 1)
    if not scheme_part or "{" in scheme_part or "}" in scheme_part:
        return None, []
    authority, sep, path_part = rest.partition("/")
    if not sep or "{" in authority or "}" in authority:
        return None, []
    prefix_segs: list[str] = []
    placeholders: list[str] = []
    in_placeholders = False
    for seg in path_part.split("/"):
        if not seg:
            continue
        if not in_placeholders:
            if "{" in seg or "}" in seg:
                m = _PLACEHOLDER_RE.fullmatch(seg)
                if not m:
                    return None, []
                in_placeholders = True
                placeholders.append(m.group(1))
            else:
                prefix_segs.append(seg)
        else:
            m = _PLACEHOLDER_RE.fullmatch(seg)
            if not m:
                return None, []
            placeholders.append(m.group(1))
    if not authority:
        static_root = f"{scheme_part}:///{'/'.join(prefix_segs)}" if prefix_segs else f"{scheme_part}://"
    else:
        static_root = (
            f"{scheme_part}://{authority}/{'/'.join(prefix_segs)}" if prefix_segs else f"{scheme_part}://{authority}"
        )
    try:
        parse(static_root)
    except ProvcatError:
        return None, []
    non_rest = [p for p in placeholders if p != rest_name]
    return static_root, non_rest


def _enumerate_scheme_roots(
    catalog: Catalog,
    scheme: str,
    spec: Mapping[str, Any] | Any,
    *,
    max_visits: int,
    max_items: int,
) -> tuple[list[str], bool]:
    """Walk static store prefixes for a scheme template to find concrete logical roots."""
    if isinstance(spec, Mapping):
        parts = list(spec.get("parts") or ())
        target = spec.get("target")
        tenant_part = spec.get("tenant")
        rest_name = spec.get("rest")
        default_ref = spec.get("ref")
    else:
        parts = list(getattr(spec, "parts", ()) or ())
        target = getattr(spec, "target", None)
        tenant_part = getattr(spec, "tenant", None)
        rest_name = getattr(spec, "rest", None)
        default_ref = getattr(spec, "ref", None)
    if not parts or not isinstance(target, str):
        return [], False
    static_root, non_rest = _scheme_static_root(target, default_ref=default_ref, rest_name=rest_name)
    if static_root is None:
        return [], False
    if not all(p in non_rest for p in parts):
        return [], False
    part_names = non_rest
    depth = len(part_names)
    roots: list[str] = []
    truncated = False
    stack: list[tuple[str, tuple[str, ...]]] = [(static_root, ())]
    visits = 0
    while stack:
        if visits >= max_visits or len(roots) >= max_items:
            truncated = True
            break
        visits += 1
        cur_uri, collected = stack.pop()
        if len(collected) == depth:
            if part_names == parts:
                roots.append(_encode_logical_uri(scheme, collected))
            else:
                by_name = dict(zip(part_names, collected))
                ordered = tuple(by_name[p] for p in parts)
                roots.append(_encode_logical_uri(scheme, ordered))
            continue
        try:
            children = catalog.list(cur_uri)
        except (ProvcatError, OSError):
            continue
        part_name = part_names[len(collected)]
        for child in children:
            if not child.uri.segments:
                continue
            seg = child.uri.segments[-1]
            if seg == ".provcat":
                continue
            if catalog.tenant is not None and tenant_part == part_name and seg != catalog.tenant:
                continue
            next_parts = (*collected, seg)
            if len(next_parts) < depth and child.kind != "folder":
                continue
            stack.append((str(child.uri), next_parts))
    return roots, truncated


def discover_manifest_folders_detailed(
    catalog: Catalog,  # Open provcat Catalog to search
    scheme: str,  # Logical scheme name such as "experiment", "model", "agent" or "profile"
    filename: str,  # Manifest filename inside each folder such as "experiment.yaml"
    *,
    prefix: str | None = None,  # Optional logical URI prefix filter
    config_view: Mapping[str, Any] | None = None,  # Optional preloaded config view; defaults to catalog.config
    extra_roots: Iterable[tuple[str, str]] = (),  # Additional (root_uri, source_kind) pairs to scan
    safe_check: Callable[[str], None] | None = None,  # Optional guard called on each root and folder URI
    max_items: int = _DEFAULT_MAX_ITEMS,  # Maximum manifest folders or roots to collect
    max_visits: int = _DEFAULT_MAX_VISITS,  # Maximum store list visits during scheme-root traversal
    max_depth: int = _DEFAULT_MAX_DEPTH,  # Maximum recursive directory depth under each root
) -> ManifestDiscovery:  # ManifestDiscovery with sorted folders, scanned roots and truncation flag
    """Discover logical folders under ``scheme://`` containing ``filename``, with root and cap details."""
    fs = catalog.fs(register=False)
    loaded_view = config_view if config_view is not None else (getattr(catalog, "config", None) or {})
    resolver = getattr(catalog, "resolver", None)
    serves_fn = getattr(resolver, "serves", None)
    spec_obj: Any = None
    if isinstance(loaded_view, Mapping):
        spec_obj = (loaded_view.get("schemes") or {}).get(scheme)
    if spec_obj is None:
        spec_obj = (getattr(resolver, "specs", None) or {}).get(scheme)
    spec_parts: tuple[str, ...] = (
        tuple(spec_obj.get("parts") or ())
        if isinstance(spec_obj, Mapping)
        else tuple(getattr(spec_obj, "parts", ()) or ())
    )
    spec_tenant: str | None = (
        spec_obj.get("tenant") if isinstance(spec_obj, Mapping) else getattr(spec_obj, "tenant", None)
    )

    def _allows_tenant(parsed_uri: Any) -> bool:
        """Return False when parsed_uri belongs to a different tenant than catalog."""
        if callable(serves_fn) and not serves_fn(parsed_uri):
            return False
        cat_tenant = getattr(catalog, "tenant", None)
        if cat_tenant is not None and spec_tenant and spec_parts:
            named = dict(zip(spec_parts, (parsed_uri.authority,) + parsed_uri.segments))
            if spec_tenant in named and named[spec_tenant] != cat_tenant:
                return False
        return True

    found: set[str] = set()
    candidate_roots: list[tuple[str, str]] = []
    truncated = False
    found_truncated = False

    def _record(folder_uri: str) -> None:
        """Validate, guard and record one manifest folder URI if within caps and prefix."""
        nonlocal truncated, found_truncated
        try:
            parsed = parse(folder_uri)
            canon = str(parsed.without_selector()).rstrip("/")
        except ProvcatError:
            return
        if parsed.scheme != scheme or not parsed.authority or (not parsed.segments and len(spec_parts) > 1):
            return
        if not _matches_prefix(canon, prefix):
            return
        if not _allows_tenant(parsed):
            return
        if canon in found:
            return
        if safe_check is not None:
            try:
                safe_check(f"{canon}/{filename}")
            except Exception:
                return
        if len(found) >= max_items:
            truncated = True
            found_truncated = True
            return
        found.add(canon)

    # 1. Explicit entries from config view (or fallback to catalog.resolver.entries)
    entries_map = loaded_view.get("entries") if isinstance(loaded_view, Mapping) else None
    if isinstance(entries_map, Mapping) and entries_map:
        for entry_key in sorted(entries_map.keys()):
            try:
                parsed_entry = parse(str(entry_key))
            except ProvcatError:
                continue
            if parsed_entry.scheme != scheme or not _allows_tenant(parsed_entry):
                continue
            canon_entry = str(parsed_entry.without_selector()).rstrip("/")
            if canon_entry.endswith(f"/{filename}"):
                _record(canon_entry[: -(len(filename) + 1)])
            else:
                candidate_roots.append((canon_entry, "entry"))
    else:
        resolver_entries = getattr(resolver, "entries", None) or {}
        for key in sorted(resolver_entries.keys()):
            if not key or key[0] != scheme or len(key) < 2:
                continue
            encoded = _encode_logical_uri(scheme, key[1:])
            try:
                parsed_enc = parse(encoded)
            except ProvcatError:
                continue
            if not _allows_tenant(parsed_enc):
                continue
            if encoded.endswith(f"/{filename}"):
                _record(encoded[: -(len(filename) + 1)])
            else:
                candidate_roots.append((encoded, "entry"))

    # 2. Prefix itself as a candidate root when it targets the same scheme
    if prefix:
        try:
            parsed_pref = parse(prefix)
            if parsed_pref.scheme == scheme and parsed_pref.authority and _allows_tenant(parsed_pref):
                candidate_roots.append((str(parsed_pref.without_selector()).rstrip("/"), "prefix"))
        except ProvcatError:
            pass

    # 3. Caller-supplied roots (e.g. web scheme enumeration with custom warnings)
    has_extra = False
    for root_uri, source_kind in extra_roots:
        has_extra = True
        try:
            parsed_extra = parse(root_uri)
        except ProvcatError:
            continue
        if not _allows_tenant(parsed_extra):
            continue
        if len(candidate_roots) >= max_items:
            truncated = True
            break
        candidate_roots.append((root_uri, source_kind))

    # 4. Logical scheme static root traversal when no custom scheme roots were passed
    if not has_extra and spec_obj is not None:
        scheme_roots, scheme_trunc = _enumerate_scheme_roots(
            catalog, scheme, spec_obj, max_visits=max_visits, max_items=max_items
        )
        if scheme_trunc:
            truncated = True
        for r_uri in scheme_roots:
            if len(candidate_roots) >= max_items:
                truncated = True
                break
            candidate_roots.append((r_uri, "scheme"))

    # 5. Scan candidate roots via CatalogFS.find()
    seen_roots: dict[str, str] = {}
    for root_uri, source_kind in candidate_roots:
        if found_truncated:
            break
        if root_uri in seen_roots:
            continue
        if len(seen_roots) >= max_items:
            truncated = True
            break
        seen_roots[root_uri] = source_kind
        try:
            if safe_check is not None:
                safe_check(root_uri)
            paths = fs.find(root_uri, maxdepth=max_depth)
        except Exception:
            continue
        for raw_path in sorted(paths):
            if "/.provcat/" in raw_path or raw_path.endswith("/.provcat"):
                continue
            clean = raw_path.split("?", 1)[0].rstrip("/")
            if clean.endswith(f"/{filename}"):
                _record(clean[: -(len(filename) + 1)])
                if found_truncated:
                    break

    return ManifestDiscovery(
        folders=tuple(sorted(found)),
        roots=tuple(sorted(seen_roots.items(), key=lambda x: x[0])),
        truncated=truncated,
    )


def discover_manifest_folders(
    catalog: Catalog,  # Open provcat Catalog to search
    scheme: str,  # Logical scheme name such as "experiment", "model", "agent" or "profile"
    filename: str,  # Manifest filename inside each folder such as "experiment.yaml"
    *,
    prefix: str | None = None,  # Optional logical URI prefix filter
    config_view: Mapping[str, Any] | None = None,  # Optional preloaded config view; defaults to catalog.config
    max_items: int = _DEFAULT_MAX_ITEMS,  # Maximum manifest folders to collect
    max_visits: int = _DEFAULT_MAX_VISITS,  # Maximum store list visits during scheme-root traversal
) -> list[str]:  # Sorted list of logical folder URIs containing filename
    """Return sorted logical folder URIs under ``scheme://`` containing ``filename``."""
    result = discover_manifest_folders_detailed(
        catalog,
        scheme,
        filename,
        prefix=prefix,
        config_view=config_view,
        max_items=max_items,
        max_visits=max_visits,
    )
    return list(result.folders)
