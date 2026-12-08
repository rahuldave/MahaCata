"""Extended CLI command implementations and helpers for ``prove``.

This internal module supports ``provevi.cli`` with catalog discovery, project,
app, profile, experiment, agent diff, leaderboard, progression, trace, replay,
artifact/payload inspection, answer promotion, and saved-filter commands.
"""

from __future__ import annotations

import difflib
import json
import math
import os
import re
import sys
from collections.abc import Mapping
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import quote

import yaml

from .checks import bundle_pin, read_bundle_file, read_events, verify
from .errors import EvidenceError, ProveviError, RunNotFound
from .evals import cohens_kappa, numeric_score
from .events import EvidenceEvent, sha256_bytes
from .experiments import Experiment, experiments_compatible, read_experiment, write_experiment
from .live import replay
from .profiles import read_profile, read_profile_chain, write_profile
from .projects import ProjectManifest, delete_project, list_projects, read_project, write_project
from .runs import find_run
from .store import EvidenceStore, FileStore, open_store, resolve_store_uri
from .telemetry import LEVELS, TelemetryPolicy

#: Valid saved-filter preset name pattern (matches provui Eval Workbench).
FILTER_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")

_PLACEHOLDER_RE = re.compile(r"^\{([A-Za-z_][A-Za-z0-9_]*)\}$")
_HEX_RE = re.compile(r"^[0-9a-f]+$")
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_SAFE_URI_CHARS = "-._~"
_MAX_DISCOVER_ITEMS = 500
_MAX_DISCOVER_VISITS = 4000

_TRACE_EVENTS = frozenset(
    {
        "run_created",
        "prompt_rendered",
        "model_called",
        "tool_called",
        "span_recorded",
        "sandbox_started",
        "trace_imported",
        "output_artifact_created",
        "step_failed",
        "run_completed",
        "run_failed",
    }
)


def open_cli_store(args: Any, *, create: bool = False) -> EvidenceStore:
    """Open the evidence store resolved from ``--store``, env fallbacks, or ``--runs``."""
    uri = resolve_store_uri(getattr(args, "store", None))
    return open_store(uri, args.runs, create=create)


def require_sqlite(store: EvidenceStore, what: str) -> Any:
    """Require a SQLite store for queries that the file store cannot answer."""
    if isinstance(store, FileStore):
        raise ProveviError(f"the file store cannot answer {what}; give --store sqlite:///path")
    return store


def require_writable_sqlite(args: Any, what: str) -> Any:
    """Open the resolved SQLite store in writable mode for mutations."""
    uri = resolve_store_uri(getattr(args, "store", None))
    if not uri:
        raise ProveviError(f"recording {what} requires --store sqlite:///path")
    store = open_store(uri, args.runs, create=True)
    if isinstance(store, FileStore):
        raise ProveviError(f"the file store cannot store {what}; give --store sqlite:///path")
    return store


def open_cli_catalog(config: str | None, tenant: str | None = None, *, writable: bool = False) -> Any:
    """Open a provcat Catalog, enabling writable YamlConfig when ``writable`` is True."""
    from provcat import Catalog, open_config

    if writable:
        source = open_config(config, writable=True)
        return Catalog.open(source, tenant=tenant)
    return Catalog.open(config, tenant=tenant)


def resolve_run_folder(args: Any, store: EvidenceStore) -> Path | None:
    """Find a run's local folder from ``--runs`` or the store, returning None if absent."""
    try:
        return find_run(args.run, args.runs)
    except RunNotFound:
        folder = None if isinstance(store, FileStore) else store.run_folder(str(args.run))
        if folder is not None and (folder / "evidence").is_dir():
            return folder
        return None


def load_run_events(args: Any, store: EvidenceStore | None = None) -> list[EvidenceEvent]:
    """Load the EvidenceEvents of ``args.run`` from SQLite or the local run folder."""
    st = store if store is not None else open_cli_store(args, create=False)
    if isinstance(st, FileStore) or st.run(str(args.run)) is None:
        folder = resolve_run_folder(args, st)
        if folder is None:
            raise RunNotFound(f"no run {args.run!r}")
        return read_events(folder / "evidence")
    events: list[EvidenceEvent] = []
    for n, line in enumerate(st.read_run(str(args.run)).lines()):
        try:
            events.append(EvidenceEvent.from_line(line))
        except (ValueError, TypeError) as exc:
            raise EvidenceError(f"line {n}: not an event: {exc}") from exc
    return events


def _pinned_bundle_for(args: Any, store: EvidenceStore, folder: Path | None) -> str | None:
    """Return the committed ``pinned_bundle`` URI for ``args.run`` from SQLite or ``bundle.json``."""
    if not isinstance(store, FileStore):
        row = store.run(str(args.run))
        if isinstance(row, dict) and isinstance(row.get("pinned_bundle"), str) and row["pinned_bundle"]:
            return row["pinned_bundle"]
    if folder is not None:
        try:
            return bundle_pin(folder)
        except EvidenceError:
            return None
    return None


def _commit_if_supported(cat: Any, folder_uri: str, message: str, *, fallback_uri: str) -> str:
    """Commit ``folder_uri`` if its backing store supports commits, else return a pinned URI."""
    from provcat import ProvcatError

    res = cat.resolve(folder_uri)
    store = cat.stores.get(res.physical.scheme)
    if store is not None and callable(getattr(store, "commit", None)):
        return str(cat.fs(register=False).commit(folder_uri, message))
    try:
        return str(cat.fs(register=False).pin(fallback_uri))
    except ProvcatError:
        return fallback_uri


def _scheme_static_root(spec: Mapping[str, Any]) -> tuple[str | None, list[str]]:
    """Return ``(static_physical_root, remaining_placeholder_names)`` for a scheme template."""
    from provcat import UriError, parse

    parts = list(spec.get("parts") or [])
    target = str(spec.get("target") or "").split("?", 1)[0]
    default_ref = spec.get("ref")
    if parts and target and "{ref}" in target and isinstance(default_ref, str) and "{" not in default_ref:
        target = target.replace("{ref}", default_ref)
    if "://" not in target or "{" not in target:
        return None, []
    scheme_part, rest = target.split("://", 1)
    if "{" in scheme_part or "}" in scheme_part:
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
            if m:
                placeholders.append(m.group(1))
    if not authority:
        static_root = f"{scheme_part}:///{'/'.join(prefix_segs)}" if prefix_segs else f"{scheme_part}://"
    else:
        static_root = (
            f"{scheme_part}://{authority}/{'/'.join(prefix_segs)}" if prefix_segs else f"{scheme_part}://{authority}"
        )
    try:
        parse(static_root)
    except UriError:
        return None, []
    rest_name = spec.get("rest")
    non_rest = [p for p in placeholders if p != rest_name]
    return static_root, non_rest


def _encode_logical_uri(scheme: str, segments: tuple[str, ...]) -> str:
    """Build a canonical logical ``scheme://authority/seg/...`` URI from segments."""
    encoded = [quote(s, safe=_SAFE_URI_CHARS) for s in segments]
    if len(encoded) == 1:
        return f"{scheme}://{encoded[0]}"
    return f"{scheme}://{encoded[0]}/{'/'.join(encoded[1:])}"


def _matches_prefix(uri: str, prefix: str | None) -> bool:
    """Return True when ``uri`` matches ``prefix`` by whole URI path segments."""
    if not prefix:
        return True
    clean = prefix.split("?", 1)[0].rstrip("/")
    return uri == clean or uri.startswith(clean + "/")


def discover_manifest_folders(
    cat: Any,
    scheme: str,
    filename: str,
    *,
    prefix: str | None = None,
) -> list[str]:
    """Discover logical folder URIs under ``scheme://`` containing ``filename``."""
    from provcat import ProvcatError, parse

    fs = cat.fs(register=False)
    loaded_view = cat.config or {}
    found: set[str] = set()
    candidate_roots: list[str] = []

    def _record(folder_uri: str) -> None:
        """Validate and record one manifest folder URI if it matches the prefix."""
        if len(found) >= _MAX_DISCOVER_ITEMS:
            return
        try:
            parsed = parse(folder_uri)
            canon = str(parsed.without_selector()).rstrip("/")
        except ProvcatError:
            return
        if parsed.scheme != scheme or not parsed.authority or not parsed.segments:
            return
        if not _matches_prefix(canon, prefix):
            return
        found.add(canon)

    # 1. Explicit entries matching scheme
    for entry_key in sorted((loaded_view.get("entries") or {}).keys()):
        try:
            parsed_entry = parse(entry_key)
        except ProvcatError:
            continue
        if parsed_entry.scheme != scheme:
            continue
        canon_entry = str(parsed_entry.without_selector()).rstrip("/")
        if canon_entry.endswith(f"/{filename}"):
            _record(canon_entry[: -(len(filename) + 1)])
        else:
            candidate_roots.append(canon_entry)

    # 2. Prefix itself as a candidate root when it targets the same scheme
    if prefix:
        try:
            parsed_pref = parse(prefix)
            if parsed_pref.scheme == scheme and parsed_pref.authority:
                candidate_roots.append(str(parsed_pref.without_selector()).rstrip("/"))
        except ProvcatError:
            pass

    # 3. Logical scheme static root traversal
    spec = (loaded_view.get("schemes") or {}).get(scheme)
    if isinstance(spec, Mapping):
        parts = list(spec.get("parts") or [])
        static_root, placeholders = _scheme_static_root(spec)
        if parts and static_root is not None:
            depth = len(placeholders) if placeholders else len(parts)
            part_names = placeholders if placeholders else parts
            tenant_part = spec.get("tenant")
            stack: list[tuple[str, tuple[str, ...]]] = [(static_root, ())]
            visits = 0
            while stack and visits < _MAX_DISCOVER_VISITS and len(found) < _MAX_DISCOVER_ITEMS:
                visits += 1
                cur_uri, collected = stack.pop()
                if len(collected) == depth:
                    if part_names == parts:
                        candidate_roots.append(_encode_logical_uri(scheme, collected))
                    else:
                        # Map captured placeholders back to part order when subset matches.
                        by_name = dict(zip(part_names, collected))
                        if all(p in by_name for p in parts):
                            ordered = tuple(by_name[p] for p in parts)
                            candidate_roots.append(_encode_logical_uri(scheme, ordered))
                    continue
                try:
                    children = cat.list(cur_uri)
                except (ProvcatError, OSError):
                    continue
                part_name = part_names[len(collected)]
                for child in children:
                    if not child.uri.segments:
                        continue
                    seg = child.uri.segments[-1]
                    if seg == ".provcat":
                        continue
                    if cat.tenant is not None and tenant_part == part_name and seg != cat.tenant:
                        continue
                    next_parts = (*collected, seg)
                    if len(next_parts) < depth and child.kind != "folder":
                        continue
                    stack.append((str(child.uri), next_parts))

    # 4. Scan candidate roots via CatalogFS.find()
    seen_roots: set[str] = set()
    for root_uri in candidate_roots:
        if root_uri in seen_roots or len(found) >= _MAX_DISCOVER_ITEMS:
            continue
        seen_roots.add(root_uri)
        try:
            paths = fs.find(root_uri, maxdepth=8)
        except (ProvcatError, FileNotFoundError, OSError):
            continue
        for raw_path in sorted(paths):
            if "/.provcat/" in raw_path or raw_path.endswith("/.provcat"):
                continue
            clean = raw_path.split("?", 1)[0].rstrip("/")
            if clean.endswith(f"/{filename}"):
                _record(clean[: -(len(filename) + 1)])

    return sorted(found)


# ---------------------------------------------------------------------------
# 2. prove project list|show|write|delete
# ---------------------------------------------------------------------------


def cmd_project_list(args: Any) -> int:
    """List cataloged projects registered in provcat configuration."""
    cat = open_cli_catalog(args.config, args.tenant, writable=False)
    records = list_projects(cat, prefix=args.prefix)
    if args.json:
        print(json.dumps([r.as_dict() for r in records], indent=2))
        return 0
    for rec in records:
        owner = f"  owner={rec.project.owner}" if rec.project.owner else ""
        tenant = f"  tenant={rec.tenant}" if rec.tenant else ""
        print(f"{rec.uri}  [{rec.project.kind}]  {rec.project.description}{owner}{tenant}")
    return 0


def cmd_project_show(args: Any) -> int:
    """Show one cataloged project manifest from provcat configuration."""
    cat = open_cli_catalog(args.config, args.tenant, writable=False)
    rec = read_project(cat, args.uri)
    if args.json:
        print(json.dumps(rec.as_dict(), indent=2))
        return 0
    tenant = f"  tenant={rec.tenant}" if rec.tenant else ""
    print(f"{rec.uri}  sha256 {rec.sha256[:12]}{tenant}")
    print("  " + rec.project.to_bytes().decode("utf-8").rstrip().replace("\n", "\n  "))
    return 0


def cmd_project_write(args: Any) -> int:
    """Create or update one cataloged project manifest in provcat configuration."""
    cat = open_cli_catalog(args.config, args.tenant, writable=True)
    manifest = ProjectManifest(
        kind=args.kind,
        description=args.description,
        owner=args.owner or "",
        default_experiment=args.default_experiment,
        canary_experiments=tuple(args.canary_experiment or ()),
        experiments=tuple(args.experiment or ()),
        agents=tuple(args.agent or ()),
        entrypoint=args.entrypoint or "",
        supports_online=bool(args.supports_online),
    )
    rec = write_project(cat, args.uri, manifest, tenant=args.tenant)
    if args.json:
        print(json.dumps(rec.as_dict(), indent=2))
        return 0
    print(f"{rec.uri}  sha256 {rec.sha256[:12]}  kind={rec.project.kind}")
    return 0


def cmd_project_delete(args: Any) -> int:
    """Delete one cataloged project manifest from provcat configuration."""
    cat = open_cli_catalog(args.config, args.tenant, writable=True)
    deleted_uri = delete_project(cat, args.uri, tenant=args.tenant)
    if args.json:
        print(json.dumps({"deleted": True, "uri": deleted_uri}, indent=2))
        return 0
    print(f"deleted {deleted_uri}")
    return 0


# ---------------------------------------------------------------------------
# 3. prove app list|show|write|delete (provevi_apps SQLite table)
# ---------------------------------------------------------------------------


def cmd_app_list(args: Any) -> int:
    """List user-facing 5-segment apps stored in the SQLite ``provevi_apps`` table."""
    store = require_sqlite(open_cli_store(args, create=False), "user-facing apps")
    rows = store.apps(project_uri=args.project, status=args.status, profile_uri=args.profile)
    if args.json:
        print(json.dumps(rows, indent=2))
        return 0
    for r in rows:
        bound_prof = r.get("profile_pin") or r.get("profile_uri")
        prof = f"  profile={bound_prof}" if bound_prof else ""
        print(f"{r['app_uri']}  [{r['status']}]  {r['name']}  project={r['project_uri']}{prof}")
    return 0


def cmd_app_show(args: Any) -> int:
    """Show one user-facing app record from the SQLite ``provevi_apps`` table."""
    store = require_sqlite(open_cli_store(args, create=False), "user-facing apps")
    rec = store.app(args.uri)
    if rec is None:
        raise ProveviError(f"no app {args.uri} in the store")
    if args.json:
        print(json.dumps(rec, indent=2))
        return 0
    print(yaml.safe_dump(rec, sort_keys=False, allow_unicode=True).rstrip())
    return 0


def _resolve_latest_profile_pin(cat: Any, profile_uri: str) -> str:
    """Resolve and validate ``profile_uri`` via ``read_profile_chain`` and return its folder-level pin."""
    from provcat import ProvcatError

    chain_res = read_profile_chain(cat, profile_uri)
    leaf = chain_res.chain[-1]
    try:
        folder_pin = str(cat.fs(register=False).pin(leaf.uri))
        if "?at=" in folder_pin:
            return f"{leaf.uri}?at={folder_pin.split('?at=', 1)[1]}"
    except ProvcatError:
        pass
    if "?at=" in leaf.pinned_uri:
        selector = leaf.pinned_uri.split("?at=", 1)[1]
        return f"{leaf.uri}?at={selector}"
    return leaf.uri


def cmd_app_write(args: Any) -> int:
    """Insert or update one user-facing app in ``provevi_apps``, optionally refreshing ``profile_pin``."""
    store = require_writable_sqlite(args, "user-facing apps")
    existing = store.app(args.uri)

    project_uri = args.project if args.project is not None else (existing["project_uri"] if existing else None)
    name = args.name if args.name is not None else (existing["name"] if existing else None)
    if not project_uri:
        raise ProveviError("creating an app requires --project project://...")
    if not name:
        raise ProveviError("creating an app requires --name NAME")

    description = args.description if args.description is not None else (existing["description"] if existing else "")
    owner = args.owner if args.owner is not None else (existing["owner"] if existing else "")
    profile_uri = args.profile if args.profile is not None else (existing["profile_uri"] if existing else None)
    profile_pin = args.profile_pin if args.profile_pin is not None else (existing["profile_pin"] if existing else None)
    surfaces = args.surface if args.surface is not None else (existing["surfaces"] if existing else [])
    entrypoints = args.entrypoint if args.entrypoint is not None else (existing["entrypoints"] if existing else [])
    status = args.status if args.status is not None else (existing["status"] if existing else "draft")

    if args.update_pin:
        if not profile_uri:
            raise ProveviError("--update-pin requires --profile or an existing profile_uri on the app")
        if not args.config and not os.environ.get("PROVCAT_CONFIG"):
            raise ProveviError("--update-pin requires --config CFG")
        cat = open_cli_catalog(args.config, args.tenant, writable=False)
        profile_pin = _resolve_latest_profile_pin(cat, profile_uri)

    rec = store.upsert_app(
        args.uri,
        project_uri,
        name=name,
        description=description,
        owner=owner,
        profile_uri=profile_uri,
        profile_pin=profile_pin,
        surfaces=surfaces,
        entrypoints=entrypoints,
        status=status,
    )
    if args.json:
        print(json.dumps(rec, indent=2))
        return 0
    pin_info = f"  profile_pin={rec['profile_pin']}" if rec.get("profile_pin") else ""
    print(f"{rec['app_uri']}  [{rec['status']}]  {rec['name']}{pin_info}")
    return 0


def cmd_app_delete(args: Any) -> int:
    """Delete one user-facing app from the SQLite ``provevi_apps`` table."""
    store = require_writable_sqlite(args, "user-facing apps")
    deleted = store.delete_app(args.uri)
    if not deleted:
        raise ProveviError(f"no app {args.uri} in the store")
    if args.json:
        print(json.dumps({"deleted": True, "app_uri": args.uri.rstrip("/")}, indent=2))
        return 0
    print(f"deleted {args.uri.rstrip('/')}")
    return 0


# ---------------------------------------------------------------------------
# 4. prove profile list|show|resolve|write
# ---------------------------------------------------------------------------


def cmd_profile_list(args: Any) -> int:
    """Discover and list ``profile.yaml`` manifests in the catalog."""
    cat = open_cli_catalog(args.config, args.tenant, writable=False)
    folders = discover_manifest_folders(cat, "profile", "profile.yaml", prefix=args.prefix)
    rows: list[dict[str, Any]] = []
    for folder_uri in folders:
        try:
            chain_res = read_profile_chain(cat, folder_uri)
            leaf = chain_res.chain[-1]
            inh = chain_res.raw_doc.get("inheritance")
            parent = inh.get("parent") if isinstance(inh, Mapping) else None
            auth = chain_res.resolution.resolved.get("authority")
            level = auth.get("default_level") if isinstance(auth, Mapping) else None
            rows.append(
                {
                    "uri": leaf.uri,
                    "pinned_uri": leaf.pinned_uri,
                    "sha256": leaf.sha256,
                    "parent": parent,
                    "authority_level": level,
                    "warnings": list(chain_res.resolution.warnings),
                }
            )
        except ProveviError as exc:
            try:
                raw_res = read_profile(cat, folder_uri, resolve_parent=False)
                rows.append(
                    {
                        "uri": folder_uri,
                        "pinned_uri": folder_uri,
                        "sha256": raw_res.sha256,
                        "parent": raw_res.parent_uri,
                        "authority_level": None,
                        "warnings": [],
                        "error": str(exc),
                    }
                )
            except ProveviError:
                rows.append({"uri": folder_uri, "error": str(exc)})
    if args.json:
        print(json.dumps(rows, indent=2))
        return 0
    for r in rows:
        if r.get("error") and "sha256" not in r:
            print(f"{r['uri']}  error={r['error']}")
            continue
        bits = [f"{r['uri']}  sha256 {str(r['sha256'])[:12]}"]
        if r.get("authority_level"):
            bits.append(f"level={r['authority_level']}")
        if r.get("parent"):
            bits.append(f"parent={r['parent']}")
        if r.get("warnings"):
            bits.append(f"warnings={len(r['warnings'])}")
        if r.get("error"):
            bits.append(f"error={r['error']}")
        print("  ".join(bits))
    return 0


def cmd_profile_show(args: Any) -> int:
    """Show a profile's raw YAML and its full ancestor inheritance chain."""
    cat = open_cli_catalog(args.config, args.tenant, writable=False)
    chain_res = read_profile_chain(cat, args.uri)
    if args.json:
        print(json.dumps(chain_res.as_dict(), indent=2))
        return 0
    leaf = chain_res.chain[-1]
    print(f"{leaf.uri}  pinned={leaf.pinned_uri}  sha256 {leaf.sha256[:12]}")
    print("chain:")
    for idx, node in enumerate(chain_res.chain, start=1):
        print(f"  {idx}. {node.uri}  ({node.pinned_uri})  sha256 {node.sha256[:12]}")
    print("raw:")
    print("  " + chain_res.raw_yaml.rstrip().replace("\n", "\n  "))
    return 0


def cmd_profile_resolve(args: Any) -> int:
    """Resolve a profile's inheritance chain and print merged config and control-loosening warnings."""
    cat = open_cli_catalog(args.config, args.tenant, writable=False)
    chain_res = read_profile_chain(cat, args.uri)
    res = chain_res.resolution
    if args.json:
        print(json.dumps(res.as_dict(), indent=2))
        return 0
    print(f"resolved sha256 {res.sha256[:12]}" + (f"  parent={res.parent_uri}" if res.parent_uri else ""))
    print(yaml.safe_dump(res.resolved, sort_keys=False, allow_unicode=True).rstrip())
    if res.warnings:
        print("warnings:")
        for w in res.warnings:
            print(f"  warning: {w}")
    return 0


def cmd_profile_write(args: Any) -> int:
    """Validate and commit a ``profile.yaml`` file to a ``profile://`` URI."""
    path = Path(args.file)
    try:
        raw_text = path.read_text(encoding="utf-8")
        doc = yaml.safe_load(raw_text)
    except (OSError, UnicodeDecodeError, yaml.YAMLError) as exc:
        raise ProveviError(f"cannot read profile file {path}: {exc}") from exc
    cat = open_cli_catalog(args.config, args.tenant, writable=False)
    pinned, digest = write_profile(cat, args.uri, doc, message=args.message)
    if args.json:
        print(json.dumps({"uri": args.uri.rstrip("/"), "pinned": pinned, "sha256": digest}, indent=2))
        return 0
    print(f"{pinned}  sha256 {digest[:12]}")
    return 0


# ---------------------------------------------------------------------------
# 5. prove experiment write|diff|compare
# ---------------------------------------------------------------------------


def cmd_experiment_write(args: Any) -> int:
    """Write and commit an ``experiment.yaml`` manifest through provcat."""
    exp = Experiment(
        kind=args.kind,
        description=args.description,
        inputs=tuple(args.input or ()),
        metrics=tuple(args.metric or ()),
        project=args.project,
        type=args.type,
    )
    cat = open_cli_catalog(args.config, args.tenant, writable=False)
    pinned = write_experiment(cat, args.uri, exp, args.message)
    if args.json:
        print(
            json.dumps(
                {
                    "uri": pinned.uri,
                    "pin": pinned.pin,
                    "sha256": pinned.sha256,
                    "experiment": pinned.experiment.to_dict(),
                },
                indent=2,
            )
        )
        return 0
    print(f"{pinned.pin}  sha256 {pinned.sha256[:12]}")
    return 0


def _resolve_experiment_pin_arg(base_uri: str, pin_arg: str) -> str:
    """Turn a full pinned URI, ``commit:<id>``, or bare commit ID into a full pinned experiment URI."""
    clean_base = base_uri.split("?", 1)[0].rstrip("/")
    if pin_arg.startswith("experiment://"):
        return pin_arg
    if pin_arg.startswith("?at="):
        return f"{clean_base}{pin_arg}"
    if pin_arg.startswith("commit:"):
        return f"{clean_base}?at={pin_arg}"
    return f"{clean_base}?at=commit:{pin_arg}"


def cmd_experiment_diff(args: Any) -> int:
    """Print a unified diff between two pinned ``experiment.yaml`` versions."""
    cat = open_cli_catalog(args.config, args.tenant, writable=False)
    left_uri = _resolve_experiment_pin_arg(args.uri, args.pin_a)
    right_uri = _resolve_experiment_pin_arg(args.uri, args.pin_b)
    left = read_experiment(cat, left_uri)
    right = read_experiment(cat, right_uri)
    left_yaml = left.experiment.to_bytes().decode("utf-8")
    right_yaml = right.experiment.to_bytes().decode("utf-8")
    unified = "".join(
        difflib.unified_diff(
            left_yaml.splitlines(keepends=True),
            right_yaml.splitlines(keepends=True),
            fromfile=left.pin,
            tofile=right.pin,
        )
    )
    if args.json:
        print(
            json.dumps(
                {
                    "left": {
                        "uri": left.uri,
                        "pin": left.pin,
                        "sha256": left.sha256,
                        "experiment": left.experiment.to_dict(),
                    },
                    "right": {
                        "uri": right.uri,
                        "pin": right.pin,
                        "sha256": right.sha256,
                        "experiment": right.experiment.to_dict(),
                    },
                    "identical": left.sha256 == right.sha256,
                    "unified_diff": unified,
                },
                indent=2,
            )
        )
        return 0
    if unified:
        print(unified, end="")
    else:
        print(f"{left.pin} and {right.pin} are identical")
    return 0


def cmd_experiment_compare(args: Any) -> int:
    """Compare runs and metrics across two or more compatible experiments."""
    store = require_sqlite(open_cli_store(args, create=False), "comparing experiments")
    exp_args = [args.exp_a, args.exp_b, *(args.more or [])]
    records: list[dict[str, Any]] = []
    for raw_exp in exp_args:
        rec = store.experiment(raw_exp)
        if rec is None:
            raise ProveviError(f"no run in the store names the experiment {raw_exp}")
        records.append(rec)

    for i, left in enumerate(records):
        for right in records[i + 1 :]:
            if not experiments_compatible(left, right):
                raise ProveviError(
                    f"experiments {left['uri']} and {right['uri']} are not compatible (no shared project/app or type)"
                )

    uris = [r["uri"] for r in records]
    run_ids = store.runs_of_experiments(uris)
    comparable_uris = {c["uri"] for c in store.comparable_experiments(uris[0])}
    summaries: dict[str, dict[str, Any]] = {u: store.summary(experiment=u) for u in uris}

    shared_projects = {r.get("project") or r.get("app") for r in records}
    shared_types = {r.get("type") for r in records}
    basis: list[str] = []
    if len(set(uris)) == 1:
        basis.append("same_uri")
    if len(shared_projects) == 1 and next(iter(shared_projects)):
        basis.append(f"project={next(iter(shared_projects))}")
    if len(shared_types) == 1 and next(iter(shared_types)):
        basis.append(f"type={next(iter(shared_types))}")

    payload = {
        "experiments": [
            {
                "uri": r["uri"],
                "project": r.get("project"),
                "type": r.get("type"),
                "versions": len(r.get("versions") or []),
                "runs": summaries[r["uri"]]["total_runs"],
                "cost_usd": summaries[r["uri"]]["cost"]["total_cost_usd"],
                "latency_p50_ms": summaries[r["uri"]]["latency_ms"]["p50"],
                "by_group": summaries[r["uri"]]["by_group"],
                "in_comparable_index": r["uri"] == uris[0] or r["uri"] in comparable_uris,
            }
            for r in records
        ],
        "compatible": True,
        "compatibility": basis,
        "runs": run_ids,
    }
    if args.json:
        print(json.dumps(payload, indent=2))
        return 0
    print(f"compatible ({', '.join(basis) or 'matched'})  total_runs={len(run_ids)}")
    for item in payload["experiments"]:
        scores = {}
        for g in item["by_group"]:
            scores.update(g.get("scores") or {})
        print(
            f"  {item['uri']}  runs={item['runs']}  cost=${item['cost_usd']:.6f}  "
            f"p50={item['latency_p50_ms']}ms  scores={scores}"
        )
    return 0


# ---------------------------------------------------------------------------
# 6. prove agent diff <agent> <sha_a> <sha_b>
# ---------------------------------------------------------------------------


def _match_version(versions: list[dict[str, Any]], query: str, agent: str) -> dict[str, Any]:
    """Match an observed agent version by exact ``spec_sha256`` or unique prefix."""
    needle = query.strip().lower()
    if not needle:
        raise ProveviError(f"empty version SHA for agent {agent}")
    exact = [v for v in versions if str(v["spec_sha256"]).lower() == needle]
    if exact:
        return exact[0]
    prefixed = [v for v in versions if str(v["spec_sha256"]).lower().startswith(needle)]
    if len(prefixed) == 1:
        return prefixed[0]
    if len(prefixed) > 1:
        raise ProveviError(f"ambiguous version prefix {query!r} for agent {agent} ({len(prefixed)} matches)")
    raise ProveviError(f"no version {query!r} of agent {agent}")


def cmd_agent_diff(args: Any) -> int:
    """Compare two observed ``spec_sha256`` versions of an agent class."""
    store = require_sqlite(open_cli_store(args, create=False), "comparing agent versions")
    agent = store.agent(args.agent)
    if agent is None:
        raise ProveviError(f"no run in the store is of the agent {args.agent}")
    versions = list(agent.get("versions") or [])
    left = _match_version(versions, args.sha_a, args.agent)
    right = _match_version(versions, args.sha_b, args.agent)

    left_settings = dict(left.get("settings") or {})
    right_settings = dict(right.get("settings") or {})
    changes: list[dict[str, Any]] = []
    for key in sorted(set(left_settings) | set(right_settings)):
        in_l = key in left_settings
        in_r = key in right_settings
        if not in_l:
            changes.append({"field": key, "kind": "added", "left": None, "right": right_settings[key]})
        elif not in_r:
            changes.append({"field": key, "kind": "removed", "left": left_settings[key], "right": None})
        elif left_settings[key] != right_settings[key]:
            changes.append({"field": key, "kind": "changed", "left": left_settings[key], "right": right_settings[key]})

    left_text = json.dumps(left_settings, indent=2, sort_keys=True, ensure_ascii=False) + "\n"
    right_text = json.dumps(right_settings, indent=2, sort_keys=True, ensure_ascii=False) + "\n"
    unified = "".join(
        difflib.unified_diff(
            left_text.splitlines(keepends=True),
            right_text.splitlines(keepends=True),
            fromfile=f"{args.agent}@{left['spec_sha256'][:12]}",
            tofile=f"{args.agent}@{right['spec_sha256'][:12]}",
        )
    )
    payload = {
        "agent": args.agent,
        "left": {
            "spec_sha256": left["spec_sha256"],
            "runs": len(left.get("runs") or []),
            "settings": left_settings,
        },
        "right": {
            "spec_sha256": right["spec_sha256"],
            "runs": len(right.get("runs") or []),
            "settings": right_settings,
        },
        "identical": not changes,
        "changes": changes,
        "unified_diff": unified,
    }
    if args.json:
        print(json.dumps(payload, indent=2))
        return 0
    print(
        f"{args.agent}  {left['spec_sha256'][:12]} ({len(left['runs'])} runs) -> "
        f"{right['spec_sha256'][:12]} ({len(right['runs'])} runs)"
    )
    if unified:
        print(unified, end="")
    else:
        print("no setting differences")
    return 0


# ---------------------------------------------------------------------------
# 7. Run filtering helpers (used by cmd_runs in cli.py)
# ---------------------------------------------------------------------------


def extract_question_keys(store: Any, run_id: str, row: Mapping[str, Any]) -> set[str]:
    """Extract candidate question identifiers for ``run_id`` from its ID, prompt and experiment."""
    keys: set[str] = set()
    exp_id = row.get("experiment_id")
    if isinstance(exp_id, str) and exp_id:
        keys.add(exp_id)
    parts = run_id.split(".")
    if len(parts) == 3 and parts[2]:
        slug = re.sub(r"-[0-9a-f]{8}$", "", parts[2]) or parts[2]
        keys.add(slug)
        keys.add(parts[2])
    try:
        for line in store.read_run(run_id).lines():
            ev = json.loads(line)
            if ev.get("type") == "run_created":
                data = ev.get("data") or {}
                for field_name in ("question", "question_key"):
                    val = data.get(field_name)
                    if isinstance(val, str) and val.strip():
                        keys.add(val.strip())
                spec = data.get("spec")
                if isinstance(spec, dict):
                    prompt = spec.get("prompt")
                    if isinstance(prompt, str) and prompt.strip():
                        stripped = prompt.strip()
                        keys.add(stripped)
                        keys.add(stripped.splitlines()[0][:120])
                break
    except (ProveviError, ValueError, TypeError):
        pass
    return keys


def run_model_of(store: Any, run_id: str, row: Mapping[str, Any]) -> str | None:
    """Return the model string recorded on ``run_id`` from its params or ``run_created`` event."""
    params = row.get("params") if isinstance(row.get("params"), Mapping) else {}
    model = params.get("model")
    if isinstance(model, str) and model.strip():
        return model.strip()
    try:
        for line in store.read_run(run_id).lines():
            ev = json.loads(line)
            if ev.get("type") == "run_created":
                data = ev.get("data") or {}
                for k in ("model_uri", "model_pinned", "model"):
                    v = data.get(k)
                    if isinstance(v, str) and v.strip():
                        return v.strip()
                spec = data.get("spec")
                if isinstance(spec, dict) and isinstance(spec.get("model"), str) and spec["model"].strip():
                    return spec["model"].strip()
                break
    except (ProveviError, ValueError, TypeError):
        pass
    return None


# ---------------------------------------------------------------------------
# 8a. prove leaderboard
# ---------------------------------------------------------------------------


def _iso_to_ms(raw: Any) -> float | None:
    """Parse an ISO-8601 timestamp string into epoch milliseconds, or return None."""
    if not isinstance(raw, str) or not raw:
        return None
    try:
        dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.timestamp() * 1000.0
    except ValueError:
        return None


def _agreement_label(val: Any) -> str:
    """Normalize categorical, boolean and numeric assessment values for agreement matching."""
    if isinstance(val, bool):
        return "true" if val else "false"
    if isinstance(val, (int, float)):
        return f"{float(val):g}"
    text = str(val).strip()
    low = text.lower()
    return low if low in ("true", "false") else text


def cmd_leaderboard(args: Any) -> int:
    """Print ranked agent, model, or run leaderboard joining ``summary`` and ``elo_ratings``."""
    store = require_sqlite(open_cli_store(args, create=False), "leaderboard")
    group_by = args.group_by
    elo_rows = store.elo_ratings(experiment=args.experiment, group_by=group_by)
    elo_map = {r["player"]: r for r in elo_rows}

    rows: list[dict[str, Any]] = []
    if group_by in ("agent", "model"):
        summ = store.summary(experiment=args.experiment, app=args.app)
        if group_by == "agent":
            for g in summ["by_group"]:
                player = g["agent_id"] or "(unknown)"
                elo_entry = elo_map.get(player)
                rows.append(
                    {
                        "player": player,
                        "agent_id": g["agent_id"],
                        "model": g["model"],
                        "experiment_id": g["experiment_id"],
                        "runs": g["runs"],
                        "completed": g["completed"],
                        "failed": g["failed"],
                        "composite_score": g["composite_score"],
                        "scores": g["scores"],
                        "elo_rating": elo_entry["rating"] if elo_entry else None,
                        "elo_matches": elo_entry["matches"] if elo_entry else 0,
                        "cost_usd": g["cost_usd"],
                        "latency_p50_ms": g["latency_p50_ms"],
                    }
                )
        else:
            # Group summary buckets by model so model-level Elo aligns cleanly.
            by_model: dict[str, dict[str, Any]] = {}
            for g in summ["by_group"]:
                m_key = g["model"] or "(unknown)"
                acc = by_model.setdefault(
                    m_key,
                    {
                        "player": m_key,
                        "model": g["model"],
                        "runs": 0,
                        "completed": 0,
                        "failed": 0,
                        "cost_usd": 0.0,
                        "_score_lists": {},
                        "_p50s": [],
                    },
                )
                acc["runs"] += g["runs"]
                acc["completed"] += g["completed"]
                acc["failed"] += g["failed"]
                acc["cost_usd"] += float(g["cost_usd"])
                if g["latency_p50_ms"] is not None:
                    acc["_p50s"].append(g["latency_p50_ms"])
                for k, v in (g.get("scores") or {}).items():
                    acc["_score_lists"].setdefault(k, []).append(v)
            for m_key, acc in by_model.items():
                scores = {k: round(sum(vs) / len(vs), 4) for k, vs in sorted(acc["_score_lists"].items()) if vs}
                composite = round(sum(scores.values()) / len(scores), 4) if scores else None
                elo_entry = elo_map.get(m_key)
                rows.append(
                    {
                        "player": m_key,
                        "model": acc["model"],
                        "runs": acc["runs"],
                        "completed": acc["completed"],
                        "failed": acc["failed"],
                        "composite_score": composite,
                        "scores": scores,
                        "elo_rating": elo_entry["rating"] if elo_entry else None,
                        "elo_matches": elo_entry["matches"] if elo_entry else 0,
                        "cost_usd": round(acc["cost_usd"], 8),
                        "latency_p50_ms": round(sum(acc["_p50s"]) / len(acc["_p50s"]), 3) if acc["_p50s"] else None,
                    }
                )
    else:
        cand_ids = store.runs_of_experiment(args.experiment) if args.experiment else store.list_runs()
        if args.app:
            app_set = (
                set(store.runs_of_project(args.app))
                if args.app.startswith("project://")
                else set(store.runs_of_app(args.app))
            )
            cand_ids = [rid for rid in cand_ids if rid in app_set]
        for rid in cand_ids:
            row = store.run(rid)
            if row is None or row.get("run_kind") == "dag":
                continue
            asmts = store.assessments(run_id=rid, target_kind="run")
            score_lists: dict[str, list[float]] = {}
            for a in asmts:
                meta = a.get("metadata") or {}
                s_min = float(meta["scale_min"]) if isinstance(meta.get("scale_min"), (int, float)) else 0.0
                s_max = float(meta["scale_max"]) if isinstance(meta.get("scale_max"), (int, float)) else 1.0
                ns = numeric_score(a["value"], scale_min=s_min, scale_max=s_max)
                if ns is not None:
                    score_lists.setdefault(a["name"], []).append(ns)
            scores = {k: round(sum(vs) / len(vs), 4) for k, vs in sorted(score_lists.items()) if vs}
            composite = round(sum(scores.values()) / len(scores), 4) if scores else None
            usage = store.model_usage([rid])
            t0 = _iso_to_ms(row.get("started_at"))
            t1 = _iso_to_ms(row.get("ended_at"))
            dur_ms = round(max(0.0, t1 - t0), 3) if t0 is not None and t1 is not None else None
            elo_entry = elo_map.get(rid)
            rows.append(
                {
                    "player": rid,
                    "run_id": rid,
                    "agent_id": row.get("agent_id"),
                    "model": run_model_of(store, rid, row),
                    "experiment_id": row.get("experiment_id"),
                    "status": row.get("status"),
                    "runs": 1,
                    "composite_score": composite,
                    "scores": scores,
                    "elo_rating": elo_entry["rating"] if elo_entry else None,
                    "elo_matches": elo_entry["matches"] if elo_entry else 0,
                    "cost_usd": usage["cost_usd"],
                    "latency_p50_ms": dur_ms,
                }
            )

    rows.sort(
        key=lambda r: (
            -(r["composite_score"] if r["composite_score"] is not None else -1.0),
            -(r["elo_rating"] if r["elo_rating"] is not None else -1.0),
            r["cost_usd"],
            str(r["player"]),
        )
    )
    if args.json:
        print(json.dumps({"group_by": group_by, "experiment": args.experiment, "rows": rows}, indent=2))
        return 0
    for idx, r in enumerate(rows, start=1):
        comp = f"{r['composite_score']:.4f}" if r["composite_score"] is not None else "-"
        elo_str = f"{r['elo_rating']:.1f} ({r['elo_matches']})" if r["elo_rating"] is not None else "-"
        print(
            f"{idx:2}. {str(r['player']):36}  score={comp}  elo={elo_str}  "
            f"runs={r['runs']}  cost=${r['cost_usd']:.6f}  scores={r['scores']}"
        )
    return 0


# ---------------------------------------------------------------------------
# 8b. prove progression --experiment URI
# ---------------------------------------------------------------------------


def cmd_progression(args: Any) -> int:
    """Group run metrics and human-vs-judge agreement across ``experiment_pin`` versions."""
    store = require_sqlite(open_cli_store(args, create=False), "experiment progression")
    cand_ids = store.runs_of_experiment(args.experiment)
    run_pin_map: dict[str, str] = {}
    allowed_ids: set[str] = set()
    for rid in cand_ids:
        row = store.run(rid)
        if row is None or row.get("run_kind") == "dag":
            continue
        allowed_ids.add(rid)
        run_pin_map[rid] = str(row.get("experiment_pin") or row.get("experiment_id") or "unpinned")

    all_asmts = store.assessments(target_kind="run", experiment=args.experiment, name=args.metric)
    human_labels: dict[tuple[str, str], str] = {}
    for a in all_asmts:
        rid = str(a["target_id"])
        if rid not in allowed_ids:
            continue
        if a["source"] == "human" and a["value"] is not None:
            human_labels[(rid, str(a["name"]))] = _agreement_label(a["value"])

    buckets: dict[tuple[str, str, str], dict[str, Any]] = {}
    for a in all_asmts:
        rid = str(a["target_id"])
        if rid not in allowed_ids:
            continue
        src = str(a["source"])
        m_name = str(a["name"])
        pin = run_pin_map.get(rid, "unpinned")
        evaluator = str(a.get("created_by") or src)
        meta = a.get("metadata") or {}
        s_min = float(meta["scale_min"]) if isinstance(meta.get("scale_min"), (int, float)) else 0.0
        s_max = float(meta["scale_max"]) if isinstance(meta.get("scale_max"), (int, float)) else 1.0
        ns = numeric_score(a["value"], scale_min=s_min, scale_max=s_max)
        b = buckets.setdefault(
            (pin, m_name, f"{src}:{evaluator}"),
            {
                "experiment_pin": pin,
                "metric_name": m_name,
                "source": src,
                "evaluator": evaluator,
                "count": 0,
                "_scores": [],
                "_pairs": [],
            },
        )
        b["count"] += 1
        if ns is not None:
            b["_scores"].append(ns)
        if src in ("judge", "code") and (rid, m_name) in human_labels and a["value"] is not None:
            b["_pairs"].append((human_labels[(rid, m_name)], _agreement_label(a["value"])))

    rows: list[dict[str, Any]] = []
    for b in buckets.values():
        scores = b["_scores"]
        pairs = b["_pairs"]
        kappa_info = cohens_kappa(pairs) if pairs else None
        rows.append(
            {
                "experiment_pin": b["experiment_pin"],
                "metric_name": b["metric_name"],
                "source": b["source"],
                "evaluator": b["evaluator"],
                "count": b["count"],
                "mean_score": round(sum(scores) / len(scores), 4) if scores else None,
                "pass_rate": round(sum(1 for s in scores if s >= 0.5) / len(scores), 4) if scores else None,
                "kappa": kappa_info.get("kappa") if isinstance(kappa_info, dict) else None,
                "agreement_n": len(pairs),
            }
        )
    rows.sort(key=lambda r: (r["experiment_pin"], r["metric_name"], r["source"], r["evaluator"]))
    if args.json:
        print(json.dumps({"experiment": args.experiment, "rows": rows}, indent=2))
        return 0
    for r in rows:
        mean_s = f"{r['mean_score']:.4f}" if r["mean_score"] is not None else "-"
        pass_s = f"{r['pass_rate']:.2%}" if r["pass_rate"] is not None else "-"
        kap_s = f"{r['kappa']:.4f} (n={r['agreement_n']})" if r["kappa"] is not None else "-"
        print(
            f"{r['experiment_pin']}  {r['metric_name']}  [{r['source']}:{r['evaluator']}]  "
            f"n={r['count']}  mean={mean_s}  pass={pass_s}  kappa={kap_s}"
        )
    return 0


# ---------------------------------------------------------------------------
# 8c. prove trace <run_id>
# ---------------------------------------------------------------------------


def _build_trace(run_id: str, events: list[EvidenceEvent], row: dict[str, Any] | None) -> dict[str, Any]:
    """Construct a structured span/LLM-call tree with offset, duration and token totals."""
    trace_id: str | None = None
    first_ts: float | None = None
    totals = {
        "input_tokens": 0,
        "output_tokens": 0,
        "cached_tokens": 0,
        "reasoning_tokens": 0,
        "cost_usd": 0.0,
        "saved_cache_cost_usd": 0.0,
    }
    spans: list[dict[str, Any]] = []
    for ev in events:
        data = ev.data
        if trace_id is None and isinstance(data.get("trace_id"), str):
            trace_id = data["trace_id"]
        ts_ms = _iso_to_ms(ev.time)
        if first_ts is None and ts_ms is not None:
            first_ts = ts_ms
        if ev.type not in _TRACE_EVENTS:
            continue
        dur_ms: float | None = None
        for dk in ("duration_ms", "elapsed_ms"):
            dv = data.get(dk)
            if isinstance(dv, (int, float)) and not isinstance(dv, bool) and math.isfinite(dv):
                dur_ms = round(float(dv), 3)
                break
        if dur_ms is None:
            dv = data.get("duration")
            if isinstance(dv, (int, float)) and not isinstance(dv, bool) and math.isfinite(dv):
                dur_ms = round(float(dv) * 1000.0, 3)
        if dur_ms is None and data.get("started_at") and ts_ms is not None:
            st_ms = _iso_to_ms(data.get("started_at"))
            if st_ms is not None:
                dur_ms = round(max(0.0, ts_ms - st_ms), 3)

        item: dict[str, Any] = {
            "seq": ev.seq,
            "type": ev.type,
            "name": data.get("name") or data.get("tool") or data.get("model") or ev.type,
            "component": ev.component,
            "time": ev.time,
            "offset_ms": round(ts_ms - first_ts, 2) if ts_ms is not None and first_ts is not None else 0.0,
            "duration_ms": dur_ms,
            "span_id": data.get("span_id"),
            "parent_span_id": data.get("parent_span_id"),
            "model": data.get("model"),
            "tool": data.get("tool"),
            "finish_reason": data.get("finish_reason"),
            "payload_sha": ev.payload,
        }
        if ev.type == "model_called":
            for k in ("input_tokens", "output_tokens", "cached_tokens", "reasoning_tokens"):
                v = data.get(k)
                if isinstance(v, int) and not isinstance(v, bool):
                    item[k] = v
                    totals[k] += v
            for k in ("cost_usd", "saved_cache_cost_usd"):
                v = data.get(k)
                if isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v):
                    item[k] = round(float(v), 8)
                    totals[k] += float(v)
        spans.append(item)

    totals["cost_usd"] = round(totals["cost_usd"], 8)
    totals["saved_cache_cost_usd"] = round(totals["saved_cache_cost_usd"], 8)

    # Assemble parent -> children tree based on span_id / parent_span_id.
    nodes = [{**s, "children": []} for s in spans]
    by_span_id: dict[str, dict[str, Any]] = {}
    for node in nodes:
        sid = node.get("span_id")
        if isinstance(sid, str) and sid and sid not in by_span_id:
            by_span_id[sid] = node
    roots: list[dict[str, Any]] = []
    for node in nodes:
        pid = node.get("parent_span_id")
        parent = by_span_id.get(pid) if isinstance(pid, str) and pid else None
        if parent is not None and parent is not node:
            parent["children"].append(node)
        else:
            roots.append(node)

    return {
        "run_id": run_id,
        "status": row.get("status") if isinstance(row, dict) else None,
        "agent_id": row.get("agent_id") if isinstance(row, dict) else None,
        "trace_id": trace_id,
        "spans": spans,
        "tree": roots,
        "totals": totals,
    }


def _print_trace_nodes(nodes: list[dict[str, Any]], depth: int = 0) -> None:
    """Recursively render indented trace tree lines."""
    indent = "  " * depth
    for n in nodes:
        dur = f"  {n['duration_ms']}ms" if n.get("duration_ms") is not None else ""
        toks = ""
        if "input_tokens" in n or "output_tokens" in n:
            toks = f"  tokens={n.get('input_tokens', 0)}/{n.get('output_tokens', 0)}"
        cost = f"  ${n['cost_usd']:.6f}" if n.get("cost_usd") is not None else ""
        detail = f" ({n['name']})" if n.get("name") and n["name"] != n["type"] else ""
        print(f"{indent}+{n['offset_ms']:7.1f}ms  [{n['seq']}] {n['type']}{detail}{dur}{toks}{cost}")
        _print_trace_nodes(n.get("children") or [], depth + 1)


def cmd_trace(args: Any) -> int:
    """Print a structured span and LLM-call trace tree for one run."""
    store = open_cli_store(args, create=False)
    events = load_run_events(args, store)
    row = None if isinstance(store, FileStore) else store.run(str(args.run))
    trace = _build_trace(str(args.run), events, row)
    if args.json:
        print(json.dumps(trace, indent=2))
        return 0
    tot = trace["totals"]
    tid = f"  trace_id={trace['trace_id']}" if trace["trace_id"] else ""
    print(
        f"{trace['run_id']}{tid}  spans={len(trace['spans'])}  "
        f"tokens=in:{tot['input_tokens']}/out:{tot['output_tokens']}  cost=${tot['cost_usd']:.6f}"
    )
    _print_trace_nodes(trace["tree"])
    return 0


# ---------------------------------------------------------------------------
# 8d. prove replay <run_id>
# ---------------------------------------------------------------------------


def cmd_replay(args: Any) -> int:
    """Replay a verified run's live feed through ``provevi.live.replay`` under level/policy bounds."""
    policy_path = args.policy or os.environ.get("PROVRUN_TELEMETRY_POLICY")
    policy_level: str | None = None
    if args.policy:
        policy = TelemetryPolicy.load(args.policy)
        policy_level = policy.live_level()
        if policy_level is None:
            raise ProveviError(f"the telemetry policy {args.policy} approves no live viewer")
    elif policy_path and args.level is None:
        policy = TelemetryPolicy.load(policy_path)
        policy_level = policy.live_level()
        if policy_level is None:
            raise ProveviError(f"the telemetry policy {policy_path} approves no live viewer")

    if args.level is not None:
        if policy_level is not None and LEVELS.index(args.level) > LEVELS.index(policy_level):
            raise ProveviError(
                f"requested replay level {args.level!r} exceeds policy live level ceiling {policy_level!r}"
            )
        level = args.level
    else:
        level = policy_level or "names"

    store = open_cli_store(args, create=False)
    folder = None
    if isinstance(store, FileStore):
        found = resolve_run_folder(args, store)
        if found is None:
            raise RunNotFound(f"no run {args.run!r}")
        folder = found / "evidence"
    items = list(replay(store, str(args.run), level, folder=folder))
    if args.json:
        print(json.dumps(items, indent=2, default=str))
        return 0
    for item in items:
        itype = item.get("type")
        if itype == "event":
            data = json.dumps(item.get("data") or {}, ensure_ascii=False, default=str)
            print(f"{item['n']:4} event {item.get('seq'):4} {item.get('event'):24} {data}")
        elif itype == "text":
            print(f"{item['n']:4} text  {item.get('text', '')}")
        else:
            print(f"{item['n']:4} {itype:5} status={item.get('status')} run_id={item.get('run_id')}")
    return 0


# ---------------------------------------------------------------------------
# 8e & 8f. prove outputs & prove payloads (local + catalog pinned_bundle fallback)
# ---------------------------------------------------------------------------


def _normalize_rel_path(rel: str) -> str:
    """Validate a relative output path, rejecting empty, absolute or traversal segments."""
    clean = rel.strip().lstrip("/")
    if not clean:
        raise ProveviError("output path must not be empty")
    parts = clean.split("/")
    if any(p in ("", ".", "..") for p in parts):
        raise ProveviError(f"invalid output path {rel!r}")
    return "/".join(parts)


def _recorded_outputs(run_id: str, events: list[EvidenceEvent]) -> list[dict[str, Any]]:
    """Extract recorded output artifacts from a run's ``output_artifact_created`` events."""
    marker = f"/{run_id}/output/"
    out: list[dict[str, Any]] = []
    seen: set[str] = set()
    for ev in events:
        if ev.type != "output_artifact_created":
            continue
        names = [r.split(marker, 1)[1] for r in ev.refs if marker in r]
        rel: str | None = None
        if len(names) == 1 and names[0]:
            rel = names[0]
        else:
            raw_path = ev.data.get("path")
            if isinstance(raw_path, str) and raw_path.startswith("/output/"):
                rel = raw_path.removeprefix("/output/")
        if not rel or rel in seen:
            continue
        seen.add(rel)
        out.append(
            {
                "path": rel,
                "sha256": ev.data.get("sha256"),
                "size": ev.data.get("size"),
                "seq": ev.seq,
            }
        )
    return out


def _read_run_output_bytes(
    args: Any,
    store: EvidenceStore,
    rel: str,
    *,
    bundle_first: bool = False,
) -> bytes | None:
    """Read one output file from a run's local folder or committed catalog ``pinned_bundle``."""
    clean = _normalize_rel_path(rel)
    folder = resolve_run_folder(args, store)
    pinned = _pinned_bundle_for(args, store, folder)

    def _from_local() -> bytes | None:
        """Read the output artifact from the local run folder if present and confined."""
        if folder is None:
            return None
        raw_out_root = folder / "output"
        if raw_out_root.is_symlink():
            raise ProveviError(f"output directory for run {args.run} must not be a symlink")
        if not raw_out_root.exists():
            return None
        if not raw_out_root.is_dir():
            raise ProveviError(f"output path for run {args.run} is not a directory")
        cur = raw_out_root
        for part in clean.split("/"):
            cur = cur / part
            if cur.is_symlink():
                raise ProveviError(f"output path {clean!r} for run {args.run} must not traverse a symlink")
        out_root_resolved = raw_out_root.resolve()
        candidate = cur.resolve()
        if not candidate.is_relative_to(out_root_resolved):
            raise ProveviError(f"output path {clean!r} for run {args.run} escapes output directory")
        if not candidate.exists():
            return None
        if not candidate.is_file():
            raise ProveviError(f"output path {clean!r} for run {args.run} is not a regular file")
        return candidate.read_bytes()

    def _from_bundle() -> bytes | None:
        """Read the output artifact from the committed catalog bundle when configured."""
        if not pinned or not getattr(args, "config", None):
            return None
        cat = open_cli_catalog(args.config, getattr(args, "tenant", None), writable=False)
        return read_bundle_file(cat, pinned, f"output/{clean}")

    if bundle_first:
        raw = _from_bundle()
        if raw is not None:
            return raw
        return _from_local()
    raw = _from_local()
    if raw is not None:
        return raw
    return _from_bundle()


def cmd_outputs(args: Any) -> int:
    """List or extract recorded output artifacts of a run, with optional catalog bundle fallback."""
    store = open_cli_store(args, create=False)
    events = load_run_events(args, store)
    outputs = _recorded_outputs(str(args.run), events)

    if args.path is None:
        if args.out:
            raise ProveviError("--out requires --path")
        if args.json:
            print(json.dumps({"run_id": str(args.run), "outputs": outputs}, indent=2))
            return 0
        for item in outputs:
            sha = str(item.get("sha256") or "")[:12]
            sz = f"  {item['size']}B" if item.get("size") is not None else ""
            print(f"{item['path']}  sha256 {sha}{sz}")
        return 0

    rel = _normalize_rel_path(args.path)
    meta = next((o for o in outputs if o["path"] == rel), None)
    if meta is None:
        raise ProveviError(f"no recorded output {rel!r} for run {args.run}")
    raw = _read_run_output_bytes(args, store, rel, bundle_first=False)
    if raw is None:
        hint = "" if args.config else " (give --config to fall back to the committed bundle)"
        raise ProveviError(f"output {rel!r} for run {args.run} is unavailable{hint}")
    expected_sha = meta.get("sha256")
    actual_sha = sha256_bytes(raw)
    if isinstance(expected_sha, str) and expected_sha and actual_sha != expected_sha:
        raise EvidenceError(f"output {rel!r} for run {args.run} was changed: sha256 {actual_sha} != {expected_sha}")

    if args.out:
        dest = Path(args.out)
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(raw)
        if args.json:
            print(
                json.dumps(
                    {"run_id": str(args.run), "path": rel, "out": str(dest), "size": len(raw), "sha256": actual_sha},
                    indent=2,
                )
            )
        else:
            print(f"wrote {dest} ({len(raw)} bytes)")
        return 0
    if args.json:
        print(
            json.dumps(
                {
                    "run_id": str(args.run),
                    "path": rel,
                    "size": len(raw),
                    "sha256": actual_sha,
                    "text": raw.decode("utf-8", errors="replace"),
                },
                indent=2,
            )
        )
        return 0
    sys.stdout.write(raw.decode("utf-8", errors="replace"))
    return 0


def cmd_payloads(args: Any) -> int:
    """List or read content-addressed evidence payloads of a run, with optional catalog bundle fallback."""
    store = open_cli_store(args, create=False)
    events = load_run_events(args, store)
    folder = resolve_run_folder(args, store)

    by_sha: dict[str, list[dict[str, Any]]] = {}
    for ev in events:
        if isinstance(ev.payload, str) and _SHA256_RE.fullmatch(ev.payload):
            by_sha.setdefault(ev.payload, []).append({"seq": ev.seq, "type": ev.type})

    record = None
    try:
        ev_folder = (folder / "evidence") if folder is not None else None
        record = store.read_run(str(args.run), ev_folder)
        present, _ = record.payload_files()
        for sha in sorted(present):
            if _SHA256_RE.fullmatch(sha):
                by_sha.setdefault(sha, [])
    except ProveviError:
        pass

    if args.sha256 is None:
        if args.out:
            raise ProveviError("--out requires a payload SHA256")
        items = [{"sha256": sha, "events": evs} for sha, evs in sorted(by_sha.items())]
        if args.json:
            print(json.dumps({"run_id": str(args.run), "payloads": items}, indent=2))
            return 0
        for item in items:
            ev_tags = ", ".join(f"#{e['seq']}:{e['type']}" for e in item["events"]) or "unreferenced"
            print(f"{item['sha256']}  [{ev_tags}]")
        return 0

    needle = args.sha256.strip().lower()
    if not _HEX_RE.fullmatch(needle) or len(needle) < 8 or len(needle) > 64:
        raise ProveviError(f"invalid payload SHA-256 {args.sha256!r}")
    if len(needle) == 64:
        target_sha = needle
    else:
        matches = [sha for sha in by_sha if sha.startswith(needle)]
        if len(matches) == 1:
            target_sha = matches[0]
        elif len(matches) > 1:
            raise ProveviError(f"ambiguous payload SHA-256 prefix {args.sha256!r} ({len(matches)} matches)")
        else:
            raise ProveviError(f"no payload matching {args.sha256!r} in run {args.run}")

    raw: bytes | None = record.payload_bytes(target_sha) if record is not None else None
    if raw is None and folder is not None:
        p = folder / "evidence" / "payloads" / target_sha
        if p.is_file() and not p.is_symlink():
            raw = p.read_bytes()
    if raw is None and args.config:
        pinned = _pinned_bundle_for(args, store, folder)
        if pinned:
            cat = open_cli_catalog(args.config, args.tenant, writable=False)
            raw = read_bundle_file(cat, pinned, f"evidence/payloads/{target_sha}")
    if raw is None:
        hint = "" if args.config else " (give --config to fall back to the committed bundle)"
        raise ProveviError(f"payload {target_sha} for run {args.run} is unavailable{hint}")
    actual_sha = sha256_bytes(raw)
    if actual_sha != target_sha:
        raise EvidenceError(f"payload {target_sha} for run {args.run} was changed (got {actual_sha})")

    if args.out:
        dest = Path(args.out)
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(raw)
        if args.json:
            print(
                json.dumps(
                    {"run_id": str(args.run), "sha256": target_sha, "out": str(dest), "size": len(raw)},
                    indent=2,
                )
            )
        else:
            print(f"wrote {dest} ({len(raw)} bytes)")
        return 0

    try:
        parsed_content: Any = json.loads(raw)
    except (ValueError, RecursionError):
        parsed_content = raw.decode("utf-8", errors="replace")
    if args.json:
        print(
            json.dumps(
                {"run_id": str(args.run), "sha256": target_sha, "size": len(raw), "content": parsed_content},
                indent=2,
                ensure_ascii=False,
            )
        )
        return 0
    if isinstance(parsed_content, (dict, list)):
        print(json.dumps(parsed_content, indent=2, ensure_ascii=False))
    else:
        sys.stdout.write(str(parsed_content))
    return 0


# ---------------------------------------------------------------------------
# 9. prove answer promote <run_id> <answer_uri> --config CFG [-m MSG]
# ---------------------------------------------------------------------------


def cmd_answer_promote(args: Any) -> int:
    """Promote a run's ``output/response.txt`` into a cataloged ``answer://`` reference file."""
    from provcat import UriError, parse

    if not isinstance(args.answer_uri, str) or not args.answer_uri.startswith("answer://"):
        raise ProveviError(f"{args.answer_uri!r} is not an answer URI, which starts with answer://")
    try:
        parsed = parse(args.answer_uri)
    except UriError as exc:
        raise ProveviError(f"{args.answer_uri!r} is not a valid answer URI: {exc}") from exc
    if parsed.selector is not None or "?" in args.answer_uri:
        raise ProveviError(f"{args.answer_uri}: answer URI must not carry a ?at= selector")
    if not parsed.authority or not parsed.segments:
        raise ProveviError(f"{args.answer_uri}: answer URI must include an org and path")
    canon = str(parsed).rstrip("/")

    store = open_cli_store(args, create=False)
    events = load_run_events(args, store)
    run_id = events[0].run_id if events else str(args.run)
    outputs = _recorded_outputs(run_id, events)
    meta = next((o for o in outputs if o["path"] == "response.txt"), None)
    if meta is None:
        raise ProveviError(f"no recorded output 'response.txt' for run {args.run}")
    expected_sha = meta.get("sha256")
    if not isinstance(expected_sha, str) or not expected_sha:
        raise ProveviError(f"no recorded sha256 for output 'response.txt' in run {args.run}")

    raw = _read_run_output_bytes(args, store, "response.txt", bundle_first=True)
    if raw is None:
        raise ProveviError(f"run {args.run} has no readable output/response.txt")
    digest = sha256_bytes(raw)
    if digest != expected_sha:
        raise ProveviError(f"output 'response.txt' for run {args.run} was changed: sha256 {digest} != {expected_sha}")

    cat = open_cli_catalog(args.config, args.tenant, writable=False)
    cat.put(canon, raw)
    parent_uri = (
        f"{parsed.scheme}://{parsed.authority}/{'/'.join(parsed.segments[:-1])}" if len(parsed.segments) > 1 else canon
    )
    msg = args.message or f"promote reference answer from {args.run}"
    pinned = _commit_if_supported(cat, parent_uri, msg, fallback_uri=canon)
    if args.json:
        print(
            json.dumps(
                {
                    "run_id": str(args.run),
                    "uri": canon,
                    "pinned": pinned,
                    "size": len(raw),
                    "sha256": digest,
                },
                indent=2,
            )
        )
        return 0
    print(f"{pinned}  sha256 {digest[:12]}  ({len(raw)} bytes)")
    return 0


# ---------------------------------------------------------------------------
# 10. prove filter list|save|delete --experiment URI --config CFG
# ---------------------------------------------------------------------------


def _canonical_experiment_uri(uri: str) -> str:
    """Validate and canonicalize an ``experiment://`` folder URI with no selector."""
    from provcat import UriError, parse

    if not isinstance(uri, str) or not uri.startswith("experiment://"):
        raise ProveviError(f"{uri!r} is not an experiment URI, which starts with experiment://")
    try:
        parsed = parse(uri)
    except UriError as exc:
        raise ProveviError(f"{uri!r} is not a valid experiment URI: {exc}") from exc
    if parsed.selector is not None or "?" in uri:
        raise ProveviError(f"{uri}: experiment URI must not carry a ?at= selector")
    if not parsed.authority or not parsed.segments:
        raise ProveviError(f"{uri}: experiment URI must include an org and name")
    return str(parsed).rstrip("/")


def _validate_filter_name(name: str) -> str:
    """Validate a saved filter name against ``^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$``."""
    clean = name.strip()
    if not FILTER_NAME_RE.fullmatch(clean):
        raise ProveviError(f"invalid saved filter name {name!r}; must match ^[A-Za-z0-9][A-Za-z0-9._-]{{0,63}}$")
    return clean


def cmd_filter_list(args: Any) -> int:
    """List saved filter YAML presets under ``<experiment>/saved_filters/`` in provcat."""
    from provcat import NotFound, StoreError

    exp_canon = _canonical_experiment_uri(args.experiment)
    cat = open_cli_catalog(args.config, args.tenant, writable=False)
    folder = f"{exp_canon}/saved_filters"
    try:
        entries = cat.list(folder)
    except (NotFound, StoreError):
        entries = []

    items: list[dict[str, Any]] = []
    for entry in entries:
        if entry.kind != "file" or not entry.uri.segments:
            continue
        fname = entry.uri.segments[-1]
        if not fname.endswith(".yaml"):
            continue
        stem = fname[:-5]
        if not FILTER_NAME_RE.fullmatch(stem):
            continue
        f_uri = f"{folder}/{fname}"
        try:
            doc = yaml.safe_load(cat.read(f_uri).decode("utf-8", errors="replace"))
        except Exception:
            continue
        if isinstance(doc, dict):
            items.append(
                {
                    "name": stem,
                    "uri": f_uri,
                    "description": str(doc.get("description") or ""),
                    "filters": doc.get("filters") if isinstance(doc.get("filters"), dict) else {},
                    "created_by": doc.get("created_by"),
                }
            )
    items.sort(key=lambda x: x["name"])
    if args.json:
        print(json.dumps({"experiment": exp_canon, "saved_filters": items}, indent=2))
        return 0
    for item in items:
        desc = f"  {item['description']}" if item["description"] else ""
        print(f"{item['name']}{desc}  filters={json.dumps(item['filters'], sort_keys=True)}")
    return 0


def cmd_filter_save(args: Any) -> int:
    """Validate and save one filter YAML preset under ``<experiment>/saved_filters/<name>.yaml``."""
    exp_canon = _canonical_experiment_uri(args.experiment)
    name = _validate_filter_name(args.name)
    if bool(args.file) == bool(args.filters):
        raise ProveviError("give exactly one of --file PATH or --filters JSON")

    description = args.description or ""
    created_by = args.created_by
    if args.file:
        path = Path(args.file)
        try:
            loaded = yaml.safe_load(path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, yaml.YAMLError) as exc:
            raise ProveviError(f"cannot read filter file {path}: {exc}") from exc
        if not isinstance(loaded, dict):
            raise ProveviError(f"filter file {path} must hold a YAML/JSON mapping")
        if isinstance(loaded.get("filters"), dict):
            filters = dict(loaded["filters"])
            if not description and isinstance(loaded.get("description"), str):
                description = loaded["description"]
            if created_by is None and isinstance(loaded.get("created_by"), str):
                created_by = loaded["created_by"]
        else:
            filters = dict(loaded)
    else:
        try:
            loaded = yaml.safe_load(args.filters)
        except yaml.YAMLError as exc:
            raise ProveviError(f"--filters is not valid JSON/YAML: {exc}") from exc
        if not isinstance(loaded, dict):
            raise ProveviError("--filters must be a JSON/YAML mapping")
        filters = dict(loaded)

    doc = {
        "name": name,
        "description": description.strip(),
        "created_by": created_by,
        "filters": filters,
    }
    raw = yaml.safe_dump(doc, sort_keys=True, allow_unicode=True).encode("utf-8")
    f_uri = f"{exp_canon}/saved_filters/{name}.yaml"
    cat = open_cli_catalog(args.config, args.tenant, writable=False)
    cat.put(f_uri, raw)
    msg = args.message or f"save filter {name}"
    pinned = _commit_if_supported(cat, exp_canon, msg, fallback_uri=f_uri)
    if args.json:
        print(json.dumps({"saved_filter": {**doc, "uri": f_uri}, "pinned": pinned}, indent=2))
        return 0
    print(f"saved {name} -> {pinned}")
    return 0


def cmd_filter_delete(args: Any) -> int:
    """Delete one saved filter preset from ``<experiment>/saved_filters/<name>.yaml``."""
    exp_canon = _canonical_experiment_uri(args.experiment)
    name = _validate_filter_name(args.name)
    f_uri = f"{exp_canon}/saved_filters/{name}.yaml"
    cat = open_cli_catalog(args.config, args.tenant, writable=False)
    cat.delete(f_uri)
    msg = args.message or f"delete saved filter {name}"
    pinned = _commit_if_supported(cat, exp_canon, msg, fallback_uri=exp_canon)
    if args.json:
        print(json.dumps({"deleted": name, "uri": f_uri, "pinned": pinned}, indent=2))
        return 0
    print(f"deleted {name}")
    return 0


# ---------------------------------------------------------------------------
# 11. MLflow policy clamping + batch helper
# ---------------------------------------------------------------------------


def clamp_mlflow_policy(
    policy: TelemetryPolicy,
    store: EvidenceStore,
    requested_level: str | None,
) -> TelemetryPolicy:
    """Validate an optional ``--level`` ceiling against the policy's MLflow destination and clamp it."""
    from .mlflow_copy import tracking_target

    dest_name, policy_level, _ = tracking_target(policy, store)
    if requested_level is None:
        return policy
    if requested_level not in LEVELS:
        raise ProveviError(f"{requested_level!r} is not a level; use one of {', '.join(LEVELS)}")
    if LEVELS.index(requested_level) > LEVELS.index(policy_level):
        raise ProveviError(
            f"requested level {requested_level!r} exceeds policy destination {dest_name!r} ceiling {policy_level!r}"
        )
    if requested_level == policy_level:
        return policy
    doc = policy.to_dict()
    doc["destinations"][dest_name]["receives"] = requested_level
    return TelemetryPolicy.from_dict(doc, source=policy.source)


def mlflow_copy_batch(
    store: Any,
    experiment: str,
    policy: TelemetryPolicy,
    *,
    requested_level: str | None,
) -> dict[str, Any]:
    """Batch-copy all completed, verified runs of ``experiment`` into MLflow under ``policy``."""
    from .mlflow_copy import copy_run

    effective_policy = clamp_mlflow_policy(policy, store, requested_level)
    copied: list[dict[str, Any]] = []
    skipped: list[dict[str, Any]] = []
    for rid in store.runs_of_experiment(experiment):
        row = store.run(rid)
        if row is None or row.get("run_kind") == "dag":
            continue
        if row.get("status") != "completed":
            skipped.append({"run_id": rid, "reason": f"status is {row.get('status')!r}, not 'completed'"})
            continue
        problems = verify(store.read_run(rid), rid)
        if problems:
            skipped.append({"run_id": rid, "reason": "; ".join(problems[:3])})
            continue
        c = copy_run(store, rid, effective_policy)
        copied.append(
            {
                "run_id": c.run_id,
                "destination": c.destination,
                "level": c.level,
                "tracking_uri": c.tracking_uri,
                "experiment_id": c.experiment_id,
                "mlflow_run_id": c.mlflow_run_id,
                "trace_id": c.trace_id,
                "spans": c.spans,
                "assessments": c.assessments,
                "replaced": c.replaced,
            }
        )
    return {"experiment": experiment, "copied": copied, "skipped": skipped}
