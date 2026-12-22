"""The provc command."""

from __future__ import annotations

import argparse
import contextlib
import copy
import json
import os
import sys
from pathlib import Path

import yaml

from .cache import META
from .catalog import Catalog
from .config import EtcdConfig, config_delete_impact, open_config, validate_config
from .errors import ConfigError, ProvcatError, StoreError, UriError
from .node_cache import NodeBlobCache
from .stores import Store
from .uri import parse

__all__ = ["main"]

_CONFIG_KIND_TO_SECTION = {
    "entry": "entries",
    "stage": "stages",
    "scheme": "schemes",
    "store": "stores",
}


def _print(obj) -> None:
    """Print an object formatted as indented JSON."""
    print(json.dumps(obj, indent=2))


def _meta(items: list[str]) -> dict[str, str]:
    """Parse KEY=VALUE metadata flags into a dictionary."""
    meta = {}
    for item in items:
        key, sep, value = item.partition("=")
        if not sep or not key:
            raise ProvcatError(f"--meta {item!r}: write KEY=VALUE")
        meta[key] = value
    return meta


def _parse_spec(spec: str, kind: str, key: str) -> dict:
    """Parse a JSON/YAML inline string, @file path or '-' stdin into a mapping."""
    if spec == "-":
        raw_text = sys.stdin.read()
    elif spec.startswith("@"):
        path_str = spec[1:]
        if not path_str:
            raise ConfigError("missing file path after '@'")
        spec_path = Path(path_str)
        if not spec_path.is_file():
            raise ConfigError(f"spec file not found: {spec_path}")
        raw_text = spec_path.read_text(encoding="utf-8")
    else:
        raw_text = spec
    try:
        parsed = yaml.safe_load(raw_text)
    except yaml.YAMLError as e:
        raise ConfigError(f"invalid YAML/JSON spec for {kind} {key!r}: {e}") from e
    if not isinstance(parsed, dict):
        raise ConfigError(f"spec for {kind} {key!r} must be a YAML/JSON mapping")
    return parsed


def _resolve_config_scope(
    kind: str,
    global_tenant: str | None,
    local_tenant: str | None,
    admin: bool,
) -> tuple[str | None, bool, str]:
    """Validate and resolve the target configuration scope for config set/delete."""
    if global_tenant is not None and local_tenant is not None and global_tenant != local_tenant:
        raise ConfigError(f"conflicting --tenant values: {global_tenant!r} and {local_tenant!r}")
    explicit_tenant = local_tenant if local_tenant is not None else global_tenant
    if explicit_tenant is not None and not explicit_tenant:
        raise ConfigError("tenant name must not be empty")
    tenant = explicit_tenant if explicit_tenant is not None else (os.environ.get("PROVCAT_TENANT") or None)
    if tenant is not None and admin:
        raise ConfigError("cannot combine --tenant or PROVCAT_TENANT with --admin")
    if kind == "scheme":
        if tenant is not None:
            raise ConfigError("schemes are shared across tenants and cannot use --tenant or PROVCAT_TENANT")
        if admin:
            raise ConfigError("schemes are shared and cannot use --admin")
    scope = "admin" if admin else (f"tenant:{tenant}" if tenant is not None else "shared")
    return tenant, admin, scope


def _scope_hint(raw: dict, section: str, key: str) -> str:
    """Return a hint naming another scope that holds key, or an empty string."""
    hints: list[str] = []
    if key in (raw.get(section) or {}):
        hints.append("shared top-level config")
    if isinstance(raw.get("admin"), dict) and key in (raw["admin"].get(section) or {}):
        hints.append("admin (pass --admin)")
    for tname, part in sorted((raw.get("tenants") or {}).items()):
        if isinstance(part, dict) and key in (part.get(section) or {}):
            hints.append(f"tenants.{tname} (pass --tenant {tname})")
    return f" (found in {', '.join(hints)})" if hints else ""


def _config_set(args: argparse.Namespace) -> None:
    """Handle `provc config set <kind> <key> <spec>`."""
    section = _CONFIG_KIND_TO_SECTION[args.kind]
    raw_stage = getattr(args, "stage", None)
    if raw_stage is not None and args.kind != "stage":
        raise ConfigError("--stage is only valid when setting kind 'stage'")
    clean_stage: str | None = None
    if raw_stage is not None:
        if not isinstance(raw_stage, str) or not raw_stage.strip():
            raise ConfigError("--stage must be a non-empty stage name")
        clean_stage = raw_stage.strip()
    tenant, admin, scope = _resolve_config_scope(args.kind, args.tenant, args.config_tenant, args.admin)
    if args.kind == "stage" and clean_stage is not None:
        if not isinstance(args.spec, str) or not args.spec.strip():
            raise ConfigError("stage value must be a non-empty selector string")
        spec = args.spec.strip()
    else:
        spec = _parse_spec(args.spec, args.kind, args.key)
    source = open_config(args.config, writable=True)
    with source.locked():
        updated = copy.deepcopy(source.raw())
        if admin:
            container = updated.setdefault("admin", {})
        elif tenant is not None:
            container = updated.setdefault("tenants", {}).setdefault(tenant, {})
        else:
            container = updated
        if args.kind == "stage" and clean_stage is not None:
            stages_map = container.setdefault(section, {}).setdefault(args.key, {})
            if not isinstance(stages_map, dict):
                raise ConfigError(f"stages.{args.key} must be a mapping")
            stages_map[clean_stage] = spec
        else:
            container.setdefault(section, {})[args.key] = spec
        validate_config(updated, source.location)
        source.save(updated)
    _print(
        {
            "ok": True,
            "action": "set",
            "kind": args.kind,
            "section": section,
            "key": args.key,
            **({"stage": clean_stage} if clean_stage is not None else {}),
            "scope": scope,
            "source": source.location,
        }
    )


def _config_delete(args: argparse.Namespace) -> None:
    """Handle `provc config delete <kind> <key> [--dry-run]`."""
    section = _CONFIG_KIND_TO_SECTION[args.kind]
    if args.stage is not None and args.kind != "stage":
        raise ConfigError("--stage is only valid when deleting kind 'stage'")
    tenant, admin, scope = _resolve_config_scope(args.kind, args.tenant, args.config_tenant, args.admin)
    source = open_config(args.config, writable=not args.dry_run)
    lock_ctx = contextlib.nullcontext() if args.dry_run else source.locked()
    with lock_ctx:
        raw = source.raw()
        updated = copy.deepcopy(raw)

        if admin:
            container = updated.get("admin")
            if not isinstance(container, dict):
                hint = _scope_hint(raw, section, args.key)
                raise ConfigError(f"{args.kind} {args.key!r} not found in admin.{section}{hint}")
        elif tenant is not None:
            tenants = updated.get("tenants") or {}
            if tenant not in tenants or not isinstance(tenants[tenant], dict):
                raise ConfigError(f"tenant {tenant!r} not found in {source.location}")
            container = tenants[tenant]
        else:
            container = updated

        items = container.get(section)
        if not isinstance(items, dict) or args.key not in items:
            if admin:
                where_label = f"admin.{section}"
            elif tenant is not None:
                where_label = f"tenants.{tenant}.{section}"
            else:
                where_label = section
            hint = _scope_hint(raw, section, args.key)
            raise ConfigError(f"{args.kind} {args.key!r} not found in {where_label}{hint}")

        if args.kind == "stage" and args.stage is not None:
            uri_stages = items.get(args.key)
            if not isinstance(uri_stages, dict) or args.stage not in uri_stages:
                raise ConfigError(f"stage {args.stage!r} not found for {args.key}")

        impact = config_delete_impact(raw, args.kind, args.key, stage=args.stage, container=container)
        if args.dry_run:
            payload: dict[str, object] = {
                "dry_run": True,
                "kind": args.kind,
                "key": args.key,
                "would_delete": True,
                "scope": scope,
                "impact": impact,
            }
            if args.stage is not None:
                payload["stage"] = args.stage
            _print(payload)
            return

        if args.kind == "stage" and args.stage is not None:
            del items[args.key][args.stage]
            if not items[args.key]:
                del items[args.key]
        else:
            del items[args.key]

        if not items:
            del container[section]
        if admin and not container:
            del updated["admin"]

        validate_config(updated, source.location)
        source.save(updated)
    result: dict[str, object] = {
        "ok": True,
        "action": "delete",
        "dry_run": False,
        "kind": args.kind,
        "section": section,
        "key": args.key,
        "scope": scope,
        "source": source.location,
    }
    if args.stage is not None:
        result["stage"] = args.stage
    _print(result)


def _find_uris(cat: Catalog, uri: str) -> list[str]:
    """Recursively list sorted file URIs under uri using CatalogFileSystem or Catalog.list."""
    entry = cat.stat(uri)
    try:
        fs = cat.fs(register=False)
    except ImportError:
        u = parse(uri)
        if entry.kind == "file":
            return [str(u)]
        found: list[str] = []
        stack = [u]
        while stack:
            cur = stack.pop()
            for child in cat.list(cur):
                if not child.uri.segments or child.uri.segments[-1] == META or META in child.uri.segments:
                    continue
                child_u = cur.child(child.uri.segments[-1])
                if child.kind == "folder":
                    stack.append(child_u)
                else:
                    found.append(str(child_u))
        return sorted(found)
    return sorted(fs.find(uri))


def _rm_dry_run(cat: Catalog, uri: str) -> dict[str, object]:
    """Inspect a deletion target without removing it and return a dry-run summary."""
    _, physical = cat._writable(uri)
    store = cat._driver(physical)
    if type(store).delete is Store.delete:
        raise StoreError(f"{physical}: store {store.name} ({store.driver}) cannot be written")
    entry = cat.stat(uri)
    if entry.kind == "folder":
        children = cat.list(uri)
        return {
            "dry_run": True,
            "would_delete": uri,
            "kind": "folder",
            "physical": str(entry.uri),
            "entries": [e.as_dict() for e in children],
            "count": len(children),
        }
    return {
        "dry_run": True,
        "would_delete": uri,
        "kind": entry.kind,
        "physical": str(entry.uri),
        "size": entry.size,
        "version": entry.version,
    }


def main(
    argv: list[str] | None = None,  # Arguments after the program name; None reads sys.argv
) -> int:  # Exit status: 0 on success, 1 on error; bad arguments raise SystemExit(2)
    """Run the provc command. Parse the arguments, run one command on the catalog, and print the answer."""
    ap = argparse.ArgumentParser("provc", description="Resolve, fetch and write catalog URIs.")
    ap.add_argument("--config", help="a YAML path or etcd://host:port/prefix (default: PROVCAT_CONFIG, ./provcat.yaml)")
    ap.add_argument("--cache", help="the cache folder (default: PROVCAT_CACHE, ~/.cache/provcat)")
    ap.add_argument(
        "--node-cache",
        type=Path,
        help="lock-free NodeBlobCache root directory (mutually exclusive with --cache)",
    )
    ap.add_argument("--offline", action="store_true", help="use only the cache")
    ap.add_argument("--tenant", help="see only this tenant's part of the configuration (default: PROVCAT_TENANT)")
    sp = ap.add_subparsers(dest="cmd", required=True)
    for name, text in [
        ("resolve", "show the physical URI"),
        ("pin", "show the URI with a fixed version"),
        ("stat", "show one entry"),
        ("ls", "list a folder"),
        ("find", "recursively list file URIs under a folder"),
        ("fetch", "print a local path that holds the object"),
        ("cat", "write a file to stdout"),
    ]:
        sp.add_parser(name, help=text).add_argument("uri")
    lg = sp.add_parser("log", help="show commit history for a URI")
    lg.add_argument("uri")
    lg.add_argument("--limit", type=int, default=20, help="maximum number of commits to show (default: 20)")
    put = sp.add_parser("put", help="write a local file or folder, or - for stdin")
    put.add_argument("uri")
    put.add_argument("src")
    rm = sp.add_parser("rm", help="delete one object")
    rm.add_argument("uri")
    rm.add_argument("--dry-run", action="store_true", help="show what would be deleted without deleting anything")
    com = sp.add_parser("commit", help="commit a lakeFS branch or a bucket folder; prints the pinned URI")
    com.add_argument("uri")
    com.add_argument("-m", "--message", required=True)
    com.add_argument("--meta", action="append", default=[], metavar="KEY=VALUE", help="commit metadata")
    br = sp.add_parser("branch", help="make a lakeFS branch, or copy a bucket branch")
    br.add_argument("uri", help="the new branch: repository/branch or bucket/branch")
    br.add_argument("--from", dest="source", required=True, help="a branch, a tag or a commit")
    mg = sp.add_parser("merge", help="merge into a lakeFS branch; prints the pinned URI")
    mg.add_argument("uri", help="the branch to merge into: repository/branch")
    mg.add_argument("--from", dest="source", required=True, help="a branch, a tag or a commit")
    mg.add_argument("-m", "--message", default="")
    mg.add_argument("--meta", action="append", default=[], metavar="KEY=VALUE", help="commit metadata")
    mg.add_argument(
        "--strategy",
        choices=["source-wins", "dest-wins"],
        help="on a conflict, keep this side (default: refuse the merge)",
    )
    cfg = sp.add_parser("config", help="show, copy or edit the configuration")
    cs = cfg.add_subparsers(dest="ccmd", required=True)
    cs.add_parser("show", help="print the configuration as JSON")
    push = cs.add_parser("push", help="copy the configuration into etcd")
    push.add_argument("--to", required=True, help="etcd://host:port/prefix")
    cset = cs.add_parser("set", help="add or update an entry, stage, scheme or store")
    cset.add_argument("kind", choices=tuple(_CONFIG_KIND_TO_SECTION), help="element kind")
    cset.add_argument("key", help="element key (logical URI, scheme name or store name)")
    cset.add_argument("spec", help="JSON/YAML mapping, @path/to/file.yaml, or - for stdin")
    cset.add_argument("--stage", help="when kind is stage, set only this stage name under key")
    cset.add_argument("--tenant", dest="config_tenant", metavar="NAME", help="write under tenants.<name>.<section>")
    cset.add_argument("--admin", action="store_true", help="write under admin.<section>")
    cdel = cs.add_parser("delete", help="remove an entry, stage, scheme or store")
    cdel.add_argument("kind", choices=tuple(_CONFIG_KIND_TO_SECTION), help="element kind")
    cdel.add_argument("key", help="element key to delete")
    cdel.add_argument("--stage", help="when kind is stage, delete only this stage name under key")
    cdel.add_argument("--tenant", dest="config_tenant", metavar="NAME", help="delete under tenants.<name>.<section>")
    cdel.add_argument("--admin", action="store_true", help="delete under admin.<section>")
    cdel.add_argument("--dry-run", action="store_true", help="show deletion impact without modifying the config")
    args = ap.parse_args(argv)

    cat = None
    try:
        if args.cmd == "config":
            if args.ccmd == "show":
                source = open_config(args.config)
                tenant = args.tenant if args.tenant is not None else os.environ.get("PROVCAT_TENANT")
                tenant = tenant or None
                _print({"source": source.location, "tenant": tenant, "config": source.load(tenant)})
            elif args.ccmd == "push":
                source = open_config(args.config)
                data = source.raw()  # keep ${...} so each reader fills in its own environment
                EtcdConfig(args.to).save(data)
                _print({"ok": True, "from": source.location, "to": args.to, "sections": sorted(data)})
            elif args.ccmd == "set":
                _config_set(args)
            elif args.ccmd == "delete":
                _config_delete(args)
            return 0
        if args.cache and args.node_cache is not None:
            raise ConfigError("cannot combine --cache and --node-cache")
        if args.node_cache is not None:
            cat = Catalog.open(
                args.config, cache=NodeBlobCache(args.node_cache), offline=args.offline, tenant=args.tenant
            )
        else:
            cat = Catalog.open(args.config, cache_root=args.cache, offline=args.offline, tenant=args.tenant)
        if args.cmd == "resolve":
            r = cat.resolve(args.uri)
            _print({"logical": str(r.logical), "physical": str(r.physical), "via": list(r.via)})
        elif args.cmd == "pin":
            print(cat.pin(args.uri))
        elif args.cmd == "stat":
            _print(cat.stat(args.uri).as_dict())
        elif args.cmd == "ls":
            _print([e.as_dict() for e in cat.list(args.uri)])
        elif args.cmd == "find":
            _print(_find_uris(cat, args.uri))
        elif args.cmd == "log":
            if args.limit < 1:
                raise UriError(f"--limit must be at least 1, got {args.limit}")
            commits = cat.log(args.uri, limit=args.limit)
            _print([c.as_dict() for c in commits[: args.limit]])
        elif args.cmd == "fetch":
            print(cat.fetch(args.uri))
        elif args.cmd == "cat":
            sys.stdout.buffer.write(cat.read(args.uri))
        elif args.cmd == "put":
            src = sys.stdin.buffer.read() if args.src == "-" else args.src
            _print([e.as_dict() for e in cat.put(args.uri, src)])
        elif args.cmd == "rm":
            if args.dry_run:
                _print(_rm_dry_run(cat, args.uri))
            else:
                cat.delete(args.uri)
                _print({"deleted": args.uri})
        elif args.cmd == "commit":
            print(cat.commit(args.uri, args.message, _meta(args.meta)))
        elif args.cmd == "branch":
            print(cat.branch(args.uri, args.source))
        elif args.cmd == "merge":
            print(cat.merge(args.uri, args.source, args.message, _meta(args.meta), args.strategy))
        sys.stdout.flush()
        done, cat = cat, None
        done.close()  # a hook at close can still refuse
        return 0
    except BrokenPipeError:
        # The reader closed the pipe, for example "provc ls x | head".
        os.dup2(os.open(os.devnull, os.O_WRONLY), sys.stdout.fileno())
        return 0
    except (ProvcatError, OSError) as e:
        print(f"provc: {e}", file=sys.stderr)
        return 1
    finally:
        if cat is not None:
            try:
                cat.close()
            except (ProvcatError, OSError) as e:
                print(f"provc: {e}", file=sys.stderr)


if __name__ == "__main__":
    sys.exit(main())
