"""Command-line interface (`provu`) for user management and running provui."""

from __future__ import annotations

import argparse
import getpass
import json
import os
import subprocess
import sys
from collections.abc import Sequence
from pathlib import Path

from .app import AppConfig, _build_app_from_config
from .auth import add_user, delete_user, load_users_file, set_user_password, update_user
from .broker import CATALOG_ACTIONS, ActionRequest, AllowAllBroker, PermissionBroker
from .demo import seed_demo
from .errors import ProvuiError
from .identity import ROLES
from .tours import get_tour, list_tours

__all__ = ["build_parser", "main"]

_DEFAULT_PERMISSION_ACTIONS: tuple[str, ...] = (
    *CATALOG_ACTIONS,
    "run.read",
    "run.create",
    "run.cancel",
    "evidence.read",
    "evidence.bodies",
    "evidence.verify",
    "evidence.export",
    "eval.write",
    "policy.read",
    "tour.read",
    "tour.run",
)


def _resolve_repo_root(given: str | None) -> Path:
    """Resolve the repository root containing allowlisted tours/*/run.sh scripts."""
    if given:
        return Path(given).resolve()
    env_root = os.environ.get("PROVUI_REPO_ROOT", "").strip()
    if env_root:
        return Path(env_root).resolve()
    for base in (Path.cwd().resolve(), Path(__file__).resolve().parent):
        for cand in (base, *base.parents):
            if (cand / "tours").is_dir():
                return cand
    return Path.cwd().resolve()


def _read_password(given: str | None) -> str:
    """Return given password or prompt securely on the terminal."""
    if given is not None:
        return given
    first = getpass.getpass("Password: ")
    second = getpass.getpass("Confirm password: ")
    if first != second:
        raise ProvuiError("passwords do not match")
    return first


def build_parser() -> argparse.ArgumentParser:  # Configured CLI argument parser
    """Build the argument parser for the provu command."""
    parser = argparse.ArgumentParser(prog="provu", description="Manage provui users and run the MahaCata web UI.")
    sub = parser.add_subparsers(dest="command", required=True)

    user = sub.add_parser("user", help="Manage entries in a provui password file.")
    user_sub = user.add_subparsers(dest="user_command", required=True)

    add_cmd = user_sub.add_parser("add", help="Add a user with an scrypt-hashed password.")
    add_cmd.add_argument("--file", required=True, help="Path to the YAML or JSON users file.")
    add_cmd.add_argument("--id", required=True, dest="user_id", help="Stable user ID (login name).")
    add_cmd.add_argument("--actor", required=True, help="Actor email recorded in provrun evidence.")
    add_cmd.add_argument("--name", required=True, dest="display_name", help="Display name shown in the UI.")
    add_cmd.add_argument("--org", required=True, help="Default organization or tenant.")
    add_cmd.add_argument(
        "--roles",
        required=True,
        help=f"Comma-separated stakeholder roles from {', '.join(ROLES)}.",
    )
    add_cmd.add_argument("--groups", default="", help="Optional comma-separated group IDs.")
    add_cmd.add_argument("--password", default=None, help="Password (omit to prompt interactively).")

    passwd_cmd = user_sub.add_parser("passwd", help="Change a user's password in a password file.")
    passwd_cmd.add_argument("--file", required=True, help="Path to the YAML or JSON users file.")
    passwd_cmd.add_argument("--id", required=True, dest="user_id", help="User ID to update.")
    passwd_cmd.add_argument("--password", default=None, help="New password (omit to prompt interactively).")

    list_cmd = user_sub.add_parser("list", help="List users in a password file without password hashes.")
    list_cmd.add_argument("--file", required=True, help="Path to the YAML or JSON users file.")

    update_cmd = user_sub.add_parser("update", help="Update metadata, roles or groups for an existing user.")
    update_cmd.add_argument("--file", required=True, help="Path to the YAML or JSON users file.")
    update_cmd.add_argument("--id", required=True, dest="user_id", help="User ID to update.")
    update_cmd.add_argument("--actor", default=None, help="Replacement actor email recorded in provrun evidence.")
    update_cmd.add_argument("--name", default=None, dest="display_name", help="Replacement display name.")
    update_cmd.add_argument("--org", default=None, help="Replacement default organization or tenant.")
    update_cmd.add_argument(
        "--roles",
        default=None,
        help=f"Replacement comma-separated stakeholder roles from {', '.join(ROLES)}.",
    )
    update_cmd.add_argument(
        "--groups",
        default=None,
        help="Replacement comma-separated group IDs (pass empty string to clear).",
    )

    delete_cmd = user_sub.add_parser("delete", help="Delete an existing user from a password file.")
    delete_cmd.add_argument("--file", required=True, help="Path to the YAML or JSON users file.")
    delete_cmd.add_argument("--id", required=True, dest="user_id", help="User ID to delete.")

    tours_cmd = sub.add_parser("tours", help="List and run allowlisted MahaCata tutorials and tours.")
    tours_sub = tours_cmd.add_subparsers(dest="tours_command", required=True)

    tours_list_cmd = tours_sub.add_parser("list", help="List allowlisted tutorials and tours.")
    tours_list_cmd.add_argument(
        "--repo-root",
        default=None,
        help="Repository root containing tours/*/run.sh scripts (default: auto-detected).",
    )
    tours_list_cmd.add_argument("--json", action="store_true", dest="as_json", help="Emit JSON output.")

    tours_run_cmd = tours_sub.add_parser("run", help="Run one allowlisted tutorial or tour script.")
    tours_run_cmd.add_argument("tour_id", help="Allowlisted tour ID (see `provu tours list`).")
    tours_run_cmd.add_argument(
        "--repo-root",
        default=None,
        help="Repository root containing tours/*/run.sh scripts (default: auto-detected).",
    )
    tours_run_cmd.add_argument(
        "--online",
        action="store_true",
        default=False,
        help="Pass --online when the tour script supports live services.",
    )

    perms_cmd = sub.add_parser(
        "permissions",
        help="Evaluate effective PermissionBroker decision(s) for a user in a users file.",
    )
    perms_cmd.add_argument("--users", required=True, help="Path to the YAML or JSON users file.")
    perms_cmd.add_argument("--id", required=True, dest="user_id", help="User ID to evaluate permissions for.")
    perms_cmd.add_argument(
        "--action",
        default=None,
        help="Optional single action to evaluate (omit to evaluate the full standard action matrix).",
    )
    perms_cmd.add_argument(
        "--resource",
        default="*",
        help="Resource URI or scope to evaluate (default: '*').",
    )
    perms_cmd.add_argument(
        "--read-only",
        action="store_true",
        default=False,
        help="Evaluate catalog effective permissions assuming a read-only backing store.",
    )
    perms_cmd.add_argument("--json", action="store_true", dest="as_json", help="Emit JSON output.")

    serve_cmd = sub.add_parser("serve", help="Run the provui FastAPI server with Uvicorn.")
    serve_cmd.add_argument("--users", default=None, help="Users file path (overrides PROVUI_USERS_FILE).")
    serve_cmd.add_argument("--host", default=None, help="Bind host (overrides PROVUI_HOST; default 127.0.0.1).")
    serve_cmd.add_argument("--port", type=int, default=None, help="Bind port (overrides PROVUI_PORT; default 8000).")
    serve_cmd.add_argument(
        "--frontend-dist",
        default=None,
        help="Built frontend dist directory (overrides PROVUI_FRONTEND_DIST).",
    )
    serve_cmd.add_argument(
        "--catalog",
        default=None,
        help="provcat YAML config path or etcd:// URL (overrides PROVUI_CATALOG_CONFIG).",
    )
    serve_cmd.add_argument(
        "--catalog-writable",
        action="store_true",
        default=False,
        help="Allow atomic config writes to a YAML catalog file (sets PROVUI_CATALOG_WRITABLE=true).",
    )
    serve_cmd.add_argument(
        "--catalog-cache",
        default=None,
        help="provcat local cache root directory (overrides PROVUI_CATALOG_CACHE).",
    )
    serve_cmd.add_argument(
        "--node-cache",
        default=None,
        help="Lock-free provcat NodeBlobCache root directory (overrides PROVUI_NODE_CACHE).",
    )
    serve_cmd.add_argument(
        "--allow-loopback-mcp",
        action="store_true",
        default=False,
        help="Allow http://127.0.0.1 MCP upstreams in BrokerGateway (sets PROVUI_ALLOW_LOOPBACK_MCP=true).",
    )
    serve_cmd.add_argument(
        "--evidence-db",
        default=None,
        help="provevi SQLite evidence database path (overrides PROVUI_EVIDENCE_DB).",
    )
    serve_cmd.add_argument(
        "--executions-db",
        default=None,
        help="Shared provrun executions SQLite database path (overrides PROVEVI_EXECUTIONS_DB / PROVUI_EXECUTIONS_DB).",
    )
    serve_cmd.add_argument(
        "--runs-root",
        default=None,
        help="Folder where worker run folders are written (overrides PROVUI_RUNS_ROOT).",
    )
    serve_cmd.add_argument(
        "--max-concurrent-jobs",
        type=int,
        default=None,
        help="Maximum concurrent out-of-process worker jobs (overrides PROVUI_MAX_CONCURRENT_JOBS).",
    )
    serve_cmd.add_argument(
        "--repo-root",
        default=None,
        help="Repository root containing allowlisted tours/*/run.sh scripts (overrides PROVUI_REPO_ROOT).",
    )
    serve_cmd.add_argument(
        "--mlflow-tracking-uri",
        default=None,
        help="Server-approved MLflow tracking URI for verified evidence export (overrides PROVUI_MLFLOW_TRACKING_URI).",
    )
    serve_cmd.add_argument(
        "--mlflow-level",
        default=None,
        help="Maximum telemetry level for MLflow copies: names, usage or bodies (overrides PROVUI_MLFLOW_LEVEL).",
    )

    seed_cmd = sub.add_parser(
        "seed-demo",
        help="Bootstrap a fresh demo workspace (provcat.yaml, datasets, experiments and verified runs).",
    )
    seed_cmd.add_argument("--dir", required=True, dest="target_dir", help="Target directory for the demo workspace.")
    seed_cmd.add_argument(
        "--s3-endpoint",
        required=True,
        help="Versioned S3 endpoint URL (for example http://127.0.0.1:5055 for moto_server).",
    )
    seed_cmd.add_argument("--org", default="acme", help="Organization segment used in demo URIs (default: acme).")
    seed_cmd.add_argument("--env", default="dev", help="Environment segment used in demo URIs (default: dev).")
    seed_cmd.add_argument(
        "--profile",
        choices=["default", "workbench", "tutorial"],
        default="default",
        help=(
            "Seed profile: default (Phase 3/4 demo), workbench (Phase 5 eval workbench) "
            "or tutorial (Financial Analysis Tutorials 0-3)."
        ),
    )
    return parser


def _run_serve(args: argparse.Namespace) -> int:
    """Build the FastAPI app from environment plus CLI overrides and run Uvicorn."""
    env = dict(os.environ)
    if args.users:
        env["PROVUI_USERS_FILE"] = args.users
    if args.host:
        env["PROVUI_HOST"] = args.host
    if args.port is not None:
        env["PROVUI_PORT"] = str(args.port)
    if args.frontend_dist:
        env["PROVUI_FRONTEND_DIST"] = args.frontend_dist
    if args.catalog:
        env["PROVUI_CATALOG_CONFIG"] = args.catalog
    if args.catalog_writable:
        env["PROVUI_CATALOG_WRITABLE"] = "true"
    if args.catalog_cache:
        env["PROVUI_CATALOG_CACHE"] = args.catalog_cache
    if args.node_cache:
        env["PROVUI_NODE_CACHE"] = args.node_cache
    if args.allow_loopback_mcp:
        env["PROVUI_ALLOW_LOOPBACK_MCP"] = "true"
    if args.evidence_db:
        env["PROVUI_EVIDENCE_DB"] = args.evidence_db
    if args.executions_db:
        env["PROVEVI_EXECUTIONS_DB"] = args.executions_db
        env["PROVUI_EXECUTIONS_DB"] = args.executions_db
    if args.runs_root:
        env["PROVUI_RUNS_ROOT"] = args.runs_root
    if args.max_concurrent_jobs is not None:
        env["PROVUI_MAX_CONCURRENT_JOBS"] = str(args.max_concurrent_jobs)
    if args.repo_root:
        env["PROVUI_REPO_ROOT"] = args.repo_root
    if args.mlflow_tracking_uri:
        env["PROVUI_MLFLOW_TRACKING_URI"] = args.mlflow_tracking_uri
    if args.mlflow_level:
        env["PROVUI_MLFLOW_LEVEL"] = args.mlflow_level
    cfg = AppConfig.from_env(env)
    if cfg.control_plane_url is None and not env.get("PROVUI_CONTROL_PLANE_URL") and cfg.port > 0:
        norm_host = cfg.host.strip().lower().strip("[]")
        if norm_host in {"0.0.0.0", "127.0.0.1", "localhost"}:
            env["PROVUI_CONTROL_PLANE_URL"] = f"http://127.0.0.1:{cfg.port}"
            cfg = AppConfig.from_env(env)
        elif norm_host in {"::", "::1"}:
            env["PROVUI_CONTROL_PLANE_URL"] = f"http://[::1]:{cfg.port}"
            cfg = AppConfig.from_env(env)
    app = _build_app_from_config(cfg)
    import uvicorn

    uvicorn.run(app, host=cfg.host, port=cfg.port)
    return 0


def main(
    argv: Sequence[str] | None = None,  # Command-line arguments; None reads sys.argv[1:]
) -> int:  # Process exit code (0 on success, 1 on ProvuiError)
    """Run the provu command-line interface."""
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        if args.command == "user":
            if args.user_command == "add":
                roles = [r.strip() for r in args.roles.split(",") if r.strip()]
                groups = [g.strip() for g in args.groups.split(",") if g.strip()]
                password = _read_password(args.password)
                record = add_user(
                    Path(args.file),
                    user_id=args.user_id,
                    actor=args.actor,
                    display_name=args.display_name,
                    org=args.org,
                    roles=roles,
                    groups=groups,
                    password=password,
                )
                print(f"added user {record.principal.id} ({record.principal.actor})")
                return 0
            if args.user_command == "passwd":
                password = _read_password(args.password)
                record = set_user_password(Path(args.file), args.user_id, password)
                print(f"updated password for {record.principal.id}")
                return 0
            if args.user_command == "list":
                users = load_users_file(Path(args.file))
                for uid, rec in sorted(users.items()):
                    roles_text = ",".join(rec.principal.roles)
                    print(f"{uid}\t{rec.principal.actor}\t{rec.principal.org}\t{roles_text}")
                return 0
            if args.user_command == "update":
                if (
                    args.actor is None
                    and args.display_name is None
                    and args.org is None
                    and args.roles is None
                    and args.groups is None
                ):
                    raise ProvuiError(
                        "provide at least one field to update (--actor, --name, --org, --roles or --groups)"
                    )
                roles_val = [r.strip() for r in args.roles.split(",") if r.strip()] if args.roles is not None else None
                groups_val = (
                    [g.strip() for g in args.groups.split(",") if g.strip()] if args.groups is not None else None
                )
                record = update_user(
                    Path(args.file),
                    args.user_id,
                    actor=args.actor,
                    display_name=args.display_name,
                    org=args.org,
                    roles=roles_val,
                    groups=groups_val,
                )
                print(f"updated user {record.principal.id} ({record.principal.actor})")
                return 0
            if args.user_command == "delete":
                removed = delete_user(Path(args.file), args.user_id)
                print(f"deleted user {removed.principal.id}")
                return 0
        if args.command == "tours":
            repo_root = _resolve_repo_root(args.repo_root)
            if args.tours_command == "list":
                rows: list[dict[str, object]] = []
                for entry in list_tours():
                    script_path = (repo_root / entry.script).resolve()
                    available = script_path.is_relative_to(repo_root) and script_path.is_file()
                    rows.append({**entry.as_dict(), "available": available})
                if args.as_json:
                    print(json.dumps({"repo_root": str(repo_root), "tours": rows}, indent=2))
                else:
                    for row in rows:
                        status = "available" if row["available"] else "missing"
                        print(f"{row['id']}\t{row['kind']}\t{row['package']}\t{status}\t{row['title']}")
                return 0
            if args.tours_command == "run":
                entry = get_tour(args.tour_id)
                if entry is None:
                    raise ProvuiError(f"unknown tour {args.tour_id!r}")
                if args.online and not entry.supports_online:
                    raise ProvuiError(f"tour {args.tour_id!r} does not support --online mode")
                script_path = (repo_root / entry.script).resolve()
                if not script_path.is_relative_to(repo_root) or not script_path.is_file():
                    raise ProvuiError(f"tour script not found: {entry.script} under {repo_root}")
                cmd = ["bash", str(script_path)]
                if args.online:
                    cmd.append("--online")
                proc = subprocess.run(cmd, cwd=str(repo_root), check=False)
                return int(proc.returncode)
        if args.command == "permissions":
            users = load_users_file(Path(args.users))
            if args.user_id not in users:
                raise ProvuiError(f"no user {args.user_id!r} in {args.users}")
            principal = users[args.user_id].principal
            broker: PermissionBroker = AllowAllBroker()
            resource = args.resource
            actions = (args.action,) if args.action else _DEFAULT_PERMISSION_ACTIONS
            decisions: list[dict[str, object]] = []
            for act in actions:
                grant = broker.decide_action(ActionRequest(principal=principal, action=act, resource=resource))
                decisions.append(
                    {
                        "action": act,
                        "resource": resource,
                        "decision": grant.decision,
                        "granted": grant.granted,
                        "reason": grant.reason,
                        "policy": grant.policy,
                        "grant_id": grant.id,
                    }
                )
            effective = [
                s.as_dict()
                for s in broker.effective_permissions(resource, principal.roles, read_only=bool(args.read_only))
            ]
            if args.as_json:
                print(
                    json.dumps(
                        {
                            "broker": broker.name,
                            "principal": principal.as_dict(),
                            "resource": resource,
                            "decisions": decisions,
                            "effective": effective,
                        },
                        indent=2,
                    )
                )
            else:
                print(
                    f"user={principal.id} org={principal.org} roles={','.join(principal.roles)} "
                    f"broker={broker.name} resource={resource}"
                )
                for item in decisions:
                    print(f"{item['action']}\t{item['decision']}\t{item['policy']}\t{item['reason']}")
            return 0
        if args.command == "serve":
            return _run_serve(args)
        if args.command == "seed-demo":
            summary = seed_demo(
                Path(args.target_dir),
                s3_endpoint=args.s3_endpoint,
                org=args.org,
                env=args.env,
                profile=args.profile,
            )
            print(
                f"seeded {len(summary['projects'])} projects, {len(summary['experiments'])} experiments and "
                f"{summary['verified_count']} verified runs in {args.target_dir}"
            )
            return 0
    except ProvuiError as exc:
        print(f"provu: {exc}", file=sys.stderr)
        return 1
    return 1  # pragma: no cover
