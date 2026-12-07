"""Command-line interface (`provu`) for user management and running provui."""

from __future__ import annotations

import argparse
import getpass
import os
import sys
from collections.abc import Sequence
from pathlib import Path

from .app import AppConfig, _build_app_from_config
from .auth import add_user, load_users_file, set_user_password
from .demo import seed_demo
from .errors import ProvuiError
from .identity import ROLES

__all__ = ["build_parser", "main"]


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
        "--evidence-db",
        default=None,
        help="provevi SQLite evidence database path (overrides PROVUI_EVIDENCE_DB).",
    )
    serve_cmd.add_argument(
        "--jobs-db",
        default=None,
        help="SQLite jobs queue database path (overrides PROVUI_JOBS_DB).",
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
        choices=["default", "workbench"],
        default="default",
        help="Seed profile: default (Phase 3/4 demo) or workbench (Phase 5 multi-backend eval workbench).",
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
    if args.evidence_db:
        env["PROVUI_EVIDENCE_DB"] = args.evidence_db
    if args.jobs_db:
        env["PROVUI_JOBS_DB"] = args.jobs_db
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
                f"seeded {len(summary['apps'])} apps, {len(summary['experiments'])} experiments and "
                f"{summary['verified_count']} verified runs in {args.target_dir}"
            )
            return 0
    except ProvuiError as exc:
        print(f"provu: {exc}", file=sys.stderr)
        return 1
    return 1  # pragma: no cover
