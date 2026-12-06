"""provr: run an agent spec, and show or verify the evidence of a run.

- `provr run RUNFILE`: run the agent in a run file and print the run ID.
- `provr sweep SWEEPFILE`: run a setups x questions DAG sweep.
- `provr show RUN`: print the events of a run.
- `provr verify RUN`: check the hash chain, the payloads and the outputs.

RUN is a run ID under the runs root, or the path of a run folder. A run file
has a ``run`` section, with org, domain, env and actor, and an ``agent``
section; docs/provrun.md shows one.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import provevi
from provcat import ProvcatError
import provevi.cli
from provevi.cli import add_verify_arguments, verify_command

from .context import default_runs_root
from .errors import ProvrunError

__all__ = ["main"]


def cmd_run(args) -> int:
    """Execute the provr run subcommand and print the outcome as JSON."""
    from provcat import Catalog

    from .runner import run_file_sync
    from .spec import RunFile

    rf = RunFile.load(args.runfile)
    catalog = Catalog.open(args.config, tenant=args.tenant)
    store = provevi.open_store(args.store) if args.store else None
    extra: dict[str, str] = {}
    if args.app:
        extra["app"] = args.app
    outcome = run_file_sync(
        rf,
        catalog=catalog,
        runs_root=args.runs,
        mode=args.mode,
        bundle_scheme=args.bundle_scheme,
        store=store,
        policy=args.policy,
        parent_run=args.parent_run,
        **extra,
    )
    print(json.dumps(outcome.to_dict(), indent=2))
    return 0 if outcome.status == "completed" else 1


def cmd_sweep(args) -> int:
    """Execute the provr sweep subcommand and print the SweepResult as JSON."""
    from provcat import Catalog

    from .sweep import SweepSpec, run_sweep_sync

    spec = SweepSpec.load(args.sweepfile)
    catalog = Catalog.open(args.config, tenant=args.tenant)
    store_uri = args.store or spec.settings.store
    store = provevi.open_store(store_uri) if store_uri else None
    result = run_sweep_sync(
        spec,
        catalog=catalog,
        runs_root=args.runs,
        mode=args.mode,
        bundle_scheme=args.bundle_scheme,
        store=store,
        policy=args.policy,
        app=args.app,
        skip_existing=False if args.no_skip_existing else None,
    )
    print(json.dumps(result.to_dict(), indent=2))
    return 0 if result.failed == 0 and result.skipped_dependency == 0 else 1


def cmd_show(args) -> int:
    """Execute the provr show subcommand by delegating to provevi."""
    return provevi.cli.cmd_show(args)


def cmd_verify(args) -> int:
    """Execute the provr verify subcommand by delegating to provevi."""
    return verify_command(args, "provr")


def main(
    argv: list[str] | None = None,  # The arguments after provr; None reads them from the command line
) -> int:  # Exit code: 0 on success, 1 on run/verify/provrun/provevi/provcat error, 2 on evidence error
    """Run provr: parse the arguments and run the command.

    Bad arguments raise SystemExit(2), from argparse."""
    ap = argparse.ArgumentParser(prog="provr", description=__doc__.splitlines()[0])
    ap.add_argument("--runs", type=Path, default=default_runs_root(), help="the runs root")
    ap.add_argument(
        "--store",
        help="the evidence store: file or sqlite:///path. For run, it takes the place of "
        "the run file's store; show and verify read the run from it",
    )
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run", help="run the agent in a run file")
    r.add_argument("runfile")
    r.add_argument("--config", help="the provcat configuration")
    r.add_argument("--tenant", help="the provcat tenant")
    r.add_argument("--mode", choices=["strict", "lenient"], help="the evidence mode")
    r.add_argument("--bundle-scheme", help="the provcat scheme that holds run bundles, for example run")
    r.add_argument(
        "--policy",
        help="the operator's telemetry policy file; by default the file that "
        "PROVRUN_TELEMETRY_POLICY names, else a policy that approves nothing",
    )
    r.add_argument(
        "--app",
        help="the cataloged application URI (app://org/team/env/name) this run belongs to",
    )
    r.add_argument(
        "--parent-run",
        help="the ID of the run that started this one, which must be in the "
        "same evidence store; run_created records it",
    )
    r.set_defaults(fn=cmd_run)
    sw = sub.add_parser("sweep", help="run a cartesian setups x models x questions DAG sweep")
    sw.add_argument("sweepfile")
    sw.add_argument("--config", help="the provcat configuration")
    sw.add_argument("--tenant", help="the provcat tenant")
    sw.add_argument("--mode", choices=["strict", "lenient"], help="the evidence mode")
    sw.add_argument("--bundle-scheme", help="the provcat scheme that holds run bundles, for example run")
    sw.add_argument("--policy", help="the operator's telemetry policy file")
    sw.add_argument("--app", help="the cataloged application URI this sweep belongs to")
    sw.add_argument(
        "--no-skip-existing",
        action="store_true",
        help="execute every cell even when a matching completed run exists in the store",
    )
    sw.set_defaults(fn=cmd_sweep)
    s = sub.add_parser("show", help="print the events of a run")
    s.add_argument("run")
    s.set_defaults(fn=cmd_show)
    v = sub.add_parser("verify", help="check the evidence and the outputs of a run, as prove verify does")
    add_verify_arguments(v)
    v.set_defaults(fn=cmd_verify)
    args = ap.parse_args(argv)
    try:
        return args.fn(args)
    except provevi.EvidenceError as e:  # provrun's EvidenceError is one too
        print(f"provr: {e}", file=sys.stderr)
        return 2
    except (ProvrunError, provevi.ProveviError, ProvcatError) as e:
        print(f"provr: {e}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
