"""provr: run an agent spec, and show or verify the evidence of a run.

- `provr run RUNFILE`: run the agent in a run file and print the run ID.
- `provr sweep SWEEPFILE`: run a setups x questions DAG sweep.
- `provr judge RUN [RUN ...]`: score completed runs and record assessments.
- `provr show RUN`: print the events of a run.
- `provr verify RUN`: check the hash chain, the payloads and the outputs.

RUN is a run ID under the runs root, or the path of a run folder. A run file
has a ``run`` section, with org, domain, env and actor, and an ``agent``
section; docs/provrun.md shows one.
"""

from __future__ import annotations

import argparse
import json
import re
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
    if args.project:
        extra["project"] = args.project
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
        project=args.project,
        skip_existing=False if args.no_skip_existing else None,
    )
    print(json.dumps(result.to_dict(), indent=2))
    return 0 if result.failed == 0 and result.skipped_dependency == 0 else 1


def cmd_judge(args) -> int:
    """Execute the provr judge subcommand and print recorded assessments as JSON."""
    from provcat import Catalog
    from provevi import ProveviError, SqliteStore

    from .spec import AgentSpec
    from .sweep import run_judge_pass_sync

    if not args.store:
        raise ProveviError("provr judge requires --store sqlite:///path to record assessments")
    store = provevi.open_store(args.store, create=True)
    if not isinstance(store, SqliteStore):
        raise ProveviError("provr judge requires a SQLite store (--store sqlite:///path)")

    target_runs: list[str] = list(args.run_ids or [])
    if args.experiment:
        for rid in store.runs_of_experiment(args.experiment):
            row = store.run(rid)
            if row is not None and row.get("status") == "completed" and rid not in target_runs:
                target_runs.append(rid)
    if not target_runs:
        raise ProveviError("provr judge needs at least one run ID or --experiment with completed runs")

    evaluator = None
    judge_spec = None
    catalog = None
    if args.contains is not None:
        needle = args.contains

        def evaluator(text: str, _row: dict) -> tuple[float, str]:
            """Return 1.0 when needle appears case-insensitively in text."""
            hit = needle.lower() in text.lower()
            return (1.0 if hit else 0.0), (f"matched {needle!r}" if hit else f"missing {needle!r}")
    elif args.regex is not None:
        try:
            pattern = re.compile(args.regex)
        except re.error as exc:
            raise ProveviError(f"invalid --regex pattern: {exc}") from exc

        def evaluator(text: str, _row: dict) -> tuple[float, str]:
            """Return 1.0 when the compiled regular expression matches text."""
            hit = pattern.search(text) is not None
            return (1.0 if hit else 0.0), (f"matched /{args.regex}/" if hit else f"no match for /{args.regex}/")
    else:
        settings: dict[str, object] = {}
        if args.mock_response is not None:
            settings["mock_response"] = args.mock_response
        judge_spec = AgentSpec(
            name=f"judge-{args.metric}",
            backend=args.backend,
            model=args.model,
            prompt="Grade the candidate run output strictly according to the rubric.",
            instructions=args.instructions or "Return concise JSON with keys score and rationale.",
            settings=settings,
        )
        catalog = Catalog.open(args.config, tenant=args.tenant)

    recorded = run_judge_pass_sync(
        store,
        run_ids=target_runs,
        metric_name=args.metric,
        rubric=args.rubric,
        evaluator=evaluator,
        judge_spec=judge_spec,
        catalog=catalog,
        runs_root=args.runs,
        actor=args.actor,
        scale_min=args.scale_min,
        scale_max=args.scale_max,
    )
    print(json.dumps({"metric": args.metric, "count": len(recorded), "assessments": recorded}, indent=2))
    return 0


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
        "--project",
        help="the cataloged project URI (project://org/team/env/name) this run belongs to",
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
    sw.add_argument("--project", help="the cataloged project URI (project://org/team/env/name) this sweep belongs to")
    sw.add_argument("--app", help="the cataloged application URI this sweep belongs to")
    sw.add_argument(
        "--no-skip-existing",
        action="store_true",
        help="execute every cell even when a matching completed run exists in the store",
    )
    sw.set_defaults(fn=cmd_sweep)
    jd = sub.add_parser("judge", help="score completed runs with a deterministic rule or LLM judge")
    jd.add_argument("run_ids", nargs="*", metavar="RUN", help="target run IDs to evaluate")
    jd.add_argument("--experiment", metavar="URI", help="evaluate all completed runs of this experiment URI")
    jd.add_argument("--metric", required=True, help="assessment metric name, such as accuracy or grounded")
    jd.add_argument("--rubric", default="", help="grading rubric text recorded in assessment metadata")
    mode_grp = jd.add_mutually_exclusive_group(required=True)
    mode_grp.add_argument("--contains", help="deterministic case-insensitive substring check")
    mode_grp.add_argument("--regex", help="deterministic regular-expression check")
    mode_grp.add_argument("--model", help="LLM judge model identifier, such as openai/gpt-4o-mini")
    jd.add_argument("--backend", default="litellm", help="agent backend for --model judges (default litellm)")
    jd.add_argument("--instructions", help="optional system instructions for --model judges")
    jd.add_argument("--mock-response", help="optional mock response for offline --model judge testing")
    jd.add_argument("--config", help="the provcat configuration for --model judges")
    jd.add_argument("--tenant", help="the provcat tenant for --model judges")
    jd.add_argument("--actor", default="judge@local", help="actor recorded on judge runs and assessments")
    jd.add_argument("--scale-min", type=float, default=0.0, help="lower bound of numeric score scale (default 0.0)")
    jd.add_argument("--scale-max", type=float, default=1.0, help="upper bound of numeric score scale (default 1.0)")
    jd.set_defaults(fn=cmd_judge)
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
