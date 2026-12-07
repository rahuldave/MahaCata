"""prove: list, show, query, evaluate and verify the evidence of runs.

prove reads and checks immutable runs written by provrun. Commands that write
record companion evaluation rows (`prove assess`, `prove pairwise`) or copy a
sealed run to MLflow (`prove mlflow`), leaving run evidence untouched.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

from .checks import read_events, verify_run
from .errors import EvidenceError, ProveviError, RunNotFound
from .events import EvidenceEvent
from .runs import default_runs_root, find_run
from .store import EvidenceStore, FileStore, open_store

__all__ = ["main", "add_verify_arguments", "verify_command", "cmd_show"]


def store_of(args) -> EvidenceStore:
    """The store that --store names, opened to read, or the file store under --runs."""
    return open_store(getattr(args, "store", None), args.runs, create=False)


def run_folder(args, store: EvidenceStore) -> Path:
    """The folder of args.run: a run ID under the runs root or the path of a
    run folder, or else the folder that the store records for the run."""
    try:
        return find_run(args.run, args.runs)
    except RunNotFound:
        folder = None if isinstance(store, FileStore) else store.run_folder(str(args.run))
        if folder is not None and (folder / "evidence").is_dir():
            return folder
        raise


def _sqlite(store: EvidenceStore, what: str):
    """Require a SQLite store for queries that the file store cannot answer."""
    if isinstance(store, FileStore):
        raise ProveviError(f"the file store cannot answer {what}; give --store sqlite:///path")
    return store


def _writable_sqlite(args, what: str):
    """Open the configured SQLite store in writable mode for evaluation mutations."""
    if not getattr(args, "store", None):
        raise ProveviError(f"recording {what} requires --store sqlite:///path")
    store = open_store(args.store, args.runs, create=True)
    if isinstance(store, FileStore):
        raise ProveviError(f"the file store cannot store {what}; give --store sqlite:///path")
    return store


def cmd_runs(args) -> int:
    """List runs in the store, optionally filtered by input, experiment, app, or agent."""
    store = store_of(args)
    if sum(bool(x) for x in (args.reading, args.experiment, args.app, args.agent)) > 1:
        raise ProveviError("give one of --reading, --experiment, --app and --agent")
    if args.reading:
        runs = _sqlite(store, "which runs read a URI").runs_reading(args.reading)
    elif args.experiment:
        runs = _sqlite(store, "which runs belong to an experiment").runs_of_experiment(args.experiment)
    elif args.app:
        runs = _sqlite(store, "which runs belong to an app").runs_of_app(args.app)
    elif args.agent:
        runs = _sqlite(store, "which runs are of an agent").runs_of_agent(args.agent)
    else:
        runs = store.list_runs()
    for run_id in runs:
        print(run_id)
    return 0


def cmd_experiments(args) -> int:
    """List the experiments recorded in the store, optionally filtered by app or type."""
    rows = _sqlite(store_of(args), "which experiments there are").experiments(app=args.app, exp_type=args.type)
    for e in rows:
        tags = []
        if e.get("app"):
            tags.append(f"app={e['app']}")
        if e.get("type"):
            tags.append(f"type={e['type']}")
        extra = f"  [{', '.join(tags)}]" if tags else ""
        print(f"{e['uri']}  {_count(e['versions'], 'version')}, {_count(e['runs'], 'run')}{extra}")
    return 0


def cmd_experiment(args) -> int:
    """Show the versions and runs of one experiment."""
    e = _sqlite(store_of(args), "what an experiment holds").experiment(args.experiment)
    if e is None:
        raise ProveviError(f"no run in the store names the experiment {args.experiment}")
    print(f"{e['uri']}  first named by {e['first_run']}")
    for v in e["versions"]:
        print(f"  {v['pin']}  sha256 {v['sha256'][:12]}  {_count(len(v['runs']), 'run')}")
        for run_id in v["runs"]:
            print(f"    {run_id}")
    if args.config:
        from provcat import Catalog

        from .experiments import read_experiment

        now_ = read_experiment(Catalog.open(args.config, tenant=args.tenant), e["uri"])
        print(f"  newest version in the catalog: {now_.pin}")
        print("    " + now_.experiment.to_bytes().decode().rstrip().replace("\n", "\n    "))
    return 0


def cmd_agents(args) -> int:
    """List the agent classes recorded in the store."""
    for a in _sqlite(store_of(args), "which agents there are").agents():
        print(f"{a['id']}  {_count(a['versions'], 'version')}, {_count(a['runs'], 'run')}")
    return 0


def cmd_agent(args) -> int:
    """Show the versions and runs of one agent class."""
    a = _sqlite(store_of(args), "what an agent's versions are").agent(args.agent)
    if a is None:
        raise ProveviError(f"no run in the store is of the agent {args.agent}")
    print(f"{a['id']}  first run {a['first_run']}")
    for v in a["versions"]:
        settings = json.dumps(v["settings"], sort_keys=True, ensure_ascii=False)
        print(f"  version {v['spec_sha256'][:12]}  {_count(len(v['runs']), 'run')}  {settings}")
        for run_id in v["runs"]:
            print(f"    {run_id}")
    return 0


def _count(n: int, what: str) -> str:
    """Format a singular or plural count label."""
    return f"{n} {what}" + ("" if n == 1 else "s")


def cmd_access(args) -> int:
    """Print the access grants and refusals of a run."""
    store = _sqlite(store_of(args), "the grants and refusals of a run")
    if store.run(args.run) is None:
        raise RunNotFound(f"no run {args.run!r} in the store")
    for a in store.access(args.run):
        print(f"{a['seq']:4} {a['decision']:8} {a['mode'] or '':18} {a['uri']}  {a['reason'] or ''}")
    return 0


def cmd_show(
    args: argparse.Namespace,  # The parsed arguments: `run`, `runs` and `store`
) -> int:  # The exit code: 0
    """Print the events of a run, one line each, as ``prove show`` and ``provr show`` do.

    The events come from the store when it holds the run, else from the run folder."""
    for e in _events(args):
        refs = " ".join(e.refs)
        data = json.dumps(e.data, ensure_ascii=False, default=str)
        print(f"{e.seq:4} {e.time} {e.type:24} {e.component:24} {refs} {data}")
    return 0


def _events(args) -> list[EvidenceEvent]:
    """The events of args.run, from the store if it holds the run, else from its folder."""
    store = store_of(args)
    if isinstance(store, FileStore) or store.run(str(args.run)) is None:
        return read_events(run_folder(args, store) / "evidence")
    events = []
    for n, line in enumerate(store.read_run(str(args.run)).lines()):
        try:
            events.append(EvidenceEvent.from_line(line))
        except (ValueError, TypeError) as e:
            raise EvidenceError(f"line {n}: not an event: {e}") from e
    return events


def cmd_policy(args) -> int:
    """Load a telemetry policy file, print its summary, and check installed library versions."""
    from .telemetry import TelemetryPolicy

    policy = TelemetryPolicy.load(args.file)
    print(f"{policy.source}: sha256 {policy.digest()}")
    for name, lib in sorted(policy.libraries.items()):
        print(f"  library {name} {lib.versions} feeds {', '.join(lib.telemetry) or 'nothing'}")
    for name, d in sorted(policy.destinations.items()):
        print(f"  destination {name} ({d.kind}) receives {d.receives}" + (f" at {d.endpoint}" if d.endpoint else ""))
    print(f"  hosts: {', '.join(policy.hosts) or 'none'}")
    problems = policy.check_installed()
    for p in problems:
        print(f"prove: {p}", file=sys.stderr)
    return 1 if problems else 0


def cmd_telemetry(args) -> int:
    """Print telemetry blocks and problems recorded for a run."""
    from .telemetry import BLOCKED, PROBLEM

    found = [e for e in _events(args) if e.type in (BLOCKED, PROBLEM)]
    for e in found:
        if e.type == BLOCKED:
            lib = e.data.get("library") or ""
            line = f"blocked {e.data.get('path', '')} {lib}  {e.data.get('detail', '')}"
        else:
            line = f"problem {e.data.get('problem', '')}"
        print(f"{e.seq:4} {e.time} {line}".rstrip())
    if not found:
        print(f"{args.run}: no blocked attempts and no problems")
    return 0


#: The variable that names the telemetry policy, as provrun reads it.
POLICY_ENV = "PROVRUN_TELEMETRY_POLICY"


def _policy(path: str | None):
    """Load the telemetry policy from a path or environment variable, or return deny_all."""
    from .telemetry import TelemetryPolicy

    path = path or os.environ.get(POLICY_ENV)
    return TelemetryPolicy.load(path) if path else TelemetryPolicy.deny_all()


def cmd_mlflow(args) -> int:
    """Copy a sealed run into MLflow under the telemetry policy."""
    from .mlflow_copy import copy_run

    # MLflow sets its logger's level as it is imported, from this variable;
    # without it, MLflow logs a note to the terminal as it makes its tables.
    os.environ.setdefault("MLFLOW_LOGGING_LEVEL", "WARNING")
    store = store_of(args)
    folder = None
    if isinstance(store, FileStore):
        folder = run_folder(args, store) / "evidence"
    c = copy_run(store, str(args.run), _policy(args.policy), folder=folder)
    print(f"{c.run_id}: copied to MLflow at {c.tracking_uri}, destination {c.destination}, level {c.level}")
    print(
        f"  experiment {c.experiment_id}, MLflow run {c.mlflow_run_id}, "
        + (f"trace {c.trace_id} with {c.spans} spans" if c.trace_id else "no trace: the run recorded no spans")
    )
    for old in c.replaced:
        print(f"  deleted the earlier copy, MLflow run {old}")
    return 0


def cmd_ui(args) -> int:
    """Launch the local MLflow viewer against a SQLite evidence store."""
    import shutil
    import subprocess

    from .mlflow_copy import ui_command

    store = store_of(args)
    if isinstance(store, FileStore):
        raise ProveviError("prove ui opens the store's own file; give --store sqlite:///path")
    command, env = ui_command(store.path, args.port)
    if shutil.which(command[0]) is None:
        raise ProveviError("prove ui needs MLflow; install provevi[mlflow]")
    print(f"MLflow's viewer on {store.path}: http://127.0.0.1:{args.port}", flush=True)
    return subprocess.call(command, env=env)


def cmd_assess_add(args) -> int:
    """Record one assessment on a run or span in the SQLite evidence store."""
    from .evals import parse_assessment_value

    store = _writable_sqlite(args, "assessments")
    metadata: dict[str, object] = {}
    if args.scale_min is not None:
        metadata["scale_min"] = args.scale_min
    if args.scale_max is not None:
        metadata["scale_max"] = args.scale_max
    if args.rubric:
        metadata["rubric"] = args.rubric
    row = store.record_assessment(
        target_kind=args.target_kind,
        target_id=args.target_id,
        name=args.name,
        value=parse_assessment_value(args.value),
        rationale=args.rationale,
        source=args.source,
        created_by=args.created_by,
        metadata=metadata or None,
    )
    if args.json:
        print(json.dumps(row, indent=2))
    else:
        print(f"{row['id']}  {row['target_kind']}:{row['target_id']}  {row['name']}={row['value']}  [{row['source']}]")
    return 0


def cmd_assess_list(args) -> int:
    """List recorded assessments from the SQLite evidence store."""
    store = _sqlite(store_of(args), "assessments")
    rows = store.assessments(
        run_id=args.run,
        target_kind=args.target_kind,
        target_id=args.target_id,
        name=args.name,
        source=args.source,
        experiment=args.experiment,
    )
    if args.json:
        print(json.dumps(rows, indent=2))
        return 0
    for r in rows:
        who = r.get("created_by") or "-"
        print(f"{r['id']}  {r['target_kind']}:{r['target_id']}  {r['name']}={r['value']}  [{r['source']} by {who}]")
    return 0


def cmd_assess_delete(args) -> int:
    """Delete one assessment by ID from the SQLite evidence store."""
    store = _writable_sqlite(args, "assessments")
    deleted = store.delete_assessment(args.id)
    if not deleted:
        raise ProveviError(f"no assessment {args.id!r} in the store")
    if args.json:
        print(json.dumps({"deleted": True, "id": args.id}, indent=2))
    else:
        print(f"deleted {args.id}")
    return 0


def cmd_pairwise_add(args) -> int:
    """Record one blind pairwise A/B vote between two runs."""
    store = _writable_sqlite(args, "pairwise votes")
    row = store.record_pairwise(
        run_a=args.run_a,
        run_b=args.run_b,
        winner=args.winner,
        experiment=args.experiment,
        question_key=args.question,
        rationale=args.rationale,
        created_by=args.created_by,
    )
    if args.json:
        print(json.dumps(row, indent=2))
    else:
        print(f"{row['id']}  {row['run_a']} vs {row['run_b']}  winner={row['winner']}")
    return 0


def cmd_pairwise_list(args) -> int:
    """List recorded pairwise A/B votes from the SQLite evidence store."""
    store = _sqlite(store_of(args), "pairwise votes")
    rows = store.pairwise_votes(experiment=args.experiment, question_key=args.question, run_id=args.run)
    if args.json:
        print(json.dumps(rows, indent=2))
        return 0
    for r in rows:
        q = f"  q={r['question_key']}" if r.get("question_key") else ""
        print(f"{r['id']}  {r['run_a']} vs {r['run_b']}  winner={r['winner']}{q}")
    return 0


def cmd_elo(args) -> int:
    """Compute and print chronological Elo ratings from pairwise votes."""
    store = _sqlite(store_of(args), "Elo ratings")
    rows = store.elo_ratings(experiment=args.experiment, group_by=args.group_by)
    if args.json:
        print(json.dumps(rows, indent=2))
        return 0
    for idx, r in enumerate(rows, start=1):
        print(
            f"{idx:2}. {r['player']:36}  rating={r['rating']:7.1f}  "
            f"matches={r['matches']} ({r['wins']}W/{r['losses']}L/{r['ties']}T/{r['both_bad']}BB)"
        )
    return 0


def cmd_summary(args) -> int:
    """Compute and print aggregated run cost, token, latency and agreement summary."""
    store = _sqlite(store_of(args), "run summaries")
    summ = store.summary(
        org=args.org,
        domain=args.domain,
        env=args.env,
        app=args.app,
        experiment=args.experiment,
        actor=args.actor,
    )
    if args.json:
        print(json.dumps(summ, indent=2))
        return 0
    tok = summ["tokens"]
    cost = summ["cost"]
    lat = summ["latency_ms"]
    print(f"runs: {summ['total_runs']}  statuses: {summ['status_counts']}")
    print(
        f"tokens: in={tok['input_tokens']} out={tok['output_tokens']} "
        f"cached={tok['cached_tokens']} reasoning={tok['reasoning_tokens']}"
    )
    print(f"cost: ${cost['total_cost_usd']:.6f}  cache_saved=${cost['saved_cache_cost_usd']:.6f}")
    print(f"latency_ms: count={lat['count']} p50={lat['p50']} p95={lat['p95']}")
    for g in summ["by_group"]:
        print(
            f"  group {g['agent_id']} ({g['model']}): runs={g['runs']} cost=${g['cost_usd']:.6f} scores={g['scores']}"
        )
    for metric, agr in sorted(summ["agreement"].items()):
        print(f"  agreement {metric}: kappa={agr['kappa']} (n={agr['n']})")
    return 0


def verify_command(
    args: argparse.Namespace,  # The parsed arguments that `add_verify_arguments` adds, with `runs` and `store`
    prog: str,  # The program's name, which starts each problem printed to stderr
    folder: Path | None = None,  # The run folder, when the caller found it already; `None` to find `args.run`
) -> int:  # The exit code: 0 when the run verifies, 1 when it does not
    """Run the verify command of prove and of provr.

    It checks the run with ``verify_run``, prints each problem to stderr, and prints a summary when the run
    verifies."""
    store = store_of(args)
    folder = folder if folder is not None else run_folder(args, store)

    def open_catalog():
        """Open the configured provcat catalog."""
        from provcat import Catalog

        return Catalog.open(args.config, tenant=args.tenant)

    check = verify_run(
        folder, catalog=open_catalog, bundle=args.bundle, require_bundle=args.require_bundle, store=store
    )
    for p in check.problems:
        print(f"{prog}: {p}", file=sys.stderr)
    if check.ok:
        print(
            f"{check.run_id}: the evidence and the outputs verify"
            + (", and match the committed bundle" if check.pinned else "; no committed bundle to compare with")
            + (f"; its experiment matches {check.experiment}" if check.experiment else "")
        )
    return 0 if check.ok else 1


def add_verify_arguments(
    v: argparse.ArgumentParser,  # The parser of a verify command
) -> None:  # Adds the arguments to v
    """Add the run, --config, --tenant, --bundle and --require-bundle arguments of the verify command."""
    v.add_argument("run", help="a run ID under the runs root, or the path of a run folder")
    v.add_argument("--config", help="the provcat configuration, to read the committed bundle and the experiment")
    v.add_argument("--tenant", help="the provcat tenant")
    v.add_argument(
        "--bundle",
        help="the pinned URI of the committed bundle, taken from outside the run folder; used instead of bundle.json",
    )
    v.add_argument("--require-bundle", action="store_true", help="fail if there is no committed bundle to compare with")


def main(
    argv: list[str] | None = None,  # The arguments, without the program's name; `None` for `sys.argv`
) -> int:  # Exit code: 0 on success, 1 on check or error, 2 on EvidenceError, or UI exit code
    """Run the prove command line.

    Returns 0 on success, 1 when verify or policy finds problems or on a provevi or provcat error, 2 for an
    EvidenceError, and the MLflow exit code for ui. Bad arguments raise SystemExit with 2 from argparse."""
    ap = argparse.ArgumentParser(prog="prove", description=__doc__.splitlines()[0])
    ap.add_argument("--runs", type=Path, default=default_runs_root(), help="the runs root")
    ap.add_argument("--store", help="the evidence store: file (the default) or sqlite:///path")
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser(
        "runs", help="list the runs in the store, or those that read a URI, name an experiment or are of an agent"
    )
    r.add_argument("--reading", metavar="URI", help="only the runs that staged this URI as an input")
    r.add_argument(
        "--experiment",
        metavar="URI",
        help="only the runs that named this experiment, such as "
        "experiment://acme/risk/dev/credit/q, or one pinned version",
    )
    r.add_argument(
        "--project",
        "--app",
        dest="app",
        metavar="URI",
        help="only the runs of this project or application, such as project://acme/risk/prod/bot",
    )
    r.add_argument("--agent", metavar="NAME", help="only the runs of this agent class, such as acme/demo/dev/q")
    r.set_defaults(fn=cmd_runs)
    exps = sub.add_parser("experiments", help="list the experiments that runs named")
    exps.add_argument(
        "--project",
        "--app",
        dest="app",
        metavar="URI",
        help="only experiments belonging to this project URI",
    )
    exps.add_argument("--type", metavar="TAG", help="only experiments with this compatibility type tag")
    exps.set_defaults(fn=cmd_experiments)
    x = sub.add_parser("experiment", help="show an experiment's versions and their runs")
    xs = x.add_subparsers(dest="what", required=True)
    xshow = xs.add_parser("show", help="show an experiment's versions and their runs")
    xshow.add_argument("experiment", help="its URI, such as experiment://acme/risk/dev/credit/q")
    xshow.add_argument("--config", help="the provcat configuration, to also print the newest version in the catalog")
    xshow.add_argument("--tenant", help="the provcat tenant")
    xshow.set_defaults(fn=cmd_experiment)
    sub.add_parser("agents", help="list the agent classes of the runs").set_defaults(fn=cmd_agents)
    g = sub.add_parser("agent", help="show an agent class's versions and their runs")
    gs = g.add_subparsers(dest="what", required=True)
    gshow = gs.add_parser("show", help="show an agent class's versions and their runs")
    gshow.add_argument("agent", help="its name, such as acme/demo/dev/q")
    gshow.set_defaults(fn=cmd_agent)
    a = sub.add_parser("access", help="print the grants and refusals of a run")
    a.add_argument("run")
    a.set_defaults(fn=cmd_access)
    s = sub.add_parser("show", help="print the events of a run")
    s.add_argument("run")
    s.set_defaults(fn=cmd_show)
    t = sub.add_parser(
        "telemetry", help="print what the telemetry policy blocked in a run, and the problems the run found"
    )
    t.add_argument("run")
    t.set_defaults(fn=cmd_telemetry)
    p = sub.add_parser("policy", help="check a telemetry policy file, and the installed versions of its libraries")
    p.add_argument("file")
    p.set_defaults(fn=cmd_policy)
    m = sub.add_parser(
        "mlflow",
        help="copy a sealed run into MLflow, at the place that MLFLOW_TRACKING_URI names "
        "and the telemetry policy approves",
    )
    m.add_argument("run")
    m.add_argument(
        "--policy",
        help=f"the telemetry policy file; the default is the file that {POLICY_ENV} names, "
        "else a policy that approves nothing",
    )
    m.set_defaults(fn=cmd_mlflow)
    u = sub.add_parser("ui", help="open MLflow's viewer on the store's own file, on this machine only")
    u.add_argument("--port", type=int, default=5000, help="the port, on 127.0.0.1 (default 5000)")
    u.set_defaults(fn=cmd_ui)
    v = sub.add_parser("verify", help="check the evidence, the outputs and the committed bundle of a run")
    add_verify_arguments(v)
    v.set_defaults(fn=lambda a: verify_command(a, "prove"))
    asmt = sub.add_parser("assess", help="record, list or delete assessments on runs and spans")
    asmt_sub = asmt.add_subparsers(dest="what", required=True)
    asmt_add = asmt_sub.add_parser("add", help="record one assessment in the SQLite store")
    asmt_add.add_argument("target_id", help="run ID or span ID being assessed")
    asmt_add.add_argument("--name", required=True, help="metric or rubric name, such as accuracy")
    asmt_add.add_argument("--value", required=True, help="score, boolean or label value")
    asmt_add.add_argument("--target-kind", choices=["run", "span"], default="run", help="target kind (default run)")
    asmt_add.add_argument("--rationale", help="optional rationale for this score")
    asmt_add.add_argument("--source", choices=["human", "judge", "code", "imported"], default="human")
    asmt_add.add_argument("--created-by", help="reviewer or evaluator identity")
    asmt_add.add_argument("--scale-min", type=float, help="optional numeric scale minimum")
    asmt_add.add_argument("--scale-max", type=float, help="optional numeric scale maximum")
    asmt_add.add_argument("--rubric", help="optional rubric description stored in assessment metadata")
    asmt_add.add_argument("--json", action="store_true", help="print JSON output")
    asmt_add.set_defaults(fn=cmd_assess_add)
    asmt_list = asmt_sub.add_parser("list", help="list recorded assessments")
    asmt_list.add_argument("--run", help="filter by run ID (includes its spans)")
    asmt_list.add_argument("--target-kind", choices=["run", "span"], help="filter by target kind")
    asmt_list.add_argument("--target-id", help="filter by exact target ID")
    asmt_list.add_argument("--name", help="filter by metric name")
    asmt_list.add_argument("--source", choices=["human", "judge", "code", "imported"], help="filter by source")
    asmt_list.add_argument("--experiment", metavar="URI", help="filter by experiment URI")
    asmt_list.add_argument("--json", action="store_true", help="print JSON output")
    asmt_list.set_defaults(fn=cmd_assess_list)
    asmt_del = asmt_sub.add_parser("delete", help="delete one assessment by ID")
    asmt_del.add_argument("id", help="assessment ID to remove")
    asmt_del.add_argument("--json", action="store_true", help="print JSON output")
    asmt_del.set_defaults(fn=cmd_assess_delete)
    pw = sub.add_parser("pairwise", help="record or list blind pairwise A/B votes")
    pw_sub = pw.add_subparsers(dest="what", required=True)
    pw_add = pw_sub.add_parser("add", help="record one pairwise vote between two runs")
    pw_add.add_argument("run_a", help="first candidate run ID")
    pw_add.add_argument("run_b", help="second candidate run ID")
    pw_add.add_argument("--winner", required=True, choices=["a", "b", "tie", "both_bad"], help="vote outcome")
    pw_add.add_argument("--experiment", metavar="URI", help="optional experiment URI")
    pw_add.add_argument("--question", required=True, help="question key shared by both candidate runs")
    pw_add.add_argument("--rationale", help="optional vote rationale")
    pw_add.add_argument("--created-by", help="voter identity")
    pw_add.add_argument("--json", action="store_true", help="print JSON output")
    pw_add.set_defaults(fn=cmd_pairwise_add)
    pw_list = pw_sub.add_parser("list", help="list pairwise votes")
    pw_list.add_argument("--experiment", metavar="URI", help="filter by experiment URI")
    pw_list.add_argument("--question", help="filter by question key")
    pw_list.add_argument("--run", help="filter to votes involving this run ID")
    pw_list.add_argument("--json", action="store_true", help="print JSON output")
    pw_list.set_defaults(fn=cmd_pairwise_list)
    el = sub.add_parser("elo", help="rank agents, models or runs by Elo rating from pairwise votes")
    el.add_argument("--experiment", metavar="URI", help="filter votes by experiment URI")
    el.add_argument("--group-by", choices=["agent", "model", "run"], default="agent", help="rating grouping")
    el.add_argument("--json", action="store_true", help="print JSON output")
    el.set_defaults(fn=cmd_elo)
    sm = sub.add_parser("summary", help="summarize run counts, tokens, USD cost, latency and agreement")
    sm.add_argument("--org", help="filter by organization")
    sm.add_argument("--domain", help="filter by domain")
    sm.add_argument("--env", help="filter by environment")
    sm.add_argument("--project", "--app", dest="app", metavar="URI", help="filter by project or application URI")
    sm.add_argument("--experiment", metavar="URI", help="filter by experiment URI")
    sm.add_argument("--actor", help="filter by actor")
    sm.add_argument("--json", action="store_true", help="print JSON output")
    sm.set_defaults(fn=cmd_summary)
    args = ap.parse_args(argv)
    from provcat import ProvcatError

    try:
        return args.fn(args)
    except EvidenceError as e:
        print(f"prove: {e}", file=sys.stderr)
        return 2
    except (ProveviError, ProvcatError) as e:
        print(f"prove: {e}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
