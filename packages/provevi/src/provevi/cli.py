"""prove: list, show, query, evaluate and verify the evidence of runs.

prove reads and checks immutable runs written by provrun. Commands that write
record companion evaluation rows (`prove assess`, `prove pairwise`), manage
projects, apps, profiles, experiments, answers and saved filters, or copy
sealed runs to MLflow (`prove mlflow`), leaving run evidence untouched.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
from pathlib import Path
from typing import Any

from ._cli_ops import (
    clamp_mlflow_policy,
    cmd_agent_diff,
    cmd_answer_promote,
    cmd_app_delete,
    cmd_app_list,
    cmd_app_show,
    cmd_app_write,
    cmd_experiment_compare,
    cmd_experiment_diff,
    cmd_experiment_write,
    cmd_filter_delete,
    cmd_filter_list,
    cmd_filter_save,
    cmd_leaderboard,
    cmd_outputs,
    cmd_payloads,
    cmd_profile_list,
    cmd_profile_resolve,
    cmd_profile_show,
    cmd_profile_write,
    cmd_progression,
    cmd_project_delete,
    cmd_project_list,
    cmd_project_show,
    cmd_project_write,
    cmd_replay,
    cmd_trace,
    discover_manifest_folders,
    extract_question_keys,
    mlflow_copy_batch,
    open_cli_catalog,
    run_model_of,
)
from .checks import read_events, verify_run
from .errors import EvidenceError, ProveviError, RunNotFound
from .events import EvidenceEvent
from .experiments import KINDS as EXPERIMENT_KINDS
from .projects import PROJECT_KINDS
from .runs import default_runs_root, find_run
from .apps import APP_STATUSES
from .store import EvidenceStore, QueryableEvidenceStore, open_store, resolve_store_uri
from .telemetry import LEVELS

__all__ = ["main", "add_verify_arguments", "verify_command", "cmd_show"]


def store_of(args) -> EvidenceStore:
    """The store that --store or env fallbacks name, opened to read, or the file store under --runs."""
    return open_store(resolve_store_uri(getattr(args, "store", None)), args.runs, create=False)


def run_folder(args, store: EvidenceStore) -> Path:
    """The folder of args.run: a run ID under the runs root or the path of a
    run folder, or else the folder that the store records for the run."""
    try:
        return find_run(args.run, args.runs)
    except RunNotFound:
        folder = store.run_folder(str(args.run)) if isinstance(store, QueryableEvidenceStore) else None
        if folder is not None and (folder / "evidence").is_dir():
            return folder
        raise


def _sqlite(store: EvidenceStore, what: str) -> QueryableEvidenceStore:
    """Require a queryable evidence store for queries that the file store cannot answer."""
    if not isinstance(store, QueryableEvidenceStore):
        raise ProveviError(f"the file store cannot answer {what}; give --store sqlite:///path")
    return store


def _writable_sqlite(args, what: str) -> QueryableEvidenceStore:
    """Open the configured queryable evidence store in writable mode for evaluation mutations."""
    uri = resolve_store_uri(getattr(args, "store", None))
    if not uri:
        raise ProveviError(f"recording {what} requires --store sqlite:///path")
    store = open_store(uri, args.runs, create=True)
    if not isinstance(store, QueryableEvidenceStore):
        raise ProveviError(f"the file store cannot store {what}; give --store sqlite:///path")
    return store


def _add_store_override(parser: argparse.ArgumentParser) -> None:
    """Allow ``--store`` after a subcommand without clobbering a top-level ``--store``."""
    parser.add_argument(
        "--store",
        default=argparse.SUPPRESS,
        help="the evidence store: file or sqlite:///path (overrides PROVEVI_STORE)",
    )


def cmd_runs(args) -> int:
    """List runs in the store with optional combinable multi-axis filters."""
    store = store_of(args)
    if args.limit is not None and args.limit < 1:
        raise ProveviError("--limit must be at least 1")

    has_filters = any(
        (
            args.reading,
            args.experiment,
            args.project,
            args.app,
            args.agent,
            args.status,
            args.question,
            args.model,
        )
    )
    if not has_filters:
        runs = store.list_runs()
        if args.limit is not None:
            runs = runs[: args.limit]
        if args.json:
            if not isinstance(store, QueryableEvidenceStore):
                print(json.dumps([{"run_id": rid} for rid in runs], indent=2))
            else:
                out_rows: list[dict[str, Any]] = []
                for rid in runs:
                    row = store.run(rid)
                    if row is not None:
                        out_rows.append(
                            {
                                "run_id": rid,
                                "status": row.get("status"),
                                "agent_id": row.get("agent_id"),
                                "experiment_id": row.get("experiment_id"),
                                "project_uri": row.get("project_uri"),
                                "app_uri": row.get("app_uri"),
                                "model": run_model_of(store, rid, row),
                                "started_at": row.get("started_at"),
                                "ended_at": row.get("ended_at"),
                            }
                        )
                print(json.dumps(out_rows, indent=2))
            return 0
        for run_id in runs:
            print(run_id)
        return 0

    sq = _sqlite(store, "filtering runs")
    candidate_sets: list[set[str]] = []
    if args.reading:
        candidate_sets.append(set(sq.runs_reading(args.reading)))
    if args.experiment:
        candidate_sets.append(set(sq.runs_of_experiment(args.experiment)))
    if args.project:
        if args.project.startswith("project://"):
            candidate_sets.append(set(sq.runs_of_project(args.project)))
        else:
            candidate_sets.append(set(sq.runs_of_app(args.project)))
    if args.app:
        if args.app.startswith("project://"):
            candidate_sets.append(set(sq.runs_of_project(args.app)))
        else:
            candidate_sets.append(set(sq.runs_of_app(args.app)))
    if args.agent:
        candidate_sets.append(set(sq.runs_of_agent(args.agent)))

    if candidate_sets:
        candidates = sorted(set.intersection(*candidate_sets))
    else:
        candidates = sq.list_runs()

    matched_ids: list[str] = []
    matched_rows: list[dict[str, Any]] = []
    for rid in candidates:
        row = sq.run(rid)
        if row is None:
            continue
        if args.status and row.get("status") != args.status:
            continue
        model_val = run_model_of(sq, rid, row)
        if args.model and model_val != args.model:
            continue
        if args.question:
            qkeys = extract_question_keys(sq, rid, row)
            if args.question not in qkeys:
                continue
        matched_ids.append(rid)
        if args.json:
            matched_rows.append(
                {
                    "run_id": rid,
                    "status": row.get("status"),
                    "agent_id": row.get("agent_id"),
                    "experiment_id": row.get("experiment_id"),
                    "project_uri": row.get("project_uri"),
                    "app_uri": row.get("app_uri"),
                    "model": model_val,
                    "started_at": row.get("started_at"),
                    "ended_at": row.get("ended_at"),
                }
            )
        if args.limit is not None and len(matched_ids) >= args.limit:
            break

    if args.json:
        print(json.dumps(matched_rows, indent=2))
        return 0
    for run_id in matched_ids:
        print(run_id)
    return 0


def cmd_experiments(args) -> int:
    """List experiments from SQLite, optionally merged with zero-run catalog experiments."""
    store = store_of(args)
    if args.config:
        rows = store.experiments(app=args.app, exp_type=args.type) if isinstance(store, QueryableEvidenceStore) else []
        by_uri: dict[str, dict[str, Any]] = {r["uri"]: dict(r) for r in rows}
        cat = open_cli_catalog(args.config, args.tenant, writable=False, node_cache=getattr(args, "node_cache", None))
        from provcat import ProvcatError

        from .experiments import read_experiment

        canon_app_filter = args.app.split("?", 1)[0].rstrip("/") if args.app else None
        for folder_uri in discover_manifest_folders(cat, "experiment", "experiment.yaml"):
            if folder_uri in by_uri:
                continue
            try:
                pinned = read_experiment(cat, folder_uri)
                exp_owner = pinned.experiment.project
                exp_type = pinned.experiment.type
                versions = 1
            except (ProveviError, ProvcatError):
                exp_owner = None
                exp_type = None
                versions = 0
            if canon_app_filter and exp_owner != canon_app_filter:
                continue
            if args.type and exp_type != args.type:
                continue
            by_uri[folder_uri] = {
                "id": folder_uri.removeprefix("experiment://"),
                "uri": folder_uri,
                "project": exp_owner,
                "app": exp_owner,
                "type": exp_type,
                "first_run": None,
                "created_at": None,
                "versions": versions,
                "runs": 0,
            }
        merged = [by_uri[k] for k in sorted(by_uri)]
    else:
        merged = _sqlite(store, "which experiments there are").experiments(app=args.app, exp_type=args.type)

    if args.json:
        print(json.dumps(merged, indent=2))
        return 0
    for e in merged:
        tags = []
        if e.get("project") or e.get("app"):
            tags.append(f"project={e.get('project') or e['app']}")
        if e.get("type"):
            tags.append(f"type={e['type']}")
        extra = f"  [{', '.join(tags)}]" if tags else ""
        print(f"{e['uri']}  {_count(e['versions'], 'version')}, {_count(e['runs'], 'run')}{extra}")
    return 0


def cmd_experiment(args) -> int:
    """Show the versions and runs of one experiment, falling back to the catalog when ``--config`` is given."""
    store = store_of(args)
    if not isinstance(store, QueryableEvidenceStore):
        if not args.config:
            _sqlite(store, "what an experiment holds")
        e = None
    else:
        e = store.experiment(args.experiment)

    now_ = None
    if args.config:
        from .experiments import read_experiment

        cat = open_cli_catalog(args.config, args.tenant, writable=False, node_cache=getattr(args, "node_cache", None))
        target_uri = e["uri"] if e is not None else args.experiment
        now_ = read_experiment(cat, target_uri)

    if e is None:
        if now_ is None:
            raise ProveviError(f"no run in the store names the experiment {args.experiment}")
        if args.json:
            print(
                json.dumps(
                    {
                        "uri": now_.uri,
                        "runs": 0,
                        "versions": [],
                        "catalog": {
                            "pin": now_.pin,
                            "sha256": now_.sha256,
                            "experiment": now_.experiment.to_dict(),
                        },
                    },
                    indent=2,
                )
            )
            return 0
        print(f"{now_.uri}  0 runs")
        print(f"  newest version in the catalog: {now_.pin}")
        print("    " + now_.experiment.to_bytes().decode().rstrip().replace("\n", "\n    "))
        return 0

    if args.json:
        out: dict[str, Any] = dict(e)
        if now_ is not None:
            out["catalog"] = {
                "pin": now_.pin,
                "sha256": now_.sha256,
                "experiment": now_.experiment.to_dict(),
            }
        print(json.dumps(out, indent=2))
        return 0

    print(f"{e['uri']}  first named by {e['first_run']}")
    for v in e["versions"]:
        print(f"  {v['pin']}  sha256 {v['sha256'][:12]}  {_count(len(v['runs']), 'run')}")
        for run_id in v["runs"]:
            print(f"    {run_id}")
    if now_ is not None:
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
    if not isinstance(store, QueryableEvidenceStore) or store.run(str(args.run)) is None:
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
    """Copy one sealed run or all completed verified runs of an experiment into MLflow."""
    from .mlflow_copy import copy_run

    # MLflow sets its logger's level as it is imported, from this variable;
    # without it, MLflow logs a note to the terminal as it makes its tables.
    os.environ.setdefault("MLFLOW_LOGGING_LEVEL", "WARNING")
    has_run = bool(args.run)
    has_exp = bool(args.experiment)
    if has_run == has_exp:
        raise ProveviError("give either a RUN or --experiment URI")

    store = store_of(args)
    policy = _policy(args.policy)

    if has_exp:
        sq = _sqlite(store, "batch MLflow export by experiment")
        result = mlflow_copy_batch(sq, args.experiment, policy, requested_level=args.level)
        if args.json:
            print(json.dumps(result, indent=2))
            return 0
        for c in result["copied"]:
            print(
                f"{c['run_id']}: copied to MLflow at {c['tracking_uri']}, "
                f"destination {c['destination']}, level {c['level']}"
            )
        for sk in result["skipped"]:
            print(f"prove: skipped {sk['run_id']}: {sk['reason']}", file=sys.stderr)
        print(
            f"{args.experiment}: copied {_count(len(result['copied']), 'run')}, "
            f"skipped {_count(len(result['skipped']), 'run')}"
        )
        return 0

    effective_policy = clamp_mlflow_policy(policy, store, args.level) if args.level is not None else policy
    folder = None
    if not isinstance(store, QueryableEvidenceStore):
        folder = run_folder(args, store) / "evidence"
    c = copy_run(store, str(args.run), effective_policy, folder=folder)
    if args.json:
        print(
            json.dumps(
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
                },
                indent=2,
            )
        )
        return 0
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
    store_path = store.storage_path()
    if store_path is None:
        raise ProveviError("prove ui opens the store's own file; give --store sqlite:///path")
    command, env = ui_command(store_path, args.port)
    if shutil.which(command[0]) is None:
        raise ProveviError("prove ui needs MLflow; install provevi[mlflow]")
    print(f"MLflow's viewer on {store_path}: http://127.0.0.1:{args.port}", flush=True)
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


def _can_verify_bundle_without_folder(args: argparse.Namespace, store: EvidenceStore, run_id: str) -> bool:
    """Return True when ``verify_run`` can verify ``run_id`` directly from a catalog bundle."""
    if not getattr(args, "config", None):
        return False
    if getattr(args, "bundle", None):
        return True
    if isinstance(store, QueryableEvidenceStore):
        row = store.run(run_id)
        if isinstance(row, dict) and isinstance(row.get("pinned_bundle"), str) and row["pinned_bundle"]:
            return True
    return False


def verify_command(
    args: argparse.Namespace,  # The parsed arguments that `add_verify_arguments` adds, with `runs` and `store`
    prog: str,  # The program's name, which starts each problem printed to stderr
    folder: Path | None = None,  # The run folder, when the caller found it already; `None` to find `args.run`
) -> int:  # The exit code: 0 when the run verifies, 1 when it does not
    """Run the verify command of prove and of provr.

    It checks the run with ``verify_run``, prints each problem to stderr, and prints a summary when the run
    verifies."""
    store = store_of(args)
    run_text = str(args.run)
    is_bare_id = bool(run_text) and run_text not in (".", "..") and "/" not in run_text and "\\" not in run_text
    bundle_fallback = False

    if folder is None:
        if is_bare_id:
            try:
                folder = find_run(args.run, args.runs, ids_only=True)
            except RunNotFound:
                stored_folder = store.run_folder(run_text) if isinstance(store, QueryableEvidenceStore) else None
                if stored_folder is not None and (stored_folder / "evidence").is_dir():
                    folder = stored_folder
                elif _can_verify_bundle_without_folder(args, store, run_text):
                    bundle_fallback = True
                else:
                    folder = run_folder(args, store)
        else:
            try:
                folder = run_folder(args, store)
            except RunNotFound:
                run_name = Path(run_text).name
                if run_name not in ("", ".", "..") and _can_verify_bundle_without_folder(args, store, run_name):
                    bundle_fallback = True
                else:
                    raise

    def open_catalog():
        """Open the configured provcat catalog."""
        from provcat import Catalog, NodeBlobCache

        nc = getattr(args, "node_cache", None)
        if nc is not None:
            return Catalog.open(args.config, tenant=args.tenant, cache=NodeBlobCache(Path(nc)))
        return Catalog.open(args.config, tenant=args.tenant)

    if bundle_fallback:
        run_name = run_text if is_bare_id else Path(run_text).name
        with tempfile.TemporaryDirectory(prefix="provevi-verify-cli-") as tmp:
            check = verify_run(
                Path(tmp) / run_name,
                catalog=open_catalog,
                bundle=args.bundle,
                require_bundle=args.require_bundle,
                store=store,
            )
    else:
        assert folder is not None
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
    v.add_argument(
        "--node-cache",
        type=Path,
        default=argparse.SUPPRESS,
        help="lock-free NodeBlobCache root directory",
    )


def main(
    argv: list[str] | None = None,  # The arguments, without the program's name; `None` for `sys.argv`
) -> int:  # Exit code: 0 on success, 1 on check or error, 2 on EvidenceError, or UI exit code
    """Run the prove command line.

    Returns 0 on success, 1 when verify or policy finds problems or on a provevi or provcat error, 2 for an
    EvidenceError, and the MLflow exit code for ui. Bad arguments raise SystemExit with 2 from argparse."""
    ap = argparse.ArgumentParser(prog="prove", description=__doc__.splitlines()[0])
    ap.add_argument("--runs", type=Path, default=default_runs_root(), help="the runs root")
    ap.add_argument(
        "--store",
        default=None,
        help="the evidence store: file (the default) or sqlite:///path (falls back to PROVEVI_STORE)",
    )
    ap.add_argument(
        "--node-cache",
        type=Path,
        default=None,
        help="lock-free NodeBlobCache root directory for catalog operations",
    )
    sub = ap.add_subparsers(dest="cmd", required=True)

    # runs
    r = sub.add_parser(
        "runs",
        help="list runs in the store with optional combinable filters",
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
        metavar="URI",
        help="only the runs of this project, such as project://acme/risk/prod/bot",
    )
    r.add_argument(
        "--app",
        metavar="URI",
        help="only the runs of this user-facing app or legacy app:// project URI",
    )
    r.add_argument("--agent", metavar="NAME", help="only the runs of this agent class, such as acme/demo/dev/q")
    r.add_argument("--status", help="only runs with this status, such as completed or failed")
    r.add_argument("--question", help="only runs matching this question key or prompt")
    r.add_argument("--model", help="only runs using this model identifier")
    r.add_argument("--limit", type=int, help="maximum number of runs to return")
    r.add_argument("--json", action="store_true", help="print JSON output")
    _add_store_override(r)
    r.set_defaults(fn=cmd_runs)

    # experiments
    exps = sub.add_parser("experiments", help="list experiments recorded in the store and optionally in the catalog")
    exps.add_argument(
        "--project",
        "--app",
        dest="app",
        metavar="URI",
        help="only experiments belonging to this project URI",
    )
    exps.add_argument("--type", metavar="TAG", help="only experiments with this compatibility type tag")
    exps.add_argument("--config", help="the provcat configuration, to also discover zero-run catalog experiments")
    exps.add_argument("--tenant", help="the provcat tenant")
    exps.add_argument("--json", action="store_true", help="print JSON output")
    _add_store_override(exps)
    exps.set_defaults(fn=cmd_experiments)

    # experiment show|write|diff|compare
    x = sub.add_parser("experiment", help="show, write, diff or compare experiments")
    xs = x.add_subparsers(dest="what", required=True)
    xshow = xs.add_parser("show", help="show an experiment's versions and their runs")
    xshow.add_argument("experiment", help="its URI, such as experiment://acme/risk/dev/credit/q")
    xshow.add_argument("--config", help="the provcat configuration, to read the newest version or zero-run experiment")
    xshow.add_argument("--tenant", help="the provcat tenant")
    xshow.add_argument("--json", action="store_true", help="print JSON output")
    _add_store_override(xshow)
    xshow.set_defaults(fn=cmd_experiment)

    xwrite = xs.add_parser("write", help="write and commit an experiment.yaml manifest to provcat")
    xwrite.add_argument("uri", help="target experiment:// folder URI (no ?at= selector)")
    xwrite.add_argument("--kind", required=True, choices=list(EXPERIMENT_KINDS), help="experiment kind")
    xwrite.add_argument("--description", required=True, help="research question or description")
    xwrite.add_argument("--input", action="append", default=[], metavar="URI", help="input URI (repeatable)")
    xwrite.add_argument("--metric", action="append", default=[], metavar="NAME", help="metric name (repeatable)")
    xwrite.add_argument("--project", "--app", dest="project", metavar="URI", help="optional owning project:// URI")
    xwrite.add_argument("--type", metavar="TAG", help="optional compatibility type tag")
    xwrite.add_argument("-m", "--message", default="write experiment", help="commit message")
    xwrite.add_argument("--config", help="the provcat configuration")
    xwrite.add_argument("--tenant", help="the provcat tenant")
    xwrite.add_argument("--json", action="store_true", help="print JSON output")
    xwrite.set_defaults(fn=cmd_experiment_write)

    xdiff = xs.add_parser("diff", help="print a unified diff between two pinned experiment.yaml versions")
    xdiff.add_argument("uri", help="experiment:// folder URI")
    xdiff.add_argument("pin_a", help="first commit pin (full pinned URI, commit:<id>, or commit ID)")
    xdiff.add_argument("pin_b", help="second commit pin (full pinned URI, commit:<id>, or commit ID)")
    xdiff.add_argument("--config", help="the provcat configuration")
    xdiff.add_argument("--tenant", help="the provcat tenant")
    xdiff.add_argument("--json", action="store_true", help="print JSON output")
    xdiff.set_defaults(fn=cmd_experiment_diff)

    xcmp = xs.add_parser("compare", help="compare runs and metrics across compatible experiments")
    xcmp.add_argument("exp_a", help="first experiment URI or ID")
    xcmp.add_argument("exp_b", help="second experiment URI or ID")
    xcmp.add_argument("more", nargs="*", help="optional additional experiment URIs or IDs")
    _add_store_override(xcmp)
    xcmp.add_argument("--json", action="store_true", help="print JSON output")
    xcmp.set_defaults(fn=cmd_experiment_compare)

    # project list|show|write|delete
    proj = sub.add_parser("project", help="list, show, write or delete cataloged projects")
    proj_sub = proj.add_subparsers(dest="what", required=True)
    proj_list = proj_sub.add_parser("list", help="list cataloged projects")
    proj_list.add_argument("--config", help="the provcat configuration")
    proj_list.add_argument("--tenant", help="the provcat tenant")
    proj_list.add_argument("--prefix", metavar="URI", help="filter by whole-segment project:// prefix")
    proj_list.add_argument("--json", action="store_true", help="print JSON output")
    proj_list.set_defaults(fn=cmd_project_list)

    proj_show = proj_sub.add_parser("show", help="show one cataloged project")
    proj_show.add_argument("uri", help="project:// URI")
    proj_show.add_argument("--config", help="the provcat configuration")
    proj_show.add_argument("--tenant", help="the provcat tenant")
    proj_show.add_argument("--json", action="store_true", help="print JSON output")
    proj_show.set_defaults(fn=cmd_project_show)

    proj_write = proj_sub.add_parser("write", help="create or update one cataloged project")
    proj_write.add_argument("uri", help="project:// URI")
    proj_write.add_argument("--kind", required=True, choices=list(PROJECT_KINDS), help="project kind")
    proj_write.add_argument("--description", required=True, help="project description")
    proj_write.add_argument("--owner", help="owning team or email")
    proj_write.add_argument("--default-experiment", metavar="URI", help="baseline experiment:// URI")
    proj_write.add_argument(
        "--canary-experiment", action="append", default=[], metavar="URI", help="canary experiment:// URI (repeatable)"
    )
    proj_write.add_argument(
        "--experiment", action="append", default=[], metavar="URI", help="eval experiment:// URI (repeatable)"
    )
    proj_write.add_argument(
        "--agent", action="append", default=[], metavar="NAME", help="linked agent name (repeatable)"
    )
    proj_write.add_argument("--entrypoint", help="single-line script or run entrypoint")
    proj_write.add_argument("--supports-online", action="store_true", help="enable online execution mode")
    proj_write.add_argument("--config", help="the provcat configuration")
    proj_write.add_argument("--tenant", help="the provcat tenant")
    proj_write.add_argument("--json", action="store_true", help="print JSON output")
    proj_write.set_defaults(fn=cmd_project_write)

    proj_del = proj_sub.add_parser("delete", help="delete one cataloged project")
    proj_del.add_argument("uri", help="project:// URI to delete")
    proj_del.add_argument("--config", help="the provcat configuration")
    proj_del.add_argument("--tenant", help="the provcat tenant")
    proj_del.add_argument("--json", action="store_true", help="print JSON output")
    proj_del.set_defaults(fn=cmd_project_delete)

    # app list|show|write|delete (5-segment apps in provcat configuration)
    app_p = sub.add_parser("app", help="list, show, write or delete 5-segment user-facing apps in provcat config")
    app_sub = app_p.add_subparsers(dest="what", required=True)
    app_list = app_sub.add_parser("list", help="list user-facing apps")
    app_list.add_argument("--config", help="the provcat configuration")
    app_list.add_argument("--tenant", help="the provcat tenant")
    app_list.add_argument("--prefix", metavar="URI", help="filter by whole-segment app:// prefix")
    app_list.add_argument("--project", metavar="URI", help="filter by owning project:// URI")
    app_list.add_argument("--status", choices=list(APP_STATUSES), help="filter by lifecycle status")
    app_list.add_argument("--profile", metavar="URI", help="filter by bound profile:// URI")
    app_list.add_argument("--json", action="store_true", help="print JSON output")
    app_list.set_defaults(fn=cmd_app_list)

    app_show = app_sub.add_parser("show", help="show one user-facing app")
    app_show.add_argument("uri", help="5-segment app://org/domain/env/project/app_name URI")
    app_show.add_argument("--config", help="the provcat configuration")
    app_show.add_argument("--tenant", help="the provcat tenant")
    app_show.add_argument("--json", action="store_true", help="print JSON output")
    app_show.set_defaults(fn=cmd_app_show)

    app_write = app_sub.add_parser("write", help="create or update one user-facing app in provcat config")
    app_write.add_argument("uri", help="5-segment app://org/domain/env/project/app_name URI")
    app_write.add_argument("--config", help="the provcat configuration")
    app_write.add_argument("--tenant", help="the provcat tenant")
    app_write.add_argument("--project", metavar="URI", help="optional owning project:// URI check")
    app_write.add_argument("--name", help="display name")
    app_write.add_argument("--description", help="short description")
    app_write.add_argument("--owner", help="owning team or email")
    app_write.add_argument("--default-experiment", metavar="URI", help="default experiment:// URI inside the project")
    app_write.add_argument(
        "--canary-experiment", action="append", default=None, help="canary experiment:// URI (repeatable)"
    )
    app_write.add_argument(
        "--experiment", action="append", default=None, help="associated experiment:// URI (repeatable)"
    )
    app_write.add_argument("--profile", metavar="URI", help="bound profile:// URI")
    app_write.add_argument("--profile-pin", metavar="URI", help="pinned profile://...?at=commit:... URI")
    app_write.add_argument("--surface", action="append", default=None, help="entry UI surface (repeatable)")
    app_write.add_argument("--entrypoint", action="append", default=None, help="API/CLI entrypoint (repeatable)")
    app_write.add_argument("--status", choices=list(APP_STATUSES), help="lifecycle status")
    app_write.add_argument(
        "--update-pin",
        action="store_true",
        help="resolve the latest profile:// pin from --config and update profile_pin",
    )
    app_write.add_argument(
        "--input-schema",
        metavar="PATH",
        help="path to a JSON or YAML Draft 2020-12 JSON Schema file for the app start form",
    )
    app_write.add_argument(
        "--clear-input-schema",
        action="store_true",
        help="remove any stored start-form input_schema from the app manifest",
    )
    app_write.add_argument(
        "--ui-doc",
        metavar="PATH",
        help="path to a constrained Markdown ui_doc file for the app start form",
    )
    app_write.add_argument(
        "--clear-ui-doc",
        action="store_true",
        help="remove any stored start-form ui_doc from the app manifest",
    )
    app_write.add_argument("--json", action="store_true", help="print JSON output")
    app_write.set_defaults(fn=cmd_app_write)

    app_del = app_sub.add_parser("delete", help="delete one user-facing app from provcat config")
    app_del.add_argument("uri", help="5-segment app:// URI to delete")
    app_del.add_argument("--config", help="the provcat configuration")
    app_del.add_argument("--tenant", help="the provcat tenant")
    app_del.add_argument("--json", action="store_true", help="print JSON output")
    app_del.set_defaults(fn=cmd_app_delete)

    # profile list|show|resolve|write
    prof = sub.add_parser("profile", help="list, show, resolve or write governance profiles")
    prof_sub = prof.add_subparsers(dest="what", required=True)
    prof_list = prof_sub.add_parser("list", help="discover and list profile.yaml manifests in the catalog")
    prof_list.add_argument("--config", help="the provcat configuration")
    prof_list.add_argument("--tenant", help="the provcat tenant")
    prof_list.add_argument("--prefix", metavar="URI", help="filter by whole-segment profile:// prefix")
    prof_list.add_argument("--json", action="store_true", help="print JSON output")
    prof_list.set_defaults(fn=cmd_profile_list)

    prof_show = prof_sub.add_parser("show", help="show raw profile YAML and its ancestor chain")
    prof_show.add_argument("uri", help="profile:// URI (optional ?at= selector)")
    prof_show.add_argument("--config", help="the provcat configuration")
    prof_show.add_argument("--tenant", help="the provcat tenant")
    prof_show.add_argument("--json", action="store_true", help="print JSON output")
    prof_show.set_defaults(fn=cmd_profile_show)

    prof_res = prof_sub.add_parser("resolve", help="resolve a profile's inheritance chain and control warnings")
    prof_res.add_argument("uri", help="profile:// URI (optional ?at= selector)")
    prof_res.add_argument("--config", help="the provcat configuration")
    prof_res.add_argument("--tenant", help="the provcat tenant")
    prof_res.add_argument("--json", action="store_true", help="print JSON output")
    prof_res.set_defaults(fn=cmd_profile_resolve)

    prof_write = prof_sub.add_parser("write", help="validate and commit a profile.yaml file to provcat")
    prof_write.add_argument("uri", help="target unpinned profile:// folder URI")
    prof_write.add_argument("--file", required=True, help="local YAML file holding the profile document")
    prof_write.add_argument("-m", "--message", default="commit profile", help="commit message")
    prof_write.add_argument("--config", help="the provcat configuration")
    prof_write.add_argument("--tenant", help="the provcat tenant")
    prof_write.add_argument("--json", action="store_true", help="print JSON output")
    prof_write.set_defaults(fn=cmd_profile_write)

    # agents & agent show|diff
    ag_ls = sub.add_parser("agents", help="list the agent classes of the runs")
    _add_store_override(ag_ls)
    ag_ls.set_defaults(fn=cmd_agents)
    g = sub.add_parser("agent", help="show or diff observed versions of an agent class")
    gs = g.add_subparsers(dest="what", required=True)
    gshow = gs.add_parser("show", help="show an agent class's versions and their runs")
    gshow.add_argument("agent", help="its name, such as acme/demo/dev/q")
    _add_store_override(gshow)
    gshow.set_defaults(fn=cmd_agent)
    gdiff = gs.add_parser("diff", help="diff settings between two observed spec_sha256 versions of an agent")
    gdiff.add_argument("agent", help="agent class name, such as acme/demo/dev/q")
    gdiff.add_argument("sha_a", help="first spec_sha256 (full hash or unique prefix)")
    gdiff.add_argument("sha_b", help="second spec_sha256 (full hash or unique prefix)")
    _add_store_override(gdiff)
    gdiff.add_argument("--json", action="store_true", help="print JSON output")
    gdiff.set_defaults(fn=cmd_agent_diff)

    # access, show, telemetry, policy
    a = sub.add_parser("access", help="print the grants and refusals of a run")
    a.add_argument("run")
    _add_store_override(a)
    a.set_defaults(fn=cmd_access)
    s = sub.add_parser("show", help="print the events of a run")
    s.add_argument("run")
    _add_store_override(s)
    s.set_defaults(fn=cmd_show)
    t = sub.add_parser(
        "telemetry", help="print what the telemetry policy blocked in a run, and the problems the run found"
    )
    t.add_argument("run")
    _add_store_override(t)
    t.set_defaults(fn=cmd_telemetry)
    p = sub.add_parser("policy", help="check a telemetry policy file, and the installed versions of its libraries")
    p.add_argument("file")
    p.set_defaults(fn=cmd_policy)

    # mlflow (single run or batch --experiment)
    m = sub.add_parser(
        "mlflow",
        help="copy a sealed run or an experiment's completed verified runs into MLflow under the telemetry policy",
    )
    m.add_argument("run", nargs="?", default=None, help="run ID to copy (omit when using --experiment)")
    m.add_argument("--experiment", metavar="URI", help="batch-export all completed verified runs of this experiment")
    m.add_argument("--level", choices=list(LEVELS), help="optional maximum export level within the policy ceiling")
    m.add_argument(
        "--policy",
        help=f"the telemetry policy file; the default is the file that {POLICY_ENV} names, "
        "else a policy that approves nothing",
    )
    _add_store_override(m)
    m.add_argument("--json", action="store_true", help="print JSON output")
    m.set_defaults(fn=cmd_mlflow)

    # ui, verify
    u = sub.add_parser("ui", help="open MLflow's viewer on the store's own file, on this machine only")
    u.add_argument("--port", type=int, default=5000, help="the port, on 127.0.0.1 (default 5000)")
    _add_store_override(u)
    u.set_defaults(fn=cmd_ui)
    v = sub.add_parser("verify", help="check the evidence, the outputs and the committed bundle of a run")
    add_verify_arguments(v)
    _add_store_override(v)
    v.set_defaults(fn=lambda a: verify_command(a, "prove"))

    # assess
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
    _add_store_override(asmt_add)
    asmt_add.add_argument("--json", action="store_true", help="print JSON output")
    asmt_add.set_defaults(fn=cmd_assess_add)
    asmt_list = asmt_sub.add_parser("list", help="list recorded assessments")
    asmt_list.add_argument("--run", help="filter by run ID (includes its spans)")
    asmt_list.add_argument("--target-kind", choices=["run", "span"], help="filter by target kind")
    asmt_list.add_argument("--target-id", help="filter by exact target ID")
    asmt_list.add_argument("--name", help="filter by metric name")
    asmt_list.add_argument("--source", choices=["human", "judge", "code", "imported"], help="filter by source")
    asmt_list.add_argument("--experiment", metavar="URI", help="filter by experiment URI")
    _add_store_override(asmt_list)
    asmt_list.add_argument("--json", action="store_true", help="print JSON output")
    asmt_list.set_defaults(fn=cmd_assess_list)
    asmt_del = asmt_sub.add_parser("delete", help="delete one assessment by ID")
    asmt_del.add_argument("id", help="assessment ID to remove")
    _add_store_override(asmt_del)
    asmt_del.add_argument("--json", action="store_true", help="print JSON output")
    asmt_del.set_defaults(fn=cmd_assess_delete)

    # pairwise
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
    _add_store_override(pw_add)
    pw_add.add_argument("--json", action="store_true", help="print JSON output")
    pw_add.set_defaults(fn=cmd_pairwise_add)
    pw_list = pw_sub.add_parser("list", help="list pairwise votes")
    pw_list.add_argument("--experiment", metavar="URI", help="filter by experiment URI")
    pw_list.add_argument("--question", help="filter by question key")
    pw_list.add_argument("--run", help="filter to votes involving this run ID")
    _add_store_override(pw_list)
    pw_list.add_argument("--json", action="store_true", help="print JSON output")
    pw_list.set_defaults(fn=cmd_pairwise_list)

    # elo, summary, leaderboard, progression
    el = sub.add_parser("elo", help="rank agents, models or runs by Elo rating from pairwise votes")
    el.add_argument("--experiment", metavar="URI", help="filter votes by experiment URI")
    el.add_argument("--group-by", choices=["agent", "model", "run"], default="agent", help="rating grouping")
    _add_store_override(el)
    el.add_argument("--json", action="store_true", help="print JSON output")
    el.set_defaults(fn=cmd_elo)

    sm = sub.add_parser("summary", help="summarize run counts, tokens, USD cost, latency and agreement")
    sm.add_argument("--org", help="filter by organization")
    sm.add_argument("--domain", help="filter by domain")
    sm.add_argument("--env", help="filter by environment")
    sm.add_argument("--project", "--app", dest="app", metavar="URI", help="filter by project or application URI")
    sm.add_argument("--experiment", metavar="URI", help="filter by experiment URI")
    sm.add_argument("--actor", help="filter by actor")
    _add_store_override(sm)
    sm.add_argument("--json", action="store_true", help="print JSON output")
    sm.set_defaults(fn=cmd_summary)

    lb = sub.add_parser("leaderboard", help="rank agents, models or runs by composite scores, Elo and cost")
    lb.add_argument("--experiment", metavar="URI", help="filter by experiment URI")
    lb.add_argument("--project", "--app", dest="app", metavar="URI", help="filter by project or application URI")
    lb.add_argument("--group-by", choices=["agent", "model", "run"], default="agent", help="ranking grouping")
    _add_store_override(lb)
    lb.add_argument("--json", action="store_true", help="print JSON output")
    lb.set_defaults(fn=cmd_leaderboard)

    pg = sub.add_parser("progression", help="group run metrics and human-vs-judge agreement across experiment pins")
    pg.add_argument("--experiment", required=True, metavar="URI", help="experiment URI")
    pg.add_argument("--metric", help="optional metric name filter")
    _add_store_override(pg)
    pg.add_argument("--json", action="store_true", help="print JSON output")
    pg.set_defaults(fn=cmd_progression)

    # trace, replay, outputs, payloads
    tr = sub.add_parser("trace", help="print a structured span and LLM-call tree for one run")
    tr.add_argument("run", help="run ID or path to a run folder")
    _add_store_override(tr)
    tr.add_argument("--json", action="store_true", help="print JSON output")
    tr.set_defaults(fn=cmd_trace)

    rp = sub.add_parser("replay", help="replay a verified run's live feed under a visibility level or telemetry policy")
    rp.add_argument("run", help="run ID or path to a run folder")
    rp.add_argument("--level", choices=list(LEVELS), help="visibility level: names, usage or bodies")
    rp.add_argument("--policy", help="optional telemetry policy YAML enforcing the live viewer ceiling")
    _add_store_override(rp)
    rp.add_argument("--json", action="store_true", help="print JSON output")
    rp.set_defaults(fn=cmd_replay)

    out_p = sub.add_parser("outputs", help="list or extract output artifacts of a run")
    out_p.add_argument("run", help="run ID or path to a run folder")
    out_p.add_argument("--path", help="relative path under output/ to read or extract")
    out_p.add_argument("--out", help="destination file path to write extracted bytes to")
    out_p.add_argument("--config", help="provcat configuration, for committed pinned_bundle fallback")
    out_p.add_argument("--tenant", help="the provcat tenant")
    _add_store_override(out_p)
    out_p.add_argument("--json", action="store_true", help="print JSON output")
    out_p.set_defaults(fn=cmd_outputs)

    pay_p = sub.add_parser("payloads", help="list or inspect content-addressed payloads of a run")
    pay_p.add_argument("run", help="run ID or path to a run folder")
    pay_p.add_argument("sha256", nargs="?", default=None, help="payload SHA-256 (full hash or unique prefix)")
    pay_p.add_argument("--out", help="destination file path to write extracted payload bytes to")
    pay_p.add_argument("--config", help="provcat configuration, for committed pinned_bundle fallback")
    pay_p.add_argument("--tenant", help="the provcat tenant")
    _add_store_override(pay_p)
    pay_p.add_argument("--json", action="store_true", help="print JSON output")
    pay_p.set_defaults(fn=cmd_payloads)

    # answer promote
    ans = sub.add_parser("answer", help="manage cataloged reference answers")
    ans_sub = ans.add_subparsers(dest="what", required=True)
    ans_prom = ans_sub.add_parser("promote", help="promote a run's output/response.txt to an answer:// URI")
    ans_prom.add_argument("run", help="source run ID")
    ans_prom.add_argument("answer_uri", help="target answer:// URI (no ?at= selector)")
    ans_prom.add_argument("--config", required=True, help="the provcat configuration")
    ans_prom.add_argument("--tenant", help="the provcat tenant")
    ans_prom.add_argument("-m", "--message", help="optional commit message")
    _add_store_override(ans_prom)
    ans_prom.add_argument("--json", action="store_true", help="print JSON output")
    ans_prom.set_defaults(fn=cmd_answer_promote)

    # filter list|save|delete
    flt = sub.add_parser("filter", help="manage cataloged saved filter presets for an experiment")
    flt_sub = flt.add_subparsers(dest="what", required=True)
    flt_list = flt_sub.add_parser("list", help="list saved filter presets under an experiment")
    flt_list.add_argument("--experiment", required=True, metavar="URI", help="experiment:// URI")
    flt_list.add_argument("--config", required=True, help="the provcat configuration")
    flt_list.add_argument("--tenant", help="the provcat tenant")
    flt_list.add_argument("--json", action="store_true", help="print JSON output")
    flt_list.set_defaults(fn=cmd_filter_list)

    flt_save = flt_sub.add_parser("save", help="save a named filter preset under an experiment")
    flt_save.add_argument("name", help="filter preset name ([A-Za-z0-9][A-Za-z0-9._-]{0,63})")
    flt_save.add_argument("--experiment", required=True, metavar="URI", help="experiment:// URI")
    flt_save.add_argument("--config", required=True, help="the provcat configuration")
    flt_save.add_argument("--tenant", help="the provcat tenant")
    flt_save.add_argument("--file", help="YAML or JSON file containing filter key-value pairs")
    flt_save.add_argument("--filters", help="inline JSON/YAML mapping of filter key-value pairs")
    flt_save.add_argument("--description", help="optional preset description")
    flt_save.add_argument("--created-by", help="optional creator identity")
    flt_save.add_argument("-m", "--message", help="optional commit message")
    flt_save.add_argument("--json", action="store_true", help="print JSON output")
    flt_save.set_defaults(fn=cmd_filter_save)

    flt_del = flt_sub.add_parser("delete", help="delete a saved filter preset from an experiment")
    flt_del.add_argument("name", help="filter preset name to remove")
    flt_del.add_argument("--experiment", required=True, metavar="URI", help="experiment:// URI")
    flt_del.add_argument("--config", required=True, help="the provcat configuration")
    flt_del.add_argument("--tenant", help="the provcat tenant")
    flt_del.add_argument("-m", "--message", help="optional commit message")
    flt_del.add_argument("--json", action="store_true", help="print JSON output")
    flt_del.set_defaults(fn=cmd_filter_delete)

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
