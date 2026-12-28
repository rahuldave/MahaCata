"""The ``sqlite`` store: the evidence of many runs in one SQLite file.

Each event becomes a row of ``provevi_events`` as it is written, with its URIs
in ``provevi_event_refs``. A run has a row in ``provevi_runs`` from its start,
and its manifest at the seal. Grants, refusals, inputs and outputs are views
over the events, so a query across runs, such as "which runs read this URI",
is one SELECT.

The store also writes ``events.jsonl``, ``payloads/`` and ``manifest.json``,
the files of the ``file`` store, into each run's evidence folder.
provrun commits that folder as the bundle, so a run's bundle is the same in
both stores. The payload bytes live only in that folder; the table records
their hash, size and place.

The tables are provevi's own, and their names start with ``provevi_``, so the
file can also hold MLflow's tables. The file records its schema version, and
opening it to write brings an older schema up to date. Opening it to read,
as ``prove`` does, changes nothing.

A run is an instance of an agent class, its agent's name with the run's
org, domain and environment, and of a version of that class, the SHA-256 of
its spec without the prompt and the inputs. A run may also name an
experiment, which is a catalog object; the file keeps each version of it
that a run reported, by its pin and its file's hash.

The check of a run covers each event's line and every column that the events
imply. Checked columns include the run's org, domain, environment, actor,
mode, agent class and version, experiment and its pin, status and times, its
settings, the span IDs and the payload sizes. It does not cover the run's
folder, its sealed_at time, or the first-run details of an agent class or an
experiment version (the first run, created_by, created_at), which the first
run fixes.
"""

from __future__ import annotations

import functools
import json
import math
import os
import sqlite3
import tempfile
import threading
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import quote

from .checks import ENDINGS
from .errors import EvidenceError, ProveviError, RunNotFound
from .evals import (
    ASSESSMENT_SOURCES,
    PAIRWISE_WINNERS,
    cohens_kappa,
    compute_elo,
    numeric_score,
    parse_assessment_value,
    percentile,
)
from .events import EvidenceEvent, canonical, now, sha256_bytes
from .store import (
    FilePayloadStore,
    FileRunWriter,
    PayloadStore,
    QueryableEvidenceStore,
    RunRecord,
    RunWriter,
    _safe_local_payload_path,
)

__all__ = ["SCHEMA_VERSION", "SqliteRecord", "SqliteRunWriter", "SqliteStore"]

#: The schema version that this provevi writes.
SCHEMA_VERSION = 10

_V1 = """
CREATE TABLE provevi_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE provevi_experiments (
    id TEXT PRIMARY KEY, uri TEXT NOT NULL, org TEXT NOT NULL, domain TEXT NOT NULL, env TEXT NOT NULL,
    name TEXT NOT NULL, description TEXT, spec TEXT, spec_sha256 TEXT, created_by TEXT, created_at TEXT,
    mlflow_experiment_id TEXT);
CREATE TABLE provevi_runs (
    run_id TEXT PRIMARY KEY, experiment_id TEXT, org TEXT, domain TEXT, env TEXT, actor TEXT,
    status TEXT NOT NULL, started_at TEXT NOT NULL, ended_at TEXT, mode TEXT, parent_run TEXT,
    folder TEXT NOT NULL, last_hash TEXT, manifest TEXT, manifest_sha256 TEXT, sealed_at TEXT,
    bundle_uri TEXT, pinned_bundle TEXT);
CREATE TABLE provevi_run_params (
    run_id TEXT NOT NULL, key TEXT NOT NULL, value TEXT, PRIMARY KEY (run_id, key));
CREATE TABLE provevi_events (
    run_id TEXT NOT NULL, seq INTEGER NOT NULL, line TEXT NOT NULL, time TEXT NOT NULL, type TEXT NOT NULL,
    component TEXT NOT NULL, actor TEXT NOT NULL, data TEXT NOT NULL, payload TEXT, confidence TEXT NOT NULL,
    prev TEXT, trace_id TEXT, span_id TEXT, PRIMARY KEY (run_id, seq));
CREATE INDEX provevi_events_type ON provevi_events (type);
CREATE TABLE provevi_event_refs (
    run_id TEXT NOT NULL, seq INTEGER NOT NULL, n INTEGER NOT NULL, uri TEXT NOT NULL,
    PRIMARY KEY (run_id, seq, n));
CREATE INDEX provevi_event_refs_uri ON provevi_event_refs (uri);
CREATE TABLE provevi_payloads (
    run_id TEXT NOT NULL, sha256 TEXT NOT NULL, size INTEGER NOT NULL, location TEXT NOT NULL,
    PRIMARY KEY (run_id, sha256));
CREATE TABLE provevi_assessments (
    id TEXT PRIMARY KEY, target_kind TEXT NOT NULL, target_id TEXT NOT NULL, name TEXT NOT NULL,
    value TEXT, rationale TEXT, source TEXT, created_by TEXT, created_at TEXT NOT NULL);
CREATE VIEW provevi_grants AS
    SELECT e.run_id, e.seq, e.time, r.uri, json_extract(e.data, '$.grant_id') AS grant_id,
           json_extract(e.data, '$.mode') AS mode, json_extract(e.data, '$.reason') AS reason
    FROM provevi_events e JOIN provevi_event_refs r ON r.run_id = e.run_id AND r.seq = e.seq AND r.n = 0
    WHERE e.type = 'access_granted';
CREATE VIEW provevi_refusals AS
    SELECT e.run_id, e.seq, e.time, r.uri, json_extract(e.data, '$.mode') AS mode,
           json_extract(e.data, '$.reason') AS reason
    FROM provevi_events e JOIN provevi_event_refs r ON r.run_id = e.run_id AND r.seq = e.seq AND r.n = 0
    WHERE e.type = 'access_denied';
CREATE VIEW provevi_inputs AS
    SELECT e.run_id, e.seq, r.uri, p.uri AS pinned, json_extract(e.data, '$.sha256') AS sha256,
           json_extract(e.data, '$.agent_path') AS agent_path
    FROM provevi_events e
    JOIN provevi_event_refs r ON r.run_id = e.run_id AND r.seq = e.seq AND r.n = 0
    LEFT JOIN provevi_event_refs p ON p.run_id = e.run_id AND p.seq = e.seq AND p.n = 1
    WHERE e.type = 'input_staged';
CREATE VIEW provevi_outputs AS
    SELECT e.run_id, e.seq, r.uri, json_extract(e.data, '$.sha256') AS sha256,
           json_extract(e.data, '$.size') AS size
    FROM provevi_events e JOIN provevi_event_refs r ON r.run_id = e.run_id AND r.seq = e.seq AND r.n = 0
    WHERE e.type = 'output_artifact_created';
"""

# Version 2: version 1 called each agent class an experiment. Its rows move
# to the agent tables, and an experiment is now one that a run names.
_V2 = """
CREATE TABLE provevi_agents (
    id TEXT PRIMARY KEY, org TEXT NOT NULL, domain TEXT NOT NULL, env TEXT NOT NULL, name TEXT NOT NULL,
    first_run TEXT, created_by TEXT, created_at TEXT);
CREATE TABLE provevi_agent_versions (
    agent_id TEXT NOT NULL, spec_sha256 TEXT NOT NULL, spec TEXT, first_run TEXT, created_at TEXT,
    PRIMARY KEY (agent_id, spec_sha256));
ALTER TABLE provevi_runs ADD COLUMN agent_id TEXT;
ALTER TABLE provevi_runs ADD COLUMN spec_sha256 TEXT;
ALTER TABLE provevi_runs ADD COLUMN experiment_pin TEXT;
ALTER TABLE provevi_runs ADD COLUMN experiment_sha256 TEXT;
INSERT INTO provevi_agents (id, org, domain, env, name, created_by, created_at)
    SELECT id, org, domain, env, name, created_by, created_at FROM provevi_experiments;
UPDATE provevi_runs SET agent_id = experiment_id, experiment_id = NULL;
DROP TABLE provevi_experiments;
CREATE TABLE provevi_experiments (
    id TEXT PRIMARY KEY, uri TEXT NOT NULL, first_run TEXT, created_at TEXT);
CREATE TABLE provevi_experiment_versions (
    experiment_id TEXT NOT NULL, pin TEXT NOT NULL, sha256 TEXT NOT NULL, first_run TEXT, created_at TEXT,
    PRIMARY KEY (experiment_id, pin));
CREATE INDEX provevi_runs_agent ON provevi_runs (agent_id, spec_sha256);
CREATE INDEX provevi_runs_experiment ON provevi_runs (experiment_id, experiment_pin)
"""


def _v2_versions(conn: sqlite3.Connection) -> None:
    """Fill each run's spec hash and its agent class's versions, and each
    agent class's first run, from the runs' run_created events. Uses v2 table
    columns so v1 -> v2 -> v3 migrations run cleanly before v3 adds app_uri
    and exp_type."""
    rows = conn.execute(
        "SELECT run_id, line FROM provevi_events WHERE type = 'run_created' ORDER BY time, run_id"
    ).fetchall()
    for run_id, line in rows:
        try:
            event = EvidenceEvent.from_line(line)
        except (ValueError, TypeError):
            continue  # the check of the run reports the line
        want = derive(event, None, False)
        conn.execute("UPDATE provevi_runs SET spec_sha256 = ? WHERE run_id = ?", (want["run"]["spec_sha256"], run_id))
        if want["agent"] is not None:
            a = want["agent"]
            conn.execute(
                "INSERT INTO provevi_agents (id, org, domain, env, name, first_run, created_by, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT (id) DO UPDATE SET first_run = "
                "COALESCE(provevi_agents.first_run, excluded.first_run)",
                (a["id"], a["org"], a["domain"], a["env"], a["name"], run_id, event.actor, event.time),
            )
            if want["run"]["spec_sha256"] is not None:
                kept = {k: v for k, v in want["spec"].items() if k in PARAMS}
                conn.execute(
                    "INSERT OR IGNORE INTO provevi_agent_versions VALUES (?, ?, ?, ?, ?)",
                    (a["id"], want["run"]["spec_sha256"], canonical(kept), run_id, event.time),
                )
        if want["experiment"] is not None:
            e = want["experiment"]
            conn.execute(
                "INSERT OR IGNORE INTO provevi_experiments (id, uri, first_run, created_at) VALUES (?, ?, ?, ?)",
                (e["id"], e["uri"], run_id, event.time),
            )
            if want["experiment_version"] is not None:
                v = want["experiment_version"]
                conn.execute(
                    "INSERT OR IGNORE INTO provevi_experiment_versions "
                    "(experiment_id, pin, sha256, first_run, created_at) VALUES (?, ?, ?, ?, ?)",
                    (v["experiment_id"], v["pin"], v["sha256"], run_id, event.time),
                )


_V3 = """
ALTER TABLE provevi_runs ADD COLUMN app_uri TEXT;
ALTER TABLE provevi_runs ADD COLUMN app_sha256 TEXT;
ALTER TABLE provevi_experiments ADD COLUMN app_uri TEXT;
ALTER TABLE provevi_experiments ADD COLUMN exp_type TEXT;
ALTER TABLE provevi_experiment_versions ADD COLUMN app_uri TEXT;
ALTER TABLE provevi_experiment_versions ADD COLUMN exp_type TEXT;
CREATE INDEX provevi_runs_app ON provevi_runs (app_uri);
CREATE INDEX provevi_experiments_app ON provevi_experiments (app_uri);
CREATE INDEX provevi_experiments_type ON provevi_experiments (exp_type)
"""


def _v3_apps_and_types(conn: sqlite3.Connection) -> None:
    """Backfill run app metadata and experiment app/type columns from run_created events."""
    rows = conn.execute(
        "SELECT run_id, line FROM provevi_events WHERE type = 'run_created' ORDER BY time, run_id"
    ).fetchall()
    for run_id, line in rows:
        try:
            event = EvidenceEvent.from_line(line)
        except (ValueError, TypeError):
            continue
        want = derive(event, None, False)
        run = want["run"]
        if run["project_uri"] is not None or run["project_sha256"] is not None:
            conn.execute(
                "UPDATE provevi_runs SET app_uri = ?, app_sha256 = ? WHERE run_id = ?",
                (run["project_uri"], run["project_sha256"], run_id),
            )
        if want["experiment"] is not None:
            e = want["experiment"]
            conn.execute(
                "UPDATE provevi_experiments SET app_uri = ?, exp_type = ? WHERE id = ?",
                (e["project_uri"], e["exp_type"], e["id"]),
            )
        if want["experiment_version"] is not None:
            v = want["experiment_version"]
            conn.execute(
                "UPDATE provevi_experiment_versions SET app_uri = ?, exp_type = ? WHERE experiment_id = ? AND pin = ?",
                (v["project_uri"], v["exp_type"], v["experiment_id"], v["pin"]),
            )


_V4 = """
CREATE TABLE provevi_assessment_meta (
    assessment_id TEXT PRIMARY KEY,
    metadata TEXT NOT NULL
);
CREATE INDEX provevi_assessments_target ON provevi_assessments (target_kind, target_id, name);
CREATE TABLE provevi_pairwise (
    id TEXT PRIMARY KEY,
    experiment_id TEXT,
    question_key TEXT NOT NULL,
    run_a TEXT NOT NULL,
    run_b TEXT NOT NULL,
    winner TEXT NOT NULL,
    rationale TEXT,
    created_by TEXT,
    created_at TEXT NOT NULL
);
CREATE INDEX provevi_pairwise_exp ON provevi_pairwise (experiment_id, question_key)
"""

_V5 = """
ALTER TABLE provevi_runs ADD COLUMN run_kind TEXT NOT NULL DEFAULT 'agent';
ALTER TABLE provevi_runs ADD COLUMN depends_on_runs TEXT;
CREATE INDEX provevi_runs_kind ON provevi_runs (run_kind)
"""


def _v5_run_kind_and_deps(conn: sqlite3.Connection) -> None:
    """Backfill run_kind and depends_on_runs from run_created events."""
    rows = conn.execute(
        "SELECT run_id, line FROM provevi_events WHERE type = 'run_created' ORDER BY time, run_id"
    ).fetchall()
    for run_id, line in rows:
        try:
            event = EvidenceEvent.from_line(line)
        except (ValueError, TypeError):
            continue
        run = derive(event, None, False)["run"]
        if run["run_kind"] != "agent" or run["depends_on_runs"] is not None:
            conn.execute(
                "UPDATE provevi_runs SET run_kind = ?, depends_on_runs = ? WHERE run_id = ?",
                (run["run_kind"], run["depends_on_runs"], run_id),
            )


_V6 = """
ALTER TABLE provevi_runs RENAME COLUMN app_uri TO project_uri;
ALTER TABLE provevi_runs RENAME COLUMN app_sha256 TO project_sha256;
ALTER TABLE provevi_experiments RENAME COLUMN app_uri TO project_uri;
ALTER TABLE provevi_experiment_versions RENAME COLUMN app_uri TO project_uri;
DROP INDEX IF EXISTS provevi_runs_app;
DROP INDEX IF EXISTS provevi_experiments_app;
CREATE INDEX provevi_runs_project ON provevi_runs (project_uri);
CREATE INDEX provevi_experiments_project ON provevi_experiments (project_uri);
ALTER TABLE provevi_runs ADD COLUMN app_uri TEXT;
ALTER TABLE provevi_runs ADD COLUMN profile_pin TEXT;
CREATE INDEX provevi_runs_app ON provevi_runs (app_uri);
CREATE TABLE provevi_apps (
    app_uri TEXT PRIMARY KEY,
    project_uri TEXT NOT NULL,
    name TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    owner TEXT NOT NULL DEFAULT '',
    profile_uri TEXT,
    profile_pin TEXT,
    surfaces_json TEXT NOT NULL DEFAULT '[]',
    entrypoints_json TEXT NOT NULL DEFAULT '[]',
    status TEXT NOT NULL DEFAULT 'draft',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX provevi_apps_project ON provevi_apps (project_uri)
"""


_V7 = """
DROP INDEX IF EXISTS provevi_apps_project;
DROP TABLE IF EXISTS provevi_apps
"""


_V8 = """
ALTER TABLE provevi_runs ADD COLUMN session_id TEXT;
CREATE INDEX provevi_runs_session ON provevi_runs (session_id, started_at)
"""


def _v8_session_id(conn: sqlite3.Connection) -> None:
    """Backfill session_id on provevi_runs from run_created events during v7 -> v8 migration."""
    rows = conn.execute("SELECT run_id, line FROM provevi_events WHERE type = 'run_created'").fetchall()
    for run_id, line in rows:
        try:
            event = EvidenceEvent.from_line(line)
        except (ValueError, TypeError):
            continue
        raw_sid = _text(event.data.get("session_id"))
        sid = raw_sid.strip() or None if raw_sid is not None else None
        if sid is not None:
            conn.execute("UPDATE provevi_runs SET session_id = ? WHERE run_id = ?", (sid, run_id))


_V9 = """
ALTER TABLE provevi_runs ADD COLUMN surface TEXT;
CREATE INDEX provevi_runs_surface ON provevi_runs (surface, started_at)
"""


def _v9_surface(conn: sqlite3.Connection) -> None:
    """Backfill surface on provevi_runs from run_created events during v8 -> v9 migration."""
    rows = conn.execute("SELECT run_id, line FROM provevi_events WHERE type = 'run_created'").fetchall()
    for run_id, line in rows:
        try:
            event = EvidenceEvent.from_line(line)
        except (ValueError, TypeError):
            continue
        raw_surface = _text(event.data.get("surface"))
        surface = raw_surface.strip() or None if raw_surface is not None else None
        if surface is not None:
            conn.execute("UPDATE provevi_runs SET surface = ? WHERE run_id = ?", (surface, run_id))


_V10 = """
ALTER TABLE provevi_runs ADD COLUMN execution_id TEXT;
CREATE INDEX provevi_runs_execution ON provevi_runs (execution_id, started_at)
"""


def _v10_execution_id(conn: sqlite3.Connection) -> None:
    """Backfill execution_id on provevi_runs from run_created events during v9 -> v10 migration."""
    rows = conn.execute("SELECT run_id, line FROM provevi_events WHERE type = 'run_created'").fetchall()
    for run_id, line in rows:
        try:
            event = EvidenceEvent.from_line(line)
        except (ValueError, TypeError):
            continue
        raw_eid = _text(event.data.get("execution_id"))
        eid = raw_eid.strip() or None if raw_eid is not None else None
        if eid is not None:
            conn.execute("UPDATE provevi_runs SET execution_id = ? WHERE run_id = ?", (eid, run_id))


#: The steps that bring a schema to each version, from the one before it.
#: Each is a list of statements, so a later step may hold a trigger. A step
#: may also hold a function of the connection, which moves data and changes
#: no table.
MIGRATIONS = {
    1: [st.strip() for st in _V1.split(";") if st.strip()],
    2: [st.strip() for st in _V2.split(";") if st.strip()] + [_v2_versions],
    3: [st.strip() for st in _V3.split(";") if st.strip()] + [_v3_apps_and_types],
    4: [st.strip() for st in _V4.split(";") if st.strip()],
    5: [st.strip() for st in _V5.split(";") if st.strip()] + [_v5_run_kind_and_deps],
    6: [st.strip() for st in _V6.split(";") if st.strip()],
    7: [st.strip() for st in _V7.split(";") if st.strip()],
    8: [st.strip() for st in _V8.split(";") if st.strip()] + [_v8_session_id],
    9: [st.strip() for st in _V9.split(";") if st.strip()] + [_v9_surface],
    10: [st.strip() for st in _V10.split(";") if st.strip()] + [_v10_execution_id],
}

#: The settings of a run kept in provevi_run_params, taken from run_created.
#: Never the agent's settings, which may hold secrets.
PARAMS = ("agent", "backend", "model", "mode", "tools", "limits")


def connect(path: Path, *, readonly: bool = False) -> sqlite3.Connection:
    """A connection to the file that waits for another writer instead of
    failing. Transactions are explicit. A read-only connection never writes.

    provevi uses SQLite's WAL mode only. A writer puts the file in WAL mode,
    which stays in the file, and every connection checks it, so a file in
    any other mode is refused. Raises ProveviError."""
    path = Path(path)
    if readonly and not os.access(path.parent, os.W_OK):
        raise ProveviError(
            f"cannot read {path}: its folder cannot be written, and SQLite writes a side file next "
            "to a WAL file even to read it"
        )
    if readonly:
        conn = sqlite3.connect(
            f"file:{quote(str(path))}?mode=ro", uri=True, timeout=60, isolation_level=None, check_same_thread=False
        )
    else:
        conn = sqlite3.connect(path, timeout=60, isolation_level=None, check_same_thread=False)
    try:
        conn.execute("PRAGMA busy_timeout=60000")
        mode = conn.execute("PRAGMA journal_mode" if readonly else "PRAGMA journal_mode=WAL").fetchone()[0]
        if str(mode).lower() != "wal":
            raise ProveviError(f"{path} is in SQLite's {mode} mode, not WAL; provevi uses WAL only")
    except BaseException:
        conn.close()
        raise
    return conn


def schema_version(conn: sqlite3.Connection) -> int:
    """The schema version of the file; 0 for a file with no provevi tables."""
    if not conn.execute("SELECT 1 FROM sqlite_master WHERE name = 'provevi_meta'").fetchone():
        return 0
    row = conn.execute("SELECT value FROM provevi_meta WHERE key = 'schema_version'").fetchone()
    return int(row[0]) if row else 0


def _newer(path, version: int) -> ProveviError:
    """Return an error indicating the file uses a newer schema version."""
    return ProveviError(
        f"{path} has schema version {version}; this provevi reads up to {SCHEMA_VERSION}. Use a newer provevi."
    )


def _rollback(conn: sqlite3.Connection) -> None:
    """Roll back an active SQLite transaction if one is still open."""
    # After a failed COMMIT, SQLite may have rolled back already.
    if conn.in_transaction:
        conn.execute("ROLLBACK")


def migrate(conn: sqlite3.Connection, path: str | Path = "the evidence file") -> int:
    """Bring the file to SCHEMA_VERSION, one step at a time, in one
    transaction. Raises ProveviError for a file of a newer provevi."""
    if schema_version(conn) == SCHEMA_VERSION:
        return SCHEMA_VERSION
    conn.execute("BEGIN IMMEDIATE")
    try:
        version = schema_version(conn)
        if version > SCHEMA_VERSION:
            raise _newer(path, version)
        for v in range(version + 1, SCHEMA_VERSION + 1):
            for statement in MIGRATIONS[v]:
                statement(conn) if callable(statement) else conn.execute(statement)
            conn.execute("INSERT OR REPLACE INTO provevi_meta VALUES ('schema_version', ?)", (str(v),))
        conn.execute("COMMIT")
    except BaseException:
        _rollback(conn)
        raise
    return SCHEMA_VERSION


def _provevi_objects(conn: sqlite3.Connection) -> list[tuple[str, str, str]]:
    """Return provevi tables, views, indexes, and touching triggers from sqlite_master."""
    return conn.execute(
        "SELECT type, name, sql FROM sqlite_master WHERE sql IS NOT NULL "
        "AND (name LIKE 'provevi\\_%' ESCAPE '\\' OR tbl_name LIKE 'provevi\\_%' ESCAPE '\\' "
        "OR (type = 'trigger' AND sql LIKE '%provevi\\_%' ESCAPE '\\'))"
    ).fetchall()


@functools.lru_cache(maxsize=4)
def _expected(version: int, steps: tuple[tuple[str, ...], ...]) -> frozenset[tuple[str, str, str]]:
    """The schema as SQLite stores it after every step, which can differ from
    the statements once a step alters a table. It is read from a scratch file
    that the steps are applied to, in WAL mode like every provevi file."""
    with tempfile.TemporaryDirectory() as tmp:
        conn = connect(Path(tmp) / "schema.db")
        try:
            for step in steps:
                for statement in step:
                    if not callable(statement):
                        conn.execute(statement)
            return frozenset(_provevi_objects(conn))
        finally:
            conn.close()


def schema_problems(conn: sqlite3.Connection) -> list[str]:
    """provevi's tables and views must be exactly its schema's, and no
    trigger may touch them, since the queries read the views and a trigger
    could change rows as they are written. An extra index is allowed, as it
    cannot change what a query returns."""
    want = _expected(SCHEMA_VERSION, tuple(tuple(MIGRATIONS[v]) for v in range(1, SCHEMA_VERSION + 1)))
    found = set(_provevi_objects(conn))
    problems = [f"the trigger {name} touches provevi's tables" for kind, name, _ in found if kind == "trigger"]
    problems += [
        f"the {kind} {name} is not provevi's"
        for kind, name, _ in sorted(found - want)
        if kind not in ("trigger", "index")
    ]
    problems += [f"the {kind} {name} is missing or was changed" for kind, name, _ in sorted(want - found)]
    return problems


#: The parts of an agent's spec that are the task, not the agent, so they
#: are left out of the agent's version.
TASK_FIELDS = ("prompt", "inputs")


def spec_sha256(spec: dict) -> str:
    """The version of an agent: the SHA-256 of its spec without its prompt
    and its inputs."""
    return sha256_bytes(canonical({k: v for k, v in spec.items() if k not in TASK_FIELDS}).encode())


def _text(value) -> str | None:
    """Return value if it is a non-empty string, otherwise None."""
    return value if isinstance(value, str) and value else None


def derive(created: EvidenceEvent | None, ending: EvidenceEvent | None, sealed: bool) -> dict:
    """What a run's row, settings, agent class and experiment must be, from
    its run_created event and its ending event. The writer writes these, and
    the check compares the stored rows with them."""
    d = created.data if created is not None else {}
    spec = d.get("spec") if isinstance(d.get("spec"), dict) else {}
    agent = d.get("agent") or spec.get("name")
    org, domain, env = d.get("org"), d.get("domain"), d.get("env")
    agent_id = (
        f"{org}/{domain}/{env}/{agent}" if all(isinstance(x, str) and x for x in (org, domain, env, agent)) else None
    )
    version = spec_sha256(spec) if spec else None
    exp_uri, exp_pin, exp_sha = (_text(d.get(k)) for k in ("experiment", "experiment_pin", "experiment_sha256"))
    experiment = (
        exp_uri.split("?", 1)[0].removeprefix("experiment://")
        if exp_uri is not None and exp_uri.startswith("experiment://")
        else None
    )
    raw_proj = _text(d.get("project")) or _text(d.get("app"))
    project_uri = (
        raw_proj.split("?", 1)[0].rstrip("/")
        if raw_proj is not None and (raw_proj.startswith("project://") or raw_proj.startswith("app://"))
        else None
    )
    project_sha = (_text(d.get("project_sha256")) or _text(d.get("app_sha256"))) if project_uri is not None else None
    raw_app_inst = _text(d.get("app_instance")) or (
        _text(d.get("app")) if _text(d.get("project")) is not None else None
    )
    app_uri = (
        raw_app_inst.split("?", 1)[0].rstrip("/")
        if raw_app_inst is not None and raw_app_inst.startswith("app://")
        else None
    )
    raw_prof_pin = _text(d.get("profile_pin"))
    profile_pin = raw_prof_pin if raw_prof_pin is not None and raw_prof_pin.startswith("profile://") else None
    raw_exp_proj = _text(d.get("experiment_project")) or _text(d.get("experiment_app"))
    exp_proj = (
        raw_exp_proj.split("?", 1)[0].rstrip("/")
        if raw_exp_proj is not None and (raw_exp_proj.startswith("project://") or raw_exp_proj.startswith("app://"))
        else None
    )
    exp_type = _text(d.get("experiment_type"))
    raw_kind = _text(d.get("run_kind"))
    run_kind = raw_kind if raw_kind in ("agent", "dag", "judge") else "agent"
    raw_deps = d.get("depends_on_runs")
    depends_on_runs = (
        canonical(raw_deps)
        if isinstance(raw_deps, list) and raw_deps and all(isinstance(x, str) and x for x in raw_deps)
        else None
    )
    raw_sid = _text(d.get("session_id"))
    session_id = raw_sid.strip() or None if raw_sid is not None else None
    raw_surface = _text(d.get("surface"))
    surface = raw_surface.strip() or None if raw_surface is not None else None
    raw_eid = _text(d.get("execution_id"))
    execution_id = raw_eid.strip() or None if raw_eid is not None else None
    values = {"agent": agent, "mode": d.get("mode"), **{k: spec.get(k) for k in PARAMS if k in spec}}
    if ending is not None:
        status, ended_at = ending.type.removeprefix("run_"), ending.time
    else:
        status, ended_at = ("incomplete" if sealed else "open"), None
    return {
        "run": {
            "agent_id": agent_id,
            "spec_sha256": version,
            "project_uri": project_uri,
            "project_sha256": project_sha,
            "app_uri": app_uri,
            "profile_pin": profile_pin,
            "experiment_id": experiment,
            "experiment_pin": exp_pin,
            "experiment_sha256": exp_sha,
            "org": org,
            "domain": domain,
            "env": env,
            "actor": created.actor if created is not None else None,
            "mode": d.get("mode"),
            "parent_run": d.get("parent_run"),
            "session_id": session_id,
            "surface": surface,
            "execution_id": execution_id,
            "run_kind": run_kind,
            "depends_on_runs": depends_on_runs,
            "started_at": created.time if created is not None else None,
            "status": status,
            "ended_at": ended_at,
        },
        "params": {k: canonical(v) for k, v in values.items() if k in PARAMS and v is not None},
        "agent": None
        if agent_id is None
        else {"id": agent_id, "org": org, "domain": domain, "env": env, "name": agent},
        "experiment": None
        if experiment is None
        else {"id": experiment, "uri": f"experiment://{experiment}", "project_uri": exp_proj, "exp_type": exp_type},
        "experiment_version": None
        if experiment is None or exp_pin is None or exp_sha is None
        else {
            "experiment_id": experiment,
            "pin": exp_pin,
            "sha256": exp_sha,
            "project_uri": exp_proj,
            "exp_type": exp_type,
        },
        "spec": spec,
    }


def _agent_rows(want: dict, run_id: str, event: EvidenceEvent) -> list[tuple[str, tuple]]:
    """The rows that a run's first event adds, if they are not there yet: its
    agent class and version, and its experiment and version."""
    out = []
    if want["agent"] is not None:
        a = want["agent"]
        out.append(
            (
                "INSERT INTO provevi_agents (id, org, domain, env, name, first_run, created_by, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT (id) DO UPDATE SET first_run = "
                "COALESCE(provevi_agents.first_run, excluded.first_run)",
                (a["id"], a["org"], a["domain"], a["env"], a["name"], run_id, event.actor, event.time),
            )
        )
        if want["run"]["spec_sha256"] is not None:
            kept = {k: v for k, v in want["spec"].items() if k in PARAMS}
            out.append(
                (
                    "INSERT OR IGNORE INTO provevi_agent_versions VALUES (?, ?, ?, ?, ?)",
                    (a["id"], want["run"]["spec_sha256"], canonical(kept), run_id, event.time),
                )
            )
    if want["experiment"] is not None:
        e = want["experiment"]
        out.append(
            (
                "INSERT INTO provevi_experiments (id, uri, first_run, created_at, project_uri, exp_type) "
                "VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT (id) DO UPDATE SET "
                "project_uri = excluded.project_uri, exp_type = excluded.exp_type "
                "WHERE NOT EXISTS ("
                "SELECT 1 FROM provevi_events ev JOIN provevi_runs r ON r.run_id = ev.run_id "
                "WHERE r.experiment_id = excluded.id AND ev.type = 'run_created' "
                "AND (ev.time > ? OR (ev.time = ? AND ev.run_id > ?))"
                ")",
                (
                    e["id"],
                    e["uri"],
                    run_id,
                    event.time,
                    e["project_uri"],
                    e["exp_type"],
                    event.time,
                    event.time,
                    run_id,
                ),
            )
        )
        if want["experiment_version"] is not None:
            v = want["experiment_version"]
            out.append(
                (
                    "INSERT OR IGNORE INTO provevi_experiment_versions "
                    "(experiment_id, pin, sha256, first_run, created_at, project_uri, exp_type) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (v["experiment_id"], v["pin"], v["sha256"], run_id, event.time, v["project_uri"], v["exp_type"]),
                )
            )
    return out


class SqliteStore(QueryableEvidenceStore):
    """The evidence of many runs in one SQLite file, and the files of each run in its evidence folder.

    Two runs, in one process or in two, can write the same file at once. A store opened to read raises
    ProveviError for a missing file, a file that is not provevi's, or one of another schema version, and
    writes nothing. Opening the file and reading it turn every SQLite error into a ProveviError; a write
    can still raise sqlite3.Error."""

    def __init__(
        self,
        path: str | Path,  # The SQLite file; `~` is the home folder, and a relative path is from the current folder
        *,
        create: bool = True,  # Make the file, or bring its schema up to date, to write runs; False only reads
        payload_store: PayloadStore | None = None,  # Optional PayloadStore overriding per-run disk payload folders
    ):
        self.path = Path(path).expanduser().resolve()
        self.create = create
        self.payload_store = payload_store
        try:
            if create:
                self.path.parent.mkdir(parents=True, exist_ok=True)
                conn = connect(self.path)
                try:
                    migrate(conn, self.path)
                    version, wrong = SCHEMA_VERSION, schema_problems(conn)
                finally:
                    conn.close()
            else:
                if not self.path.is_file():
                    raise ProveviError(f"no evidence file at {self.path}")
                conn = connect(self.path, readonly=True)
                try:
                    version = schema_version(conn)
                    wrong = schema_problems(conn) if version == SCHEMA_VERSION else []
                finally:
                    conn.close()
        except sqlite3.Error as e:
            raise ProveviError(f"cannot open the evidence file {self.path}: {e}") from e
        if wrong:
            raise ProveviError(f"the provevi schema in {self.path} was changed: " + "; ".join(wrong))
        if version == 0:
            raise ProveviError(f"{self.path} holds no provevi evidence")
        if version > SCHEMA_VERSION:
            raise _newer(self.path, version)
        if version < SCHEMA_VERSION:
            raise ProveviError(
                f"the evidence file {self.path} has schema version {version}; open it to write, "
                f"as provr run does, to bring it to {SCHEMA_VERSION}"
            )

    def __repr__(self) -> str:
        return f"SqliteStore({str(self.path)!r})"

    def storage_path(self) -> Path | None:  # Resolved local SQLite database path
        """Return the resolved path of the SQLite evidence file."""
        return self.path

    def storage_uri(self) -> str | None:  # Canonical sqlite:/// URI pointing at this file
        """Return the sqlite:/// store URI for this SQLite evidence file."""
        return f"sqlite:///{self.path}"

    def uses_external_payloads(self) -> bool:  # True when an injected PayloadStore holds payloads
        """Return True when this SqliteStore reads payloads through an injected PayloadStore."""
        return self.payload_store is not None

    def open_writable(self) -> SqliteStore:  # Writable SqliteStore handle for this database file
        """Open a writable SqliteStore handle pointing at this SQLite database file."""
        return SqliteStore(self.path, create=True, payload_store=self.payload_store)

    def _query(self, sql: str, args: tuple = ()) -> list[sqlite3.Row]:
        """Run a SQL query against the store and return all rows."""
        try:
            conn = connect(self.path, readonly=not self.create)
            conn.row_factory = sqlite3.Row
            try:
                return conn.execute(sql, args).fetchall()
            finally:
                conn.close()
        except sqlite3.Error as e:
            raise ProveviError(f"cannot read the evidence file {self.path}: {e}") from e

    def open_run(
        self,
        run_id: str,  # The new run's ID; it must not be in the file yet
        folder: Path,  # The run's evidence folder, where the files of the file store go too
    ) -> SqliteRunWriter:  # The writer of the run, to the file and the folder
        """Open a new run in the file and in its evidence folder.

        Raises ProveviError for a store opened to read, and EvidenceError for a run already in the file."""
        if not self.create:
            raise ProveviError(f"{self!r} was opened to read; open it with create=True to write runs")
        return SqliteRunWriter(self, run_id, folder, payloads=self.payload_store)

    def read_run(
        self,
        run_id: str,  # The run's ID
        folder: Path | None = None,  # Evidence folder for payloads; `None` uses the recorded path
    ) -> SqliteRecord:  # The run as the file holds it
        """Read a run back from the file. Raises RunNotFound when the file has no such run."""
        if not self._query("SELECT 1 FROM provevi_runs WHERE run_id = ?", (run_id,)):
            raise RunNotFound(f"no run {run_id!r} in {self.path}")
        return SqliteRecord(self, run_id, folder)

    def list_runs(self) -> list[str]:  # The run IDs, sorted, so oldest first
        """List the runs in the file."""
        return [r[0] for r in self._query("SELECT run_id FROM provevi_runs ORDER BY run_id")]

    def run_folder(
        self,
        run_id: str,  # The run's ID
    ) -> Path | None:  # The folder; `None` when the file has no such run
        """The run folder that the file records.

        The check does not cover it, so prove looks under the runs root first."""
        rows = self._query("SELECT folder FROM provevi_runs WHERE run_id = ?", (run_id,))
        return Path(rows[0][0]).parent if rows and rows[0][0] is not None else None

    # Queries across runs. Each returns plain values.

    def runs_reading(
        self,
        uri: str,  # A logical URI, or a pinned version of it
    ) -> list[str]:  # The run IDs, sorted
        """List the runs that staged a URI as an input.

        A run counts if it staged the URI or a pinned version of it, which is the URI followed by ``?``."""
        rows = self._query(
            "SELECT DISTINCT run_id FROM provevi_inputs WHERE uri = ? OR pinned = ? "
            "OR substr(uri, 1, length(?) + 1) = ? || '?' OR substr(pinned, 1, length(?) + 1) = ? || '?' "
            "ORDER BY run_id",
            (uri, uri, uri, uri, uri, uri),
        )
        return [r[0] for r in rows]

    def runs_of_experiment(
        self,
        experiment: str,  # An experiment's URI or name, or a pinned URI for one version
    ) -> list[str]:  # The run IDs, sorted
        """List the runs that named an experiment.

        Its URI or its name, such as acme/risk/dev/credit/q, gives the runs of every version; a pinned URI
        gives the runs of that version."""
        name = experiment.removeprefix("experiment://")
        if "?" in name:
            rows = self._query(
                "SELECT run_id FROM provevi_runs WHERE experiment_pin = ? ORDER BY run_id", (f"experiment://{name}",)
            )
        else:
            rows = self._query("SELECT run_id FROM provevi_runs WHERE experiment_id = ? ORDER BY run_id", (name,))
        return [r[0] for r in rows]

    def runs_of_project(
        self,
        project: str,  # A project URI, such as project://acme/risk/prod/revenue-assistant
    ) -> list[str]:  # The run IDs, sorted
        """List runs belonging to a project, either directly or through their pinned experiment version."""
        canon = project.split("?", 1)[0].rstrip("/")
        rows = self._query(
            "SELECT DISTINCT r.run_id FROM provevi_runs r "
            "LEFT JOIN provevi_experiment_versions v ON v.experiment_id = r.experiment_id AND v.pin = r.experiment_pin "
            "WHERE r.project_uri = ? OR v.project_uri = ? "
            "ORDER BY r.run_id",
            (canon, canon),
        )
        return [r[0] for r in rows]

    def runs_of_app(
        self,
        app: str,  # A user-facing 5-segment app:// URI
    ) -> list[str]:  # The run IDs, sorted
        """List runs belonging to a user-facing app:// URI."""
        canon = app.split("?", 1)[0].rstrip("/")
        rows = self._query(
            "SELECT DISTINCT run_id FROM provevi_runs WHERE app_uri = ? ORDER BY run_id",
            (canon,),
        )
        return [r[0] for r in rows]

    def runs_of_session(
        self,
        session_id: str,  # Multi-turn conversation or interaction session identifier
    ) -> list[str]:  # Matching run IDs ordered chronologically (oldest first)
        """List run IDs belonging to ``session_id`` ordered by ``started_at``, then ``run_id``."""
        clean = session_id.strip() if isinstance(session_id, str) else ""
        if not clean:
            return []
        rows = self._query(
            "SELECT run_id FROM provevi_runs WHERE session_id = ? ORDER BY started_at ASC, run_id ASC",
            (clean,),
        )
        return [r[0] for r in rows]

    def runs_of_surface(
        self,
        surface: str,  # Invocation surface identifier such as "cli", "react_app", or "api"
    ) -> list[str]:  # Matching run IDs ordered chronologically (oldest first)
        """List run IDs belonging to ``surface`` ordered by ``started_at``, then ``run_id``."""
        clean = surface.strip() if isinstance(surface, str) else ""
        if not clean:
            return []
        rows = self._query(
            "SELECT run_id FROM provevi_runs WHERE surface = ? ORDER BY started_at ASC, run_id ASC",
            (clean,),
        )
        return [r[0] for r in rows]

    def runs_of_execution(
        self,
        execution_id: str,  # Orchestrator execution ID linking multi-attempt runs
    ) -> list[str]:  # Matching run IDs ordered chronologically (oldest first)
        """List run IDs belonging to ``execution_id`` ordered by ``started_at``, then ``run_id``."""
        clean = execution_id.strip() if isinstance(execution_id, str) else ""
        if not clean:
            return []
        rows = self._query(
            "SELECT run_id FROM provevi_runs WHERE execution_id = ? ORDER BY started_at ASC, run_id ASC",
            (clean,),
        )
        return [r[0] for r in rows]

    def runs_of_profile(
        self,
        profile_uri: str,  # Logical profile:// folder URI (selector stripped automatically)
    ) -> list[str]:  # Matching run IDs, sorted
        """List runs whose ``profile_pin`` matches ``profile_uri`` or starts with ``profile_uri?at=``."""
        canon = profile_uri.split("?", 1)[0].rstrip("/")
        rows = self._query(
            "SELECT run_id FROM provevi_runs "
            "WHERE profile_pin = ? OR substr(profile_pin, 1, length(?) + 4) = ? || '?at=' "
            "ORDER BY run_id",
            (canon, canon, canon),
        )
        return [r[0] for r in rows]

    def runs_of_model(
        self,
        model_uri: str,  # Logical model:// URI (selector stripped automatically)
        *,
        pinned_model_id: str | None = None,  # Optional serving model ID for tenant-scoped fallback matches
        org: str | None = None,  # Required org scope for pinned_model_id fallback matches
        env: str | None = None,  # Required env scope for pinned_model_id fallback matches
    ) -> dict[str, list[str]]:  # Mapping with exact_uri and pinned_model_id sorted run ID lists
        """Find runs referencing ``model_uri`` directly, plus optional org/env-scoped ``pinned_model_id`` matches."""
        canon = model_uri.split("?", 1)[0].rstrip("/")
        exact_ids: set[str] = set()

        for row in self._query("SELECT run_id, value FROM provevi_run_params WHERE key = 'model'"):
            val = parse_assessment_value(row["value"])
            if isinstance(val, str):
                clean = val.strip()
                if clean == canon or clean.startswith(f"{canon}?"):
                    exact_ids.add(row["run_id"])

        for ev_row in self._query("SELECT run_id, data FROM provevi_events WHERE type = 'run_created'"):
            try:
                data = json.loads(ev_row["data"]) if isinstance(ev_row["data"], str) else {}
            except ValueError:
                continue
            if not isinstance(data, dict):
                continue
            for key in ("model_uri", "model_pinned"):
                val = data.get(key)
                if isinstance(val, str) and (val == canon or val.startswith(f"{canon}?")):
                    exact_ids.add(ev_row["run_id"])
                    break
            spec_doc = data.get("spec")
            if isinstance(spec_doc, dict):
                sm = spec_doc.get("model")
                if isinstance(sm, str) and (sm == canon or sm.startswith(f"{canon}?")):
                    exact_ids.add(ev_row["run_id"])

        pinned_ids: set[str] = set()
        if pinned_model_id and pinned_model_id.strip() and org and env:
            target_id = pinned_model_id.strip()
            scoped_rows = self._query(
                "SELECT r.run_id, p.value FROM provevi_runs r "
                "JOIN provevi_run_params p ON p.run_id = r.run_id AND p.key = 'model' "
                "WHERE r.org = ? AND r.env = ?",
                (org, env),
            )
            for row in scoped_rows:
                rid = row["run_id"]
                if rid in exact_ids:
                    continue
                val = parse_assessment_value(row["value"])
                if not isinstance(val, str):
                    continue
                clean = val.strip()
                if clean == target_id or clean.endswith(f"/{target_id}") or clean.endswith(f":{target_id}"):
                    pinned_ids.add(rid)

        return {
            "exact_uri": sorted(exact_ids),
            "pinned_model_id": sorted(pinned_ids),
        }

    def runs_of_image(
        self,
        image_uri: str,  # Logical image:// URI (selector stripped automatically)
        *,
        image_digest: str | None = None,  # Optional sha256:... OCI digest for org/env-scoped fallback matches
        org: str | None = None,  # Required org scope for image_digest fallback matches
        env: str | None = None,  # Required env scope for image_digest fallback matches
    ) -> dict[str, list[str]]:  # Mapping with exact_uri and image_digest sorted run ID lists
        """Find runs referencing ``image_uri`` on ``run_created``/``sandbox_started`` plus org/env digest matches."""
        canon = image_uri.split("?", 1)[0].rstrip("/")
        if canon.lower().endswith("/image.yaml"):
            canon = canon[: -len("/image.yaml")]
        exact_ids: set[str] = set()
        digest_ids: set[str] = set()
        target_digest = image_digest.strip().lower() if isinstance(image_digest, str) and image_digest.strip() else None

        rows = self._query(
            "SELECT e.run_id, r.org, r.env, e.data "
            "FROM provevi_events e JOIN provevi_runs r ON r.run_id = e.run_id "
            "WHERE e.type IN ('run_created', 'sandbox_started')"
        )
        for ev_row in rows:
            try:
                data = json.loads(ev_row["data"]) if isinstance(ev_row["data"], str) else {}
            except ValueError:
                continue
            if not isinstance(data, dict):
                continue
            rid = ev_row["run_id"]
            matched_exact = False
            org_env_ok = (org is None or ev_row["org"] == org) and (env is None or ev_row["env"] == env)
            if org_env_ok:
                for key in ("image_uri", "image_pinned_uri"):
                    val = data.get(key)
                    if isinstance(val, str):
                        clean_val = val.strip()
                        if clean_val == canon or clean_val.startswith(f"{canon}?"):
                            exact_ids.add(rid)
                            matched_exact = True
                            break
            if not matched_exact and target_digest and org and env and org_env_ok:
                ev_digest = data.get("image_digest")
                ev_resolved = data.get("image_resolved_ref")
                if isinstance(ev_digest, str) and ev_digest.strip().lower() == target_digest:
                    digest_ids.add(rid)
                elif isinstance(ev_resolved, str) and ev_resolved.strip().lower().endswith(f"@{target_digest}"):
                    digest_ids.add(rid)

        digest_ids -= exact_ids
        return {
            "exact_uri": sorted(exact_ids),
            "image_digest": sorted(digest_ids),
        }

    def model_usage(
        self,
        run_ids: list[str] | tuple[str, ...],  # Caller-supplied, broker-approved run IDs to aggregate
    ) -> dict[str, Any]:  # Usage summary with run_count, call_count, cost_usd and token totals
        """Aggregate ``model_called`` token counts and offline USD spend over the supplied ``run_ids``."""
        unique_ids = list(dict.fromkeys(r for r in run_ids if isinstance(r, str) and r))
        if not unique_ids:
            return {
                "run_count": 0,
                "call_count": 0,
                "cost_usd": 0.0,
                "input_tokens": 0,
                "output_tokens": 0,
                "cached_tokens": 0,
            }
        call_count = 0
        cost_usd = 0.0
        input_tokens = 0
        output_tokens = 0
        cached_tokens = 0
        for idx in range(0, len(unique_ids), 500):
            chunk = unique_ids[idx : idx + 500]
            marks = ", ".join("?" for _ in chunk)
            rows = self._query(
                f"SELECT data FROM provevi_events WHERE type = 'model_called' AND run_id IN ({marks})",
                tuple(chunk),
            )
            for row in rows:
                call_count += 1
                try:
                    data = json.loads(row["data"]) if isinstance(row["data"], str) else {}
                except ValueError:
                    continue
                if not isinstance(data, dict):
                    continue
                cost = data.get("cost_usd")
                if isinstance(cost, (int, float)) and not isinstance(cost, bool) and math.isfinite(cost):
                    cost_usd += float(cost)
                it = data.get("input_tokens")
                if isinstance(it, int) and not isinstance(it, bool):
                    input_tokens += it
                ot = data.get("output_tokens")
                if isinstance(ot, int) and not isinstance(ot, bool):
                    output_tokens += ot
                ct = data.get("cached_tokens")
                if isinstance(ct, int) and not isinstance(ct, bool):
                    cached_tokens += ct
        return {
            "run_count": len(unique_ids),
            "call_count": call_count,
            "cost_usd": round(cost_usd, 8),
            "input_tokens": input_tokens,
            "output_tokens": output_tokens,
            "cached_tokens": cached_tokens,
        }

    def runs_of_experiments(
        self,
        experiments: list[str] | tuple[str, ...],  # Experiment URIs or names to query together
    ) -> list[str]:  # The run IDs across those experiments, ordered chronologically
        """List runs across a set of compatible experiments, ordered chronologically.

        Raises ProveviError if any two found experiments are not compatible under
        `experiments_compatible()` (no shared `project` and no shared `type`)."""
        from .experiments import experiments_compatible

        names = sorted({e.split("?", 1)[0].removeprefix("experiment://").rstrip("/") for e in experiments if e})
        if not names:
            return []
        marks = ", ".join("?" for _ in names)
        if len(names) > 1:
            exp_rows = self._query(
                f"SELECT id, uri, project_uri, exp_type FROM provevi_experiments WHERE id IN ({marks}) ORDER BY id",
                tuple(names),
            )
            found = [{"uri": r["uri"], "project": r["project_uri"], "type": r["exp_type"]} for r in exp_rows]
            for i, left in enumerate(found):
                for right in found[i + 1 :]:
                    if not experiments_compatible(left, right):
                        raise ProveviError(
                            f"experiments {left['uri']} and {right['uri']} are not compatible (no shared app or type)"
                        )
        rows = self._query(
            f"SELECT run_id FROM provevi_runs WHERE experiment_id IN ({marks}) ORDER BY started_at, run_id",
            tuple(names),
        )
        return [r[0] for r in rows]

    def runs_of_agent(
        self,
        agent: str,  # An agent class, such as `acme/demo/dev/revenue-agent`
        version: str | None = None,  # The SHA-256 of a version's spec, or the start of it; `None` for every version
    ) -> list[str]:  # The run IDs, sorted
        """List the runs of an agent class, or of one version of it."""
        if version:
            rows = self._query(
                "SELECT run_id FROM provevi_runs WHERE agent_id = ? AND substr(spec_sha256, 1, ?) = ? ORDER BY run_id",
                (agent, len(version), version),
            )
        else:
            rows = self._query("SELECT run_id FROM provevi_runs WHERE agent_id = ? ORDER BY run_id", (agent,))
        return [r[0] for r in rows]

    def runs_of_agent_uri(
        self,
        agent_uri: str,  # Logical agent:// folder URI (selector and trailing slash ignored)
    ) -> list[str]:  # Matching run IDs, sorted
        """List runs whose run_created event references agent_uri or agent_pinned."""
        target = agent_uri.split("?", 1)[0].rstrip("/")
        matched: set[str] = set()
        for ev_row in self._query("SELECT run_id, data FROM provevi_events WHERE type = 'run_created'"):
            raw = ev_row["data"]
            if not isinstance(raw, str):
                continue
            try:
                ev_data = json.loads(raw)
            except ValueError:
                continue
            if not isinstance(ev_data, dict):
                continue
            au = ev_data.get("agent_uri")
            ap = ev_data.get("agent_pinned")
            if (isinstance(au, str) and au.split("?", 1)[0].rstrip("/") == target) or (
                isinstance(ap, str) and ap.split("?", 1)[0].rstrip("/") == target
            ):
                matched.add(str(ev_row["run_id"]))
        return sorted(matched)

    def runs_of_span(
        self,
        span_id: str,  # OpenTelemetry or evidence span identifier
    ) -> list[str]:  # Distinct owning run IDs, sorted
        """List distinct run IDs that recorded events with span_id."""
        rows = self._query("SELECT DISTINCT run_id FROM provevi_events WHERE span_id = ? ORDER BY run_id", (span_id,))
        return [str(r[0]) for r in rows if r[0]]

    def experiments(
        self,
        *,
        project: str | None = None,  # Optional project:// URI filter
        app: str | None = None,  # Deprecated alias for project filter
        exp_type: str | None = None,  # Optional compatibility type tag filter
    ) -> list[dict]:  # `id`, `uri`, `project`, `app`, `type`, `first_run`, `created_at`, `versions` and `runs`
        """List the experiments that runs named, optionally filtered by project or compatibility type."""
        clauses: list[str] = []
        args: list[Any] = []
        proj_filter = project if project is not None else app
        if proj_filter is not None:
            clauses.append("e.project_uri = ?")
            args.append(proj_filter.split("?", 1)[0].rstrip("/"))
        if exp_type is not None:
            clauses.append("e.exp_type = ?")
            args.append(exp_type)
        where = f"WHERE {' AND '.join(clauses)} " if clauses else ""
        rows = self._query(
            "SELECT e.id, e.uri, e.project_uri AS project, e.project_uri AS app, e.exp_type AS type, "
            "e.first_run, e.created_at, "
            "(SELECT count(*) FROM provevi_experiment_versions v WHERE v.experiment_id = e.id) AS versions, "
            "(SELECT count(*) FROM provevi_runs r WHERE r.experiment_id = e.id) AS runs "
            f"FROM provevi_experiments e {where}ORDER BY e.id",
            tuple(args),
        )
        return [dict(r) for r in rows]

    def comparable_experiments(
        self,
        experiment: str,  # An experiment's URI or name
    ) -> list[dict]:  # Other experiments sharing the same project or compatibility type, by ID
        """Return other experiments in the store whose runs are comparable with ``experiment``.

        Two experiments are comparable when they share the same non-empty ``project`` or the same ``type``."""
        name = experiment.split("?", 1)[0].removeprefix("experiment://")
        base = self._query("SELECT id, project_uri, exp_type FROM provevi_experiments WHERE id = ?", (name,))
        if not base:
            return []
        project_uri, exp_type = base[0]["project_uri"], base[0]["exp_type"]
        matchers: list[str] = []
        args: list[Any] = [name]
        if project_uri:
            matchers.append("e.project_uri = ?")
            args.append(project_uri)
        if exp_type:
            matchers.append("e.exp_type = ?")
            args.append(exp_type)
        if not matchers:
            return []
        rows = self._query(
            "SELECT e.id, e.uri, e.project_uri AS project, e.project_uri AS app, e.exp_type AS type, "
            "e.first_run, e.created_at, "
            "(SELECT count(*) FROM provevi_experiment_versions v WHERE v.experiment_id = e.id) AS versions, "
            "(SELECT count(*) FROM provevi_runs r WHERE r.experiment_id = e.id) AS runs "
            f"FROM provevi_experiments e WHERE e.id != ? AND ({' OR '.join(matchers)}) ORDER BY e.id",
            tuple(args),
        )
        return [dict(r) for r in rows]

    def experiment(
        self,
        experiment: str,  # An experiment's URI or name; a selector is ignored
    ) -> dict | None:  # Experiment dict with `versions` and their `runs`, or `None` if absent
        """Describe an experiment, with each version that runs reported, oldest first, and its runs.

        Returns id, uri, project, app, type, first_run, created_at and versions (each with pin, sha256,
        project, app, type, first_run, created_at and runs), or None when no run named it."""
        name = experiment.split("?", 1)[0].removeprefix("experiment://")
        rows = self._query(
            "SELECT id, uri, project_uri AS project, project_uri AS app, exp_type AS type, first_run, created_at "
            "FROM provevi_experiments WHERE id = ?",
            (name,),
        )
        if not rows:
            return None
        versions = []
        for v in self._query(
            "SELECT pin, sha256, project_uri AS project, project_uri AS app, exp_type AS type, first_run, created_at "
            "FROM provevi_experiment_versions WHERE experiment_id = ? ORDER BY created_at, first_run, pin",
            (name,),
        ):
            runs = [
                r[0]
                for r in self._query(
                    "SELECT run_id FROM provevi_runs WHERE experiment_id = ? AND experiment_pin = ? ORDER BY run_id",
                    (name, v["pin"]),
                )
            ]
            versions.append({**dict(v), "runs": runs})
        return {**dict(rows[0]), "versions": versions}

    def agents(self) -> list[dict]:  # `id`, `first_run`, `created_at`, `versions` and `runs` of each, by ID
        """The agent classes, each with its number of versions and of runs."""
        rows = self._query(
            "SELECT a.id, a.first_run, a.created_at, "
            "(SELECT count(*) FROM provevi_agent_versions v WHERE v.agent_id = a.id) AS versions, "
            "(SELECT count(*) FROM provevi_runs r WHERE r.agent_id = a.id) AS runs "
            "FROM provevi_agents a ORDER BY a.id"
        )
        return [dict(r) for r in rows]

    def agent(
        self,
        agent: str,  # An agent class: org/domain/env/name
    ) -> dict | None:  # Agent dict with `versions` and their `runs`, or `None` if absent
        """Describe an agent class, with each version, oldest first, and its runs.

        Returns the agent row and versions (each with spec_sha256, settings without secrets, first_run,
        created_at and runs), or None when there is none."""
        rows = self._query(
            "SELECT id, org, domain, env, name, first_run, created_at FROM provevi_agents WHERE id = ?", (agent,)
        )
        if not rows:
            return None
        versions = []
        for v in self._query(
            "SELECT spec_sha256, spec, first_run, created_at FROM provevi_agent_versions "
            "WHERE agent_id = ? ORDER BY created_at, first_run, spec_sha256",
            (agent,),
        ):
            runs = [
                r[0]
                for r in self._query(
                    "SELECT run_id FROM provevi_runs WHERE agent_id = ? AND spec_sha256 = ? ORDER BY run_id",
                    (agent, v["spec_sha256"]),
                )
            ]
            versions.append(
                {
                    "spec_sha256": v["spec_sha256"],
                    "settings": json.loads(v["spec"] or "{}"),
                    "first_run": v["first_run"],
                    "created_at": v["created_at"],
                    "runs": runs,
                }
            )
        return {**dict(rows[0]), "versions": versions}

    def run(
        self,
        run_id: str,  # The run's ID
    ) -> dict | None:  # The columns of the run's row and `params`; `None` when there is no such run
        """The run's row, and its settings as ``params``."""
        rows = self._query(
            "SELECT run_id, agent_id, spec_sha256, project_uri, project_sha256, app_uri, profile_pin, "
            "experiment_id, experiment_pin, experiment_sha256, org, domain, env, actor, status, started_at, "
            "ended_at, parent_run, session_id, surface, execution_id, run_kind, depends_on_runs, mode, folder, "
            "last_hash, manifest_sha256, sealed_at, bundle_uri, pinned_bundle "
            "FROM provevi_runs WHERE run_id = ?",
            (run_id,),
        )
        if not rows:
            return None
        params = self._query("SELECT key, value FROM provevi_run_params WHERE run_id = ? ORDER BY key", (run_id,))
        row = dict(rows[0])
        raw_deps = row.get("depends_on_runs")
        row["depends_on_runs"] = json.loads(raw_deps) if isinstance(raw_deps, str) and raw_deps else []
        return {**row, "params": {k: json.loads(v) for k, v in params}}

    def access(
        self,
        run_id: str,  # The run's ID
    ) -> list[dict]:  # `seq`, `time`, `decision` (`granted` or `denied`), `uri`, `mode` and `reason` of each
        """The grants and refusals of a run, in the order they happened."""
        rows = self._query(
            "SELECT seq, time, 'granted' AS decision, uri, mode, reason FROM provevi_grants WHERE run_id = ? "
            "UNION ALL SELECT seq, time, 'denied', uri, mode, reason FROM provevi_refusals WHERE run_id = ? "
            "ORDER BY seq",
            (run_id, run_id),
        )
        return [dict(r) for r in rows]

    def inputs(
        self,
        run_id: str,  # The run's ID
    ) -> list[dict]:  # `seq`, `uri`, `pinned`, `sha256`, `agent_path` and optional `role` of each
        """The inputs a run staged, in order."""
        rows = self._query(
            "SELECT i.seq, i.uri, i.pinned, i.sha256, i.agent_path, json_extract(e.data, '$.role') AS role "
            "FROM provevi_inputs i "
            "JOIN provevi_events e ON e.run_id = i.run_id AND e.seq = i.seq "
            "WHERE i.run_id = ? ORDER BY i.seq",
            (run_id,),
        )
        return [dict(r) for r in rows]

    def child_runs(
        self,
        run_id: str,  # Parent run ID
    ) -> list[str]:  # Child run IDs ordered by start time
        """List run IDs whose parent_run equals run_id."""
        rows = self._query(
            "SELECT run_id FROM provevi_runs WHERE parent_run = ? ORDER BY started_at, run_id",
            (run_id,),
        )
        return [r[0] for r in rows]

    def _execute_write(self, statements: list[tuple[str, tuple]]) -> int:
        """Run parameterized write statements in one IMMEDIATE transaction and return last rowcount."""
        if not self.create:
            raise ProveviError(f"evidence store {self.path} was opened read-only; reopen with create=True to write")
        try:
            conn = connect(self.path)
        except sqlite3.Error as e:
            raise ProveviError(f"cannot open the evidence file {self.path}: {e}") from e
        try:
            conn.execute("BEGIN IMMEDIATE")
            last_count = 0
            for sql, args in statements:
                cur = conn.execute(sql, args)
                last_count = cur.rowcount
            conn.execute("COMMIT")
            return last_count
        except BaseException as e:
            _rollback(conn)
            if isinstance(e, sqlite3.Error):
                raise ProveviError(f"cannot write the evidence file {self.path}: {e}") from e
            raise
        finally:
            conn.close()

    def record_assessment(
        self,
        *,
        target_kind: str,  # Either "run" or "span"
        target_id: str,  # Run ID or span ID being assessed
        name: str,  # Rubric or metric name, such as "accuracy"
        value: Any,  # JSON-serializable score, boolean or categorical label
        rationale: str | None = None,  # Optional explanation for the assessment
        source: str = "human",  # Provenance source: human, judge, code or imported
        created_by: str | None = None,  # Actor email or judge model identifier
        metadata: dict[str, Any] | None = None,  # Optional structured metadata (scale, judge_run_id)
        assessment_id: str | None = None,  # Optional explicit ID; None generates asmt-<hex>
    ) -> dict[str, Any]:  # Recorded assessment dictionary
        """Write one assessment row for a sealed or active run or span without mutating run evidence."""
        if target_kind not in ("run", "span"):
            raise ProveviError(f"target_kind must be 'run' or 'span', got {target_kind!r}")
        if not isinstance(target_id, str) or not target_id.strip():
            raise ProveviError("target_id must be a non-empty string")
        if not isinstance(name, str) or not name.strip():
            raise ProveviError("assessment name must be a non-empty string")
        if source not in ASSESSMENT_SOURCES:
            raise ProveviError(f"source must be one of {', '.join(ASSESSMENT_SOURCES)}, got {source!r}")
        if metadata is not None and not isinstance(metadata, dict):
            raise ProveviError("assessment metadata must be a mapping")

        def _check_finite(obj: Any, what: str) -> None:
            """Reject non-finite float values (NaN/Infinity) before writing JSON."""
            if isinstance(obj, float) and not math.isfinite(obj):
                raise ProveviError(f"assessment {what} must not contain non-finite float values")
            if isinstance(obj, dict):
                for v in obj.values():
                    _check_finite(v, what)
            elif isinstance(obj, (list, tuple)):
                for item in obj:
                    _check_finite(item, what)

        _check_finite(value, "value")
        if metadata is not None:
            _check_finite(metadata, "metadata")
        tid = target_id.strip()
        clean_name = name.strip()
        if target_kind == "run":
            if not self._query("SELECT 1 FROM provevi_runs WHERE run_id = ?", (tid,)):
                raise RunNotFound(f"no run {tid!r} in {self.path}")
        else:
            if not self._query("SELECT 1 FROM provevi_events WHERE span_id = ?", (tid,)):
                raise ProveviError(f"no span {tid!r} in {self.path}")
        aid = (
            assessment_id.strip()
            if isinstance(assessment_id, str) and assessment_id.strip()
            else f"asmt-{uuid.uuid4().hex[:12]}"
        )
        created_at = now()
        encoded_value = canonical(value) if value is not None else None
        stmts: list[tuple[str, tuple]] = [
            (
                "INSERT OR REPLACE INTO provevi_assessments "
                "(id, target_kind, target_id, name, value, rationale, source, created_by, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (aid, target_kind, tid, clean_name, encoded_value, rationale, source, created_by, created_at),
            )
        ]
        if metadata:
            stmts.append(
                (
                    "INSERT OR REPLACE INTO provevi_assessment_meta (assessment_id, metadata) VALUES (?, ?)",
                    (aid, canonical(metadata)),
                )
            )
        else:
            stmts.append(("DELETE FROM provevi_assessment_meta WHERE assessment_id = ?", (aid,)))
        self._execute_write(stmts)
        return {
            "id": aid,
            "target_kind": target_kind,
            "target_id": tid,
            "name": clean_name,
            "value": value,
            "rationale": rationale,
            "source": source,
            "created_by": created_by,
            "created_at": created_at,
            "metadata": dict(metadata) if metadata else {},
        }

    def assessments(
        self,
        *,
        run_id: str | None = None,  # Filter to assessments on run_id or its spans
        target_kind: str | None = None,  # Optional filter: "run" or "span"
        target_id: str | None = None,  # Optional exact target ID filter
        name: str | None = None,  # Optional metric name filter
        source: str | None = None,  # Optional source filter (human, judge, code, imported)
        experiment: str | None = None,  # Optional experiment URI or ID filter
    ) -> list[dict[str, Any]]:  # Matching assessments ordered by created_at, id
        """Query assessments with optional filters by run, target, metric name, source or experiment."""
        clauses: list[str] = []
        args: list[Any] = []
        if run_id is not None:
            clauses.append(
                "((a.target_kind = 'run' AND a.target_id = ?) OR "
                "(a.target_kind = 'span' AND a.target_id IN "
                "(SELECT span_id FROM provevi_events WHERE run_id = ? AND span_id IS NOT NULL)))"
            )
            args.extend([run_id, run_id])
        if target_kind is not None:
            clauses.append("a.target_kind = ?")
            args.append(target_kind)
        if target_id is not None:
            clauses.append("a.target_id = ?")
            args.append(target_id)
        if name is not None:
            clauses.append("a.name = ?")
            args.append(name)
        if source is not None:
            clauses.append("a.source = ?")
            args.append(source)
        if experiment is not None:
            exp_id = experiment.split("?", 1)[0].removeprefix("experiment://").rstrip("/")
            clauses.append(
                "((a.target_kind = 'run' AND a.target_id IN "
                "(SELECT run_id FROM provevi_runs WHERE experiment_id = ?)) OR "
                "(a.target_kind = 'span' AND a.target_id IN "
                "(SELECT e.span_id FROM provevi_events e JOIN provevi_runs r ON r.run_id = e.run_id "
                "WHERE r.experiment_id = ? AND e.span_id IS NOT NULL)))"
            )
            args.extend([exp_id, exp_id])
        where = f"WHERE {' AND '.join(clauses)} " if clauses else ""
        rows = self._query(
            "SELECT a.id, a.target_kind, a.target_id, a.name, a.value, a.rationale, a.source, "
            "a.created_by, a.created_at, m.metadata "
            "FROM provevi_assessments a "
            "LEFT JOIN provevi_assessment_meta m ON m.assessment_id = a.id "
            f"{where}ORDER BY a.created_at, a.id",
            tuple(args),
        )
        out: list[dict[str, Any]] = []
        for r in rows:
            meta = json.loads(r["metadata"]) if isinstance(r["metadata"], str) and r["metadata"] else {}
            out.append(
                {
                    "id": r["id"],
                    "target_kind": r["target_kind"],
                    "target_id": r["target_id"],
                    "name": r["name"],
                    "value": parse_assessment_value(r["value"]),
                    "rationale": r["rationale"],
                    "source": r["source"],
                    "created_by": r["created_by"],
                    "created_at": r["created_at"],
                    "metadata": meta,
                }
            )
        return out

    def assessment_target(
        self,
        assessment_id: str,  # Assessment identifier
    ) -> tuple[str, str] | None:  # `(target_kind, target_id)` tuple, or None when absent
        """Return `(target_kind, target_id)` for assessment_id, or None when absent."""
        rows = self._query("SELECT target_kind, target_id FROM provevi_assessments WHERE id = ?", (assessment_id,))
        if not rows:
            return None
        return str(rows[0][0]), str(rows[0][1])

    def delete_assessment(
        self,
        assessment_id: str,  # ID of the assessment to delete
    ) -> bool:  # True if an assessment row was removed
        """Delete one assessment and its metadata by ID."""
        deleted = self._execute_write(
            [
                ("DELETE FROM provevi_assessment_meta WHERE assessment_id = ?", (assessment_id,)),
                ("DELETE FROM provevi_assessments WHERE id = ?", (assessment_id,)),
            ]
        )
        return deleted > 0

    def record_pairwise(
        self,
        *,
        question_key: str,  # Prompt or question identifier shared by both runs
        run_a: str,  # First compared run ID
        run_b: str,  # Second compared run ID
        winner: str,  # One of PAIRWISE_WINNERS: a, b, tie, both_bad
        experiment: str | None = None,  # Optional experiment URI or ID; defaults to run_a's experiment
        rationale: str | None = None,  # Optional human or judge rationale
        created_by: str | None = None,  # Actor or judge identifier
        vote_id: str | None = None,  # Optional explicit ID; None generates pair-<hex>
    ) -> dict[str, Any]:  # Recorded pairwise vote dictionary
        """Record one blind A/B pairwise comparison vote between two runs."""
        if not isinstance(question_key, str) or not question_key.strip():
            raise ProveviError("question_key must be a non-empty string")
        if winner not in PAIRWISE_WINNERS:
            raise ProveviError(f"winner must be one of {', '.join(PAIRWISE_WINNERS)}, got {winner!r}")
        if run_a == run_b:
            raise ProveviError("pairwise vote requires two distinct run IDs")
        row_a = self._query("SELECT experiment_id, run_kind FROM provevi_runs WHERE run_id = ?", (run_a,))
        if not row_a:
            raise RunNotFound(f"no run {run_a!r} in {self.path}")
        row_b = self._query("SELECT run_kind FROM provevi_runs WHERE run_id = ?", (run_b,))
        if not row_b:
            raise RunNotFound(f"no run {run_b!r} in {self.path}")
        if row_a[0]["run_kind"] in ("dag", "judge") or row_b[0]["run_kind"] in ("dag", "judge"):
            raise ProveviError("cannot record pairwise vote on a DAG coordinator or judge run")
        exp_id = (
            experiment.split("?", 1)[0].removeprefix("experiment://").rstrip("/")
            if isinstance(experiment, str) and experiment.strip()
            else row_a[0]["experiment_id"]
        )
        pid = vote_id.strip() if isinstance(vote_id, str) and vote_id.strip() else f"pair-{uuid.uuid4().hex[:12]}"
        created_at = now()
        self._execute_write(
            [
                (
                    "INSERT OR REPLACE INTO provevi_pairwise "
                    "(id, experiment_id, question_key, run_a, run_b, winner, rationale, created_by, created_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (pid, exp_id, question_key.strip(), run_a, run_b, winner, rationale, created_by, created_at),
                )
            ]
        )
        return {
            "id": pid,
            "experiment_id": exp_id,
            "question_key": question_key.strip(),
            "run_a": run_a,
            "run_b": run_b,
            "winner": winner,
            "rationale": rationale,
            "created_by": created_by,
            "created_at": created_at,
        }

    def pairwise_votes(
        self,
        *,
        experiment: str | None = None,  # Optional experiment URI or ID filter
        question_key: str | None = None,  # Optional question key filter
        run_id: str | None = None,  # Optional filter for votes involving run_id
    ) -> list[dict[str, Any]]:  # Matching pairwise votes in chronological order
        """List pairwise comparison votes with optional filters."""
        clauses: list[str] = []
        args: list[Any] = []
        if experiment is not None:
            exp_id = experiment.split("?", 1)[0].removeprefix("experiment://").rstrip("/")
            clauses.append("experiment_id = ?")
            args.append(exp_id)
        if question_key is not None:
            clauses.append("question_key = ?")
            args.append(question_key)
        if run_id is not None:
            clauses.append("(run_a = ? OR run_b = ?)")
            args.extend([run_id, run_id])
        where = f"WHERE {' AND '.join(clauses)} " if clauses else ""
        rows = self._query(
            "SELECT id, experiment_id, question_key, run_a, run_b, winner, rationale, created_by, created_at "
            f"FROM provevi_pairwise {where}ORDER BY created_at, id",
            tuple(args),
        )
        return [dict(r) for r in rows]

    def elo_ratings(
        self,
        *,
        experiment: str | None = None,  # Optional experiment filter
        group_by: str = "agent",  # Player key: "agent", "model" or "run"
    ) -> list[dict[str, Any]]:  # Ranked Elo leaderboard rows
        """Compute Elo ratings from recorded pairwise votes grouped by agent, model or run."""
        if group_by not in ("agent", "model", "run"):
            raise ProveviError(f"group_by must be 'agent', 'model' or 'run', got {group_by!r}")
        votes = self.pairwise_votes(experiment=experiment)
        if not votes:
            return []
        run_ids = sorted({v["run_a"] for v in votes} | {v["run_b"] for v in votes})
        marks = ", ".join("?" for _ in run_ids)
        labels: dict[str, str] = {}
        if group_by == "run":
            labels = {rid: rid for rid in run_ids}
        elif group_by == "agent":
            for r in self._query(
                f"SELECT run_id, agent_id FROM provevi_runs WHERE run_id IN ({marks})", tuple(run_ids)
            ):
                labels[r["run_id"]] = r["agent_id"] or r["run_id"]
        else:
            for r in self._query(
                f"SELECT run_id, value FROM provevi_run_params WHERE key = 'model' AND run_id IN ({marks})",
                tuple(run_ids),
            ):
                val = parse_assessment_value(r["value"])
                labels[r["run_id"]] = str(val) if val else r["run_id"]
            for rid in run_ids:
                labels.setdefault(rid, rid)
        matches = [
            {
                "player_a": labels.get(v["run_a"], v["run_a"]),
                "player_b": labels.get(v["run_b"], v["run_b"]),
                "winner": v["winner"],
            }
            for v in votes
        ]
        return compute_elo(matches)

    def summary(
        self,
        *,
        org: str | None = None,  # Optional org filter
        domain: str | None = None,  # Optional domain filter
        env: str | None = None,  # Optional environment filter
        project: str | None = None,  # Optional project:// URI filter
        app: str | None = None,  # Optional user-facing app:// or legacy project URI filter
        experiment: str | None = None,  # Optional experiment URI or ID filter
        actor: str | None = None,  # Optional actor filter
    ) -> dict[str, Any]:  # Aggregated run counts, tokens, USD cost, latency percentiles, scores and agreement
        """Compute cross-run cost, token, latency, assessment score and Cohen's kappa rollups."""
        clauses: list[str] = ["r.run_kind NOT IN ('dag', 'judge')"]
        args: list[Any] = []
        for col, val in (("r.org", org), ("r.domain", domain), ("r.env", env), ("r.actor", actor)):
            if val is not None:
                clauses.append(f"{col} = ?")
                args.append(val)
        if project is not None:
            canon_proj = project.split("?", 1)[0].rstrip("/")
            clauses.append("(r.project_uri = ? OR v.project_uri = ?)")
            args.extend([canon_proj, canon_proj])
        if app is not None:
            canon_app = app.split("?", 1)[0].rstrip("/")
            clauses.append("(r.app_uri = ? OR r.project_uri = ? OR v.project_uri = ?)")
            args.extend([canon_app, canon_app, canon_app])
        if experiment is not None:
            exp_id = experiment.split("?", 1)[0].removeprefix("experiment://").rstrip("/")
            clauses.append("r.experiment_id = ?")
            args.append(exp_id)
        where = f"WHERE {' AND '.join(clauses)} " if clauses else ""
        run_rows = self._query(
            "SELECT DISTINCT r.run_id, r.agent_id, r.experiment_id, r.project_uri, r.app_uri, r.org, r.domain, r.env, "
            "r.actor, r.status, r.started_at, r.ended_at "
            "FROM provevi_runs r "
            "LEFT JOIN provevi_experiment_versions v ON v.experiment_id = r.experiment_id AND v.pin = r.experiment_pin "
            f"{where}ORDER BY r.started_at, r.run_id",
            tuple(args),
        )
        run_ids = [r["run_id"] for r in run_rows]
        if not run_ids:
            return {
                "total_runs": 0,
                "status_counts": {},
                "tokens": {"input_tokens": 0, "output_tokens": 0, "cached_tokens": 0, "reasoning_tokens": 0},
                "cost": {"total_cost_usd": 0.0, "saved_cache_cost_usd": 0.0},
                "latency_ms": {"p50": None, "p95": None, "mean": None, "count": 0},
                "by_group": [],
                "agreement": {},
            }

        marks = ", ".join("?" for _ in run_ids)
        models: dict[str, str] = {}
        for r in self._query(
            f"SELECT run_id, value FROM provevi_run_params WHERE key = 'model' AND run_id IN ({marks})",
            tuple(run_ids),
        ):
            val = parse_assessment_value(r["value"])
            if val:
                models[r["run_id"]] = str(val)

        # Aggregate tokens and offline USD costs from immutable model_called events.
        usage_by_run: dict[str, dict[str, float]] = {}
        for ev_row in self._query(
            f"SELECT run_id, data FROM provevi_events WHERE type = 'model_called' AND run_id IN ({marks})",
            tuple(run_ids),
        ):
            rid = ev_row["run_id"]
            bucket = usage_by_run.setdefault(
                rid,
                {
                    "input_tokens": 0.0,
                    "output_tokens": 0.0,
                    "cached_tokens": 0.0,
                    "reasoning_tokens": 0.0,
                    "cost_usd": 0.0,
                    "saved_cache_cost_usd": 0.0,
                },
            )
            data = json.loads(ev_row["data"]) if isinstance(ev_row["data"], str) else {}
            for key in ("input_tokens", "output_tokens", "cached_tokens", "reasoning_tokens"):
                v = data.get(key)
                if isinstance(v, int) and not isinstance(v, bool):
                    bucket[key] += v
            for key in ("cost_usd", "saved_cache_cost_usd"):
                v = data.get(key)
                if isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v):
                    bucket[key] += float(v)

        # Fetch assessments targeting these runs (run-level) for scoring and human-vs-judge agreement.
        asmt_rows = self._query(
            "SELECT a.target_kind, a.target_id, a.name, a.value, a.source, m.metadata "
            "FROM provevi_assessments a "
            "LEFT JOIN provevi_assessment_meta m ON m.assessment_id = a.id "
            f"WHERE a.target_kind = 'run' AND a.target_id IN ({marks}) ORDER BY a.created_at, a.id",
            tuple(run_ids),
        )

        def _finite_bound(raw: Any, default: float) -> float:
            """Return a finite float bound excluding bool, falling back to default."""
            if isinstance(raw, (int, float)) and not isinstance(raw, bool) and math.isfinite(raw):
                return float(raw)
            return default

        def _agreement_label(val: Any) -> str:
            """Normalize categorical, boolean and numeric values so equivalent ratings match."""
            if isinstance(val, bool):
                return "true" if val else "false"
            if isinstance(val, (int, float)):
                return f"{float(val):g}"
            text = str(val).strip()
            low = text.lower()
            if low in ("true", "false"):
                return low
            return text

        scores_by_run: dict[str, dict[str, list[float]]] = {}
        human_labels: dict[tuple[str, str], str] = {}
        judge_labels: dict[tuple[str, str], str] = {}
        for a in asmt_rows:
            decoded = parse_assessment_value(a["value"])
            meta = json.loads(a["metadata"]) if isinstance(a["metadata"], str) and a["metadata"] else {}
            s_min = _finite_bound(meta.get("scale_min"), 0.0)
            s_max = _finite_bound(meta.get("scale_max"), 1.0)
            num = numeric_score(decoded, scale_min=s_min, scale_max=s_max)
            if num is not None:
                scores_by_run.setdefault(a["target_id"], {}).setdefault(a["name"], []).append(num)
            if decoded is None:
                continue
            label_key = (a["target_id"], a["name"])
            if a["source"] == "human":
                human_labels[label_key] = _agreement_label(decoded)
            elif a["source"] == "judge":
                judge_labels[label_key] = _agreement_label(decoded)

        def _duration_ms(start_s: str | None, end_s: str | None) -> float | None:
            """Return elapsed milliseconds between ISO timestamps, or None if unavailable."""
            if not start_s or not end_s:
                return None
            try:
                t0 = datetime.fromisoformat(start_s.replace("Z", "+00:00"))
                t1 = datetime.fromisoformat(end_s.replace("Z", "+00:00"))
                if t0.tzinfo is None:
                    t0 = t0.replace(tzinfo=timezone.utc)
                if t1.tzinfo is None:
                    t1 = t1.replace(tzinfo=timezone.utc)
                return max(0.0, (t1 - t0).total_seconds() * 1000.0)
            except ValueError:
                return None

        status_counts: dict[str, int] = {}
        all_latencies: list[float] = []
        tot_tokens = {"input_tokens": 0, "output_tokens": 0, "cached_tokens": 0, "reasoning_tokens": 0}
        tot_cost = 0.0
        tot_saved = 0.0
        groups: dict[tuple[str | None, str | None, str | None], dict[str, Any]] = {}

        for r in run_rows:
            rid = r["run_id"]
            st = r["status"]
            status_counts[st] = status_counts.get(st, 0) + 1
            dur = _duration_ms(r["started_at"], r["ended_at"])
            if dur is not None:
                all_latencies.append(dur)
            u = usage_by_run.get(rid, {})
            in_tok = int(u.get("input_tokens", 0))
            out_tok = int(u.get("output_tokens", 0))
            cache_tok = int(u.get("cached_tokens", 0))
            reas_tok = int(u.get("reasoning_tokens", 0))
            c_usd = float(u.get("cost_usd", 0.0))
            s_usd = float(u.get("saved_cache_cost_usd", 0.0))
            tot_tokens["input_tokens"] += in_tok
            tot_tokens["output_tokens"] += out_tok
            tot_tokens["cached_tokens"] += cache_tok
            tot_tokens["reasoning_tokens"] += reas_tok
            tot_cost += c_usd
            tot_saved += s_usd

            gkey = (r["experiment_id"], r["agent_id"], models.get(rid))
            grp = groups.setdefault(
                gkey,
                {
                    "experiment_id": gkey[0],
                    "agent_id": gkey[1],
                    "model": gkey[2],
                    "runs": 0,
                    "completed": 0,
                    "failed": 0,
                    "input_tokens": 0,
                    "output_tokens": 0,
                    "cached_tokens": 0,
                    "reasoning_tokens": 0,
                    "cost_usd": 0.0,
                    "saved_cache_cost_usd": 0.0,
                    "_latencies": [],
                    "_scores": {},
                },
            )
            grp["runs"] += 1
            if st == "completed":
                grp["completed"] += 1
            elif st in ("failed", "cancelled", "incomplete"):
                grp["failed"] += 1
            grp["input_tokens"] += in_tok
            grp["output_tokens"] += out_tok
            grp["cached_tokens"] += cache_tok
            grp["reasoning_tokens"] += reas_tok
            grp["cost_usd"] += c_usd
            grp["saved_cache_cost_usd"] += s_usd
            if dur is not None:
                grp["_latencies"].append(dur)
            for m_name, vals in scores_by_run.get(rid, {}).items():
                grp["_scores"].setdefault(m_name, []).extend(vals)

        by_group: list[dict[str, Any]] = []
        for grp in groups.values():
            metric_means = {k: round(sum(v) / len(v), 4) for k, v in sorted(grp["_scores"].items()) if v}
            composite = round(sum(metric_means.values()) / len(metric_means), 4) if metric_means else None
            by_group.append(
                {
                    "experiment_id": grp["experiment_id"],
                    "agent_id": grp["agent_id"],
                    "model": grp["model"],
                    "runs": grp["runs"],
                    "completed": grp["completed"],
                    "failed": grp["failed"],
                    "input_tokens": grp["input_tokens"],
                    "output_tokens": grp["output_tokens"],
                    "cached_tokens": grp["cached_tokens"],
                    "reasoning_tokens": grp["reasoning_tokens"],
                    "cost_usd": round(grp["cost_usd"], 8),
                    "saved_cache_cost_usd": round(grp["saved_cache_cost_usd"], 8),
                    "latency_p50_ms": percentile(grp["_latencies"], 50.0),
                    "latency_p95_ms": percentile(grp["_latencies"], 95.0),
                    "scores": metric_means,
                    "composite_score": composite,
                }
            )
        by_group.sort(
            key=lambda item: (
                -(item["composite_score"] if item["composite_score"] is not None else -1.0),
                item["cost_usd"],
                item["experiment_id"] or "",
                item["agent_id"] or "",
            )
        )

        # Human vs judge agreement per metric name.
        pairs_by_metric: dict[str, list[tuple[str, str]]] = {}
        for (rid, m_name), h_lbl in human_labels.items():
            if (rid, m_name) in judge_labels:
                pairs_by_metric.setdefault(m_name, []).append((h_lbl, judge_labels[(rid, m_name)]))
        agreement = {m_name: cohens_kappa(pairs) for m_name, pairs in sorted(pairs_by_metric.items())}

        return {
            "total_runs": len(run_ids),
            "status_counts": status_counts,
            "tokens": tot_tokens,
            "cost": {
                "total_cost_usd": round(tot_cost, 8),
                "saved_cache_cost_usd": round(tot_saved, 8),
            },
            "latency_ms": {
                "p50": percentile(all_latencies, 50.0),
                "p95": percentile(all_latencies, 95.0),
                "mean": round(sum(all_latencies) / len(all_latencies), 3) if all_latencies else None,
                "count": len(all_latencies),
            },
            "by_group": by_group,
            "agreement": agreement,
        }


class SqliteRunWriter(RunWriter):
    """Writes one run to the file and to the run's evidence folder.

    An event counts as written when both hold it. The row is committed only after the line is in events.jsonl,
    and if the commit fails, the line is cut from the file again. If the process dies between the two, the
    file holds one more line than the rows, and the check against the store reports it."""

    def __init__(
        self,
        store: SqliteStore,  # The store to write to
        run_id: str,  # The new run's ID; a run already in the file raises EvidenceError
        folder: Path,  # The run's evidence folder
        *,
        payloads: PayloadStore | None = None,  # Custom payload store; None uses FilePayloadStore under folder/payloads
    ):
        self.store = store
        self.run_id = run_id
        self.folder = Path(folder)
        self._lock = threading.Lock()
        try:
            conn = connect(store.path)
        except sqlite3.Error as e:
            raise ProveviError(f"cannot open the evidence file {store.path}: {e}") from e
        try:
            conn.execute(
                "INSERT INTO provevi_runs (run_id, status, started_at, folder) VALUES (?, ?, ?, ?)",
                (run_id, "open", now(), str(self.folder.resolve())),
            )
        except sqlite3.IntegrityError:
            conn.close()
            raise EvidenceError(f"the run {run_id} is already in {store.path}") from None
        except BaseException:
            conn.close()
            raise
        self._conn: sqlite3.Connection | None = conn
        self._sealed = False
        self.files = FileRunWriter(self.folder, payloads=payloads)

    @property
    def writes_local_files(self) -> bool:
        """True because SqliteRunWriter mirrors events.jsonl and manifest.json to disk."""
        return True

    def _reconnect(self, conn: sqlite3.Connection) -> None:
        """The rollback failed, so the connection is still in a transaction.
        Closing it ends the transaction; a new one starts clean. If that
        fails, the next write tries again."""
        self._conn = None
        try:
            conn.close()
        except sqlite3.Error:
            pass
        try:
            self._conn = connect(self.store.path)
        except (sqlite3.Error, ProveviError):
            pass

    @property
    def payloads(self):
        """The payload store in the run folder, as a file store's writer has."""
        return self.files.payloads

    def _write(self, statements: list[tuple[str, tuple]], then=None):
        """Run statements and then(undo) in one transaction. then writes the
        files, and adds to undo what takes its writes back."""
        undo: list = []
        with self._lock:
            if self._sealed:
                raise EvidenceError(f"the evidence of {self.run_id} is sealed")
            if self._conn is None:  # a reconnect failed before; try once more
                self._conn = connect(self.store.path)
            conn = self._conn
            conn.execute("BEGIN IMMEDIATE")
            try:
                for sql, args in statements:
                    conn.execute(sql, args)
                result = then(undo) if then else None
                conn.execute("COMMIT")
            except BaseException:
                try:
                    _rollback(conn)
                except BaseException:
                    pass  # the first error is the one to raise
                finally:
                    for u in reversed(undo):
                        u()
                    if conn.in_transaction:
                        self._reconnect(conn)
                raise
            return result

    def append(
        self,
        line: str,  # One event line, with no newline
    ) -> None:  # Commits the rows after the line is in the file; ValueError or TypeError for a line that is no event
        """Write an event's rows and its line in events.jsonl, both or neither.

        Raises EvidenceError once the run is sealed."""
        event = EvidenceEvent.from_line(line)
        data = event.data
        statements = [
            (
                "INSERT INTO provevi_events VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    event.run_id,
                    event.seq,
                    line,
                    event.time,
                    event.type,
                    event.component,
                    event.actor,
                    canonical(data),
                    event.payload,
                    event.confidence,
                    event.prev,
                    data.get("trace_id"),
                    data.get("span_id"),
                ),
            )
        ]
        statements += [
            ("INSERT INTO provevi_event_refs VALUES (?, ?, ?, ?)", (event.run_id, event.seq, n, uri))
            for n, uri in enumerate(event.refs)
        ]
        if event.type == "run_created":
            statements += self._created(event)
        elif event.type in ENDINGS:
            statements.append(
                (
                    "UPDATE provevi_runs SET status = ?, ended_at = ? WHERE run_id = ?",
                    (event.type.removeprefix("run_"), event.time, self.run_id),
                )
            )

        def write_line(undo):
            """Append the event line to events.jsonl and register its rollback."""
            path = self.folder / "events.jsonl"
            size = path.stat().st_size if path.exists() else 0
            undo.append(lambda: os.truncate(path, size))
            self.files.append(line)

        self._write(statements, then=write_line)

    def _created(self, event: EvidenceEvent) -> list[tuple[str, tuple]]:
        """Build SQL statements for a run_created event."""
        want = derive(event, None, False)
        run = want["run"]
        out = _agent_rows(want, self.run_id, event)
        out.append(
            (
                "UPDATE provevi_runs SET agent_id = ?, spec_sha256 = ?, project_uri = ?, project_sha256 = ?, "
                "app_uri = ?, profile_pin = ?, experiment_id = ?, experiment_pin = ?, experiment_sha256 = ?, "
                "org = ?, domain = ?, env = ?, actor = ?, mode = ?, parent_run = ?, session_id = ?, surface = ?, "
                "execution_id = ?, run_kind = ?, depends_on_runs = ?, started_at = ? WHERE run_id = ?",
                (
                    run["agent_id"],
                    run["spec_sha256"],
                    run["project_uri"],
                    run["project_sha256"],
                    run["app_uri"],
                    run["profile_pin"],
                    run["experiment_id"],
                    run["experiment_pin"],
                    run["experiment_sha256"],
                    run["org"],
                    run["domain"],
                    run["env"],
                    run["actor"],
                    run["mode"],
                    run["parent_run"],
                    run["session_id"],
                    run["surface"],
                    run["execution_id"],
                    run["run_kind"],
                    run["depends_on_runs"],
                    run["started_at"],
                    self.run_id,
                ),
            )
        )
        out += [
            ("INSERT OR REPLACE INTO provevi_run_params VALUES (?, ?, ?)", (self.run_id, k, v))
            for k, v in want["params"].items()
        ]
        return out

    def close(self) -> None:  # Flushes events.jsonl to disk and closes it
        """Close events.jsonl."""
        self.files.close()

    def put_payload(
        self,
        data: bytes | str,  # The payload; a text is stored as UTF-8
    ) -> str:  # The payload's SHA-256
        """Store a payload once through the configured PayloadStore, and record its hash, size and place."""
        raw = data.encode() if isinstance(data, str) else data
        digest = sha256_bytes(raw)
        ps = self.files.payloads
        file_dest = (ps.root / digest) if isinstance(ps, FilePayloadStore) else None
        location = ps.location(digest)

        def write_file(undo):
            """Write the payload and register file rollback when backed by FilePayloadStore."""
            if file_dest is not None and not file_dest.exists():
                undo.append(lambda: file_dest.unlink(missing_ok=True))
            self.files.put_payload(raw)

        self._write(
            [
                (
                    "INSERT OR IGNORE INTO provevi_payloads VALUES (?, ?, ?, ?)",
                    (self.run_id, digest, len(raw), location),
                )
            ],
            then=write_file,
        )
        return digest

    def get_payload(
        self,
        digest: str,  # The payload's SHA-256
    ) -> bytes:  # The payload, from the run folder
        """Read a payload from the run folder's payloads/."""
        return self.files.get_payload(digest)

    def payload_names(self) -> list[str]:  # The SHA-256 of each payload the file records, sorted
        """The payloads of the run, as the file records them."""
        rows = self.store._query("SELECT sha256 FROM provevi_payloads WHERE run_id = ? ORDER BY sha256", (self.run_id,))
        return [r[0] for r in rows]

    def seal(
        self,
        manifest: dict,  # The manifest the recorder made
    ) -> None:  # Writes both, or neither, and closes the connection
        """Write manifest.json and record the manifest in the run's row. No write comes after."""
        path = self.folder / "manifest.json"

        def write_files(undo):
            """Write manifest.json and update the sealed manifest columns."""
            if not path.exists():
                undo.append(lambda: path.unlink(missing_ok=True))
            self.files.seal(manifest)
            raw = path.read_bytes()
            self._conn.execute(
                "UPDATE provevi_runs SET last_hash = ?, manifest = ?, manifest_sha256 = ?, sealed_at = ?, "
                "status = CASE WHEN status = 'open' THEN 'incomplete' ELSE status END WHERE run_id = ?",
                (manifest.get("last"), raw.decode(), sha256_bytes(raw), now(), self.run_id),
            )

        self._write([], then=write_files)
        with self._lock:
            conn, self._conn, self._sealed = self._conn, None, True
        if conn is not None:
            conn.close()

    def manifest(self) -> dict:  # The manifest the file records
        """The manifest recorded by seal. Raises EvidenceError before the seal."""
        rows = self.store._query("SELECT manifest FROM provevi_runs WHERE run_id = ?", (self.run_id,))
        if not rows or rows[0][0] is None:
            raise EvidenceError(f"the evidence of {self.run_id} is not sealed")
        return json.loads(rows[0][0])

    def record_bundle(
        self,
        uri: str | None,  # The URI the bundle was committed at; `None` when it was not committed
        pinned: str | None,  # The URI pinned to the commit; `None` when it was not committed
    ) -> None:  # Sets the run's `bundle_uri` and `pinned_bundle`
        """Record where the run's bundle was committed, in the run's row."""
        conn = connect(self.store.path)
        try:
            conn.execute(
                "UPDATE provevi_runs SET bundle_uri = ?, pinned_bundle = ? WHERE run_id = ?", (uri, pinned, self.run_id)
            )
        finally:
            conn.close()


class SqliteRecord(RunRecord):
    """A run as the file holds it, for the checks.

    Besides the chain, it checks every column that the events imply, so a changed column fails as a changed
    line does. A file it cannot read raises EvidenceError."""

    def __init__(
        self,
        store: SqliteStore,  # The store that holds the run
        run_id: str,  # The run's ID
        folder: Path | None = None,  # Evidence folder for payloads; `None` uses the recorded path
    ):
        self.store = store
        self.run_id = run_id
        self.folder = Path(folder) if folder is not None else None
        self.where = f"{store.path} run {run_id}"

    def _q(self, sql: str, args: tuple = ()) -> list[sqlite3.Row]:
        """Execute a query on the store, converting ProveviError to EvidenceError."""
        try:
            return self.store._query(sql, args)
        except ProveviError as e:
            raise EvidenceError(f"cannot read {self.where}: {e.__cause__ or e}") from e

    def lines(self) -> list[str]:  # The line of each event row, by seq
        """The event lines, in order. Raises EvidenceError if they cannot be read."""
        rows = self._q("SELECT seq, line FROM provevi_events WHERE run_id = ? ORDER BY seq", (self.run_id,))
        for seq, line in rows:
            if not isinstance(line, str):
                raise EvidenceError(f"row {seq} of {self.where}: the line is not text")
        return [r[1] for r in rows]

    def manifest_bytes(self) -> bytes | None:  # The manifest the run's row holds, in UTF-8; `None` before the seal
        """The manifest as the file holds it."""
        rows = self._q("SELECT manifest FROM provevi_runs WHERE run_id = ?", (self.run_id,))
        if not rows or rows[0][0] is None:
            return None
        if not isinstance(rows[0][0], str):
            raise EvidenceError(f"the manifest of {self.where} is not text")
        return rows[0][0].encode()

    def _payload_path(self, name: str) -> Path | None:
        """Resolve the local file path of a payload by SHA-256."""
        if self.folder is not None:
            return self.folder / "payloads" / name
        rows = self._q("SELECT location FROM provevi_payloads WHERE run_id = ? AND sha256 = ?", (self.run_id, name))
        return Path(rows[0][0]) if rows and isinstance(rows[0][0], str) else None

    def payload_digest(
        self,
        name: str,  # The payload's SHA-256, as an event names it
    ) -> str | None:  # The SHA-256 of its file's bytes; `None` when absent, unrecorded or rejected as unsafe
        """Hash the payload called name, rejecting symlinks and path traversal. May raise OSError."""
        if not name or "/" in name or "\\" in name or name in {".", ".."} or "\x00" in name:
            return None
        if not self._q("SELECT 1 FROM provevi_payloads WHERE run_id = ? AND sha256 = ?", (self.run_id, name)):
            return None
        if self.store.payload_store is not None:
            try:
                return sha256_bytes(self.store.payload_store.get(name))
            except (KeyError, FileNotFoundError):
                return None
        if self.folder is not None:
            resolved = _safe_local_payload_path(self.folder / "payloads", name, check_evidence_ancestors=True)
            return sha256_bytes(resolved.read_bytes()) if resolved is not None else None
        p = self._payload_path(name)
        if p is None or p.name != name:
            return None
        resolved = _safe_local_payload_path(p.parent, p.name, check_evidence_ancestors=True)
        return sha256_bytes(resolved.read_bytes()) if resolved is not None else None

    def assessments(self) -> list[dict]:  # Assessment rows for this run and its spans
        """The assessments of this run, and of its spans, in the order they were made.

        Each dict holds id, target_kind, target_id, name, value, rationale, source, created_by and
        created_at."""
        rows = self._q(
            "SELECT a.id, a.target_kind, a.target_id, a.name, a.value, a.rationale, a.source, a.created_by, "
            "a.created_at FROM provevi_assessments a WHERE (a.target_kind = 'run' AND a.target_id = ?) "
            "OR (a.target_kind = 'span' AND a.target_id IN (SELECT span_id FROM provevi_events "
            "WHERE run_id = ? AND span_id IS NOT NULL)) ORDER BY a.created_at, a.id",
            (self.run_id, self.run_id),
        )
        return [dict(r) for r in rows]

    def payload_bytes(
        self,
        name: str,  # The payload's SHA-256
    ) -> bytes | None:  # Its file's bytes; `None` when the file does not record it or it is not a regular file
        """Read the payload called name, if the file records it, rejecting symlinks and path traversal."""
        if not name or "\x00" in name or "/" in name or "\\" in name or name in {".", ".."}:
            return None
        if not self._q("SELECT 1 FROM provevi_payloads WHERE run_id = ? AND sha256 = ?", (self.run_id, name)):
            return None
        if self.store.payload_store is not None:
            try:
                return self.store.payload_store.get(name)
            except (KeyError, OSError):
                return None
        if self.folder is not None:
            resolved = _safe_local_payload_path(self.folder / "payloads", name, check_evidence_ancestors=True)
            return resolved.read_bytes() if resolved is not None else None
        p = self._payload_path(name)
        if p is None or p.name != name:
            return None
        resolved = _safe_local_payload_path(p.parent, p.name, check_evidence_ancestors=True)
        return resolved.read_bytes() if resolved is not None else None

    def payload_files(self) -> tuple[set[str], list[str]]:  # The digests, and no problems
        """The payloads the file records for the run."""
        rows = self._q("SELECT sha256 FROM provevi_payloads WHERE run_id = ?", (self.run_id,))
        return {str(r[0]) for r in rows}, []

    def problems(self) -> list[str]:  # One line each; empty when every row matches
        """Find the rows that do not match their line, and the stored values that differ from what the events imply."""
        try:
            conn = connect(self.store.path, readonly=not self.store.create)
            try:
                problems = [f"the schema: {p}" for p in schema_problems(conn)]
            finally:
                conn.close()
        except (sqlite3.Error, ProveviError) as e:
            raise EvidenceError(f"cannot read {self.where}: {e}") from e
        rows = self._q(
            "SELECT seq, line, time, type, component, actor, data, payload, confidence, prev, trace_id, "
            "span_id FROM provevi_events WHERE run_id = ? ORDER BY seq",
            (self.run_id,),
        )
        refs: dict[int, list[str]] = {}
        for seq, uri in self._q(
            "SELECT seq, uri FROM provevi_event_refs WHERE run_id = ? ORDER BY seq, n", (self.run_id,)
        ):
            refs.setdefault(seq, []).append(uri)
        events = []
        for row in rows:
            try:
                e = EvidenceEvent.from_line(row["line"])
            except (ValueError, TypeError):
                continue  # the chain check reports the line
            events.append(e)
            columns = tuple(row)[2:]
            if (
                columns
                != (
                    e.time,
                    e.type,
                    e.component,
                    e.actor,
                    canonical(e.data),
                    e.payload,
                    e.confidence,
                    e.prev,
                    e.data.get("trace_id"),
                    e.data.get("span_id"),
                )
                or row["seq"] != e.seq
            ):
                problems.append(f"row {row['seq']}: its columns differ from its line")
            if refs.pop(row["seq"], []) != list(e.refs):
                problems.append(f"row {row['seq']}: its refs differ from its line")
        problems += [f"refs of row {seq} have no event" for seq in sorted(refs)]
        run = self._q("SELECT * FROM provevi_runs WHERE run_id = ?", (self.run_id,))
        if not run:
            return problems + [f"no run {self.run_id} in the runs table"]
        run = dict(run[0])
        created = next((e for e in events if e.type == "run_created"), None)
        ending = events[-1] if events and events[-1].type in ENDINGS else None
        want = derive(created, ending, run["manifest"] is not None)
        for col, value in want["run"].items():
            if run[col] != value:
                problems.append(f"the run's {col} is {run[col]!r}, and its events say {value!r}")
        params = {
            k: v for k, v in self._q("SELECT key, value FROM provevi_run_params WHERE run_id = ?", (self.run_id,))
        }
        if params != want["params"]:
            problems.append("the run's settings differ from its run_created event")
        if want["agent"] is not None:
            got = self._q("SELECT id, org, domain, env, name FROM provevi_agents WHERE id = ?", (want["agent"]["id"],))
            if not got or dict(got[0]) != want["agent"]:
                problems.append(f"the agent class {want['agent']['id']} is missing or differs from the run's")
            elif want["run"]["spec_sha256"] is not None:
                got = self._q(
                    "SELECT spec FROM provevi_agent_versions WHERE agent_id = ? AND spec_sha256 = ?",
                    (want["agent"]["id"], want["run"]["spec_sha256"]),
                )
                kept = canonical({k: v for k, v in want["spec"].items() if k in PARAMS})
                if not got:
                    problems.append(f"the version {want['run']['spec_sha256']} of {want['agent']['id']} is missing")
                elif got[0][0] != kept:
                    problems.append(
                        f"the settings of the version {want['run']['spec_sha256']} of "
                        f"{want['agent']['id']} differ from the run's"
                    )
        if want["experiment"] is not None:
            exp_id = want["experiment"]["id"]
            got = self._q("SELECT id, uri, project_uri, exp_type FROM provevi_experiments WHERE id = ?", (exp_id,))
            latest_rows = self._q(
                "SELECT e.line FROM provevi_events e "
                "JOIN provevi_runs r ON r.run_id = e.run_id "
                "WHERE r.experiment_id = ? AND e.type = 'run_created' "
                "ORDER BY e.time DESC, e.run_id DESC LIMIT 1",
                (exp_id,),
            )
            latest_exp = want["experiment"]
            if latest_rows and isinstance(latest_rows[0]["line"], str):
                try:
                    latest_ev = EvidenceEvent.from_line(latest_rows[0]["line"])
                    derived_latest = derive(latest_ev, None, False)["experiment"]
                    if derived_latest is not None:
                        latest_exp = derived_latest
                except (ValueError, TypeError):
                    pass
            if not got or dict(got[0]) != latest_exp:
                problems.append(f"the experiment {exp_id} is missing or differs from the run's")
        if want["experiment_version"] is not None:
            v = want["experiment_version"]
            got = self._q(
                "SELECT experiment_id, pin, sha256, project_uri, exp_type FROM provevi_experiment_versions "
                "WHERE experiment_id = ? AND pin = ?",
                (v["experiment_id"], v["pin"]),
            )
            if not got or dict(got[0]) != v:
                problems.append(f"the version {v['pin']} of the experiment is missing or differs from the run's")
        for digest, size in self._q("SELECT sha256, size FROM provevi_payloads WHERE run_id = ?", (self.run_id,)):
            p = self._payload_path(str(digest))
            if p is not None and p.is_file() and p.stat().st_size != size:
                problems.append(f"payload {digest}: its size is not {size}")
        if run["manifest"] is not None and isinstance(run["manifest"], str):
            if run["manifest_sha256"] != sha256_bytes(run["manifest"].encode()):
                problems.append("the run's manifest hash differs from its manifest")
            try:
                if json.loads(run["manifest"]).get("last") != run["last_hash"]:
                    problems.append("the run's last hash differs from its manifest")
            except (ValueError, AttributeError, RecursionError):
                pass  # the manifest check reports it
        return problems
