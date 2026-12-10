"""Experiments in the catalog, agent classes from the runs, and the store's schema 2."""

import json
import sqlite3
from pathlib import Path

import boto3
import pytest
import yaml
from moto import mock_aws

import provevi.sqlite
from provcat import Catalog
from provevi import (
    EvidenceEvent,
    Experiment,
    ProveviError,
    SqliteStore,
    read_experiment,
    sha256_bytes,
    verify_run,
    write_experiment,
)
from provevi.cli import main
from provevi.sqlite import MIGRATIONS, connect, spec_sha256

EXP = "experiment://acme/risk/dev/credit/q"
SCHEMES = {
    "experiment": {
        "parts": ["org", "domain", "env", "project", "name"],
        "rest": "path",
        "target": "s3://exps/{ref}/{org}/{domain}/{env}/{project}/{name}/{path}",
        "ref": "main",
    }
}
SPEC = {
    "name": "q",
    "backend": "litellm",
    "model": "m",
    "prompt": "What was revenue?",
    "instructions": "Be brief.",
    "inputs": [{"uri": "file:///tmp/a.txt", "name": None}],
    "tools": [],
    "settings": {"temperature": 0},
    "limits": {},
    "stream": False,
}
EVAL = Experiment(
    "agent-eval", "Does a retrieval step raise accuracy?", ("data+table://acme/risk/dev/evals/q",), ("accuracy",)
)


@pytest.fixture
def aws(monkeypatch):
    for k, v in {"AWS_ACCESS_KEY_ID": "x", "AWS_SECRET_ACCESS_KEY": "x", "AWS_DEFAULT_REGION": "us-east-1"}.items():
        monkeypatch.setenv(k, v)
    with mock_aws():
        s3 = boto3.client("s3")
        s3.create_bucket(Bucket="exps")
        s3.put_bucket_versioning(Bucket="exps", VersioningConfiguration={"Status": "Enabled"})
        yield s3


@pytest.fixture
def catalog(aws, tmp_path):
    return Catalog({"schemes": SCHEMES}, cache_root=tmp_path / "cache")


def config_file(tmp_path) -> str:
    path = tmp_path / "provcat.yaml"
    path.write_text(yaml.safe_dump({"schemes": SCHEMES, "cache": {"root": str(tmp_path / "cache")}}))
    return str(path)


def write_run(store, root: Path, run_id: str, spec=SPEC, named=None, parent=None) -> Path:
    """A short run as provrun writes it, which names an experiment if named is a PinnedExperiment."""
    folder = root / run_id
    (folder / "output").mkdir(parents=True)
    writer = store.open_run(run_id, folder / "evidence")
    created = {
        "org": "acme",
        "domain": "demo",
        "env": "dev",
        "mode": "strict",
        "agent": spec["name"],
        "backend": "litellm",
        "spec": spec,
    }
    if named is not None:
        created.update(experiment=named.uri, experiment_pin=named.pin, experiment_sha256=named.sha256)
        if named.experiment.project is not None:
            created["experiment_project"] = named.experiment.project
        if named.experiment.type is not None:
            created["experiment_type"] = named.experiment.type
    if parent is not None:
        created["parent_run"] = parent
    prev = None
    events = [("run_created", created), ("run_completed", {})]
    for seq, (t, data) in enumerate(events):
        line = EvidenceEvent(
            run_id,
            seq,
            f"2026-11-05T00:00:0{seq}.000000Z",
            t,
            "RunContext",
            "you@example.com",
            (f"run://acme/demo/dev/{run_id}",),
            data,
            None,
            "observed",
            prev,
        ).line()
        writer.append(line)
        prev = sha256_bytes(line.encode())
    writer.close()
    writer.seal(
        {"run_id": run_id, "events": len(events), "last": prev, "payloads": [], "complete": True, "problems": []}
    )
    (folder / "bundle.json").write_text(json.dumps({"uri": None, "pinned": None, "note": "none"}))
    writer.record_bundle(None, None)
    return folder


def db(store):
    return sqlite3.connect(store.path, isolation_level=None)


def run_id(n: int) -> str:
    return f"run-20261105T000000Z-0000000{n}"


# The file.


def test_an_experiment_reads_back_as_it_was_written():
    assert Experiment.from_bytes(EVAL.to_bytes()) == EVAL
    assert yaml.safe_load(EVAL.to_bytes()) == {
        "kind": "agent-eval",
        "description": EVAL.description,
        "inputs": list(EVAL.inputs),
        "metrics": ["accuracy"],
    }


@pytest.mark.parametrize(
    "raw, problem",
    [
        (b"kind: test\ndescription: x\n", "kind is agent-eval or ml"),
        (b"kind: ml\n", "needs a description"),
        (b"kind: ml\ndescription: x\nagent: {name: q}\n", "keys an experiment does not have: agent"),
        (b"kind: ml\ndescription: x\ninputs: data://a\n", "inputs must be a list of texts"),
        (b"kind: ml\ndescription: x\nmetrics: [1]\n", "metrics must be a list of texts"),
        (b"- a\n", "not a mapping"),
        (b"kind: [\n", "not YAML"),
        (b"\xff", "not YAML"),
    ],
)
def test_a_file_that_is_not_an_experiment_is_refused(raw, problem):
    with pytest.raises(ProveviError, match=problem):
        Experiment.from_bytes(raw)


# The catalog.


def test_each_commit_is_a_version_and_an_old_pin_still_reads(catalog):
    from provevi import project_of_experiment

    expected_project = "project://acme/risk/dev/credit"
    assert project_of_experiment(EXP) == expected_project
    expected_eval = Experiment(EVAL.kind, EVAL.description, EVAL.inputs, EVAL.metrics, project=expected_project)
    first = write_experiment(catalog, EXP, EVAL, "first")
    assert first.uri == EXP and first.pin.startswith(EXP + "?at=commit:") and first.experiment == expected_eval
    assert first.sha256 == sha256_bytes(expected_eval.to_bytes())
    changed = Experiment("agent-eval", "Does a retrieval step raise recall?", EVAL.inputs, ("recall",))
    second = write_experiment(catalog, EXP, changed, "second")
    assert second.pin != first.pin and read_experiment(catalog, EXP).pin == second.pin
    assert read_experiment(catalog, first.pin).experiment == expected_eval  # the old version is still there

    # write_experiment refuses a mismatched project; read_experiment refuses experiment.yaml missing/mismatched project.
    wrong_proj = Experiment("agent-eval", "Wrong project", (), ("accuracy",), project="project://acme/risk/dev/other")
    with pytest.raises(ProveviError, match="does not match owning project"):
        write_experiment(catalog, EXP, wrong_proj, "bad")
    raw_uri = "experiment://acme/risk/dev/credit/no-proj"
    catalog.put(f"{raw_uri}/experiment.yaml", EVAL.to_bytes())
    catalog.commit(raw_uri, "raw without project")
    with pytest.raises(ProveviError, match="must match owning project"):
        read_experiment(catalog, raw_uri)


def test_an_experiment_in_a_store_without_versions_is_refused(tmp_path):
    scheme = {"experiment": {**SCHEMES["experiment"], "target": f"file://{tmp_path}/e/{{org}}/{{name}}/{{path}}"}}
    del scheme["experiment"]["ref"]
    (tmp_path / "e" / "acme" / "q").mkdir(parents=True)
    (tmp_path / "e" / "acme" / "q" / "experiment.yaml").write_bytes(EVAL.to_bytes())
    with pytest.raises(ProveviError, match="no commits"):
        read_experiment(Catalog({"schemes": scheme}, cache_root=tmp_path / "cache"), EXP)


@pytest.mark.parametrize(
    "uri, problem",
    [
        ("data://acme/x", "not an experiment's URI"),
        (EXP + "/experiment.yaml", "folder, not its file"),
        (EXP + "?at=commit:abc", "no \\?at="),
        ("experiment://acme/a/../b/c/d", "not a valid experiment URI"),
        ("experiment://acme/risk/dev/onlyfour", "must match experiment://org/domain/env/project/exp_name"),
    ],
)
def test_write_refuses_a_uri_that_is_not_an_experiment_s_folder(catalog, uri, problem):
    with pytest.raises(ProveviError, match=problem):
        write_experiment(catalog, uri, EVAL, "m")


# The store.


def test_two_runs_of_one_version_name_one_pin_and_a_change_names_a_new_one(catalog, tmp_path):
    store = SqliteStore(tmp_path / "evidence.db")
    first = write_experiment(catalog, EXP, EVAL, "first")
    for n in (1, 2):
        write_run(store, tmp_path / "runs", run_id(n), named=read_experiment(catalog, EXP))
    second = write_experiment(catalog, EXP, Experiment("agent-eval", "Now with recall.", (), ("recall",)), "second")
    write_run(store, tmp_path / "runs", run_id(3), named=read_experiment(catalog, EXP))
    e = store.experiment(EXP)
    assert [(v["pin"], v["runs"]) for v in e["versions"]] == [
        (first.pin, [run_id(1), run_id(2)]),
        (second.pin, [run_id(3)]),
    ]
    assert store.experiments() == [
        {
            "id": "acme/risk/dev/credit/q",
            "uri": EXP,
            "project": "project://acme/risk/dev/credit",
            "app": "project://acme/risk/dev/credit",
            "type": None,
            "first_run": run_id(1),
            "created_at": "2026-11-05T00:00:00.000000Z",
            "versions": 2,
            "runs": 3,
        }
    ]
    assert store.runs_of_experiment(EXP) == [run_id(1), run_id(2), run_id(3)]
    assert store.runs_of_experiment(first.pin) == [run_id(1), run_id(2)]
    for n in (1, 2, 3):
        check = verify_run(tmp_path / "runs" / run_id(n), catalog=catalog, store=store)
        assert check.ok, check.problems
    assert check.experiment == second.pin


def test_runs_with_other_prompts_are_one_version_and_new_instructions_another(tmp_path):
    store = SqliteStore(tmp_path / "evidence.db")
    write_run(store, tmp_path / "runs", run_id(1))
    write_run(store, tmp_path / "runs", run_id(2), spec={**SPEC, "prompt": "Another question?", "inputs": []})
    write_run(store, tmp_path / "runs", run_id(3), spec={**SPEC, "instructions": "Be thorough."})
    a = store.agent("acme/demo/dev/q")
    assert [v["runs"] for v in a["versions"]] == [[run_id(1), run_id(2)], [run_id(3)]]
    assert a["versions"][0]["spec_sha256"] == spec_sha256(SPEC) and a["first_run"] == run_id(1)
    assert "settings" not in a["versions"][0]["settings"]  # the settings may hold secrets
    assert store.agents() == [
        {
            "id": "acme/demo/dev/q",
            "first_run": run_id(1),
            "created_at": "2026-11-05T00:00:00.000000Z",
            "versions": 2,
            "runs": 3,
        }
    ]
    assert store.runs_of_agent("acme/demo/dev/q", a["versions"][1]["spec_sha256"][:8]) == [run_id(3)]


def test_a_parent_run_is_recorded_and_checked(tmp_path):
    store = SqliteStore(tmp_path / "evidence.db")
    write_run(store, tmp_path / "runs", run_id(1))
    folder = write_run(store, tmp_path / "runs", run_id(2), parent=run_id(1))
    [parent] = db(store).execute("SELECT parent_run FROM provevi_runs WHERE run_id = ?", (run_id(2),)).fetchone()
    assert parent == run_id(1)
    db(store).execute("UPDATE provevi_runs SET parent_run = 'other'")
    assert any("parent_run" in p for p in verify_run(folder, store=store).problems)


@pytest.mark.parametrize(
    "sql, problem",
    [
        (
            "UPDATE provevi_runs SET experiment_pin = 'experiment://acme/risk/dev/credit/q?at=commit:x'",
            "the run's experiment_pin",
        ),
        ("UPDATE provevi_runs SET experiment_sha256 = 'f'", "the run's experiment_sha256"),
        ("UPDATE provevi_experiment_versions SET sha256 = 'f'", "version"),
        ("DELETE FROM provevi_experiment_versions", "version"),
        ("UPDATE provevi_experiments SET uri = 'experiment://evil/x/y/z/w'", "the experiment acme/risk/dev/credit/q"),
        (
            """UPDATE provevi_agent_versions SET spec = '{"model":"gpt-evil","api_key":"forged"}'""",
            "the settings of the version",
        ),
    ],
)
def test_a_changed_experiment_row_fails_the_check(catalog, tmp_path, sql, problem):
    store = SqliteStore(tmp_path / "evidence.db")
    folder = write_run(store, tmp_path / "runs", run_id(1), named=write_experiment(catalog, EXP, EVAL, "m"))
    db(store).execute(sql)
    assert any(problem in p for p in verify_run(folder, catalog=catalog, store=store).problems)


def test_a_run_whose_experiment_file_changed_at_its_pin_fails(catalog, tmp_path):
    store = SqliteStore(tmp_path / "evidence.db")
    named = write_experiment(catalog, EXP, EVAL, "m")
    forged = type(named)(named.uri, named.pin, "0" * 64, named.experiment)
    folder = write_run(store, tmp_path / "runs", run_id(1), named=forged)
    problems = verify_run(folder, catalog=catalog, store=store).problems
    assert any("has changed" in p for p in problems), problems


def test_a_run_that_names_an_experiment_needs_a_catalog_to_verify(catalog, tmp_path):
    store = SqliteStore(tmp_path / "evidence.db")
    folder = write_run(store, tmp_path / "runs", run_id(1), named=write_experiment(catalog, EXP, EVAL, "m"))
    assert any("no catalog was given" in p for p in verify_run(folder, store=store).problems)


@pytest.mark.parametrize(
    "created, problem",
    [
        ({"experiment": EXP}, "without its URI, its pin and its hash"),
        (
            {
                "experiment": EXP,
                "experiment_pin": "experiment://acme/risk/dev/other/q?at=commit:a",
                "experiment_sha256": "a" * 64,
            },
            "is not of",
        ),
        ({"experiment": EXP, "experiment_pin": EXP, "experiment_sha256": "a" * 64}, "names no commit"),
        (
            {"experiment": EXP, "experiment_pin": EXP + "?at=branch:main", "experiment_sha256": "a" * 64},
            "names no commit",
        ),
        (
            {"experiment": EXP, "experiment_pin": EXP + "?at=commit:a&at=branch:main", "experiment_sha256": "a" * 64},
            "names no commit",
        ),
        (
            {"experiment": EXP + "?at=commit:a", "experiment_pin": EXP + "?at=commit:b", "experiment_sha256": "a" * 64},
            "but its pin is",
        ),
    ],
)
def test_a_run_s_experiment_fields_must_agree(catalog, created, problem):
    from provevi.experiments import experiment_problems

    assert any(problem in p for p in experiment_problems(catalog, created))


# The migration from schema 1, where each agent class was called an experiment.


def v1_file(tmp_path, source: SqliteStore) -> Path:
    """A schema 1 file holding the runs of source, as provevi 1 wrote them."""
    path = tmp_path / "v1.db"
    conn = connect(path)
    for st in MIGRATIONS[1]:
        conn.execute(st)
    conn.execute("INSERT INTO provevi_meta VALUES ('schema_version', '1')")
    conn.execute("ATTACH DATABASE ? AS new", (str(source.path),))
    for table in ("provevi_events", "provevi_event_refs", "provevi_payloads", "provevi_run_params"):
        conn.execute(f"INSERT INTO {table} SELECT * FROM new.{table}")
    conn.execute(
        "INSERT INTO provevi_runs SELECT run_id, agent_id, org, domain, env, actor, status, started_at, "
        "ended_at, mode, parent_run, folder, last_hash, manifest, manifest_sha256, sealed_at, bundle_uri, "
        "pinned_bundle FROM new.provevi_runs"
    )
    conn.execute(
        "INSERT INTO provevi_experiments (id, uri, org, domain, env, name, spec, spec_sha256, created_by, "
        "created_at) SELECT id, 'experiment://' || id, org, domain, env, name, '{}', 'x', created_by, "
        "created_at FROM new.provevi_agents"
    )
    conn.commit()
    conn.execute("DETACH DATABASE new")
    conn.close()
    return path


def test_an_older_store_s_experiments_become_agent_classes_and_its_runs_still_verify(tmp_path):
    source = SqliteStore(tmp_path / "evidence.db")
    for n in (1, 2):
        write_run(source, tmp_path / "runs", run_id(n))
    write_run(source, tmp_path / "runs", run_id(3), spec={**SPEC, "instructions": "Be thorough."})
    path = v1_file(tmp_path, source)
    with pytest.raises(ProveviError, match="schema version 1"):
        SqliteStore(path, create=False)  # reading never migrates
    store = SqliteStore(path)
    assert provevi.sqlite.schema_version(sqlite3.connect(path)) == provevi.sqlite.SCHEMA_VERSION
    assert [(a["id"], a["versions"], a["runs"]) for a in store.agents()] == [("acme/demo/dev/q", 2, 3)]
    assert store.agent("acme/demo/dev/q")["first_run"] == run_id(1)
    assert store.experiments() == [] and store.runs_of_agent("acme/demo/dev/q") == [run_id(n) for n in (1, 2, 3)]
    for n in (1, 2, 3):
        check = verify_run(tmp_path / "runs" / run_id(n), store=SqliteStore(path, create=False))
        assert check.ok, check.problems


# The commands.


def test_prove_lists_and_shows_experiments_and_agents(catalog, tmp_path, capsys):
    store = SqliteStore(tmp_path / "evidence.db")
    named = write_experiment(catalog, EXP, EVAL, "first")
    write_run(store, tmp_path / "runs", run_id(1), named=named)
    s = ["--runs", str(tmp_path / "runs"), "--store", f"sqlite:///{store.path}"]
    assert main(s + ["experiments"]) == 0
    assert capsys.readouterr().out == f"{EXP}  1 version, 1 run  [project=project://acme/risk/dev/credit]\n"
    assert main(s + ["experiment", "show", EXP, "--config", config_file(tmp_path)]) == 0
    out = capsys.readouterr().out
    assert named.pin in out and run_id(1) in out and "kind: agent-eval" in out
    assert main(s + ["agents"]) == 0 and capsys.readouterr().out == "acme/demo/dev/q  1 version, 1 run\n"
    assert main(s + ["agent", "show", "acme/demo/dev/q"]) == 0
    assert spec_sha256(SPEC)[:12] in capsys.readouterr().out
    assert main(s + ["runs", "--experiment", EXP]) == 0 and capsys.readouterr().out.split() == [run_id(1)]
    assert main(s + ["runs", "--agent", "acme/demo/dev/q"]) == 0 and capsys.readouterr().out.split() == [run_id(1)]
    assert main(s + ["runs", "--agent", "a", "--experiment", EXP]) == 0 and capsys.readouterr().out.split() == []
    assert main(s + ["runs", "--agent", "acme/demo/dev/q", "--experiment", EXP]) == 0
    assert capsys.readouterr().out.split() == [run_id(1)]
    assert main(s + ["verify", run_id(1), "--config", config_file(tmp_path)]) == 0
    assert f"its experiment matches {named.pin}" in capsys.readouterr().out
    assert main(s + ["experiment", "show", "experiment://acme/risk/dev/credit/none"]) == 1
    assert "no run in the store names" in capsys.readouterr().err
    assert main(s + ["agent", "show", "acme/demo/dev/none"]) == 1


def test_experiment_app_type_comparability_v3_and_cli(catalog, tmp_path, capsys):
    from provevi import EvidenceEvent, experiments_compatible, plain_app, plain_project, shown_at

    # Unset project and type produce byte-identical YAML to legacy experiments.
    legacy = Experiment("agent-eval", "Legacy check", (), ("accuracy",))
    assert "project:" not in legacy.to_bytes().decode() and "type:" not in legacy.to_bytes().decode()

    project_uri = "project://acme/risk/prod/revenue-assistant"
    other_project = "project://acme/risk/prod/other-project"
    base_exp = Experiment("agent-eval", "Baseline prod", (), ("accuracy",), project=project_uri, type="revenue-qa")
    canary_exp = Experiment("agent-eval", "Canary v2", (), ("accuracy",), project=project_uri)
    standalone_same_type = Experiment("agent-eval", "Offline bench", (), ("accuracy",), type="revenue-qa")
    unrelated_exp = Experiment("agent-eval", "Unrelated", (), ("f1",), project=other_project, type="triage")

    # Roundtrip preserves project and type.
    assert Experiment.from_bytes(base_exp.to_bytes()) == base_exp
    assert base_exp.to_dict()["project"] == project_uri and base_exp.to_dict()["type"] == "revenue-qa"
    assert "app" not in base_exp.to_dict()

    # Deprecated app key in YAML is rejected.
    with pytest.raises(ProveviError, match="keys an experiment does not have: app"):
        Experiment.from_bytes(b"kind: agent-eval\ndescription: x\napp: app://acme/risk/prod/legacy\n")

    # Validation errors for bad project (including retired app:// URI) / type.
    for kwargs, match in [
        ({"project": "data://acme/x"}, "must be a project:// URI"),
        ({"project": "app://acme/risk/prod/revenue-assistant"}, "must be a project:// URI"),
        ({"project": "project://acme/a/../b"}, "is not a valid URI"),
        ({"project": f"{project_uri}?at=branch:main"}, "must not carry a \\?at= selector"),
        ({"project": "project://acme"}, "must match project://org/domain/env/project"),
        ({"project": "project://acme/risk/prod"}, "must match project://org/domain/env/project"),
        ({"project": "project://acme/risk/prod/a/b"}, "must match project://org/domain/env/project"),
        ({"type": "   "}, "non-empty single-line text"),
        ({"type": "a\nb"}, "non-empty single-line text"),
    ]:
        with pytest.raises(ProveviError, match=match):
            Experiment("agent-eval", "Desc", **kwargs)

    # experiments_compatible checks URI, same project, or same type.
    p_base = write_experiment(catalog, "experiment://acme/risk/prod/revenue-assistant/base", base_exp, "v1")
    p_canary = write_experiment(catalog, "experiment://acme/risk/prod/revenue-assistant/canary", canary_exp, "v1")
    p_bench = write_experiment(catalog, "experiment://acme/risk/dev/revenue-bench/bench", standalone_same_type, "v1")
    p_other = write_experiment(catalog, "experiment://acme/risk/prod/other-project/triage", unrelated_exp, "v1")

    assert experiments_compatible(p_base, p_base)
    assert experiments_compatible(p_base, p_canary)  # same project
    assert experiments_compatible(p_base, p_bench)  # same type
    assert not experiments_compatible(p_base, p_other)
    assert not experiments_compatible(p_canary, p_bench)  # different project, canary has no type
    assert experiments_compatible(base_exp, canary_exp)
    assert experiments_compatible({"uri": "experiment://a/b"}, {"uri": "experiment://a/b"})
    with pytest.raises(ProveviError, match="cannot check compatibility"):
        experiments_compatible(base_exp, 123)  # type: ignore[arg-type]

    # SqliteStore records project_uri, project_sha256, and experiment project/type across versions.
    store = SqliteStore(tmp_path / "v3.db")

    def _record_run(rid, *, pinned=None, project=None, project_sha=None):
        data = {"org": "acme", "domain": "risk", "env": "prod", "agent": "q", "mode": "lenient", "spec": SPEC}
        if project is not None:
            data["project"] = project
            if project_sha is not None:
                data["project_sha256"] = project_sha
        if pinned is not None:
            data["experiment"] = pinned.uri
            data["experiment_pin"] = pinned.pin
            data["experiment_sha256"] = pinned.sha256
            if pinned.experiment.project is not None:
                data["experiment_project"] = pinned.experiment.project
            if pinned.experiment.type is not None:
                data["experiment_type"] = pinned.experiment.type
        folder = tmp_path / "runs" / rid / "evidence"
        w = store.open_run(rid, folder)
        e0 = EvidenceEvent(
            rid, 0, "2026-11-05T00:00:00.000000Z", "run_created", "RunContext", "you@example.com", data=data
        )
        e1 = EvidenceEvent(
            rid,
            1,
            "2026-11-05T00:00:01.000000Z",
            "run_completed",
            "RunContext",
            "you@example.com",
            data={"status": "completed"},
            prev=sha256_bytes(e0.line().encode()),
        )
        for ev in (e0, e1):
            w.append(ev.line())
        w.seal(
            {
                "run_id": rid,
                "events": 2,
                "last": sha256_bytes(e1.line().encode()),
                "complete": True,
                "payloads": [],
            }
        )
        return e0

    e0 = _record_run(run_id(1), pinned=p_base, project=project_uri, project_sha="a" * 64)
    _record_run(run_id(2), pinned=p_canary, project=project_uri, project_sha="a" * 64)
    _record_run(run_id(3), pinned=p_bench)
    _record_run(run_id(4), pinned=p_other, project=other_project)
    # Updating p_base to v2 with a different type must NOT break verification of run 1!
    p_base_v2 = write_experiment(
        catalog,
        p_base.uri,
        Experiment("agent-eval", "Baseline v2", (), ("accuracy",), project=project_uri, type="revenue-qa-v2"),
        "v2",
    )
    _record_run(run_id(5), pinned=p_base_v2, project=project_uri, project_sha="a" * 64)
    for n in (1, 2, 3, 4, 5):
        chk = verify_run(tmp_path / "runs" / run_id(n), catalog=catalog, store=store)
        assert chk.ok, chk.problems

    assert store.run(run_id(1))["project_uri"] == project_uri
    assert store.run(run_id(1))["project_sha256"] == "a" * 64
    assert store.runs_of_project(project_uri) == [run_id(1), run_id(2), run_id(5)]
    assert store.runs_of_experiments([p_base.uri, p_canary.uri]) == [run_id(1), run_id(2), run_id(5)]
    assert store.runs_of_experiments([]) == []
    assert [e["uri"] for e in store.experiments(project=project_uri)] == [p_base.uri, p_canary.uri]
    assert [e["uri"] for e in store.experiments(exp_type="revenue-qa")] == [p_bench.uri]
    assert [e["uri"] for e in store.comparable_experiments(p_canary.uri)] == [p_base.uri]
    p_bench2 = write_experiment(
        catalog,
        "experiment://acme/risk/dev/revenue-bench2/bench-2",
        Experiment("agent-eval", "Offline bench 2", (), ("accuracy",), type="revenue-qa"),
        "v1",
    )
    _record_run(run_id(7), pinned=p_bench2)
    assert [e["uri"] for e in store.comparable_experiments(p_bench.uri)] == [p_bench2.uri]
    assert store.comparable_experiments("experiment://acme/risk/prod/missing/none") == []
    # Standalone experiment with neither project nor type has no comparable experiments.
    p_plain = write_experiment(catalog, "experiment://acme/risk/dev/solo/plain", legacy, "v1")
    _record_run(run_id(6), pinned=p_plain)
    assert store.comparable_experiments(p_plain.uri) == []

    # Telemetry plain_project / plain_app + live filtering below bodies.
    assert plain_project(project_uri)
    assert not plain_project(f"{project_uri}?at=branch:main")
    assert not plain_project("https://example.com/a")
    assert plain_app("app://acme/risk/prod/revenue/portal")
    assert not plain_app("app://acme/risk/prod/revenue/portal?at=branch:main")
    assert not plain_app("https://example.com/a")
    shown_names = shown_at(e0, "names")
    assert shown_names is not None
    assert shown_names["data"]["project"] == project_uri
    assert shown_names["data"]["experiment_project"] == project_uri
    assert shown_names["data"]["experiment_type"] == "revenue-qa"

    # CLI flags: prove runs --project and prove experiments --project / --type.
    cli_base = ["--runs", str(tmp_path / "runs"), "--store", f"sqlite:///{store.path}"]
    assert main(cli_base + ["runs", "--project", project_uri]) == 0
    assert capsys.readouterr().out.split() == [run_id(1), run_id(2), run_id(5)]
    assert main(cli_base + ["experiments", "--project", project_uri]) == 0
    exp_out = capsys.readouterr().out
    assert p_base.uri in exp_out and p_canary.uri in exp_out and project_uri in exp_out
    assert main(cli_base + ["experiments", "--type", "revenue-qa"]) == 0
    type_out = capsys.readouterr().out
    assert p_bench.uri in type_out and "type=revenue-qa" in type_out

    # Schema v2 -> v3 -> v6 migration backfills project_uri/project_sha256 and experiment project/type.
    v2_path = tmp_path / "v2-upgrade.db"
    conn = provevi.sqlite.connect(v2_path)
    try:
        for ver in (1, 2):
            for step in provevi.sqlite.MIGRATIONS[ver]:
                if callable(step):
                    step(conn)
                else:
                    conn.execute(step)
        conn.execute("INSERT OR REPLACE INTO provevi_meta VALUES ('schema_version', '2')")
        # Seed a v2 run with project/experiment_project/experiment_type plus one malformed line.
        conn.execute(
            "INSERT INTO provevi_runs (run_id, experiment_id, experiment_pin, experiment_sha256, status, started_at, "
            "folder) VALUES (?, ?, ?, ?, 'completed', ?, ?)",
            (run_id(1), "acme/risk/prod/revenue-assistant/base", p_base.pin, p_base.sha256, e0.time, str(tmp_path)),
        )
        conn.execute(
            "INSERT INTO provevi_experiments (id, uri, first_run, created_at) VALUES (?, ?, ?, ?)",
            ("acme/risk/prod/revenue-assistant/base", p_base.uri, run_id(1), e0.time),
        )
        conn.execute(
            "INSERT INTO provevi_experiment_versions (experiment_id, pin, sha256, first_run, created_at) "
            "VALUES (?, ?, ?, ?, ?)",
            ("acme/risk/prod/revenue-assistant/base", p_base.pin, p_base.sha256, run_id(1), e0.time),
        )
        conn.execute(
            "INSERT INTO provevi_events VALUES (?, 0, ?, ?, 'run_created', 'RunContext', 'you@example.com', "
            "?, NULL, 'exact', NULL, NULL, NULL)",
            (run_id(1), e0.line(), e0.time, "{}"),
        )
        conn.execute(
            "INSERT INTO provevi_events VALUES ('bad-run', 0, 'not-json', ?, 'run_created', 'RunContext', "
            "'you', '{}', NULL, 'exact', NULL, NULL, NULL)",
            (e0.time,),
        )
        conn.commit()
    finally:
        conn.close()
    migrated = SqliteStore(v2_path)
    assert migrated.run(run_id(1))["project_uri"] == project_uri
    assert migrated.experiment(p_base.uri)["project"] == project_uri
    assert migrated.experiment(p_base.uri)["type"] == "revenue-qa"

    # Regression #7: v1 -> v2 -> v3 -> v6 migration succeeds when v1 DB already has an experiment run.
    v1_path = tmp_path / "v1-upgrade.db"
    conn = provevi.sqlite.connect(v1_path)
    try:
        for step in provevi.sqlite.MIGRATIONS[1]:
            if callable(step):
                step(conn)
            else:
                conn.execute(step)
        conn.execute("INSERT OR REPLACE INTO provevi_meta VALUES ('schema_version', '1')")
        conn.execute(
            "INSERT INTO provevi_runs (run_id, experiment_id, status, started_at, folder) "
            "VALUES (?, ?, 'completed', ?, ?)",
            (run_id(1), "acme/risk/prod/q", e0.time, str(tmp_path)),
        )
        conn.execute(
            "INSERT INTO provevi_experiments (id, uri, org, domain, env, name, created_at) "
            "VALUES (?, ?, 'acme', 'risk', 'prod', 'q', ?)",
            ("acme/risk/prod/q", "experiment://acme/risk/prod/q", e0.time),
        )
        conn.execute(
            "INSERT INTO provevi_events VALUES (?, 0, ?, ?, 'run_created', 'RunContext', 'you@example.com', "
            "?, NULL, 'exact', NULL, NULL, NULL)",
            (run_id(1), e0.line(), e0.time, "{}"),
        )
        conn.commit()
    finally:
        conn.close()
    migrated_v1 = SqliteStore(v1_path)
    assert migrated_v1.run(run_id(1))["project_uri"] == project_uri
    assert migrated_v1.experiment(p_base.uri)["project"] == project_uri
    assert migrated_v1.experiment(p_base.uri)["type"] == "revenue-qa"

    # Regression #8: v2 -> v3 clears provevi_experiments.(project_uri, exp_type) when newer version drops them.
    p_base_v3 = write_experiment(
        catalog,
        p_base.uri,
        Experiment("agent-eval", "Baseline v3 standalone", (), ("accuracy",)),
        "v3",
    )
    e0_v3 = EvidenceEvent(
        run_id(2),
        0,
        "2026-11-05T00:01:00.000000Z",
        "run_created",
        "RunContext",
        "you@example.com",
        data={
            "org": "acme",
            "domain": "risk",
            "env": "prod",
            "agent": "q",
            "mode": "lenient",
            "spec": SPEC,
            "experiment": p_base_v3.uri,
            "experiment_pin": p_base_v3.pin,
            "experiment_sha256": p_base_v3.sha256,
        },
    )
    v2_clear_path = tmp_path / "v2-clear.db"
    conn = provevi.sqlite.connect(v2_clear_path)
    try:
        for ver in (1, 2):
            for step in provevi.sqlite.MIGRATIONS[ver]:
                if callable(step):
                    step(conn)
                else:
                    conn.execute(step)
        conn.execute("INSERT OR REPLACE INTO provevi_meta VALUES ('schema_version', '2')")
        conn.execute(
            "INSERT INTO provevi_experiments (id, uri, first_run, created_at) VALUES (?, ?, ?, ?)",
            ("acme/risk/prod/revenue-assistant/base", p_base.uri, run_id(1), e0.time),
        )
        for rid, pin_obj, ev in [(run_id(1), p_base, e0), (run_id(2), p_base_v3, e0_v3)]:
            conn.execute(
                "INSERT INTO provevi_runs (run_id, experiment_id, experiment_pin, experiment_sha256, status, "
                "started_at, folder) VALUES (?, ?, ?, ?, 'completed', ?, ?)",
                (rid, "acme/risk/prod/revenue-assistant/base", pin_obj.pin, pin_obj.sha256, ev.time, str(tmp_path)),
            )
            conn.execute(
                "INSERT INTO provevi_experiment_versions (experiment_id, pin, sha256, first_run, created_at) "
                "VALUES (?, ?, ?, ?, ?)",
                ("acme/risk/prod/revenue-assistant/base", pin_obj.pin, pin_obj.sha256, rid, ev.time),
            )
            conn.execute(
                "INSERT INTO provevi_events VALUES (?, 0, ?, ?, 'run_created', 'RunContext', 'you@example.com', "
                "?, NULL, 'exact', NULL, NULL, NULL)",
                (rid, ev.line(), ev.time, "{}"),
            )
        conn.commit()
    finally:
        conn.close()
    migrated_clear = SqliteStore(v2_clear_path)
    assert migrated_clear.experiment(p_base.uri)["project"] is None
    assert migrated_clear.experiment(p_base.uri)["type"] is None

    # Regression #9: runs_of_project does NOT misattribute v1 runs when a legacy v2 pin had another experiment_project.
    from provevi import PinnedExperiment

    store_rebind = SqliteStore(tmp_path / "rebind.db")
    p_move_v1 = PinnedExperiment(
        "experiment://acme/risk/prod/revenue-assistant/movable",
        "experiment://acme/risk/prod/revenue-assistant/movable?at=commit:c1",
        "1" * 64,
        Experiment("agent-eval", "v1 under project A", (), ("accuracy",), project=project_uri),
    )
    p_move_v2 = PinnedExperiment(
        "experiment://acme/risk/prod/revenue-assistant/movable",
        "experiment://acme/risk/prod/revenue-assistant/movable?at=commit:c2",
        "2" * 64,
        Experiment("agent-eval", "v2 under project B", (), ("accuracy",), project=other_project),
    )
    for rid_num, pinned_obj in [(10, p_move_v1), (11, p_move_v2)]:
        rid = run_id(rid_num)
        data = {
            "org": "acme",
            "domain": "risk",
            "env": "prod",
            "agent": "q",
            "mode": "lenient",
            "spec": SPEC,
            "experiment": pinned_obj.uri,
            "experiment_pin": pinned_obj.pin,
            "experiment_sha256": pinned_obj.sha256,
            "experiment_project": pinned_obj.experiment.project,
        }
        w = store_rebind.open_run(rid, tmp_path / "runs" / rid / "evidence")
        ev0 = EvidenceEvent(rid, 0, "2026-11-05T00:00:00.000000Z", "run_created", "RunContext", "u", data=data)
        ev1 = EvidenceEvent(
            rid,
            1,
            "2026-11-05T00:00:01.000000Z",
            "run_completed",
            "RunContext",
            "u",
            data={"status": "completed"},
            prev=sha256_bytes(ev0.line().encode()),
        )
        w.append(ev0.line())
        w.append(ev1.line())
        w.seal(
            {"run_id": rid, "events": 2, "last": sha256_bytes(ev1.line().encode()), "complete": True, "payloads": []}
        )
    assert store_rebind.runs_of_project(project_uri) == [run_id(10)]
    assert store_rebind.runs_of_project(other_project) == [run_id(11)]

    # Regression #10: verify_run catches forged experiment_project/type/project mismatch, orphans, and SQLite tampering.
    from provevi.experiments import experiment_problems

    assert any("without an experiment" in p for p in experiment_problems(catalog, {"experiment_type": "orphan"}))
    bad_store = SqliteStore(tmp_path / "bad-runs.db")
    for rid_num, bad_data, expected_msg in [
        (
            20,
            {
                "org": "acme",
                "domain": "risk",
                "env": "prod",
                "agent": "q",
                "mode": "lenient",
                "spec": SPEC,
                "experiment": p_base.uri,
                "experiment_pin": p_base.pin,
                "experiment_sha256": p_base.sha256,
                "experiment_project": other_project,
                "experiment_type": "revenue-qa",
            },
            "experiment_project",
        ),
        (
            21,
            {
                "org": "acme",
                "domain": "risk",
                "env": "prod",
                "agent": "q",
                "mode": "lenient",
                "spec": SPEC,
                "experiment": p_base.uri,
                "experiment_pin": p_base.pin,
                "experiment_sha256": p_base.sha256,
                "experiment_project": project_uri,
                "experiment_type": "forged-type",
            },
            "experiment_type",
        ),
        (
            22,
            {
                "org": "acme",
                "domain": "risk",
                "env": "prod",
                "agent": "q",
                "mode": "lenient",
                "spec": SPEC,
                "project": other_project,
                "experiment": p_base.uri,
                "experiment_pin": p_base.pin,
                "experiment_sha256": p_base.sha256,
                "experiment_project": project_uri,
                "experiment_type": "revenue-qa",
            },
            "belongs to",
        ),
        (
            23,
            {
                "org": "acme",
                "domain": "risk",
                "env": "prod",
                "agent": "q",
                "mode": "lenient",
                "spec": SPEC,
                "experiment_type": "orphan-type",
            },
            "without an experiment",
        ),
    ]:
        rid = run_id(rid_num)
        folder = tmp_path / "runs" / rid / "evidence"
        w = bad_store.open_run(rid, folder)
        ev0 = EvidenceEvent(rid, 0, "2026-11-05T00:00:00.000000Z", "run_created", "RunContext", "u", data=bad_data)
        ev1 = EvidenceEvent(
            rid,
            1,
            "2026-11-05T00:00:01.000000Z",
            "run_completed",
            "RunContext",
            "u",
            data={"status": "completed"},
            prev=sha256_bytes(ev0.line().encode()),
        )
        w.append(ev0.line())
        w.append(ev1.line())
        w.seal(
            {"run_id": rid, "events": 2, "last": sha256_bytes(ev1.line().encode()), "complete": True, "payloads": []}
        )
        chk = verify_run(tmp_path / "runs" / rid, catalog=catalog)
        assert not chk.ok
        assert any(expected_msg in p for p in chk.problems), chk.problems

    # SQLite tamper of provevi_experiments.(project_uri, exp_type) is caught on latest run of that experiment.
    tamper_conn = provevi.sqlite.connect(store.path)
    try:
        tamper_conn.execute(
            "UPDATE provevi_experiments SET project_uri = ?, exp_type = ? WHERE uri = ?",
            (other_project, "tampered", p_base.uri),
        )
        tamper_conn.commit()
    finally:
        tamper_conn.close()
    tampered_chk = verify_run(tmp_path / "runs" / run_id(5), catalog=catalog, store=store)
    assert not tampered_chk.ok
    assert any("is missing or differs from the run's" in p for p in tampered_chk.problems), tampered_chk.problems

    # Round 2 regression #1: equal-timestamp tie-break and out-of-order concurrent writes verify cleanly.
    race_store = SqliteStore(tmp_path / "race.db")
    p_race_v1 = write_experiment(
        catalog,
        "experiment://acme/risk/prod/revenue-assistant/race",
        Experiment("agent-eval", "Race v1", (), ("accuracy",), project=project_uri, type="type-v1"),
        "v1",
    )
    p_race_v2 = write_experiment(
        catalog,
        "experiment://acme/risk/prod/revenue-assistant/race",
        Experiment("agent-eval", "Race v2", (), ("accuracy",), project=project_uri, type="type-v2"),
        "v2",
    )

    def _write_race_run(st: SqliteStore, rid: str, ts: str, pinned_obj) -> None:
        data = {
            "org": "acme",
            "domain": "risk",
            "env": "prod",
            "agent": "q",
            "mode": "lenient",
            "spec": SPEC,
            "project": project_uri,
            "experiment": pinned_obj.uri,
            "experiment_pin": pinned_obj.pin,
            "experiment_sha256": pinned_obj.sha256,
            "experiment_project": pinned_obj.experiment.project,
            "experiment_type": pinned_obj.experiment.type,
        }
        w = st.open_run(rid, tmp_path / "runs" / rid / "evidence")
        ev0 = EvidenceEvent(rid, 0, ts, "run_created", "RunContext", "u", data=data)
        ev1 = EvidenceEvent(
            rid,
            1,
            ts,
            "run_completed",
            "RunContext",
            "u",
            data={"status": "completed"},
            prev=sha256_bytes(ev0.line().encode()),
        )
        w.append(ev0.line())
        w.append(ev1.line())
        w.seal(
            {"run_id": rid, "events": 2, "last": sha256_bytes(ev1.line().encode()), "complete": True, "payloads": []}
        )

    # Equal timestamp where second commit has smaller run_id: larger run_id wins consistently.
    rid_high = "run-20261105T000000Z-ffffffff"
    rid_low = "run-20261105T000000Z-11111111"
    _write_race_run(race_store, rid_high, "2026-11-05T00:00:00.000000Z", p_race_v1)
    _write_race_run(race_store, rid_low, "2026-11-05T00:00:00.000000Z", p_race_v2)
    assert race_store.experiment(p_race_v1.uri)["type"] == "type-v1"
    for rid in (rid_high, rid_low):
        chk = verify_run(tmp_path / "runs" / rid, catalog=catalog, store=race_store)
        assert chk.ok, chk.problems

    # Concurrent out-of-order commit: T2 commits before T1; T2's metadata stays and both verify cleanly.
    race_store2 = SqliteStore(tmp_path / "race2.db")
    rid_t2 = "run-20261105T000002Z-00000002"
    rid_t1 = "run-20261105T000001Z-00000001"
    _write_race_run(race_store2, rid_t2, "2026-11-05T00:00:02.000000Z", p_race_v2)
    _write_race_run(race_store2, rid_t1, "2026-11-05T00:00:01.000000Z", p_race_v1)
    assert race_store2.experiment(p_race_v1.uri)["type"] == "type-v2"
    for rid in (rid_t2, rid_t1):
        chk = verify_run(tmp_path / "runs" / rid, catalog=catalog, store=race_store2)
        assert chk.ok, chk.problems

    # Round 2 regression #2: runs_of_experiments enforces experiments_compatible and sorts chronologically.
    chrono_store = SqliteStore(tmp_path / "chrono.db")
    _write_race_run(chrono_store, "run-20261105T000000Z-zzzzzzzz", "2026-11-05T00:00:01.000000Z", p_base)
    _write_race_run(chrono_store, "run-20261105T000000Z-aaaaaaaa", "2026-11-05T00:00:02.000000Z", p_canary)
    _write_race_run(chrono_store, "run-20261105T000000Z-bbbbbbbb", "2026-11-05T00:00:03.000000Z", p_other)
    with pytest.raises(ProveviError, match="not compatible"):
        chrono_store.runs_of_experiments([p_base.uri, p_other.uri])
    with pytest.raises(ProveviError, match="not compatible"):
        store.runs_of_experiments([p_canary.uri, p_bench.uri])
    # Later started_at with smaller run_id still sorts after earlier started_at.
    assert chrono_store.runs_of_experiments([p_base.uri, p_canary.uri]) == [
        "run-20261105T000000Z-zzzzzzzz",
        "run-20261105T000000Z-aaaaaaaa",
    ]

    # Defensive coverage: invalid experiment.yaml matching its digest and malformed latest event line in SQLite.
    bad_yaml_uri = "experiment://acme/risk/prod/revenue-assistant/bad-yaml"
    bad_bytes = b"kind: invalid\n"
    catalog.put(f"{bad_yaml_uri}/experiment.yaml", bad_bytes)
    bad_pin = f"{bad_yaml_uri}?at={str(catalog.commit(bad_yaml_uri, 'bad yaml')).split('?at=', 1)[1]}"
    bad_probs = experiment_problems(
        catalog,
        {"experiment": bad_yaml_uri, "experiment_pin": bad_pin, "experiment_sha256": sha256_bytes(bad_bytes)},
    )
    assert any("experiment's kind is" in p for p in bad_probs), bad_probs

    corrupt_conn = provevi.sqlite.connect(race_store2.path)
    try:
        corrupt_conn.execute("UPDATE provevi_events SET line = 'not-json' WHERE run_id = ? AND seq = 0", (rid_t2,))
        corrupt_conn.commit()
    finally:
        corrupt_conn.close()
    assert any("is missing or differs from the run's" in p for p in race_store2.read_run(rid_t1).problems())


def test_saved_filter_preset_helpers(catalog, tmp_path):
    from provevi import (
        FILTER_NAME_RE,
        delete_saved_filter,
        list_saved_filters,
        save_filter_preset,
    )
    from provevi.experiments import _commit_if_supported

    assert FILTER_NAME_RE.fullmatch("failed_only-v1.0")
    assert not FILTER_NAME_RE.fullmatch("../escape")

    write_experiment(catalog, EXP, EVAL, "init")

    # Missing saved_filters folder returns empty items and warnings, invoking safe_check.
    checked: list[str] = []
    items, warnings = list_saved_filters(catalog, EXP, safe_check=checked.append)
    assert items == [] and warnings == []
    assert checked == [f"{EXP}/saved_filters"]

    # Validation errors on bad names.
    with pytest.raises(ProveviError, match="saved filter name"):
        save_filter_preset(catalog, EXP, "../bad", filters={"status": "failed"})
    with pytest.raises(ProveviError, match="invalid saved filter name"):
        delete_saved_filter(catalog, EXP, "_bad")

    # Save & commit on versioned S3 catalog with safe_check.
    checked.clear()
    saved, pin = save_filter_preset(
        catalog,
        EXP,
        "failed_only",
        filters={"status": "failed"},
        description="  Failed runs  ",
        created_by="alice@example.com",
        message="add failed preset",
        safe_check=checked.append,
    )
    assert saved == {
        "name": "failed_only",
        "uri": f"{EXP}/saved_filters/failed_only.yaml",
        "description": "Failed runs",
        "created_by": "alice@example.com",
        "filters": {"status": "failed"},
    }
    assert pin.startswith(f"{EXP}?at=commit:")
    assert checked == [f"{EXP}/saved_filters/failed_only.yaml"]

    # Populate edge-case entries under saved_filters/ to cover all warning/skip branches.
    catalog.put(f"{EXP}/saved_filters/sub/nested.yaml", b"filters: {}\n")
    catalog.put(f"{EXP}/saved_filters/.provcat", b"meta")
    catalog.put(f"{EXP}/saved_filters/readme.txt", b"hello")
    catalog.put(f"{EXP}/saved_filters/_badstem.yaml", b"filters: {}\n")
    catalog.put(f"{EXP}/saved_filters/corrupt.yaml", b": [unclosed\n")
    catalog.put(f"{EXP}/saved_filters/listroot.yaml", b"- a\n- b\n")
    catalog.put(f"{EXP}/saved_filters/nofilters.yaml", b"description: plain\n")

    checked.clear()
    items, warnings = list_saved_filters(catalog, EXP, safe_check=checked.append)
    assert [i["name"] for i in items] == ["failed_only", "nofilters"]
    assert items[1]["filters"] == {}
    joined_warnings = "\n".join(warnings)
    assert "expected a .yaml file" in joined_warnings
    assert "filter name '_badstem'" in joined_warnings
    assert "failed to read or parse YAML" in joined_warnings
    assert "YAML root must be a mapping" in joined_warnings
    assert f"{EXP}/saved_filters" in checked and f"{EXP}/saved_filters/failed_only.yaml" in checked
    catalog.delete(f"{EXP}/saved_filters/.provcat")

    # Delete on versioned S3 catalog with safe_check.
    checked.clear()
    del_uri, del_pin = delete_saved_filter(catalog, EXP, "failed_only", safe_check=checked.append)
    assert del_uri == f"{EXP}/saved_filters/failed_only.yaml"
    assert del_pin.startswith(f"{EXP}?at=commit:")
    assert checked == [del_uri]

    # Unversioned file:// catalog exercises fallback_uri in _commit_if_supported.
    file_scheme = {
        "experiment": {
            "parts": ["org", "domain", "env", "project", "name"],
            "rest": "path",
            "target": f"file://{tmp_path}/local_exps/{{org}}/{{domain}}/{{env}}/{{project}}/{{name}}/{{path}}",
        }
    }
    local_cat = Catalog({"schemes": file_scheme}, cache_root=tmp_path / "local_cache")
    saved_local, fallback_pin = save_filter_preset(local_cat, EXP, "local_one", filters={"model": "m"})
    assert fallback_pin == f"{EXP}/saved_filters/local_one.yaml"
    assert saved_local["name"] == "local_one"
    del_local_uri, del_local_pin = delete_saved_filter(local_cat, EXP, "local_one")
    assert del_local_uri == f"{EXP}/saved_filters/local_one.yaml"
    assert del_local_pin == EXP

    # Defensive branch when catalog.commit returns a string without ?at=.
    class _PlainCommitCat:
        def commit(self, folder_uri: str, _message: str) -> str:
            return folder_uri

    assert _commit_if_supported(_PlainCommitCat(), EXP, "msg", fallback_uri="fb") == EXP  # type: ignore[arg-type]
