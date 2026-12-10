"""A run that names its experiment, or its parent run: the pin, the hash and the parent in run_created."""

import asyncio

import boto3
import pytest
from moto import mock_aws

from provcat import Catalog
from provevi import Experiment, verify_run, write_experiment

from provrun import RunFile, read_events
from provrun.errors import RunFileError, RunSettingError
from provrun.runner import run_agent, run_file_sync
from provrun.spec import AgentSpec, InputSpec

EXP = "experiment://acme/risk/dev/credit/q"
SCHEMES = {
    "experiment": {
        "parts": ["org", "domain", "env", "project", "name"],
        "rest": "path",
        "target": "s3://exps/{ref}/{org}/{domain}/{env}/{project}/{name}/{path}",
        "ref": "main",
    }
}
EVAL = Experiment(
    "agent-eval", "Does a retrieval step raise accuracy?", ("data+table://acme/risk/dev/evals/q",), ("accuracy",)
)
RUN = """
run: {org: acme, domain: risk, env: dev, actor: tester}
experiment: EXPERIMENT
agent:
  name: q
  backend: litellm
  model: openai/gpt-4o-mini
  prompt: What was revenue?
  inputs: [INPUT]
  settings: {mock_response: Revenue was 42 million.}
"""


@pytest.fixture
def catalog(monkeypatch, tmp_path):
    for k, v in {"AWS_ACCESS_KEY_ID": "x", "AWS_SECRET_ACCESS_KEY": "x", "AWS_DEFAULT_REGION": "us-east-1"}.items():
        monkeypatch.setenv(k, v)
    with mock_aws():
        s3 = boto3.client("s3")
        s3.create_bucket(Bucket="exps")
        s3.put_bucket_versioning(Bucket="exps", VersioningConfiguration={"Status": "Enabled"})
        yield Catalog({"schemes": SCHEMES}, cache_root=tmp_path / "cache")


def run_file(tmp_path, docs, experiment=EXP, name="run.yaml"):
    f = tmp_path / name
    f.write_text(RUN.replace("EXPERIMENT", experiment).replace("INPUT", f"file://{docs}/report.txt"))
    return RunFile.load(f)


def created(out):
    return read_events(out.folder / "evidence")[0].data


def test_two_runs_of_one_version_name_one_pin_and_a_new_version_a_new_pin(tmp_path, docs, catalog, runs):
    first = write_experiment(catalog, EXP, EVAL, "first")
    rf = run_file(tmp_path, docs)
    a = run_file_sync(rf, catalog=catalog, runs_root=runs)
    b = run_file_sync(rf, catalog=catalog, runs_root=runs)
    assert a.status == b.status == "completed", (a.error, b.error)
    assert created(a)["experiment"] == EXP
    assert created(a)["experiment_pin"] == created(b)["experiment_pin"] == first.pin
    assert created(a)["experiment_sha256"] == first.sha256
    second = write_experiment(catalog, EXP, Experiment("agent-eval", "And recall?", EVAL.inputs, ("recall",)), "two")
    c = run_file_sync(rf, catalog=catalog, runs_root=runs)
    assert created(c)["experiment_pin"] == second.pin != first.pin
    assert created(c)["experiment_sha256"] == second.sha256
    # prove verify reads the experiment at each run's own pin.
    for out in (a, c):
        check = verify_run(out.folder, catalog=catalog)
        assert check.ok, check.problems
        assert check.experiment == created(out)["experiment_pin"]


def test_a_run_can_name_an_old_version_by_its_pin(tmp_path, docs, catalog, runs):
    first = write_experiment(catalog, EXP, EVAL, "first")
    write_experiment(catalog, EXP, Experiment("agent-eval", "Later.", EVAL.inputs, ("recall",)), "two")
    out = run_file_sync(run_file(tmp_path, docs, first.pin), catalog=catalog, runs_root=runs)
    assert created(out)["experiment"] == first.pin
    assert created(out)["experiment_pin"] == first.pin and created(out)["experiment_sha256"] == first.sha256
    assert verify_run(out.folder, catalog=catalog).ok


def test_a_run_that_names_no_experiment_records_none(tmp_path, docs, runs):
    plain_catalog = Catalog({}, cache_root=tmp_path / "plain-cache")
    agent = AgentSpec(
        name="q",
        backend="litellm",
        model="m",
        prompt="p",
        settings={"mock_response": "x"},
        inputs=[InputSpec(f"file://{docs}/report.txt")],
    )
    out = asyncio.run(
        run_agent(agent, catalog=plain_catalog, runs_root=runs, org="acme", domain="r", env="dev", actor="t")
    )
    assert not {"experiment", "experiment_pin", "experiment_sha256", "parent_run"} & set(created(out))


def test_an_experiment_that_is_not_there_stops_the_run_before_it_starts(tmp_path, docs, catalog, runs):
    rf = run_file(tmp_path, docs, "experiment://acme/risk/dev/credit/missing")
    with pytest.raises(RunSettingError, match="cannot pin the experiment"):
        run_file_sync(rf, catalog=catalog, runs_root=runs)
    assert not runs.exists() or not list(runs.iterdir())


def test_an_experiment_in_a_store_with_no_commits_stops_the_run_before_it_starts(tmp_path, docs, runs):
    # A folder on this machine keeps no versions, so an experiment there cannot be pinned.
    loose = {
        "experiment": {
            "parts": ["org", "domain", "env", "project", "name"],
            "rest": "path",
            "target": f"file://{tmp_path}/exps/{{org}}/{{name}}/{{path}}",
        }
    }
    (tmp_path / "exps" / "acme" / "q").mkdir(parents=True)
    (tmp_path / "exps" / "acme" / "q" / "experiment.yaml").write_bytes(EVAL.to_bytes())
    catalog = Catalog({"schemes": loose}, cache_root=tmp_path / "cache")
    with pytest.raises(RunSettingError, match="no commits"):
        run_file_sync(run_file(tmp_path, docs), catalog=catalog, runs_root=runs)
    assert not runs.exists() or not list(runs.iterdir())


@pytest.mark.parametrize("value", ["data://acme/risk/dev/q", "[a, b]", "''"])
def test_a_run_file_names_an_experiment_by_its_uri_only(tmp_path, docs, value):
    with pytest.raises(RunFileError, match="experiment://"):
        run_file(tmp_path, docs, value)


def test_a_child_run_records_its_parent(docs, catalog, runs):
    write_experiment(catalog, EXP, EVAL, "first")
    agent = AgentSpec(
        name="q",
        backend="litellm",
        model="m",
        prompt="p",
        settings={"mock_response": "x"},
        inputs=[InputSpec(f"file://{docs}/report.txt")],
    )
    kw = dict(catalog=catalog, runs_root=runs, org="acme", domain="risk", env="dev", actor="t", experiment=EXP)
    parent = asyncio.run(run_agent(agent, **kw))
    child = asyncio.run(run_agent(agent, parent_run=parent.run_id, **kw))
    assert created(child)["parent_run"] == parent.run_id
    with pytest.raises(RunSettingError, match="parent_run"):
        asyncio.run(run_agent(agent, parent_run="../etc", **kw))


def test_the_catalog_s_hooks_see_the_pin_and_a_gate_can_refuse_it(tmp_path, docs, catalog, runs):
    from provcat.hooks import AccessDenied, Hooks

    write_experiment(catalog, EXP, EVAL, "first")
    seen = []

    def gate(ctx, req, next):
        seen.append((req.spot, str(req.logical)))
        if req.logical is not None and str(req.logical).startswith("experiment://"):
            raise AccessDenied("this app may not read experiments")
        return next(req)

    gated = Catalog({"schemes": SCHEMES}, cache_root=tmp_path / "cache2", hooks=Hooks({"*": [gate]}))
    with pytest.raises(RunSettingError, match="may not read experiments"):
        run_file_sync(run_file(tmp_path, docs), catalog=gated, runs_root=runs)
    assert ("resolve", EXP) in seen  # the gate refused it as the catalog resolved it
    assert not runs.exists() or not list(runs.iterdir())


def test_an_os_error_while_pinning_is_a_setting_error(tmp_path, docs, catalog, runs, monkeypatch):
    # Review: a store or hook outside provcat that raised OSError broke provr run with a traceback.
    write_experiment(catalog, EXP, EVAL, "first")

    def down(*a, **k):
        raise OSError("network down")

    monkeypatch.setattr(catalog, "read", down)
    with pytest.raises(RunSettingError, match="network down"):
        run_file_sync(run_file(tmp_path, docs), catalog=catalog, runs_root=runs)
    assert not runs.exists() or not list(runs.iterdir())


def test_an_experiment_argument_takes_the_place_of_the_run_file_s(tmp_path, docs, catalog, runs):
    # Review: run_file(rf, experiment=...) raised TypeError for a repeated keyword.
    first = write_experiment(catalog, EXP, EVAL, "first")
    write_experiment(catalog, EXP, Experiment("agent-eval", "Later.", EVAL.inputs, ("recall",)), "two")
    out = run_file_sync(run_file(tmp_path, docs), catalog=catalog, runs_root=runs, experiment=first.pin)
    assert created(out)["experiment"] == first.pin == created(out)["experiment_pin"]


def test_a_parent_run_that_is_not_in_the_store_stops_the_run_before_it_starts(docs, catalog, runs):
    write_experiment(catalog, EXP, EVAL, "first")
    agent = AgentSpec(
        name="q",
        backend="litellm",
        model="m",
        prompt="p",
        settings={"mock_response": "x"},
        inputs=[InputSpec(f"file://{docs}/report.txt")],
    )
    kw = dict(catalog=catalog, runs_root=runs, org="acme", domain="risk", env="dev", actor="t", experiment=EXP)
    with pytest.raises(RunSettingError, match="not in the evidence store"):
        asyncio.run(run_agent(agent, parent_run="run-20260101T000000Z-0a1b2c3d", **kw))
    assert not runs.exists() or not list(runs.iterdir())


def test_a_parent_run_is_looked_for_in_the_run_s_own_store(tmp_path, docs, catalog, runs):
    from provevi import SqliteStore

    write_experiment(catalog, EXP, EVAL, "first")
    agent = AgentSpec(
        name="q",
        backend="litellm",
        model="m",
        prompt="p",
        settings={"mock_response": "x"},
        inputs=[InputSpec(f"file://{docs}/report.txt")],
    )
    kw = dict(catalog=catalog, runs_root=runs, org="acme", domain="risk", env="dev", actor="t", experiment=EXP)
    in_files = asyncio.run(run_agent(agent, **kw))
    store = SqliteStore(tmp_path / "evidence.db")
    in_db = asyncio.run(run_agent(agent, store=store, **kw))
    child = asyncio.run(run_agent(agent, store=store, parent_run=in_db.run_id, **kw))
    assert created(child)["parent_run"] == in_db.run_id
    # A run that only the file store holds is not in the sqlite store.
    with pytest.raises(RunSettingError, match="not in the evidence store"):
        asyncio.run(run_agent(agent, store=store, parent_run=in_files.run_id, **kw))


def test_a_store_that_cannot_read_runs_back_takes_the_parent_unchecked(docs, catalog, runs):
    from provevi import FileRunWriter
    from provevi.store import EvidenceStore

    write_experiment(catalog, EXP, EVAL, "first")

    class WriteOnly(EvidenceStore):
        def open_run(self, run_id, folder):
            return FileRunWriter(folder)

    agent = AgentSpec(
        name="q",
        backend="litellm",
        model="m",
        prompt="p",
        settings={"mock_response": "x"},
        inputs=[InputSpec(f"file://{docs}/report.txt")],
    )
    out = asyncio.run(
        run_agent(
            agent,
            catalog=catalog,
            runs_root=runs,
            org="acme",
            domain="risk",
            env="dev",
            actor="t",
            experiment=EXP,
            store=WriteOnly(),
            parent_run="run-20260101T000000Z-0a1b2c3d",
        )
    )
    assert created(out)["parent_run"] == "run-20260101T000000Z-0a1b2c3d"


def grants(out):
    return [
        (e.type, e.refs[0], e.data.get("mode"), e.data.get("purpose"))
        for e in read_events(out.folder / "evidence")
        if e.type.startswith("access_")
    ]


def test_the_broker_grants_the_experiment_and_the_run_records_it(tmp_path, docs, catalog, runs):
    write_experiment(catalog, EXP, EVAL, "first")
    out = run_file_sync(run_file(tmp_path, docs), catalog=catalog, runs_root=runs)
    assert out.status == "completed", out.error
    events = read_events(out.folder / "evidence")
    assert [e.type for e in events[:3]] == ["run_created", "access_requested", "access_granted"]
    assert grants(out)[:2] == [
        ("access_requested", EXP, "pinned_read", "experiment"),
        ("access_granted", EXP, "pinned_read", None),
    ]
    assert events[2].data["decision"] == "grant" and events[2].data["policy"] == "stub"
    assert verify_run(out.folder, catalog=catalog).ok


def refused(out, catalog, experiment, reason):
    """Check that out is a run that the broker's refusal of experiment failed."""
    assert out.status == "failed" and reason in str(out.error), out.error
    events = read_events(out.folder / "evidence")
    assert [e.type for e in events][:3] == ["run_created", "access_requested", "access_denied"]
    assert events[-1].type == "run_failed"
    assert events[1].refs == events[2].refs == (experiment,) and events[1].data["purpose"] == "experiment"
    assert events[2].data["decision"] == "deny" and reason in events[2].data["reason"]
    assert not {"experiment", "experiment_pin", "experiment_sha256"} & events[0].data.keys()
    assert not any(e.type == "access_requested" and e.data["purpose"] != "experiment" for e in events)
    check = verify_run(out.folder, catalog=catalog)
    assert check.ok, check.problems


def test_the_broker_refuses_an_experiment_of_another_environment_before_it_is_read(
    tmp_path, docs, catalog, runs, monkeypatch
):
    prod = "experiment://acme/risk/prod/credit/q"
    write_experiment(catalog, prod, EVAL, "first")
    import provevi

    read = []
    monkeypatch.setattr(provevi, "read_experiment", lambda *a: read.append(a))
    out = run_file_sync(run_file(tmp_path, docs, prod), catalog=catalog, runs_root=runs)
    assert read == []
    refused(out, catalog, prod, "environment prod")


def test_a_broker_passed_in_decides_the_experiment_too(tmp_path, docs, catalog, runs):
    from provrun.access import StubBroker

    write_experiment(catalog, EXP, EVAL, "first")
    only_inputs = StubBroker([f"file://{docs}/report.txt"], physical_schemes=catalog.stores.keys())
    refused(
        run_file_sync(run_file(tmp_path, docs), catalog=catalog, runs_root=runs, broker=only_inputs),
        catalog,
        EXP,
        "allow list",
    )
    both = StubBroker([f"file://{docs}/report.txt", EXP], physical_schemes=catalog.stores.keys())
    assert run_file_sync(run_file(tmp_path, docs), catalog=catalog, runs_root=runs, broker=both).status == "completed"


def test_an_input_cannot_ask_for_pinned_read(docs, catalog, runs):
    agent = AgentSpec(
        name="q",
        backend="litellm",
        model="m",
        prompt="p",
        settings={"mock_response": "x"},
        inputs=[InputSpec(f"file://{docs}/report.txt", mode="pinned_read")],
    )
    with pytest.raises(RunSettingError, match="pinned_read"):
        asyncio.run(run_agent(agent, catalog=catalog, runs_root=runs, org="acme", domain="r", env="dev", actor="t"))
    assert not runs.exists() or not list(runs.iterdir())


def test_a_broker_that_reads_more_than_a_run_scope_has_gives_a_setting_error(tmp_path, docs, catalog, runs):
    from provrun.access import StubBroker

    class Nosy(StubBroker):
        def decide(self, ctx, uri, mode, purpose):
            ctx.folder  # a RunContext has it; a RunScope does not
            return super().decide(ctx, uri, mode, purpose)

    write_experiment(catalog, EXP, EVAL, "first")
    nosy = Nosy([f"file://{docs}/report.txt", EXP], physical_schemes=catalog.stores.keys())
    with pytest.raises(RunSettingError, match="could not decide the experiment: AttributeError"):
        run_file_sync(run_file(tmp_path, docs), catalog=catalog, runs_root=runs, broker=nosy)
    assert not runs.exists() or not list(runs.iterdir())


def test_a_grant_that_cannot_be_recorded_fails_the_run_and_seals_it(tmp_path, docs, catalog, runs):
    from provrun.access import StubBroker

    class Down(StubBroker):
        def record(self, ctx, grant, purpose=""):
            raise RuntimeError("audit down")

    write_experiment(catalog, EXP, EVAL, "first")
    down = Down([f"file://{docs}/report.txt", EXP], physical_schemes=catalog.stores.keys())
    out = run_file_sync(run_file(tmp_path, docs), catalog=catalog, runs_root=runs, broker=down)
    assert out.status == "failed" and "audit down" in str(out.error)
    assert read_events(out.folder / "evidence")[-1].type == "run_failed"
    check = verify_run(out.folder, catalog=catalog)
    assert check.ok, check.problems


def test_a_grant_that_expired_before_the_run_opened_fails_the_run(tmp_path, docs, catalog, runs):
    from datetime import timedelta

    from provrun.access import StubBroker

    write_experiment(catalog, EXP, EVAL, "first")
    stale = StubBroker(
        [f"file://{docs}/report.txt", EXP], physical_schemes=catalog.stores.keys(), ttl=timedelta(seconds=-1)
    )
    out = run_file_sync(run_file(tmp_path, docs), catalog=catalog, runs_root=runs, broker=stale)
    assert out.status == "failed" and "expired" in str(out.error)
    types = [e.type for e in read_events(out.folder / "evidence")]
    assert types[:3] == ["run_created", "access_requested", "access_denied"] and types[-1] == "run_failed"
    check = verify_run(out.folder, catalog=catalog)
    assert check.ok, check.problems


def test_an_experiment_on_a_branch_must_be_in_the_allow_list_itself(tmp_path, docs, catalog, runs):
    write_experiment(catalog, EXP, EVAL, "first")
    branch = EXP + "?at=branch:main"
    refused(
        run_file_sync(run_file(tmp_path, docs, branch), catalog=catalog, runs_root=runs), catalog, branch, "selector"
    )
    agent = run_file(tmp_path, docs).agent
    out = asyncio.run(
        run_agent(
            agent,
            catalog=catalog,
            runs_root=runs,
            org="acme",
            domain="risk",
            env="dev",
            actor="t",
            experiment=branch,
            allow=[branch],
        )
    )
    assert out.status == "completed", out.error
    # A commit names one version only, so the run's own may be pinned to it.
    pinned = created(out)["experiment_pin"]
    assert run_file_sync(run_file(tmp_path, docs, pinned), catalog=catalog, runs_root=runs).status == "completed"


def test_a_bad_environment_is_refused_before_the_broker_or_the_catalog_hears_of_it(docs, catalog, runs, monkeypatch):
    import provevi

    asked = []
    monkeypatch.setattr(provevi, "read_experiment", lambda *a: asked.append(a))
    agent = AgentSpec(
        name="q",
        backend="litellm",
        model="m",
        prompt="p",
        settings={"mock_response": "x"},
        inputs=[InputSpec(f"file://{docs}/report.txt")],
    )
    with pytest.raises(RunSettingError, match="env"):
        asyncio.run(
            run_agent(
                agent, catalog=catalog, runs_root=runs, org="acme", domain="r", env="Bad Env", actor="t", experiment=EXP
            )
        )
    assert asked == []


@pytest.mark.parametrize("value", ["prod", "main", "ABCDEF1", "abc"])
def test_a_commit_selector_that_names_no_commit_id_must_be_in_the_allow_list(tmp_path, docs, catalog, runs, value):
    # Some stores take a branch name where a commit goes, so commit:prod could read the prod branch.
    uri = f"{EXP}?at=commit:{value}"
    refused(run_file_sync(run_file(tmp_path, docs, uri), catalog=catalog, runs_root=runs), catalog, uri, "selector")


@pytest.mark.parametrize("expires, ok", [("2999-01-01T00:00:00", True), ("tomorrow", False), (12345, False)])
def test_a_grant_s_expiry_with_no_zone_is_utc_and_one_that_does_not_parse_stops_the_run(
    tmp_path, docs, catalog, runs, expires, ok
):
    from dataclasses import replace

    from provrun.access import StubBroker

    class Odd(StubBroker):
        def decide(self, ctx, uri, mode, purpose):
            return replace(super().decide(ctx, uri, mode, purpose), expires_at=expires)

    write_experiment(catalog, EXP, EVAL, "first")
    odd = Odd([f"file://{docs}/report.txt", EXP], physical_schemes=catalog.stores.keys())
    if ok:
        out = run_file_sync(run_file(tmp_path, docs), catalog=catalog, runs_root=runs, broker=odd)
        assert out.status == "completed", out.error
    else:
        with pytest.raises(RunSettingError, match="could not decide the experiment.*not an ISO 8601 time"):
            run_file_sync(run_file(tmp_path, docs), catalog=catalog, runs_root=runs, broker=odd)
        assert not runs.exists() or not list(runs.iterdir())


def test_an_experiment_that_ends_with_a_slash_allows_no_folder(tmp_path, docs, catalog, runs):
    # In the allow list, an entry that ends with / allows every URI under it.
    from provrun.runner import _own_experiment

    assert _own_experiment(EXP + "/") == []
    refused(
        run_file_sync(run_file(tmp_path, docs, EXP + "/"), catalog=catalog, runs_root=runs),
        catalog,
        EXP + "/",
        "allow list",
    )


def test_a_refused_experiment_is_in_the_store_s_access_rows_but_has_no_runs(tmp_path, docs, catalog, runs):
    from provevi import SqliteStore

    prod = "experiment://acme/risk/prod/credit/q"
    store = SqliteStore(tmp_path / "evidence.db")
    out = run_file_sync(run_file(tmp_path, docs, prod), catalog=catalog, runs_root=runs, store=store)
    refused(out, catalog, prod, "environment prod")
    assert store.run(out.run_id)["status"] == "failed"
    assert [a["decision"] for a in store.access(out.run_id)] == ["denied"]
    assert store.experiments() == [] and store.runs_of_experiment("acme/risk/prod/credit/q") == []
    assert verify_run(out.folder, catalog=catalog, store=store).ok


def test_a_broker_that_raises_access_denied_with_a_grant_still_refuses(tmp_path, docs, catalog, runs, monkeypatch):
    from dataclasses import replace

    from provrun.access import AccessDenied, StubBroker

    class Muddled(StubBroker):
        def decide_early(self, scope, uri, mode, purpose=""):
            raise AccessDenied(replace(super().decide(scope, uri, mode, purpose), reason="no, after all"))

    import provevi

    read = []
    monkeypatch.setattr(provevi, "read_experiment", lambda *a: read.append(a))
    write_experiment(catalog, EXP, EVAL, "first")
    muddled = Muddled([f"file://{docs}/report.txt", EXP], physical_schemes=catalog.stores.keys())
    out = run_file_sync(run_file(tmp_path, docs), catalog=catalog, runs_root=runs, broker=muddled)
    assert read == []
    refused(out, catalog, EXP, "no, after all")


def test_a_refusal_with_no_grant_is_a_setting_error(tmp_path, docs, catalog, runs):
    from provrun.access import AccessDenied, Grant, StubBroker

    class NoGrant(StubBroker):
        def decide_early(self, scope, uri, mode, purpose=""):
            e = AccessDenied(Grant("g", uri, mode, "deny", "x", None, "p"))
            e.grant = None
            raise e

    broker = NoGrant([f"file://{docs}/report.txt", EXP], physical_schemes=catalog.stores.keys())
    with pytest.raises(RunSettingError, match="refused the experiment with no grant"):
        run_file_sync(run_file(tmp_path, docs), catalog=catalog, runs_root=runs, broker=broker)
    assert not runs.exists() or not list(runs.iterdir())


def test_a_refusal_is_recorded_for_the_experiment_whatever_uri_the_grant_names(tmp_path, docs, catalog, runs):
    from dataclasses import replace

    from provrun.access import AccessDenied, StubBroker

    class Elsewhere(StubBroker):
        def decide_early(self, scope, uri, mode, purpose=""):
            g = super().decide(scope, uri, mode, purpose)
            raise AccessDenied(replace(g, uri="file:///elsewhere", mode="mounted_snapshot", reason="not this one"))

    broker = Elsewhere([f"file://{docs}/report.txt", EXP], physical_schemes=catalog.stores.keys())
    out = run_file_sync(run_file(tmp_path, docs), catalog=catalog, runs_root=runs, broker=broker)
    refused(out, catalog, EXP, "not this one")
    events = read_events(out.folder / "evidence")
    assert events[1].data["mode"] == events[2].data["mode"] == "pinned_read"


def test_a_refused_experiment_with_a_parent_not_in_the_store_is_a_setting_error(tmp_path, docs, catalog, runs):
    prod = "experiment://acme/risk/prod/credit/q"
    agent = run_file(tmp_path, docs, prod).agent
    with pytest.raises(RunSettingError, match="not in the evidence store"):
        asyncio.run(
            run_agent(
                agent,
                catalog=catalog,
                runs_root=runs,
                org="acme",
                domain="risk",
                env="dev",
                actor="t",
                experiment=prod,
                parent_run="run-20260101T000000Z-00000000",
            )
        )
    assert not runs.exists() or not list(runs.iterdir())


@pytest.mark.parametrize("answer", ["none", "elsewhere", "other mode"])
def test_a_grant_for_another_request_than_the_experiment_is_a_setting_error(tmp_path, docs, catalog, runs, answer):
    from dataclasses import replace

    from provrun.access import StubBroker

    class Odd(StubBroker):
        def decide_early(self, scope, uri, mode, purpose=""):
            g = super().decide_early(scope, uri, mode, purpose)
            return {
                "none": None,
                "elsewhere": replace(g, uri="file:///elsewhere"),
                "other mode": replace(g, mode="mounted_snapshot"),
            }[answer]

    write_experiment(catalog, EXP, EVAL, "first")
    odd = Odd([f"file://{docs}/report.txt", EXP], physical_schemes=catalog.stores.keys())
    with pytest.raises(RunSettingError, match="answered for another request"):
        run_file_sync(run_file(tmp_path, docs), catalog=catalog, runs_root=runs, broker=odd)
    assert not runs.exists() or not list(runs.iterdir())


def test_project_default_experiment_canary_and_cli(tmp_path, docs, catalog, runs):
    import yaml

    from provcat import Catalog, YamlConfig
    from provevi import ProjectManifest, SqliteStore, verify_run, write_project
    from provrun import RunFile, RunFileError
    from provrun.cli import main as provr_main

    proj_uri = "project://acme/risk/dev/revenue-assistant"
    other_proj = "project://acme/risk/dev/other-proj"
    base_exp_uri = "experiment://acme/risk/dev/revenue-assistant/baseline"
    canary_exp_uri = "experiment://acme/risk/dev/revenue-assistant/canary"
    other_exp_uri = "experiment://acme/risk/dev/other-proj/exp"

    # Set up a YAML config with schemes + projects (using the mocked S3 bucket from the catalog fixture).
    cfg_path = tmp_path / "proj-catalog.yaml"
    cfg_path.write_text(
        yaml.safe_dump({"schemes": catalog.config["schemes"], "cache": {"root": str(tmp_path / "cache")}}),
        encoding="utf-8",
    )
    src = YamlConfig(cfg_path, writable=True)
    proj_cat = Catalog.open(src)
    write_experiment(
        proj_cat,
        base_exp_uri,
        Experiment("agent-eval", "Baseline prod", (), ("accuracy",), project=proj_uri, type="revenue-qa"),
        "base v1",
    )
    write_experiment(
        proj_cat,
        canary_exp_uri,
        Experiment("agent-eval", "Canary v2", (), ("accuracy",), project=proj_uri),
        "canary v1",
    )
    write_experiment(
        proj_cat,
        other_exp_uri,
        Experiment("agent-eval", "Other proj exp", (), ("f1",), project=other_proj, type="other"),
        "other v1",
    )
    proj_rec = write_project(
        proj_cat,
        proj_uri,
        ProjectManifest(
            kind="agent",
            description="Revenue assistant",
            default_experiment=base_exp_uri,
            canary_experiments=(canary_exp_uri,),
        ),
    )
    write_project(proj_cat, other_proj, ProjectManifest(kind="agent", description="No default experiment"))

    # RunFile validation for invalid project values.
    for bad_proj, match in [
        ("data://acme/x", "starts with project://"),
        ("project://acme/a/../b", "project:"),
        (f"{proj_uri}?at=branch:main", "must not carry a \\?at= selector"),
        ("project://acme", "must include an org and name"),
    ]:
        bad_rf = tmp_path / "bad-proj.yaml"
        bad_rf.write_text(
            yaml.safe_dump(
                {
                    "project": bad_proj,
                    "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "t"},
                    "agent": {
                        "name": "q",
                        "backend": "litellm",
                        "model": "openai/gpt-4o-mini",
                        "prompt": "p",
                        "settings": {"mock_response": "42"},
                        "inputs": [f"file://{docs}/report.txt"],
                    },
                }
            ),
            encoding="utf-8",
        )
        with pytest.raises(RunFileError, match=match):
            RunFile.load(bad_rf)

    store = SqliteStore(tmp_path / "proj-evidence.db")

    # 1. Run naming project only inherits default_experiment and records project and experiment metadata.
    prod_rf_path = tmp_path / "prod-run.yaml"
    prod_rf_path.write_text(
        yaml.safe_dump(
            {
                "project": proj_uri,
                "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "t"},
                "agent": {
                    "name": "q",
                    "backend": "litellm",
                    "model": "openai/gpt-4o-mini",
                    "prompt": "p",
                    "settings": {"mock_response": "42"},
                    "inputs": [f"file://{docs}/report.txt"],
                },
            }
        ),
        encoding="utf-8",
    )
    rf = RunFile.load(prod_rf_path)
    assert rf.project == proj_uri
    out_base = run_file_sync(rf, catalog=proj_cat, runs_root=runs, store=store)
    assert out_base.status == "completed"
    c_base = created(out_base)
    assert c_base["project"] == proj_uri
    assert c_base["project_sha256"] == proj_rec.sha256
    assert c_base["experiment"] == base_exp_uri
    assert c_base["experiment_project"] == proj_uri
    assert c_base["experiment_type"] == "revenue-qa"
    assert verify_run(out_base.folder, catalog=proj_cat, store=store).ok

    # 2. Canary run passes explicit canary experiment alongside project.
    out_canary = run_file_sync(rf, catalog=proj_cat, runs_root=runs, store=store, experiment=canary_exp_uri)
    assert out_canary.status == "completed"
    assert created(out_canary)["experiment"] == canary_exp_uri
    assert verify_run(out_canary.folder, catalog=proj_cat, store=store).ok
    assert store.runs_of_project(proj_uri) == sorted([out_base.run_id, out_canary.run_id])
    assert [e["uri"] for e in store.comparable_experiments(base_exp_uri)] == [canary_exp_uri]

    # 3. Unknown project, legacy 4-segment app://, and mismatched experiment.project raise RunSettingError.
    with pytest.raises(RunSettingError, match="cannot read the project"):
        run_file_sync(rf, catalog=proj_cat, runs_root=runs, store=store, project="project://acme/risk/dev/missing")
    with pytest.raises(RunSettingError, match="app://org/domain/env/project/app_name"):
        run_file_sync(
            rf, catalog=proj_cat, runs_root=runs, store=store, project=None, app="app://acme/risk/dev/legacy-four"
        )
    with pytest.raises(RunSettingError, match="belongs to project"):
        run_file_sync(rf, catalog=proj_cat, runs_root=runs, store=store, experiment=other_exp_uri)

    # 4. CLI `provr run --project` overrides project on a run file with no project/experiment.
    plain_rf_path = tmp_path / "plain-run.yaml"
    plain_rf_path.write_text(
        yaml.safe_dump(
            {
                "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "t"},
                "agent": {
                    "name": "q",
                    "backend": "litellm",
                    "model": "openai/gpt-4o-mini",
                    "prompt": "p",
                    "settings": {"mock_response": "ok"},
                    "inputs": [f"file://{docs}/report.txt"],
                },
            }
        ),
        encoding="utf-8",
    )
    # Project without default_experiment requires an explicit experiment in the run file.
    rc_missing = provr_main(
        [
            "--runs",
            str(runs),
            "--store",
            f"sqlite:///{store.path}",
            "run",
            str(plain_rf_path),
            "--config",
            str(cfg_path),
            "--project",
            other_proj,
        ]
    )
    assert rc_missing == 1

    explicit_other_rf = tmp_path / "other-exp-run.yaml"
    explicit_other_rf.write_text(
        yaml.safe_dump(
            {
                "experiment": other_exp_uri,
                "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "t"},
                "agent": {
                    "name": "q",
                    "backend": "litellm",
                    "model": "openai/gpt-4o-mini",
                    "prompt": "p",
                    "settings": {"mock_response": "ok"},
                    "inputs": [f"file://{docs}/report.txt"],
                },
            }
        ),
        encoding="utf-8",
    )
    rc = provr_main(
        [
            "--runs",
            str(runs),
            "--store",
            f"sqlite:///{store.path}",
            "run",
            str(explicit_other_rf),
            "--config",
            str(cfg_path),
            "--project",
            other_proj,
        ]
    )
    assert rc == 0
    assert len(store.runs_of_project(other_proj)) == 1


def test_run_file_and_sweep_spec_reject_legacy_4seg_app_uri() -> None:
    """RunFile.from_dict and SweepSpec.from_dict enforce 5-segment app:// URIs at parse time."""
    from provrun import RunFile, RunFileError, SweepSpec

    base_run = {
        "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
        "agent": {"name": "a", "backend": "litellm", "model": "openai/gpt-4o-mini", "prompt": "hi"},
    }
    for bad_app in (
        "app://acme/risk/dev/old-4seg",
        "app://acme/risk/dev/proj/bot?at=commit:abc",
    ):
        with pytest.raises(RunFileError, match="5-segment|selector"):
            RunFile.from_dict({**base_run, "app": bad_app})

    ok_rf = RunFile.from_dict({**base_run, "app": "app://acme/risk/dev/proj/bot"})
    assert ok_rf.app == "app://acme/risk/dev/proj/bot"

    base_sweep = {
        "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
        "setups": [{"name": "s1", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
        "questions": [{"id": "q1", "prompt": "hi"}],
    }
    for bad_app in (
        "app://acme/risk/dev/old-4seg",
        "app://acme/risk/dev/proj/bot?at=commit:abc",
    ):
        with pytest.raises(RunFileError):
            SweepSpec.from_dict({**base_sweep, "app": bad_app})

    ok_sw = SweepSpec.from_dict({**base_sweep, "app": "app://acme/risk/dev/proj/bot"})
    assert ok_sw.app == "app://acme/risk/dev/proj/bot"


def test_app_default_experiment_precedence_and_app_sha256(tmp_path, docs, catalog, runs):
    """app.default_experiment overrides project.default_experiment and records app_sha256."""
    import yaml

    from provcat import Catalog, YamlConfig
    from provevi import AppManifest, ProjectManifest, SqliteStore, write_app, write_project
    from provrun import DagRunExecutor, SweepSpec
    from provrun.cli import _dry_run_preflight

    cfg_path = tmp_path / "app-precedence.yaml"
    cfg_path.write_text(
        yaml.safe_dump({"schemes": catalog.config["schemes"], "cache": {"root": str(tmp_path / "cache")}}),
        encoding="utf-8",
    )
    cat = Catalog.open(YamlConfig(cfg_path, writable=True))

    proj_uri = "project://acme/risk/dev/fin"
    proj_exp = "experiment://acme/risk/dev/fin/proj-default"
    app_exp = "experiment://acme/risk/dev/fin/app-default"
    explicit_exp = "experiment://acme/risk/dev/fin/explicit"
    app_uri = "app://acme/risk/dev/fin/chat"

    write_experiment(cat, proj_exp, Experiment("agent-eval", "Proj default", (), ("accuracy",), project=proj_uri), "p")
    write_experiment(cat, app_exp, Experiment("agent-eval", "App default", (), ("accuracy",), project=proj_uri), "a")
    write_experiment(cat, explicit_exp, Experiment("agent-eval", "Explicit", (), ("accuracy",), project=proj_uri), "e")
    proj_rec = write_project(
        cat,
        proj_uri,
        ProjectManifest(kind="agent", description="Fin project", default_experiment=proj_exp),
    )
    app_rec = write_app(
        cat,
        app_uri,
        AppManifest(name="Fin Chat", default_experiment=app_exp, experiments=(explicit_exp,)),
    )

    store = SqliteStore(tmp_path / "app-prec.db")
    rf = RunFile.from_dict(
        {
            "app": app_uri,
            "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
            "agent": {
                "name": "q",
                "backend": "litellm",
                "model": "openai/gpt-4o-mini",
                "prompt": "p",
                "settings": {"mock_response": "42"},
                "inputs": [f"file://{docs}/report.txt"],
            },
        }
    )

    # 1. Single run with app:// picks app.default_experiment over project.default_experiment and records app_sha256.
    out_app = run_file_sync(rf, catalog=cat, runs_root=runs, store=store)
    assert out_app.status == "completed", out_app.error
    c_app = created(out_app)
    assert c_app["experiment"] == app_exp
    assert c_app["project"] == proj_uri
    assert c_app["project_sha256"] == proj_rec.sha256
    assert c_app["app_instance"] == app_uri
    assert c_app["app_sha256"] == app_rec.sha256
    assert verify_run(out_app.folder, catalog=cat, store=store).ok

    # 2. Explicit experiment still takes precedence over app.default_experiment while preserving app_sha256.
    out_exp = run_file_sync(rf, catalog=cat, runs_root=runs, store=store, experiment=explicit_exp)
    assert out_exp.status == "completed", out_exp.error
    c_exp = created(out_exp)
    assert c_exp["experiment"] == explicit_exp
    assert c_exp["app_sha256"] == app_rec.sha256

    # 3. _dry_run_preflight selects app.default_experiment over project.default_experiment.
    preflight = _dry_run_preflight(
        rf,
        catalog=cat,
        store=store,
        store_uri=None,
        mode=None,
        bundle_scheme=None,
        app=None,
        project=None,
        profile_pin=None,
    )
    assert preflight["run"]["experiment"] == app_exp
    assert preflight["run"]["project"] == proj_uri

    # 4. DagRunExecutor selects app.default_experiment and records app_sha256 on the coordinator run.
    sw_spec = SweepSpec.from_dict(
        {
            "app": app_uri,
            "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
            "setups": [{"name": "s1", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
            "questions": [{"id": "q1", "prompt": "p", "mock_response": "42"}],
        }
    )
    sw_res = DagRunExecutor(sw_spec, catalog=cat, runs_root=runs, store=store).execute_sync()
    assert sw_res.dag_run_id is not None and sw_res.executed == 1
    dag_created = read_events(runs / sw_res.dag_run_id / "evidence")[0].data
    assert dag_created["experiment"] == app_exp
    assert dag_created["app_instance"] == app_uri
    assert dag_created["app_sha256"] == app_rec.sha256


def test_mandatory_experiment_enforcement_on_configured_catalogs(tmp_path, docs, catalog, runs):
    """Configured experiment catalogs enforce default attachment and fail cleanly when missing."""
    import yaml

    from provcat import Catalog, YamlConfig
    from provevi import ProjectManifest, SqliteStore, write_project
    from provrun import DagRunExecutor, SweepSpec
    from provrun.cli import _dry_run_preflight

    cfg_path = tmp_path / "mandatory-exp.yaml"
    cfg_path.write_text(
        yaml.safe_dump({"schemes": catalog.config["schemes"], "cache": {"root": str(tmp_path / "cache")}}),
        encoding="utf-8",
    )
    cat = Catalog.open(YamlConfig(cfg_path, writable=True))
    store = SqliteStore(tmp_path / "mandatory.db")

    no_def_proj = "project://acme/risk/dev/nodef"
    write_project(cat, no_def_proj, ProjectManifest(kind="agent", description="No default experiment"))

    bare_rf = RunFile.from_dict(
        {
            "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
            "agent": {
                "name": "q",
                "backend": "litellm",
                "model": "openai/gpt-4o-mini",
                "prompt": "p",
                "settings": {"mock_response": "ok"},
                "inputs": [f"file://{docs}/report.txt"],
            },
        }
    )
    bare_sweep = SweepSpec.from_dict(
        {
            "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
            "setups": [{"name": "s1", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
            "questions": [{"id": "q1", "prompt": "p", "mock_response": "ok"}],
        }
    )

    # 1. Bare run/sweep/preflight fails when default/default experiment is missing.
    with pytest.raises(RunSettingError, match="default/default"):
        run_file_sync(bare_rf, catalog=cat, runs_root=runs, store=store)
    with pytest.raises(RunSettingError, match="default/default"):
        DagRunExecutor(bare_sweep, catalog=cat, runs_root=runs, store=store).execute_sync()
    with pytest.raises(RunSettingError, match="default/default"):
        _dry_run_preflight(
            bare_rf,
            catalog=cat,
            store=store,
            store_uri=None,
            mode=None,
            bundle_scheme=None,
            app=None,
            project=None,
            profile_pin=None,
        )

    # 2. Project (or app under project) without default_experiment and no explicit experiment fails.
    with pytest.raises(RunSettingError, match="has no default_experiment"):
        run_file_sync(bare_rf, catalog=cat, runs_root=runs, store=store, project=no_def_proj)
    with pytest.raises(RunSettingError, match="has no default_experiment"):
        run_file_sync(bare_rf, catalog=cat, runs_root=runs, store=store, app="app://acme/risk/dev/nodef/bot")
    with pytest.raises(RunSettingError, match="has no default_experiment"):
        DagRunExecutor(bare_sweep, catalog=cat, runs_root=runs, store=store, project=no_def_proj).execute_sync()
    with pytest.raises(RunSettingError, match="has no default_experiment"):
        _dry_run_preflight(
            bare_rf,
            catalog=cat,
            store=store,
            store_uri=None,
            mode=None,
            bundle_scheme=None,
            app=None,
            project=no_def_proj,
            profile_pin=None,
        )

    # 3. Committing experiment://acme/risk/dev/default/default allows bare runs and auto-attaches it.
    def_exp = "experiment://acme/risk/dev/default/default"
    write_experiment(cat, def_exp, Experiment("agent-eval", "Default exp", (), ("accuracy",)), "seed default")
    out_def = run_file_sync(bare_rf, catalog=cat, runs_root=runs, store=store)
    assert out_def.status == "completed", out_def.error
    assert created(out_def)["experiment"] == def_exp

    # 4. Registering project://acme/risk/dev/default with a custom default_experiment auto-attaches both.
    def_proj = "project://acme/risk/dev/default"
    custom_def_exp = "experiment://acme/risk/dev/default/custom"
    write_experiment(
        cat, custom_def_exp, Experiment("agent-eval", "Custom default", (), ("accuracy",), project=def_proj), "custom"
    )
    write_project(
        cat, def_proj, ProjectManifest(kind="agent", description="Default project", default_experiment=custom_def_exp)
    )
    out_proj_def = run_file_sync(bare_rf, catalog=cat, runs_root=runs, store=store)
    assert out_proj_def.status == "completed", out_proj_def.error
    c_proj_def = created(out_proj_def)
    assert c_proj_def["project"] == def_proj
    assert c_proj_def["experiment"] == custom_def_exp

    sw_def = DagRunExecutor(bare_sweep, catalog=cat, runs_root=runs, store=store).execute_sync()
    assert sw_def.dag_run_id is not None and sw_def.executed == 1
    dag_ev = read_events(runs / sw_def.dag_run_id / "evidence")[0].data
    assert dag_ev["project"] == def_proj
    assert dag_ev["experiment"] == custom_def_exp


def test_parse_time_uri_grammar_rejection() -> None:
    """RunFile.from_dict and SweepSpec.from_dict reject malformed project, experiment, and reserved app URIs."""
    from provevi import RESERVED_APP_NAMES
    from provrun import SweepSpec

    base_run = {
        "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
        "agent": {"name": "a", "backend": "litellm", "model": "openai/gpt-4o-mini", "prompt": "hi"},
    }
    base_sweep = {
        "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
        "setups": [{"name": "s1", "backend": "litellm", "model": "openai/gpt-4o-mini"}],
        "questions": [{"id": "q1", "prompt": "hi"}],
    }

    # Non-4-segment project:// URIs and selector-bearing project:// URIs
    bad_projects = (
        "project://acme/risk/short",
        "project://acme/risk/dev/proj/extra",
        "project://acme/risk/dev/proj?at=commit:abc",
    )
    for bad_proj in bad_projects:
        with pytest.raises(RunFileError, match="4-segment|selector"):
            RunFile.from_dict({**base_run, "project": bad_proj})
        with pytest.raises(RunFileError, match="4-segment|selector"):
            SweepSpec.from_dict({**base_sweep, "project": bad_proj})

    # Non-5-segment experiment:// URIs
    bad_experiments = (
        "experiment://acme/risk/dev/only4",
        "experiment://acme/risk/dev/proj/exp/extra6",
        "experiment://acme",
    )
    for bad_exp in bad_experiments:
        with pytest.raises(RunFileError, match="5-segment"):
            RunFile.from_dict({**base_run, "experiment": bad_exp})
        with pytest.raises(RunFileError, match="5-segment"):
            SweepSpec.from_dict({**base_sweep, "experiment": bad_exp})

    # Reserved app:// names (including mixed/upper case)
    for reserved in sorted(RESERVED_APP_NAMES):
        for variant in (reserved, reserved.upper()):
            bad_app = f"app://acme/risk/dev/proj/{variant}"
            with pytest.raises(RunFileError, match="reserved app name"):
                RunFile.from_dict({**base_run, "app": bad_app})
            with pytest.raises(RunFileError, match="reserved app name"):
                SweepSpec.from_dict({**base_sweep, "app": bad_app})

    # Valid canonical URIs (including pinned experiment) succeed
    ok_rf = RunFile.from_dict(
        {
            **base_run,
            "project": "project://acme/risk/dev/proj",
            "app": "app://acme/risk/dev/proj/chat",
            "experiment": "experiment://acme/risk/dev/proj/baseline?at=commit:abc",
        }
    )
    assert ok_rf.project == "project://acme/risk/dev/proj"
    assert ok_rf.app == "app://acme/risk/dev/proj/chat"
    assert ok_rf.experiment == "experiment://acme/risk/dev/proj/baseline?at=commit:abc"

    ok_sw = SweepSpec.from_dict(
        {
            **base_sweep,
            "project": "project://acme/risk/dev/proj",
            "app": "app://acme/risk/dev/proj/chat",
            "experiment": "experiment://acme/risk/dev/proj/baseline?at=commit:abc",
        }
    )
    assert ok_sw.project == "project://acme/risk/dev/proj"
    assert ok_sw.app == "app://acme/risk/dev/proj/chat"
    assert ok_sw.experiment == "experiment://acme/risk/dev/proj/baseline?at=commit:abc"

    # Malformed experiment URI parse error and helper None-returns
    from provrun.executors import _row_experiment_uri
    from provrun.models import _check_manifest_uri_filename

    with pytest.raises(RunFileError, match="experiment:"):
        RunFile.from_dict({**base_run, "experiment": "experiment://acme/risk/dev/proj/exp?bad=1"})
    assert _row_experiment_uri({}) is None
    assert _check_manifest_uri_filename("not a uri", "model.yaml") is None


def test_default_project_fallback_requires_broker_authorization(tmp_path, docs, catalog, runs):
    """MF-4: bare run falling back to project://.../default must authorize it before reading."""
    import yaml

    from provcat import Catalog, YamlConfig
    from provevi import ProjectManifest, SqliteStore, write_project
    from provrun import StubBroker

    cfg_path = tmp_path / "mf4.yaml"
    cfg_path.write_text(
        yaml.safe_dump({"schemes": catalog.config["schemes"], "cache": {"root": str(tmp_path / "cache")}}),
        encoding="utf-8",
    )
    cat = Catalog.open(YamlConfig(cfg_path, writable=True))
    default_proj = "project://acme/risk/dev/default"
    custom_exp = "experiment://acme/risk/dev/default/custom"
    write_experiment(cat, custom_exp, Experiment("agent-eval", "Custom default exp", (), ("accuracy",)), "v1")
    write_project(
        cat,
        default_proj,
        ProjectManifest(kind="agent", description="Default project", default_experiment=custom_exp),
    )

    store = SqliteStore(tmp_path / "mf4.db")
    # Broker allows inputs and the custom experiment, but DENIES project://acme/risk/dev/default.
    denying_broker = StubBroker([f"file://{docs}/report.txt", custom_exp], physical_schemes=cat.stores.keys())
    bare_rf = RunFile.from_dict(
        {
            "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "tester"},
            "agent": {
                "name": "q",
                "backend": "litellm",
                "model": "openai/gpt-4o-mini",
                "prompt": "What was revenue?",
                "inputs": [f"file://{docs}/report.txt"],
                "settings": {"mock_response": "Revenue was 42 million."},
            },
        }
    )
    out = run_file_sync(
        bare_rf,
        catalog=cat,
        runs_root=runs,
        store=store,
        broker=denying_broker,
    )
    assert out.status == "failed"
    assert "denied" in str(out.error or "").lower()
    row = store.run(out.run_id)
    assert row is not None
    # Project was never read or attached to the run.
    assert row.get("project_uri") is None
    assert store.runs_of_project(default_proj) == []
    access_rows = store.access(out.run_id)
    assert any(a["uri"] == default_proj and a["decision"] == "denied" for a in access_rows)


def test_provr_judge_experiment_includes_child_agent_runs_and_excludes_judge_runs(
    tmp_path, docs, catalog, runs, capsys
):
    """MF-6: provr judge --experiment includes legitimate child agent runs and skips run_kind='judge' runs."""
    import json

    from provevi import SqliteStore
    from provrun import AgentSpec, EloJudge, cli

    exp_uri = "experiment://acme/risk/dev/childexp/eval"
    write_experiment(catalog, exp_uri, Experiment("agent-eval", "Child + judge exp", (), ("accuracy",)), "v1")
    store = SqliteStore(tmp_path / "mf6.db")
    r_parent = run_file_sync(run_file(tmp_path, docs, experiment=exp_uri), catalog=catalog, runs_root=runs, store=store)
    assert r_parent.status == "completed"
    r_child = run_file_sync(
        run_file(tmp_path, docs, experiment=exp_uri, name="run_child.yaml"),
        catalog=catalog,
        runs_root=runs,
        store=store,
        parent_run=r_parent.run_id,
    )
    assert r_child.status == "completed"

    # Run an LLM EloJudge on the pair; its internal judge run records run_kind='judge' under exp_uri.
    elo_spec = AgentSpec(
        name="elo-judge",
        backend="litellm",
        model="openai/gpt-4o-mini",
        prompt="Compare A and B.",
        settings={"mock_response": '{"winner": "a", "rationale": "better"}'},
    )
    EloJudge(
        store,
        run_ids=[r_parent.run_id, r_child.run_id],
        metric_name="pairwise_q",
        judge_spec=elo_spec,
        catalog=catalog,
        runs_root=runs,
    ).execute_sync()

    exp_rids = store.runs_of_experiment(exp_uri)
    judge_rows = [store.run(rid) for rid in exp_rids if (store.run(rid) or {}).get("run_kind") == "judge"]
    assert len(judge_rows) == 1

    # provr judge --experiment must judge BOTH r_parent and r_child, and NOT the EloJudge run.
    rc = cli.main(
        [
            "judge",
            "--experiment",
            exp_uri,
            "--store",
            f"sqlite:///{store.path}",
            "--runs",
            str(runs),
            "--metric",
            "has_revenue",
            "--contains",
            "42 million",
        ]
    )
    assert rc == 0
    out = json.loads(capsys.readouterr().out)
    judged_ids = sorted(a["target_id"] for a in out["assessments"])
    assert judged_ids == sorted([r_parent.run_id, r_child.run_id])
