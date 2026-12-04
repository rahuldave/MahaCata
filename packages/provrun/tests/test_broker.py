"""The stub broker: allow list, org, environment and mode."""

import pytest

from provrun.access import AccessDenied, StubBroker
from provrun.context import RunContext
from provrun.evidence import read_events
from provrun.resolve import ProvcatResolver


def ctx(tmp_path, catalog, env="dev", allow=()):
    broker = StubBroker(list(allow), physical_schemes=catalog.stores.keys())
    return RunContext.open(
        org="acme",
        domain="benefits",
        env=env,
        actor="tester",
        broker=broker,
        resolver=ProvcatResolver(catalog),
        catalog=catalog,
        runs_root=tmp_path / "runs",
    )


def test_grant_writes_request_and_grant(tmp_path, catalog, docs):
    uri = f"file://{docs}/report.txt"
    c = ctx(tmp_path, catalog, allow=[uri])
    g = c.broker.request(c, uri, "mounted_snapshot")
    assert g.granted and g.expires_at
    types = [e.type for e in read_events(c.folder / "evidence")]
    assert types == ["run_created", "access_requested", "access_granted"]


def test_a_uri_not_allowed_is_denied_and_recorded(tmp_path, catalog, docs):
    c = ctx(tmp_path, catalog, allow=[f"file://{docs}/other.txt"])
    with pytest.raises(AccessDenied, match="allow list"):
        c.broker.request(c, f"file://{docs}/report.txt", "mounted_snapshot")
    assert read_events(c.folder / "evidence")[-1].type == "access_denied"


def test_a_folder_entry_allows_what_is_under_it(tmp_path, catalog, docs):
    c = ctx(tmp_path, catalog, allow=[f"file://{docs}/"])
    assert c.broker.request(c, f"file://{docs}/notes/a.md", "mounted_snapshot").granted
    with pytest.raises(AccessDenied):
        c.broker.request(c, f"file://{docs}x/report.txt", "mounted_snapshot")


def test_a_selector_must_be_allowed_exactly(tmp_path, catalog):
    plain = "data+table://acme/benefits/dev/plans/docs"
    c = ctx(tmp_path, catalog, env="dev", allow=[plain, plain + "?at=commit:abc"])
    assert c.broker.decide(c, plain + "?at=commit:abc", "mounted_snapshot", "").granted
    assert not c.broker.decide(c, plain + "?at=commit:def", "mounted_snapshot", "").granted


def test_a_selector_cannot_take_a_dev_run_to_the_prod_branch(tmp_path, catalog):
    # Finding 1 of the review: the env part says dev, and ?at=branch:prod picks the prod branch.
    plain = "data+table://acme/benefits/dev/plans/docs"
    c = ctx(tmp_path, catalog, env="dev", allow=[plain])
    g = c.broker.decide(c, plain + "?at=branch:prod", "mounted_snapshot", "")
    assert not g.granted and "selector" in g.reason


def test_physical_uris_only_in_dev(tmp_path, catalog, docs):
    uri = f"file://{docs}/report.txt"
    c = ctx(tmp_path, catalog, env="prod", allow=[uri])
    with pytest.raises(AccessDenied, match="only in dev"):
        c.broker.request(c, uri, "mounted_snapshot")


def test_logical_uri_of_another_env_or_org_is_denied(tmp_path, catalog):
    allow = ["data+table://acme/benefits/dev/plans/docs", "data+table://globex/benefits/prod/plans/docs"]
    c = ctx(tmp_path, catalog, env="prod", allow=allow)
    assert "environment dev" in c.broker.decide(c, allow[0], "mounted_snapshot", "").reason
    assert "org globex" in c.broker.decide(c, allow[1], "mounted_snapshot", "").reason


def test_only_snapshot_mode(tmp_path, catalog, docs):
    uri = f"file://{docs}/report.txt"
    c = ctx(tmp_path, catalog, allow=[uri])
    with pytest.raises(AccessDenied, match="mounted_snapshot"):
        c.broker.request(c, uri, "mounted_readwrite")
    with pytest.raises(ValueError):
        c.broker.request(c, uri, "telepathy")


def test_a_configured_store_is_physical(tmp_path):
    # A store from the configuration, such as local-s3, is physical: a pinned URI of it
    # is granted in dev, and is not checked as scheme://org/domain/env/...
    from provcat import Catalog

    catalog = Catalog(
        {"stores": {"local-s3": {"driver": "s3", "endpoint_url": "http://localhost:1"}}}, cache_root=tmp_path / "cache"
    )
    uri = "local-s3://data/main/acme/demo/dev/report.txt?at=version:v1"
    dev = ctx(tmp_path / "dev", catalog, allow=[uri])
    g = dev.broker.decide(dev, uri, "mounted_snapshot", "")
    assert g.granted and "physical" in g.reason
    prod = ctx(tmp_path / "prod", catalog, env="prod", allow=[uri])
    assert "only in dev" in prod.broker.decide(prod, uri, "mounted_snapshot", "").reason


def test_the_stub_needs_its_physical_schemes():
    # No built-in list, which would miss configured stores.
    with pytest.raises(TypeError):
        StubBroker(["file:///x"])


def test_a_request_decided_before_the_run_opens_is_recorded_once_it_opens(tmp_path, catalog):
    from provrun.access import RunScope

    uri = "experiment://acme/benefits/dev/plans/q"
    c = ctx(tmp_path, catalog, allow=[uri, "experiment://acme/benefits/prod/plans/q"])
    scope = RunScope(c.run_id, "acme", "benefits", "dev", "tester")
    g = c.broker.decide_early(scope, uri, "pinned_read", "experiment")
    assert g.granted and g.mode == "pinned_read"
    assert [e.type for e in read_events(c.folder / "evidence")] == ["run_created"]  # nothing written yet
    c.broker.record(c, g, purpose="experiment")
    events = read_events(c.folder / "evidence")
    assert [e.type for e in events] == ["run_created", "access_requested", "access_granted"]
    assert events[2].data["grant_id"] == g.id and events[1].data == {"mode": "pinned_read", "purpose": "experiment"}
    with pytest.raises(AccessDenied, match="environment prod") as denied:
        c.broker.decide_early(scope, "experiment://acme/benefits/prod/plans/q", "pinned_read")
    # The deny is recorded once the run opens, as a deny.
    with pytest.raises(AccessDenied, match="environment prod"):
        c.broker.record(c, denied.value.grant, purpose="experiment")
    events = read_events(c.folder / "evidence")
    assert [e.type for e in events][3:] == ["access_requested", "access_denied"]
    assert events[4].data["decision"] == "deny" and events[4].refs == ("experiment://acme/benefits/prod/plans/q",)


def test_the_stub_grants_no_mode_beyond_the_two_reads(tmp_path, catalog, docs):
    uri = f"file://{docs}/report.txt"
    c = ctx(tmp_path, catalog, allow=[uri])
    for mode in ("mounted_readwrite", "retrieval", "api"):
        assert not c.broker.decide(c, uri, mode, "").granted
