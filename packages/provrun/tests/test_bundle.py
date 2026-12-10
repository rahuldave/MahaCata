"""The bundle of a run, written and committed through provcat."""

import asyncio
from types import SimpleNamespace

import boto3
import pytest
from moto import mock_aws

from provcat import Catalog
from provrun.backends.litellm import LiteLLMBackend
from provrun.evidence import EvidenceError
from provrun.runner import run_agent
from provrun.spec import AgentSpec, InputSpec

RUN_SCHEME = {
    "run": {
        "parts": ["org", "domain", "env", "project", "experiment", "run_id"],
        "rest": "path",
        "target": "s3://runs/{ref}/{org}/{domain}/{env}/{project}/{experiment}/{run_id}/{path}",
        "ref": "main",
    }
}


async def answer(**kw):
    return SimpleNamespace(
        choices=[SimpleNamespace(message=SimpleNamespace(content="42"), finish_reason="stop")],
        usage=SimpleNamespace(prompt_tokens=1, completion_tokens=1),
    )


@pytest.fixture
def aws(monkeypatch):
    for k, v in {"AWS_ACCESS_KEY_ID": "x", "AWS_SECRET_ACCESS_KEY": "x", "AWS_DEFAULT_REGION": "us-east-1"}.items():
        monkeypatch.setenv(k, v)
    with mock_aws():
        s3 = boto3.client("s3")
        s3.create_bucket(Bucket="runs")
        s3.put_bucket_versioning(Bucket="runs", VersioningConfiguration={"Status": "Enabled"})
        yield s3


def go(catalog, runs, docs, **kw):
    agent = AgentSpec(
        name="q", backend="litellm", model="m", prompt="p", inputs=[InputSpec(f"file://{docs}/report.txt")]
    )
    return asyncio.run(
        run_agent(
            agent,
            catalog=catalog,
            runs_root=runs,
            org="acme",
            domain="benefits",
            env="dev",
            actor="t",
            backend=LiteLLMBackend(answer),
            **kw,
        )
    )


def test_the_bundle_is_committed_and_reads_back_at_its_commit(aws, tmp_path, runs, docs):
    catalog = Catalog({"schemes": RUN_SCHEME}, cache_root=tmp_path / "cache")
    out = go(catalog, runs, docs, bundle_scheme="run")
    assert out.status == "completed", out.error
    assert out.bundle.uri == f"run://acme/benefits/dev/default/default/{out.run_id}"
    assert out.bundle.pinned and "?at=commit:" in out.bundle.pinned
    pinned_events = out.bundle.pinned.replace("?at=", "/evidence/events.jsonl?at=")
    assert catalog.read(pinned_events) == (out.folder / "evidence" / "events.jsonl").read_bytes()
    pinned_output = out.bundle.pinned.replace("?at=", "/output/response.txt?at=")
    assert catalog.read(pinned_output) == b"42"


def test_a_store_without_commits_keeps_the_bundle_unpinned(tmp_path, runs, docs):
    scheme = {
        "run": {
            **RUN_SCHEME["run"],
            "target": f"file://{tmp_path}/bundles/{{org}}/{{domain}}/{{env}}/{{project}}/{{experiment}}/{{run_id}}/{{path}}",
        }
    }
    del scheme["run"]["ref"]
    catalog = Catalog({"schemes": scheme}, cache_root=tmp_path / "cache")
    out = go(catalog, runs, docs, bundle_scheme="run")
    assert out.status == "completed", out.error
    assert out.bundle.pinned is None and "no commits" in out.bundle.note
    assert (
        tmp_path
        / "bundles"
        / "acme"
        / "benefits"
        / "dev"
        / "default"
        / "default"
        / out.run_id
        / "output"
        / "response.txt"
    ).exists()


def test_bundle_scope_for_derives_project_and_experiment_segments():
    from provrun.context import RunContext, bundle_scope_for
    from provrun.errors import RunSettingError

    assert bundle_scope_for(
        "experiment://acme/risk/prod/credit/baseline?at=commit:abc",
        None,
        org="acme",
        domain="eval",
        env="dev",
    ) == ("risk", "prod", "credit", "baseline")
    assert bundle_scope_for(
        None,
        "project://acme/risk/prod/credit",
        org="acme",
        domain="eval",
        env="dev",
    ) == ("risk", "prod", "credit", "default")
    assert bundle_scope_for(None, None, org="acme", domain="eval", env="dev") == ("eval", "dev", "default", "default")
    with pytest.raises(RunSettingError, match="invalid experiment URI"):
        bundle_scope_for("not a uri", None, org="acme", domain="eval", env="dev")
    with pytest.raises(RunSettingError, match="must be experiment://org/domain/env/project/name"):
        bundle_scope_for("experiment://acme/risk/dev/onlyfour", None, org="acme", domain="eval", env="dev")
    with pytest.raises(RunSettingError, match="must be experiment://org/domain/env/project/name"):
        bundle_scope_for("project://acme/risk/dev/p", None, org="acme", domain="eval", env="dev")
    with pytest.raises(RunSettingError, match="experiment org"):
        bundle_scope_for("experiment://globex/risk/dev/p/e", None, org="acme", domain="eval", env="dev")
    with pytest.raises(RunSettingError, match="invalid project URI"):
        bundle_scope_for(None, "not a uri", org="acme", domain="eval", env="dev")
    with pytest.raises(RunSettingError, match="must be project://org/domain/env/project"):
        bundle_scope_for(None, "project://acme/risk/onlythree", org="acme", domain="eval", env="dev")
    with pytest.raises(RunSettingError, match="must be project://org/domain/env/project"):
        bundle_scope_for(None, "experiment://acme/risk/dev/p/e", org="acme", domain="eval", env="dev")
    with pytest.raises(RunSettingError, match="project org"):
        bundle_scope_for(None, "project://globex/risk/dev/p", org="acme", domain="eval", env="dev")
    with pytest.raises(RunSettingError, match="bundle_domain"):
        RunContext.open(
            org="acme",
            domain="eval",
            env="dev",
            actor="t",
            broker=None,  # type: ignore[arg-type]
            resolver=None,  # type: ignore[arg-type]
            bundle_domain="bad/dom",
        )
    with pytest.raises(RunSettingError, match="bundle_env"):
        RunContext.open(
            org="acme",
            domain="eval",
            env="dev",
            actor="t",
            broker=None,  # type: ignore[arg-type]
            resolver=None,  # type: ignore[arg-type]
            bundle_env="bad/env",
        )


def test_a_bundle_that_cannot_be_written_stops_a_strict_run(tmp_path, runs, docs):
    catalog = Catalog({"schemes": RUN_SCHEME}, cache_root=tmp_path / "cache", offline=True)
    with pytest.raises(EvidenceError, match="cannot write the bundle"):
        go(catalog, runs, docs, bundle_scheme="run", mode="strict")


def _cli_setup(tmp_path):
    import yaml

    config = tmp_path / "provcat.yaml"
    config.write_text(yaml.safe_dump({"schemes": RUN_SCHEME, "cache": {"root": str(tmp_path / "cache")}}))
    return Catalog.open(str(config)), str(config)


def test_verify_compares_with_the_commit_given_on_the_command_line(aws, tmp_path, runs, docs):
    # bundle.json is in the run folder, so a forger can remove it. --bundle takes the
    # commit from outside the folder, and --require-bundle refuses a run with none.
    from provrun.cli import main

    catalog, config = _cli_setup(tmp_path)
    a = go(catalog, runs, docs, bundle_scheme="run")
    b = go(catalog, runs, docs, bundle_scheme="run")
    assert a.bundle.pinned and b.bundle.pinned
    (b.folder / "bundle.json").unlink()
    verify = ["--runs", str(runs), "verify", b.run_id, "--config", config]
    assert main(verify) == 0  # no anchor, and none required
    assert main(verify + ["--require-bundle"]) == 1
    assert main(verify + ["--bundle", b.bundle.pinned, "--require-bundle"]) == 0
    assert main(verify + ["--bundle", a.bundle.pinned]) == 1  # another run's commit


def test_verify_refuses_an_unpinned_bundle(aws, tmp_path, runs, docs):
    from provrun.cli import main

    catalog, config = _cli_setup(tmp_path)
    out = go(catalog, runs, docs, bundle_scheme="run")
    unpinned = out.bundle.pinned.split("?")[0]
    assert main(["--runs", str(runs), "verify", out.run_id, "--config", config, "--bundle", unpinned]) == 1


def test_an_input_in_a_bucket_without_versioning_fails_the_run(aws, tmp_path, runs):
    # provrun.md says an input must be pinnable. A plain bucket cannot pin a file.
    aws.create_bucket(Bucket="plain")
    aws.put_object(Bucket="plain", Key="report.txt", Body=b"42")
    catalog = Catalog({}, cache_root=tmp_path / "cache")
    agent = AgentSpec(name="q", backend="litellm", model="m", prompt="p", inputs=[InputSpec("s3://plain/report.txt")])
    out = asyncio.run(
        run_agent(
            agent,
            catalog=catalog,
            runs_root=runs,
            org="acme",
            domain="benefits",
            env="dev",
            actor="t",
            backend=LiteLLMBackend(answer),
        )
    )
    assert out.status == "failed"
    assert "version" in str(out.error).lower()
