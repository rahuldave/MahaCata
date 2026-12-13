"""Tests for Phase 2A interface leak fixes across provrun: Broker ABC, non-file RunWriter, QueryableEvidenceStore."""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from provcat import Catalog
from provevi import (
    EvidenceEvent,
    EvidenceStore,
    PayloadStore,
    ProfilePolicy,
    QueryableEvidenceStore,
    RunNotFound,
    RunRecord,
    RunWriter,
    compile_profile_policy,
    sha256_bytes,
)
from provrun import AgentSpec, Broker, Grant, ResourceBroker, StubBroker, run_agent
from provrun.access import RunScope, _ProfileBoundBroker
from provrun.destinations import _copy_in_process
from provrun.evidence import EvidenceRecorder
from provrun.secrets import LocalEnvSecretsManager, SecretLease, SecretsManager
from provrun.spec import build_rerun_spec
from provrun.sweep import _run_cost_usd
from provrun.worker_protocol import WORKER_PROTOCOL, TraceImporter


class MinimalBroker(Broker):
    """Custom Broker subclass implementing only decide(), verifying all ABC defaults work cleanly."""

    def __init__(
        self, *, allow_all: bool = True, sm: SecretsManager | None = None, profile: ProfilePolicy | None = None
    ):
        self._allow_all = allow_all
        self._sm = sm
        self._profile = profile
        self.decided: list[tuple[str, str, str]] = []

    @property
    def secrets_manager(self) -> SecretsManager | None:
        return self._sm

    @property
    def active_profile(self) -> ProfilePolicy | None:
        return self._profile

    def decide(self, ctx: Any, uri: str, mode: str, purpose: str) -> Grant:
        self.decided.append((uri, mode, purpose))
        expires = (datetime.now(UTC) + timedelta(hours=1)).isoformat(timespec="seconds")
        return Grant(
            "grant-custom",
            uri,
            mode,
            "grant" if self._allow_all else "deny",
            "custom allowed" if self._allow_all else "custom denied",
            expires if self._allow_all else None,
            "custom",
        )


class BareBroker(Broker):
    """Broker subclass that overrides nothing except decide() to test base property/method defaults."""

    def decide(self, ctx: Any, uri: str, mode: str, purpose: str) -> Grant:
        expires = (datetime.now(UTC) + timedelta(hours=1)).isoformat(timespec="seconds")
        return Grant("grant-bare", uri, mode, "grant", "bare allowed", expires, "bare")


class RemotePayloadStore(PayloadStore):
    """In-memory PayloadStore with no disk writes."""

    def __init__(self) -> None:
        self.blobs: dict[str, bytes] = {}

    def put(self, data: bytes | str) -> str:
        raw = data.encode("utf-8") if isinstance(data, str) else data
        d = sha256_bytes(raw)
        self.blobs.setdefault(d, raw)
        return d

    def get(self, digest: str) -> bytes:
        return self.blobs[digest]

    def names(self) -> list[str]:
        return sorted(self.blobs)


class RemoteRunWriter(RunWriter):
    """Non-file RunWriter (writes_local_files == False) storing events and manifest in memory only."""

    def __init__(self) -> None:
        self.lines: list[str] = []
        self.payloads = RemotePayloadStore()
        self._manifest: dict[str, Any] = {}

    def append(self, line: str) -> None:
        self.lines.append(line)

    def put_payload(self, data: bytes | str) -> str:
        return self.payloads.put(data)

    def get_payload(self, digest: str) -> bytes:
        return self.payloads.get(digest)

    def payload_names(self) -> list[str]:
        return self.payloads.names()

    def seal(self, manifest: dict) -> None:
        self._manifest = dict(manifest)

    def manifest(self) -> dict:
        return dict(self._manifest)


class RemoteEvidenceStore(EvidenceStore):
    """EvidenceStore returning a RemoteRunWriter that writes zero local files."""

    def __init__(self) -> None:
        self.writers: dict[str, RemoteRunWriter] = {}

    def open_run(self, run_id: str, folder: Path) -> RunWriter:
        w = RemoteRunWriter()
        self.writers[run_id] = w
        return w


class StubQueryableStore(QueryableEvidenceStore):
    """Minimal non-SQLite QueryableEvidenceStore for testing provrun spec/sweep/destinations."""

    def __init__(self, run_id: str, lines: list[str]) -> None:
        self._run_id = run_id
        self._lines = lines

    def open_run(self, run_id: str, folder: Path) -> RunWriter:
        return RemoteRunWriter()

    def read_run(self, run_id: str, folder: Path | None = None) -> RunRecord:
        if run_id != self._run_id:
            raise RunNotFound(run_id)
        lines = list(self._lines)

        class _Rec(RunRecord):
            def lines(self) -> list[str]:
                return lines

            def manifest_bytes(self) -> bytes | None:
                return None

            def payload_digest(self, name: str) -> str | None:
                return None

            def payload_files(self) -> tuple[set[str], list[str]]:
                return set(), []

        return _Rec()

    def list_runs(self) -> list[str]:
        return [self._run_id]

    def open_writable(self) -> QueryableEvidenceStore:
        return self

    def runs_reading(self, uri: str) -> list[str]:
        return []

    def runs_of_experiment(self, experiment: str) -> list[str]:
        return [self._run_id]

    def runs_of_project(self, project: str) -> list[str]:
        return [self._run_id]

    def runs_of_app(self, app: str) -> list[str]:
        return []

    def runs_of_session(self, session_id: str) -> list[str]:
        return []

    def runs_of_profile(self, profile_uri: str) -> list[str]:
        return []

    def runs_of_model(
        self, model_uri: str, *, pinned_model_id: str | None = None, org: str | None = None, env: str | None = None
    ) -> dict[str, list[str]]:
        return {"exact_uri": [], "pinned_model_id": []}

    def model_usage(self, run_ids: list[str] | tuple[str, ...]) -> dict[str, Any]:
        return {}

    def runs_of_experiments(self, experiments: list[str] | tuple[str, ...]) -> list[str]:
        return [self._run_id]

    def runs_of_agent(self, agent: str, version: str | None = None) -> list[str]:
        return [self._run_id]

    def runs_of_agent_uri(self, agent_uri: str) -> list[str]:
        return [self._run_id]

    def runs_of_span(self, span_id: str) -> list[str]:
        return []

    def experiments(
        self, *, project: str | None = None, app: str | None = None, exp_type: str | None = None
    ) -> list[dict]:
        return []

    def comparable_experiments(self, experiment: str) -> list[dict]:
        return []

    def experiment(self, experiment: str) -> dict | None:
        return None

    def agents(self) -> list[dict]:
        return []

    def agent(self, agent: str) -> dict | None:
        return None

    def run(self, run_id: str) -> dict | None:
        if run_id != self._run_id:
            return None
        return {"run_id": run_id, "run_kind": "agent", "bundle_uri": None, "actor": "alice@acme.example"}

    def access(self, run_id: str) -> list[dict]:
        return []

    def inputs(self, run_id: str) -> list[dict]:
        return []

    def child_runs(self, run_id: str) -> list[str]:
        return []

    def record_assessment(self, **kwargs: Any) -> dict[str, Any]:
        raise NotImplementedError

    def assessments(self, **kwargs: Any) -> list[dict[str, Any]]:
        return []

    def assessment_target(self, assessment_id: str) -> tuple[str, str] | None:
        return None

    def delete_assessment(self, assessment_id: str) -> bool:
        return False

    def record_pairwise(self, **kwargs: Any) -> dict[str, Any]:
        raise NotImplementedError

    def pairwise_votes(self, **kwargs: Any) -> list[dict[str, Any]]:
        return []

    def elo_ratings(self, *, experiment: str | None = None, group_by: str = "agent") -> list[dict[str, Any]]:
        return []

    def summary(self, **kwargs: Any) -> dict[str, Any]:
        return {}


def test_broker_abc_default_methods_and_authorize_mcp() -> None:
    scope = RunScope("run-1", "acme", "fin", "dev", "alice@acme.example")
    bare = BareBroker()
    assert bare.secrets_manager is None
    assert bare.active_profile is None
    bare.allow_uris(["data://acme/fin/dev/a"])  # no-op on base Broker
    assert bare.with_profile(None, secrets_manager=None) is bare
    assert bare.authorize_tool(scope, "search").granted
    g_model, lease = bare.authorize_model(scope, "openai/gpt-4o-mini", credential_ref="env:ANY")
    assert g_model.granted and lease is None

    # Profile + secrets enforcement on base Broker methods
    pol = compile_profile_policy(
        {
            "access": {"allowed_mcp_servers": ["mcp://acme/fin/dev/docs"]},
            "tools": {"allowed_tools": ["search"]},
            "execution": {"allowed_backends": ["litellm"], "allowed_models": ["openai/gpt-4o-mini"]},
        }
    )
    sm = LocalEnvSecretsManager({"API_KEY": "secret-val"})

    custom_with_pol = MinimalBroker(profile=pol)
    assert custom_with_pol.authorize_tool(scope, "search").granted
    assert not custom_with_pol.authorize_tool(scope, "shell_exec").granted
    assert not custom_with_pol.authorize_model(scope, "openai/gpt-4o-mini", backend="pydantic-ai")[0].granted
    assert not custom_with_pol.authorize_model(scope, "openai/gpt-4o-mini", credential_ref="env:API_KEY")[0].granted

    custom_with_sm = MinimalBroker(profile=pol, sm=sm)
    g_ok, got_lease = custom_with_sm.authorize_model(
        scope,
        "model://acme/fin/dev/m1",
        backend="litellm",
        credential_ref="env:API_KEY",
        resolved_model_id="openai/gpt-4o-mini",
    )
    assert g_ok.granted and isinstance(got_lease, SecretLease)
    assert not custom_with_sm.authorize_model(
        scope, "openai/gpt-4o-mini", backend="litellm", credential_ref="env:MISSING_VAR"
    )[0].granted

    denied_broker = MinimalBroker(allow_all=False, profile=pol, sm=sm)
    assert not denied_broker.authorize_model(
        scope, "model://acme/fin/dev/m1", backend="litellm", resolved_model_id="openai/gpt-4o-mini"
    )[0].granted

    # authorize_mcp covers invalid URI, wrong scheme, wrong mode, profile/scope checks, inner deny, tool deny, grant
    assert not custom_with_pol.authorize_mcp(scope, "not a valid uri :::").granted
    assert not custom_with_pol.authorize_mcp(scope, "data://acme/fin/dev/docs").granted
    assert not custom_with_pol.authorize_mcp(scope, "mcp://acme/fin/dev/docs", mode="pinned_read").granted
    assert not custom_with_pol.authorize_mcp(scope, "mcp://acme/fin/dev/forbidden").granted
    assert not denied_broker.authorize_mcp(scope, "mcp://acme/fin/dev/docs").granted
    assert not custom_with_pol.authorize_mcp(scope, "mcp://acme/fin/dev/docs", tool_name="shell_exec").granted
    assert custom_with_pol.authorize_mcp(scope, "mcp://acme/fin/dev/docs", tool_name="search").granted

    # StubBroker / ResourceBroker / _ProfileBoundBroker allow_uris and with_profile
    stub = StubBroker([], physical_schemes=["file"])
    stub.allow_uris(["data://acme/fin/dev/x"])
    assert "data://acme/fin/dev/x" in stub.allow

    rb = ResourceBroker([], physical_schemes=["file"])
    assert rb.active_profile is None
    assert rb.with_profile(None, secrets_manager=None) is rb
    rb.allow_uris(["data://acme/fin/dev/y"])
    assert "data://acme/fin/dev/y" in rb.allow
    rb_bound = rb.with_profile(pol, secrets_manager=sm)
    assert isinstance(rb_bound, ResourceBroker)
    assert rb_bound.active_profile is pol
    assert rb_bound.secrets_manager is sm
    rb_double = rb_bound.with_profile(pol)
    assert isinstance(rb_double, _ProfileBoundBroker)
    assert rb_double.active_profile is pol
    assert rb_double.with_profile(None, secrets_manager=None) is rb_double
    rb_double.allow_uris(["data://acme/fin/dev/z"])
    assert "data://acme/fin/dev/z" in rb_bound.allow

    pbb_noprof = _ProfileBoundBroker(stub, None, secrets_manager=sm)
    assert pbb_noprof.active_profile is None
    pbb_upgraded = pbb_noprof.with_profile(pol)
    assert isinstance(pbb_upgraded, _ProfileBoundBroker)
    assert pbb_upgraded.active_profile is pol
    assert pbb_upgraded.secrets_manager is sm
    pbb_layered = pbb_upgraded.with_profile(pol)
    assert isinstance(pbb_layered, _ProfileBoundBroker)

    # R1 MF-4a regression: _ProfileBoundBroker uses its own _secrets_manager when overriding inner's SecretsManager
    resolved_by: list[str] = []

    class _TrackingSM(LocalEnvSecretsManager):
        def __init__(self, label: str, env_map: dict[str, str]) -> None:
            super().__init__(env_map)
            self._label = label

        def resolve(self, ref: str, *, ttl_seconds: int = 3600) -> SecretLease:
            resolved_by.append(self._label)
            return super().resolve(ref, ttl_seconds=ttl_seconds)

    sm_inner = _TrackingSM("inner", {"API_KEY": "inner-secret"})
    sm_outer = _TrackingSM("outer", {"API_KEY": "outer-secret"})
    inner_with_sm = MinimalBroker(profile=pol, sm=sm_inner)
    wrapped_override = inner_with_sm.with_profile(pol, secrets_manager=sm_outer)
    assert wrapped_override.secrets_manager is sm_outer
    g_ov, lease_ov = wrapped_override.authorize_model(
        scope,
        "model://acme/fin/dev/m1",
        backend="litellm",
        credential_ref="env:API_KEY",
        resolved_model_id="openai/gpt-4o-mini",
    )
    assert g_ov.granted and lease_ov is not None
    assert resolved_by == ["outer"]

    # R1 MF-4b regression: _ProfileBoundBroker.authorize_mcp enforces BOTH outer and inner MCP/tool policies
    strict_mcp_pol = compile_profile_policy(
        {
            "access": {"allowed_mcp_servers": ["mcp://acme/fin/dev/docs"]},
            "tools": {"allowed_tools": ["search"]},
        }
    )
    lax_mcp_pol = compile_profile_policy(
        {
            "access": {"allowed_mcp_servers": ["mcp://acme/fin/dev/docs", "mcp://acme/fin/dev/other"]},
            "tools": {"allowed_tools": ["search", "extra"]},
        }
    )
    strict_inner = MinimalBroker(profile=strict_mcp_pol)
    lax_outer_wrapped = strict_inner.with_profile(lax_mcp_pol)
    assert not lax_outer_wrapped.authorize_mcp(scope, "not a uri :::").granted
    assert not lax_outer_wrapped.authorize_mcp(scope, "data://acme/fin/dev/docs").granted
    assert not lax_outer_wrapped.authorize_mcp(scope, "mcp://acme/fin/dev/docs", mode="pinned_read").granted
    assert not lax_outer_wrapped.authorize_mcp(scope, "mcp://acme/fin/dev/blocked-outer").granted
    assert not lax_outer_wrapped.authorize_mcp(scope, "mcp://acme/fin/dev/other").granted
    assert not lax_outer_wrapped.authorize_mcp(scope, "mcp://acme/fin/dev/docs", tool_name="blocked-outer-tool").granted
    assert not lax_outer_wrapped.authorize_mcp(scope, "mcp://acme/fin/dev/docs", tool_name="extra").granted
    assert lax_outer_wrapped.authorize_mcp(scope, "mcp://acme/fin/dev/docs", tool_name="search").granted

    # R2 MF-4 regression: model:// scheme confinement enforced in Broker.authorize_model and _ProfileBoundBroker
    no_model_scheme_pol = compile_profile_policy(
        {
            "access": {"denied_schemes": ["model"]},
            "execution": {"allowed_models": ["openai/gpt-4o-mini"]},
        }
    )
    direct_no_model = MinimalBroker(profile=no_model_scheme_pol)
    assert not direct_no_model.authorize_model(
        scope, "model://acme/fin/dev/m1", resolved_model_id="openai/gpt-4o-mini"
    )[0].granted
    wrapped_no_model = MinimalBroker().with_profile(no_model_scheme_pol)
    assert not wrapped_no_model.authorize_model(
        scope, "model://acme/fin/dev/m1", resolved_model_id="openai/gpt-4o-mini"
    )[0].granted


def test_custom_broker_runs_end_to_end_with_run_agent_and_worker_ingestor(tmp_path: Path) -> None:
    cat = Catalog({"stores": {"local": {"driver": "file", "root": str(tmp_path)}}}, cache_root=tmp_path / "cache")
    pol = compile_profile_policy({"tools": {"allowed_tools": ["calc"]}})
    custom_broker = MinimalBroker()

    from provrun.backends import InProcessBackend, RunResult

    class _EchoBackend(InProcessBackend):
        name = "echo-test"

        async def execute(self, spec: Any, ctx: Any, cancel: Any) -> RunResult:
            return RunResult(output="hello from custom broker", duration=0.01)

    out = asyncio.run(
        run_agent(
            AgentSpec(
                name="custom-broker-agent",
                backend="echo-test",
                model="echo",
                prompt="hi",
                tools=["calc"],
            ),
            catalog=cat,
            broker=custom_broker,
            backend=_EchoBackend(),
            profile=pol,
            org="acme",
            domain="fin",
            env="dev",
            actor="alice@acme.example",
            runs_root=tmp_path / "runs",
        )
    )
    assert out.status == "completed", out.error

    # Verify TraceImporter calls broker.authorize_tool directly without getattr
    events_file = tmp_path / "worker.ndjson"
    events_file.write_text(
        json.dumps({"schema": WORKER_PROTOCOL, "seq": 1, "kind": "step_completed", "tool": "calc"}) + "\n",
        encoding="utf-8",
    )

    class _FakeRecorder:
        def __init__(self) -> None:
            self.events: list[tuple[str, str]] = []

        def emit(self, event_type: str, component: str, **kwargs: Any) -> None:
            self.events.append((event_type, component))

        def put_payload(self, data: Any) -> str:
            return sha256_bytes(str(data).encode("utf-8"))

    class _FakeCtx:
        org = "acme"
        domain = "fin"
        env = "dev"
        actor = "alice@acme.example"
        run_id = "run-20260101T000000Z-33333333"
        broker = custom_broker.with_profile(pol)
        recorder = _FakeRecorder()

    ingestor = TraceImporter(_FakeCtx(), events_file)  # type: ignore[arg-type]
    ingestor.poll()
    assert ingestor.imported_count == 1
    assert any(ev[0] == "access_granted" for ev in ingestor.ctx.recorder.events)


def test_evidence_recorder_seals_non_file_run_writer_without_disk_files(tmp_path: Path) -> None:
    remote_store = RemoteEvidenceStore()
    ev_dir = tmp_path / "remote-run" / "evidence"
    rec = EvidenceRecorder(
        run_id="run-20260101T000000Z-44444444",
        folder=ev_dir,
        actor="alice@acme.example",
        mode="strict",
        store=remote_store,
    )
    rec.emit("run_created", "test", data={"ok": True})
    sha = rec.writer.put_payload("remote payload body")
    assert rec.writer.get_payload(sha) == b"remote payload body"
    manifest = rec.close()
    assert manifest["complete"] is True
    assert manifest["events"] == 1
    assert manifest["payloads"] == [sha]
    assert not (ev_dir / "events.jsonl").exists()
    assert not (ev_dir / "manifest.json").exists()


def test_provrun_consumers_accept_custom_queryable_evidence_store(tmp_path: Path) -> None:
    run_id = "run-20260101T000000Z-55555555"
    e1 = EvidenceEvent(
        run_id=run_id,
        seq=1,
        time="2026-01-01T00:00:00Z",
        type="run_created",
        component="Runner",
        actor="alice@acme.example",
        data={
            "org": "acme",
            "domain": "fin",
            "env": "dev",
            "spec": {"name": "a1", "backend": "litellm", "model": "echo", "prompt": "hi"},
        },
    )
    l1 = e1.line()
    e2 = EvidenceEvent(
        run_id=run_id,
        seq=2,
        time="2026-01-01T00:00:01Z",
        type="model_called",
        component="Backend",
        actor="alice@acme.example",
        data={"cost_usd": 0.0125},
        prev=sha256_bytes(l1.encode("utf-8")),
    )
    store = StubQueryableStore(run_id, [l1, e2.line()])

    rf = build_rerun_spec(store, run_id)
    assert rf["agent"]["name"] == "a1"
    assert _run_cost_usd(store, run_id) == pytest.approx(0.0125)

    # Non-file/non-SQLite store returns clean error message in _copy_in_process without isinstance(SqliteStore)
    res = _copy_in_process(run_id, store, tmp_path, policy=object(), environ={})
    assert "StubQueryableStore" in res["error"]
