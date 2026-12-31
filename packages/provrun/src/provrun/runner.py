"""Run one agent spec from start to end.

Before the run folder is made, the broker decides the run's experiment, if
it names one, and provrun pins it if the broker allows it. Then the steps,
each of which writes its evidence:

1. Open the run context, and record the broker's decision on the experiment.
   A refusal fails the run here.
2. Ask the broker for each input.
3. Resolve each grant to a snapshot.
4. Stage the snapshots.
5. Run the backend.
6. Check that the inputs did not change, and collect the outputs.
7. Finish the run and write the bundle.

A failure at any step writes run_failed, and the bundle is still written.

A program runs a run file the way ``provr run`` does::

    outcome = run_file_sync(RunFile.load("run.yaml"), catalog=Catalog.open())
    outcome.to_dict()

``run_agent`` takes the parts one by one, and the broker, resolver, stager
and backend can be passed in.
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import hashlib
import re
import shutil
import sys
import tempfile
import warnings
from collections.abc import Callable, Sequence
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any, Literal

from provcat import Catalog, ProvcatError, UriError, parse
from provevi import (
    AppNotFound,
    EvidenceStore,
    ProfilePolicy,
    ProveviError,
    compile_profile_policy,
    default_runs_root,
    read_profile_chain,
)
from provevi.telemetry import TelemetryPolicy

from .access import (
    AccessDenied,
    Broker,
    Grant,
    ResourceBroker,
    RunScope,
    StubBroker,
    _ProfileBoundBroker as _ProfileBoundBroker,
)
from .backends import Backend, RunResult, load_backend
from . import otel
from .context import Bundle, RunContext, bundle_scope_for, check_segment, evidence_mode, new_run_id
from .errors import RunPausedSignal, RunSettingError
from .models import ModelResolver
from .outputs import Artifact, Outputter, generate_workspace_patch
from .resolve import ProvcatResolver, Resolver
from .secrets import SecretLease, SecretsManager
from .spec import AgentSpec, RunFile
from .stagers import LocalBindStager, Stager, _validate_stage_names
from .telemetry import Telemetry, load_policy

__all__ = [
    "IsolatedPreflightResult",
    "RunOutcome",
    "preflight_isolated_run",
    "preflight_isolated_sweep",
    "run_agent",
    "run_file",
    "run_file_sync",
]


_SESSION_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}\Z")


def _valid_session_id(value: Any) -> bool:
    """Return True if value is a safe multi-turn session identifier (<= 128 chars, no '..')."""
    return (
        isinstance(value, str) and len(value) <= 128 and ".." not in value and _SESSION_ID.fullmatch(value) is not None
    )


def _valid_run_id(value: Any) -> bool:
    """Return True if value is a valid root or dotted child run ID (<= 128 chars, no '..')."""
    return isinstance(value, str) and len(value) <= 128 and ".." not in value and _RUN_ID.fullmatch(value) is not None


@dataclass
class RunOutcome:
    """What a run gives back, including its ID, status, folder, bundle, and result or error.

    run_agent raises, and gives no outcome, for the errors its docstring lists."""

    run_id: str  # The run's ID
    status: str  # "completed", "paused", or "failed"
    folder: Path  # The run folder
    bundle: Bundle  # Where the bundle went
    result: RunResult | None = None  # What the backend returned; None if the run failed before or in the backend
    artifacts: list[Artifact] | None = None  # Files in the output folder, even on failure; None if not collected
    error: BaseException | None = None  # The Exception that failed the run; None when completed or paused
    mlflow: dict | None = None  # Where the sealed run was copied in MLflow, when the policy approves a place

    def to_dict(
        self,
    ) -> dict:  # The run ID, status, folder, bundle URI, pin, note and error, and mlflow when there is a copy
        """Give the summary that ``provr run`` prints, as plain values.

        It has ``mlflow`` only when the run was to be copied into MLflow."""
        d = {
            "run_id": self.run_id,
            "status": self.status,
            "folder": str(self.folder),
            "bundle": self.bundle.uri,
            "pinned": self.bundle.pinned,
            "note": self.bundle.note,
            "error": f"{self.error.__class__.__name__}: {self.error}" if self.error else None,
        }
        if self.mlflow is not None:
            d["mlflow"] = self.mlflow
        return d


def input_name(uri: str, given: str | None) -> str:
    """Return the staged filename for an input URI, using given or the final URI segment."""
    if given:
        return given
    from provcat import parse

    u = parse(uri)
    return u.segments[-1] if u.segments else u.authority


_CODE_RUNTIMES: tuple[str, ...] = ("bwrap", "sandbox_exec", "none", "single_container")
_VALID_RUNTIMES: tuple[str, ...] = (*_CODE_RUNTIMES, "subprocess", "in_process")


def _normalize_runtime_name(runtime: str | None) -> str | None:
    """Validate and normalize runtime names (mapping ``'docker'`` to ``'single_container'``)."""
    if runtime is None:
        return None
    if not isinstance(runtime, str) or not runtime.strip():
        raise RunSettingError(f"runtime must be a non-empty string; got {runtime!r}")
    clean = runtime.strip()
    if clean.lower() == "docker":
        clean = "single_container"
    if clean not in _VALID_RUNTIMES:
        raise RunSettingError(f"runtime must be one of {(*_VALID_RUNTIMES, 'docker')}; got {runtime!r}")
    return clean


def _parse_settings_runtime(settings: dict[str, Any]) -> str | None:
    """Validate optional ``agent.settings['runtime']`` and normalize aliases."""
    if "runtime" not in settings or settings["runtime"] is None:
        return None
    raw = settings["runtime"]
    if not isinstance(raw, str) or not raw.strip():
        raise RunSettingError(f"agent.settings['runtime'] must be a non-empty string, got {raw!r}")
    clean = raw.strip()
    if clean.lower() == "docker":
        clean = "single_container"
    if clean not in _CODE_RUNTIMES:
        raise RunSettingError(f"agent.settings['runtime'] must be one of {(*_CODE_RUNTIMES, 'docker')}, got {raw!r}")
    return clean


def _select_code_runtime(
    manifest: Any,
    settings: dict[str, Any],
    *,
    explicit_runtime: str | None,
    mode: str,
) -> str:
    """Select the effective code+pkg:// runtime (local sandbox or ``single_container``)."""
    from .code_pkg import resolve_local_sandbox

    settings_rt = _parse_settings_runtime(settings)
    if explicit_runtime is not None and settings_rt is not None and explicit_runtime != settings_rt:
        raise RunSettingError(
            f"explicit runtime ({explicit_runtime!r}) conflicts with agent.settings['runtime'] ({settings_rt!r})"
        )
    requested_rt = explicit_runtime or settings_rt

    if requested_rt == "single_container":
        if manifest.container is None:
            raise RunSettingError(f"code package {manifest.name!r} has no runtime.container section")
        return "single_container"
    if requested_rt is not None:
        sb = resolve_local_sandbox(manifest, settings, mode=mode)
        if sb is None:
            raise RunSettingError(
                f"code package {manifest.name!r} has no runtime.local_uv section for runtime {requested_rt!r}"
            )
        if requested_rt != sb:
            raise RunSettingError(f"explicit runtime ({requested_rt!r}) conflicts with resolved code runtime ({sb!r})")
        return sb
    if manifest.local_uv is not None and (mode == "lenient" or manifest.container is None):
        sb = resolve_local_sandbox(manifest, settings, mode=mode)
        assert sb is not None
        return sb
    assert manifest.container is not None
    return "single_container"


async def run_agent(
    agent: AgentSpec,  # The agent to run
    *,
    catalog: Catalog,  # The catalog that resolves and snapshots the inputs, pins the experiment and takes the bundle
    org: str,  # The run's org, one part of the run URI
    domain: str,  # The run's domain, one part of the run URI
    env: str,  # The run's environment, one part of the run URI; dev makes the evidence mode lenient by default
    actor: str,  # Who runs it; each event records it
    allow: list[str] | None = None,  # More URIs that the default StubBroker allows; unused when broker is given
    broker: Broker | None = None,  # Decides each request; None uses StubBroker for inputs, allow, and experiment
    resolver: Resolver | None = None,  # Makes each input's snapshot; None is a ProvcatResolver on catalog
    stager: Stager | None = None,  # Stages the snapshots for the agent; None uses LocalBindStager
    backend: Backend | None = None,  # Runs the agent; None loads the backend that the spec names
    runs_root: Path | None = None,  # The folder that holds run folders; None is provevi's default runs root
    mode: str | None = None,  # The evidence mode, "strict" or "lenient"; None is lenient in dev and strict elsewhere
    bundle_scheme: str | None = None,  # A logical scheme to write the bundle through; None keeps it in the run folder
    store: EvidenceStore | None = None,  # The provevi store for the evidence; None is the file store in the run folder
    policy: TelemetryPolicy | str | Path | None = None,  # Policy or file; None uses env var or deny-all policy
    telemetry: dict | None = None,  # A run file's telemetry section, which narrows the policy
    feed: Any = None,  # LiveFeed receiving each event and streamed text piece; start_run creates one
    experiment: str | None = None,  # The URI of the experiment that the run belongs to
    app: str | None = None,  # Optional 5-segment user-facing app://org/domain/env/project/app_name URI
    project: str | None = None,  # Optional cataloged project:// URI; inherits default_experiment
    profile_pin: str | None = None,  # Optional resolved profile:// pin recorded on the run
    parent_run: str | None = None,  # The ID of the run that started this one, which run_created records
    run_id: str | None = None,  # Optional explicit run ID (root or child <parent>.<setup>.<node>)
    run_kind: str = "agent",  # Run kind recorded in run_created: "agent" (default), "dag", or "judge"
    depends_on_runs: list[str] | None = None,  # Optional upstream run IDs for DAG child runs
    agent_uri: str | None = None,  # Optional logical agent:// manifest URI recorded in run_created
    agent_pinned: str | None = None,  # Optional pinned agent:// manifest URI recorded in run_created
    agent_sha256: str | None = None,  # Optional SHA-256 of the resolved agent.yaml manifest
    profile: ProfilePolicy | None = None,  # Optional compiled ProfilePolicy enforced before reads and execution
    secrets_manager: SecretsManager | None = None,  # Optional host SecretsManager for model credential_ref leases
    surface: str | None = None,  # Optional app access surface label (for example react_app, api or cli)
    external_facing: bool = False,  # Whether this invocation is exposed to external callers
    session_id: str | None = None,  # Optional multi-turn session identifier grouping related runs
    runtime: str | None = None,  # Optional execution runtime label (for example in_process, bwrap or single_container)
    code_pin: str | None = None,  # Optional pinned code+pkg:// URI recorded on run_created
    image_digest: str | None = None,  # Optional OCI image digest recorded on run_created
    code_dir: str | Path | None = None,  # Optional dev-only local code directory for code+pkg:// worker runs
    execution_id: str | None = None,  # Optional orchestration execution ID propagated to container labels and evidence
    attempt_index: int | None = None,  # Optional 1-based attempt number within execution_id
    allow_http_loopback: bool = False,  # Operator opt-in allowing http://127.0.0.1 MCP upstreams in BrokerGateway
    prompt_suffix: str | None = None,  # Optional suffix appended after resolving a prompt:// URI on agent.prompt
    resolved_image: Any = None,  # Optional host-verified ResolvedImageContext for single_container runs
    container_image: str | None = None,  # Optional container OCI ref or image:// URI overriding code.yaml
) -> RunOutcome:  # Run outcome (completed, paused, or failed; failed outcomes hold their error)
    """Run one agent spec once, and seal its evidence and bundle.

    provrun.telemetry says what a run does with the policy.

    A bad setting, a telemetry section that widens the policy, or an unknown
    backend raises RunSettingError before the run folder is made; so does a
    telemetry problem in strict mode. Any later Exception fails the run, and
    the outcome holds it, but for these, which are raised as the run ends:

    - EvidenceError, when finishing the run fails. In strict mode, this covers
      an event that could not be written, such as run_completed, or a bundle
      that could not be written. In either mode, it covers evidence that could
      not be sealed.
    - CancelledError, for a cancel.
    - another BaseException that is not an Exception.

    An error while the run opens, once its folder is made, is raised too. Examples
    include a store that cannot open the run or, in strict mode, a run_created
    that cannot be written. The folder is left, and there is no outcome.

    A cancel before the run opens, while the telemetry is set up, the broker
    decides the experiment, the experiment is pinned or the parent run is
    checked, leaves no run folder and no run_failed. A cancel after that, or
    another BaseException, is raised once the run is sealed, with run_failed.
    A BaseException of its own kind is recorded as itself. A KeyboardInterrupt
    or SystemExit raised in the agent reaches the run as a cancel. Asyncio
    raises it out of the backend's task, run_failed records CancelledError,
    and the caller gets the KeyboardInterrupt or SystemExit.

    The run asks the broker for the experiment first, in the mode
    pinned_read, and records the decision once it opens. A refusal is
    recorded as access_denied, and the run fails without reading the
    experiment. Otherwise the run pins it through catalog, so the catalog's
    checks and hooks see it, and run_created records the URI, the pin and the
    SHA-256 of its file. An experiment that cannot be pinned raises
    RunSettingError before the run folder is made.

    parent_run must be a run in the same evidence store, or under runs_root
    for the file store, or RunSettingError is raised; a store that cannot
    read runs back is not checked."""
    if parent_run is not None and not _valid_run_id(parent_run):
        raise RunSettingError(f"parent_run must be a run ID, such as run-20260101T000000Z-0a1b2c3d; got {parent_run!r}")
    if run_id is not None and not _valid_run_id(run_id):
        raise RunSettingError(f"run_id must be a valid run ID (<= 128 chars, no '..'); got {run_id!r}")
    if run_kind not in ("agent", "dag", "judge"):
        raise RunSettingError(f"run_kind must be 'agent', 'dag', or 'judge'; got {run_kind!r}")
    if depends_on_runs is not None:
        if not isinstance(depends_on_runs, list) or not all(_valid_run_id(d) for d in depends_on_runs):
            raise RunSettingError("depends_on_runs must be a list of valid run IDs")
    if profile_pin is not None:
        if not isinstance(profile_pin, str) or not profile_pin.startswith("profile://"):
            raise RunSettingError(f"profile_pin must start with profile://; got {profile_pin!r}")
        from provcat import UriError, parse

        try:
            parse(profile_pin)
        except UriError as e:
            raise RunSettingError(f"profile_pin is not a valid URI: {e}") from e
    if profile is not None and not isinstance(profile, ProfilePolicy):
        raise RunSettingError(f"profile must be a ProfilePolicy; got {type(profile).__name__}")
    if secrets_manager is not None and not isinstance(secrets_manager, SecretsManager):
        raise RunSettingError(f"secrets_manager must be a SecretsManager; got {type(secrets_manager).__name__}")
    if surface is not None:
        if not isinstance(surface, str) or not surface.strip():
            raise RunSettingError("surface must be a non-empty string")
        surface = surface.strip()
    if session_id is not None:
        if not _valid_session_id(session_id.strip() if isinstance(session_id, str) else session_id):
            raise RunSettingError(
                f"session_id must match [A-Za-z0-9][A-Za-z0-9._:-]{{0,127}} without '..'; got {session_id!r}"
            )
        session_id = session_id.strip()
    for field_name, field_val in (("runtime", runtime), ("code_pin", code_pin), ("image_digest", image_digest)):
        if field_val is not None and (not isinstance(field_val, str) or not field_val.strip()):
            raise RunSettingError(f"{field_name} must be a non-empty string")
    if runtime is not None:
        runtime = runtime.strip()
    if code_pin is not None:
        code_pin = code_pin.strip()
    if image_digest is not None:
        image_digest = image_digest.strip()
    if not isinstance(allow_http_loopback, bool):
        raise RunSettingError(f"allow_http_loopback must be a bool; got {type(allow_http_loopback).__name__}")
    if resolved_image is not None:
        from .image_resolver import ResolvedImageContext

        if not isinstance(resolved_image, ResolvedImageContext):
            raise RunSettingError(f"resolved_image must be a ResolvedImageContext; got {type(resolved_image).__name__}")
    if container_image is not None:
        from .code_pkg import _validate_oci_image_ref

        container_image = _validate_oci_image_ref(container_image, field_name="container_image")
    tel = Telemetry.prepare(load_policy(policy), telemetry, evidence_mode(env, mode))
    try:
        # The start's checks scan the libraries, which takes a fifth of a second,
        # so entering runs in a thread. A cancel waits for it, and then leaves.
        applied = tel.applied(store, close=False)
        entered, cancelled = await _in_thread(applied.__enter__)
        with contextlib.ExitStack() as stack:
            if entered.exception() is None:
                stack.push(applied)
            if cancelled:
                raise asyncio.CancelledError
            entered.result()
            # The environment is set now, before the backend imports its library.
            outcome = await _run_agent(
                agent,
                tel,
                catalog=catalog,
                org=org,
                domain=domain,
                env=env,
                actor=actor,
                allow=allow,
                broker=broker,
                resolver=resolver,
                stager=stager,
                backend=backend,
                runs_root=runs_root,
                mode=mode,
                bundle_scheme=bundle_scheme,
                store=store,
                feed=feed,
                experiment=experiment,
                app=app,
                project=project,
                profile_pin=profile_pin,
                parent_run=parent_run,
                run_id=run_id,
                run_kind=run_kind,
                depends_on_runs=depends_on_runs,
                agent_uri=agent_uri,
                agent_pinned=agent_pinned,
                agent_sha256=agent_sha256,
                profile=profile,
                secrets_manager=secrets_manager,
                surface=surface,
                external_facing=external_facing,
                session_id=session_id,
                runtime=runtime,
                code_pin=code_pin,
                image_digest=image_digest,
                code_dir=code_dir,
                execution_id=execution_id,
                attempt_index=attempt_index,
                allow_http_loopback=allow_http_loopback,
                prompt_suffix=prompt_suffix,
                resolved_image=resolved_image,
                container_image=container_image,
            )
    finally:
        if tel.routes is not None:
            # Sending the last spans can take seconds, so it goes in a thread too.
            await _off_loop(tel.routes.close)
    if tel.routes is not None and tel.routes.mlflow is not None:
        # The run is sealed, and the user's variables are back.
        outcome.mlflow = await _off_loop(tel.routes.copy, outcome.run_id, store, outcome.folder / "evidence")
    return outcome


def _own_resource_uri(uri: str | None) -> list[str]:
    """Return [uri] for default broker allow-listing when uri is selectorless or immutably pinned."""
    if uri is None or uri.endswith("/"):
        return []
    from provcat import parse

    try:
        selector = parse(uri).selector
    except ProvcatError:
        return []
    if selector is None:
        return [uri]
    if selector.kind == "commit" and _COMMIT_ID.fullmatch(selector.value):
        return [uri]
    if selector.kind == "sha256" and _SHA256_ID.fullmatch(selector.value):
        return [uri]
    if selector.kind == "version" and bool(selector.value):
        return [uri]
    return []


def _decide_early_uri_sync(broker: Broker, scope: RunScope, uri: str, mode: str, purpose: str) -> Grant:
    """Authorize one pre-open resource URI through broker.decide_early and validate its Grant."""
    try:
        grant = broker.decide_early(scope, uri, mode, purpose)
    except AccessDenied as e:
        if not isinstance(e.grant, Grant):
            raise RunSettingError(f"the broker refused the {purpose} with no grant: {e}") from e
        grant = replace(e.grant, decision="deny", uri=uri, mode=mode)
    except Exception as e:
        raise RunSettingError(f"the broker could not decide the {purpose}: {e.__class__.__name__}: {e}") from e
    if not isinstance(grant, Grant) or (grant.uri, grant.mode) != (uri, mode):
        raise RunSettingError(f"the broker answered for another request than the {purpose} {uri}: {grant!r}")
    return grant


async def _decide_early_uri(broker: Broker, scope: RunScope, uri: str, mode: str, purpose: str) -> Grant:
    """Async wrapper running _decide_early_uri_sync off the event loop."""
    return await _off_loop(_decide_early_uri_sync, broker, scope, uri, mode, purpose)


def _check_profile_model(
    eff_profile: ProfilePolicy,
    requested_model: str,
    resolved_model: str | None,
    *,
    pinned_model_uri: str | None = None,
) -> None:
    """Enforce ProfilePolicy model allow/deny rules against requested URI, pinned URI and backend model ID."""
    try:
        eff_profile.check_model(requested_model, resolved_model_id=resolved_model, pinned_model_uri=pinned_model_uri)
    except ProveviError as e:
        raise RunSettingError(str(e)) from e


def _canon_uri(uri: str) -> str:
    """Canonicalize a URI string via provcat.parse(), falling back to stripped input."""
    try:
        return str(parse(uri))
    except UriError:
        return uri.strip()


def _canon_uri_base(uri: str) -> str:
    """Canonicalize a URI string without its selector and trailing slash."""
    try:
        return str(parse(uri).without_selector()).rstrip("/")
    except UriError:
        return uri.split("?", 1)[0].rstrip("/")


def validate_app_runtime(
    app_record: Any,  # Catalog AppRecord loaded via provevi.read_app
    *,
    env: str,  # Execution environment (dev, staging, prod)
    mode: str | None = None,  # Optional explicit evidence mode override ("strict" or "lenient")
    experiment: str | None = None,  # Explicit experiment URI passed by caller (None inherits default)
    project_default_experiment: str | None = None,  # Optional fallback default_experiment from owning project
    profile_pin: str | None = None,  # Explicit profile_pin passed by caller (None inherits app.profile_pin)
    profile: ProfilePolicy | None = None,  # Optional explicit ProfilePolicy passed alongside profile_pin
    surface: str | None = None,  # Access surface label (for example react_app, api, cli)
) -> str | None:  # Canonical effective profile_pin after app inheritance and validation
    """Validate app status, surface, profile_pin/profile_uri binding and experiment allowlist."""
    app_manifest = app_record.app
    if app_manifest.status in {"paused", "retired"}:
        raise RunSettingError(f"app {app_record.uri} has status {app_manifest.status!r} and cannot accept runs")
    if app_manifest.status == "draft" and env != "dev":
        raise RunSettingError(f"app {app_record.uri} has status 'draft' and is allowed only in dev, not {env!r}")
    if app_manifest.surfaces:
        if surface is None:
            raise RunSettingError(
                f"app {app_record.uri} declares surfaces {list(app_manifest.surfaces)}; pass an explicit surface"
            )
        if surface not in app_manifest.surfaces:
            raise RunSettingError(
                f"app {app_record.uri} does not allow surface {surface!r}; allowed: {list(app_manifest.surfaces)}"
            )

    app_pin = _canon_uri(app_manifest.profile_pin) if app_manifest.profile_pin else None
    req_pin = _canon_uri(profile_pin) if profile_pin else None
    if app_pin is not None:
        if req_pin is None:
            req_pin = app_pin
        elif req_pin != app_pin:
            raise RunSettingError(
                f"profile_pin {profile_pin!r} does not match app {app_record.uri} "
                f"profile_pin {app_manifest.profile_pin!r}"
            )
        if profile is not None and profile.profile_pin is not None and _canon_uri(profile.profile_pin) != app_pin:
            raise RunSettingError(
                f"profile.profile_pin {profile.profile_pin!r} does not match app profile_pin {app_pin!r}"
            )
    elif app_manifest.profile_uri:
        if evidence_mode(env, None) == "strict" or evidence_mode(env, mode) == "strict":
            raise RunSettingError(
                f"app {app_record.uri} binds profile_uri {app_manifest.profile_uri!r} "
                "without a committed profile_pin in strict mode"
            )
        if req_pin is not None and _canon_uri_base(req_pin) != _canon_uri_base(app_manifest.profile_uri):
            raise RunSettingError(
                f"profile_pin {profile_pin!r} does not match app {app_record.uri} "
                f"profile_uri {app_manifest.profile_uri!r}"
            )

    allowed_exps: dict[str, set[str | None]] = {}
    for raw_u in (
        app_manifest.default_experiment,
        *app_manifest.canary_experiments,
        *app_manifest.experiments,
    ):
        if not isinstance(raw_u, str) or not raw_u.strip():
            continue
        try:
            pu = parse(raw_u.strip())
            base = str(pu.without_selector()).rstrip("/")
            sel_str = str(pu.selector) if pu.selector is not None else None
        except UriError:
            base = raw_u.split("?", 1)[0].rstrip("/")
            sel_str = None
        allowed_exps.setdefault(base, set()).add(sel_str)

    effective_exp = (
        experiment if experiment is not None else (app_manifest.default_experiment or project_default_experiment)
    )
    if effective_exp is not None and allowed_exps:
        try:
            exp_u = parse(effective_exp.strip())
        except UriError as exc:
            raise RunSettingError(f"experiment {effective_exp!r} is not a valid URI: {exc}") from exc
        exp_base = str(exp_u.without_selector()).rstrip("/")
        if exp_base not in allowed_exps:
            raise RunSettingError(
                f"experiment {effective_exp!r} is not linked to app {app_record.uri}; allowed: {sorted(allowed_exps)}"
            )
        if exp_u.selector is not None:
            exp_sel = str(exp_u.selector)
            listed_sels = allowed_exps[exp_base]
            is_valid_commit = exp_u.selector.kind == "commit" and _COMMIT_ID.fullmatch(exp_u.selector.value) is not None
            if exp_sel not in listed_sels and not is_valid_commit:
                raise RunSettingError(
                    f"experiment {effective_exp!r} uses disallowed moving selector '?at={exp_sel}' "
                    f"for app {app_record.uri}"
                )
    return req_pin


def _check_policy_surfaces(
    policies: list[ProfilePolicy],
    surface: str | None,
    *,
    external_facing: bool = False,
) -> None:
    """Enforce ProfilePolicy surface allowlists and external_facing_allowed across active policies."""
    for pol in policies:
        if surface is not None:
            pol.check_surface(surface, external_facing=external_facing)
        else:
            if pol.allowed_surface_types:
                raise ProveviError(
                    f"profile policy requires an explicit surface; allowed: {list(pol.allowed_surface_types)}"
                )
            if external_facing and not pol.external_facing_allowed:
                raise ProveviError(
                    "profile policy forbids external-facing invocations (surfaces.external_facing_allowed is false)"
                )


@dataclass(frozen=True)
class IsolatedPreflightResult:
    """Validated host preflight state produced before leasing secrets or spawning a worker."""

    profile: ProfilePolicy | None  # Compiled governance profile policy, or None
    profile_pin: str | None  # Effective profile:// pin (including app inheritance)
    project_uri: str  # Effective project:// URI (explicit or derived from app)
    app_uri: str  # Effective app:// URI (or empty string)
    network_mode: str  # Validated container network mode (none, internal, host)
    runtime: str | None  # Effective runtime (bwrap, sandbox_exec, single_container, none, or None)
    image: str | None  # Effective container OCI image ref when runtime == single_container
    credential_refs: tuple[str, ...]  # Deduplicated credential refs authorized for host-side leasing
    image_uri: str | None = None  # Logical image:// URI when container uses a cataloged image
    setup_images: tuple[tuple[str, str], ...] = ()  # Per-setup (setup_name, image_ref_or_uri) for sweeps


def _agent_uses_offline_mock(agent: AgentSpec) -> bool:
    """Return True when agent executes offline via an offline-mock backend without model credentials."""
    from .backends import backend_supports

    return (
        backend_supports(agent.backend, "supports_offline_mock")
        and agent.tool_mode == "direct"
        and agent.code_runtime_image is None
        and agent.code_pkg_uri is None
        and agent.rlm_default_model is None
        and not agent.direct_mcp_tools
        and not agent.tools
        and not agent.mcp_servers
        and not agent.provcat_ro_prefixes
        and not agent.llm_models
        and agent.settings.get("mock_response") is not None
    )


def _validate_code_mode_settings(
    agent: AgentSpec,
    *,
    active_policies: Sequence[ProfilePolicy],
    code_pkg_uri: str | None,
    code_dir: str | Path | None,
) -> None:
    """Enforce Code Mode backend, conflict, opt-in profile, and direct_mcp_tools invariants."""
    if (agent.tool_mode != "direct" or agent.rlm_default_model is not None) and agent.settings.get(
        "mock_response"
    ) is not None:
        raise RunSettingError("mock_response is forbidden when tool_mode != 'direct' or rlm_default_model is set")
    if agent.tool_mode == "direct":
        if agent.code_runtime_image is not None:
            raise RunSettingError("code_runtime_image requires tool_mode='code' or 'hybrid'")
        if agent.code_pkg_uri is not None:
            raise RunSettingError("code_pkg_uri requires tool_mode='code' or 'hybrid'")
        if agent.direct_mcp_tools:
            raise RunSettingError("direct_mcp_tools is only permitted when tool_mode='hybrid'")
        return

    if agent.backend != "pydantic-ai":
        raise RunSettingError(
            f"tool_mode={agent.tool_mode!r} is only supported on backend='pydantic-ai', got {agent.backend!r}"
        )
    if agent.tool_mode == "code" and agent.tools:
        raise RunSettingError("tool_mode='code' forbids in-process agent.tools; use tool_mode='hybrid' to combine them")
    if agent.tool_mode != "hybrid" and agent.direct_mcp_tools:
        raise RunSettingError("direct_mcp_tools is only permitted when tool_mode='hybrid'")
    if agent.code_runtime_image is not None and agent.code_pkg_uri is not None:
        raise RunSettingError("cannot set both code_runtime_image and code_pkg_uri")
    if agent.code_pkg_uri is not None and (
        agent.settings.get("code_pkg")
        or agent.model.startswith("code+pkg://")
        or code_pkg_uri is not None
        or code_dir is not None
    ):
        raise RunSettingError(
            "code_pkg_uri conflicts with settings['code_pkg'], --code-dir, or a code+pkg:// model URI"
        )
    if not active_policies:
        raise RunSettingError(
            f"tool_mode={agent.tool_mode!r} requires an attached ProfilePolicy with execution.allow_code_mode=true"
        )
    for pol in active_policies:
        if not pol.allow_code_mode:
            raise RunSettingError(
                f"profile policy forbids tool_mode={agent.tool_mode!r} (execution.allow_code_mode is false)"
            )


def _select_default_code_mode_sandbox() -> str:
    """Select the available local OS sandbox driver (bwrap on Linux, sandbox_exec on macOS) or fail closed."""
    from .sandbox_uv import probe_bwrap, probe_sandbox_exec

    if sys.platform == "darwin":
        sb_probe = probe_sandbox_exec()
        if sb_probe.ok:
            return "sandbox_exec"
        raise RunSettingError(
            f"Code Mode requires sandbox-exec or code_runtime_image on macOS: {sb_probe.error}. {sb_probe.remediation}"
        )
    bw_probe = probe_bwrap()
    if bw_probe.ok:
        return "bwrap"
    raise RunSettingError(
        f"Code Mode requires bwrap or code_runtime_image on Linux: {bw_probe.error}. {bw_probe.remediation}"
    )


def _check_docker_code_mode_runtime(policy: ProfilePolicy) -> None:
    """Validate Docker Code Mode against ``allowed_runtimes`` accepting either 'docker' or 'single_container'."""
    if (
        policy.allowed_runtimes
        and "single_container" in policy.allowed_runtimes
        and "docker" not in policy.allowed_runtimes
    ):
        policy.check_code_pkg(runtime="single_container")
    else:
        policy.check_code_pkg(runtime="docker")


def _validate_rlm_default_model_binding(
    rlm_default_model: str | None,
    llm_model_manifests: Sequence[Any],
    *,
    profile: ProfilePolicy | None = None,
) -> str | None:
    """Resolve and validate ``rlm_default_model`` against pre-authorized ``llm_model_manifests`` and policy."""
    if rlm_default_model is None:
        return None
    clean = rlm_default_model.strip()
    if not clean:
        return None
    for m in llm_model_manifests:
        cands = {
            m.uri,
            m.pinned_uri,
            m.pinned_model_id,
            f"{m.provider}/{m.pinned_model_id}",
            f"{m.provider}:{m.pinned_model_id}",
        }
        if clean in cands:
            if profile is not None:
                try:
                    profile.check_rlm_model(
                        m.uri,
                        resolved_model_id=m.pinned_model_id,
                        pinned_model_uri=m.pinned_uri,
                        extra_model_ids=(
                            f"{m.provider}/{m.pinned_model_id}",
                            f"{m.provider}:{m.pinned_model_id}",
                            m.backend_model_id(m.backend),
                        ),
                    )
                except ProveviError as exc:
                    raise RunSettingError(str(exc)) from exc
            return m.pinned_model_id
    raise RunSettingError(
        f"rlm_default_model {rlm_default_model!r} is not authorized in this run's llm_models manifests"
    )


def _preflight_container_image(
    catalog: Catalog,
    code_manifest: Any,
    *,
    org: str,
    env: str = "dev",
    mode: str,
    profile: ProfilePolicy | None,
    container_image: str | None = None,
    on_image_uri: Callable[[str], None] | None = None,
) -> Any:
    """Read-only host preflight for a container image (raw OCI ref or cataloged ``image://``)."""
    from .code_pkg import _validate_oci_image_ref, resolve_container_runtime
    from .image_resolver import _effective_registry_host, _safe_registry_config, map_ref_to_mirror

    raw_img = _validate_oci_image_ref(
        container_image if container_image is not None else code_manifest.container.image,
        field_name="container_image",
    )
    if raw_img.startswith("image://"):
        if profile is not None:
            profile.check_uri_scheme("image")
            profile.check_image(raw_img, resolved_ref=None, mode=mode)
        if on_image_uri is not None:
            on_image_uri(raw_img)
    eff_ct = resolve_container_runtime(
        code_manifest,
        catalog=catalog,
        mode=mode,
        image_override=raw_img if container_image is not None else None,
    )
    all_mirrors: tuple[str, ...] = ()
    if eff_ct.image_manifest is not None and eff_ct.image_manifest.source.kind == "registry":
        from .image_resolver import _check_registry_and_mirrors_http_policy

        img_m = eff_ct.image_manifest
        reg_host = _effective_registry_host(img_m.source)
        reg_cfg = _safe_registry_config(catalog, reg_host, tenant=org)
        all_mirrors = tuple(
            dict.fromkeys(
                [
                    *(map_ref_to_mirror(img_m.source.ref, m, digest=img_m.digest) for m in img_m.source.mirrors),
                    *(
                        map_ref_to_mirror(img_m.source.ref, str(m).strip(), digest=img_m.digest)
                        for m in (reg_cfg.get("mirrors") or ())
                        if isinstance(m, str) and m.strip()
                    ),
                ]
            )
        )
        _check_registry_and_mirrors_http_policy(catalog, reg_host, all_mirrors, tenant=org, env=env, mode=mode)
    elif eff_ct.image_manifest is None:
        from .image_resolver import _check_raw_oci_http_policy

        _check_raw_oci_http_policy(catalog, eff_ct.resolved_ref, tenant=org, env=env, mode=mode)
    if mode == "strict" and not eff_ct.digest:
        raise RunSettingError(
            f"strict mode requires a SHA-256 digest-pinned container image (@sha256:...); got {eff_ct.resolved_ref!r}"
        )
    if profile is not None:
        if eff_ct.image_manifest is not None:
            img_m = eff_ct.image_manifest
            src_kind = img_m.source.kind
            reg_ref = eff_ct.resolved_ref if src_kind == "registry" else None
            profile.check_image(
                img_m.pinned_uri or img_m.uri,
                origin=img_m.origin,
                source_kind=src_kind,
                resolved_ref=reg_ref,
                mirrors=all_mirrors,
                mode=mode,
            )
        else:
            profile.check_image(
                None,
                raw_ref=eff_ct.resolved_ref,
                resolved_ref=eff_ct.resolved_ref,
                mode=mode,
            )
    return eff_ct


def preflight_isolated_run(
    catalog: Catalog,  # Open provcat Catalog resolving profiles, models, code packages, and MCP manifests
    rf: RunFile,  # Parsed RunFile about to be dispatched to an isolated worker
    *,
    mode: str | None = None,  # Optional explicit evidence mode override ("dev" or "strict")
    bundle_scheme: str | None = None,  # Optional explicit bundle_scheme override
    project: str | None = None,  # Optional explicit project:// URI override
    app: str | None = None,  # Optional explicit app:// URI override
    profile_pin: str | None = None,  # Optional explicit profile:// pin override
    code_dir: str | Path | None = None,  # Optional local working directory containing code.yaml
    runtime: str | None = None,  # Optional explicit runtime override
    surface: str | None = None,  # Optional invocation surface name (cli, web, api, etc.)
    external_facing: bool = False,  # True when the request originates from an external-facing client
    resolve_app_metadata: bool = True,  # When True, resolve project/app manifests and validate app runtime
    inherited_experiment: str | None = None,  # Optional inherited experiment:// URI resolved by the caller
    lease_model_credentials: bool | None = None,  # None auto-skips offline litellm mocks unless governed; bool forces
    on_profile_visit: Callable[[str], None] | None = None,  # Optional callback authorizing each profile chain hop
    on_code_source_uri: Callable[[str], None] | None = None,  # Optional callback authorizing code source URIs
    on_image_uri: Callable[[str], None] | None = None,  # Optional callback authorizing container image:// URIs
    on_llm_model_uri: Callable[[str], None] | None = None,  # Optional callback authorizing code.yaml llm_models URIs
    container_image: str | None = None,  # Optional explicit container image ref or image:// URI override
) -> IsolatedPreflightResult:  # Validated profile, runtime, network_mode, image, and authorized credential_refs
    """Run all host-side policy, code, model, and MCP checks before leasing secrets or spawning a worker."""
    from provevi.profiles import _check_model_uri_preread

    from .backends.workflow import resolve_workflow_name
    from .code_pkg import parse_code_manifest, read_code_pkg, resolve_code_pkg_uri
    from .docker_orchestrator import _validate_network_mode
    from .mcp_gateway import validate_mcp_and_paged_preflight
    from .models import ModelResolver

    eff_mode = evidence_mode(rf.settings.env, mode)
    eff_project = project or rf.project
    eff_app = app or rf.app
    eff_prof_pin = profile_pin or rf.settings.profile_pin
    eff_exp = rf.experiment or inherited_experiment

    proj_rec = None
    app_inst_uri = eff_app or ""
    if resolve_app_metadata:
        proj_rec, app_rec, resolved_app_uri = _resolve_project_and_app(catalog, eff_project, eff_app)
        if resolved_app_uri:
            app_inst_uri = resolved_app_uri
        if app_rec is not None:
            eff_prof_pin = validate_app_runtime(
                app_rec,
                env=rf.settings.env,
                mode=mode,
                experiment=rf.experiment,
                project_default_experiment=(proj_rec.project.default_experiment if proj_rec is not None else None),
                profile_pin=eff_prof_pin,
                surface=surface,
            )
            if eff_exp is None:
                eff_exp = app_rec.app.default_experiment
        if eff_exp is None and proj_rec is not None:
            eff_exp = proj_rec.project.default_experiment

    eff_proj_uri = proj_rec.uri if proj_rec is not None else (eff_project or "")
    iso_profile = (
        compile_profile_policy(
            read_profile_chain(catalog, eff_prof_pin, on_visit=on_profile_visit), profile_pin=eff_prof_pin
        )
        if eff_prof_pin
        else None
    )

    raw_net = rf.agent.settings.get("network_mode", "none")
    if not isinstance(raw_net, str) or not raw_net.strip():
        raise RunSettingError(f"agent.settings['network_mode'] must be a non-empty string, got {raw_net!r}")
    eff_net = _validate_network_mode(raw_net, profile=iso_profile)
    if eff_mode == "strict" and eff_net != "none" and iso_profile is None:
        raise RunSettingError("strict mode requires a governance profile allowing network_mode != 'none'")

    code_pkg_uri = resolve_code_pkg_uri(
        rf.agent.backend,
        rf.agent.model,
        rf.agent.settings,
        has_code_dir=(code_dir is not None),
    )

    _validate_code_mode_settings(
        rf.agent,
        active_policies=([iso_profile] if iso_profile is not None else ()),
        code_pkg_uri=code_pkg_uri,
        code_dir=code_dir,
    )

    if iso_profile is not None:
        iso_profile.check_backend(rf.agent.backend)
        iso_profile.check_limits(rf.agent.limits)
        iso_profile.check_network_mode(eff_net)
        _check_policy_surfaces([iso_profile], surface, external_facing=external_facing)
        for tool_name in rf.agent.tools:
            iso_profile.check_tool(tool_name)
        eff_bundle = bundle_scheme if bundle_scheme is not None else rf.settings.bundle_scheme
        if iso_profile.bundle_required and eff_bundle is None:
            raise RunSettingError("profile policy requires a catalog bundle_scheme")
        for inp in rf.agent.inputs:
            iso_profile.check_uri_scheme(parse(inp.uri).scheme)
        for skill_uri in rf.agent.skills:
            iso_profile.check_uri_scheme(parse(skill_uri).scheme)
        if rf.agent.workspace_uri is not None:
            iso_profile.check_uri_scheme(parse(rf.agent.workspace_uri).scheme)
        for prompt_val in (rf.agent.instructions, rf.agent.prompt):
            if isinstance(prompt_val, str) and prompt_val.startswith("prompt://"):
                iso_profile.check_uri_scheme("prompt")
        if eff_proj_uri or eff_project is not None or eff_app is not None:
            iso_profile.check_uri_scheme("project")
        if app_inst_uri or eff_app is not None:
            iso_profile.check_uri_scheme("app")
        if eff_exp is not None:
            iso_profile.check_uri_scheme(parse(eff_exp).scheme)
            if (
                eff_project is None
                and eff_app is None
                and rf.experiment is None
                and catalog.resolver.handles("experiment")
            ):
                iso_profile.check_uri_scheme("project")
        elif catalog.resolver.handles("experiment"):
            iso_profile.check_uri_scheme("project")
            iso_profile.check_uri_scheme("experiment")
        if code_pkg_uri is not None:
            iso_profile.check_uri_scheme(parse(code_pkg_uri).scheme)
        if rf.agent.code_pkg_uri is not None:
            iso_profile.check_uri_scheme("code+pkg")
        if rf.agent.code_runtime_image is not None:
            iso_profile.check_uri_scheme("image")
        if (
            rf.agent.model.startswith("model://")
            or rf.agent.llm_models
            or (rf.agent.rlm_default_model is not None and rf.agent.rlm_default_model.startswith("model://"))
        ):
            iso_profile.check_uri_scheme("model")

    if container_image is not None:
        from .code_pkg import _validate_oci_image_ref

        container_image = _validate_oci_image_ref(container_image, field_name="container_image")
    norm_rt = _normalize_runtime_name(runtime)
    settings_rt = _parse_settings_runtime(rf.agent.settings)
    eff_rt: str | None = norm_rt or settings_rt
    eff_image: str | None = None
    eff_image_uri: str | None = None
    code_llm_models: list[str] = []
    if code_dir is not None and eff_mode == "strict":
        raise RunSettingError("dirty local --code-dir execution is forbidden in strict mode")
    if code_pkg_uri is not None:
        if iso_profile is not None:
            iso_profile.check_code_pkg(code_pkg_uri, dirty=(code_dir is not None))
        resolved_cm = read_code_pkg(catalog, code_pkg_uri, mode=eff_mode)
        eff_rt = _select_code_runtime(resolved_cm, rf.agent.settings, explicit_runtime=norm_rt, mode=eff_mode)
        eff_ct = None
        if eff_rt == "single_container" and resolved_cm.container is not None:
            eff_ct = _preflight_container_image(
                catalog,
                resolved_cm,
                org=rf.settings.org,
                env=rf.settings.env,
                mode=eff_mode,
                profile=iso_profile,
                container_image=container_image,
                on_image_uri=on_image_uri,
            )
            eff_image = eff_ct.resolved_ref
            if eff_ct.image.startswith("image://"):
                eff_image_uri = eff_ct.image
        elif container_image is not None:
            raise RunSettingError("container_image can only be passed for single_container runs")
        need_src_read = (
            eff_rt != "single_container"
            or resolved_cm.container is None
            or (eff_ct.attestation if eff_ct is not None else resolved_cm.container.attestation) == "mounted_source"
        )
        if need_src_read:
            src_repo_uri = resolved_cm.source.repo
            src_pinned_uri = resolved_cm.source.pinned_source_uri()
            if iso_profile is not None:
                iso_profile.check_uri_scheme(parse(src_repo_uri).scheme)
            if on_code_source_uri is not None:
                for src_u in dict.fromkeys((src_repo_uri, src_pinned_uri)):
                    on_code_source_uri(src_u)
        if eff_mode == "strict" and eff_rt in ("bwrap", "sandbox_exec", "none"):
            if eff_rt == "none":
                raise RunSettingError("sandbox='none' is dev-only and forbidden in strict mode")
            if iso_profile is None or eff_rt not in iso_profile.allowed_runtimes:
                raise RunSettingError(
                    f"local_uv runtime ({eff_rt!r}) is not allowed in strict mode without explicit "
                    "profile execution.allowed_runtimes; use a digest-pinned container runtime"
                )
        if resolved_cm.workspace_uri is not None and rf.agent.workspace_uri is None:
            if iso_profile is not None:
                iso_profile.check_uri_scheme(parse(resolved_cm.workspace_uri).scheme)
            if on_code_source_uri is not None:
                on_code_source_uri(resolved_cm.workspace_uri)
        if resolved_cm.llm_models:
            if iso_profile is not None:
                iso_profile.check_uri_scheme("model")
            for cm_llm in resolved_cm.llm_models:
                if on_llm_model_uri is not None:
                    on_llm_model_uri(cm_llm)
                code_llm_models.append(cm_llm)
        if iso_profile is not None:
            is_local_daemon = (
                eff_ct is not None
                and eff_ct.image_manifest is not None
                and eff_ct.image_manifest.source.kind != "registry"
            )
            iso_profile.check_code_pkg(
                resolved_cm.pinned_uri,
                dirty=(code_dir is not None),
                runtime=eff_rt,
                image=None if is_local_daemon else eff_image,
            )
    elif code_dir is not None:
        if iso_profile is not None:
            iso_profile.check_code_pkg(None, dirty=True)
        resolved_code_dir = Path(code_dir).expanduser().resolve()
        manifest_path = resolved_code_dir / "code.yaml"
        if not manifest_path.is_file():
            raise RunSettingError(f"code directory {resolved_code_dir} has no code.yaml manifest")
        import yaml as _yaml

        try:
            raw_manifest_bytes = manifest_path.read_bytes()
            raw_manifest_doc = _yaml.safe_load(raw_manifest_bytes.decode("utf-8"))
        except (OSError, UnicodeDecodeError, _yaml.YAMLError) as exc:
            raise RunSettingError(f"invalid code.yaml in {resolved_code_dir}: {exc}") from exc
        resolved_cm = parse_code_manifest(
            raw_manifest_doc,
            sha256=hashlib.sha256(raw_manifest_bytes).hexdigest(),
        )
        eff_rt = _select_code_runtime(resolved_cm, rf.agent.settings, explicit_runtime=norm_rt, mode=eff_mode)
        eff_ct = None
        if eff_rt == "single_container" and resolved_cm.container is not None:
            eff_ct = _preflight_container_image(
                catalog,
                resolved_cm,
                org=rf.settings.org,
                env=rf.settings.env,
                mode=eff_mode,
                profile=iso_profile,
                container_image=container_image,
                on_image_uri=on_image_uri,
            )
            eff_image = eff_ct.resolved_ref
            if eff_ct.image.startswith("image://"):
                eff_image_uri = eff_ct.image
        elif container_image is not None:
            raise RunSettingError("container_image can only be passed for single_container runs")
        if resolved_cm.workspace_uri is not None and rf.agent.workspace_uri is None:
            if iso_profile is not None:
                iso_profile.check_uri_scheme(parse(resolved_cm.workspace_uri).scheme)
            if on_code_source_uri is not None:
                on_code_source_uri(resolved_cm.workspace_uri)
        if resolved_cm.llm_models:
            if iso_profile is not None:
                iso_profile.check_uri_scheme("model")
            for cm_llm in resolved_cm.llm_models:
                if on_llm_model_uri is not None:
                    on_llm_model_uri(cm_llm)
                code_llm_models.append(cm_llm)
        if iso_profile is not None:
            is_local_daemon = (
                eff_ct is not None
                and eff_ct.image_manifest is not None
                and eff_ct.image_manifest.source.kind != "registry"
            )
            iso_profile.check_code_pkg(
                None,
                dirty=True,
                runtime=eff_rt,
                image=None if is_local_daemon else eff_image,
            )
    else:
        if norm_rt is not None and settings_rt is not None and norm_rt != settings_rt:
            raise RunSettingError(
                f"explicit runtime ({norm_rt!r}) conflicts with agent.settings['runtime'] ({settings_rt!r})"
            )
        if norm_rt == "single_container" or settings_rt == "single_container":
            raise RunSettingError("runtime='single_container' requires a code+pkg:// manifest or --code-dir")
        if container_image is not None:
            raise RunSettingError("container_image can only be passed for single_container runs")
        if iso_profile is not None and eff_rt is not None:
            iso_profile.check_code_pkg(runtime=eff_rt)
        if rf.agent.code_runtime_image is not None:
            if iso_profile is not None:
                _check_docker_code_mode_runtime(iso_profile)
            from .code_pkg import CodeManifest, CodeSource, ContainerRuntime

            syn_cm = CodeManifest(
                name="code-mode-runtime",
                kind="workflow",
                source=CodeSource(repo="code://internal/code-mode", commit="0" * 40),
                container=ContainerRuntime(
                    image=rf.agent.code_runtime_image,
                    entrypoint=("/tools/bin/provrun-pid1-wait",),
                ),
            )
            eff_ct = _preflight_container_image(
                catalog,
                syn_cm,
                org=rf.settings.org,
                env=rf.settings.env,
                mode=eff_mode,
                profile=iso_profile,
                on_image_uri=on_image_uri,
            )
            eff_image = eff_ct.resolved_ref
            eff_image_uri = rf.agent.code_runtime_image
        elif rf.agent.code_pkg_uri is not None:
            if iso_profile is not None:
                iso_profile.check_code_pkg(rf.agent.code_pkg_uri, dirty=False)
            cm_cm = read_code_pkg(catalog, rf.agent.code_pkg_uri, mode=eff_mode)
            if cm_cm.local_uv is None:
                raise RunSettingError(
                    f"code_pkg_uri {rf.agent.code_pkg_uri!r} for Code Mode must declare runtime.local_uv in code.yaml"
                )
            cm_rt = _select_default_code_mode_sandbox()
            if eff_mode == "strict" and (iso_profile is None or cm_rt not in iso_profile.allowed_runtimes):
                raise RunSettingError(
                    f"Code Mode local_uv runtime ({cm_rt!r}) is not allowed in strict mode without explicit "
                    "profile execution.allowed_runtimes; use code_runtime_image"
                )
            if iso_profile is not None:
                iso_profile.check_code_pkg(cm_cm.pinned_uri, dirty=False, runtime=cm_rt)
            src_repo_uri = cm_cm.source.repo
            src_pinned_uri = cm_cm.source.pinned_source_uri()
            if iso_profile is not None:
                iso_profile.check_uri_scheme(parse(src_repo_uri).scheme)
            if on_code_source_uri is not None:
                for src_u in dict.fromkeys((src_repo_uri, src_pinned_uri)):
                    on_code_source_uri(src_u)
        elif rf.agent.tool_mode in ("code", "hybrid"):
            cm_rt = _select_default_code_mode_sandbox()
            if iso_profile is not None:
                iso_profile.check_code_pkg(runtime=cm_rt)

    model_cred_refs: list[str] = []
    if code_pkg_uri is None and code_dir is None and rf.agent.backend == "workflow":
        if rf.agent.model.startswith("model://"):
            if "workflow" in rf.agent.settings:
                raise RunSettingError("workflow backend: settings['workflow'] cannot override a cataloged model:// URI")
        else:
            wf_name = resolve_workflow_name(rf.agent)
            if iso_profile is not None:
                iso_profile.check_model(f"workflow:{wf_name}", resolved_model_id=wf_name)

    eff_lease_model = (
        lease_model_credentials
        if lease_model_credentials is not None
        else ((not _agent_uses_offline_mock(rf.agent)) or (eff_prof_pin is not None) or bool(app_inst_uri))
    )
    if rf.agent.model.startswith("model://"):
        if iso_profile is not None:
            _check_model_uri_preread(iso_profile, rf.agent.model)
        m_manifest = ModelResolver().resolve_model(
            catalog,
            rf.agent.model,
            env=rf.settings.env,
            mode=eff_mode,
        )
        if m_manifest is not None:
            if rf.agent.backend == "workflow":
                if m_manifest.backend != "workflow":
                    raise RunSettingError(
                        f"model {rf.agent.model!r} targets backend {m_manifest.backend!r}, not 'workflow'"
                    )
                wf_name = resolve_workflow_name(replace(rf.agent, model=m_manifest.backend_model_id("workflow")))
                if iso_profile is not None:
                    iso_profile.check_model(
                        f"workflow:{wf_name}",
                        resolved_model_id=wf_name,
                        pinned_model_uri=m_manifest.pinned_uri,
                    )
            elif iso_profile is not None:
                iso_profile.check_model(
                    rf.agent.model,
                    resolved_model_id=m_manifest.backend_model_id(rf.agent.backend),
                    pinned_model_uri=m_manifest.pinned_uri,
                )
            if eff_lease_model and m_manifest.endpoint.credential_ref:
                model_cred_refs.append(m_manifest.endpoint.credential_ref)
    elif code_pkg_uri is None and code_dir is None and rf.agent.backend != "workflow":
        if iso_profile is not None:
            iso_profile.check_model(rf.agent.model)

    rdm_uri_list = (
        [rf.agent.rlm_default_model]
        if rf.agent.rlm_default_model and rf.agent.rlm_default_model.startswith("model://")
        else []
    )
    eff_llm_models = list(dict.fromkeys([*rf.agent.llm_models, *code_llm_models, *rdm_uri_list]))
    preflight_llm_manifests: list[Any] = []
    if eff_llm_models:
        if iso_profile is not None and not iso_profile.llm_proxy_enabled:
            raise RunSettingError("profile policy disables Host LLM Egress Proxy")
        for lm_uri in eff_llm_models:
            if iso_profile is not None:
                _check_model_uri_preread(iso_profile, lm_uri)
            lm_manifest = ModelResolver().resolve_model(
                catalog,
                lm_uri,
                env=rf.settings.env,
                mode=eff_mode,
            )
            if lm_manifest is not None:
                preflight_llm_manifests.append(lm_manifest)
                if iso_profile is not None:
                    iso_profile.check_model(
                        lm_uri,
                        resolved_model_id=lm_manifest.pinned_model_id,
                        pinned_model_uri=lm_manifest.pinned_uri,
                        extra_model_ids=(
                            f"{lm_manifest.provider}/{lm_manifest.pinned_model_id}",
                            f"{lm_manifest.provider}:{lm_manifest.pinned_model_id}",
                            lm_manifest.backend_model_id(lm_manifest.backend),
                        ),
                    )
                if lm_manifest.endpoint.credential_ref:
                    model_cred_refs.append(lm_manifest.endpoint.credential_ref)
    if rf.agent.rlm_default_model is not None:
        _validate_rlm_default_model_binding(rf.agent.rlm_default_model, preflight_llm_manifests, profile=iso_profile)

    mcp_cred_refs = (
        validate_mcp_and_paged_preflight(
            catalog,
            mcp_servers=rf.agent.mcp_servers,
            provcat_ro_prefixes=rf.agent.provcat_ro_prefixes,
            org=rf.settings.org,
            domain=rf.settings.domain,
            env=rf.settings.env,
            strict=(eff_mode == "strict"),
            profile=iso_profile,
            project_uri=eff_proj_uri,
            app_uri=app_inst_uri,
            profile_pin=eff_prof_pin or "",
            allow=rf.settings.allow,
        )
        if (rf.agent.mcp_servers or rf.agent.provcat_ro_prefixes)
        else []
    )

    return IsolatedPreflightResult(
        profile=iso_profile,
        profile_pin=eff_prof_pin,
        project_uri=eff_proj_uri,
        app_uri=app_inst_uri,
        network_mode=eff_net,
        runtime=eff_rt,
        image=eff_image,
        credential_refs=tuple(dict.fromkeys([*model_cred_refs, *mcp_cred_refs])),
        image_uri=eff_image_uri,
    )


def preflight_isolated_sweep(
    catalog: Catalog,  # Open catalog used to read agent, profile, code, model, and MCP manifests
    spec: Any,  # Validated SweepSpec to preflight across every setup
    *,
    mode: str | None = None,  # Optional evidence mode override ("strict" or "lenient")
    bundle_scheme: str | None = None,  # Optional bundle scheme override
    project: str | None = None,  # Optional explicit project:// URI override
    app: str | None = None,  # Optional explicit app:// URI override
    profile_pin: str | None = None,  # Optional explicit profile:// pin override
    code_dir: str | Path | None = None,  # Optional dev-only local code directory
    runtime: str | None = None,  # Optional explicit execution runtime override
    surface: str | None = None,  # Optional app surface label checked against app and profile
    external_facing: bool = False,  # Whether this sweep invocation is externally facing
    resolve_app_metadata: bool = True,  # When True, resolve project/app manifests and validate app runtime
    inherited_experiment: str | None = None,  # Optional inherited experiment:// URI resolved by the caller
    lease_model_credentials: bool | None = None,  # None auto-skips offline litellm mocks per setup unless governed
    on_profile_visit: Callable[[str], None] | None = None,  # Optional callback invoked on every profile hop
    on_code_source_uri: Callable[[str], None] | None = None,  # Optional callback for code.yaml source repo URIs
    on_image_uri: Callable[[str], None] | None = None,  # Optional callback for container image:// URIs
    on_llm_model_uri: Callable[[str], None] | None = None,  # Optional callback for code.yaml llm_models URIs
) -> IsolatedPreflightResult:  # Aggregated IsolatedPreflightResult across all sweep setups
    """Run ``preflight_isolated_run()`` across every setup in a ``SweepSpec`` before leasing or spawning."""
    from provevi.profiles import NETWORK_MODES

    from .models import ModelResolver

    mres = ModelResolver()
    eff_mode = evidence_mode(spec.settings.env, mode)
    all_inputs = [inp for q in spec.questions for inp in q.inputs]
    first_prompt = spec.questions[0].prompt if spec.questions else "check"
    all_cred_refs: list[str] = []
    setup_images_list: list[tuple[str, str]] = []
    agg_image_uris: set[str] = set()
    first_res: IsolatedPreflightResult | None = None
    eff_project = project if project is not None else getattr(spec, "project", None)
    eff_app = app if app is not None else spec.app

    for setup in spec.setups:
        resolved_agent = None
        if setup.agent:
            resolved_agent = mres.resolve_agent(
                catalog,
                setup.agent,
                env=spec.settings.env,
                mode=eff_mode,
                validate_model=not bool(setup.model),
            )
        eff_model = setup.model or (resolved_agent.model if resolved_agent is not None else "")
        eff_backend = setup.backend
        if not eff_backend:
            if eff_model.startswith("model://"):
                rm = mres.resolve_model(catalog, eff_model, env=spec.settings.env, mode=eff_mode)
                eff_backend = rm.backend if rm is not None else "litellm"
            else:
                eff_backend = "litellm"
        eff_instr = (
            setup.instructions
            if setup.instructions
            else (resolved_agent.system_prompt or "" if resolved_agent is not None else "")
        )
        eff_tools = (
            list(setup.tools) if setup.tools else (list(resolved_agent.tools) if resolved_agent is not None else [])
        )
        eff_skills = (
            list(setup.skills) if setup.skills else (list(resolved_agent.skills) if resolved_agent is not None else [])
        )
        eff_mcps = (
            list(setup.mcp_servers)
            if setup.mcp_servers
            else (list(resolved_agent.mcp_servers) if resolved_agent is not None else [])
        )
        eff_ro = (
            list(setup.provcat_ro_prefixes)
            if setup.provcat_ro_prefixes
            else (list(resolved_agent.provcat_ro_prefixes) if resolved_agent is not None else [])
        )
        eff_llm_models_sw = (
            list(setup.llm_models)
            if setup.llm_models
            else (list(resolved_agent.llm_models) if resolved_agent is not None else [])
        )
        eff_tool_mode_sw = (
            setup.tool_mode
            if setup.tool_mode != "direct"
            else (resolved_agent.tool_mode if resolved_agent is not None else "direct")
        )
        eff_cri_sw = setup.code_runtime_image or (
            resolved_agent.code_runtime_image if resolved_agent is not None else None
        )
        eff_cpu_sw = setup.code_pkg_uri or (resolved_agent.code_pkg_uri if resolved_agent is not None else None)
        eff_rdm_sw = setup.rlm_default_model or (
            resolved_agent.rlm_default_model if resolved_agent is not None else None
        )
        eff_dmt_sw = (
            list(setup.direct_mcp_tools)
            if setup.direct_mcp_tools
            else (list(resolved_agent.direct_mcp_tools) if resolved_agent is not None else [])
        )
        eff_limits = {**(resolved_agent.limits if resolved_agent is not None else {}), **setup.limits}
        has_any_q_mock = any(q.mock_response is not None for q in spec.questions)
        all_q_mock = bool(spec.questions) and all(q.mock_response is not None for q in spec.questions)
        setup_settings = dict(setup.settings)
        if (has_any_q_mock or setup_settings.get("mock_response") is not None) and (
            eff_tool_mode_sw != "direct" or eff_rdm_sw is not None
        ):
            raise RunSettingError("mock_response is forbidden when tool_mode != 'direct' or rlm_default_model is set")
        from .backends import backend_supports

        if (
            all_q_mock
            and backend_supports(eff_backend, "supports_offline_mock")
            and eff_tool_mode_sw == "direct"
            and eff_cri_sw is None
            and eff_cpu_sw is None
            and eff_rdm_sw is None
            and not eff_dmt_sw
            and not eff_tools
            and not eff_mcps
            and not eff_ro
            and not eff_llm_models_sw
        ):
            if setup_settings.get("mock_response") is None:
                setup_settings["mock_response"] = spec.questions[0].mock_response
        syn_agent = AgentSpec(
            name=setup.name,
            backend=eff_backend,
            model=eff_model,
            prompt=first_prompt,
            instructions=eff_instr,
            inputs=all_inputs,
            skills=eff_skills,
            tools=eff_tools,
            mcp_servers=eff_mcps,
            provcat_ro_prefixes=eff_ro,
            llm_models=eff_llm_models_sw,
            otel_ingest=setup.otel_ingest,
            workspace_uri=setup.workspace_uri,
            workspace_mode=setup.workspace_mode,
            workspace_export_patch=setup.workspace_export_patch,
            tool_mode=eff_tool_mode_sw,
            code_runtime_image=eff_cri_sw,
            code_pkg_uri=eff_cpu_sw,
            rlm_default_model=eff_rdm_sw,
            direct_mcp_tools=eff_dmt_sw,
            settings=setup_settings,
            limits=eff_limits,
            stream=setup.stream,
            output_schema=setup.output_schema,
        )
        syn_rf = RunFile(
            settings=spec.settings,
            agent=syn_agent,
            experiment=spec.experiment,
            app=eff_app,
            project=eff_project,
            telemetry=spec.telemetry,
        )
        res = preflight_isolated_run(
            catalog,
            syn_rf,
            mode=mode,
            bundle_scheme=bundle_scheme,
            project=eff_project,
            app=eff_app,
            profile_pin=profile_pin,
            code_dir=code_dir,
            runtime=setup.runtime or runtime,
            surface=surface,
            external_facing=external_facing,
            resolve_app_metadata=resolve_app_metadata,
            inherited_experiment=inherited_experiment,
            lease_model_credentials=lease_model_credentials,
            on_profile_visit=on_profile_visit,
            on_code_source_uri=on_code_source_uri,
            on_image_uri=on_image_uri,
            on_llm_model_uri=on_llm_model_uri,
        )
        if res.image_uri or res.image:
            setup_images_list.append((setup.name, res.image_uri or res.image or ""))
        if res.image_uri is not None:
            agg_image_uris.add(res.image_uri)
        if first_res is None:
            first_res = res
            agg_net = res.network_mode
            agg_runtimes: set[str] = {res.runtime} if res.runtime is not None else set()
            agg_images: set[str] = {res.image} if res.image is not None else set()
        else:
            if NETWORK_MODES.index(res.network_mode) > NETWORK_MODES.index(agg_net):
                agg_net = res.network_mode
            if res.runtime is not None:
                agg_runtimes.add(res.runtime)
            if res.image is not None:
                agg_images.add(res.image)
        all_cred_refs.extend(res.credential_refs)

    assert first_res is not None
    # Validate any prompt:// URIs on questions[1:] (questions[0].prompt was checked in preflight_isolated_run).
    for q in spec.questions[1:]:
        if isinstance(q.prompt, str) and q.prompt.startswith("prompt://"):
            if first_res.profile is not None:
                first_res.profile.check_uri_scheme("prompt")
            mres.resolve_prompt(catalog, q.prompt, mode=eff_mode)
    agg_runtime = next(iter(agg_runtimes)) if len(agg_runtimes) == 1 else None
    agg_image = next(iter(agg_images)) if len(agg_images) == 1 else None
    agg_image_uri = next(iter(agg_image_uris)) if len(agg_image_uris) == 1 else None
    return IsolatedPreflightResult(
        profile=first_res.profile,
        profile_pin=first_res.profile_pin,
        project_uri=first_res.project_uri,
        app_uri=first_res.app_uri,
        network_mode=agg_net,
        runtime=agg_runtime,
        image=agg_image,
        credential_refs=tuple(dict.fromkeys(all_cred_refs)),
        image_uri=agg_image_uri,
        setup_images=tuple(setup_images_list),
    )


def _mcp_and_paged_allow(
    agent: AgentSpec,  # AgentSpec declaring optional mcp_servers and provcat_ro_prefixes
    org: str,  # Run org segment
    domain: str,  # Run domain segment
    env: str,  # Run env segment
) -> list[str]:  # Broker allow-list entries for MCP manifests and provcat-ro prefixes
    """Build default broker allow-list entries for declared mcp_servers and provcat_ro_prefixes."""
    out: list[str] = []
    for uri in agent.mcp_servers:
        clean_mcp = uri[:-1] if uri.endswith("/") and not uri.endswith("://") else uri
        out.extend(_own_resource_uri(clean_mcp))
    if agent.provcat_ro_prefixes:
        out.append(f"mcp://{org}/{domain}/{env}/provcat-ro")
        for pref in agent.provcat_ro_prefixes:
            if pref.endswith("://"):
                out.append(pref)
            else:
                clean = pref.rstrip("/")
                if clean:
                    out.append(clean)
                    out.append(clean + "/")
    return out


async def _run_agent(
    agent: AgentSpec,
    tel: Telemetry,
    *,
    catalog: Catalog,
    org: str,
    domain: str,
    env: str,
    actor: str,
    allow,
    broker,
    resolver,
    stager,
    backend,
    runs_root,
    mode,
    bundle_scheme,
    store,
    feed=None,
    experiment=None,
    app=None,
    project=None,
    profile_pin=None,
    parent_run=None,
    run_id=None,
    run_kind="agent",
    depends_on_runs=None,
    agent_uri=None,
    agent_pinned=None,
    agent_sha256=None,
    profile: ProfilePolicy | None = None,
    secrets_manager: SecretsManager | None = None,
    surface: str | None = None,
    external_facing: bool = False,
    session_id: str | None = None,
    runtime: str | None = None,
    code_pin: str | None = None,
    image_digest: str | None = None,
    code_dir: str | Path | None = None,
    execution_id: str | None = None,
    attempt_index: int | None = None,
    allow_http_loopback: bool = False,
    prompt_suffix: str | None = None,
    resolved_image: Any = None,
    container_image: str | None = None,
) -> RunOutcome:
    """Validate settings, authorize resources before reads, open the run context, and execute run steps."""
    if backend is None:
        try:
            backend = load_backend(agent.backend)
        except ValueError as e:
            raise RunSettingError(str(e)) from e
    for i in agent.inputs:
        if i.mode == "pinned_read":  # the agent sees an input, and pinned_read is a read that it never sees
            raise RunSettingError(f"the input {i.uri} asks for pinned_read, which is only for provrun's own reads")
    for name, value in (("org", org), ("domain", domain), ("env", env)):
        check_segment(name, value)  # before the broker or the catalog hears of the run

    if (
        profile is not None
        and profile_pin is not None
        and (profile.profile_pin is None or _canon_uri(profile.profile_pin) != _canon_uri(profile_pin))
    ):
        raise RunSettingError(f"profile.profile_pin {profile.profile_pin!r} does not match profile_pin {profile_pin!r}")

    eff_mode = evidence_mode(env, mode)
    norm_runtime = _normalize_runtime_name(runtime)
    if execution_id is not None and not isinstance(execution_id, str):
        raise RunSettingError(f"execution_id must be a string, got {type(execution_id).__name__}")
    clean_exec_id = execution_id.strip() if isinstance(execution_id, str) else ""
    run_id = run_id if run_id is not None else new_run_id()
    scope = RunScope(run_id, org, domain, env, actor)

    from .code_pkg import resolve_code_pkg_uri
    from .docker_orchestrator import _validate_network_mode

    code_pkg_uri = resolve_code_pkg_uri(
        agent.backend,
        agent.model,
        agent.settings,
        has_code_dir=(code_dir is not None),
    )

    broker_is_default = broker is None
    if broker is None:
        use_resource_broker = (
            profile is not None
            or profile_pin is not None
            or app is not None
            or secrets_manager is not None
            or bool(agent.mcp_servers)
            or bool(agent.provcat_ro_prefixes)
            or bool(agent.llm_models)
            or bool(agent.otel_ingest)
            or bool(agent.workspace_uri)
            or agent.tool_mode != "direct"
            or agent.code_runtime_image is not None
            or agent.code_pkg_uri is not None
            or agent.rlm_default_model is not None
        )
        input_allow = (
            [u for i in agent.inputs for u in _own_resource_uri(i.uri)]
            if use_resource_broker
            else [i.uri for i in agent.inputs]
        )
        skill_allow = (
            [u for s in agent.skills for u in _own_resource_uri(s)] if use_resource_broker else list(agent.skills)
        )
        default_allow = (
            list(allow or [])
            + input_allow
            + skill_allow
            + _mcp_and_paged_allow(agent, org, domain, env)
            + _own_experiment(experiment)
            + _own_resource_uri(profile_pin)
            + _own_resource_uri(project)
            + _own_resource_uri(app)
            + _own_resource_uri(code_pkg_uri)
            + _own_resource_uri(agent.code_pkg_uri)
            + _own_resource_uri(agent.code_runtime_image)
            + _own_resource_uri(agent.workspace_uri)
            + [u for m in agent.llm_models for u in _own_resource_uri(m)]
            + (
                _own_resource_uri(agent.rlm_default_model)
                if agent.rlm_default_model and agent.rlm_default_model.startswith("model://")
                else []
            )
            + (_own_resource_uri(agent.model) if agent.model.startswith("model://") else [])
            + (_own_resource_uri(agent.instructions) if agent.instructions.startswith("prompt://") else [])
            + (_own_resource_uri(agent.prompt) if agent.prompt.startswith("prompt://") else [])
        )
        if use_resource_broker:
            broker = ResourceBroker(
                default_allow,
                physical_schemes=catalog.stores.keys() if catalog is not None else (),
                profile=profile,
                secrets_manager=secrets_manager,
            )
        else:
            broker = StubBroker(default_allow, physical_schemes=catalog.stores.keys() if catalog is not None else ())

    if (
        broker.secrets_manager is not None
        and secrets_manager is not None
        and broker.secrets_manager is not secrets_manager
    ):
        raise RunSettingError("conflicting secrets_manager passed alongside broker.secrets_manager")

    broker_profiles: tuple[ProfilePolicy, ...] = broker.effective_profiles() if not broker_is_default else ()
    broker_profile: ProfilePolicy | None = broker_profiles[-1] if broker_profiles else None
    early_grants: list[tuple[Grant, str]] = []
    early_denied = False
    active_leases: list[SecretLease] = []
    extra_meta: dict[str, Any] = {}
    eff_profile: ProfilePolicy | None = profile
    if not broker_is_default and (eff_profile is not None or secrets_manager is not None):
        broker = broker.with_profile(eff_profile, secrets_manager=secrets_manager)

    try:
        # 0. Authorize and resolve project:// and app:// BEFORE profile_pin so apps inherit profile_pin and invariants.
        project_record = None
        app_record = None
        app_instance_uri = None
        if project is not None:
            proj_grant = await _decide_early_uri(broker, scope, project, "pinned_read", "project")
            early_grants.append((proj_grant, "project"))
            if not proj_grant.granted:
                early_denied = True
        if not early_denied and app is not None:
            app_grant = await _decide_early_uri(broker, scope, app, "pinned_read", "app")
            early_grants.append((app_grant, "app"))
            if not app_grant.granted:
                early_denied = True
        if not early_denied and (project is not None or app is not None):

            def _authorize_derived_project(derived_uri: str) -> None:
                """Authorize a derived project:// URI through the broker before reading it."""
                if broker_is_default:
                    broker.allow_uris(_own_resource_uri(derived_uri))
                d_grant = _decide_early_uri_sync(broker, scope, derived_uri, "pinned_read", "project")
                early_grants.append((d_grant, "project"))
                if not d_grant.granted:
                    raise AccessDenied(d_grant)

            try:
                project_record, app_record, app_instance_uri = await _off_loop(
                    functools.partial(
                        _resolve_project_and_app,
                        catalog,
                        project,
                        app,
                        on_derived_project=_authorize_derived_project,
                    )
                )
            except AccessDenied:
                early_denied = True

        if not early_denied and app_record is not None:
            had_pin = profile_pin is not None
            profile_pin = validate_app_runtime(
                app_record,
                env=env,
                mode=mode,
                experiment=experiment,
                project_default_experiment=(
                    project_record.project.default_experiment if project_record is not None else None
                ),
                profile_pin=profile_pin,
                profile=profile,
                surface=surface,
            )
            if not had_pin and profile_pin is not None and broker_is_default:
                upgraded_allow = (
                    list(allow or [])
                    + [u for i in agent.inputs for u in _own_resource_uri(i.uri)]
                    + [u for s in agent.skills for u in _own_resource_uri(s)]
                    + _mcp_and_paged_allow(agent, org, domain, env)
                    + _own_experiment(experiment)
                    + _own_resource_uri(profile_pin)
                    + _own_resource_uri(project)
                    + _own_resource_uri(app)
                    + _own_resource_uri(code_pkg_uri)
                    + _own_resource_uri(agent.code_pkg_uri)
                    + _own_resource_uri(agent.code_runtime_image)
                    + _own_resource_uri(agent.workspace_uri)
                    + [u for m in agent.llm_models for u in _own_resource_uri(m)]
                    + (
                        _own_resource_uri(agent.rlm_default_model)
                        if agent.rlm_default_model and agent.rlm_default_model.startswith("model://")
                        else []
                    )
                    + (_own_resource_uri(project_record.uri) if project_record is not None else [])
                    + (_own_resource_uri(agent.model) if agent.model.startswith("model://") else [])
                    + (_own_resource_uri(agent.instructions) if agent.instructions.startswith("prompt://") else [])
                    + (_own_resource_uri(agent.prompt) if agent.prompt.startswith("prompt://") else [])
                )
                broker = ResourceBroker(
                    upgraded_allow,
                    physical_schemes=catalog.stores.keys(),
                    profile=profile,
                    secrets_manager=secrets_manager,
                )

        # 1. Authorize profile:// before reading and compiling the profile chain.
        profile_leaf_authorized = False
        profile_denied = False
        if not early_denied and profile_pin is not None:
            prof_grant = await _decide_early_uri(broker, scope, profile_pin, "pinned_read", "profile")
            early_grants.append((prof_grant, "profile"))
            if not prof_grant.granted:
                early_denied = True
                profile_denied = True
            else:
                profile_leaf_authorized = True
                visited_leaf = False

                def _authorize_profile_hop(canon: str) -> None:
                    """Authorize each ancestor profile URI through the broker before reading it."""
                    nonlocal visited_leaf
                    if not visited_leaf:
                        visited_leaf = True
                        return
                    if broker_is_default:
                        broker.allow_uris(_own_resource_uri(canon))
                    hop_grant = _decide_early_uri_sync(broker, scope, canon, "pinned_read", "profile")
                    early_grants.append((hop_grant, "profile"))
                    if not hop_grant.granted:
                        raise AccessDenied(hop_grant)

                try:
                    chain_res = await _off_loop(
                        functools.partial(read_profile_chain, catalog, profile_pin, on_visit=_authorize_profile_hop)
                    )
                    compiled = compile_profile_policy(chain_res, profile_pin=profile_pin)
                except AccessDenied:
                    early_denied = True
                    profile_denied = True
                except (ProveviError, ProvcatError, OSError) as e:
                    raise RunSettingError(f"cannot read profile {profile_pin}: {e}") from e
                else:
                    if eff_profile is None:
                        eff_profile = compiled
                    elif (
                        eff_profile.profile_sha256 is None
                        or replace(eff_profile, profile_pin=compiled.profile_pin) != compiled
                    ):
                        raise RunSettingError(f"passed ProfilePolicy does not match catalog profile {profile_pin}")

        # 2. Bind compiled profile to the broker for this run and enforce all active policies (outer + broker stack).
        active_policies: list[ProfilePolicy] = []
        if eff_profile is not None:
            active_policies.append(eff_profile)
        for bp in broker_profiles:
            if bp not in active_policies:
                active_policies.append(bp)

        if not early_denied and eff_profile is not None:
            broker = broker.with_profile(eff_profile, secrets_manager=secrets_manager)
            if eff_profile.profile_sha256 is not None:
                extra_meta["profile_sha256"] = eff_profile.profile_sha256
        elif not early_denied and broker_profile is not None and broker_profile.profile_sha256 is not None:
            extra_meta["profile_sha256"] = broker_profile.profile_sha256

        if not early_denied:
            _validate_code_mode_settings(
                agent,
                active_policies=active_policies,
                code_pkg_uri=code_pkg_uri,
                code_dir=code_dir,
            )

        if not early_denied and active_policies:
            for pol in active_policies:
                try:
                    pol.check_backend(agent.backend)
                    pol.check_limits(agent.limits)
                    if (
                        project is not None
                        or project_record is not None
                        or app is not None
                        or app_instance_uri is not None
                    ):
                        pol.check_uri_scheme("project")
                    if app is not None or app_instance_uri is not None:
                        pol.check_uri_scheme("app")
                except ProveviError as e:
                    raise RunSettingError(str(e)) from e
            try:
                _check_policy_surfaces(active_policies, surface, external_facing=external_facing)
            except ProveviError as e:
                raise RunSettingError(str(e)) from e
            for tool_name in agent.tools:
                t_grant = broker.authorize_tool(scope, tool_name)
                if not t_grant.granted:
                    early_grants.append((t_grant, "tool"))
                    early_denied = True
                    break
            if not early_denied and any(pol.bundle_required for pol in active_policies) and bundle_scheme is None:
                raise RunSettingError("profile policy requires a catalog bundle_scheme")
            if not early_denied and not agent.model.startswith("model://"):
                if code_pkg_uri is not None or code_dir is not None:
                    for pol in active_policies:
                        try:
                            pol.check_code_pkg(code_pkg_uri, dirty=(code_dir is not None))
                        except ProveviError as e:
                            raise RunSettingError(str(e)) from e
                elif agent.backend == "workflow":
                    from .backends.workflow import resolve_workflow_name

                    wf_name = resolve_workflow_name(agent)
                    for pol in active_policies:
                        _check_profile_model(pol, f"workflow:{wf_name}", wf_name)
                else:
                    for pol in active_policies:
                        _check_profile_model(pol, agent.model, None)

        # 2b. Validate workflow settings consistency even without a ProfilePolicy so misattribution is refused up front.
        if not early_denied and agent.backend == "workflow":
            if code_pkg_uri is not None or code_dir is not None:
                pass
            elif agent.model.startswith("model://"):
                if "workflow" in agent.settings:
                    raise RunSettingError(
                        "workflow backend: settings['workflow'] cannot override a cataloged model:// URI"
                    )
            else:
                from .backends.workflow import resolve_workflow_name

                resolve_workflow_name(agent)

        # 3. Authorize and resolve registered model:// and prompt:// references through provcat.
        mres = ModelResolver()
        exec_agent = agent
        custom_prices: dict[str, dict[str, float]] | None = None
        if not early_denied and agent.model.startswith("model://"):
            model_grant = await _decide_early_uri(broker, scope, agent.model, "pinned_read", "model")
            early_grants.append((model_grant, "model"))
            if not model_grant.granted:
                early_denied = True
            else:
                model_manifest = await _off_loop(
                    functools.partial(mres.resolve_model, catalog, agent.model, env=env, mode=eff_mode)
                )
                if model_manifest is not None:
                    if agent.backend == "workflow":
                        if model_manifest.backend != "workflow":
                            raise RunSettingError(
                                f"model {agent.model!r} targets backend {model_manifest.backend!r}, not 'workflow'"
                            )
                        from .backends.workflow import resolve_workflow_name

                        wf_name = resolve_workflow_name(
                            replace(exec_agent, model=model_manifest.backend_model_id("workflow"))
                        )
                        resolved_model_str = f"workflow:{wf_name}"
                        for pol in active_policies:
                            _check_profile_model(
                                pol,
                                resolved_model_str,
                                wf_name,
                                pinned_model_uri=model_manifest.pinned_uri,
                            )
                    else:
                        resolved_model_str = model_manifest.backend_model_id(agent.backend)
                        for pol in active_policies:
                            _check_profile_model(
                                pol,
                                agent.model,
                                resolved_model_str,
                                pinned_model_uri=model_manifest.pinned_uri,
                            )
                    need_model_cred = (
                        (not _agent_uses_offline_mock(agent))
                        or bool(active_policies)
                        or (app is not None)
                        or (broker.secrets_manager is not None)
                    )
                    if model_manifest.endpoint.credential_ref is not None and need_model_cred:
                        cred_grant, lease = await _off_loop(
                            functools.partial(
                                broker.authorize_model,
                                scope,
                                agent.model,
                                backend=agent.backend,
                                credential_ref=model_manifest.endpoint.credential_ref,
                                resolved_model_id=resolved_model_str,
                                pinned_model_uri=model_manifest.pinned_uri,
                            )
                        )
                        early_grants.append((cred_grant, "model_credential"))
                        if not cred_grant.granted:
                            early_denied = True
                        elif lease is not None:
                            active_leases.append(lease)
                    custom_prices = model_manifest.custom_price_table(agent.backend)
                    extra_meta["model_uri"] = model_manifest.uri
                    extra_meta["model_pinned"] = model_manifest.pinned_uri
                    extra_meta["model_sha256"] = model_manifest.sha256
                    exec_agent = replace(exec_agent, model=resolved_model_str)

        if not early_denied and exec_agent.instructions.startswith("prompt://"):
            instr_grant = await _decide_early_uri(broker, scope, exec_agent.instructions, "pinned_read", "instructions")
            early_grants.append((instr_grant, "instructions"))
            if not instr_grant.granted:
                early_denied = True
            else:
                instr_text, instr_pin = await _off_loop(
                    functools.partial(mres.resolve_prompt, catalog, exec_agent.instructions, mode=eff_mode)
                )
                extra_meta["instructions_pinned"] = instr_pin
                extra_meta["instructions_sha256"] = hashlib.sha256(instr_text.encode("utf-8")).hexdigest()
                exec_agent = replace(exec_agent, instructions=instr_text)

        if not early_denied and exec_agent.prompt.startswith("prompt://"):
            prompt_grant = await _decide_early_uri(broker, scope, exec_agent.prompt, "pinned_read", "prompt")
            early_grants.append((prompt_grant, "prompt"))
            if not prompt_grant.granted:
                early_denied = True
            else:
                prompt_text, prompt_pin = await _off_loop(
                    functools.partial(mres.resolve_prompt, catalog, exec_agent.prompt, mode=eff_mode)
                )
                extra_meta["prompt_pinned"] = prompt_pin
                extra_meta["prompt_sha256"] = hashlib.sha256(prompt_text.encode("utf-8")).hexdigest()
                exec_agent = replace(
                    exec_agent,
                    prompt=f"{prompt_text}{prompt_suffix}" if prompt_suffix else prompt_text,
                )
        elif not early_denied and prompt_suffix:
            exec_agent = replace(exec_agent, prompt=f"{exec_agent.prompt}{prompt_suffix}")

        # 3b. Authorize and resolve code+pkg:// manifest and source directory (or dev-only --code-dir).
        resolved_code_manifest: Any = None
        resolved_code_dir: Path | None = None
        resolved_container_rt: Any = None
        eff_code_runtime: str | None = None
        eff_network_mode = "none"
        is_code_dirty = code_dir is not None
        if not early_denied and (code_pkg_uri is not None or code_dir is not None):
            from .code_pkg import hash_code_tree, parse_code_manifest, read_code_pkg, resolve_container_runtime
            from .image_resolver import (
                _effective_registry_host,
                _safe_registry_config,
                _verify_resolved_image_matches_runtime,
                map_ref_to_mirror,
            )

            async def _resolve_and_check_container(cm: Any, *, dirty_flag: bool) -> tuple[Any, Any]:
                """Authorize, resolve, and policy-check a code package's container runtime."""
                nonlocal early_denied
                if eff_code_runtime != "single_container" or cm.container is None:
                    if container_image is not None:
                        raise RunSettingError("container_image can only be passed for single_container runs")
                    for pol in active_policies:
                        try:
                            pol.check_code_pkg(
                                cm.pinned_uri or None,
                                dirty=dirty_flag,
                                runtime=eff_code_runtime,
                                image=None,
                            )
                        except ProveviError as e:
                            raise RunSettingError(str(e)) from e
                    return None, cm
                raw_c_img = container_image.strip() if container_image is not None else cm.container.image.strip()
                eff_cm = (
                    replace(cm, container=replace(cm.container, image=raw_c_img)) if container_image is not None else cm
                )
                if raw_c_img.startswith("image://"):
                    for pol in active_policies:
                        try:
                            pol.check_uri_scheme("image")
                            pol.check_image(raw_c_img, resolved_ref=None, mode=eff_mode)
                        except ProveviError as e:
                            raise RunSettingError(str(e)) from e
                    if broker_is_default:
                        broker.allow_uris(_own_resource_uri(raw_c_img))
                    img_grant = await _decide_early_uri(broker, scope, raw_c_img, "pinned_read", "image")
                    early_grants.append((img_grant, "image"))
                    if not img_grant.granted:
                        early_denied = True
                        return None, eff_cm
                eff_ct = await _off_loop(
                    functools.partial(
                        resolve_container_runtime,
                        cm,
                        catalog=catalog,
                        mode=eff_mode,
                        image_override=raw_c_img if container_image is not None else None,
                    )
                )
                if eff_mode == "strict" and not eff_ct.digest:
                    raise RunSettingError(
                        "strict mode requires a SHA-256 digest-pinned container image (@sha256:...); "
                        f"got {eff_ct.resolved_ref!r}"
                    )
                src_kind = eff_ct.image_manifest.source.kind if eff_ct.image_manifest is not None else "registry"
                all_mirrors: tuple[str, ...] = ()
                if eff_ct.image_manifest is not None and src_kind == "registry":
                    from .image_resolver import _check_registry_and_mirrors_http_policy

                    img_m = eff_ct.image_manifest
                    r_host = _effective_registry_host(img_m.source)
                    r_cfg = _safe_registry_config(catalog, r_host, tenant=org)
                    all_mirrors = tuple(
                        dict.fromkeys(
                            [
                                *(
                                    map_ref_to_mirror(img_m.source.ref, m, digest=img_m.digest)
                                    for m in img_m.source.mirrors
                                ),
                                *(
                                    map_ref_to_mirror(img_m.source.ref, str(m).strip(), digest=img_m.digest)
                                    for m in (r_cfg.get("mirrors") or ())
                                    if isinstance(m, str) and m.strip()
                                ),
                            ]
                        )
                    )
                    _check_registry_and_mirrors_http_policy(
                        catalog, r_host, all_mirrors, tenant=org, env=env, mode=eff_mode
                    )
                elif eff_ct.image_manifest is None:
                    from .image_resolver import _check_raw_oci_http_policy

                    _check_raw_oci_http_policy(catalog, eff_ct.resolved_ref, tenant=org, env=env, mode=eff_mode)
                reg_ref = eff_ct.resolved_ref if src_kind == "registry" else None
                for pol in active_policies:
                    try:
                        pol.check_code_pkg(
                            cm.pinned_uri or None,
                            dirty=dirty_flag,
                            runtime=eff_code_runtime,
                            image=reg_ref,
                        )
                        if eff_ct.image_manifest is not None:
                            img_m = eff_ct.image_manifest
                            pol.check_image(
                                img_m.pinned_uri or img_m.uri,
                                origin=img_m.origin,
                                source_kind=src_kind,
                                resolved_ref=reg_ref,
                                mirrors=all_mirrors,
                                mode=eff_mode,
                            )
                        else:
                            pol.check_image(
                                None,
                                raw_ref=eff_ct.resolved_ref,
                                resolved_ref=eff_ct.resolved_ref,
                                mode=eff_mode,
                            )
                    except ProveviError as e:
                        raise RunSettingError(str(e)) from e
                if resolved_image is not None:
                    _verify_resolved_image_matches_runtime(
                        resolved_image,
                        eff_ct,
                        catalog=catalog,
                        org=org,
                        env=env,
                        mode=eff_mode,
                    )
                    extra_meta.update(resolved_image.run_created_fields())
                    extra_meta["container_image"] = resolved_image.image_resolved_ref or eff_ct.resolved_ref
                else:
                    extra_meta["container_image"] = eff_ct.resolved_ref
                    if eff_ct.digest:
                        extra_meta["image_digest"] = eff_ct.digest
                    if eff_ct.image_manifest is not None:
                        img_m = eff_ct.image_manifest
                        extra_meta["image_uri"] = img_m.pinned_uri or img_m.uri
                        extra_meta["image_yaml_sha256"] = img_m.sha256
                        extra_meta["image_source_kind"] = img_m.source.kind
                        if img_m.admission.checks:
                            extra_meta["admission_checks"] = [c.to_dict() for c in img_m.admission.checks]
                return eff_ct, eff_cm

            if is_code_dirty and eff_mode == "strict":
                raise RunSettingError("dirty local code (--code-dir) is forbidden in strict mode")
            if code_pkg_uri is not None:
                code_grant = await _decide_early_uri(broker, scope, code_pkg_uri, "pinned_read", "code_pkg")
                early_grants.append((code_grant, "code_pkg"))
                if not code_grant.granted:
                    early_denied = True
                else:
                    resolved_code_manifest = await _off_loop(
                        functools.partial(read_code_pkg, catalog, code_pkg_uri, mode=eff_mode)
                    )
                    eff_code_runtime = _select_code_runtime(
                        resolved_code_manifest,
                        agent.settings,
                        explicit_runtime=norm_runtime,
                        mode=eff_mode,
                    )
                    resolved_container_rt, resolved_code_manifest = await _resolve_and_check_container(
                        resolved_code_manifest, dirty_flag=is_code_dirty
                    )
                    extra_meta["code_uri"] = resolved_code_manifest.uri
                    extra_meta["code_pin"] = resolved_code_manifest.pinned_uri
                    extra_meta["code_sha256"] = resolved_code_manifest.sha256
                    extra_meta["runtime"] = eff_code_runtime
                    if not early_denied:
                        eff_att = (
                            resolved_container_rt.attestation
                            if resolved_container_rt is not None
                            else (
                                resolved_code_manifest.container.attestation
                                if resolved_code_manifest.container is not None
                                else None
                            )
                        )
                        need_source_snapshot = (
                            eff_code_runtime != "single_container"
                            or resolved_code_manifest.container is None
                            or eff_att == "mounted_source"
                        )
                        if is_code_dirty:
                            assert code_dir is not None
                            resolved_code_dir = Path(code_dir).expanduser().resolve()
                            extra_meta["code_dirty"] = True
                            extra_meta["code_tree_sha256"] = await _off_loop(hash_code_tree, resolved_code_dir)
                        elif need_source_snapshot:
                            src_uri = resolved_code_manifest.source.pinned_source_uri()
                            if broker_is_default:
                                broker.allow_uris(_own_resource_uri(src_uri))
                            src_grant = await _decide_early_uri(broker, scope, src_uri, "pinned_read", "code_source")
                            early_grants.append((src_grant, "code_source"))
                            if not src_grant.granted:
                                early_denied = True
                            else:
                                try:
                                    src_snap = await _off_loop(catalog.snapshot, src_uri)
                                except (ProvcatError, OSError) as exc:
                                    raise RunSettingError(f"cannot snapshot code source {src_uri}: {exc}") from exc
                                if src_snap.kind != "folder":
                                    raise RunSettingError(
                                        f"code source {src_uri} must be a folder, got {src_snap.kind!r}"
                                    )
                                resolved_code_dir = Path(src_snap.path)
            else:
                assert code_dir is not None
                resolved_code_dir = Path(code_dir).expanduser().resolve()
                manifest_path = resolved_code_dir / "code.yaml"
                if not manifest_path.is_file():
                    raise RunSettingError(f"code directory {resolved_code_dir} has no code.yaml manifest")
                import yaml as _yaml

                try:
                    raw_manifest_bytes = manifest_path.read_bytes()
                    raw_manifest_doc = _yaml.safe_load(raw_manifest_bytes.decode("utf-8"))
                except (OSError, UnicodeDecodeError, _yaml.YAMLError) as exc:
                    raise RunSettingError(f"invalid code.yaml in {resolved_code_dir}: {exc}") from exc
                resolved_code_manifest = parse_code_manifest(
                    raw_manifest_doc,
                    sha256=hashlib.sha256(raw_manifest_bytes).hexdigest(),
                )
                eff_code_runtime = _select_code_runtime(
                    resolved_code_manifest,
                    agent.settings,
                    explicit_runtime=norm_runtime,
                    mode=eff_mode,
                )
                resolved_container_rt, resolved_code_manifest = await _resolve_and_check_container(
                    resolved_code_manifest, dirty_flag=True
                )
                extra_meta["code_dirty"] = True
                extra_meta["code_tree_sha256"] = await _off_loop(hash_code_tree, resolved_code_dir)
                extra_meta["code_sha256"] = resolved_code_manifest.sha256
                extra_meta["runtime"] = eff_code_runtime

        if (
            not early_denied
            and resolved_code_manifest is not None
            and (
                (resolved_code_manifest.workspace_uri is not None and agent.workspace_uri is None)
                or bool(resolved_code_manifest.llm_models)
                or bool(resolved_code_manifest.otel_ingest)
            )
            and broker_is_default
            and isinstance(broker, StubBroker)
            and not isinstance(broker, ResourceBroker)
        ):
            # Upgrade to ResourceBroker without auto-allowing code.yaml's workspace_uri or llm_models;
            # callers must authorize package-declared resources explicitly via allow or agent fields.
            broker = ResourceBroker(
                list(broker.allow),
                physical_schemes=catalog.stores.keys() if catalog is not None else (),
                profile=eff_profile,
                secrets_manager=secrets_manager,
            )

        llm_model_manifests: list[Any] = []
        rdm_uris = (
            [agent.rlm_default_model]
            if agent.rlm_default_model and agent.rlm_default_model.startswith("model://")
            else []
        )
        eff_llm_model_uris = list(
            dict.fromkeys(
                [
                    *agent.llm_models,
                    *(resolved_code_manifest.llm_models if resolved_code_manifest is not None else ()),
                    *rdm_uris,
                ]
            )
        )
        if not early_denied and eff_llm_model_uris:
            if catalog is None:
                raise RunSettingError("llm_models requires a catalog")
            from provevi.profiles import _check_model_uri_preread

            for pol in active_policies:
                pol.check_uri_scheme("model")
                if not pol.llm_proxy_enabled:
                    raise RunSettingError("profile policy disables Host LLM Egress Proxy")
            for lm_uri in eff_llm_model_uris:
                for pol in active_policies:
                    _check_model_uri_preread(pol, lm_uri)
                lm_read_grant = await _decide_early_uri(broker, scope, lm_uri, "pinned_read", "model")
                early_grants.append((lm_read_grant, "model"))
                if not lm_read_grant.granted:
                    early_denied = True
                    break
                lm_manifest = await _off_loop(
                    functools.partial(
                        ModelResolver().resolve_model,
                        catalog,
                        lm_uri,
                        env=env,
                        mode=eff_mode,
                    )
                )
                if lm_manifest is not None:
                    lm_extra_ids = (
                        f"{lm_manifest.provider}/{lm_manifest.pinned_model_id}",
                        f"{lm_manifest.provider}:{lm_manifest.pinned_model_id}",
                        lm_manifest.backend_model_id(lm_manifest.backend),
                    )
                    for pol in active_policies:
                        pol.check_model(
                            lm_uri,
                            resolved_model_id=lm_manifest.pinned_model_id,
                            pinned_model_uri=lm_manifest.pinned_uri,
                            extra_model_ids=lm_extra_ids,
                        )
                    lm_grant, _ = await _off_loop(
                        functools.partial(
                            broker.authorize_model,
                            scope,
                            lm_uri,
                            credential_ref=None,
                            resolved_model_id=lm_manifest.pinned_model_id,
                            pinned_model_uri=lm_manifest.pinned_uri,
                            extra_model_ids=lm_extra_ids,
                        )
                    )
                    early_grants.append((lm_grant, "model"))
                    if not lm_grant.granted:
                        early_denied = True
                        break
                    llm_model_manifests.append(lm_manifest)

        eff_rlm_default_model: str | None = None
        if not early_denied and agent.rlm_default_model is not None:
            eff_rlm_default_model = _validate_rlm_default_model_binding(agent.rlm_default_model, llm_model_manifests)
            for pol in active_policies:
                _validate_rlm_default_model_binding(agent.rlm_default_model, llm_model_manifests, profile=pol)

        # Resolve Code Mode runtime (Docker image://, code+pkg:// local_uv, or default bwrap/sandbox-exec).
        code_mode_runtime_kind: str | None = None
        code_mode_manifest: Any = None
        code_mode_source_dir: Path | None = None
        code_mode_container_rt: Any = None
        if not early_denied and agent.tool_mode in ("code", "hybrid"):
            if agent.code_runtime_image is not None:
                if catalog is None:
                    raise RunSettingError("code_runtime_image requires a catalog")
                for pol in active_policies:
                    try:
                        pol.check_uri_scheme("image")
                        _check_docker_code_mode_runtime(pol)
                    except ProveviError as exc:
                        raise RunSettingError(str(exc)) from exc
                cm_img_grant = await _decide_early_uri(broker, scope, agent.code_runtime_image, "pinned_read", "image")
                early_grants.append((cm_img_grant, "image"))
                if not cm_img_grant.granted:
                    early_denied = True
                else:
                    from .code_pkg import CodeManifest, CodeSource, ContainerRuntime, resolve_container_runtime

                    syn_cm = CodeManifest(
                        name="code-mode-runtime",
                        kind="workflow",
                        source=CodeSource(repo="code://internal/code-mode", commit="0" * 40),
                        container=ContainerRuntime(
                            image=agent.code_runtime_image,
                            entrypoint=("/tools/bin/provrun-pid1-wait",),
                        ),
                    )
                    code_mode_container_rt = await _off_loop(
                        functools.partial(resolve_container_runtime, syn_cm, catalog=catalog, mode=eff_mode)
                    )
                    if code_mode_container_rt.image_manifest is not None:
                        img_m = code_mode_container_rt.image_manifest
                        for pol in active_policies:
                            try:
                                pol.check_image(
                                    img_m.pinned_uri or img_m.uri,
                                    origin=img_m.origin,
                                    source_kind=img_m.source.kind,
                                    resolved_ref=None
                                    if img_m.source.kind == "local_daemon"
                                    else code_mode_container_rt.resolved_ref,
                                    mode=eff_mode,
                                )
                            except ProveviError as exc:
                                raise RunSettingError(str(exc)) from exc
                        extra_meta["image_uri"] = img_m.pinned_uri or img_m.uri
                        if img_m.sha256:
                            extra_meta["image_yaml_sha256"] = img_m.sha256
                        if img_m.image_id:
                            extra_meta["image_id"] = img_m.image_id
                    if code_mode_container_rt.digest:
                        extra_meta["image_digest"] = code_mode_container_rt.digest
                    code_mode_runtime_kind = "docker"
                    extra_meta["runtime"] = "docker"
            elif agent.code_pkg_uri is not None:
                if catalog is None:
                    raise RunSettingError("code_pkg_uri requires a catalog")
                for pol in active_policies:
                    try:
                        pol.check_uri_scheme("code+pkg")
                        pol.check_code_pkg(agent.code_pkg_uri, dirty=False)
                    except ProveviError as exc:
                        raise RunSettingError(str(exc)) from exc
                cm_pkg_grant = await _decide_early_uri(broker, scope, agent.code_pkg_uri, "pinned_read", "code_pkg")
                early_grants.append((cm_pkg_grant, "code_pkg"))
                if not cm_pkg_grant.granted:
                    early_denied = True
                else:
                    from .code_pkg import read_code_pkg

                    code_mode_manifest = await _off_loop(
                        functools.partial(read_code_pkg, catalog, agent.code_pkg_uri, mode=eff_mode)
                    )
                    if code_mode_manifest.local_uv is None:
                        raise RunSettingError(
                            f"code_pkg_uri {agent.code_pkg_uri!r} for Code Mode must declare "
                            "runtime.local_uv in code.yaml"
                        )
                    code_mode_runtime_kind = _select_default_code_mode_sandbox()
                    if eff_mode == "strict" and any(
                        code_mode_runtime_kind not in pol.allowed_runtimes for pol in active_policies
                    ):
                        raise RunSettingError(
                            f"Code Mode local_uv runtime ({code_mode_runtime_kind!r}) is not allowed in strict mode "
                            "without explicit profile execution.allowed_runtimes; use code_runtime_image"
                        )
                    for pol in active_policies:
                        try:
                            pol.check_code_pkg(
                                code_mode_manifest.pinned_uri, dirty=False, runtime=code_mode_runtime_kind
                            )
                        except ProveviError as exc:
                            raise RunSettingError(str(exc)) from exc
                    cm_src_uri = code_mode_manifest.source.pinned_source_uri()
                    if broker_is_default:
                        broker.allow_uris(_own_resource_uri(cm_src_uri))
                    cm_src_grant = await _decide_early_uri(broker, scope, cm_src_uri, "pinned_read", "code_source")
                    early_grants.append((cm_src_grant, "code_source"))
                    if not cm_src_grant.granted:
                        early_denied = True
                    else:
                        cm_src_snap = await _off_loop(catalog.snapshot, cm_src_uri)
                        if cm_src_snap.kind != "folder":
                            raise RunSettingError(
                                f"code_pkg_uri source {cm_src_uri} must be a folder, got {cm_src_snap.kind!r}"
                            )
                        code_mode_source_dir = Path(cm_src_snap.path)
                        extra_meta["code_uri"] = code_mode_manifest.uri
                        extra_meta["code_pin"] = code_mode_manifest.pinned_uri
                        extra_meta["code_sha256"] = code_mode_manifest.sha256
                        extra_meta["runtime"] = code_mode_runtime_kind
            else:
                code_mode_runtime_kind = _select_default_code_mode_sandbox()
                for pol in active_policies:
                    try:
                        pol.check_code_pkg(runtime=code_mode_runtime_kind)
                    except ProveviError as exc:
                        raise RunSettingError(str(exc)) from exc
                extra_meta["runtime"] = code_mode_runtime_kind

        raw_net_mode = agent.settings.get("network_mode", "none")
        if not isinstance(raw_net_mode, str) or not raw_net_mode.strip():
            raise RunSettingError(f"agent.settings['network_mode'] must be a non-empty string, got {raw_net_mode!r}")
        eff_network_mode = _validate_network_mode(raw_net_mode)
        if not profile_denied and not (early_denied and (profile_pin is not None or app is not None)):
            if eff_mode == "strict" and eff_network_mode != "none" and not active_policies:
                raise RunSettingError("strict mode requires a governance profile allowing network_mode != 'none'")
            for pol in active_policies:
                _validate_network_mode(eff_network_mode, profile=pol)

        settings_runtime = _parse_settings_runtime(agent.settings)
        if (
            code_pkg_uri is None
            and code_dir is None
            and code_pin is None
            and image_digest is None
            and (norm_runtime == "single_container" or settings_runtime == "single_container")
        ):
            raise RunSettingError("runtime='single_container' requires a code+pkg:// manifest or --code-dir")

        if (
            not early_denied
            and container_image is not None
            and (
                eff_code_runtime != "single_container"
                or resolved_code_manifest is None
                or resolved_code_manifest.container is None
            )
        ):
            raise RunSettingError("container_image can only be passed for single_container runs")

        if (
            not early_denied
            and resolved_image is not None
            and agent.code_runtime_image is None
            and (
                eff_code_runtime != "single_container"
                or resolved_code_manifest is None
                or resolved_code_manifest.container is None
            )
        ):
            raise RunSettingError("resolved_image can only be passed for single_container runs")

        if run_kind != "agent":
            extra_meta["run_kind"] = run_kind
        if depends_on_runs:
            extra_meta["depends_on_runs"] = list(depends_on_runs)
        if agent_uri:
            extra_meta["agent_uri"] = agent_uri
        if agent_pinned:
            extra_meta["agent_pinned"] = agent_pinned
        if agent_sha256:
            extra_meta["agent_sha256"] = agent_sha256
        if surface is not None:
            extra_meta["surface"] = surface
        if session_id is not None:
            extra_meta["session_id"] = session_id
        if clean_exec_id:
            extra_meta["execution_id"] = clean_exec_id
            eff_attempt = attempt_index if attempt_index is not None else 1
            if isinstance(eff_attempt, bool) or not isinstance(eff_attempt, int) or eff_attempt < 1:
                raise RunSettingError(f"attempt_index must be a positive integer, got {attempt_index!r}")
            extra_meta["attempt_index"] = eff_attempt
        elif attempt_index is not None:
            if isinstance(attempt_index, bool) or not isinstance(attempt_index, int) or attempt_index < 1:
                raise RunSettingError(f"attempt_index must be a positive integer, got {attempt_index!r}")
            extra_meta["attempt_index"] = attempt_index
        if (
            resolved_code_manifest is None
            and norm_runtime is not None
            and settings_runtime is not None
            and norm_runtime != settings_runtime
        ):
            raise RunSettingError(
                f"explicit runtime ({norm_runtime!r}) conflicts with agent.settings['runtime'] ({settings_runtime!r})"
            )
        eff_non_code_runtime = norm_runtime or (settings_runtime if resolved_code_manifest is None else None)
        if eff_non_code_runtime is not None:
            for pol in active_policies:
                try:
                    pol.check_code_pkg(runtime=eff_non_code_runtime)
                except ProveviError as e:
                    raise RunSettingError(str(e)) from e
            if "runtime" not in extra_meta:
                extra_meta["runtime"] = eff_non_code_runtime
        if code_pin is not None:
            if "code_pin" in extra_meta and extra_meta["code_pin"] != code_pin:
                raise RunSettingError(
                    f"explicit code_pin ({code_pin!r}) conflicts with resolved code_pin ({extra_meta['code_pin']!r})"
                )
            extra_meta["code_pin"] = code_pin
        if image_digest is not None:
            if eff_code_runtime == "single_container" and "image_digest" not in extra_meta:
                raise RunSettingError(
                    "explicit image_digest cannot be set when the container image is not SHA-256 digest-pinned"
                )
            if "image_digest" in extra_meta and extra_meta["image_digest"] != image_digest:
                raise RunSettingError(
                    f"explicit image_digest ({image_digest!r}) conflicts with container image digest "
                    f"({extra_meta['image_digest']!r})"
                )
            extra_meta["image_digest"] = image_digest

        # 4b. Resolve experiment: explicit -> app default -> project default -> default project/experiment.
        if not early_denied and experiment is None:
            if app_record is not None and app_record.app.default_experiment is not None:
                experiment = app_record.app.default_experiment
                if broker_is_default:
                    broker.allow_uris(_own_experiment(experiment))
            elif project_record is not None and project_record.project.default_experiment is not None:
                experiment = project_record.project.default_experiment
                if broker_is_default:
                    broker.allow_uris(_own_experiment(experiment))
            elif project_record is not None:
                raise RunSettingError(
                    f"project {project_record.uri} has no default_experiment; "
                    "pass experiment or configure default_experiment on the project or app"
                )
            elif catalog is not None and catalog.resolver.handles("experiment"):
                default_proj_uri = f"project://{org}/{domain}/{env}/default"
                default_exp_uri = f"experiment://{org}/{domain}/{env}/default/default"
                if broker_is_default:
                    broker.allow_uris(_own_resource_uri(default_proj_uri))
                dp_grant = await _decide_early_uri(broker, scope, default_proj_uri, "pinned_read", "project")
                early_grants.append((dp_grant, "project"))
                if not dp_grant.granted:
                    early_denied = True
                else:
                    from provevi import ProveviError as _ProveviErr
                    from provevi import read_project as _read_proj

                    try:
                        default_proj_rec = await _off_loop(functools.partial(_read_proj, catalog, default_proj_uri))
                    except (_ProveviErr, ProvcatError):
                        default_proj_rec = None
                    if default_proj_rec is not None:
                        project_record = default_proj_rec
                        experiment = default_proj_rec.project.default_experiment or default_exp_uri
                    else:
                        experiment = default_exp_uri
                    if broker_is_default:
                        broker.allow_uris(_own_experiment(experiment))

        # 5. Authorize and pin experiment:// and verify parent_run.
        if early_denied:
            lineage: dict[str, Any] = {}
            if profile_pin is not None and profile_leaf_authorized and not profile_denied:
                lineage["profile_pin"] = profile_pin
            exp_grant = None
        else:
            lineage, exp_grant = await _lineage(
                catalog,
                experiment,
                parent_run,
                store,
                runs_root,
                broker,
                scope,
                project_record,
                app_record=app_record,
                app_instance_uri=app_instance_uri,
                profile_pin=profile_pin,
            )
            if exp_grant is not None:
                early_grants.append((exp_grant, "experiment"))

        b_domain, b_env, b_project, b_experiment = bundle_scope_for(
            lineage.get("experiment"),
            lineage.get("project"),
            org=org,
            domain=domain,
            env=env,
        )

        # The root span of the run: each top-level step is its child, so the run is
        # one trace. run_created and the event that ends the run record its IDs.
        with otel.run(run_id, agent.name) as root:
            ids = otel.ids(root)
            trace = {k: ids[k] for k in ("trace_id", "span_id") if k in ids}
            if feed is not None:
                feed.level = tel.policy.live_level()
            # Opening makes the folder, opens the store and writes run_created, so
            # it runs in a thread too. A cancel waits for it, and then seals the run.
            opened, cancelled = await _in_thread(
                functools.partial(
                    RunContext.open,
                    org=org,
                    domain=domain,
                    env=env,
                    actor=actor,
                    broker=broker,
                    resolver=resolver or ProvcatResolver(catalog),
                    catalog=catalog,
                    runs_root=runs_root,
                    mode=mode,
                    bundle_scheme=bundle_scheme,
                    project_name=b_project,
                    experiment_name=b_experiment,
                    bundle_domain=b_domain,
                    bundle_env=b_env,
                    store=store,
                    run_id=run_id,
                    trace=trace,
                    data={
                        "agent": agent.name,
                        "backend": agent.backend,
                        "spec": agent.to_dict(),
                        "telemetry": {**tel.record(), "live": _live(tel, feed)},
                        **lineage,
                        **extra_meta,
                    },
                    sinks=[feed] if feed is not None else None,
                )
            )
            if cancelled and opened.exception() is not None:
                raise asyncio.CancelledError  # no run was opened, so there is none to seal
            ctx = opened.result()
            ctx.telemetry = tel
            ctx.custom_prices = custom_prices
            if feed is not None:
                feed.writer = ctx.recorder.writer
                ctx.on_text = feed.text
            tel.attach(ctx.recorder, trace.get("trace_id"))
            lease_env = {k: v for lease in active_leases for k, v in lease.env_vars.items()}
            eff_policy_for_run = eff_profile or broker_profile
            if eff_policy_for_run is not None and len(active_policies) > 1:
                eff_policy_for_run = replace(
                    eff_policy_for_run,
                    ambient_credentials_allowed=all(p.ambient_credentials_allowed for p in active_policies),
                    allow_code_mode=all(p.allow_code_mode for p in active_policies),
                    code_mode_max_turns=min(p.code_mode_max_turns for p in active_policies),
                    code_mode_turn_timeout_s=min(p.code_mode_turn_timeout_s for p in active_policies),
                    code_mode_inline_stdout_bytes=min(p.code_mode_inline_stdout_bytes for p in active_policies),
                    code_mode_max_turn_output_bytes=min(p.code_mode_max_turn_output_bytes for p in active_policies),
                )
            outcome, error = await _steps(
                ctx,
                exec_agent,
                stager,
                backend,
                early_grants,
                cancelled_opening=cancelled,
                lease_env=lease_env,
                code_manifest=resolved_code_manifest,
                code_dir=resolved_code_dir,
                code_dirty=is_code_dirty,
                runtime=eff_code_runtime or eff_non_code_runtime,
                network_mode=eff_network_mode,
                profile=eff_policy_for_run,
                session_id=session_id,
                parent_run=parent_run,
                execution_id=execution_id,
                catalog=catalog,
                org=org,
                domain=domain,
                env=env,
                eff_mode=eff_mode,
                project_uri=(project_record.uri if project_record is not None else (project or "")),
                app_uri=app_instance_uri or app or "",
                profile_pin_str=lineage.get("profile_pin") or profile_pin or "",
                experiment_pin_str=lineage.get("experiment_pin") or "",
                allow_http_loopback=allow_http_loopback,
                resolved_image=resolved_image,
                resolved_container_rt=resolved_container_rt,
                llm_model_manifests=tuple(llm_model_manifests),
                rlm_default_model=eff_rlm_default_model,
                code_mode_runtime_kind=code_mode_runtime_kind,
                code_mode_manifest=code_mode_manifest,
                code_mode_source_dir=code_mode_source_dir,
                code_mode_container_rt=code_mode_container_rt,
            )
            if error is not None:
                root.set_status(otel.ERROR, f"{error.__class__.__name__}: {error}")
        if error is not None and not isinstance(error, Exception):
            raise error  # a cancel or an interrupt goes on after the run is recorded
        return outcome
    finally:
        sm = broker.secrets_manager
        if sm is not None:
            for lease in active_leases:
                try:
                    sm.revoke(lease)
                except Exception:
                    pass


def _resolve_project_and_app(
    catalog: Catalog,
    project: str | None,
    app: str | None,
    *,
    on_derived_project: Callable[[str], None] | None = None,
) -> tuple[Any, Any, str | None]:
    """Resolve cataloged project record, optional config-backed app record, and 5-segment app URI.

    When ``project`` is omitted and ``app`` is a 5-segment ``app://org/domain/env/project/app_name``
    URI, derives the owning ``project://org/domain/env/project`` structurally, validates it in
    ``catalog``, looks up the app manifest in ``catalog`` config (when registered), and returns
    ``(project_record, app_record, app_instance_uri)``.
    """
    from provevi import ProveviError, project_of_app, read_app, read_project

    if project is not None:
        try:
            project_record = read_project(catalog, project)
        except (ProveviError, ProvcatError) as e:
            raise RunSettingError(f"cannot read the project {project}: {e}") from e
        if app is None:
            return project_record, None, None
        try:
            derived_project = project_of_app(app)
        except ProveviError as e:
            raise RunSettingError(f"cannot read the app {app}: {e}") from e
        canon_app = app.split("?", 1)[0].rstrip("/")
        canon_project = project_record.uri.split("?", 1)[0].rstrip("/")
        if derived_project != canon_project:
            raise RunSettingError(f"app {canon_app} belongs to project {derived_project}, not {canon_project}")
        try:
            app_record = read_app(catalog, canon_app)
        except AppNotFound:
            app_record = None
        except (ProveviError, ProvcatError) as e:
            raise RunSettingError(f"invalid app manifest for {canon_app}: {e}") from e
        if app_record is not None and app_record.project_uri:
            rec_proj = app_record.project_uri.split("?", 1)[0].rstrip("/")
            if rec_proj != canon_project:
                raise RunSettingError(f"app {canon_app} manifest belongs to project {rec_proj}, not {canon_project}")
        return project_record, app_record, canon_app

    if app is None:
        return None, None, None

    try:
        derived_project = project_of_app(app)
    except ProveviError as e:
        raise RunSettingError(f"cannot read the app {app}: {e}") from e
    canon_app = app.split("?", 1)[0].rstrip("/")
    if on_derived_project is not None:
        on_derived_project(derived_project)
    try:
        project_record = read_project(catalog, derived_project)
    except (ProveviError, ProvcatError) as e:
        raise RunSettingError(f"cannot read the project {derived_project} for app {canon_app}: {e}") from e
    try:
        app_record = read_app(catalog, canon_app)
    except AppNotFound:
        app_record = None
    except (ProveviError, ProvcatError) as e:
        raise RunSettingError(f"invalid app manifest for {canon_app}: {e}") from e
    if app_record is not None and app_record.project_uri:
        rec_proj = app_record.project_uri.split("?", 1)[0].rstrip("/")
        canon_derived = project_record.uri.split("?", 1)[0].rstrip("/")
        if rec_proj != canon_derived:
            raise RunSettingError(f"app {canon_app} manifest belongs to project {rec_proj}, not {canon_derived}")
    return project_record, app_record, canon_app


_RUN_ID = re.compile(r"run-\d{8}T\d{6}Z-[0-9a-f]{8}(?:\.[a-z0-9_-]{1,64})*")


async def _lineage(
    catalog: Catalog,
    experiment: str | None,
    parent_run: str | None,
    store: EvidenceStore | None,
    runs_root: Path | None,
    broker: Broker,
    scope: RunScope,
    project_record: Any = None,
    *,
    app_record: Any = None,
    app_instance_uri: str | None = None,
    profile_pin: str | None = None,
) -> tuple[dict, Grant | None]:
    """What run_created records of where the run belongs: the project, optional user-facing
    app URI and digest, profile pin, experiment pin and hash, and parent run."""
    out: dict = {}
    if project_record is not None:
        out.update(project=project_record.uri, project_sha256=project_record.sha256)
    if app_instance_uri is not None:
        out["app_instance"] = app_instance_uri
    if app_record is not None:
        out["app_sha256"] = app_record.sha256
    if profile_pin is not None:
        out["profile_pin"] = profile_pin
    grant = None
    if experiment is not None:
        from provevi import ProveviError, read_experiment

        try:
            grant = await _off_loop(broker.decide_early, scope, experiment, "pinned_read", "experiment")
        except AccessDenied as e:
            if not isinstance(e.grant, Grant):
                raise RunSettingError(f"the broker refused the experiment with no grant: {e}") from e
            # A deny, of this experiment, whatever the broker's grant says.
            grant = replace(e.grant, decision="deny", uri=experiment, mode="pinned_read")
        except Exception as e:  # such as a broker that reads a field a RunScope does not have
            raise RunSettingError(f"the broker could not decide the experiment: {e.__class__.__name__}: {e}") from e
        if not isinstance(grant, Grant) or (grant.uri, grant.mode) != (experiment, "pinned_read"):
            raise RunSettingError(
                f"the broker answered for another request than the experiment {experiment}: {grant!r}"
            )
        if grant.granted:
            try:
                pinned = await _off_loop(read_experiment, catalog, experiment)
            except (ProveviError, ProvcatError, OSError) as e:  # OSError from a store or a hook outside provcat
                raise RunSettingError(f"cannot pin the experiment {experiment}: {e}") from e
            exp_owner = pinned.experiment.project
            if project_record is not None and exp_owner is not None and exp_owner != project_record.uri:
                raise RunSettingError(
                    f"experiment {experiment} belongs to project {exp_owner}, not {project_record.uri}"
                )
            out.update(experiment=experiment, experiment_pin=pinned.pin, experiment_sha256=pinned.sha256)
            if exp_owner is not None:
                out["experiment_project"] = exp_owner
            if pinned.experiment.type is not None:
                out["experiment_type"] = pinned.experiment.type
    if parent_run is not None:
        await _off_loop(_check_parent, parent_run, store, runs_root)
        out["parent_run"] = parent_run
    return out, grant


def _own_experiment(experiment: str | None) -> list[str]:
    """The run's experiment, for the default broker's allow list. A selector
    other than a commit can name another branch, and so another environment,
    so an experiment with one must be in the allow list itself. So must one
    whose commit does not look like a commit ID, because some stores take a
    branch name there too."""
    if experiment is None or experiment.endswith("/"):  # an allow entry that ends with / allows a whole folder
        return []
    from provcat import parse

    try:
        selector = parse(experiment).selector
    except ProvcatError as e:
        raise RunSettingError(f"the experiment {experiment!r} is not a URI: {e}") from e
    return (
        [experiment] if selector is None or (selector.kind == "commit" and _COMMIT_ID.fullmatch(selector.value)) else []
    )


_COMMIT_ID = re.compile(r"[0-9a-f]{7,64}")  # a commit ID in hex, as lakeFS, git and the object stores write it
_SHA256_ID = re.compile(r"[0-9a-f]{64}")  # a lowercase SHA-256 hex digest for ?at=sha256: selectors


def _check_parent(parent_run: str, store: EvidenceStore | None, runs_root: Path | None) -> None:
    """Verify that parent_run exists in the evidence store when the store supports reads."""
    from provevi import CannotReadBack, FileStore, ProveviError, RunNotFound

    # The file store writes each run under runs_root, so that is where to look.
    if store is None or store.storage_uri() == "file":
        store = FileStore(runs_root if runs_root is not None else default_runs_root())
    try:
        store.read_run(parent_run)
    except CannotReadBack:
        return
    except RunNotFound as e:
        raise RunSettingError(f"the parent run {parent_run} is not in the evidence store: {e}") from e
    except (ProveviError, OSError) as e:
        raise RunSettingError(f"cannot check the parent run {parent_run}: {e}") from e


def _live(tel: Telemetry, feed: Any) -> dict:
    """What run_created records of the live viewer: the policy's destination
    of kind live and its level, and whether the run has a feed."""
    viewer = next((d for d in tel.policy.destinations.values() if d.kind == "live"), None)
    return {
        "destination": viewer.name if viewer is not None else None,
        "receives": viewer.receives if viewer is not None else None,
        "feed": feed is not None,
    }


async def _in_thread(fn, *args) -> tuple[asyncio.Future, bool]:
    """Run a blocking step in a thread, so a server's other requests go on
    meanwhile, and give back its finished future and whether a cancel came.
    A thread cannot be stopped, so a cancel waits for the step to end: no
    later step, such as sealing the run, overlaps it."""
    task = asyncio.ensure_future(asyncio.to_thread(fn, *args))  # to_thread carries the current run and span
    cancelled = False
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            cancelled = True
        except BaseException:  # the step's own error, which the caller reads from the task
            pass
    return task, cancelled


async def _off_loop(fn, *args):
    """A blocking step in a thread; a cancel goes on once the step has ended."""
    task, cancelled = await _in_thread(fn, *args)
    if cancelled:
        task.exception()  # the step's own error, if any, gives way to the cancel
        raise asyncio.CancelledError
    return task.result()


def _snapshots(ctx: RunContext, agent: AgentSpec) -> list:
    """Request broker grants for all agent inputs and resolve each into a snapshot."""
    out = []
    for i in agent.inputs:
        grant = ctx.broker.request(ctx, i.uri, i.mode, purpose=agent.name)
        out.append((input_name(i.uri, i.name), ctx.resolver.snapshot(ctx, grant)))
    return out


def _skill_snapshots(ctx: RunContext, agent: AgentSpec) -> list:
    """Request broker grants for all declared agent skills and resolve each into a snapshot."""
    out = []
    for skill_uri in agent.skills:
        grant = ctx.broker.request(ctx, skill_uri, "mounted_snapshot", purpose=f"{agent.name}:skill")
        out.append((input_name(skill_uri, None), ctx.resolver.snapshot(ctx, grant)))
    return out


async def _steps(
    ctx: RunContext,
    agent: AgentSpec,
    stager: Stager | None,
    backend: Backend,
    early_grants: list[tuple[Grant, str]] | None = None,
    *,
    cancelled_opening: bool = False,
    lease_env: dict[str, str] | None = None,
    code_manifest: Any = None,
    code_dir: Path | None = None,
    code_dirty: bool = False,
    runtime: str | None = None,
    network_mode: str = "none",
    profile: ProfilePolicy | None = None,
    session_id: str | None = None,
    parent_run: str | None = None,
    execution_id: str | None = None,
    catalog: Catalog | None = None,
    org: str = "",
    domain: str = "",
    env: str = "",
    eff_mode: str = "lenient",
    project_uri: str = "",
    app_uri: str = "",
    profile_pin_str: str = "",
    experiment_pin_str: str = "",
    allow_http_loopback: bool = False,
    resolved_image: Any = None,
    resolved_container_rt: Any = None,
    llm_model_manifests: tuple[Any, ...] = (),
    rlm_default_model: str | None = None,
    code_mode_runtime_kind: str | None = None,
    code_mode_manifest: Any = None,
    code_mode_source_dir: Path | None = None,
    code_mode_container_rt: Any = None,
) -> tuple[RunOutcome, BaseException | None]:
    """Run staging, optional BrokerGateway/provcat-ro setup, backend execution, verification and sealing."""
    stager = stager or LocalBindStager()
    outcome = RunOutcome(ctx.run_id, "failed", ctx.folder, Bundle(ctx.folder))
    error = None
    paused_signal: RunPausedSignal | None = None
    run = None
    cancelled = False
    gw: Any = None
    ro_handler: Any = None
    gw_exec_id: str | None = None
    short_sock_dir: Path | None = None
    try:
        if cancelled_opening:  # the cancel came while the run opened; the run is only sealed
            raise asyncio.CancelledError
        for grant, purpose in early_grants or ():  # decided before run opened; a deny fails the run here
            ctx.broker.record(ctx, grant, purpose=purpose)
        # Fetching, staging, checking and sealing block, so each runs in a thread.
        snapshots = await _off_loop(_snapshots, ctx, agent)
        skill_snapshots = await _off_loop(_skill_snapshots, ctx, agent)
        needs_paged = bool(agent.provcat_ro_prefixes)
        eff_otel_ingest = bool(agent.otel_ingest or (code_manifest is not None and code_manifest.otel_ingest))
        is_code_mode = agent.tool_mode in ("code", "hybrid")
        needs_gateway = bool(
            agent.mcp_servers
            or needs_paged
            or llm_model_manifests
            or eff_otel_ingest
            or is_code_mode
            or rlm_default_model is not None
        )
        _validate_stage_names(snapshots, "input")
        run = await _off_loop(stager.stage, ctx, snapshots)
        if needs_paged and run.paged_dir is None:
            await _off_loop(stager.prepare_paged_dir, ctx, run)
        if lease_env:
            run.env.update(lease_env)
        if code_manifest is not None:
            run.code_manifest = code_manifest
            run.code_dir = code_dir
            run.code_dirty = code_dirty
        run.runtime = runtime
        run.network_mode = network_mode
        run.profile = profile
        run.session_id = session_id
        run.parent_run = parent_run
        run.execution_id = execution_id
        run.resolved_image = resolved_image
        if (
            run.resolved_image is None
            and runtime == "single_container"
            and resolved_container_rt is not None
            and bool(getattr(backend, "supports_code_pkg", getattr(backend, "name", None) == "workflow"))
        ):
            from .image_resolver import ImageResolver

            ambient_ok = True if profile is None else profile.ambient_credentials_allowed
            if resolved_container_rt.image_manifest is not None and catalog is not None:
                eff_sm = ctx.broker.secrets_manager
                img_grant, img_manifest, img_lease = await _off_loop(
                    functools.partial(
                        ctx.broker.authorize_container_image,
                        ctx,
                        resolved_container_rt.image,
                        catalog=catalog,
                        env=env,
                        code_uri=(code_manifest.pinned_uri or code_manifest.uri) if code_manifest is not None else None,
                        mode=eff_mode,
                        secrets_manager=eff_sm,
                    )
                )
                try:
                    exp_im = resolved_container_rt.image_manifest
                    if img_manifest is not None and (
                        (exp_im.pinned_uri or "") != (img_manifest.pinned_uri or "")
                        or (exp_im.sha256 or "") != (img_manifest.sha256 or "")
                        or (exp_im.digest or "") != (img_manifest.digest or "")
                        or (exp_im.source.kind, exp_im.image_id, exp_im.user)
                        != (img_manifest.source.kind, img_manifest.image_id, img_manifest.user)
                    ):
                        raise RunSettingError(
                            f"authorized image manifest {img_manifest.pinned_uri or img_manifest.uri!r} "
                            f"drifted from preflight manifest {exp_im.pinned_uri or exp_im.uri!r}"
                        )
                    await _off_loop(functools.partial(ctx.broker.record, ctx, img_grant, purpose="container_image"))
                    backend_verifier = getattr(backend, "_attestation_verifier", None)
                    custom_v = (
                        (lambda _ref: bool(backend_verifier(code_manifest)))
                        if backend_verifier is not None and code_manifest is not None
                        else None
                    )
                    ensured_img = await _off_loop(
                        functools.partial(
                            ImageResolver(
                                docker_bin=getattr(backend, "_docker_bin", None),
                                attestation_verifier=custom_v,
                            ).ensure_image,
                            img_grant,
                            img_manifest,
                            img_lease,
                            catalog=catalog,
                            env=env,
                            secrets_manager=eff_sm,
                            policy=profile,
                            mode=eff_mode,
                            expected_source_commit=(code_manifest.source.commit if code_manifest is not None else None),
                            effective_user=resolved_container_rt.user,
                            effective_attestation=resolved_container_rt.attestation,
                            tenant=org,
                        )
                    )
                    if ensured_img is not None and (
                        (exp_im.pinned_uri and ensured_img.image_pinned_uri != exp_im.pinned_uri)
                        or (exp_im.sha256 and ensured_img.image_yaml_sha256 != exp_im.sha256)
                        or (exp_im.digest or "") != (ensured_img.image_digest or "")
                    ):
                        raise RunSettingError(
                            f"resolved image {ensured_img.image_pinned_uri or ensured_img.image_uri!r} "
                            f"drifted from preflight manifest {exp_im.pinned_uri or exp_im.uri!r}"
                        )
                    run.resolved_image = ensured_img
                finally:
                    if img_lease is not None and eff_sm is not None:
                        eff_sm.revoke(img_lease)
            elif resolved_container_rt.image_manifest is None and not ambient_ok:
                eff_sm = ctx.broker.secrets_manager
                img_grant, _, img_lease = await _off_loop(
                    functools.partial(
                        ctx.broker.authorize_container_image,
                        ctx,
                        resolved_container_rt.resolved_ref,
                        catalog=catalog,
                        env=env,
                        code_uri=(code_manifest.pinned_uri or code_manifest.uri) if code_manifest is not None else None,
                        mode=eff_mode,
                        secrets_manager=eff_sm,
                    )
                )
                try:
                    await _off_loop(functools.partial(ctx.broker.record, ctx, img_grant, purpose="container_image"))
                    run.resolved_image = await _off_loop(
                        functools.partial(
                            ImageResolver(
                                docker_bin=getattr(backend, "_docker_bin", None),
                            ).ensure_image,
                            img_grant,
                            None,
                            img_lease,
                            catalog=catalog,
                            env=env,
                            secrets_manager=eff_sm,
                            policy=profile,
                            mode=eff_mode,
                            raw_image_ref=resolved_container_rt.resolved_ref,
                            effective_user=resolved_container_rt.user,
                            effective_attestation=resolved_container_rt.attestation,
                            tenant=org,
                        )
                    )
                finally:
                    if img_lease is not None and eff_sm is not None:
                        eff_sm.revoke(img_lease)
        if (
            is_code_mode
            and code_mode_runtime_kind == "docker"
            and code_mode_container_rt is not None
            and catalog is not None
        ):
            from .image_resolver import ImageResolver

            eff_sm = ctx.broker.secrets_manager
            cm_auth_target = (
                (code_mode_container_rt.image_manifest.pinned_uri or code_mode_container_rt.image)
                if code_mode_container_rt.image_manifest is not None
                else code_mode_container_rt.image
            )
            img_grant, img_manifest, img_lease = await _off_loop(
                functools.partial(
                    ctx.broker.authorize_container_image,
                    ctx,
                    cm_auth_target,
                    catalog=catalog,
                    env=env,
                    mode=eff_mode,
                    secrets_manager=eff_sm,
                )
            )
            try:
                await _off_loop(functools.partial(ctx.broker.record, ctx, img_grant, purpose="container_image"))
                if not img_grant.granted:
                    raise AccessDenied(img_grant)
                if run.resolved_image is None:
                    run.resolved_image = await _off_loop(
                        functools.partial(
                            ImageResolver().ensure_image,
                            img_grant,
                            img_manifest,
                            img_lease,
                            catalog=catalog,
                            env=env,
                            secrets_manager=eff_sm,
                            policy=profile,
                            mode=eff_mode,
                            effective_user=code_mode_container_rt.user,
                            effective_attestation=code_mode_container_rt.attestation,
                            tenant=org,
                        )
                    )
                    if run.resolved_image is not None:
                        ri_ens = run.resolved_image
                        ens_origin = (
                            code_mode_container_rt.image_manifest.origin
                            if code_mode_container_rt.image_manifest is not None
                            else "own"
                        )
                        ens_src = (
                            code_mode_container_rt.image_manifest.source.kind
                            if code_mode_container_rt.image_manifest is not None
                            else str(getattr(ri_ens, "image_source_kind", "registry") or "registry")
                        )
                        for pol in ctx.broker.effective_profiles():
                            try:
                                pol.check_image(
                                    getattr(ri_ens, "image_pinned_uri", "")
                                    or getattr(ri_ens, "image_uri", "")
                                    or code_mode_container_rt.image,
                                    origin=ens_origin,
                                    source_kind=ens_src,
                                    resolved_ref=None
                                    if ens_src == "local_daemon"
                                    else (
                                        getattr(ri_ens, "image_resolved_ref", "") or code_mode_container_rt.resolved_ref
                                    ),
                                    mode=eff_mode,
                                )
                            except ProveviError as exc:
                                raise RunSettingError(str(exc)) from exc
                else:
                    from .image_resolver import _verify_resolved_image_matches_runtime

                    pol_uri, pol_origin, pol_src, pol_mirrors = _verify_resolved_image_matches_runtime(
                        run.resolved_image,
                        code_mode_container_rt,
                        catalog=catalog,
                        org=org,
                        env=env,
                        mode=eff_mode,
                    )
                    img_m = code_mode_container_rt.image_manifest
                    if img_m is not None and img_m.image_id and run.resolved_image.image_id != img_m.image_id:
                        raise RunSettingError(
                            f"resolved_image image_id ({run.resolved_image.image_id!r}) conflicts with "
                            f"catalog manifest ({img_m.image_id!r})"
                        )
                    for pol in ctx.broker.effective_profiles():
                        try:
                            pol.check_image(
                                pol_uri,
                                origin=pol_origin,
                                source_kind=pol_src,
                                resolved_ref=None
                                if pol_src == "local_daemon"
                                else run.resolved_image.image_resolved_ref,
                                mirrors=pol_mirrors,
                                mode=eff_mode,
                            )
                        except ProveviError as exc:
                            raise RunSettingError(str(exc)) from exc
            finally:
                if img_lease is not None and eff_sm is not None:
                    eff_sm.revoke(img_lease)

        if is_code_mode and code_mode_manifest is not None and code_mode_source_dir is not None:
            from .sandbox_uv import ensure_uv_venv

            run.code_venv_dir = await _off_loop(
                functools.partial(
                    ensure_uv_venv,
                    code_mode_source_dir,
                    lockfile=code_mode_manifest.source.lockfile,
                    expected_lockfile_sha256=code_mode_manifest.source.lockfile_sha256,
                )
            )

        if skill_snapshots:
            _validate_stage_names(skill_snapshots, "skill")
            await _off_loop(stager.stage_skills, ctx, run, skill_snapshots)
        eff_ws_uri = agent.workspace_uri or (code_manifest.workspace_uri if code_manifest is not None else None)
        eff_ws_mode = agent.workspace_mode or (code_manifest.workspace_mode if code_manifest is not None else None)
        eff_ws_patch = (
            agent.workspace_export_patch
            if agent.workspace_export_patch is not None
            else (code_manifest.workspace_export_patch if code_manifest is not None else False)
        )
        if eff_ws_uri is not None:
            if catalog is None:
                raise RunSettingError("workspace_uri requires a catalog")

            def _stage_workspace_from_uri() -> None:
                """Grant, snapshot, and stage ``eff_ws_uri`` into ``/workspace``."""
                ws_grant = ctx.broker.request(ctx, eff_ws_uri, "mounted_snapshot", purpose=f"{agent.name}:workspace")
                ws_snap = ctx.resolver.snapshot(ctx, ws_grant)
                if ws_snap.kind != "folder":
                    raise RunSettingError(f"workspace_uri {eff_ws_uri!r} must be a folder, got {ws_snap.kind!r}")
                with ctx.recorder.step(
                    "input_staged", stager.__class__.__name__, refs=[ws_snap.uri, ws_snap.pinned]
                ) as step:
                    stager.stage_workspace(ctx, run, source=ws_snap.path)
                    step.data.update(
                        name=input_name(eff_ws_uri, None),
                        sha256=ws_snap.digest,
                        kind=ws_snap.kind,
                        agent_path=run.agent_workspace,
                        role="workspace",
                    )
                run.workspace_source_dir = Path(ws_snap.path)

            await _off_loop(_stage_workspace_from_uri)
        elif eff_ws_mode == "writable":
            await _off_loop(stager.stage_workspace, ctx, run, None)

        async def _attach_runtime_inventory(tools_manifest_summary: dict[str, Any] | None) -> None:
            """Collect and attach runtime_inventory.json on RunSpec before backend.run() emits sandbox_started."""
            from .runtime_inventory import (
                build_runtime_inventory,
                code_pkg_inventory_section,
                collect_docker_inventory_facts,
                image_inventory_section,
                inspect_local_runtime_facts,
            )

            supports_cp = bool(getattr(backend, "supports_code_pkg", getattr(backend, "name", None) == "workflow"))
            if runtime == "single_container" and supports_cp:
                docker_bin = getattr(backend, "_docker_bin", None)
                eff_img_id: str | None = None
                eff_user: str | None = None
                eff_uri: str | None = None
                eff_digest: str | None = None
                img_manifest = resolved_container_rt.image_manifest if resolved_container_rt is not None else None
                if run.resolved_image is not None:
                    eff_img_id = getattr(run.resolved_image, "image_id", None) or None
                    eff_user = getattr(run.resolved_image, "user", None) or None
                    eff_uri = (
                        getattr(run.resolved_image, "image_pinned_uri", None)
                        or getattr(run.resolved_image, "image_uri", None)
                        or getattr(run.resolved_image, "image_resolved_ref", None)
                        or None
                    )
                    eff_digest = getattr(run.resolved_image, "image_digest", None) or None
                elif resolved_container_rt is not None:
                    from .image_resolver import _docker_inspect_json

                    eff_user = resolved_container_rt.user
                    eff_uri = resolved_container_rt.resolved_ref
                    eff_digest = resolved_container_rt.digest or None
                    insp = await _off_loop(
                        functools.partial(
                            _docker_inspect_json, docker_bin or "docker", resolved_container_rt.resolved_ref
                        )
                    )
                    if isinstance(insp, dict):
                        cand_id = str(insp.get("Id") or "").strip()
                        if cand_id.startswith("sha256:") and len(cand_id) == 71:
                            eff_img_id = cand_id
                if eff_img_id and eff_img_id.startswith("sha256:") and len(eff_img_id) == 71:
                    facts = await _off_loop(
                        functools.partial(
                            collect_docker_inventory_facts,
                            eff_img_id,
                            user=eff_user,
                            mode=eff_mode,
                            docker_bin=docker_bin,
                        )
                    )
                    inv, inv_sha = build_runtime_inventory(
                        runtime_kind="docker",
                        facts=facts,
                        image=image_inventory_section(
                            uri=eff_uri,
                            digest=eff_digest,
                            image_id=eff_img_id,
                            image_manifest=img_manifest,
                        ),
                        code_pkg=code_pkg_inventory_section(code_manifest),
                        tools_manifest=tools_manifest_summary,
                    )
                    run.runtime_inventory = inv
                    run.runtime_inventory_sha256 = inv_sha
            elif code_manifest is not None and supports_cp:
                from .code_pkg import resolve_local_sandbox
                from .sandbox_uv import ensure_uv_venv

                sb_kind = resolve_local_sandbox(code_manifest, agent.settings, mode=eff_mode) or "none"
                same_cm_venv = (
                    run.code_venv_dir is not None
                    and code_mode_manifest is not None
                    and code_mode_source_dir is not None
                    and code_dir is not None
                    and code_mode_source_dir.resolve() == code_dir.resolve()
                    and code_mode_manifest.source.lockfile == code_manifest.source.lockfile
                    and code_mode_manifest.source.lockfile_sha256 == code_manifest.source.lockfile_sha256
                )
                local_venv: Path | None = run.code_venv_dir if same_cm_venv else None
                if local_venv is None and code_dir is not None and code_manifest.local_uv is not None:
                    venv_cache_override = getattr(backend, "venv_cache_root", None)
                    uv_bin_override = getattr(backend, "uv_bin", None)
                    with contextlib.suppress(Exception):
                        local_venv = await _off_loop(
                            functools.partial(
                                ensure_uv_venv,
                                code_dir,
                                cache_root=venv_cache_override,
                                lockfile=code_manifest.source.lockfile,
                                expected_lockfile_sha256=code_manifest.source.lockfile_sha256,
                                uv_bin=uv_bin_override,
                            )
                        )
                facts = await _off_loop(functools.partial(inspect_local_runtime_facts, venv_dir=local_venv))
                inv, inv_sha = build_runtime_inventory(
                    runtime_kind=sb_kind,
                    facts=facts,
                    image=None,
                    code_pkg=code_pkg_inventory_section(code_manifest),
                    tools_manifest=tools_manifest_summary,
                )
                run.runtime_inventory = inv
                run.runtime_inventory_sha256 = inv_sha
            elif is_code_mode and code_mode_runtime_kind is not None:
                if code_mode_runtime_kind == "docker" and run.resolved_image is not None:
                    cm_img_id = getattr(run.resolved_image, "image_id", None) or None
                    cm_user = getattr(run.resolved_image, "user", None) or None
                    cm_uri = (
                        getattr(run.resolved_image, "image_pinned_uri", None)
                        or getattr(run.resolved_image, "image_uri", None)
                        or getattr(run.resolved_image, "image_resolved_ref", None)
                        or None
                    )
                    cm_digest = getattr(run.resolved_image, "image_digest", None) or None
                    cm_img_man = code_mode_container_rt.image_manifest if code_mode_container_rt is not None else None
                    if cm_img_id and cm_img_id.startswith("sha256:") and len(cm_img_id) == 71:
                        facts = await _off_loop(
                            functools.partial(
                                collect_docker_inventory_facts,
                                cm_img_id,
                                user=cm_user,
                                mode=eff_mode,
                            )
                        )
                        inv, inv_sha = build_runtime_inventory(
                            runtime_kind="docker",
                            facts=facts,
                            image=image_inventory_section(
                                uri=cm_uri,
                                digest=cm_digest,
                                image_id=cm_img_id,
                                image_manifest=cm_img_man,
                            ),
                            code_pkg=None,
                            tools_manifest=tools_manifest_summary,
                        )
                        run.runtime_inventory = inv
                        run.runtime_inventory_sha256 = inv_sha
                else:
                    facts = await _off_loop(functools.partial(inspect_local_runtime_facts, venv_dir=run.code_venv_dir))
                    inv, inv_sha = build_runtime_inventory(
                        runtime_kind=code_mode_runtime_kind,
                        facts=facts,
                        image=None,
                        code_pkg=code_pkg_inventory_section(code_mode_manifest),
                        tools_manifest=tools_manifest_summary,
                    )
                    run.runtime_inventory = inv
                    run.runtime_inventory_sha256 = inv_sha

        tools_manifest_summary: dict[str, Any] | None = None
        if needs_gateway:
            if (agent.mcp_servers or needs_paged) and catalog is None:
                raise RunSettingError("mcp_servers or provcat_ro_prefixes requires a catalog")
            from provcat import read_mcp, validate_mcp_uri

            from .mcp_gateway import (
                DEFAULT_LLM_REQUEST_TIMEOUT,
                BrokerGateway,
                BrokerGatewayServer,
                ProvenanceContext,
            )
            from .provcat_mcp import PROVCAT_RO_BUILTIN_NAME, ProvcatReadOnlyMcp, default_provcat_ro_manifest

            ro_uri = f"mcp://{org}/{domain}/{env}/{PROVCAT_RO_BUILTIN_NAME}"
            seen_mcp_canon: set[str] = set()
            servers_map: dict[str, Any] = {}
            for mcp_uri in agent.mcp_servers:
                canon_folder, _ = validate_mcp_uri(mcp_uri)
                srv_seg = canon_folder.rsplit("/", 1)[-1]
                if needs_paged and srv_seg == PROVCAT_RO_BUILTIN_NAME:
                    raise RunSettingError(
                        f"mcp_servers cannot declare {PROVCAT_RO_BUILTIN_NAME!r} when provcat_ro_prefixes is set"
                    )
                if canon_folder in seen_mcp_canon:
                    raise RunSettingError(f"duplicate MCP server URI {canon_folder!r} in agent.mcp_servers")
                seen_mcp_canon.add(canon_folder)
                # Authorize BEFORE reading mcp.yaml from the catalog (fail-closed pre-read invariant).
                # Use mode="retrieval" here so read-only MCP services pass under db_read_only=True;
                # register_session enforces the manifest's actual read_only vs mutating mode afterwards.
                mcp_grant = await _off_loop(
                    functools.partial(
                        ctx.broker.authorize_mcp,
                        ctx,
                        mcp_uri,
                        mode="retrieval",
                        purpose=f"{agent.name}:mcp_read",
                    )
                )
                if not mcp_grant.granted:
                    await _off_loop(
                        functools.partial(ctx.broker.record, ctx, mcp_grant, purpose=f"{agent.name}:mcp_read")
                    )
                manifest = await _off_loop(functools.partial(read_mcp, catalog, mcp_uri, strict=(eff_mode == "strict")))
                if needs_paged and (
                    manifest.name == PROVCAT_RO_BUILTIN_NAME or manifest.builtin == PROVCAT_RO_BUILTIN_NAME
                ):
                    raise RunSettingError(
                        f"MCP manifest {mcp_uri!r} cannot claim built-in {PROVCAT_RO_BUILTIN_NAME!r} "
                        "when provcat_ro_prefixes is set"
                    )
                servers_map[mcp_uri] = manifest
            gw_exec_id = execution_id or f"run-{ctx.run_id}"
            if len(gw_exec_id) > 64:
                gw_exec_id = f"run-{hashlib.sha256(gw_exec_id.encode('utf-8')).hexdigest()[:24]}"
            builtin_handlers: dict[str, Any] = {}
            if needs_paged:
                if run.paged_dir is None:
                    raise RunSettingError("provcat_ro_prefixes requires a stager that creates paged_dir")
                ro_grant = await _off_loop(
                    functools.partial(
                        ctx.broker.authorize_mcp,
                        ctx,
                        ro_uri,
                        mode="retrieval",
                        purpose=f"{agent.name}:provcat_ro",
                    )
                )
                if not ro_grant.granted:
                    await _off_loop(
                        functools.partial(ctx.broker.record, ctx, ro_grant, purpose=f"{agent.name}:provcat_ro")
                    )
                ro_handler = ProvcatReadOnlyMcp(
                    catalog,
                    paged_dirs={gw_exec_id: run.paged_dir},
                    allowed_uri_prefixes=tuple(agent.provcat_ro_prefixes),
                )
                builtin_handlers[PROVCAT_RO_BUILTIN_NAME] = ro_handler
                servers_map[ro_uri] = default_provcat_ro_manifest()
            gw = BrokerGateway(
                allow_http_loopback=allow_http_loopback,
                builtin_handlers=builtin_handlers,
            )
            prov_ctx = ProvenanceContext(
                parent_run=ctx.run_id,
                experiment_pin=experiment_pin_str,
                app_uri=app_uri,
                project_uri=project_uri,
                profile_pin=profile_pin_str,
            )
            from .effects import current_effect_interpreter

            active_interp = current_effect_interpreter()
            real_exec_id = execution_id or gw_exec_id
            gw_durability_kw: dict[str, Any] = {}
            if active_interp is not None and active_interp.execution_id == real_exec_id:
                gw_durability_kw = {
                    "execution_store": active_interp.store,
                    "store_execution_id": active_interp.execution_id,
                    "attempt_id": active_interp.attempt_id,
                    "fencing_epoch": active_interp.fencing_epoch,
                    "journal": active_interp.journal,
                    "requested_by_principal_id": active_interp.requested_by_principal_id,
                    "requested_by_actor": active_interp.requested_by_actor,
                }
            session = await _off_loop(
                functools.partial(
                    gw.register_session,
                    gw_exec_id,
                    ctx,
                    ctx.broker,
                    servers_map,
                    secrets_manager=ctx.broker.secrets_manager,
                    provenance=prov_ctx,
                    allowed_model_manifests=llm_model_manifests,
                    rlm_default_model=rlm_default_model,
                    enforce_rlm_caps_on_passthrough=is_code_mode,
                    **gw_durability_kw,
                )
            )
            if len(session.servers) < len(servers_map):
                expected_keys = {u.split("?", 1)[0].rstrip("/") for u in servers_map}
                denied_uris = sorted(expected_keys - set(session.servers.keys())) or sorted(expected_keys)
                denied_uri = denied_uris[0]
                raise AccessDenied(
                    Grant(
                        id="mcp-session-denied",
                        uri=denied_uri,
                        mode="api",
                        decision="deny",
                        reason=f"MCP server(s) denied by policy or caller ACL: {', '.join(denied_uris)}",
                        expires_at=None,
                        policy="broker_gateway",
                    )
                )
            tool_index = await _off_loop(functools.partial(gw.snapshot_tools_index, session, query_remote=is_code_mode))
            run.tool_index = tool_index
            run.broker_gateway = gw
            run.broker_session = session
            _, tools_manifest_summary = await _off_loop(
                functools.partial(stager.stage_tools_root, ctx, run, tool_index=tool_index)
            )
            await _attach_runtime_inventory(tools_manifest_summary)
            from .mcp_gateway import _MAX_UNIX_SOCKET_BYTES

            try:
                short_sock_dir = Path(tempfile.mkdtemp(prefix="mc-gw-", dir="/tmp"))
            except OSError:
                short_sock_dir = Path(tempfile.mkdtemp(prefix="mc-gw-"))
            sock_path = short_sock_dir / "broker.sock"
            if len(str(sock_path).encode("utf-8")) > _MAX_UNIX_SOCKET_BYTES:
                raise RunSettingError(
                    f"BrokerGateway socket path exceeds AF_UNIX limit ({_MAX_UNIX_SOCKET_BYTES} bytes): {sock_path}"
                )
            run.broker_socket_path = sock_path
            run.broker_token = session.bearer_token
            run.execution_id = gw_exec_id
            gw_server = BrokerGatewayServer(gw, unix_socket=sock_path, llm_request_timeout=DEFAULT_LLM_REQUEST_TIMEOUT)
            code_session: Any = None
            try:
                await _off_loop(gw_server.start)
                if is_code_mode and code_mode_runtime_kind is not None:
                    from .code_sandbox import CodeSandboxSession

                    cm_img_ref: str | None = None
                    cm_user_str: str | None = None
                    cm_pull: str | None = None
                    if code_mode_runtime_kind == "docker":
                        if run.resolved_image is not None:
                            cm_img_ref = getattr(run.resolved_image, "image_resolved_ref", None) or getattr(
                                run.resolved_image, "image_id", None
                            )
                            cm_user_str = getattr(run.resolved_image, "user", None) or (
                                code_mode_container_rt.user if code_mode_container_rt is not None else None
                            )
                            cm_pull = "never"
                        elif code_mode_container_rt is not None:
                            cm_img_ref = code_mode_container_rt.resolved_ref
                            cm_user_str = code_mode_container_rt.user
                    code_session = CodeSandboxSession(
                        run,
                        runtime_kind=code_mode_runtime_kind,
                        policy=profile,
                        broker_session=session,
                        venv_dir=run.code_venv_dir,
                        image=cm_img_ref,
                        user=cm_user_str,
                        mode=eff_mode,
                        pull_policy=cm_pull,
                    )
                    await code_session.start()
                    run.code_sandbox_session = code_session
                try:
                    outcome.result = await backend.run(ctx, agent, run)
                except RunPausedSignal as ps:
                    paused_signal = ps
            finally:
                if code_session is not None:
                    with contextlib.suppress(Exception):
                        await code_session.close()
                    run.code_sandbox_session = None
                await _in_thread(gw_server.close)
        else:
            await _attach_runtime_inventory(None)
            try:
                outcome.result = await backend.run(ctx, agent, run)
            except RunPausedSignal as ps:
                paused_signal = ps
        if ctx.telemetry is not None:
            await _off_loop(ctx.telemetry.end)  # the full scan; a strict run with a problem fails here
        await _off_loop(stager.verify_inputs, ctx, run)
        if eff_ws_patch and run.workspace_dir is not None:
            await _off_loop(
                functools.partial(
                    generate_workspace_patch,
                    run.workspace_dir,
                    output_dir=run.output_dir,
                    baseline_dir=run.workspace_source_dir,
                )
            )
        outcome.artifacts = await _off_loop(Outputter().collect, ctx, run)
    except BaseException as e:  # the run failed; its evidence says why
        paused_signal = None
        error = e
        if ctx.telemetry is not None and isinstance(e, Exception):
            # The end scan still runs, but the run keeps its own error. A cancel waits for it.
            ended, cancelled = await _in_thread(functools.partial(ctx.telemetry.end, fail=False))
            if (end_error := ended.exception()) is not None:
                try:
                    warnings.warn(f"provrun: telemetry: the end check failed: {end_error}", stacklevel=2)
                except Exception:
                    pass
        if run is not None and outcome.artifacts is None:
            # Record what a failed run left in output/, so the bundle holds no file the evidence lacks.
            # A cancel here waits too, and is passed on once the run is sealed.
            collected, cancelled_collecting = await _in_thread(Outputter().collect, ctx, run)
            cancelled = cancelled or cancelled_collecting
            if not collected.exception():
                outcome.artifacts = collected.result()
    finally:
        if gw is not None and gw_exec_id is not None:
            try:
                gw.unregister_session(gw_exec_id)
            except Exception:
                pass
        if ro_handler is not None and gw_exec_id is not None:
            try:
                ro_handler.unbind_paged_dir(gw_exec_id)
            except Exception:
                pass
        if short_sock_dir is not None:
            shutil.rmtree(short_sock_dir, ignore_errors=True)
    if paused_signal is not None:
        sealed, cancelled_sealing = await _in_thread(
            functools.partial(ctx.finish, None, status="paused", pause_data=paused_signal.pause_data)
        )
    else:
        sealed, cancelled_sealing = await _in_thread(ctx.finish, error)
    outcome.bundle = sealed.result()
    outcome.status = ctx.status
    outcome.error = error
    if cancelled or cancelled_sealing:
        # The run is sealed with its own error, or none; the cancel goes on to the caller.
        raise asyncio.CancelledError
    return outcome, error


async def run_file(
    rf: RunFile,  # The run file, as RunFile.load returns it
    *,
    catalog: Catalog,  # The catalog, as run_agent takes it
    runs_root: Path | None = None,  # The folder that holds run folders; None is provevi's default runs root
    mode: str | None = None,  # The evidence mode, "strict" or "lenient"; None is lenient in dev and strict elsewhere
    bundle_scheme: str | Literal[False] | None = None,  # Overrides run file; False skips catalog bundle
    **parts: Any,  # To run_agent: broker, resolver, stager, backend, store, policy, feed, parent_run or experiment
) -> RunOutcome:  # The outcome, as run_agent gives it
    """Run a checked run file through run_agent.

    The other keyword arguments, ``**parts``, go to run_agent, including broker,
    resolver, stager, backend, store, policy, feed, parent_run and
    experiment. run_agent gets the run file's settings, telemetry section and experiment;
    an experiment argument takes the place of the run file's. Without store,
    the run file's store setting opens one, and without that the file store
    is used. run_agent's errors are raised as it raises them."""
    s = rf.settings
    if parts.get("store") is None and s.store is not None:
        from provevi import open_store

        parts["store"] = open_store(s.store)
    scheme = s.bundle_scheme if bundle_scheme is None else (None if bundle_scheme is False else bundle_scheme)
    return await run_agent(
        rf.agent,
        catalog=catalog,
        org=s.org,
        domain=s.domain,
        env=s.env,
        actor=s.actor,
        allow=list(s.allow),
        runs_root=runs_root,
        mode=mode,
        bundle_scheme=scheme,
        telemetry=rf.telemetry,
        experiment=parts.pop("experiment", rf.experiment),
        app=parts.pop("app", rf.app),
        project=parts.pop("project", rf.project),
        profile_pin=parts.pop("profile_pin", None) or s.profile_pin,
        **parts,
    )


def run_file_sync(
    rf: RunFile,  # The run file, as RunFile.load returns it
    **kw: Any,  # The keyword arguments of run_file, such as catalog
) -> RunOutcome:  # The outcome, as run_file gives it
    """Run a checked run file, for a caller with no event loop running.

    The keyword arguments, ``**kw``, are those of run_file, such as catalog."""
    return asyncio.run(run_file(rf, **kw))
