"""provr: run an agent spec, manage manifests, lint/visualize sweeps, judge runs and verify evidence.

- `provr run RUNFILE` runs the agent in a run file and prints the run ID.
- `provr sweep SWEEPFILE` runs a setups x questions DAG sweep.
- `provr lint SWEEPFILE` validates a sweep file's YAML, DAG and optional catalog references.
- `provr dag SWEEPFILE` renders a sweep's question dependency graph as Mermaid, text or JSON.
- `provr rerun-spec RUN` reconstructs a runnable `run.yaml` from a recorded run.
- `provr waits list|show|answer` inspects and resolves HITL waits locally or against a `provui` server.
- `provr steer EXEC_ID [MESSAGE]` lists or enqueues durable steering messages for an execution.
- `provr attach EXEC_ID` tails semantic execution events and live wait notices.
- `provr model list|show|write` inspects and publishes cataloged `model://` manifests.
- `provr agent list|show|write` inspects and publishes cataloged `agent://` manifests.
- `provr images list|show|register|import|refresh|uri` manages cataloged `image://` container manifests.
- `provr judge [RUN ...]` scores completed runs with code, rubric, reference, agentic or Elo judges.
- `provr show RUN` prints the events of a run.
- `provr verify RUN` checks the hash chain, the payloads and the outputs.

RUN is a run ID under the runs root, or the path of a run folder. A run file
has a ``run`` section, with org, domain, env and actor, and an ``agent``
section; docs/provrun.md shows one.
"""

from __future__ import annotations

import argparse
import importlib.util
import inspect
import json
import os
import re
import sys
from dataclasses import replace
from pathlib import Path
from typing import Any

import provevi
import provevi.cli
import yaml
from provcat import Catalog, NotFound, ProvcatError
from provevi.cli import add_verify_arguments, verify_command
from provevi.telemetry import load_yaml

from .context import default_runs_root, evidence_mode
from .errors import ProvrunError, RunFileError, RunSettingError
from .orchestrator import EXECUTION_KINDS

__all__ = ["main"]

_NODE_HASH_SUFFIX_RE = re.compile(r"-[0-9a-f]{8}$")
_NORM_TOKEN_RE = re.compile(r"[^a-z0-9]+")


def _resolve_store_uri(explicit: str | None, fallback: str | None = None) -> str | None:
    """Resolve evidence store URI from CLI flag, manifest setting, or PROVEVI_STORE."""
    for candidate in (explicit, fallback, os.environ.get("PROVEVI_STORE")):
        if isinstance(candidate, str) and candidate.strip():
            return candidate.strip()
    return None


def _dry_run_preflight(
    rf: Any,
    *,
    catalog: Catalog,
    store: Any,
    store_uri: str | None,
    mode: str | None,
    bundle_scheme: str | None,
    app: str | None,
    project: str | None,
    profile_pin: str | None,
    code_dir: str | None = None,
    runtime: str | None = None,
    surface: str | None = None,
    external_facing: bool = False,
    container_image: str | None = None,
) -> dict[str, Any]:
    """Validate RunFile and resolve model, code+pkg, prompt, input, skill, project, experiment and profile pins."""
    from provevi import ProveviError, read_experiment

    from .backends import load_backend
    from .code_pkg import read_code_pkg, resolve_code_pkg_uri
    from .docker_orchestrator import _validate_network_mode
    from .models import ModelResolver
    from .runner import (
        _normalize_runtime_name,
        _parse_settings_runtime,
        _resolve_project_and_app,
        _select_code_runtime,
        input_name,
        preflight_isolated_run,
    )

    s = rf.settings
    eff_mode = evidence_mode(s.env, mode)
    try:
        load_backend(rf.agent.backend)
    except ValueError as exc:
        raise RunSettingError(str(exc)) from exc

    for inp in rf.agent.inputs:
        if inp.mode == "pinned_read":
            raise RunSettingError(f"the input {inp.uri} asks for pinned_read, which is only for provrun's own reads")

    code_pkg_uri = resolve_code_pkg_uri(
        rf.agent.backend,
        rf.agent.model,
        rf.agent.settings,
        has_code_dir=(code_dir is not None),
    )
    if code_dir is not None and eff_mode == "strict":
        raise RunSettingError("dirty local code (--code-dir) is forbidden in strict mode")

    mres = ModelResolver()
    model_manifest = None
    code_manifest = None
    eff_runtime = _normalize_runtime_name(runtime)
    settings_rt = _parse_settings_runtime(rf.agent.settings)
    raw_net_mode = rf.agent.settings.get("network_mode", "none")
    if not isinstance(raw_net_mode, str) or not raw_net_mode.strip():
        raise RunSettingError(f"agent.settings['network_mode'] must be a non-empty string, got {raw_net_mode!r}")
    _validate_network_mode(raw_net_mode)
    if code_pkg_uri is not None:
        from .code_pkg import resolve_container_runtime

        code_manifest = read_code_pkg(catalog, code_pkg_uri, mode=eff_mode)
        eff_runtime = _select_code_runtime(
            code_manifest, rf.agent.settings, explicit_runtime=eff_runtime, mode=eff_mode
        )
        eff_ct_dry = (
            resolve_container_runtime(
                code_manifest,
                catalog=catalog,
                mode=eff_mode,
                image_override=container_image,
            )
            if eff_runtime == "single_container" and code_manifest.container is not None
            else None
        )
        if container_image is not None and eff_ct_dry is None:
            raise RunSettingError("--container-image can only be used with single_container runs")
        if eff_runtime == "single_container" and eff_mode == "strict":
            assert eff_ct_dry is not None
            if not eff_ct_dry.digest:
                raise RunSettingError(
                    "strict mode requires a SHA-256 digest-pinned container image (@sha256:...); "
                    f"got {eff_ct_dry.resolved_ref!r}"
                )
    elif code_dir is not None:
        eff_ct_dry = None
        cdir_yaml = Path(code_dir).expanduser().resolve() / "code.yaml"
        if not cdir_yaml.is_file():
            raise RunSettingError(f"--code-dir {code_dir!r} does not contain a code.yaml manifest")
        import hashlib

        import yaml as _yaml

        from .code_pkg import parse_code_manifest, resolve_container_runtime

        try:
            raw_cbytes = cdir_yaml.read_bytes()
            raw_cdoc = load_yaml(raw_cbytes.decode("utf-8"))
        except (OSError, UnicodeDecodeError, _yaml.YAMLError, ValueError) as exc:
            raise RunSettingError(f"invalid code.yaml in {cdir_yaml.parent}: {exc}") from exc
        code_manifest = parse_code_manifest(
            raw_cdoc,
            sha256=hashlib.sha256(raw_cbytes).hexdigest(),
        )
        eff_runtime = _select_code_runtime(
            code_manifest, rf.agent.settings, explicit_runtime=eff_runtime, mode=eff_mode
        )
        if eff_runtime == "single_container" and code_manifest.container is not None:
            eff_ct_dry = resolve_container_runtime(
                code_manifest,
                catalog=catalog,
                mode=eff_mode,
                image_override=container_image,
            )
        if container_image is not None and eff_ct_dry is None:
            raise RunSettingError("--container-image can only be used with single_container runs")
    else:
        eff_ct_dry = None
        if container_image is not None:
            raise RunSettingError("--container-image requires a code+pkg:// manifest or --code-dir")
        if eff_runtime == "single_container" or settings_rt == "single_container":
            raise RunSettingError("runtime='single_container' requires a code+pkg:// manifest or --code-dir")
        model_manifest = mres.resolve_model(catalog, rf.agent.model, env=s.env, mode=eff_mode, backend=rf.agent.backend)
    instructions_pinned: str | None = None
    if rf.agent.instructions.startswith("prompt://"):
        _, instructions_pinned = mres.resolve_prompt(catalog, rf.agent.instructions, mode=eff_mode)
    prompt_pinned: str | None = None
    if rf.agent.prompt.startswith("prompt://"):
        _, prompt_pinned = mres.resolve_prompt(catalog, rf.agent.prompt, mode=eff_mode)

    fs = catalog.fs(register=False)
    resolved_inputs: list[dict[str, str]] = []
    for inp in rf.agent.inputs:
        catalog.stat(inp.uri)
        pinned_inp = fs.pin(inp.uri)
        resolved_inputs.append(
            {
                "uri": inp.uri,
                "name": input_name(inp.uri, inp.name),
                "pinned": pinned_inp,
            }
        )

    resolved_skills: list[dict[str, str]] = []
    for sk in rf.agent.skills:
        catalog.stat(sk)
        resolved_skills.append({"uri": sk, "pinned": fs.pin(sk)})

    eff_project = project if project is not None else rf.project
    eff_app = app if app is not None else rf.app
    project_record, app_record, app_instance_uri = _resolve_project_and_app(catalog, eff_project, eff_app)

    eff_exp = rf.experiment
    if eff_exp is None:
        if app_record is not None and app_record.app.default_experiment is not None:
            eff_exp = app_record.app.default_experiment
        elif project_record is not None and project_record.project.default_experiment is not None:
            eff_exp = project_record.project.default_experiment
        elif project_record is not None:
            raise RunSettingError(
                f"project {project_record.uri} has no default_experiment; "
                "pass experiment or configure default_experiment on the project or app"
            )
        elif catalog.resolver.handles("experiment"):
            from provevi import read_project as _read_proj

            default_proj_uri = f"project://{s.org}/{s.domain}/{s.env}/default"
            default_exp_uri = f"experiment://{s.org}/{s.domain}/{s.env}/default/default"
            try:
                default_proj_rec = _read_proj(catalog, default_proj_uri)
            except (ProveviError, ProvcatError):
                default_proj_rec = None
            if default_proj_rec is not None:
                project_record = default_proj_rec
                eff_exp = default_proj_rec.project.default_experiment or default_exp_uri
            else:
                eff_exp = default_exp_uri
    exp_pin: str | None = None
    exp_sha256: str | None = None
    if eff_exp is not None:
        try:
            pinned_exp = read_experiment(catalog, eff_exp)
        except (ProveviError, ProvcatError, OSError) as exc:
            raise RunSettingError(f"cannot pin the experiment {eff_exp}: {exc}") from exc
        exp_owner = pinned_exp.experiment.project
        if project_record is not None and exp_owner is not None and exp_owner != project_record.uri:
            raise RunSettingError(f"experiment {eff_exp} belongs to project {exp_owner}, not {project_record.uri}")
        exp_pin = pinned_exp.pin
        exp_sha256 = pinned_exp.sha256

    eff_profile = profile_pin or s.profile_pin
    resolved_profile_pin: str | None = eff_profile
    if eff_profile is not None:
        if not eff_profile.startswith("profile://"):
            raise RunSettingError(f"profile_pin must start with profile://; got {eff_profile!r}")
        try:
            resolved_profile_pin = fs.pin(eff_profile)
        except (ProvcatError, FileNotFoundError) as exc:
            raise RunSettingError(f"cannot pin profile {eff_profile!r}: {exc}") from exc

    pf_res = preflight_isolated_run(
        catalog,
        rf,
        mode=mode,
        bundle_scheme=bundle_scheme,
        project=project,
        app=app,
        profile_pin=resolved_profile_pin,
        code_dir=code_dir,
        runtime=runtime,
        surface=surface,
        external_facing=external_facing,
        lease_model_credentials=False,
        container_image=container_image,
    )
    if pf_res.profile_pin is not None:
        resolved_profile_pin = pf_res.profile_pin
    if pf_res.runtime is not None:
        eff_runtime = pf_res.runtime

    eff_bundle = bundle_scheme if bundle_scheme is not None else s.bundle_scheme
    return {
        "dry_run": True,
        "ok": True,
        "run": {
            "org": s.org,
            "domain": s.domain,
            "env": s.env,
            "actor": s.actor,
            "mode": eff_mode,
            "store": store_uri,
            "bundle_scheme": eff_bundle,
            "project": project_record.uri if project_record and project_record.uri.startswith("project://") else None,
            "app": app_instance_uri
            or (project_record.uri if project_record and project_record.uri.startswith("app://") else None),
            "experiment": eff_exp,
            "experiment_pin": exp_pin,
            "experiment_sha256": exp_sha256,
            "profile_pin": resolved_profile_pin,
            "surface": surface,
            "external_facing": external_facing,
            "network_mode": pf_res.network_mode,
        },
        "agent": {
            "name": rf.agent.name,
            "backend": rf.agent.backend,
            "model": rf.agent.model,
            "model_pinned": model_manifest.pinned_uri if model_manifest is not None else None,
            "model_backend_id": (
                model_manifest.backend_model_id(rf.agent.backend) if model_manifest is not None else rf.agent.model
            ),
            "code_uri": code_manifest.uri if code_manifest is not None else None,
            "code_pin": code_manifest.pinned_uri if code_manifest is not None else None,
            "code_sha256": code_manifest.sha256 if code_manifest is not None else None,
            "code_dirty": code_dir is not None,
            "runtime": eff_runtime,
            "container_image": eff_ct_dry.resolved_ref if eff_ct_dry is not None else None,
            "image_uri": (
                (eff_ct_dry.image_manifest.pinned_uri or eff_ct_dry.image_manifest.uri)
                if eff_ct_dry is not None and eff_ct_dry.image_manifest is not None
                else None
            ),
            "image_digest": (eff_ct_dry.digest or None) if eff_ct_dry is not None else None,
            "prompt_pinned": prompt_pinned,
            "instructions_pinned": instructions_pinned,
            "inputs": resolved_inputs,
            "skills": resolved_skills,
            "tools": list(rf.agent.tools),
            "mcp_servers": list(rf.agent.mcp_servers),
            "provcat_ro_prefixes": list(rf.agent.provcat_ro_prefixes),
            "llm_models": list(rf.agent.llm_models),
            "otel_ingest": bool(rf.agent.otel_ingest),
        },
    }


def _open_cli_orchestrator(
    executions_db: str | None,
    store_uri: str | None,
    runs_root: str | Path | None,
    *,
    create: bool = True,
    with_evidence: bool = False,
) -> Any:
    """Open a LocalProcessOrchestrator backed by the resolved sibling executions.db."""
    from .context import default_runs_root
    from .orchestrator import LocalProcessOrchestrator, SqliteExecutionStore, default_executions_db

    env_explicit = (os.environ.get("PROVEVI_EXECUTIONS_DB") or "").strip()
    if executions_db:
        db_path = Path(executions_db).expanduser().resolve()
    elif env_explicit:
        db_path = Path(env_explicit).expanduser().resolve()
    elif store_uri and store_uri.startswith("sqlite:///"):
        db_path = default_executions_db(store_uri)
    elif runs_root:
        db_path = Path(runs_root).expanduser().resolve() / "executions.db"
    else:
        db_path = default_executions_db()
    ev_store: Any = None
    resolved_runs = Path(runs_root).expanduser().resolve() if runs_root else None
    if with_evidence:
        from provevi import SqliteStore as _ProveviSqliteStore, check_store_uri, open_store

        if store_uri:
            check_store_uri(store_uri)
            sqlite_missing = store_uri.startswith("sqlite:///") and not Path(store_uri[10:]).expanduser().is_file()
            if not sqlite_missing:
                ev_store = open_store(store_uri, resolved_runs, create=False)
        if resolved_runs is None and not isinstance(ev_store, _ProveviSqliteStore):
            resolved_runs = default_runs_root()
    return LocalProcessOrchestrator(
        SqliteExecutionStore(db_path, create=create),
        evidence_store=ev_store,
        runs_root=resolved_runs,
    )


def _run_file_to_payload_dict(rf: Any) -> dict[str, Any]:
    """Serialize a RunFile back into a clean mapping for isolated subprocess execution."""
    doc: dict[str, Any] = {
        "run": {
            "org": rf.settings.org,
            "domain": rf.settings.domain,
            "env": rf.settings.env,
            "actor": rf.settings.actor,
            **({"allow": list(rf.settings.allow)} if rf.settings.allow else {}),
            **({"bundle_scheme": rf.settings.bundle_scheme} if rf.settings.bundle_scheme else {}),
            **({"store": rf.settings.store} if rf.settings.store else {}),
            **({"profile_pin": rf.settings.profile_pin} if rf.settings.profile_pin else {}),
        },
        "agent": {
            "name": rf.agent.name,
            "backend": rf.agent.backend,
            "model": rf.agent.model,
            "prompt": rf.agent.prompt,
            "instructions": rf.agent.instructions,
            "inputs": [
                {
                    "uri": i.uri,
                    **({"name": i.name} if i.name else {}),
                    **({"mode": i.mode} if i.mode != "mounted_snapshot" else {}),
                }
                for i in rf.agent.inputs
            ],
            "skills": list(rf.agent.skills),
            "tools": list(rf.agent.tools),
            **({"mcp_servers": list(rf.agent.mcp_servers)} if rf.agent.mcp_servers else {}),
            **({"provcat_ro_prefixes": list(rf.agent.provcat_ro_prefixes)} if rf.agent.provcat_ro_prefixes else {}),
            **({"llm_models": list(rf.agent.llm_models)} if rf.agent.llm_models else {}),
            **({"otel_ingest": True} if rf.agent.otel_ingest else {}),
            **({"workspace_uri": rf.agent.workspace_uri} if rf.agent.workspace_uri else {}),
            **({"workspace_mode": rf.agent.workspace_mode} if rf.agent.workspace_mode else {}),
            **(
                {"workspace_export_patch": rf.agent.workspace_export_patch}
                if rf.agent.workspace_export_patch is not None
                else {}
            ),
            **({"tool_mode": rf.agent.tool_mode} if rf.agent.tool_mode != "direct" else {}),
            **({"code_runtime_image": rf.agent.code_runtime_image} if rf.agent.code_runtime_image else {}),
            **({"code_pkg_uri": rf.agent.code_pkg_uri} if rf.agent.code_pkg_uri else {}),
            **({"rlm_default_model": rf.agent.rlm_default_model} if rf.agent.rlm_default_model else {}),
            **({"direct_mcp_tools": list(rf.agent.direct_mcp_tools)} if rf.agent.direct_mcp_tools else {}),
            "settings": dict(rf.agent.settings),
            "limits": dict(rf.agent.limits),
            "stream": rf.agent.stream,
            **({"output_schema": rf.agent.output_schema} if rf.agent.output_schema is not None else {}),
        },
    }
    if rf.telemetry is not None:
        doc["telemetry"] = rf.telemetry
    if rf.experiment is not None:
        doc["experiment"] = rf.experiment
    if rf.app is not None:
        doc["app"] = rf.app
    if rf.project is not None:
        doc["project"] = rf.project
    return doc


def cmd_run(args) -> int:
    """Execute the provr run subcommand through LocalProcessOrchestrator and print JSON."""
    import asyncio

    from .code_pkg import read_code_pkg, resolve_code_pkg_uri
    from .docker_orchestrator import LocalDockerOrchestrator, _validate_network_mode
    from .orchestrator import DagNodePlan, ExecutionPlan, RuntimeConfig
    from .runner import _normalize_runtime_name, _parse_settings_runtime, _select_code_runtime, run_file
    from .spec import RunFile

    rf = RunFile.load(args.runfile)
    if args.mock_response is not None:
        rf = replace(rf, agent=replace(rf.agent, settings={**rf.agent.settings, "mock_response": args.mock_response}))
    node_cache_arg = getattr(args, "node_cache", None)
    if node_cache_arg is not None:
        from provcat import NodeBlobCache

        catalog = Catalog.open(args.config, tenant=args.tenant, cache=NodeBlobCache(Path(node_cache_arg)))
    else:
        catalog = Catalog.open(args.config, tenant=args.tenant)
    store_uri = _resolve_store_uri(args.store, rf.settings.store)
    eff_runtime = _normalize_runtime_name(getattr(args, "runtime", None))
    eff_surface = getattr(args, "surface", None)
    eff_container_image = getattr(args, "container_image", None)
    allow_loopback_mcp = bool(getattr(args, "allow_loopback_mcp", False))

    if args.dry_run:
        store = None
        if store_uri:
            provevi.check_store_uri(store_uri)
            if store_uri.startswith("sqlite:///"):
                db_path = Path(store_uri.removeprefix("sqlite:///")).expanduser().resolve()
                if db_path.is_file():
                    store = provevi.open_store(store_uri, create=False)
            else:
                store = provevi.open_store(store_uri, create=False)
        summary = _dry_run_preflight(
            rf,
            catalog=catalog,
            store=store,
            store_uri=store_uri,
            mode=args.mode,
            bundle_scheme=args.bundle_scheme,
            app=args.app,
            project=args.project,
            profile_pin=args.profile_pin,
            code_dir=args.code_dir,
            runtime=eff_runtime,
            surface=eff_surface,
            external_facing=bool(getattr(args, "external_facing", False)),
            container_image=eff_container_image,
        )
        print(json.dumps(summary, indent=2))
        return 0

    proc_orch = _open_cli_orchestrator(args.executions_db, store_uri, args.runs)
    node = DagNodePlan(
        node_id="single",
        setup_name=rf.agent.name,
        question_id="single",
        inputs=tuple(i.uri for i in rf.agent.inputs),
    )

    from .runner import _agent_uses_offline_mock, _valid_session_id

    eff_session_id = getattr(args, "session_id", None)
    if eff_session_id is not None and not _valid_session_id(eff_session_id):
        raise RunSettingError(f"--session-id {eff_session_id!r} must match [A-Za-z0-9][A-Za-z0-9._:-]{{0,127}}")
    tools_dir_arg = getattr(args, "tools_dir", None)
    resolved_tools_dir: str | None = None
    if tools_dir_arg is not None:
        td_path = Path(tools_dir_arg).expanduser().resolve()
        if not td_path.is_dir():
            raise RunSettingError(f"--tools-dir must be an existing directory: {tools_dir_arg}")
        resolved_tools_dir = str(td_path)
    has_run_governance = bool(args.profile_pin or rf.settings.profile_pin or args.app or rf.app)
    if args.isolated:
        from .cli_images import _resolve_code_manifest_for_host, materialize_host_image
        from .runner import preflight_isolated_run

        eff_external_facing = bool(getattr(args, "external_facing", False))
        pf = preflight_isolated_run(
            catalog,
            rf,
            mode=args.mode,
            bundle_scheme=args.bundle_scheme,
            project=args.project,
            app=args.app,
            profile_pin=args.profile_pin,
            code_dir=args.code_dir,
            runtime=eff_runtime,
            surface=eff_surface,
            external_facing=eff_external_facing,
            container_image=eff_container_image,
        )
        iso_resolved_image_doc: dict[str, Any] | None = None
        if pf.runtime == "single_container" and (pf.image_uri or pf.image):
            eff_iso_mode = evidence_mode(rf.settings.env, args.mode)
            iso_cm = _resolve_code_manifest_for_host(
                catalog,
                backend=rf.agent.backend,
                model=rf.agent.model,
                settings=dict(rf.agent.settings),
                code_dir=args.code_dir,
                mode=eff_iso_mode,
            )
            iso_resolved_image_doc = materialize_host_image(
                catalog,
                pf.image_uri or pf.image or "",
                org=rf.settings.org,
                domain=rf.settings.domain,
                env=rf.settings.env,
                actor=rf.settings.actor,
                mode=eff_iso_mode,
                profile=pf.profile,
                code_manifest=iso_cm,
                allow=rf.settings.allow,
            ).to_dict()
        iso_payload: dict[str, Any] = {
            "run_file": _run_file_to_payload_dict(rf),
            "catalog_config": str(args.config) if args.config is not None else None,
            "tenant": args.tenant,
            "node_cache": str(node_cache_arg) if node_cache_arg is not None else None,
            "evidence_store": store_uri,
            "runs_root": str(args.runs) if args.runs is not None else None,
            "mode": args.mode,
            "bundle_scheme": args.bundle_scheme,
            "policy": str(args.policy) if args.policy is not None else None,
            "app": args.app,
            "project": args.project,
            "profile_pin": args.profile_pin,
            "parent_run": args.parent_run,
            "session_id": eff_session_id,
            "code_dir": str(args.code_dir) if args.code_dir is not None else None,
            "runtime": eff_runtime,
            "surface": eff_surface,
            "external_facing": eff_external_facing,
            "allow_http_loopback": allow_loopback_mcp,
            "tools_dir": resolved_tools_dir,
        }
        if eff_container_image is not None:
            iso_payload["container_image"] = eff_container_image
        if iso_resolved_image_doc is not None:
            iso_payload["resolved_image"] = iso_resolved_image_doc
        plan = ExecutionPlan(
            kind="single_run",
            run_settings=rf.settings,
            nodes=(node,),
            profile=pf.profile,
            runtime_config=RuntimeConfig(
                topology="subprocess",
                image=pf.image,
                network_mode=pf.network_mode,
                credential_refs=pf.credential_refs,
            ),
            requested_by=rf.settings.actor,
            payload=iso_payload,
        )

        async def _run_sub() -> Any:
            """Submit and wait on an isolated single_run subprocess."""
            handle = await proc_orch.submit(plan)
            return await proc_orch.wait(handle)

        exec_out = asyncio.run(_run_sub())
        if exec_out.result is None:
            print(f"provr: {exec_out.error or 'isolated execution failed'}", file=sys.stderr)
            return int(exec_out.handle.metadata.get("exit_code") or 1)
        print(json.dumps(exec_out.result, indent=2))
        return 0 if exec_out.handle.status == "completed" else 1

    eff_mode = evidence_mode(rf.settings.env, args.mode)
    code_pkg_uri = resolve_code_pkg_uri(
        rf.agent.backend,
        rf.agent.model,
        rf.agent.settings,
        has_code_dir=(args.code_dir is not None),
    )
    settings_rt = _parse_settings_runtime(rf.agent.settings)
    resolved_rt = eff_runtime
    plan_image: str | None = None
    resolved_cm: Any = None
    if code_pkg_uri is not None:
        resolved_cm = read_code_pkg(catalog, code_pkg_uri, mode=eff_mode)
        resolved_rt = _select_code_runtime(resolved_cm, rf.agent.settings, explicit_runtime=eff_runtime, mode=eff_mode)
        if resolved_rt == "single_container" and resolved_cm.container is not None:
            plan_image = eff_container_image if eff_container_image is not None else resolved_cm.container.image
        elif eff_container_image is not None:
            raise RunSettingError("--container-image can only be used with single_container runs")
    elif args.code_dir is not None:
        cdir_yaml = Path(args.code_dir).expanduser().resolve() / "code.yaml"
        if not cdir_yaml.is_file():
            raise RunSettingError(f"--code-dir {args.code_dir!r} does not contain a code.yaml manifest")
        import yaml as _yaml

        from .code_pkg import parse_code_manifest

        try:
            raw_cdoc = load_yaml(cdir_yaml.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, _yaml.YAMLError, ValueError) as exc:
            raise RunSettingError(f"invalid code.yaml in {cdir_yaml.parent}: {exc}") from exc
        resolved_cm = parse_code_manifest(raw_cdoc)
        resolved_rt = _select_code_runtime(resolved_cm, rf.agent.settings, explicit_runtime=eff_runtime, mode=eff_mode)
        if resolved_rt == "single_container" and resolved_cm.container is not None:
            plan_image = eff_container_image if eff_container_image is not None else resolved_cm.container.image
        if eff_container_image is not None and plan_image is None:
            raise RunSettingError("--container-image can only be used with single_container runs")
    else:
        if eff_container_image is not None:
            raise RunSettingError("--container-image requires a code+pkg:// manifest or --code-dir")
        if eff_runtime is not None and settings_rt is not None and eff_runtime != settings_rt:
            raise RunSettingError(
                f"explicit --runtime {eff_runtime!r} conflicts with agent.settings['runtime'] {settings_rt!r}"
            )
        if eff_runtime == "single_container" or settings_rt == "single_container":
            raise RunSettingError("runtime='single_container' requires a code+pkg:// manifest or --code-dir")

    use_docker_orch = resolved_rt == "single_container" or settings_rt == "single_container"
    plan_profile: Any = None
    if use_docker_orch and has_run_governance:
        from provevi import compile_profile_policy, read_profile_chain

        from .runner import _resolve_project_and_app, validate_app_runtime

        eff_pp = args.profile_pin or rf.settings.profile_pin
        eff_app_uri = args.app or rf.app
        eff_proj_uri = args.project or rf.project
        if eff_app_uri is not None:
            proj_rec, app_rec, _ = _resolve_project_and_app(catalog, eff_proj_uri, eff_app_uri)
            if app_rec is not None:
                eff_pp = validate_app_runtime(
                    app_rec,
                    env=rf.settings.env,
                    mode=args.mode,
                    experiment=rf.experiment,
                    project_default_experiment=(proj_rec.project.default_experiment if proj_rec is not None else None),
                    profile_pin=eff_pp,
                    surface=eff_surface,
                )
        if eff_pp is not None:
            plan_profile = compile_profile_policy(read_profile_chain(catalog, eff_pp), profile_pin=eff_pp)

    store = provevi.open_store(store_uri) if store_uri else None
    extra: dict[str, Any] = {}
    if args.app:
        extra["app"] = args.app
    if args.project:
        extra["project"] = args.project
    if args.profile_pin:
        extra["profile_pin"] = args.profile_pin
    if args.code_dir is not None:
        extra["code_dir"] = str(args.code_dir)
    if eff_runtime is not None:
        extra["runtime"] = eff_runtime
    if eff_container_image is not None:
        extra["container_image"] = eff_container_image
    if eff_surface is not None:
        extra["surface"] = eff_surface
    if getattr(args, "external_facing", False):
        extra["external_facing"] = True
    if getattr(args, "session_id", None) is not None:
        extra["session_id"] = args.session_id
    if allow_loopback_mcp:
        extra["allow_http_loopback"] = True
    if resolved_tools_dir is not None:
        from .backends import backend_supports, load_backend

        if backend_supports(rf.agent.backend, "accepts_tool_registry"):
            from .tools import ToolRegistry

            extra["backend"] = load_backend(rf.agent.backend, registry=ToolRegistry([Path(resolved_tools_dir)]))
    need_run_sm = (
        has_run_governance
        or use_docker_orch
        or bool(rf.agent.mcp_servers)
        or bool(rf.agent.provcat_ro_prefixes)
        or bool(rf.agent.llm_models)
        or rf.agent.tool_mode != "direct"
        or rf.agent.code_runtime_image is not None
        or rf.agent.code_pkg_uri is not None
        or rf.agent.rlm_default_model is not None
        or bool(resolved_cm is not None and resolved_cm.llm_models)
        or (not _agent_uses_offline_mock(rf.agent) and rf.agent.model.startswith("model://"))
    )
    if need_run_sm:
        from .secrets import default_secrets_manager

        extra["secrets_manager"] = default_secrets_manager()
    orch: Any = (
        LocalDockerOrchestrator(proc_orch.store, catalog=catalog, secrets_manager=extra.get("secrets_manager"))
        if use_docker_orch
        else proc_orch
    )
    plan_topology = "single_container" if use_docker_orch else "in_process"
    raw_net = rf.agent.settings.get("network_mode", "none")
    if not isinstance(raw_net, str) or not raw_net.strip():
        raise RunSettingError(f"agent.settings['network_mode'] must be a non-empty string, got {raw_net!r}")
    plan_net = _validate_network_mode(raw_net)
    plan_payload: dict[str, Any] = {"mode": args.mode} if args.mode is not None else {}
    plan = ExecutionPlan(
        kind="single_run",
        run_settings=rf.settings,
        nodes=(node,),
        profile=plan_profile,
        runtime_config=RuntimeConfig(topology=plan_topology, image=plan_image, network_mode=plan_net),
        requested_by=rf.settings.actor,
        payload=plan_payload,
    )

    async def _run_inproc() -> Any:
        """Submit and wait on an in-process or single_container single_run execution."""
        exc_box: list[BaseException] = []

        async def _body() -> Any:
            """Run single_run and capture original exception type for CLI propagation."""
            try:
                return await run_file(
                    rf,
                    catalog=catalog,
                    runs_root=args.runs,
                    mode=args.mode,
                    bundle_scheme=args.bundle_scheme,
                    store=store,
                    policy=args.policy,
                    parent_run=args.parent_run,
                    execution_id=plan.execution_id,
                    **extra,
                )
            except BaseException as exc:
                exc_box.append(exc)
                raise

        handle = await orch.submit(plan, callable_fn=_body)
        out = await orch.wait(handle)
        if exc_box:
            raise exc_box[0]
        return out

    exec_out = asyncio.run(_run_inproc())
    outcome = exec_out.result
    print(json.dumps(outcome.to_dict(), indent=2))
    return 0 if outcome.status == "completed" else 1


def cmd_sweep(args) -> int:
    """Execute the provr sweep subcommand through LocalProcessOrchestrator and print JSON."""
    import asyncio

    from provevi.telemetry import load_yaml

    from .orchestrator import DagNodePlan, ExecutionPlan, RuntimeConfig
    from .runner import _normalize_runtime_name, _parse_settings_runtime, preflight_isolated_sweep
    from .secrets import default_secrets_manager
    from .sweep import SweepSpec, run_sweep

    spec = SweepSpec.load(args.sweepfile)
    node_cache_arg = getattr(args, "node_cache", None)
    if node_cache_arg is not None:
        from provcat import NodeBlobCache

        catalog = Catalog.open(args.config, tenant=args.tenant, cache=NodeBlobCache(Path(node_cache_arg)))
    else:
        catalog = Catalog.open(args.config, tenant=args.tenant)
    store_uri = _resolve_store_uri(args.store, spec.settings.store)
    eff_runtime = _normalize_runtime_name(getattr(args, "runtime", None))
    eff_surface = getattr(args, "surface", None)
    eff_external_facing = bool(getattr(args, "external_facing", False))
    eff_code_dir = getattr(args, "code_dir", None)
    eff_session_id = getattr(args, "session_id", None)
    if eff_session_id is not None:
        from .runner import _valid_session_id

        if not _valid_session_id(eff_session_id):
            raise RunSettingError(f"--session-id {eff_session_id!r} must match [A-Za-z0-9][A-Za-z0-9._:-]{{0,127}}")
    allow_loopback_mcp = bool(getattr(args, "allow_loopback_mcp", False))
    tools_dir_arg = getattr(args, "tools_dir", None)
    resolved_tools_dir_sw: str | None = None
    sweep_tool_registry: Any = None
    if tools_dir_arg is not None:
        from .tools import ToolRegistry

        td_sw_path = Path(tools_dir_arg).expanduser().resolve()
        if not td_sw_path.is_dir():
            raise RunSettingError(f"--tools-dir must be an existing directory: {tools_dir_arg}")
        resolved_tools_dir_sw = str(td_sw_path)
        sweep_tool_registry = ToolRegistry([td_sw_path])
    orch = _open_cli_orchestrator(args.executions_db, store_uri, args.runs)
    nodes = tuple(
        DagNodePlan(
            node_id=f"{s.name}:{q.id}",
            setup_name=s.name,
            question_id=q.id,
            depends_on=q.depends_on,
            inputs=tuple(i.uri for i in q.inputs),
        )
        for s in spec.setups
        for q in spec.questions
    )

    has_sweep_governance = bool(args.profile_pin or spec.settings.profile_pin or args.app or spec.app)
    if args.isolated:
        from .cli_images import materialize_isolated_sweep_images

        sweep_doc = load_yaml(Path(args.sweepfile).read_text(encoding="utf-8"))
        pf = preflight_isolated_sweep(
            catalog,
            spec,
            mode=args.mode,
            bundle_scheme=args.bundle_scheme,
            project=args.project,
            app=args.app,
            profile_pin=args.profile_pin,
            code_dir=eff_code_dir,
            runtime=eff_runtime,
            surface=eff_surface,
            external_facing=eff_external_facing,
        )
        iso_sweep_images = (
            materialize_isolated_sweep_images(
                catalog,
                spec,
                setup_images=pf.setup_images,
                mode=evidence_mode(spec.settings.env, args.mode),
                profile=pf.profile,
                code_dir=eff_code_dir,
            )
            if pf.setup_images
            else {}
        )
        sw_iso_payload: dict[str, Any] = {
            "sweep_doc": sweep_doc,
            "catalog_config": str(args.config) if args.config is not None else None,
            "tenant": args.tenant,
            "node_cache": str(node_cache_arg) if node_cache_arg is not None else None,
            "evidence_store": store_uri,
            "runs_root": str(args.runs) if args.runs is not None else None,
            "mode": args.mode,
            "bundle_scheme": args.bundle_scheme,
            "policy": str(args.policy) if args.policy is not None else None,
            "app": args.app,
            "project": args.project,
            "profile_pin": args.profile_pin,
            "skip_existing": False if args.no_skip_existing else None,
            "runtime": eff_runtime,
            "code_dir": str(eff_code_dir) if eff_code_dir is not None else None,
            "surface": eff_surface,
            "external_facing": eff_external_facing,
            "session_id": eff_session_id,
            "allow_http_loopback": allow_loopback_mcp,
            "tools_dir": resolved_tools_dir_sw,
        }
        if iso_sweep_images:
            sw_iso_payload["resolved_images"] = iso_sweep_images
        plan = ExecutionPlan(
            kind="dag_sweep",
            run_settings=spec.settings,
            nodes=nodes,
            profile=pf.profile,
            runtime_config=RuntimeConfig(
                topology="subprocess",
                image=pf.image,
                network_mode=pf.network_mode,
                credential_refs=pf.credential_refs,
            ),
            requested_by=spec.settings.actor,
            max_parallel=args.max_parallel,
            payload=sw_iso_payload,
        )

        async def _sweep_sub() -> Any:
            """Submit and wait on an isolated dag_sweep subprocess."""
            handle = await orch.submit(plan)
            return await orch.wait(handle)

        exec_out = asyncio.run(_sweep_sub())
        if exec_out.result is None:
            print(f"provr: {exec_out.error or 'isolated sweep failed'}", file=sys.stderr)
            return int(exec_out.handle.metadata.get("exit_code") or 1)
        res_doc = exec_out.result
        print(json.dumps(res_doc, indent=2))
        if isinstance(res_doc, dict) and "failed" in res_doc:
            return 0 if res_doc["failed"] == 0 and res_doc.get("skipped_dependency", 0) == 0 else 1
        return 0 if exec_out.handle.status == "completed" else 1

    from .backends import backend_supports

    all_q_mock = bool(spec.questions) and all(q.mock_response is not None for q in spec.questions)
    need_sweep_sm = (
        has_sweep_governance
        or eff_code_dir is not None
        or eff_runtime == "single_container"
        or any(
            bool(
                s.mcp_servers
                or s.provcat_ro_prefixes
                or s.llm_models
                or s.agent
                or s.tool_mode != "direct"
                or s.code_runtime_image
                or s.code_pkg_uri
                or s.rlm_default_model
            )
            or s.model.startswith("code+pkg://")
            or bool(s.settings.get("code_pkg"))
            or _normalize_runtime_name(s.runtime) == "single_container"
            or _parse_settings_runtime(s.settings) == "single_container"
            or (
                s.model.startswith("model://")
                and not (
                    backend_supports(s.backend, "supports_offline_mock")
                    and not s.tools
                    and (all_q_mock or s.settings.get("mock_response") is not None)
                )
            )
            for s in spec.setups
        )
    )
    store = provevi.open_store(store_uri) if store_uri else None
    plan = ExecutionPlan(
        kind="dag_sweep",
        run_settings=spec.settings,
        nodes=nodes,
        runtime_config=RuntimeConfig(topology="in_process"),
        requested_by=spec.settings.actor,
        max_parallel=args.max_parallel,
    )

    async def _sweep_inproc() -> Any:
        """Submit and wait on an in-process dag_sweep execution."""
        exc_box: list[BaseException] = []

        async def _body() -> Any:
            """Run dag_sweep and capture original exception type for CLI propagation."""
            try:
                return await run_sweep(
                    spec,
                    catalog=catalog,
                    runs_root=args.runs,
                    mode=args.mode,
                    bundle_scheme=args.bundle_scheme,
                    store=store,
                    policy=args.policy,
                    app=args.app,
                    project=args.project,
                    profile_pin=args.profile_pin,
                    skip_existing=False if args.no_skip_existing else None,
                    max_parallel=args.max_parallel,
                    secrets_manager=default_secrets_manager() if need_sweep_sm else None,
                    surface=eff_surface,
                    external_facing=eff_external_facing,
                    runtime=eff_runtime,
                    code_dir=eff_code_dir,
                    session_id=eff_session_id,
                    allow_http_loopback=allow_loopback_mcp,
                    node_cache=node_cache_arg,
                    tool_registry=sweep_tool_registry,
                )
            except BaseException as exc:
                exc_box.append(exc)
                raise

        handle = await orch.submit(plan, callable_fn=_body)
        out = await orch.wait(handle)
        if exc_box:
            raise exc_box[0]
        return out

    exec_out = asyncio.run(_sweep_inproc())
    result = exec_out.result
    print(json.dumps(result.to_dict(), indent=2))
    return 0 if result.failed == 0 and result.skipped_dependency == 0 else 1


def cmd_executions(args) -> int:
    """List, inspect, cancel or reconcile orchestrator executions in executions.db."""
    import asyncio

    store_uri = _resolve_store_uri(args.store, None)
    readonly = args.exec_cmd in {"list", "show"}
    orch = _open_cli_orchestrator(
        args.executions_db,
        store_uri,
        args.runs,
        create=not readonly,
        with_evidence=(args.exec_cmd == "reconcile"),
    )

    if args.exec_cmd == "list":
        handles = asyncio.run(orch.list_executions(status=args.status, kind=args.kind, limit=args.limit))
        if args.json:
            print(json.dumps([h.to_dict() for h in handles], indent=2))
        else:
            for h in handles:
                print(f"{h.execution_id}\t{h.kind}\t{h.topology}\t{h.status}\t{h.external_ref or '-'}")
        return 0

    if args.exec_cmd == "show":
        handle = asyncio.run(orch.status(args.execution_id))
        if args.json:
            print(json.dumps(handle.to_dict(), indent=2))
        else:
            print(
                f"{handle.execution_id} ({handle.kind}, {handle.topology}) status={handle.status} "
                f"runs={len(handle.run_ids)}"
            )
        return 0

    if args.exec_cmd == "cancel":
        from .docker_orchestrator import LocalDockerOrchestrator

        existing = asyncio.run(orch.status(args.execution_id))
        target_orch: Any = (
            LocalDockerOrchestrator(orch.store) if existing.orchestrator_name == LocalDockerOrchestrator.name else orch
        )
        handle = asyncio.run(target_orch.cancel(args.execution_id))
        if args.json:
            print(json.dumps(handle.to_dict(), indent=2))
        else:
            print(f"{handle.execution_id}: {handle.status}")
        return 0

    from .docker_orchestrator import LocalDockerOrchestrator

    reconciled = list(asyncio.run(orch.reconcile()))
    docker_orch = LocalDockerOrchestrator(
        orch.store,
        evidence_store=orch.evidence_store,
        runs_root=orch.runs_root,
    )
    reconciled.extend(asyncio.run(docker_orch.reconcile()))
    if args.json:
        print(json.dumps([h.to_dict() for h in reconciled], indent=2))
    else:
        print(f"reconciled {len(reconciled)} execution(s)")
    return 0


def cmd_lint(args) -> int:
    """Validate a sweep specification and print lint issues as text or JSON."""
    from .sweep import lint_sweep_spec

    path = Path(args.sweepfile)
    try:
        text = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise RunFileError(f"cannot read sweep file {path}: {exc}") from exc
    catalog = Catalog.open(args.config, tenant=args.tenant) if (args.config or args.tenant) else None
    result = lint_sweep_spec(text, catalog=catalog)
    if args.json:
        print(json.dumps(result.to_dict(), indent=2))
    else:
        for issue in result.issues:
            print(f"[{issue.severity}] {issue.path}: {issue.message}")
        if result.ok and not result.issues:
            print("ok: no issues")
        elif result.ok:
            print(f"ok ({len(result.issues)} warning(s))")
    return 0 if result.ok else 1


def cmd_dag(args) -> int:
    """Render a sweep file's question DAG as Mermaid, plain topological text or JSON."""
    from .sweep import SweepSpec, build_sweep_dag, format_sweep_dag_mermaid

    spec = SweepSpec.load(args.sweepfile)
    if args.format == "mermaid":
        print(format_sweep_dag_mermaid(spec))
    elif args.format == "json":
        print(json.dumps(build_sweep_dag(spec), indent=2))
    else:
        dag = build_sweep_dag(spec)
        for idx, node in enumerate(dag["nodes"], start=1):
            deps = node["depends_on"]
            detail = f"{node['kind']} <- {', '.join(deps)}" if deps else node["kind"]
            print(f"{idx}. {node['id']} ({detail})")
    return 0


def cmd_rerun_spec(args) -> int:
    """Reconstruct a valid run.yaml (or JSON) from a recorded run's run_created event."""
    from .spec import build_rerun_spec

    store_uri = _resolve_store_uri(args.store)
    store = provevi.open_store(store_uri, args.runs, create=False) if store_uri else provevi.open_store(None, args.runs)
    run_file_doc = build_rerun_spec(store, args.run_id, runs_dir=args.runs)

    if args.json:
        print(json.dumps({"run_id": args.run_id, "parent_run": args.run_id, "run_file": run_file_doc}, indent=2))
    else:
        print(yaml.safe_dump(run_file_doc, sort_keys=False, allow_unicode=True), end="")
    return 0


def cmd_model(args) -> int:
    """List, inspect or write cataloged ``model://`` manifests."""
    from .models import list_models, read_model, write_model

    catalog = Catalog.open(args.config, tenant=args.tenant)
    action = args.model_cmd
    if action == "list":
        models = list_models(catalog)
        if args.json:
            print(json.dumps({"models": [m.to_dict() for m in models], "count": len(models)}, indent=2))
        else:
            for m in models:
                envs = ",".join(m.allowed_envs) if m.allowed_envs else "*"
                print(f"{m.uri}  provider={m.provider}  model={m.pinned_model_id}  backend={m.backend}  envs={envs}")
        return 0
    if action == "show":
        manifest = read_model(catalog, args.uri)
        if args.json:
            print(json.dumps(manifest.to_dict(), indent=2))
        else:
            print(yaml.safe_dump(manifest.to_dict(), sort_keys=False, allow_unicode=True), end="")
        return 0
    # write
    doc: dict[str, Any] = {}
    if args.file:
        path = Path(args.file)
        try:
            loaded = load_yaml(path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, yaml.YAMLError, Exception) as exc:
            raise RunSettingError(f"cannot read model file {path}: {exc}") from exc
        if not isinstance(loaded, dict):
            raise RunSettingError(f"{path}: model.yaml must be a mapping")
        doc.update(loaded)
    if args.provider is not None:
        doc["provider"] = args.provider
    if args.pinned_model_id is not None:
        doc["pinned_model_id"] = args.pinned_model_id
    if args.backend is not None:
        doc["backend"] = args.backend
    endpoint: dict[str, Any] = dict(doc.get("endpoint") or {}) if isinstance(doc.get("endpoint"), dict) else {}
    if args.endpoint_kind is not None:
        endpoint["kind"] = args.endpoint_kind
    if args.base_url is not None:
        endpoint["base_url"] = args.base_url
    if args.credential_ref is not None:
        endpoint["credential_ref"] = args.credential_ref
    if endpoint:
        doc["endpoint"] = endpoint
    if args.allowed_env:
        policy = dict(doc.get("policy") or {}) if isinstance(doc.get("policy"), dict) else {}
        policy["allowed_envs"] = list(args.allowed_env)
        doc["policy"] = policy
    pinned, sha = write_model(catalog, args.uri, doc, message=args.message)
    out = {"uri": args.uri.rstrip("/"), "pinned": pinned, "sha256": sha}
    if args.json:
        print(json.dumps(out, indent=2))
    else:
        print(f"{pinned}  sha256={sha[:12]}")
    return 0


def cmd_agent(args) -> int:
    """List, inspect or write cataloged ``agent://`` manifests."""
    from .models import list_agents, read_agent, write_agent

    catalog = Catalog.open(args.config, tenant=args.tenant)
    action = args.agent_cmd
    if action == "list":
        agents = list_agents(catalog)
        if args.json:
            print(json.dumps({"agents": [a.to_dict() for a in agents], "count": len(agents)}, indent=2))
        else:
            for a in agents:
                tools = ",".join(a.tools) if a.tools else "-"
                print(f"{a.uri}  model={a.model}  tools={tools}  skills={len(a.skills)}")
        return 0
    if action == "show":
        manifest = read_agent(catalog, args.uri)
        if args.json:
            print(json.dumps(manifest.to_dict(), indent=2))
        else:
            print(yaml.safe_dump(manifest.to_dict(), sort_keys=False, allow_unicode=True), end="")
        return 0
    # write
    doc: dict[str, Any] = {}
    if args.file:
        path = Path(args.file)
        try:
            loaded = load_yaml(path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, yaml.YAMLError, Exception) as exc:
            raise RunSettingError(f"cannot read agent file {path}: {exc}") from exc
        if not isinstance(loaded, dict):
            raise RunSettingError(f"{path}: agent.yaml must be a mapping")
        doc.update(loaded)
    if args.model is not None:
        doc["model"] = args.model
    if args.system_prompt is not None:
        doc["system_prompt"] = args.system_prompt
    if args.skill:
        doc["skills"] = list(args.skill)
    if args.tool:
        doc["tools"] = list(args.tool)
    pinned, sha = write_agent(catalog, args.uri, doc, message=args.message)
    out = {"uri": args.uri.rstrip("/"), "pinned": pinned, "sha256": sha}
    if args.json:
        print(json.dumps(out, indent=2))
    else:
        print(f"{pinned}  sha256={sha[:12]}")
    return 0


def _norm_token(text: str) -> str:
    """Normalize a question ID or filename stem for fuzzy reference-answer matching."""
    return _NORM_TOKEN_RE.sub("_", text.lower()).strip("_")


def _extract_run_question_and_inputs(
    store: Any, run_id: str
) -> tuple[str | None, list[str], dict[str, Any], list[dict[str, Any]]]:
    """Extract question ID, non-skill input filenames, spec dict and parsed event trace for run_id."""
    question_id: str | None = None
    parts = run_id.split(".")
    if len(parts) == 3:
        question_id = _NODE_HASH_SUFFIX_RE.sub("", parts[2])
    inputs = [
        inp
        for inp in store.inputs(run_id)
        if inp.get("role") not in ("skill", "context_pack", "paged")
        and not str(inp.get("agent_path") or "").startswith(("/skills/", "/context/packs/", "/paged/", "paged:"))
    ]
    input_names: list[str] = []
    for inp in inputs:
        ap = str(inp.get("agent_path") or "")
        if ap:
            input_names.append(Path(ap).name)
        elif isinstance(inp.get("uri"), str):
            input_names.append(inp["uri"].split("?", 1)[0].rstrip("/").rsplit("/", 1)[-1])
    spec_dict: dict[str, Any] = {}
    trace: list[dict[str, Any]] = []
    for line in store.read_run(run_id).lines():
        try:
            ev = json.loads(line)
        except ValueError:
            continue
        if isinstance(ev, dict):
            trace.append(ev)
            if ev.get("type") == "run_created" and isinstance((ev.get("data") or {}).get("spec"), dict):
                spec_dict = dict(ev["data"]["spec"])
    return question_id, input_names, spec_dict, trace


def _resolve_answer_uri_from_prefix(
    catalog: Catalog,
    answers_prefix: str,
    *,
    run_id: str,
    question_id: str | None,
    input_names: list[str],
    cached_files: list[str] | None = None,
) -> str:
    """Match a candidate run to its gold reference-answer URI beneath ``answers_prefix``."""
    from provevi import ProveviError

    prefix = answers_prefix.rstrip("/")
    files = cached_files
    if files is None:
        fs = catalog.fs(register=False)
        try:
            found = fs.find(prefix, maxdepth=4)
        except (ProvcatError, OSError) as exc:
            raise ProveviError(f"cannot list answers under {prefix}: {exc}") from exc
        files = sorted(p.split("?", 1)[0] for p in found if "/.provcat/" not in p and not p.endswith("/.provcat"))
    if not files:
        raise ProveviError(f"no reference answer files found under {prefix}")

    q_norm = _norm_token(question_id) if question_id else None
    input_stems = [_norm_token(Path(n).stem) for n in input_names if n]
    rid_norm = _norm_token(run_id)

    rel_entries: list[tuple[str, list[str], str]] = []
    for uri in files:
        rel = uri[len(prefix) :].lstrip("/") if uri.startswith(prefix) else uri
        segs = [s for s in rel.split("/") if s]
        if not segs:
            continue
        stem = _norm_token(Path(segs[-1]).stem)
        rel_entries.append((uri, [_norm_token(s) for s in segs[:-1]], stem))

    # 1. Match <question>/<input_stem>.* (exact folder + document stem)
    if q_norm and input_stems:
        for uri, dirs, stem in rel_entries:
            if q_norm in dirs and any(st == stem or st.startswith(stem) or stem.startswith(st) for st in input_stems):
                return uri
    # 2. Match <question>.* or <question>/answer.*
    if q_norm:
        for uri, dirs, stem in rel_entries:
            if stem == q_norm or (q_norm in dirs and stem in ("answer", "reference", q_norm)):
                return uri
    # 3. Match <input_stem>.*
    if input_stems:
        for uri, _dirs, stem in rel_entries:
            if any(st == stem for st in input_stems):
                return uri
    # 4. Match <run_id>.*
    for uri, _dirs, stem in rel_entries:
        if stem == rid_norm:
            return uri
    # 5. Single unambiguous answer file when no question ID distinguishes cells
    if len(rel_entries) == 1 and q_norm is None:
        return rel_entries[0][0]
    raise ProveviError(
        f"no matching reference answer under {prefix} for run {run_id!r} "
        f"(question={question_id!r}, inputs={input_names!r})"
    )


def _load_code_judge_module(path: str | Path) -> Any:
    """Import a user-supplied Python code-judge file via ``importlib.util``."""
    from provevi import ProveviError

    p = Path(path)
    if not p.is_file():
        raise ProveviError(f"code judge file not found: {p}")
    spec = importlib.util.spec_from_file_location(f"_provr_code_judge_{p.stem}", p)
    if spec is None or spec.loader is None:
        raise ProveviError(f"cannot load Python module from {p}")
    mod = importlib.util.module_from_spec(spec)
    try:
        spec.loader.exec_module(mod)
    except Exception as exc:
        raise ProveviError(f"error loading code judge {p}: {exc}") from exc
    return mod


def _build_code_file_evaluator(
    code_file: str,
    *,
    store: Any,
    metric_name: str,
    rubric: str,
    scale_min: float,
    scale_max: float,
    reference_text: str | None = None,
    reference_uri: str | None = None,
    answers_prefix: str | None = None,
    catalog: Catalog | None = None,
) -> Any:
    """Wrap a ``--code-file`` module's ``judge(...)`` or ``evaluate(text, row)`` for ``CodeJudge``."""
    from provevi import ProveviError

    mod = _load_code_judge_module(code_file)
    judge_fn = getattr(mod, "judge", None)
    eval_fn = getattr(mod, "evaluate", None)
    if not callable(judge_fn) and not callable(eval_fn):
        raise ProveviError(f"{code_file}: expected callable judge(...) or evaluate(text, row)")

    cached_ref_text: str | None = reference_text
    if cached_ref_text is None and reference_uri is not None and catalog is not None:
        fs = catalog.fs(register=False)
        try:
            pinned_ref = fs.pin(reference_uri)
            with fs.open(pinned_ref, "rb") as fh:
                cached_ref_text = fh.read().decode("utf-8", errors="replace")
        except (FileNotFoundError, NotFound, ProvcatError, OSError) as exc:
            raise ProveviError(f"cannot read reference answer {reference_uri!r}: {exc}") from exc

    cached_prefix_files: list[str] | None = None
    if answers_prefix is not None and catalog is not None:
        fs = catalog.fs(register=False)
        prefix = answers_prefix.rstrip("/")
        try:
            cached_prefix_files = sorted(
                p.split("?", 1)[0]
                for p in fs.find(prefix, maxdepth=4)
                if "/.provcat/" not in p and not p.endswith("/.provcat")
            )
        except (FileNotFoundError, NotFound, ProvcatError, OSError) as exc:
            raise ProveviError(f"cannot list reference answers under {prefix!r}: {exc}") from exc

    if callable(judge_fn):
        sig = inspect.signature(judge_fn)
        accepts_var_kw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values())
        accepted_names = set(sig.parameters.keys())

        def _invoke_structured_judge(text: str, row: dict[str, Any]) -> Any:
            """Call a structured judge(...) function with rich run context."""
            rid = str(row.get("run_id") or "")
            q_id, input_names, spec_dict, trace = _extract_run_question_and_inputs(store, rid)
            ref_answer = cached_ref_text
            if ref_answer is None and answers_prefix is not None and catalog is not None:
                ans_uri = _resolve_answer_uri_from_prefix(
                    catalog,
                    answers_prefix,
                    run_id=rid,
                    question_id=q_id,
                    input_names=input_names,
                    cached_files=cached_prefix_files,
                )
                fs = catalog.fs(register=False)
                try:
                    with fs.open(fs.pin(ans_uri), "rb") as fh:
                        ref_answer = fh.read().decode("utf-8", errors="replace")
                except (FileNotFoundError, NotFound, ProvcatError, OSError) as exc:
                    raise ProveviError(f"cannot read reference answer {ans_uri!r}: {exc}") from exc
            all_kwargs: dict[str, Any] = {
                "response": text,
                "question": q_id or spec_dict.get("prompt") or "",
                "file": input_names[0] if input_names else "",
                "context": {
                    "run_id": rid,
                    "row": row,
                    "inputs": store.inputs(rid),
                    "spec": spec_dict,
                },
                "reference_answer": ref_answer,
                "trace": trace,
                "eval_criteria": {metric_name: rubric} if rubric else {},
                "config": {
                    "metric": metric_name,
                    "rubric": rubric,
                    "scale_min": scale_min,
                    "scale_max": scale_max,
                },
            }
            call_kwargs = all_kwargs if accepts_var_kw else {k: v for k, v in all_kwargs.items() if k in accepted_names}
            res = judge_fn(**call_kwargs)
            if isinstance(res, (dict, tuple)):
                return res
            return res, None

        return _invoke_structured_judge

    assert callable(eval_fn)

    def _invoke_simple_evaluate(text: str, row: dict[str, Any]) -> Any:
        """Call a simple evaluate(text, row) code judge function."""
        res = eval_fn(text, row)
        if isinstance(res, (dict, tuple)):
            return res
        return res, None

    return _invoke_simple_evaluate


def _parse_tools_arg(raw_tools: list[str] | None) -> list[str]:
    """Flatten repeatable and comma-separated --tools values into a clean list of names."""
    out: list[str] = []
    for item in raw_tools or []:
        for part in item.split(","):
            name = part.strip()
            if name and name not in out:
                out.append(name)
    return out


def _infer_judge_kind(args) -> str:
    """Resolve the judge kind from --kind or infer it from the supplied flags."""
    from provevi import ProveviError

    if args.kind is not None:
        return args.kind
    if args.contains is not None or args.regex is not None or args.code_file is not None:
        return "code"
    if args.reference_uri is not None or args.reference_text is not None or args.answers_prefix is not None:
        return "reference"
    if args.model is not None:
        return "rubric"
    raise ProveviError(
        "provr judge requires --contains, --regex, --code-file, --model, --reference-uri/--answers-prefix, or --kind"
    )


def cmd_judge(args) -> int:
    """Execute the provr judge subcommand through LocalProcessOrchestrator across all judge modes."""
    import asyncio

    from provevi import ProveviError, QueryableEvidenceStore

    from .orchestrator import ExecutionPlan, RuntimeConfig
    from .spec import RunSettings

    store_uri = _resolve_store_uri(args.store)
    if not store_uri:
        raise ProveviError("provr judge requires --store sqlite:///path (or PROVEVI_STORE)")
    store = provevi.open_store(store_uri, create=True)
    if not isinstance(store, QueryableEvidenceStore):
        raise ProveviError("provr judge requires a queryable evidence store (--store sqlite:///path)")

    target_runs: list[str] = list(args.run_ids or [])
    if args.experiment:
        exp_rids = store.runs_of_experiment(args.experiment)
        judge_run_ids: set[str] = set()
        for rid in exp_rids:
            for asmt in store.assessments(target_kind="run", target_id=rid):
                meta = asmt.get("metadata")
                if isinstance(meta, dict) and isinstance(meta.get("judge_run_id"), str):
                    judge_run_ids.add(meta["judge_run_id"])
        for rid in exp_rids:
            row = store.run(rid)
            if row is None or row.get("status") != "completed" or row.get("run_kind") in ("dag", "judge"):
                continue
            if rid in judge_run_ids:
                continue
            if rid not in target_runs:
                target_runs.append(rid)
    if not target_runs:
        raise ProveviError("provr judge needs at least one run ID or --experiment with completed runs")

    kind = _infer_judge_kind(args)
    if kind != "elo" and not args.metric:
        raise ProveviError(f"provr judge --kind {kind} requires --metric")

    first_row = store.run(target_runs[0]) or {}
    settings = RunSettings(
        org=str(first_row.get("org") or "default"),
        domain=str(first_row.get("domain") or "eval"),
        env=str(first_row.get("env") or "dev"),
        actor=args.actor,
        store=store_uri,
    )
    orch = _open_cli_orchestrator(getattr(args, "executions_db", None), store_uri, args.runs)
    plan = ExecutionPlan(
        kind="judge_pass",
        run_settings=settings,
        runtime_config=RuntimeConfig(topology="in_process"),
        requested_by=args.actor,
    )

    async def _tracked_judge() -> int:
        """Submit judge execution into LocalProcessOrchestrator and propagate errors cleanly."""
        exc_box: list[BaseException] = []

        async def _body() -> dict[str, Any]:
            """Run judge pass and return judge and target run IDs for handle tracking."""
            judge_rids: list[str] = []
            try:
                await _execute_judge_pass(args, store, target_runs, kind, on_judge_run_id=judge_rids.append)
            except BaseException as exc:
                exc_box.append(exc)
                raise
            return {"run_ids": judge_rids, "target_run_ids": list(target_runs)}

        handle = await orch.submit(plan, callable_fn=_body)
        await orch.wait(handle)
        if exc_box:
            raise exc_box[0]
        return 0

    return asyncio.run(_tracked_judge())


async def _execute_judge_pass(
    args: Any,
    store: Any,
    target_runs: list[str],
    kind: str,
    *,
    on_judge_run_id: Any = None,
) -> None:
    """Run one validated judge pass asynchronously and print its JSON output."""
    from provevi import ProveviError

    from .executors import AgenticJudge, EloJudge, ReferenceJudge
    from .runner import _valid_session_id
    from .secrets import default_secrets_manager
    from .spec import AgentSpec
    from .sweep import run_judge_pass

    eff_j_sid = getattr(args, "session_id", None)
    if eff_j_sid is not None and not _valid_session_id(eff_j_sid):
        raise RunSettingError(f"--session-id {eff_j_sid!r} must match [A-Za-z0-9][A-Za-z0-9._:-]{{0,127}}")

    def _open_judge_catalog() -> Catalog:
        """Open catalog for judge execution, honoring --node-cache when provided."""
        nc = getattr(args, "node_cache", None)
        if nc is not None:
            from provcat import NodeBlobCache

            return Catalog.open(args.config, tenant=args.tenant, cache=NodeBlobCache(Path(nc)))
        return Catalog.open(args.config, tenant=args.tenant)

    from .backends import backend_supports

    j_has_gov = bool(getattr(args, "profile_pin", None) or getattr(args, "app", None))
    j_uses_model_uri = isinstance(getattr(args, "model", None), str) and str(args.model).startswith("model://")
    j_tools = _parse_tools_arg(getattr(args, "tools", None)) if kind == "agentic" else []
    j_eff_backend = getattr(args, "backend", None) or ("pydantic-ai" if (kind == "agentic" and j_tools) else "litellm")
    j_is_offline_mock = (
        args.mock_response is not None and backend_supports(j_eff_backend, "supports_offline_mock") and not j_tools
    )
    j_need_sm = j_has_gov or (not j_is_offline_mock and j_uses_model_uri)
    judge_gov_kwargs: dict[str, Any] = {
        "secrets_manager": default_secrets_manager() if j_need_sm else None,
        "mode": getattr(args, "mode", None),
        "bundle_scheme": getattr(args, "bundle_scheme", None),
        "policy": getattr(args, "policy", None),
        "app": getattr(args, "app", None),
        "project": getattr(args, "project", None),
        "profile_pin": getattr(args, "profile_pin", None),
        "surface": getattr(args, "surface", None),
        "external_facing": bool(getattr(args, "external_facing", False)),
        "runtime": getattr(args, "runtime", None),
        "session_id": eff_j_sid,
        "allow_http_loopback": bool(getattr(args, "allow_loopback_mcp", False)),
        "on_judge_run_id": on_judge_run_id,
    }

    def _make_llm_spec(
        name: str,
        prompt: str,
        default_instr: str,
        tools: list[str] | None = None,
        default_backend: str = "litellm",
    ) -> AgentSpec:
        """Build an AgentSpec for LLM-backed judge modes."""
        settings: dict[str, object] = {}
        if args.mock_response is not None:
            settings["mock_response"] = args.mock_response
        return AgentSpec(
            name=name,
            backend=args.backend or default_backend,
            model=args.model,
            prompt=prompt,
            instructions=args.instructions or default_instr,
            tools=list(tools or []),
            settings=settings,
        )

    if kind == "elo":
        question_key = args.question or args.metric
        if not question_key:
            raise ProveviError("provr judge --kind elo requires --question or --metric")
        comparator = None
        judge_spec = None
        catalog = None
        if args.model:
            judge_spec = _make_llm_spec(
                f"elo-{question_key}",
                "Compare Response A and Response B blindly and choose the better answer.",
                'Return concise JSON: {"winner": "a" | "b" | "tie", "rationale": "..."}.',
            )
            catalog = _open_judge_catalog()
        elif args.code_file:
            mod = _load_code_judge_module(args.code_file)
            cmp_fn = getattr(mod, "compare", None) or getattr(mod, "comparator", None)
            if not callable(cmp_fn):
                raise ProveviError(f"{args.code_file}: Elo code judge requires callable compare(a, b, row_a, row_b)")
            comparator = cmp_fn
        else:

            def _len_cmp(a: str, b: str, _ra: dict[str, Any], _rb: dict[str, Any]) -> tuple[str, str]:
                """Deterministic length tie-breaker when no --model or --code-file is given."""
                la, lb = len(a.strip()), len(b.strip())
                if la == lb:
                    return "tie", f"equal length ({la} chars)"
                return ("a", f"{la} > {lb} chars") if la > lb else ("b", f"{lb} > {la} chars")

            comparator = _len_cmp

        res = await EloJudge(
            store,
            run_ids=target_runs,
            metric_name=question_key,
            rubric=args.rubric,
            comparator=comparator,
            judge_spec=judge_spec,
            catalog=catalog,
            runs_root=args.runs,
            actor=args.actor,
            **judge_gov_kwargs,
        ).execute()
        print(
            json.dumps(
                {
                    "kind": "elo",
                    "question": question_key,
                    "count": len(res["votes"]),
                    "votes": res["votes"],
                    "ratings": res["ratings"],
                },
                indent=2,
            )
        )
        return

    if kind == "reference":
        ref_sources = sum(x is not None for x in (args.answers_prefix, args.reference_uri, args.reference_text))
        if ref_sources != 1:
            raise ProveviError(
                "provr judge --kind reference requires exactly one of "
                "--answers-prefix, --reference-uri, or --reference-text"
            )
        judge_spec = None
        if args.model:
            judge_spec = _make_llm_spec(
                f"ref-judge-{args.metric}",
                "Compare the candidate output against the reference answer strictly according to the rubric.",
                "Return concise JSON with keys score and rationale.",
            )
        needs_catalog = args.answers_prefix is not None or args.reference_uri is not None or judge_spec is not None
        catalog = _open_judge_catalog() if needs_catalog else None
        recorded: list[dict[str, Any]] = []
        if args.answers_prefix is not None:
            assert catalog is not None
            fs = catalog.fs(register=False)
            prefix = args.answers_prefix.rstrip("/")
            try:
                cached_files = sorted(
                    p.split("?", 1)[0]
                    for p in fs.find(prefix, maxdepth=4)
                    if "/.provcat/" not in p and not p.endswith("/.provcat")
                )
            except (ProvcatError, OSError) as exc:
                raise ProveviError(f"cannot list answers under {prefix}: {exc}") from exc
            for rid in target_runs:
                q_id, input_names, _, _ = _extract_run_question_and_inputs(store, rid)
                ref_uri = _resolve_answer_uri_from_prefix(
                    catalog,
                    prefix,
                    run_id=rid,
                    question_id=q_id,
                    input_names=input_names,
                    cached_files=cached_files,
                )
                recorded.extend(
                    await ReferenceJudge(
                        store,
                        run_ids=[rid],
                        metric_name=args.metric,
                        rubric=args.rubric,
                        reference_uri=ref_uri,
                        judge_spec=judge_spec,
                        catalog=catalog,
                        runs_root=args.runs,
                        actor=args.actor,
                        scale_min=args.scale_min,
                        scale_max=args.scale_max,
                        **judge_gov_kwargs,
                    ).execute()
                )
        else:
            recorded = await ReferenceJudge(
                store,
                run_ids=target_runs,
                metric_name=args.metric,
                rubric=args.rubric,
                reference_uri=args.reference_uri,
                reference_text=args.reference_text,
                judge_spec=judge_spec,
                catalog=catalog,
                runs_root=args.runs,
                actor=args.actor,
                scale_min=args.scale_min,
                scale_max=args.scale_max,
                **judge_gov_kwargs,
            ).execute()
        print(
            json.dumps(
                {"kind": "reference", "metric": args.metric, "count": len(recorded), "assessments": recorded},
                indent=2,
            )
        )
        return

    if kind == "agentic":
        if not args.model:
            raise ProveviError("provr judge --kind agentic requires --model")
        tools = _parse_tools_arg(args.tools)
        judge_spec = _make_llm_spec(
            f"agentic-judge-{args.metric}",
            "Inspect staged candidate artifacts and grade the output strictly according to the rubric.",
            "Return concise JSON with keys score and rationale.",
            tools=tools,
            default_backend="pydantic-ai" if tools else "litellm",
        )
        catalog = _open_judge_catalog()
        recorded = await AgenticJudge(
            store,
            run_ids=target_runs,
            metric_name=args.metric,
            rubric=args.rubric,
            judge_spec=judge_spec,
            stage_candidate_bundle=not args.no_stage_bundle,
            catalog=catalog,
            runs_root=args.runs,
            actor=args.actor,
            scale_min=args.scale_min,
            scale_max=args.scale_max,
            **judge_gov_kwargs,
        ).execute()
        print(
            json.dumps(
                {"kind": "agentic", "metric": args.metric, "count": len(recorded), "assessments": recorded},
                indent=2,
            )
        )
        return

    if kind == "code":
        code_modes = sum(x is not None for x in (args.contains, args.regex, args.code_file))
        if code_modes != 1:
            raise ProveviError("provr judge --kind code requires exactly one of --contains, --regex, or --code-file")
        catalog = (
            _open_judge_catalog()
            if (
                args.config
                or args.tenant
                or args.reference_uri
                or args.answers_prefix
                or getattr(args, "node_cache", None)
            )
            else None
        )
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
            evaluator = _build_code_file_evaluator(
                args.code_file,
                store=store,
                metric_name=args.metric,
                rubric=args.rubric,
                scale_min=args.scale_min,
                scale_max=args.scale_max,
                reference_text=args.reference_text,
                reference_uri=args.reference_uri,
                answers_prefix=args.answers_prefix,
                catalog=catalog,
            )

        recorded = await run_judge_pass(
            store,
            run_ids=target_runs,
            metric_name=args.metric,
            rubric=args.rubric,
            evaluator=evaluator,
            catalog=catalog,
            runs_root=args.runs,
            actor=args.actor,
            scale_min=args.scale_min,
            scale_max=args.scale_max,
        )
        print(json.dumps({"metric": args.metric, "count": len(recorded), "assessments": recorded}, indent=2))
        return

    # kind == "rubric"
    if not args.model:
        raise ProveviError("provr judge --kind rubric requires --model")
    judge_spec = _make_llm_spec(
        f"judge-{args.metric}",
        "Grade the candidate run output strictly according to the rubric.",
        "Return concise JSON with keys score and rationale.",
    )
    catalog = _open_judge_catalog()
    recorded = await run_judge_pass(
        store,
        run_ids=target_runs,
        metric_name=args.metric,
        rubric=args.rubric,
        judge_spec=judge_spec,
        catalog=catalog,
        runs_root=args.runs,
        actor=args.actor,
        scale_min=args.scale_min,
        scale_max=args.scale_max,
        **judge_gov_kwargs,
    )
    print(json.dumps({"metric": args.metric, "count": len(recorded), "assessments": recorded}, indent=2))
    return


def cmd_show(args) -> int:
    """Execute the provr show subcommand by delegating to provevi."""
    return provevi.cli.cmd_show(args)


def cmd_verify(args) -> int:
    """Execute the provr verify subcommand by delegating to provevi."""
    return verify_command(args, "provr")


class _ExplicitRunsAction(argparse.Action):
    """Store a Path for --runs and mark that --runs was explicitly supplied on the CLI."""

    def __call__(
        self,
        parser: argparse.ArgumentParser,
        namespace: argparse.Namespace,
        values: Any,
        option_string: str | None = None,
    ) -> None:
        setattr(namespace, self.dest, Path(values))
        setattr(namespace, "_explicit_runs", True)


def _add_store_runs_overrides(parser: argparse.ArgumentParser) -> None:
    """Allow --store and --runs after a subcommand without overwriting top-level values."""
    parser.add_argument("--runs", type=Path, default=argparse.SUPPRESS, help="the runs root")
    parser.add_argument("--store", default=argparse.SUPPRESS, help="the evidence store: file or sqlite:///path")


def main(
    argv: list[str] | None = None,  # The arguments after provr; None reads them from the command line
) -> int:  # Exit code: 0 on success, 1 on run/verify/provrun/provevi/provcat error, 2 on evidence error
    """Run provr: parse the arguments and run the command.

    Bad arguments raise SystemExit(2), from argparse."""
    ap = argparse.ArgumentParser(prog="provr", description=__doc__.splitlines()[0])
    ap.add_argument("--runs", action=_ExplicitRunsAction, default=default_runs_root(), help="the runs root")
    ap.add_argument(
        "--store",
        help="the evidence store: file or sqlite:///path. For run, it takes the place of "
        "the run file's store; show and verify read the run from it",
    )
    sub = ap.add_subparsers(dest="cmd", required=True)

    # run
    r = sub.add_parser("run", help="run the agent in a run file")
    r.add_argument("runfile")
    _add_store_runs_overrides(r)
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
        help="the cataloged project URI (project://org/domain/env/name) this run belongs to",
    )
    r.add_argument(
        "--app",
        help="the 5-segment application URI (app://org/domain/env/proj/app_name)",
    )
    r.add_argument(
        "--profile-pin",
        help="resolved governance profile URI (profile://org/domain/env/name?at=commit:...) recorded on the run",
    )
    r.add_argument(
        "--parent-run",
        help="the ID of the run that started this one, which must be in the "
        "same evidence store; run_created records it",
    )
    r.add_argument(
        "--mock-response",
        help="inject mock_response into agent settings for offline deterministic testing",
    )
    r.add_argument(
        "--dry-run",
        action="store_true",
        help="validate the run file and resolve pins through the catalog without executing the LLM",
    )
    r.add_argument(
        "--executions-db",
        help="path to the sibling executions.db registry (default PROVEVI_EXECUTIONS_DB or beside store)",
    )
    r.add_argument(
        "--isolated",
        action="store_true",
        help="execute the run in an isolated subprocess worker with a clean allowlisted environment",
    )
    r.add_argument(
        "--code-dir",
        type=Path,
        help="dev-only local working tree directory for running an uncommitted code+pkg:// package",
    )
    r.add_argument(
        "--runtime",
        choices=["bwrap", "sandbox_exec", "none", "single_container", "docker"],
        help="execution runtime for code+pkg:// runs (docker is an alias for single_container)",
    )
    r.add_argument(
        "--container-image",
        help="container image:// URI or OCI reference overriding code.yaml runtime.container.image",
    )
    r.add_argument(
        "--surface",
        help="app access surface label checked against profile surfaces.allowed_surface_types (for example cli or api)",
    )
    r.add_argument(
        "--external-facing",
        action="store_true",
        help="mark this run as an external-facing surface checked against profile surfaces.external_facing_allowed",
    )
    r.add_argument(
        "--session-id",
        help="logical session ID linking related runs across a multi-turn conversation or request group",
    )
    r.add_argument(
        "--node-cache",
        type=Path,
        help="lock-free NodeBlobCache root directory used instead of the legacy catalog cache",
    )
    r.add_argument(
        "--allow-loopback-mcp",
        action="store_true",
        help="allow http://127.0.0.1 MCP upstreams in BrokerGateway for local development or demos",
    )
    r.add_argument(
        "--tools-dir",
        type=Path,
        help="folder of Python tool modules (each exporting TOOLS) loaded into ToolRegistry",
    )
    r.set_defaults(fn=cmd_run)

    # sweep
    sw = sub.add_parser("sweep", help="run a cartesian setups x models x questions DAG sweep")
    sw.add_argument("sweepfile")
    _add_store_runs_overrides(sw)
    sw.add_argument("--config", help="the provcat configuration")
    sw.add_argument("--tenant", help="the provcat tenant")
    sw.add_argument("--mode", choices=["strict", "lenient"], help="the evidence mode")
    sw.add_argument("--bundle-scheme", help="the provcat scheme that holds run bundles, for example run")
    sw.add_argument("--policy", help="the operator's telemetry policy file")
    sw.add_argument("--project", help="the cataloged project URI (project://org/domain/env/name) this sweep belongs to")
    sw.add_argument("--app", help="the application URI this sweep belongs to")
    sw.add_argument(
        "--profile-pin",
        help="resolved governance profile URI recorded on the sweep coordinator and cell runs",
    )
    sw.add_argument(
        "--no-skip-existing",
        action="store_true",
        help="execute every cell even when a matching completed run exists in the store",
    )
    sw.add_argument(
        "--max-parallel",
        type=int,
        default=1,
        help="maximum concurrent cells per topological wavefront (default 1)",
    )
    sw.add_argument(
        "--executions-db",
        help="path to the sibling executions.db registry (default PROVEVI_EXECUTIONS_DB or beside store)",
    )
    sw.add_argument(
        "--isolated",
        action="store_true",
        help="execute the sweep in an isolated subprocess worker with a clean allowlisted environment",
    )
    sw.add_argument(
        "--code-dir",
        type=Path,
        help="dev-only local working tree directory for running uncommitted code+pkg:// setups",
    )
    sw.add_argument(
        "--runtime",
        choices=["bwrap", "sandbox_exec", "none", "single_container", "docker"],
        help="execution runtime for code+pkg:// sweep setups",
    )
    sw.add_argument(
        "--surface",
        help="app access surface label checked against profile surfaces.allowed_surface_types",
    )
    sw.add_argument(
        "--external-facing",
        action="store_true",
        help="mark this sweep as an external-facing surface",
    )
    sw.add_argument(
        "--session-id",
        help="logical session ID linking the sweep coordinator and cell runs",
    )
    sw.add_argument(
        "--node-cache",
        type=Path,
        help="lock-free NodeBlobCache root directory used instead of the legacy catalog cache",
    )
    sw.add_argument(
        "--allow-loopback-mcp",
        action="store_true",
        help="allow http://127.0.0.1 MCP upstreams in BrokerGateway for local development or demos",
    )
    sw.add_argument(
        "--tools-dir",
        type=Path,
        help="folder of Python tool modules (each exporting TOOLS) loaded into ToolRegistry",
    )
    sw.set_defaults(fn=cmd_sweep)

    # executions list|show|cancel|reconcile
    ex = sub.add_parser("executions", help="list, inspect, cancel or reconcile orchestrator executions")
    ex_sub = ex.add_subparsers(dest="exec_cmd", required=True)
    ex_ls = ex_sub.add_parser("list", help="list executions recorded in executions.db")
    _add_store_runs_overrides(ex_ls)
    ex_ls.add_argument("--executions-db", help="path to executions.db")
    ex_ls.add_argument("--status", choices=["queued", "running", "completed", "failed", "cancelled"])
    ex_ls.add_argument("--kind", choices=list(EXECUTION_KINDS))
    ex_ls.add_argument("--limit", type=int, default=100)
    ex_ls.add_argument("--json", action="store_true", help="output JSON")
    ex_ls.set_defaults(fn=cmd_executions)

    ex_sh = ex_sub.add_parser("show", help="show one execution handle by ID")
    ex_sh.add_argument("execution_id", metavar="EXEC_ID")
    _add_store_runs_overrides(ex_sh)
    ex_sh.add_argument("--executions-db", help="path to executions.db")
    ex_sh.add_argument("--json", action="store_true", help="output JSON")
    ex_sh.set_defaults(fn=cmd_executions)

    ex_ca = ex_sub.add_parser("cancel", help="cancel a running, queued or parked execution")
    ex_ca.add_argument("execution_id", metavar="EXEC_ID")
    _add_store_runs_overrides(ex_ca)
    ex_ca.add_argument("--executions-db", help="path to executions.db")
    ex_ca.add_argument("--json", action="store_true", help="output JSON")
    ex_ca.set_defaults(fn=cmd_executions)

    ex_rc = ex_sub.add_parser(
        "reconcile", help="recover orphaned local and Docker executions and unfinished recoveries"
    )
    _add_store_runs_overrides(ex_rc)
    ex_rc.add_argument("--executions-db", help="path to executions.db")
    ex_rc.add_argument("--json", action="store_true", help="output JSON")
    ex_rc.set_defaults(fn=cmd_executions)

    # waits list|show|answer (import lazily so `provr run` applies telemetry policy before loading orchestrator/logfire)
    def _dispatch_waits(a: argparse.Namespace) -> int:
        """Lazily import and dispatch `provr waits`."""
        from ._hitl_cli import cmd_waits

        return cmd_waits(a, open_orchestrator=_open_cli_orchestrator, resolve_store_uri=_resolve_store_uri)

    def _dispatch_steer(a: argparse.Namespace) -> int:
        """Lazily import and dispatch `provr steer`."""
        from ._hitl_cli import cmd_steer

        return cmd_steer(a, open_orchestrator=_open_cli_orchestrator, resolve_store_uri=_resolve_store_uri)

    def _dispatch_attach(a: argparse.Namespace) -> int:
        """Lazily import and dispatch `provr attach`."""
        from ._hitl_cli import cmd_attach

        return cmd_attach(a, open_orchestrator=_open_cli_orchestrator, resolve_store_uri=_resolve_store_uri)

    def _add_hitl_target_args(parser: argparse.ArgumentParser) -> None:
        """Register shared local executions.db and remote provui target flags on a HITL subparser."""
        parser.add_argument("--executions-db", help="path to executions.db for local mode")
        parser.add_argument(
            "--store", default=argparse.SUPPRESS, help="evidence store URI used to resolve default executions.db"
        )
        parser.add_argument(
            "--runs",
            action=_ExplicitRunsAction,
            default=argparse.SUPPRESS,
            help="runs root folder used to resolve default executions.db",
        )
        parser.add_argument("--server", help="remote provui base URL (default PROVUI_URL)")
        parser.add_argument("--token", help="bearer token for remote provui server (default PROVUI_TOKEN)")
        parser.add_argument("--json", action="store_true", help="output JSON")

    wt = sub.add_parser("waits", help="list, inspect or answer HITL waits")
    wt_sub = wt.add_subparsers(dest="waits_cmd", required=True)
    wt_ls = wt_sub.add_parser("list", help="list HITL waits")
    wt_ls.add_argument(
        "--status", help="filter by wait status (active, approved, rejected, answered, timed_out, cancelled)"
    )
    wt_ls.add_argument("--execution-id", help="filter by execution ID")
    wt_ls.add_argument("--session-id", help="filter by session ID")
    wt_ls.add_argument(
        "--kind", help="filter by wait kind (approval, clarification, artifact_review, form, timer, external_event)"
    )
    wt_ls.add_argument("--required-role", help="filter by required role")
    wt_ls.add_argument("--limit", type=int, default=100, help="maximum waits to return (default 100)")
    _add_hitl_target_args(wt_ls)
    wt_ls.set_defaults(fn=_dispatch_waits)

    wt_sh = wt_sub.add_parser("show", help="show one HITL wait and its sanitized ui_doc")
    wt_sh.add_argument("wait_id", help="wait ID")
    _add_hitl_target_args(wt_sh)
    wt_sh.set_defaults(fn=_dispatch_waits)

    wt_an = wt_sub.add_parser("answer", help="resolve an active HITL wait interactively or with JSON")
    wt_an.add_argument("wait_id", help="wait ID")
    wt_an.add_argument(
        "--decision", choices=["approved", "rejected", "answered", "cancelled"], help="explicit decision"
    )
    wt_an.add_argument("--approve", action="store_true", help="approve an approval wait")
    wt_an.add_argument("--reject", action="store_true", help="reject an approval wait")
    wt_an.add_argument("--cancel", action="store_true", help="cancel the active wait")
    wt_an.add_argument("--comment", help="optional comment paired with --approve or --reject")
    wt_an.add_argument("--response-json", help="structured JSON response string matching the wait schema")
    wt_an.add_argument("--response-file", help="path to a JSON file containing the structured wait response")
    wt_an.add_argument("--no-resume", action="store_true", help="resolve without automatically resuming the execution")
    wt_an.add_argument("--actor", help="resolver actor recorded in local executions.db mode")
    wt_an.add_argument("--principal-id", help="resolver principal ID recorded in local executions.db mode")
    wt_an.add_argument("--role", action="append", help="resolver role(s) checked against required_roles in local mode")
    _add_hitl_target_args(wt_an)
    wt_an.set_defaults(fn=_dispatch_waits)

    # steer
    st = sub.add_parser("steer", help="list or enqueue durable steering messages for an execution")
    st.add_argument("execution_id", help="target execution ID (exec-...)")
    st.add_argument("message", nargs="?", help="steering instruction text (omit when using --list)")
    st.add_argument("--list", action="store_true", help="list unconsumed queued steering messages")
    st.add_argument("--idempotency-key", help="optional client idempotency key for safe retries")
    st.add_argument("--actor", help="author actor recorded in local executions.db mode")
    st.add_argument("--principal-id", help="author principal ID recorded in local executions.db mode")
    _add_hitl_target_args(st)
    st.set_defaults(fn=_dispatch_steer)

    # attach
    at = sub.add_parser("attach", help="tail semantic execution events and live wait notices")
    at.add_argument("execution_id", help="target execution ID (exec-...)")
    at.add_argument("--after", type=int, default=0, help="skip execution events up to this 0-based offset or seq")
    at.add_argument("--level", choices=["names", "usage", "bodies"], default="bodies", help="SSE visibility level")
    at.add_argument("--once", action="store_true", help="print currently available events and wait notices then exit")
    at.add_argument("--poll-interval", type=float, default=0.2, help="local poll interval in seconds (default 0.2)")
    at.add_argument("--timeout", type=float, default=None, help="optional wall-clock timeout in seconds")
    _add_hitl_target_args(at)
    at.set_defaults(fn=_dispatch_attach)

    # lint
    lt = sub.add_parser("lint", help="validate a sweep file's syntax, DAG and optional catalog references")
    lt.add_argument("sweepfile")
    lt.add_argument("--config", help="the provcat configuration for catalog reference checks")
    lt.add_argument("--tenant", help="the provcat tenant")
    lt.add_argument("--json", action="store_true", help="output lint result as JSON")
    lt.set_defaults(fn=cmd_lint)

    # dag
    dg = sub.add_parser("dag", help="render a sweep file's question DAG as Mermaid, text or JSON")
    dg.add_argument("sweepfile")
    dg.add_argument(
        "--format",
        choices=["mermaid", "text", "json"],
        default="mermaid",
        help="output format (default mermaid)",
    )
    dg.set_defaults(fn=cmd_dag)

    # rerun-spec
    rr = sub.add_parser("rerun-spec", help="output a runnable run.yaml reconstructed from a past run")
    rr.add_argument("run_id", metavar="RUN_ID", help="recorded run ID (or run folder path with FileStore)")
    _add_store_runs_overrides(rr)
    rr.add_argument("--json", action="store_true", help="output JSON instead of YAML")
    rr.set_defaults(fn=cmd_rerun_spec)

    # model list|show|write
    md = sub.add_parser("model", help="list, show or write cataloged model:// manifests")
    md_sub = md.add_subparsers(dest="model_cmd", required=True)
    md_ls = md_sub.add_parser("list", help="list registered model:// manifests in the catalog")
    md_ls.add_argument("--config", help="the provcat configuration")
    md_ls.add_argument("--tenant", help="the provcat tenant")
    md_ls.add_argument("--json", action="store_true", help="output JSON")
    md_ls.set_defaults(fn=cmd_model)

    md_sh = md_sub.add_parser("show", help="show one model:// manifest from the catalog")
    md_sh.add_argument("uri", help="logical model:// URI")
    md_sh.add_argument("--config", help="the provcat configuration")
    md_sh.add_argument("--tenant", help="the provcat tenant")
    md_sh.add_argument("--json", action="store_true", help="output JSON")
    md_sh.set_defaults(fn=cmd_model)

    md_wr = md_sub.add_parser("write", help="validate and commit a model.yaml manifest to the catalog")
    md_wr.add_argument("uri", help="target unpinned model:// folder or model.yaml URI")
    md_wr.add_argument("--file", help="path to a local model.yaml manifest file")
    md_wr.add_argument("-m", "--message", default="commit model", help="commit message on versioned stores")
    md_wr.add_argument("--config", help="the provcat configuration")
    md_wr.add_argument("--tenant", help="the provcat tenant")
    md_wr.add_argument(
        "--provider",
        help="model provider (openai, anthropic, azure-foundry, aws-bedrock, gcp-vertex, local)",
    )
    md_wr.add_argument("--pinned-model-id", help="exact serving snapshot model ID")
    md_wr.add_argument("--backend", help="preferred provrun backend (litellm or pydantic-ai)")
    md_wr.add_argument(
        "--endpoint-kind",
        help="serving endpoint kind (direct, openai_compatible, azure_foundry, bedrock, vertex)",
    )
    md_wr.add_argument("--base-url", help="serving endpoint http(s) base URL")
    md_wr.add_argument(
        "--credential-ref",
        help=(
            "credential reference (env:VAR, local-vault:KEY, azure-kv:VAULT/SECRET, "
            "or auth-file:PATH; vault:/role: reserved)"
        ),
    )
    md_wr.add_argument("--allowed-env", action="append", help="permitted environment name (repeatable)")
    md_wr.add_argument("--json", action="store_true", help="output JSON")
    md_wr.set_defaults(fn=cmd_model)

    # agent list|show|write
    ag = sub.add_parser("agent", help="list, show or write cataloged agent:// manifests")
    ag_sub = ag.add_subparsers(dest="agent_cmd", required=True)
    ag_ls = ag_sub.add_parser("list", help="list registered agent:// manifests in the catalog")
    ag_ls.add_argument("--config", help="the provcat configuration")
    ag_ls.add_argument("--tenant", help="the provcat tenant")
    ag_ls.add_argument("--json", action="store_true", help="output JSON")
    ag_ls.set_defaults(fn=cmd_agent)

    ag_sh = ag_sub.add_parser("show", help="show one agent:// manifest from the catalog")
    ag_sh.add_argument("uri", help="logical agent:// URI")
    ag_sh.add_argument("--config", help="the provcat configuration")
    ag_sh.add_argument("--tenant", help="the provcat tenant")
    ag_sh.add_argument("--json", action="store_true", help="output JSON")
    ag_sh.set_defaults(fn=cmd_agent)

    ag_wr = ag_sub.add_parser("write", help="validate and commit an agent.yaml manifest to the catalog")
    ag_wr.add_argument("uri", help="target unpinned agent:// folder or agent.yaml URI")
    ag_wr.add_argument("--file", help="path to a local agent.yaml manifest file")
    ag_wr.add_argument("-m", "--message", default="commit agent", help="commit message on versioned stores")
    ag_wr.add_argument("--config", help="the provcat configuration")
    ag_wr.add_argument("--tenant", help="the provcat tenant")
    ag_wr.add_argument("--model", help="model:// URI or bare model identifier")
    ag_wr.add_argument("--system-prompt", help="prompt:// URI or literal system instructions")
    ag_wr.add_argument("--skill", action="append", help="skill:// folder URI (repeatable)")
    ag_wr.add_argument("--tool", action="append", help="allowed tool name (repeatable)")
    ag_wr.add_argument("--json", action="store_true", help="output JSON")
    ag_wr.set_defaults(fn=cmd_agent)

    # images list|show|register|import|refresh|uri
    from .cli_images import add_images_subparser

    add_images_subparser(sub)

    # judge
    jd = sub.add_parser("judge", help="score completed runs with code, rubric, reference, agentic or Elo judges")
    jd.add_argument("run_ids", nargs="*", metavar="RUN", help="target run IDs to evaluate")
    _add_store_runs_overrides(jd)
    jd.add_argument("--experiment", metavar="URI", help="evaluate all completed runs of this experiment URI")
    jd.add_argument("--metric", help="assessment metric name, such as accuracy or grounded")
    jd.add_argument("--question", help="question key for --kind elo pairwise votes (falls back to --metric)")
    jd.add_argument(
        "--kind",
        choices=["rubric", "code", "reference", "agentic", "elo"],
        help="judge mode (default auto-inferred from flags)",
    )
    jd.add_argument("--rubric", default="", help="grading rubric text recorded in assessment metadata")
    jd.add_argument("--contains", help="deterministic case-insensitive substring check")
    jd.add_argument("--regex", help="deterministic regular-expression check")
    jd.add_argument(
        "--code-file",
        help="Python file defining judge(*, response, ...) or evaluate(text, row) for code judging",
    )
    jd.add_argument("--model", help="LLM judge model identifier or model:// URI")
    jd.add_argument("--answers-prefix", help="catalog answer:// folder prefix for --kind reference")
    jd.add_argument("--reference-uri", help="single catalog answer:// URI for --kind reference")
    jd.add_argument("--reference-text", help="inline reference answer text for --kind reference")
    jd.add_argument("--tools", action="append", help="tool names for --kind agentic (repeatable or comma-separated)")
    jd.add_argument(
        "--no-stage-bundle",
        action="store_true",
        help="do not stage candidate pinned_bundle under /input/candidate for --kind agentic",
    )
    jd.add_argument(
        "--backend",
        default=None,
        help="agent backend for LLM judges (default litellm, or pydantic-ai for agentic with --tools)",
    )
    jd.add_argument("--instructions", help="optional system instructions for LLM judges")
    jd.add_argument("--mock-response", help="optional mock response for offline LLM judge testing")
    jd.add_argument("--config", help="the provcat configuration for catalog/LLM judges")
    jd.add_argument("--tenant", help="the provcat tenant for catalog/LLM judges")
    jd.add_argument("--mode", choices=["strict", "lenient"], help="the evidence mode for LLM judge runs")
    jd.add_argument("--bundle-scheme", help="the provcat bundle scheme for LLM judge runs")
    jd.add_argument("--policy", help="the operator's telemetry policy file for LLM judge runs")
    jd.add_argument("--project", help="cataloged project:// URI governing LLM judge runs")
    jd.add_argument("--app", help="5-segment app:// URI governing LLM judge runs")
    jd.add_argument("--profile-pin", help="resolved governance profile:// pin for LLM judge runs")
    jd.add_argument("--surface", help="app access surface label for LLM judge runs")
    jd.add_argument("--external-facing", action="store_true", help="mark judge pass as external-facing")
    jd.add_argument(
        "--runtime",
        choices=["bwrap", "sandbox_exec", "none", "single_container", "docker"],
        help="execution runtime for LLM judge runs",
    )
    jd.add_argument("--session-id", help="logical session ID linking LLM judge runs")
    jd.add_argument("--node-cache", type=Path, help="lock-free NodeBlobCache root directory")
    jd.add_argument(
        "--allow-loopback-mcp",
        action="store_true",
        help="allow http://127.0.0.1 MCP upstreams in BrokerGateway during LLM judge runs",
    )
    jd.add_argument("--actor", default="judge@local", help="actor recorded on judge runs and assessments")
    jd.add_argument("--scale-min", type=float, default=0.0, help="lower bound of numeric score scale (default 0.0)")
    jd.add_argument("--scale-max", type=float, default=1.0, help="upper bound of numeric score scale (default 1.0)")
    jd.add_argument(
        "--executions-db",
        help="path to the sibling executions.db registry (default PROVEVI_EXECUTIONS_DB or beside store)",
    )
    jd.set_defaults(fn=cmd_judge)

    # show & verify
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
