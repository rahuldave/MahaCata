"""Isolated out-of-process worker CLI for provui run and tour jobs."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import os
import re
import signal
import socket
import subprocess
import sys
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

from provcat import (
    AccessDenied,
    Catalog,
    ConfigError,
    EmptyConfig,
    NotFound,
    ResolveError,
    Store,
    StoreError,
    UriError,
    open_config,
)
from provevi import ProveviError, QueryableEvidenceStore, SqliteStore, project_of_app, read_app, read_project
from provevi.mlflow_copy import copy_run
from provevi.telemetry import TelemetryPolicy, normal_endpoint
from provrun import (
    AgentSpec,
    AgenticJudge,
    EloJudge,
    ExecutionFencedError,
    ExecutionReporter,
    HttpExecutionClient,
    ReferenceJudge,
    RunFile,
    RunSettings,
    SweepSpec,
    build_execution_reporter,
    run_judge_pass,
    run_sweep,
    start_run,
)

from provrun.backends import backend_supports, judge_backends, load_backend

from .errors import ProvuiError
from .jobs import _append_done_if_missing
from .tours import get_tour

__all__ = ["main"]

_UNROOTED_MSG = "unrooted file:// stores are not accessible via the web API; configure a rooted store"
_TEMPLATE_FIELD_RE = re.compile(r"\{([^}]+)\}")
_METRIC_NAME_RE = re.compile(r"^[A-Za-z0-9._-]{1,64}\Z")
_ALLOWED_JUDGE_BACKENDS = judge_backends()
_MAX_REGEX_LEN = 256
_MAX_JUDGE_TEXT_CHARS = 64 * 1024
_MAX_REGEX_REPEAT_BOUND = 64
_MAX_REGEX_QUANTIFIERS = 2


def _validate_safe_regex(pattern: str) -> re.Pattern[str]:
    """Validate and compile a linear-time-bounded regex pattern via strict AST allowlist."""
    import re._parser as sre_parse

    if not pattern:
        raise ProvuiError("regex pattern must be non-empty")
    if len(pattern) > _MAX_REGEX_LEN:
        raise ProvuiError(f"regex pattern exceeds maximum length of {_MAX_REGEX_LEN} characters")
    try:
        parsed = sre_parse.parse(pattern)
    except re.error as exc:
        raise ProvuiError(f"invalid regex: {exc}") from exc

    safe_leaves = frozenset(
        {
            sre_parse.LITERAL,
            sre_parse.NOT_LITERAL,
            sre_parse.ANY,
            sre_parse.AT,
            sre_parse.IN,
            sre_parse.CATEGORY,
            sre_parse.RANGE,
            sre_parse.NEGATE,
        }
    )
    unbounded_repeats = 0
    total_quantifiers = 0
    repeat_product = 1

    def _walk(nodes: Any, *, inside_repeat: bool) -> None:
        """Recursively verify parsed regex AST nodes against the safe subset."""
        nonlocal unbounded_repeats, total_quantifiers, repeat_product
        for op, av in nodes:
            if op in safe_leaves:
                continue
            if op in (sre_parse.MAX_REPEAT, sre_parse.MIN_REPEAT):
                _min_r, max_r, sub = av
                if inside_repeat:
                    raise ProvuiError("regex pattern uses disallowed nested quantifiers")
                total_quantifiers += 1
                if total_quantifiers > _MAX_REGEX_QUANTIFIERS:
                    raise ProvuiError(f"regex pattern exceeds {_MAX_REGEX_QUANTIFIERS} quantifiers")
                if max_r == sre_parse.MAXREPEAT:
                    unbounded_repeats += 1
                    if unbounded_repeats > 1:
                        raise ProvuiError("regex pattern allows at most one unbounded quantifier")
                else:
                    if max_r > _MAX_REGEX_REPEAT_BOUND:
                        raise ProvuiError(f"regex repeat bound exceeds {_MAX_REGEX_REPEAT_BOUND}")
                    repeat_product *= max(1, int(max_r))
                    if repeat_product > _MAX_REGEX_REPEAT_BOUND:
                        raise ProvuiError("regex chained repeat bounds are too large")
                if unbounded_repeats >= 1 and total_quantifiers > 1:
                    raise ProvuiError(
                        "regex pattern cannot combine an unbounded quantifier with additional quantifiers"
                    )
                _walk(sub, inside_repeat=True)
            elif op == sre_parse.SUBPATTERN:
                _walk(av[3], inside_repeat=inside_repeat)
            elif op == sre_parse.BRANCH:
                if inside_repeat:
                    raise ProvuiError("regex pattern disallows alternation inside a quantifier")
                for branch in av[1]:
                    _walk(branch, inside_repeat=inside_repeat)
            else:
                raise ProvuiError(f"regex pattern uses disallowed construct {op}")

    _walk(parsed, inside_repeat=False)
    try:
        return re.compile(pattern)
    except re.error as exc:  # pragma: no cover - sre_parse already validated
        raise ProvuiError(f"invalid regex: {exc}") from exc


def _scrub_paths(
    message: str,
    *paths: Path | str | None,
    extra: tuple[tuple[str, str], ...] = (),
) -> str:
    """Redact local filesystem paths and sensitive URIs from message in longest-first order."""
    pairs: dict[str, str] = {}
    for raw, repl in extra:
        if raw:
            pairs[raw] = repl
    for item in paths:
        if item is None:
            continue
        raw_s = str(item)
        if raw_s:
            pairs.setdefault(raw_s, "<path>")
        try:
            res_s = str(Path(item).resolve())
            if res_s:
                pairs.setdefault(res_s, "<path>")
        except OSError:  # pragma: no cover - defensive path resolution
            pass
    out = message
    for raw in sorted(pairs, key=len, reverse=True):
        out = out.replace(raw, pairs[raw])
    return out


class _BlockedFileStore(Store):
    """Store guard replacing unrooted file:// stores in worker catalogs so host I/O is impossible."""

    driver = "file"
    refs_in_path = True
    is_local_file = True

    def _deny(self, *_args: Any, **_kwargs: Any) -> Any:
        """Raise AccessDenied for any catalog I/O targeting an unrooted host file:// store."""
        raise AccessDenied(_UNROOTED_MSG)

    pin = stat = list = fetch = read = put = delete = _deny


def _is_unrooted_file(store: Any) -> bool:
    """Return True when a provcat store uses the file driver without a confined root."""
    is_local = bool(getattr(store, "is_local_file", getattr(store, "driver", None) == "file"))
    return is_local and not (getattr(store, "options", None) or {}).get("root")


def _target_is_unrooted_file(
    cat: Catalog,
    target: Any,
    known_parts: dict[str, str] | None = None,
) -> bool:
    """Return True when a scheme or entry target string points at an unrooted file:// store."""
    if not isinstance(target, str):
        return False
    clean = target.strip()
    if clean.lower().startswith("file:"):
        return True
    if "://" not in clean:
        return False
    store_tpl = clean.split("://", 1)[0]
    if "{" not in store_tpl:
        store = cat.stores.get(store_tpl)
        return store is not None and _is_unrooted_file(store)
    parts_map = known_parts or {}
    pattern_parts: list[str] = []
    pos = 0
    for match in _TEMPLATE_FIELD_RE.finditer(store_tpl):
        pattern_parts.append(re.escape(store_tpl[pos : match.start()]))
        field = match.group(1)
        pattern_parts.append(re.escape(parts_map[field]) if field in parts_map else r"[a-zA-Z0-9._+-]+")
        pos = match.end()
    pattern_parts.append(re.escape(store_tpl[pos:]))
    store_re = re.compile("^" + "".join(pattern_parts) + "$")
    return any(store_re.fullmatch(name) and _is_unrooted_file(store) for name, store in cat.stores.items())


def _assert_uri_confined(cat: Catalog, uri: str) -> None:
    """Raise ProvuiError if uri resolves to or targets an unrooted host file:// store."""
    clean = uri.strip()
    if clean.lower().startswith("file:"):
        raise ProvuiError(_UNROOTED_MSG)
    base = clean.split("?", 1)[0].strip()
    candidates = (clean, base) if clean != base else (clean,)
    for candidate in candidates:
        try:
            resolved = cat.resolve(candidate)
        except (UriError, ResolveError, NotFound, ConfigError, StoreError, AccessDenied):
            continue
        store = cat.stores.get(resolved.physical.scheme)
        if store is not None and _is_unrooted_file(store):
            raise ProvuiError(_UNROOTED_MSG)


def _assert_bundle_scheme_confined(cat: Catalog, rf: RunFile, *, inherited_exp: str | None = None) -> None:
    """Raise ProvuiError if rf.settings.bundle_scheme targets an unrooted host file:// store."""
    from provrun.context import bundle_scope_for
    from provrun.errors import RunSettingError

    scheme = rf.settings.bundle_scheme
    if not scheme:
        return
    if scheme.lower() == "file":
        raise ProvuiError(_UNROOTED_MSG)
    direct_store = cat.stores.get(scheme)
    if direct_store is not None and _is_unrooted_file(direct_store):
        raise ProvuiError(_UNROOTED_MSG)
    try:
        b_dom, b_env, b_proj, b_exp = bundle_scope_for(
            rf.experiment or inherited_exp,
            rf.project,
            org=rf.settings.org,
            domain=rf.settings.domain,
            env=rf.settings.env,
        )
    except RunSettingError as exc:
        raise ProvuiError(str(exc)) from None
    known = {
        "org": rf.settings.org,
        "domain": b_dom,
        "env": b_env,
        "project": b_proj,
        "experiment": b_exp,
    }
    cfg = cat.config if isinstance(cat.config, dict) else {}
    scheme_cfg = (cfg.get("schemes") or {}).get(scheme)
    if isinstance(scheme_cfg, dict) and _target_is_unrooted_file(cat, scheme_cfg.get("target"), known):
        raise ProvuiError(_UNROOTED_MSG)
    for entry_key, entry_val in (cfg.get("entries") or {}).items():
        if isinstance(entry_key, str) and entry_key.startswith(f"{scheme}://"):
            target = entry_val.get("target") if isinstance(entry_val, dict) else entry_val
            if _target_is_unrooted_file(cat, target, known):
                raise ProvuiError(_UNROOTED_MSG)
    probe = f"{scheme}://{rf.settings.org}/{b_dom}/{b_env}/{b_proj}/{b_exp}/run-20000101T000000Z-00000000"
    _assert_uri_confined(cat, probe)
    _assert_uri_confined(cat, f"{probe}/evidence/events.jsonl")


def _resolve_owner_project_uri(
    project_uri: str | None,
    app_uri: str | None,
    store: QueryableEvidenceStore | None = None,  # Retained as optional unused arg for call-site convenience
) -> str | None:
    """Return the owning ``project://`` URI from ``project_uri`` or a 5-segment ``app://`` URI."""
    del store
    if isinstance(project_uri, str) and project_uri.strip():
        return project_uri.strip()
    if not isinstance(app_uri, str) or not app_uri.strip():
        return None
    try:
        return project_of_app(app_uri.strip())
    except ProveviError:
        return None


def _resolve_inherited_experiment(
    catalog: Catalog,
    project_uri: str | None,
    app_uri: str | None,
) -> str | None:
    """Resolve inherited default_experiment from app config first, then owning project config."""
    if isinstance(app_uri, str) and app_uri.strip():
        try:
            app_rec = read_app(catalog, app_uri.strip())
            if app_rec.app.default_experiment is not None:
                return app_rec.app.default_experiment
        except (ProveviError, UriError, ConfigError, StoreError, NotFound):
            pass
    owner_project = _resolve_owner_project_uri(project_uri, app_uri)
    if owner_project:
        try:
            return read_project(catalog, owner_project).project.default_experiment
        except (ProveviError, UriError, ConfigError, StoreError, NotFound):
            return None
    return None


def _expand_code_pkg_uris(
    cat: Catalog,
    code_pkg_uri: str,
    *,
    settings: Mapping[str, Any],
    env: str,
    runtime: str | None = None,
    mode: str | None = None,
    read_code_manifests: bool = True,
) -> list[str]:
    """Confine a ``code+pkg://`` folder/manifest and return its transitive ``image://`` and source URIs."""
    clean_val = code_pkg_uri.strip()
    _, c_with_sel, c_base = _manifest_folder_and_file_uris(clean_val, "code.yaml")
    out = [clean_val, c_with_sel, c_base]
    _assert_uri_confined(cat, clean_val)
    _assert_uri_confined(cat, c_with_sel)
    _assert_uri_confined(cat, c_base)
    if not read_code_manifests:
        return out
    from provrun.code_pkg import read_code_pkg
    from provrun.errors import RunSettingError

    try:
        manifest = read_code_pkg(cat, clean_val, mode="lenient")
    except RunSettingError as exc:
        if "cannot read code package" not in str(exc):
            raise ProvuiError(str(exc)) from None
        return out
    from provrun.runner import _normalize_runtime_name, _select_code_runtime

    eff_mode = mode or ("strict" if env != "dev" else "lenient")
    try:
        norm_rt = _normalize_runtime_name(runtime) if runtime is not None else None
        eff_rt = _select_code_runtime(
            manifest,
            dict(settings),
            explicit_runtime=norm_rt,
            mode=eff_mode,
        )
    except RunSettingError:
        eff_rt = None
    if manifest.container is not None and manifest.container.image.startswith("image://"):
        img_folder, img_file, img_sel_less = _manifest_folder_and_file_uris(manifest.container.image, "image.yaml")
        out.extend((img_folder, img_file, img_sel_less))
    if manifest.workspace_uri and "://" in manifest.workspace_uri:
        out.append(manifest.workspace_uri)
    for lm_u in manifest.llm_models:
        if "://" in lm_u:
            out.append(lm_u)
            if lm_u.startswith("model://"):
                lm_folder, lm_file_sel, lm_file_base = _manifest_folder_and_file_uris(lm_u, "model.yaml")
                out.extend((lm_folder, lm_file_sel, lm_file_base))
    if (
        eff_rt != "single_container"
        or manifest.container is None
        or manifest.container.attestation in (None, "mounted_source")
    ):
        out.append(manifest.source.repo)
        out.append(manifest.source.pinned_source_uri())
    return list(dict.fromkeys(out))


def _assert_run_file_confined(
    cat: Catalog,
    rf: RunFile,
    inherited_exp: str | None = None,
    *,
    read_code_manifests: bool = True,
    runtime: str | None = None,
    mode: str | None = None,
) -> None:
    """Raise ProvuiError if any URI or bundle_scheme in rf targets an unrooted host file:// store."""
    _assert_bundle_scheme_confined(cat, rf, inherited_exp=inherited_exp)
    uris: list[str] = [inp.uri for inp in rf.agent.inputs]
    uris.extend(rf.settings.allow)
    uris.extend(rf.agent.skills)
    uris.extend(rf.agent.provcat_ro_prefixes)
    for mcp_uri in rf.agent.mcp_servers:
        uris.append(mcp_uri)
        _, m_with_sel, m_base = _manifest_folder_and_file_uris(mcp_uri, "mcp.yaml")
        uris.extend([m_with_sel, m_base])
    for llm_uri in rf.agent.llm_models:
        uris.append(llm_uri)
        if llm_uri.startswith("model://"):
            lm_f, lm_with_sel, lm_base = _manifest_folder_and_file_uris(llm_uri, "model.yaml")
            uris.extend([lm_f, lm_with_sel, lm_base])
    for field_val in (
        rf.project,
        rf.app,
        rf.agent.model,
        rf.agent.prompt,
        rf.agent.instructions,
        rf.agent.workspace_uri,
        rf.agent.code_runtime_image,
        rf.agent.code_pkg_uri,
        rf.agent.rlm_default_model,
        rf.agent.settings.get("code_pkg"),
    ):
        if isinstance(field_val, str) and "://" in field_val:
            clean_val = field_val.strip()
            uris.append(clean_val)
            if clean_val.startswith("image://"):
                im_f, im_with_sel, im_base = _manifest_folder_and_file_uris(clean_val, "image.yaml")
                uris.extend([im_f, im_with_sel, im_base])
            elif clean_val.startswith("model://"):
                lm_f, lm_with_sel, lm_base = _manifest_folder_and_file_uris(clean_val, "model.yaml")
                uris.extend([lm_f, lm_with_sel, lm_base])
            elif clean_val.startswith("code+pkg://"):
                uris.extend(
                    _expand_code_pkg_uris(
                        cat,
                        clean_val,
                        settings=rf.agent.settings,
                        env=rf.settings.env,
                        runtime=runtime,
                        mode=mode,
                        read_code_manifests=read_code_manifests,
                    )
                )
    exp_uri = rf.experiment or inherited_exp
    if exp_uri:
        uris.append(exp_uri)
        exp_base, _, exp_qs = exp_uri.partition("?")
        exp_yaml = f"{exp_base.rstrip('/')}/experiment.yaml"
        uris.append(f"{exp_yaml}?{exp_qs}" if exp_qs else exp_yaml)
        uris.append(f"{exp_yaml}?at=commit:0000000")
    for uri in uris:
        _assert_uri_confined(cat, uri)


def _manifest_folder_and_file_uris(raw_uri: str, filename: str) -> tuple[str, str, str]:
    """Return ``(folder_uri, file_uri_with_sel, file_uri_selectorless)`` for a manifest folder or file URI."""
    from provcat import UriError, parse

    cleaned = raw_uri.strip()
    try:
        parsed = parse(cleaned)
    except UriError:
        base = cleaned.split("?", 1)[0].rstrip("/")
        return base, f"{base}/{filename}", f"{base}/{filename}"
    sel_less = str(parsed.with_selector(None)).rstrip("/")
    if parsed.segments and parsed.segments[-1].lower() == filename.lower():
        folder = sel_less[: -(len(parsed.segments[-1]) + 1)]
    else:
        folder = sel_less
    file_base = f"{folder}/{filename}"
    if parsed.selector is not None:
        _, _, qs = cleaned.partition("?")
        file_with_sel = f"{file_base}?{qs}" if qs else file_base
    else:
        file_with_sel = file_base
    return folder, file_with_sel, file_base


def _expand_agent_manifest_uris(
    cat: Catalog,
    agent_uri: str,
    *,
    has_model_override: bool = False,
    has_instr_override: bool = False,
    has_skills_override: bool = False,
    has_mcp_override: bool = False,
    has_ro_override: bool = False,
    has_llm_models_override: bool = False,
    has_code_runtime_image_override: bool = False,
    has_code_pkg_uri_override: bool = False,
    has_rlm_default_model_override: bool = False,
    out_has_ro: list[bool] | None = None,
) -> list[str]:
    """Read a confined agent.yaml manifest (resolving stage pins and file entries) and return active transitive URIs."""
    from provcat import parse
    from provrun import parse_agent_manifest

    clean_ref = agent_uri.strip()
    folder_uri, file_with_sel, file_base = _manifest_folder_and_file_uris(clean_ref, "agent.yaml")
    _assert_uri_confined(cat, clean_ref)
    _assert_uri_confined(cat, folder_uri)
    _assert_uri_confined(cat, file_with_sel)
    _assert_uri_confined(cat, file_base)
    fs = cat.fs(register=False)
    try:
        pinned = fs.pin(clean_ref)
    except AccessDenied as exc:
        raise ProvuiError(str(exc)) from None
    except (FileNotFoundError, NotFound, ResolveError, StoreError, UriError, ConfigError):
        return []
    _assert_uri_confined(cat, pinned)
    try:
        if fs.isdir(pinned):
            target_uri = str(parse(pinned).child("agent.yaml"))
            _assert_uri_confined(cat, target_uri)
        else:
            target_uri = pinned
        with fs.open(target_uri, "rb") as fh:
            raw = fh.read()
        manifest = parse_agent_manifest(raw, uri=folder_uri)
    except ProvuiError:
        raise
    except AccessDenied as exc:
        raise ProvuiError(str(exc)) from None
    except Exception:
        return []
    transitive: list[str] = []
    if not has_model_override and "://" in manifest.model:
        transitive.append(manifest.model)
        if manifest.model.startswith("model://"):
            mf, mfile_sel, mfile_base = _manifest_folder_and_file_uris(manifest.model, "model.yaml")
            transitive.extend([mf, mfile_sel, mfile_base])
    if not has_instr_override and manifest.system_prompt and "://" in manifest.system_prompt:
        transitive.append(manifest.system_prompt)
    if not has_skills_override:
        for sk in manifest.skills:
            if "://" in sk:
                transitive.append(sk)
    if not has_mcp_override:
        for mcp_u in manifest.mcp_servers:
            if "://" in mcp_u:
                transitive.append(mcp_u)
                if mcp_u.startswith("mcp://"):
                    mf_m, mfile_sel_m, mfile_base_m = _manifest_folder_and_file_uris(mcp_u, "mcp.yaml")
                    transitive.extend([mf_m, mfile_sel_m, mfile_base_m])
    if not has_ro_override:
        for ro_u in manifest.provcat_ro_prefixes:
            if "://" in ro_u:
                transitive.append(ro_u)
                if out_has_ro is not None:
                    out_has_ro.append(True)
    if not has_llm_models_override:
        for lm_u in manifest.llm_models:
            if "://" in lm_u:
                transitive.append(lm_u)
                if lm_u.startswith("model://"):
                    mf_l, mfile_sel_l, mfile_base_l = _manifest_folder_and_file_uris(lm_u, "model.yaml")
                    transitive.extend([mf_l, mfile_sel_l, mfile_base_l])
    if not has_code_runtime_image_override and manifest.code_runtime_image and "://" in manifest.code_runtime_image:
        transitive.append(manifest.code_runtime_image)
        if manifest.code_runtime_image.startswith("image://"):
            im_f, im_sel, im_base = _manifest_folder_and_file_uris(manifest.code_runtime_image, "image.yaml")
            transitive.extend([im_f, im_sel, im_base])
    if not has_code_pkg_uri_override and manifest.code_pkg_uri and "://" in manifest.code_pkg_uri:
        transitive.append(manifest.code_pkg_uri)
    if not has_rlm_default_model_override and manifest.rlm_default_model and "://" in manifest.rlm_default_model:
        transitive.append(manifest.rlm_default_model)
        if manifest.rlm_default_model.startswith("model://"):
            rm_f, rm_sel, rm_base = _manifest_folder_and_file_uris(manifest.rlm_default_model, "model.yaml")
            transitive.extend([rm_f, rm_sel, rm_base])
    return list(dict.fromkeys(transitive))


def _assert_sweep_confined(
    cat: Catalog,
    spec: SweepSpec,
    *,
    bundle_scheme_override: str | None = None,
    inherited_exp: str | None = None,
    runtime: str | None = None,
    mode: str | None = None,
) -> None:
    """Raise ProvuiError if any URI or bundle_scheme in a SweepSpec targets an unrooted file:// store."""
    eff_scheme = bundle_scheme_override or spec.settings.bundle_scheme
    if eff_scheme:
        dummy_rf = RunFile(
            settings=spec.settings.__class__(
                org=spec.settings.org,
                domain=spec.settings.domain,
                env=spec.settings.env,
                actor=spec.settings.actor,
                bundle_scheme=eff_scheme,
            ),
            agent=AgentSpec(name="probe", backend="litellm", model="openai/gpt-4o-mini", prompt="probe"),
            project=spec.project,
            experiment=spec.experiment,
        )
        _assert_bundle_scheme_confined(cat, dummy_rf, inherited_exp=inherited_exp)
    uris: list[str] = list(spec.settings.allow)
    for owner_uri in (spec.project, spec.app):
        if owner_uri and "://" in owner_uri:
            uris.append(owner_uri)
    for setup in spec.setups:
        setup_rt = setup.runtime or runtime
        raw_cp = setup.settings.get("code_pkg") if isinstance(setup.settings, dict) else None
        setup_code_uris: list[str] = []
        if setup.model.strip().startswith("code+pkg://"):
            setup_code_uris.append(setup.model.strip())
        if isinstance(raw_cp, str) and raw_cp.strip().startswith("code+pkg://"):
            setup_code_uris.append(raw_cp.strip())
        if getattr(setup, "code_pkg_uri", None) and str(setup.code_pkg_uri).strip().startswith("code+pkg://"):
            setup_code_uris.append(str(setup.code_pkg_uri).strip())
        if setup.agent and "://" in setup.agent:
            af, afile_sel, afile_base = _manifest_folder_and_file_uris(setup.agent, "agent.yaml")
            uris.extend([setup.agent, af, afile_sel, afile_base])
            expanded = _expand_agent_manifest_uris(
                cat,
                setup.agent,
                has_model_override=bool(setup.model),
                has_instr_override=bool(setup.instructions),
                has_skills_override=bool(setup.skills),
                has_mcp_override=bool(getattr(setup, "mcp_servers", ())),
                has_ro_override=bool(getattr(setup, "provcat_ro_prefixes", ())),
                has_llm_models_override=bool(getattr(setup, "llm_models", ())),
                has_code_runtime_image_override=bool(getattr(setup, "code_runtime_image", None)),
                has_code_pkg_uri_override=bool(getattr(setup, "code_pkg_uri", None)),
                has_rlm_default_model_override=bool(getattr(setup, "rlm_default_model", None)),
            )
            for exp_u in expanded:
                if exp_u.strip().startswith("code+pkg://"):
                    setup_code_uris.append(exp_u.strip())
            uris.extend(expanded)
        for cp_u in dict.fromkeys(setup_code_uris):
            uris.extend(
                _expand_code_pkg_uris(
                    cat,
                    cp_u,
                    settings=setup.settings,
                    env=spec.settings.env,
                    runtime=setup_rt,
                    mode=mode,
                )
            )
        if "://" in setup.model:
            uris.append(setup.model)
            if setup.model.startswith("model://"):
                mf, mfile_sel, mfile_base = _manifest_folder_and_file_uris(setup.model, "model.yaml")
                uris.extend([mf, mfile_sel, mfile_base])
        if setup.instructions and "://" in setup.instructions:
            uris.append(setup.instructions)
        if getattr(setup, "workspace_uri", None) and "://" in str(setup.workspace_uri):
            uris.append(str(setup.workspace_uri))
        if getattr(setup, "code_runtime_image", None) and "://" in str(setup.code_runtime_image):
            cri_u = str(setup.code_runtime_image).strip()
            uris.append(cri_u)
            if cri_u.startswith("image://"):
                im_f, im_sel, im_base = _manifest_folder_and_file_uris(cri_u, "image.yaml")
                uris.extend([im_f, im_sel, im_base])
        if getattr(setup, "code_pkg_uri", None) and "://" in str(setup.code_pkg_uri):
            uris.append(str(setup.code_pkg_uri).strip())
        if getattr(setup, "rlm_default_model", None) and "://" in str(setup.rlm_default_model):
            rdm_u = str(setup.rlm_default_model).strip()
            uris.append(rdm_u)
            if rdm_u.startswith("model://"):
                rm_f, rm_sel, rm_base = _manifest_folder_and_file_uris(rdm_u, "model.yaml")
                uris.extend([rm_f, rm_sel, rm_base])
        uris.extend(getattr(setup, "skills", ()))
        for mcp_u in getattr(setup, "mcp_servers", ()):
            uris.append(mcp_u)
            if isinstance(mcp_u, str) and mcp_u.startswith("mcp://"):
                mf_m, mfile_sel_m, mfile_base_m = _manifest_folder_and_file_uris(mcp_u, "mcp.yaml")
                uris.extend([mf_m, mfile_sel_m, mfile_base_m])
        uris.extend(getattr(setup, "provcat_ro_prefixes", ()))
        for lm_u in getattr(setup, "llm_models", ()):
            uris.append(lm_u)
            if isinstance(lm_u, str) and lm_u.startswith("model://"):
                mf_l, mfile_sel_l, mfile_base_l = _manifest_folder_and_file_uris(lm_u, "model.yaml")
                uris.extend([mf_l, mfile_sel_l, mfile_base_l])
    for question in spec.questions:
        uris.extend(inp.uri for inp in question.inputs)
        if "://" in question.prompt:
            uris.append(question.prompt)
        if question.instructions and "://" in question.instructions:
            uris.append(question.instructions)
    exp_uri = spec.experiment or inherited_exp
    if exp_uri:
        uris.append(exp_uri)
        exp_base, _, exp_qs = exp_uri.partition("?")
        exp_yaml = f"{exp_base.rstrip('/')}/experiment.yaml"
        uris.append(f"{exp_yaml}?{exp_qs}" if exp_qs else exp_yaml)
        uris.append(f"{exp_yaml}?at=commit:0000000")
    for uri in dict.fromkeys(uris):
        _assert_uri_confined(cat, uri)


def _worker_telemetry_policy(spec_doc: Mapping[str, Any], *, live_level: str | None) -> TelemetryPolicy:
    """Reconstruct the server's TelemetryPolicy ceiling from spec.json or fall back to _live_policy."""
    raw_base = spec_doc.get("base_policy")
    if isinstance(raw_base, Mapping):
        return TelemetryPolicy.from_dict(dict(raw_base), source="provui")
    return _live_policy(live_level)


def _live_policy(level: str | None) -> TelemetryPolicy:
    """Build a TelemetryPolicy enabling a live feed destination at level, or none when level is None."""
    destinations: dict[str, Any] = {}
    if level is not None:
        destinations["provui"] = {"kind": "live", "receives": level}
    return TelemetryPolicy.from_dict({"version": 1, "destinations": destinations}, source="provui")


def _open_worker_catalog(
    catalog_config: str | None,  # Optional provcat YAML path or etcd:// URL
    catalog_cache: Path | None,  # Optional legacy catalog cache root
    node_cache: Path | None = None,  # Optional lock-free NodeBlobCache root
) -> Catalog:  # Open provcat Catalog with unrooted file:// stores blocked
    """Open the configured provcat Catalog (YAML, etcd or empty) with unrooted file:// stores blocked."""
    source = open_config(catalog_config) if catalog_config else EmptyConfig()
    if node_cache is not None:
        from provcat import NodeBlobCache

        cat = Catalog(source.load(None), cache=NodeBlobCache(node_cache))
    else:
        cat = Catalog(source.load(None), cache_root=catalog_cache)
    for name, store in list(cat.stores.items()):
        if _is_unrooted_file(store):
            cat.stores[name] = _BlockedFileStore(name, {})
    return cat


def _artifact_rel_paths(outcome: Any) -> list[str]:
    """Extract safe relative paths under output/ from RunOutcome.artifacts without host paths."""
    out: list[str] = []
    seen: set[str] = set()
    raw_arts = getattr(outcome, "artifacts", None) or ()
    run_id = getattr(outcome, "run_id", None)
    run_marker = f"/{run_id}/output/" if isinstance(run_id, str) and run_id else None
    folder = getattr(outcome, "folder", None)
    out_dir = (Path(folder) / "output").resolve() if folder is not None else None
    for art in raw_arts:
        rel: str | None = None
        art_path = getattr(art, "path", None)
        if out_dir is not None and isinstance(art_path, Path) and not art_path.is_symlink():
            try:
                rel = art_path.resolve().relative_to(out_dir).as_posix()
            except ValueError:
                rel = None
        if rel is None:
            uri = getattr(art, "uri", None)
            if isinstance(uri, str):
                clean_uri = uri.split("?", 1)[0].split("#", 1)[0]
                if run_marker is not None and run_marker in clean_uri:
                    rel = clean_uri.split(run_marker, 1)[1].lstrip("/")
                elif "/output/" in clean_uri:
                    rel = clean_uri.rsplit("/output/", 1)[1].lstrip("/")
        if (
            rel
            and not rel.startswith("/")
            and "\\" not in rel
            and not any(ord(ch) < 32 or ord(ch) == 127 for ch in rel)
            and all(part not in ("", ".", "..") for part in rel.split("/"))
            and rel not in seen
        ):
            seen.add(rel)
            out.append(rel)
    return out


def _open_worker_reporter(args: argparse.Namespace) -> ExecutionReporter:
    """Create the ExecutionReporter for this worker (HttpExecutionClient when PROVRUN_CONTROL_* is set)."""
    return build_execution_reporter(
        executions_db=args.executions_db,
        event_log_path=getattr(args, "stream_file", None),
    )


def _close_reporter(reporter: ExecutionReporter) -> None:
    """Close any underlying HTTP connection pool held by reporter."""
    close_fn = getattr(reporter, "close", None)
    if callable(close_fn):
        with contextlib.suppress(Exception):
            close_fn()


def _emit_stream_event(reporter: ExecutionReporter, execution_id: str, event: Mapping[str, Any]) -> None:
    """Append one progress event through ExecutionReporter, ignoring fenced-terminal rejections."""
    with contextlib.suppress(ExecutionFencedError):
        reporter.append_events(execution_id, [event])


def _finish_execution(
    exec_store: ExecutionReporter,
    execution_id: str,
    *,
    stream_path: Path | None = None,
    status: str,
    exit_code: int | None = None,
    run_ids: tuple[str, ...] | list[str] | None = None,
    result: Any = None,
    error_message: str | None = None,
    artifacts: Iterable[str] | None = None,
    suppress_done_run_id: bool = False,
) -> bool:
    """Atomically finalize terminal status first, then append a done frame only when the transition commits."""
    art_list = [str(a) for a in artifacts if isinstance(a, str) and a] if artifacts is not None else None
    kwargs: dict[str, Any] = {
        "exit_code": exit_code,
        "error_summary": error_message,
        "artifacts": art_list,
    }
    if run_ids is not None:
        kwargs["run_ids"] = tuple(run_ids)
    if result is not None:
        from provrun.http_execution_client import bound_result_payload

        kwargs["result"] = bound_result_payload(result) if isinstance(exec_store, HttpExecutionClient) else result
    try:
        committed = exec_store.transition_status(execution_id, status, **kwargs)
    except ExecutionFencedError:
        return False
    if not isinstance(exec_store, HttpExecutionClient) and stream_path is not None:
        raw_store = getattr(exec_store, "store", None)
        full_handle = raw_store.get(execution_id) if raw_store is not None else None
        is_single_run = (full_handle.kind == "single_run") if full_handle is not None else False
        done_rid = (
            None
            if suppress_done_run_id or not committed.run_ids
            else (committed.run_ids[-1] if is_single_run else committed.run_ids[0])
        )
        _append_done_if_missing(
            stream_path,
            status=committed.status,
            run_id=done_rid,
            exit_code=exit_code,
            artifacts=art_list,
        )
    return True


def _fenced_exit_code(exec_store: ExecutionReporter, execution_id: str) -> int:
    """Return 143 if execution was cancelled, else 1 when terminal status transition was fenced."""
    with contextlib.suppress(Exception):
        snap = exec_store.get(execution_id)
        if snap is not None and (snap.cancel_requested or snap.status == "cancelled"):
            return 143
    return 1


async def _execute_run_job(args: argparse.Namespace) -> int:
    """Run one validated RunFile inside this isolated worker and stream LiveFeed items via ExecutionReporter."""
    exec_store = _open_worker_reporter(args)
    eid = args.execution_id
    stream_path = Path(args.stream_file)
    try:
        if not isinstance(exec_store, HttpExecutionClient):
            stream_path.parent.mkdir(parents=True, exist_ok=True)
        try:
            exec_store.heartbeat(eid, external_ref=f"pid:{os.getpid()}")
        except ExecutionFencedError:
            return 143
        return await _execute_run_job_body(args, exec_store, eid, stream_path)
    finally:
        _close_reporter(exec_store)


async def _execute_run_job_body(
    args: argparse.Namespace,
    exec_store: ExecutionReporter,
    eid: str,
    stream_path: Path,
) -> int:
    """Run the validated RunFile body using the active ExecutionReporter."""
    spec_doc = json.loads(Path(args.spec_file).read_text(encoding="utf-8"))
    run_file_doc = dict(spec_doc["run_file"])
    mock_response: str | None = spec_doc.get("mock_response")
    if mock_response is not None:
        agent_doc = dict(run_file_doc.get("agent") or {})
        settings = dict(agent_doc.get("settings") or {})
        settings["mock_response"] = mock_response
        agent_doc["settings"] = settings
        run_file_doc["agent"] = agent_doc
    rf = RunFile.from_dict(run_file_doc, where=f"execution:{eid}")
    if rf.settings.store is not None:
        _finish_execution(
            exec_store,
            eid,
            stream_path=stream_path,
            status="failed",
            exit_code=1,
            error_message="run.store cannot be overridden in worker jobs",
        )
        return 1
    parent_run: str | None = spec_doc.get("parent_run")
    session_id: str | None = spec_doc.get("session_id")
    live_level: str | None = spec_doc.get("live_level")
    profile_pin: str | None = (
        spec_doc.get("profile_pin") or getattr(rf.settings, "profile_pin", None) or getattr(rf, "profile_pin", None)
    )
    surface: str | None = spec_doc.get("surface")

    catalog = _open_worker_catalog(
        args.catalog_config,
        Path(args.catalog_cache) if args.catalog_cache else None,
        Path(args.node_cache) if getattr(args, "node_cache", None) else None,
    )
    evidence_store = SqliteStore(Path(args.evidence_db), create=True) if args.evidence_db else None
    inherited_exp: str | None = None
    default_proj_uri: str | None = None
    owner_project = _resolve_owner_project_uri(rf.project, rf.app)
    if rf.experiment is None:
        if owner_project is not None or rf.app is not None:
            inherited_exp = _resolve_inherited_experiment(catalog, owner_project, rf.app)
        elif catalog.resolver.handles("experiment"):
            default_proj_uri = f"project://{rf.settings.org}/{rf.settings.domain}/{rf.settings.env}/default"
            inherited_exp = (
                _resolve_inherited_experiment(catalog, default_proj_uri, None)
                or f"experiment://{rf.settings.org}/{rf.settings.domain}/{rf.settings.env}/default/default"
            )
    try:
        for check_proj in dict.fromkeys(u for u in (owner_project, default_proj_uri) if u):
            _assert_uri_confined(catalog, check_proj)
        _assert_run_file_confined(
            catalog,
            rf,
            inherited_exp=inherited_exp,
            runtime=str(spec_doc["runtime"]).strip() if spec_doc.get("runtime") else None,
            mode=str(spec_doc["mode"]).strip() if spec_doc.get("mode") else None,
        )
        if profile_pin:
            _assert_uri_confined(catalog, profile_pin)
    except ProvuiError as exc:
        _finish_execution(
            exec_store,
            eid,
            stream_path=stream_path,
            status="failed",
            exit_code=1,
            error_message=str(exc),
        )
        return 1

    run_kwargs: dict[str, Any] = {
        "catalog": catalog,
        "runs_root": Path(args.runs_root),
        "store": evidence_store,
        "parent_run": parent_run,
        "policy": _worker_telemetry_policy(spec_doc, live_level=live_level),
        "execution_id": eid,
    }
    if spec_doc.get("mode"):
        run_kwargs["mode"] = spec_doc["mode"]
    if spec_doc.get("runtime"):
        run_kwargs["runtime"] = spec_doc["runtime"]
    if profile_pin:
        run_kwargs["profile_pin"] = profile_pin
    if surface:
        run_kwargs["surface"] = surface
    if session_id:
        run_kwargs["session_id"] = session_id
    if spec_doc.get("external_facing"):
        run_kwargs["external_facing"] = True
    if isinstance(spec_doc.get("resolved_image"), dict):
        from provrun.image_resolver import ResolvedImageContext

        run_kwargs["resolved_image"] = ResolvedImageContext.from_dict(spec_doc["resolved_image"])
    if getattr(args, "allow_loopback_mcp", False):
        run_kwargs["allow_http_loopback"] = True
    tools_dir = spec_doc.get("tools_dir")
    if isinstance(tools_dir, str) and tools_dir.strip() and backend_supports(rf.agent.backend, "accepts_tool_registry"):
        from provrun.tools import ToolRegistry

        run_kwargs["backend"] = load_backend(rf.agent.backend, registry=ToolRegistry([Path(tools_dir.strip())]))
    from provrun.runner import _agent_uses_offline_mock

    if (os.environ.get("PROVRUN_LEASED_REFS") or profile_pin or rf.app) and not (
        _agent_uses_offline_mock(rf.agent) and not profile_pin and not rf.app
    ):
        from provrun.secrets import worker_secrets_manager

        run_kwargs["secrets_manager"] = worker_secrets_manager()
    live = start_run(rf, **run_kwargs)

    loop = asyncio.get_running_loop()
    cancelled = False

    def _handle_term() -> None:
        """Cancel the active LiveRun cleanly on SIGTERM."""
        nonlocal cancelled
        cancelled = True
        live.cancel()

    loop.add_signal_handler(signal.SIGTERM, _handle_term)
    recorded_run_id: str | None = None

    async for item in live.follow():
        if recorded_run_id is None and live.feed.run_id:
            recorded_run_id = live.feed.run_id
            with contextlib.suppress(ExecutionFencedError):
                exec_store.attach_run_id(eid, recorded_run_id)
        if item.get("type") == "done":
            continue
        _emit_stream_event(exec_store, eid, item)

    worker_paths = (args.executions_db, args.evidence_db, args.runs_root, args.catalog_config, args.catalog_cache)
    try:
        outcome = await live.result()
    except asyncio.CancelledError:
        rid = recorded_run_id or live.feed.run_id
        _finish_execution(
            exec_store,
            eid,
            stream_path=stream_path,
            status="cancelled",
            exit_code=143,
            run_ids=(rid,) if rid else None,
            error_message="cancelled by user",
        )
        return 143
    except Exception as exc:  # pragma: no cover - surfaced in execution record
        rid = recorded_run_id or live.feed.run_id
        safe_err = _scrub_paths(f"{exc.__class__.__name__}: {exc}", *worker_paths)
        _finish_execution(
            exec_store,
            eid,
            stream_path=stream_path,
            status="failed",
            exit_code=1,
            run_ids=(rid,) if rid else None,
            error_message=safe_err,
        )
        return 1

    final_status = "cancelled" if cancelled else outcome.status
    raw_outcome_err = f"{outcome.error.__class__.__name__}: {outcome.error}" if outcome.error else None
    result_summary: dict[str, Any] = {
        "run_id": outcome.run_id,
        "status": outcome.status,
        "bundle": outcome.bundle.uri,
        "pinned": outcome.bundle.pinned,
        "error": _scrub_paths(raw_outcome_err, *worker_paths) if raw_outcome_err else None,
    }
    committed = _finish_execution(
        exec_store,
        eid,
        stream_path=stream_path,
        status=final_status,
        exit_code=0 if final_status == "completed" else 1,
        run_ids=(outcome.run_id,),
        result=result_summary,
        error_message=result_summary["error"],
        artifacts=_artifact_rel_paths(outcome),
    )
    if not committed:
        return _fenced_exit_code(exec_store, eid)
    return 0 if final_status == "completed" else 1


def _free_loopback_port() -> int:
    """Allocate an available ephemeral loopback TCP port for isolated tour services."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _execute_tour_job(args: argparse.Namespace) -> int:
    """Execute one allowlisted tutorial or tour shell script in an isolated scratch directory."""
    exec_store = _open_worker_reporter(args)
    eid = args.execution_id
    stream_path = Path(args.stream_file)
    try:
        try:
            exec_store.heartbeat(eid, external_ref=f"pid:{os.getpid()}")
        except ExecutionFencedError:
            return 143
        return _execute_tour_job_body(args, exec_store, eid, stream_path)
    finally:
        _close_reporter(exec_store)


def _execute_tour_job_body(
    args: argparse.Namespace,
    exec_store: ExecutionReporter,
    eid: str,
    stream_path: Path,
) -> int:
    """Execute one allowlisted tour script body using the active ExecutionReporter."""
    log_path = Path(args.log_file)
    repo_root = Path(args.repo_root).resolve()
    scratch_dir = Path(args.scratch_dir).resolve()
    scratch_dir.mkdir(parents=True, exist_ok=True)

    entry = get_tour(args.tour_id)
    if entry is None:
        _finish_execution(
            exec_store,
            eid,
            stream_path=stream_path,
            status="failed",
            exit_code=2,
            error_message=f"unknown tour {args.tour_id!r}",
        )
        return 2
    script_path = (repo_root / entry.script).resolve()
    if not script_path.is_relative_to(repo_root) or not script_path.is_file():
        _finish_execution(
            exec_store,
            eid,
            stream_path=stream_path,
            status="failed",
            exit_code=2,
            error_message="tour script not found",
        )
        return 2

    cmd = ["bash", str(script_path)]
    if args.online and entry.supports_online:
        cmd.append("--online")

    tour_strip_env = frozenset(
        {
            "PROVEVI_STORE",
            "PROVEVI_EXECUTIONS_DB",
            "PROVUI_EXECUTIONS_DB",
            "PROVUI_EVIDENCE_DB",
            "PROVUI_CATALOG_CONFIG",
            "PROVUI_CATALOG_CACHE",
            "PROVUI_RUNS_ROOT",
            "PROVCAT_CONFIG",
            "PROVCAT_CACHE",
            "PROVRUN_RUNS",
            "PROVRUN_CONTROL_URL",
            "PROVRUN_CONTROL_TOKEN_FILE",
            "PROVRUN_CONTROL_TOKEN",
            "PROVRUN_FENCING_EPOCH",
        }
    )
    child_env = {
        k: v for k, v in os.environ.items() if k not in tour_strip_env and not k.startswith("PROVRUN_CONTROL_")
    }
    child_env["TOUR_DIR"] = str(scratch_dir / "run")
    child_env["TOUR_S3_PORT"] = str(_free_loopback_port())
    child_env["TOUR_OTLP_PORT"] = str(_free_loopback_port())

    cancelled = False
    child: subprocess.Popen[str] | None = None

    def _forward_term(_signum: int, _frame: Any) -> None:
        """Forward SIGTERM to the tour subprocess."""
        nonlocal cancelled
        cancelled = True
        if child is not None:
            try:
                child.terminate()
            except OSError:
                pass

    prev_sigterm = signal.signal(signal.SIGTERM, _forward_term)
    try:
        # Inherit this worker's process group so SIGTERM/SIGKILL from JobSupervisor stops every tour child too.
        child = subprocess.Popen(
            cmd,
            cwd=str(scratch_dir),
            env=child_env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,
        )
        if cancelled:  # pragma: no cover - SIGTERM arriving between signal() and Popen()
            try:
                child.terminate()
            except OSError:
                pass

        seq = 0
        with log_path.open("a", encoding="utf-8") as log_handle:
            assert child.stdout is not None
            for line in child.stdout:
                log_handle.write(line)
                log_handle.flush()
                seq += 1
                _emit_stream_event(exec_store, eid, {"n": seq, "type": "log", "text": line})

        rc = child.wait()
    finally:
        signal.signal(signal.SIGTERM, prev_sigterm)
    if cancelled:
        status = "cancelled"
        err_msg: str | None = "cancelled by user"
    elif rc == 0:
        status = "completed"
        err_msg = None
    else:
        status = "failed"
        err_msg = f"tour exited with code {rc}"
    committed = _finish_execution(
        exec_store,
        eid,
        stream_path=stream_path,
        status=status,
        exit_code=rc,
        result={"tour_id": entry.id, "online": bool(args.online), "exit_code": rc},
        error_message=err_msg,
    )
    if not committed:
        return _fenced_exit_code(exec_store, eid)
    return 0 if status == "completed" else (143 if cancelled else 1)


async def _execute_sweep_job(args: argparse.Namespace) -> int:
    """Run one validated SweepSpec inside this isolated worker and stream per-cell progress."""
    exec_store = _open_worker_reporter(args)
    eid = args.execution_id
    stream_path = Path(args.stream_file)
    try:
        if not isinstance(exec_store, HttpExecutionClient):
            stream_path.parent.mkdir(parents=True, exist_ok=True)
        try:
            exec_store.heartbeat(eid, external_ref=f"pid:{os.getpid()}")
        except ExecutionFencedError:
            return 143
        return await _execute_sweep_job_body(args, exec_store, eid, stream_path)
    finally:
        _close_reporter(exec_store)


async def _execute_sweep_job_body(
    args: argparse.Namespace,
    exec_store: ExecutionReporter,
    eid: str,
    stream_path: Path,
) -> int:
    """Run one validated SweepSpec body using the active ExecutionReporter."""
    spec_doc = json.loads(Path(args.spec_file).read_text(encoding="utf-8"))
    spec = SweepSpec.from_dict(dict(spec_doc["sweep"]), where=f"execution:{eid}")
    if spec.settings.store is not None:
        _finish_execution(
            exec_store,
            eid,
            stream_path=stream_path,
            status="failed",
            exit_code=1,
            error_message="run.store cannot be overridden in worker sweep jobs",
        )
        return 1

    catalog = _open_worker_catalog(
        args.catalog_config,
        Path(args.catalog_cache) if args.catalog_cache else None,
        Path(args.node_cache) if getattr(args, "node_cache", None) else None,
    )
    evidence_store = SqliteStore(Path(args.evidence_db), create=True)
    eff_app = spec_doc.get("app_uri") or spec.app
    owner_project = _resolve_owner_project_uri(
        spec_doc.get("project_uri") or spec.project,
        eff_app,
    )
    inherited_exp: str | None = None
    default_proj_uri: str | None = None
    if spec.experiment is None:
        if owner_project is not None or eff_app is not None:
            inherited_exp = _resolve_inherited_experiment(catalog, owner_project, eff_app)
        elif catalog.resolver.handles("experiment"):
            default_proj_uri = f"project://{spec.settings.org}/{spec.settings.domain}/{spec.settings.env}/default"
            inherited_exp = (
                _resolve_inherited_experiment(catalog, default_proj_uri, None)
                or f"experiment://{spec.settings.org}/{spec.settings.domain}/{spec.settings.env}/default/default"
            )
    profile_pin: str | None = (
        spec_doc.get("profile_pin") or getattr(spec.settings, "profile_pin", None) or getattr(spec, "profile_pin", None)
    )
    try:
        for check_proj in dict.fromkeys(u for u in (owner_project, default_proj_uri) if u):
            _assert_uri_confined(catalog, check_proj)
        _assert_sweep_confined(
            catalog,
            spec,
            bundle_scheme_override=spec_doc.get("bundle_scheme"),
            inherited_exp=inherited_exp,
            runtime=str(spec_doc["runtime"]).strip() if spec_doc.get("runtime") else None,
            mode=str(spec_doc["mode"]).strip() if spec_doc.get("mode") else None,
        )
        if profile_pin:
            _assert_uri_confined(catalog, profile_pin)
    except ProvuiError as exc:
        _finish_execution(
            exec_store,
            eid,
            stream_path=stream_path,
            status="failed",
            exit_code=1,
            error_message=str(exc),
        )
        return 1
    worker_paths = (
        args.evidence_db,
        Path(args.evidence_db).parent,
        args.runs_root,
        Path(args.runs_root).parent,
        args.catalog_config,
        Path(args.catalog_config).parent if args.catalog_config else None,
        args.catalog_cache,
        getattr(args, "node_cache", None),
        args.executions_db,
        Path(args.executions_db).parent if args.executions_db else None,
    )
    loop = asyncio.get_running_loop()
    seq = 0

    def _emit_cell(cell: Any) -> None:
        """Append one numbered cell progress record to the worker SSE stream."""
        nonlocal seq
        seq += 1
        cell_doc = cell.to_dict()
        if isinstance(cell_doc.get("error"), str):
            cell_doc["error"] = _scrub_paths(cell_doc["error"], *worker_paths)
        _emit_stream_event(exec_store, eid, {"n": seq, "type": "cell", **cell_doc})

    sweep_kwargs: dict[str, Any] = {
        "catalog": catalog,
        "runs_root": Path(args.runs_root),
        "mode": spec_doc.get("mode"),
        "bundle_scheme": spec_doc.get("bundle_scheme"),
        "policy": _worker_telemetry_policy(spec_doc, live_level=None),
        "store": evidence_store,
        "project": owner_project,
        "app": spec_doc.get("app_uri") or spec.app,
        "skip_existing": spec_doc.get("skip_existing"),
        "on_cell": _emit_cell,
    }
    if profile_pin:
        sweep_kwargs["profile_pin"] = profile_pin
    if spec_doc.get("surface"):
        sweep_kwargs["surface"] = spec_doc["surface"]
    if spec_doc.get("external_facing"):
        sweep_kwargs["external_facing"] = True
    if spec_doc.get("runtime"):
        sweep_kwargs["runtime"] = spec_doc["runtime"]
    if spec_doc.get("session_id"):
        sweep_kwargs["session_id"] = spec_doc["session_id"]
    if isinstance(spec_doc.get("resolved_images"), dict):
        from provrun.image_resolver import ResolvedImageContext

        sweep_kwargs["resolved_images"] = {
            str(k): ResolvedImageContext.from_dict(v)
            for k, v in spec_doc["resolved_images"].items()
            if isinstance(v, dict)
        }
    if getattr(args, "allow_loopback_mcp", False):
        sweep_kwargs["allow_http_loopback"] = True
    sw_tools_dir = spec_doc.get("tools_dir")
    if isinstance(sw_tools_dir, str) and sw_tools_dir.strip():
        from provrun.tools import ToolRegistry

        sweep_kwargs["tool_registry"] = ToolRegistry([Path(sw_tools_dir.strip())])
    if os.environ.get("PROVRUN_LEASED_REFS") or profile_pin or spec_doc.get("app_uri") or spec.app:
        from provrun.secrets import worker_secrets_manager

        sweep_kwargs["secrets_manager"] = worker_secrets_manager()

    task = asyncio.create_task(run_sweep(spec, **sweep_kwargs))
    cancelled = False

    def _handle_term() -> None:  # pragma: no cover - SIGTERM handler
        """Cancel the running sweep coroutine cleanly on SIGTERM."""
        nonlocal cancelled
        cancelled = True
        task.cancel()

    loop.add_signal_handler(signal.SIGTERM, _handle_term)
    try:
        res = await task
    except asyncio.CancelledError:
        _finish_execution(
            exec_store,
            eid,
            stream_path=stream_path,
            status="cancelled",
            exit_code=143,
            error_message="cancelled by user",
        )
        return 143
    except Exception as exc:
        safe_msg = _scrub_paths(f"{exc.__class__.__name__}: {exc}", *worker_paths)
        _finish_execution(
            exec_store,
            eid,
            stream_path=stream_path,
            status="failed",
            exit_code=1,
            error_message=safe_msg,
        )
        return 1

    ok = not cancelled and res.failed == 0 and res.skipped_dependency == 0
    final_status = "cancelled" if cancelled else ("completed" if ok else "failed")
    err_msg = None if ok else f"sweep finished with {res.failed} failed and {res.skipped_dependency} skipped_dependency"
    sweep_run_ids: list[str] = []
    if getattr(res, "dag_run_id", None):
        sweep_run_ids.append(str(res.dag_run_id))
    for c in res.cells:
        if c.run_id and c.run_id not in sweep_run_ids:
            sweep_run_ids.append(c.run_id)
    res_doc = res.to_dict()
    for cell_entry in res_doc.get("cells", []):
        if isinstance(cell_entry.get("error"), str):
            cell_entry["error"] = _scrub_paths(cell_entry["error"], *worker_paths)
    committed = _finish_execution(
        exec_store,
        eid,
        stream_path=stream_path,
        status=final_status,
        exit_code=0 if ok else 1,
        run_ids=tuple(sweep_run_ids) if sweep_run_ids else None,
        result=res_doc,
        error_message=err_msg,
    )
    if not committed:
        return _fenced_exit_code(exec_store, eid)
    return 0 if ok else 1


async def _execute_judge_job(args: argparse.Namespace) -> int:
    """Run one deterministic or LLM judge pass inside this isolated worker and stream progress."""
    exec_store = _open_worker_reporter(args)
    eid = args.execution_id
    stream_path = Path(args.stream_file)
    try:
        if not isinstance(exec_store, HttpExecutionClient):
            stream_path.parent.mkdir(parents=True, exist_ok=True)
        try:
            exec_store.heartbeat(eid, external_ref=f"pid:{os.getpid()}")
        except ExecutionFencedError:
            return 143
        return await _execute_judge_job_body(args, exec_store, eid, stream_path)
    finally:
        _close_reporter(exec_store)


async def _execute_judge_job_body(
    args: argparse.Namespace,
    exec_store: ExecutionReporter,
    eid: str,
    stream_path: Path,
) -> int:
    """Run one judge pass body using the active ExecutionReporter."""
    spec_doc = json.loads(Path(args.spec_file).read_text(encoding="utf-8"))
    evidence_store = SqliteStore(Path(args.evidence_db), create=True)
    mode = str(spec_doc.get("mode", "contains"))
    metric_name = str(spec_doc.get("metric_name", "")).strip()
    rubric = str(spec_doc.get("rubric", ""))
    run_ids = [str(r) for r in spec_doc.get("run_ids", [])]
    actor = str(spec_doc.get("actor") or "judge@local")
    scale_min = float(spec_doc.get("scale_min", 0.0))
    scale_max = float(spec_doc.get("scale_max", 1.0))

    evaluator = None
    judge_spec = None
    catalog = None
    if not _METRIC_NAME_RE.fullmatch(metric_name):
        _finish_execution(
            exec_store,
            eid,
            stream_path=stream_path,
            status="failed",
            exit_code=1,
            error_message="invalid metric_name",
        )
        return 1

    def _build_llm_judge_spec(
        default_prompt: str, default_instr: str, tools: list[str] | None = None
    ) -> tuple[AgentSpec | None, Catalog | None, str | None]:
        """Build and confine a judge AgentSpec when an LLM model is configured."""
        model = str(spec_doc.get("model") or "").strip()
        backend = str(spec_doc.get("backend") or "litellm").strip()
        if not model:
            return None, None, "judge mode requires model"
        allowed_judges = judge_backends()
        if backend not in allowed_judges:
            return None, None, f"unsupported backend {backend!r}"
        settings: dict[str, Any] = {}
        if spec_doc.get("mock_response") is not None:
            if not backend_supports(backend, "supports_offline_mock") or tools:
                return None, None, "mock_response is only supported for offline-mock backends without tools"
            settings["mock_response"] = spec_doc["mock_response"]
        jspec = AgentSpec(
            name=f"judge-{metric_name}",
            backend=backend,
            model=model,
            prompt=default_prompt,
            instructions=str(spec_doc.get("instructions") or default_instr),
            inputs=[],
            tools=list(tools or []),
            settings=settings,
        )
        cat = _open_worker_catalog(
            args.catalog_config,
            Path(args.catalog_cache) if args.catalog_cache else None,
            Path(args.node_cache) if getattr(args, "node_cache", None) else None,
        )
        try:
            for j_uri in (model, jspec.instructions):
                if isinstance(j_uri, str) and "://" in j_uri:
                    _assert_uri_confined(cat, j_uri)

            def _norm_exp(raw: Any) -> str | None:
                """Normalize a stored experiment pin, URI, or bare ID into canonical experiment:// form."""
                val = str(raw or "").strip()
                if not val:
                    return None
                return val if "://" in val else f"experiment://{val.lstrip('/')}"

            default_exp = _norm_exp(spec_doc.get("experiment_uri"))
            for owner_u in (
                spec_doc.get("profile_pin"),
                spec_doc.get("app_uri"),
                spec_doc.get("project_uri"),
                default_exp,
            ):
                if isinstance(owner_u, str) and "://" in owner_u:
                    _assert_uri_confined(cat, owner_u)
            target_rows = [r for rid in run_ids for r in (evidence_store.run(rid),) if isinstance(r, dict)]
            row_exps = [
                exp
                for r in target_rows
                if (exp := _norm_exp(r.get("experiment_pin") or r.get("experiment_uri") or r.get("experiment_id")))
            ]
            for cand_exp in dict.fromkeys(row_exps):
                _assert_uri_confined(cat, cand_exp)
            j_bscheme = str(spec_doc.get("bundle_scheme") or "").strip() or None
            if j_bscheme:
                ode_triples = list(
                    dict.fromkeys(
                        (
                            str(r.get("org") or "default"),
                            str(r.get("domain") or "eval"),
                            str(r.get("env") or "dev"),
                            _norm_exp(r.get("experiment_pin") or r.get("experiment_uri") or r.get("experiment_id"))
                            or default_exp,
                        )
                        for r in target_rows
                    )
                ) or [("default", "eval", "dev", default_exp)]
                for t_org, t_domain, t_env, t_exp in ode_triples:
                    dummy_jrf = RunFile(
                        settings=RunSettings(
                            org=t_org,
                            domain=t_domain,
                            env=t_env,
                            actor=actor,
                            bundle_scheme=j_bscheme,
                        ),
                        agent=jspec,
                        project=str(spec_doc["project_uri"]).strip() if spec_doc.get("project_uri") else None,
                        app=str(spec_doc["app_uri"]).strip() if spec_doc.get("app_uri") else None,
                        experiment=t_exp,
                    )
                    _assert_bundle_scheme_confined(cat, dummy_jrf)
        except ProvuiError as exc:
            return None, None, str(exc)
        return jspec, cat, None

    if mode == "contains":
        needle = str(spec_doc.get("contains") or "")

        def evaluator(text: str, _row: dict[str, Any]) -> tuple[float, str]:
            """Return 1.0 when needle appears in the bounded candidate output."""
            bounded = text[:_MAX_JUDGE_TEXT_CHARS]
            hit = needle.lower() in bounded.lower()
            return (1.0 if hit else 0.0), (f"matched {needle!r}" if hit else f"missing {needle!r}")
    elif mode == "regex":
        raw_pat = str(spec_doc.get("regex") or "")
        try:
            compiled = _validate_safe_regex(raw_pat)
        except ProvuiError as exc:
            _finish_execution(
                exec_store,
                eid,
                stream_path=stream_path,
                status="failed",
                exit_code=1,
                error_message=str(exc),
            )
            return 1

        def evaluator(text: str, _row: dict[str, Any]) -> tuple[float, str]:
            """Return 1.0 when the validated regular expression matches bounded text."""
            bounded = text[:16384]
            hit = compiled.search(bounded) is not None
            return (1.0 if hit else 0.0), (f"matched /{raw_pat}/" if hit else f"no match for /{raw_pat}/")
    elif mode == "llm":
        judge_spec, catalog, err = _build_llm_judge_spec(
            "Grade the candidate run output strictly according to the rubric.",
            "Return concise JSON with keys score and rationale.",
        )
        if err is not None:
            _finish_execution(exec_store, eid, stream_path=stream_path, status="failed", exit_code=1, error_message=err)
            return 1
    elif mode == "reference":
        ref_uri = spec_doc.get("reference_uri")
        catalog = _open_worker_catalog(
            args.catalog_config,
            Path(args.catalog_cache) if args.catalog_cache else None,
            Path(args.node_cache) if getattr(args, "node_cache", None) else None,
        )
        if isinstance(ref_uri, str) and ref_uri.strip():
            try:
                _assert_uri_confined(catalog, ref_uri.strip())
            except ProvuiError as exc:
                _finish_execution(
                    exec_store,
                    eid,
                    stream_path=stream_path,
                    status="failed",
                    exit_code=1,
                    error_message=str(exc),
                )
                return 1
        if str(spec_doc.get("model") or "").strip():
            judge_spec, catalog, err = _build_llm_judge_spec(
                "Compare the candidate output against the reference answer.",
                "Return concise JSON with keys score and rationale.",
            )
            if err is not None:
                _finish_execution(
                    exec_store, eid, stream_path=stream_path, status="failed", exit_code=1, error_message=err
                )
                return 1
    elif mode == "agentic":
        tools_list = [str(t) for t in (spec_doc.get("tools") or [])]
        judge_spec, catalog, err = _build_llm_judge_spec(
            "Inspect staged evidence files and grade the candidate output according to the rubric.",
            "Return concise JSON with keys score and rationale.",
            tools=tools_list,
        )
        if err is not None:
            _finish_execution(exec_store, eid, stream_path=stream_path, status="failed", exit_code=1, error_message=err)
            return 1
    elif mode == "elo":
        if str(spec_doc.get("model") or "").strip():
            judge_spec, catalog, err = _build_llm_judge_spec(
                "Compare Response A and Response B blindly and choose the better answer.",
                'Return concise JSON: {"winner": "a" | "b" | "tie", "rationale": "..."}.',
            )
            if err is not None:
                _finish_execution(
                    exec_store, eid, stream_path=stream_path, status="failed", exit_code=1, error_message=err
                )
                return 1
    else:
        _finish_execution(
            exec_store,
            eid,
            stream_path=stream_path,
            status="failed",
            exit_code=1,
            error_message=f"unsupported judge mode {mode!r}",
        )
        return 1

    seq = 0

    def _emit_asmt(asmt: dict[str, Any]) -> None:
        """Append one numbered assessment progress event to the worker SSE stream."""
        nonlocal seq
        seq += 1
        _emit_stream_event(exec_store, eid, {"n": seq, "type": "assessment", "assessment": asmt})

    from provrun.runner import _agent_uses_offline_mock
    from provrun.secrets import worker_secrets_manager

    j_profile_pin = str(spec_doc["profile_pin"]).strip() if spec_doc.get("profile_pin") else None
    j_app_uri = str(spec_doc["app_uri"]).strip() if spec_doc.get("app_uri") else None
    j_project_uri = str(spec_doc["project_uri"]).strip() if spec_doc.get("project_uri") else None
    judge_offline_mock = judge_spec is not None and _agent_uses_offline_mock(judge_spec)
    judge_sm = (
        worker_secrets_manager()
        if (os.environ.get("PROVRUN_LEASED_REFS") or j_profile_pin or j_app_uri)
        and not (judge_offline_mock and not j_profile_pin and not j_app_uri)
        else None
    )

    def _attach_judge_run(jrid: str) -> None:
        """Register each generated judge child run_id on the owning judge_pass execution."""
        with contextlib.suppress(ExecutionFencedError):
            exec_store.attach_run_id(eid, jrid)

    judge_gov_kwargs: dict[str, Any] = {
        "secrets_manager": judge_sm,
        "mode": spec_doc.get("evidence_mode"),
        "bundle_scheme": spec_doc.get("bundle_scheme"),
        "policy": _worker_telemetry_policy(spec_doc, live_level=None),
        "telemetry": spec_doc.get("telemetry"),
        "app": j_app_uri,
        "project": j_project_uri,
        "profile_pin": j_profile_pin,
        "surface": spec_doc.get("surface"),
        "external_facing": bool(spec_doc.get("external_facing", False)),
        "runtime": spec_doc.get("runtime"),
        "session_id": spec_doc.get("session_id"),
        "allow_http_loopback": bool(getattr(args, "allow_loopback_mcp", False)),
        "on_judge_run_id": _attach_judge_run,
    }
    loop = asyncio.get_running_loop()
    if mode == "reference":
        coro = ReferenceJudge(
            evidence_store,
            run_ids=run_ids,
            metric_name=metric_name,
            rubric=rubric,
            reference_uri=(str(spec_doc["reference_uri"]).strip() if spec_doc.get("reference_uri") else None),
            reference_text=spec_doc.get("reference_text"),
            judge_spec=judge_spec,
            catalog=catalog,
            runs_root=Path(args.runs_root),
            actor=actor,
            scale_min=scale_min,
            scale_max=scale_max,
            max_response_bytes=_MAX_JUDGE_TEXT_CHARS,
            on_assessment=_emit_asmt,
            **judge_gov_kwargs,
        ).execute()
    elif mode == "agentic":
        assert judge_spec is not None
        coro = AgenticJudge(
            evidence_store,
            run_ids=run_ids,
            metric_name=metric_name,
            rubric=rubric,
            judge_spec=judge_spec,
            stage_candidate_bundle=bool(spec_doc.get("stage_candidate_bundle", True)),
            catalog=catalog,
            runs_root=Path(args.runs_root),
            actor=actor,
            scale_min=scale_min,
            scale_max=scale_max,
            max_response_bytes=_MAX_JUDGE_TEXT_CHARS,
            on_assessment=_emit_asmt,
            **judge_gov_kwargs,
        ).execute()
    elif mode == "elo":
        if judge_spec is not None:
            coro = EloJudge(
                evidence_store,
                run_ids=run_ids,
                metric_name=metric_name,
                rubric=rubric,
                judge_spec=judge_spec,
                catalog=catalog,
                runs_root=Path(args.runs_root),
                actor=actor,
                max_response_bytes=_MAX_JUDGE_TEXT_CHARS,
                on_assessment=_emit_asmt,
                **judge_gov_kwargs,
            ).execute()
        else:

            def _len_cmp(a: str, b: str, _ra: dict[str, Any], _rb: dict[str, Any]) -> tuple[str, str]:
                """Deterministic length/completeness tie-breaker when no LLM model is set."""
                la, lb = len(a.strip()), len(b.strip())
                if la == lb:
                    return "tie", f"equal length ({la} chars)"
                return ("a", f"{la} > {lb} chars") if la > lb else ("b", f"{lb} > {la} chars")

            coro = EloJudge(
                evidence_store,
                run_ids=run_ids,
                metric_name=metric_name,
                rubric=rubric,
                comparator=_len_cmp,
                catalog=catalog,
                runs_root=Path(args.runs_root),
                actor=actor,
                max_response_bytes=_MAX_JUDGE_TEXT_CHARS,
                on_assessment=_emit_asmt,
            ).execute()
    else:
        coro = run_judge_pass(
            evidence_store,
            run_ids=run_ids,
            metric_name=metric_name,
            rubric=rubric,
            evaluator=evaluator,
            judge_spec=judge_spec,
            catalog=catalog,
            runs_root=Path(args.runs_root),
            actor=actor,
            scale_min=scale_min,
            scale_max=scale_max,
            max_response_bytes=_MAX_JUDGE_TEXT_CHARS,
            on_assessment=_emit_asmt,
            **judge_gov_kwargs,
        )
    task = asyncio.create_task(coro)
    cancelled = False

    def _handle_term() -> None:  # pragma: no cover - SIGTERM handler
        """Cancel the running judge pass coroutine cleanly on SIGTERM."""
        nonlocal cancelled
        cancelled = True
        task.cancel()

    loop.add_signal_handler(signal.SIGTERM, _handle_term)
    try:
        recorded = await task
    except asyncio.CancelledError:
        _finish_execution(
            exec_store,
            eid,
            stream_path=stream_path,
            status="cancelled",
            exit_code=143,
            error_message="cancelled by user",
            suppress_done_run_id=True,
        )
        return 143
    except Exception as exc:
        safe_msg = _scrub_paths(
            f"{exc.__class__.__name__}: {exc}",
            args.evidence_db,
            Path(args.evidence_db).parent,
            args.runs_root,
            args.catalog_config,
            args.catalog_cache,
            getattr(args, "node_cache", None),
            args.executions_db,
            Path(args.executions_db).parent if args.executions_db else None,
        )
        _finish_execution(
            exec_store,
            eid,
            stream_path=stream_path,
            status="failed",
            exit_code=1,
            error_message=safe_msg,
            suppress_done_run_id=True,
        )
        return 1

    final_status = "cancelled" if cancelled else "completed"
    if isinstance(recorded, dict):
        result_doc: dict[str, Any] = {
            "metric": metric_name,
            "count": len(recorded.get("votes") or []),
            "vote_ids": [v["id"] for v in (recorded.get("votes") or [])],
            "ratings": recorded.get("ratings") or [],
        }
    else:
        result_doc = {"metric": metric_name, "count": len(recorded), "assessment_ids": [a["id"] for a in recorded]}
    committed = _finish_execution(
        exec_store,
        eid,
        stream_path=stream_path,
        status=final_status,
        exit_code=0 if not cancelled else 143,
        result=result_doc,
        suppress_done_run_id=True,
    )
    if not committed:
        return _fenced_exit_code(exec_store, eid)
    return 0 if not cancelled else 143


def _execute_mlflow_copy_job(args: argparse.Namespace) -> int:
    """Copy a batch of sealed runs into the server-approved MLflow tracking store."""
    os.environ.setdefault("MLFLOW_LOGGING_LEVEL", "WARNING")
    exec_store = _open_worker_reporter(args)
    eid = args.execution_id
    stream_path = Path(args.stream_file)
    try:
        if not isinstance(exec_store, HttpExecutionClient):
            stream_path.parent.mkdir(parents=True, exist_ok=True)
        try:
            exec_store.heartbeat(eid, external_ref=f"pid:{os.getpid()}")
        except ExecutionFencedError:
            return 143
        return _execute_mlflow_copy_job_body(args, exec_store, eid, stream_path)
    finally:
        _close_reporter(exec_store)


def _execute_mlflow_copy_job_body(
    args: argparse.Namespace,
    exec_store: ExecutionReporter,
    eid: str,
    stream_path: Path,
) -> int:
    """Copy a batch of sealed runs into MLflow using the active ExecutionReporter."""
    from urllib.parse import urlsplit

    spec_doc = json.loads(Path(args.spec_file).read_text(encoding="utf-8"))
    run_ids = [str(r) for r in spec_doc.get("run_ids", [])]
    tracking_uri = str(spec_doc.get("tracking_uri") or "")
    level = str(spec_doc.get("level") or "usage")
    runs_root = Path(args.runs_root)
    evidence_store = SqliteStore(Path(args.evidence_db), create=False)

    normal = normal_endpoint(tracking_uri)
    parts = urlsplit(normal)
    hosts = [parts.hostname] if parts.scheme != "sqlite" and parts.hostname else []
    policy = TelemetryPolicy.from_dict(
        {
            "version": 1,
            "hosts": hosts,
            "destinations": {"provui_mlflow": {"kind": "mlflow", "endpoint": normal, "receives": level}},
        },
        source="provui",
    )
    redacted_uri = f"sqlite:///{Path(parts.path).name or 'mlflow.db'}" if parts.scheme == "sqlite" else normal

    cancelled = False

    def _handle_term(_signum: int, _frame: Any) -> None:
        """Stop copying further runs on SIGTERM."""
        nonlocal cancelled
        cancelled = True

    signal.signal(signal.SIGTERM, _handle_term)

    items: list[dict[str, Any]] = []
    copied_count = 0
    failed_count = 0
    seq = 0
    for rid in run_ids:
        if cancelled:
            break
        cand_dir = runs_root / rid
        folder: Path | None = None
        if cand_dir.is_dir() and not cand_dir.is_symlink() and cand_dir.resolve().is_relative_to(runs_root.resolve()):
            ev_dir = cand_dir / "evidence"
            if ev_dir.is_dir() and not ev_dir.is_symlink():
                folder = ev_dir
        if folder is None:
            rf = evidence_store.run_folder(rid)
            if rf is not None and rf.name == rid and not rf.is_symlink():
                ev_dir = rf / "evidence"
                if ev_dir.is_dir() and not ev_dir.is_symlink():
                    folder = ev_dir
        try:
            res = copy_run(
                evidence_store,
                rid,
                policy,
                environ={"MLFLOW_TRACKING_URI": tracking_uri},
                folder=folder,
            )
            item: dict[str, Any] = {
                "run_id": rid,
                "ok": True,
                "mlflow_run_id": res.mlflow_run_id,
                "trace_id": res.trace_id,
                "spans": res.spans,
                "assessments": res.assessments,
            }
            copied_count += 1
        except Exception as exc:
            ev_path = evidence_store.storage_path()
            extra_paths: list[Path | str | None] = [
                ev_path,
                ev_path.parent if ev_path is not None else None,
                runs_root,
                runs_root.parent,
                args.executions_db,
                Path(args.executions_db).parent if args.executions_db else None,
            ]
            if parts.scheme == "sqlite" and parts.path:
                ml_path = Path("/" + parts.path.lstrip("/"))
                extra_paths.extend([ml_path, ml_path.parent])
            msg = _scrub_paths(
                str(exc),
                *extra_paths,
                extra=((tracking_uri, redacted_uri), (normal, redacted_uri)),
            )
            item = {"run_id": rid, "ok": False, "error": f"{exc.__class__.__name__}: {msg}"}
            failed_count += 1
        items.append(item)
        seq += 1
        _emit_stream_event(exec_store, eid, {"n": seq, "type": "mlflow_copy", **item})

    if cancelled:
        status = "cancelled"
        rc = 143
        err_msg: str | None = "cancelled by user"
    elif failed_count == 0:
        status = "completed"
        rc = 0
        err_msg = None
    else:
        status = "failed"
        rc = 1
        err_msg = f"{failed_count} of {len(run_ids)} runs failed MLflow copy"
    committed = _finish_execution(
        exec_store,
        eid,
        stream_path=stream_path,
        status=status,
        exit_code=rc,
        result={
            "copied": copied_count,
            "failed": failed_count,
            "tracking_uri": redacted_uri,
            "level": level,
            "items": items,
        },
        error_message=err_msg,
    )
    if not committed:
        return _fenced_exit_code(exec_store, eid)
    return rc


def main(
    argv: list[str] | None = None,  # Command-line arguments; None reads sys.argv[1:]
) -> int:  # Worker exit code (0 completed, 1 failed, 2 config error, 143 cancelled)
    """CLI entry point invoked by JobSupervisor via ``python -m provui.worker``."""
    parser = argparse.ArgumentParser(prog="provui.worker", description="Isolated worker for provui executions.")
    sub = parser.add_subparsers(dest="mode", required=True)

    run_p = sub.add_parser("run")
    run_p.add_argument("--executions-db", default=None)
    run_p.add_argument("--execution-id", required=True)
    run_p.add_argument("--spec-file", required=True)
    run_p.add_argument("--stream-file", required=True)
    run_p.add_argument("--runs-root", required=True)
    run_p.add_argument("--evidence-db", default=None)
    run_p.add_argument("--catalog-config", default=None)
    run_p.add_argument("--catalog-cache", default=None)
    run_p.add_argument("--node-cache", default=None)
    run_p.add_argument("--allow-loopback-mcp", action="store_true")

    tour_p = sub.add_parser("tour")
    tour_p.add_argument("--executions-db", default=None)
    tour_p.add_argument("--execution-id", required=True)
    tour_p.add_argument("--tour-id", required=True)
    tour_p.add_argument("--repo-root", required=True)
    tour_p.add_argument("--stream-file", required=True)
    tour_p.add_argument("--log-file", required=True)
    tour_p.add_argument("--scratch-dir", required=True)
    tour_p.add_argument("--online", action="store_true")

    for sub_name in ("sweep", "judge", "mlflow_copy"):
        ep = sub.add_parser(sub_name)
        ep.add_argument("--executions-db", default=None)
        ep.add_argument("--execution-id", required=True)
        ep.add_argument("--spec-file", required=True)
        ep.add_argument("--stream-file", required=True)
        ep.add_argument("--runs-root", required=True)
        ep.add_argument("--evidence-db", required=True)
        if sub_name in {"sweep", "judge"}:
            ep.add_argument("--catalog-config", default=None)
            ep.add_argument("--catalog-cache", default=None)
            ep.add_argument("--node-cache", default=None)
            ep.add_argument("--allow-loopback-mcp", action="store_true")

    args = parser.parse_args(argv)
    if args.mode == "run":
        return asyncio.run(_execute_run_job(args))
    if args.mode == "sweep":
        return asyncio.run(_execute_sweep_job(args))
    if args.mode == "judge":
        return asyncio.run(_execute_judge_job(args))
    if args.mode == "mlflow_copy":
        return _execute_mlflow_copy_job(args)
    return _execute_tour_job(args)


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
