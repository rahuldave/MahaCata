"""Isolated out-of-process worker CLI for provui run and tour jobs."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import re
import signal
import socket
import subprocess
import sys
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
from provevi import ProveviError, SqliteStore
from provevi.apps import read_app
from provevi.telemetry import TelemetryPolicy
from provrun import RunFile, start_run

from .errors import ProvuiError
from .jobs import JobStore, _append_done_if_missing
from .tours import get_tour

__all__ = ["main"]

_UNROOTED_MSG = "unrooted file:// stores are not accessible via the web API; configure a rooted store"
_TEMPLATE_FIELD_RE = re.compile(r"\{([^}]+)\}")


class _BlockedFileStore(Store):
    """Store guard replacing unrooted file:// stores in worker catalogs so host I/O is impossible."""

    driver = "file"
    refs_in_path = True

    def _deny(self, *_args: Any, **_kwargs: Any) -> Any:
        """Raise AccessDenied for any catalog I/O targeting an unrooted host file:// store."""
        raise AccessDenied(_UNROOTED_MSG)

    pin = stat = list = fetch = read = put = delete = _deny


def _is_unrooted_file(store: Any) -> bool:
    """Return True when a provcat store uses the file driver without a confined root."""
    return getattr(store, "driver", None) == "file" and not (getattr(store, "options", None) or {}).get("root")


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
        except (UriError, ResolveError, NotFound, ConfigError, StoreError):
            continue
        store = cat.stores.get(resolved.physical.scheme)
        if store is not None and _is_unrooted_file(store):
            raise ProvuiError(_UNROOTED_MSG)


def _assert_bundle_scheme_confined(cat: Catalog, rf: RunFile) -> None:
    """Raise ProvuiError if rf.settings.bundle_scheme targets an unrooted host file:// store."""
    scheme = rf.settings.bundle_scheme
    if not scheme:
        return
    if scheme.lower() == "file":
        raise ProvuiError(_UNROOTED_MSG)
    direct_store = cat.stores.get(scheme)
    if direct_store is not None and _is_unrooted_file(direct_store):
        raise ProvuiError(_UNROOTED_MSG)
    known = {"org": rf.settings.org, "domain": rf.settings.domain, "env": rf.settings.env}
    cfg = cat.config if isinstance(cat.config, dict) else {}
    scheme_cfg = (cfg.get("schemes") or {}).get(scheme)
    if isinstance(scheme_cfg, dict) and _target_is_unrooted_file(cat, scheme_cfg.get("target"), known):
        raise ProvuiError(_UNROOTED_MSG)
    for entry_key, entry_val in (cfg.get("entries") or {}).items():
        if isinstance(entry_key, str) and entry_key.startswith(f"{scheme}://"):
            target = entry_val.get("target") if isinstance(entry_val, dict) else entry_val
            if _target_is_unrooted_file(cat, target, known):
                raise ProvuiError(_UNROOTED_MSG)
    probe = f"{scheme}://{rf.settings.org}/{rf.settings.domain}/{rf.settings.env}/run-20000101T000000Z-00000000"
    _assert_uri_confined(cat, probe)
    _assert_uri_confined(cat, f"{probe}/evidence/events.jsonl")


def _assert_run_file_confined(cat: Catalog, rf: RunFile, inherited_exp: str | None = None) -> None:
    """Raise ProvuiError if any URI or bundle_scheme in rf targets an unrooted host file:// store."""
    _assert_bundle_scheme_confined(cat, rf)
    uris: list[str] = [inp.uri for inp in rf.agent.inputs]
    uris.extend(rf.settings.allow)
    exp_uri = rf.experiment or inherited_exp
    if exp_uri:
        uris.append(exp_uri)
        exp_base, _, exp_qs = exp_uri.partition("?")
        exp_yaml = f"{exp_base.rstrip('/')}/experiment.yaml"
        uris.append(f"{exp_yaml}?{exp_qs}" if exp_qs else exp_yaml)
        uris.append(f"{exp_yaml}?at=commit:0000000")
    for uri in uris:
        _assert_uri_confined(cat, uri)


def _live_policy(level: str | None) -> TelemetryPolicy:
    """Build a TelemetryPolicy enabling a live feed destination at level, or none when level is None."""
    destinations: dict[str, Any] = {}
    if level is not None:
        destinations["provui"] = {"kind": "live", "receives": level}
    return TelemetryPolicy.from_dict({"version": 1, "destinations": destinations}, source="provui")


def _open_worker_catalog(catalog_config: str | None, catalog_cache: Path | None) -> Catalog:
    """Open the configured provcat Catalog (YAML, etcd or empty) with unrooted file:// stores blocked."""
    source = open_config(catalog_config) if catalog_config else EmptyConfig()
    cat = Catalog(source.load(None), cache_root=catalog_cache)
    for name, store in list(cat.stores.items()):
        if _is_unrooted_file(store):
            cat.stores[name] = _BlockedFileStore(name, {})
    return cat


async def _execute_run_job(args: argparse.Namespace) -> int:
    """Run one validated RunFile inside this isolated worker and stream LiveFeed items to JSONL."""
    job_store = JobStore(Path(args.jobs_db))
    stream_path = Path(args.stream_file)
    stream_path.parent.mkdir(parents=True, exist_ok=True)
    spec_doc = json.loads(Path(args.spec_file).read_text(encoding="utf-8"))
    run_file_doc = dict(spec_doc["run_file"])
    mock_response: str | None = spec_doc.get("mock_response")
    if mock_response is not None:
        agent_doc = dict(run_file_doc.get("agent") or {})
        settings = dict(agent_doc.get("settings") or {})
        settings["mock_response"] = mock_response
        agent_doc["settings"] = settings
        run_file_doc["agent"] = agent_doc
    rf = RunFile.from_dict(run_file_doc, where=f"job:{args.job_id}")
    if rf.settings.store is not None:
        _append_done_if_missing(stream_path, status="failed")
        job_store.finish(
            args.job_id,
            status="failed",
            exit_code=1,
            error_message="run.store cannot be overridden in worker jobs",
        )
        return 1
    parent_run: str | None = spec_doc.get("parent_run")
    live_level: str | None = spec_doc.get("live_level")

    catalog = _open_worker_catalog(args.catalog_config, Path(args.catalog_cache) if args.catalog_cache else None)
    inherited_exp: str | None = None
    if rf.app and rf.experiment is None:
        try:
            inherited_exp = read_app(catalog, rf.app).app.default_experiment
        except (ProveviError, UriError, ConfigError, StoreError, NotFound):
            inherited_exp = None
    try:
        _assert_run_file_confined(catalog, rf, inherited_exp=inherited_exp)
    except ProvuiError as exc:
        _append_done_if_missing(stream_path, status="failed")
        job_store.finish(args.job_id, status="failed", exit_code=1, error_message=str(exc))
        return 1
    evidence_store = SqliteStore(Path(args.evidence_db), create=True) if args.evidence_db else None

    live = start_run(
        rf,
        catalog=catalog,
        runs_root=Path(args.runs_root),
        store=evidence_store,
        parent_run=parent_run,
        policy=_live_policy(live_level),
    )

    loop = asyncio.get_running_loop()
    cancelled = False

    def _handle_term() -> None:
        """Cancel the active LiveRun cleanly on SIGTERM."""
        nonlocal cancelled
        cancelled = True
        live.cancel()

    loop.add_signal_handler(signal.SIGTERM, _handle_term)
    recorded_run_id: str | None = None

    with stream_path.open("a", encoding="utf-8") as stream_handle:
        async for item in live.follow():
            if recorded_run_id is None and live.feed.run_id:
                recorded_run_id = live.feed.run_id
                job_store.update_run_id(args.job_id, recorded_run_id)
            stream_handle.write(json.dumps(item) + "\n")
            stream_handle.flush()

    try:
        outcome = await live.result()
    except asyncio.CancelledError:
        rid = recorded_run_id or live.feed.run_id
        _append_done_if_missing(stream_path, status="cancelled", run_id=rid)
        job_store.finish(
            args.job_id,
            status="cancelled",
            exit_code=143,
            run_id=rid,
            error_message="cancelled by user",
        )
        return 143
    except Exception as exc:  # pragma: no cover - surfaced in job record
        rid = recorded_run_id or live.feed.run_id
        _append_done_if_missing(stream_path, status="failed", run_id=rid)
        job_store.finish(
            args.job_id,
            status="failed",
            exit_code=1,
            run_id=rid,
            error_message=f"{exc.__class__.__name__}: {exc}",
        )
        return 1

    final_status = "cancelled" if cancelled else outcome.status
    result_summary: dict[str, Any] = {
        "run_id": outcome.run_id,
        "status": outcome.status,
        "bundle": outcome.bundle.uri,
        "pinned": outcome.bundle.pinned,
        "error": f"{outcome.error.__class__.__name__}: {outcome.error}" if outcome.error else None,
    }
    _append_done_if_missing(stream_path, status=final_status, run_id=outcome.run_id)
    job_store.finish(
        args.job_id,
        status=final_status,
        exit_code=0 if final_status == "completed" else 1,
        run_id=outcome.run_id,
        result=result_summary,
        error_message=result_summary["error"],
    )
    return 0 if final_status == "completed" else 1


def _free_loopback_port() -> int:
    """Allocate an available ephemeral loopback TCP port for isolated tour services."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _execute_tour_job(args: argparse.Namespace) -> int:
    """Execute one allowlisted tutorial or tour shell script in an isolated scratch directory."""
    job_store = JobStore(Path(args.jobs_db))
    stream_path = Path(args.stream_file)
    log_path = Path(args.log_file)
    repo_root = Path(args.repo_root).resolve()
    scratch_dir = Path(args.scratch_dir).resolve()
    scratch_dir.mkdir(parents=True, exist_ok=True)

    entry = get_tour(args.tour_id)
    if entry is None:
        _append_done_if_missing(stream_path, status="error", exit_code=2)
        job_store.finish(args.job_id, status="error", exit_code=2, error_message=f"unknown tour {args.tour_id!r}")
        return 2
    script_path = (repo_root / entry.script).resolve()
    if not script_path.is_relative_to(repo_root) or not script_path.is_file():
        _append_done_if_missing(stream_path, status="error", exit_code=2)
        job_store.finish(args.job_id, status="error", exit_code=2, error_message="tour script not found")
        return 2

    cmd = ["bash", str(script_path)]
    if args.online and entry.supports_online:
        cmd.append("--online")

    child_env = dict(os.environ)
    child_env["TOUR_DIR"] = str(scratch_dir / "run")
    child_env["TOUR_S3_PORT"] = str(_free_loopback_port())
    child_env["TOUR_OTLP_PORT"] = str(_free_loopback_port())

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
    cancelled = False

    def _forward_term(_signum: int, _frame: Any) -> None:
        """Forward SIGTERM to the tour subprocess."""
        nonlocal cancelled
        cancelled = True
        try:
            child.terminate()
        except OSError:
            pass

    signal.signal(signal.SIGTERM, _forward_term)

    seq = 0
    with stream_path.open("a", encoding="utf-8") as stream_handle, log_path.open("a", encoding="utf-8") as log_handle:
        assert child.stdout is not None
        for line in child.stdout:
            log_handle.write(line)
            log_handle.flush()
            seq += 1
            stream_handle.write(json.dumps({"n": seq, "type": "log", "text": line}) + "\n")
            stream_handle.flush()

    rc = child.wait()
    if cancelled:
        status = "cancelled"
        err_msg: str | None = "cancelled by user"
    elif rc == 0:
        status = "completed"
        err_msg = None
    else:
        status = "failed"
        err_msg = f"tour exited with code {rc}"
    _append_done_if_missing(stream_path, status=status, exit_code=rc)
    job_store.finish(
        args.job_id,
        status=status,
        exit_code=rc,
        result={"tour_id": entry.id, "online": bool(args.online), "exit_code": rc},
        error_message=err_msg,
    )
    return 0 if status == "completed" else (143 if cancelled else 1)


def main(
    argv: list[str] | None = None,  # Command-line arguments; None reads sys.argv[1:]
) -> int:  # Worker exit code (0 completed, 1 failed, 2 config error, 143 cancelled)
    """CLI entry point invoked by JobSupervisor via ``python -m provui.worker``."""
    parser = argparse.ArgumentParser(prog="provui.worker", description="Isolated worker for provui jobs.")
    sub = parser.add_subparsers(dest="mode", required=True)

    run_p = sub.add_parser("run")
    run_p.add_argument("--jobs-db", required=True)
    run_p.add_argument("--job-id", required=True)
    run_p.add_argument("--spec-file", required=True)
    run_p.add_argument("--stream-file", required=True)
    run_p.add_argument("--runs-root", required=True)
    run_p.add_argument("--evidence-db", default=None)
    run_p.add_argument("--catalog-config", default=None)
    run_p.add_argument("--catalog-cache", default=None)

    tour_p = sub.add_parser("tour")
    tour_p.add_argument("--jobs-db", required=True)
    tour_p.add_argument("--job-id", required=True)
    tour_p.add_argument("--tour-id", required=True)
    tour_p.add_argument("--repo-root", required=True)
    tour_p.add_argument("--stream-file", required=True)
    tour_p.add_argument("--log-file", required=True)
    tour_p.add_argument("--scratch-dir", required=True)
    tour_p.add_argument("--online", action="store_true")

    args = parser.parse_args(argv)
    if args.mode == "run":
        return asyncio.run(_execute_run_job(args))
    return _execute_tour_job(args)


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
