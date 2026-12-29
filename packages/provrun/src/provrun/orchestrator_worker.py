"""Isolated subprocess worker invoked by LocalProcessOrchestrator(topology="subprocess")."""

from __future__ import annotations

import contextlib
import json
import os
import signal
import sys
import threading
from pathlib import Path
from typing import Any

from provcat import Catalog
from provevi import EvidenceError, open_store

from .errors import ExecutionFencedError
from .executors import DagRunExecutor, SingleRunExecutor
from .http_execution_client import (
    HttpExecutionClient,
    SqliteExecutionReporter,
    bound_result_payload,
    build_execution_reporter,
)
from .orchestrator import _append_ndjson_nofollow, _atomic_write_json, _extract_run_ids, _utc_now
from .secrets import worker_secrets_manager
from .spec import RunFile
from .sweep import SweepSpec

__all__ = ["run_worker_payload"]


def _open_worker_catalog(
    catalog_config: str | None,  # Optional provcat YAML path or etcd:// URL
    tenant: str | None = None,  # Optional tenant overlay name
    node_cache: str | None = None,  # Optional lock-free NodeBlobCache root path
) -> Catalog:  # Open provcat Catalog instance
    """Open the worker's provcat Catalog from a YAML file, etcd:// URI or default discovery."""
    if node_cache:
        from provcat import NodeBlobCache

        return Catalog.open(catalog_config, tenant=tenant, cache=NodeBlobCache(Path(node_cache)))
    return Catalog.open(catalog_config, tenant=tenant)


def run_worker_payload(
    payload_path: str | Path,  # Path to the JSON worker payload file written by LocalProcessOrchestrator
) -> int:  # Exit code (0 on success/pause, 2 on EvidenceError, 1 on other failures, 143 on cancel/fenced)
    """Execute one serialized `single_run` or `dag_sweep` payload in an isolated subprocess.

    Reports `paused` outcomes with exit code `0` and promotes them to `waiting_human`
    when the execution snapshot has `active_wait_id` set.
    """
    doc = json.loads(Path(payload_path).read_text(encoding="utf-8"))
    execution_id = str(doc["execution_id"])
    kind = str(doc["kind"])
    raw_db = doc.get("executions_db")
    raw_event_log = doc.get("event_log_path")
    raw_result_path = doc.get("result_path")
    result_path = Path(raw_result_path) if raw_result_path else None
    reporter = build_execution_reporter(
        executions_db=Path(raw_db) if raw_db else None,
        event_log_path=Path(raw_event_log) if raw_event_log else None,
    )
    payload: dict[str, Any] = dict(doc.get("payload") or {})

    prev_sigterm = None
    installed_sigterm = False
    if threading.current_thread() is threading.main_thread():

        def _on_sigterm(_signum: int, _frame: Any) -> None:
            """Stop any managed Docker containers tagged with this execution_id without opening SQLite."""
            try:
                from .docker_orchestrator import _stop_managed_containers_by_label

                _stop_managed_containers_by_label(execution_id)
            except Exception:
                pass
            raise SystemExit(143)

        prev_sigterm = signal.getsignal(signal.SIGTERM)
        signal.signal(signal.SIGTERM, _on_sigterm)
        installed_sigterm = True

    try:
        try:
            reporter.heartbeat(execution_id, external_ref=f"pid:{os.getpid()}")
        except ExecutionFencedError:
            return 143
        cat = _open_worker_catalog(payload.get("catalog_config"), payload.get("tenant"), payload.get("node_cache"))
        ev_store = open_store(payload["evidence_store"]) if payload.get("evidence_store") else None
        runs_root = Path(payload["runs_root"]) if payload.get("runs_root") else None

        paused_status: str | None = None
        if kind == "single_run":
            rf = RunFile.from_dict(payload["run_file"], where="worker-run")
            optional_kw: dict[str, Any] = {}
            for key in (
                "mode",
                "bundle_scheme",
                "policy",
                "project",
                "app",
                "profile_pin",
                "parent_run",
                "run_id",
                "depends_on_runs",
                "agent_uri",
                "agent_pinned",
                "agent_sha256",
                "surface",
                "external_facing",
                "session_id",
                "runtime",
                "code_pin",
                "image_digest",
                "code_dir",
                "container_image",
                "allow_http_loopback",
            ):
                if payload.get(key) is not None:
                    optional_kw[key] = payload[key]
            from .runner import _agent_uses_offline_mock

            optional_kw["execution_id"] = execution_id
            if isinstance(payload.get("resolved_image"), dict):
                from .image_resolver import ResolvedImageContext

                optional_kw["resolved_image"] = ResolvedImageContext.from_dict(payload["resolved_image"])
            tools_dir = payload.get("tools_dir")
            if tools_dir is not None:
                from .backends import backend_supports, load_backend

                if backend_supports(rf.agent.backend, "accepts_tool_registry"):
                    from .tools import ToolRegistry

                    optional_kw["backend"] = load_backend(rf.agent.backend, registry=ToolRegistry([Path(tools_dir)]))
            eff_prof = payload.get("profile_pin") or rf.settings.profile_pin
            eff_app = payload.get("app") or rf.app
            if (os.environ.get("PROVRUN_LEASED_REFS") or eff_prof is not None or eff_app is not None) and not (
                _agent_uses_offline_mock(rf.agent) and eff_prof is None and eff_app is None
            ):
                optional_kw["secrets_manager"] = worker_secrets_manager()
            outcome = SingleRunExecutor(
                rf,
                catalog=cat,
                runs_root=runs_root,
                store=ev_store,
                **optional_kw,
            ).execute_sync()
            result_doc = outcome.to_dict()
            run_ids = _extract_run_ids(outcome)
            is_paused = outcome.status in ("paused", "waiting_human")
            ok = outcome.status == "completed" or is_paused
            err = None if ok else str(outcome.error or "run failed")
            paused_status = outcome.status if is_paused else None
        elif kind == "dag_sweep":
            spec = SweepSpec.from_dict(payload["sweep_doc"], where="worker-sweep")
            worker_tool_registry = None
            tools_dir = payload.get("tools_dir")
            if tools_dir is not None:
                from .tools import ToolRegistry

                worker_tool_registry = ToolRegistry([Path(tools_dir)])
            worker_resolved_image = None
            if isinstance(payload.get("resolved_image"), dict):
                from .image_resolver import ResolvedImageContext

                worker_resolved_image = ResolvedImageContext.from_dict(payload["resolved_image"])
            worker_resolved_images = None
            if isinstance(payload.get("resolved_images"), dict):
                from .image_resolver import ResolvedImageContext

                worker_resolved_images = {
                    str(k): ResolvedImageContext.from_dict(v)
                    for k, v in payload["resolved_images"].items()
                    if isinstance(v, dict)
                }
            sw_res = DagRunExecutor(
                spec,
                catalog=cat,
                runs_root=runs_root,
                store=ev_store,
                mode=payload.get("mode"),
                bundle_scheme=payload.get("bundle_scheme"),
                policy=payload.get("policy"),
                project=payload.get("project"),
                app=payload.get("app"),
                profile_pin=payload.get("profile_pin"),
                skip_existing=payload.get("skip_existing"),
                max_parallel=int(doc.get("max_parallel") or 1),
                stage_all_outputs=bool(payload.get("stage_all_outputs", False)),
                surface=payload.get("surface"),
                external_facing=bool(payload.get("external_facing", False)),
                runtime=payload.get("runtime"),
                code_pin=payload.get("code_pin"),
                image_digest=payload.get("image_digest"),
                code_dir=payload.get("code_dir"),
                session_id=payload.get("session_id"),
                allow_http_loopback=bool(payload.get("allow_http_loopback", False)),
                node_cache=payload.get("node_cache"),
                tool_registry=worker_tool_registry,
                resolved_image=worker_resolved_image,
                resolved_images=worker_resolved_images,
                secrets_manager=(
                    worker_secrets_manager()
                    if (
                        os.environ.get("PROVRUN_LEASED_REFS")
                        or payload.get("profile_pin") is not None
                        or spec.settings.profile_pin is not None
                        or payload.get("app") is not None
                        or spec.app is not None
                    )
                    else None
                ),
            ).execute_sync()
            result_doc = sw_res.to_dict()
            run_ids = _extract_run_ids(sw_res)
            ok = sw_res.failed == 0 and sw_res.skipped_dependency == 0
            err = (
                None if ok else f"{sw_res.failed} sweep cell(s) failed, {sw_res.skipped_dependency} skipped_dependency"
            )
        else:
            raise ValueError(f"unsupported worker execution kind {kind!r}")

        if result_path is not None and not isinstance(reporter, HttpExecutionClient):
            _atomic_write_json(result_path, result_doc, mode=0o600)
        if paused_status is not None:
            final_status = paused_status
            exit_code = 0
        else:
            final_status = "completed" if ok else "failed"
            exit_code = 0 if ok else 1
    except Exception as exc:
        exit_code = 2 if isinstance(exc, EvidenceError) else 1
        err_msg = f"{exc.__class__.__name__}: {exc}"
        committed_err = False
        with contextlib.suppress(ExecutionFencedError, Exception):
            reporter.transition_status(
                execution_id,
                "failed",
                exit_code=exit_code,
                error_summary=err_msg,
                metadata={"exit_code": exit_code, "error_type": exc.__class__.__name__},
            )
            committed_err = True
        if committed_err and isinstance(reporter, SqliteExecutionReporter) and raw_event_log:
            ev_line = json.dumps(
                {
                    "time": _utc_now(),
                    "type": "execution_failed",
                    "execution_id": execution_id,
                    "error": err_msg,
                    "exit_code": exit_code,
                },
                sort_keys=True,
                allow_nan=False,
            )
            with contextlib.suppress(OSError):
                _append_ndjson_nofollow(Path(raw_event_log), [ev_line + "\n"])
        print(f"provr: {exc}", file=sys.stderr)
        return exit_code
    else:
        ts_kwargs: dict[str, Any] = {
            "exit_code": exit_code,
            "run_ids": run_ids,
            "error_summary": err,
            "metadata": {"exit_code": exit_code},
        }
        if isinstance(reporter, HttpExecutionClient):
            ts_kwargs["result"] = bound_result_payload(result_doc)
        try:
            if paused_status is not None:
                snap = reporter.get(execution_id)
                if snap is not None and snap.active_wait_id:
                    final_status = "waiting_human"
            reporter.transition_status(execution_id, final_status, **ts_kwargs)
        except ExecutionFencedError:
            cur_snap = None
            with contextlib.suppress(Exception):
                cur_snap = reporter.get(execution_id)
            if cur_snap is not None and (cur_snap.cancel_requested or cur_snap.status == "cancelled"):
                return 143
            return 1
        except Exception as exc:
            print(f"provr: failed to report execution status: {exc}", file=sys.stderr)
            return 1
        if isinstance(reporter, SqliteExecutionReporter) and raw_event_log:
            ev_line = json.dumps(
                {
                    "time": _utc_now(),
                    "type": f"execution_{final_status}",
                    "execution_id": execution_id,
                    "run_ids": list(run_ids),
                },
                sort_keys=True,
                allow_nan=False,
            )
            with contextlib.suppress(OSError):
                _append_ndjson_nofollow(Path(raw_event_log), [ev_line + "\n"])
        return exit_code
    finally:
        close_fn = getattr(reporter, "close", None)
        if callable(close_fn):
            with contextlib.suppress(Exception):
                close_fn()
        if installed_sigterm and prev_sigterm is not None:
            signal.signal(signal.SIGTERM, prev_sigterm)


if __name__ == "__main__":  # pragma: no cover - subprocess entrypoint
    if len(sys.argv) != 2:
        print("usage: python -m provrun.orchestrator_worker <payload.json>", file=sys.stderr)
        sys.exit(2)
    sys.exit(run_worker_payload(sys.argv[1]))
