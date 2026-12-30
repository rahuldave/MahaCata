"""What a viewer of the live feed of a run may see, and the feed of a finished run.

provrun can give a live feed of a run, which a program such as a web app
streams to a browser. The policy names the viewer as a destination of kind
``live``, with a level, and ``TelemetryPolicy.live_level`` gives that level.
``shown_at`` cuts one evidence event to what a viewer at that level may see.
``replay`` gives the feed of a run that has ended, from its evidence, so a
browser that connects after the end sees the same items.

The feed is a list of items, each a JSON object with a ``type``:

- ``event``: one evidence event, as ``shown_at`` cuts it;
- ``text``: text of the model's answer, only at ``bodies``. Live, it comes in
  pieces of any size; replayed, it is the whole answer of each model call. A
  viewer adds the pieces in order;
- ``done``: the end, with the run's ``status``, ``completed``, ``failed`` or
  ``cancelled``, and its ``run_id``.

Each item has ``n``, its number in the feed, from 1, as provrun's live feed
numbers its items.

Below ``bodies``, an event shows its type, its time, and only the data under
keys that hold names or counts, such as ``model``, ``status`` and
``input_tokens``. Any other key, such as a note's text, a purpose or a file's
name, stays out. At ``names``, a value shows if it is a plain name, as
``plain_attribute`` says. ``usage`` adds the counts, timings, and valid SHA-256
digests such as ``response_schema_sha256`` and ``response_sha256``. ``bodies``
adds everything: all the data, the refs and the payload.
"""

from __future__ import annotations

import json
import math
from pathlib import Path
from typing import Any, Iterator

from .checks import _SHA256, read_bundle_file, verify
from .errors import ProveviError
from .events import EvidenceEvent, sha256_bytes
from .store import EvidenceStore, RunRecord
from .telemetry import (
    LEVELS,
    RUN_MODEL_KEYS,
    attributes_for,
    level_of,
    plain_app,
    plain_attribute,
    plain_experiment,
    plain_name,
    plain_project,
    plain_span_name,
)

__all__ = ["answer_of", "payload_of", "replay", "shown_at"]

# A library's span, whose data holds its own attributes.
_SPAN = "span_recorded"


# The keys of an event's data that a viewer below bodies may see, if the
# value is a plain name. Any other key may hold what a person or a model
# wrote, such as a note, a purpose or a file's name, so it stays out.
_NAME_KEYS = frozenset(
    {
        "agent",
        "backend",
        "model",
        "answered_by",
        "tool",
        "org",
        "domain",
        "env",
        "mode",
        "decision",
        "status",
        "kind",
        "sha256",
        "finish_reason",
        "streamed",
        "unchanged",
        "library",
        "grant_id",
        "wait_id",
        "policy_rule",
        "policy",
        "trace_id",
        "span_id",
        "parent_span_id",
        "started_at",
        "parent_run",
        "session_id",
        "surface",
        "execution_id",
        "app_sha256",
        "project_sha256",
        "experiment_type",
        "code_turn_id",
    }
)
# The keys that hold an experiment's URI or pin, which show if plain_experiment
# says so.
_EXPERIMENT_KEYS = frozenset({"experiment", "experiment_pin"})
# The keys that hold a project or application URI, which show if plain_project or plain_app says so.
_APP_KEYS = frozenset({"app", "app_instance", "experiment_app", "project", "experiment_project"})
# The keys whose numbers a viewer at usage may see: counts and timings.
_USAGE_KEYS = frozenset(
    {
        "input_tokens",
        "output_tokens",
        "cached_tokens",
        "reasoning_tokens",
        "cost_usd",
        "saved_cache_cost_usd",
        "first_token_ms",
        "duration",
        "size",
        "messages",
        "pieces",
        "start_time",
        "end_time",
    }
)


def _number(value: Any) -> bool:
    """Return whether a value is a finite int or float, excluding bool."""
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


def _plain_usage_mapping(mapping: dict[Any, Any]) -> bool:
    """Return whether every key is a plain name and every value is a finite number."""
    return all(plain_name(k) and _number(v) for k, v in mapping.items())


def _plain_value(key: str, value: Any) -> bool:
    """Return whether an attribute value is safe to show below bodies."""
    # A mapping, such as MLflow's token usage, shows only if each of its keys
    # is a plain name and each value is a finite number, as a key can hold a secret too.
    if isinstance(value, dict):
        return _plain_usage_mapping(value)
    if isinstance(value, str) and level_of(key, value) == "usage":
        parsed = json.loads(value)
        return isinstance(parsed, dict) and _plain_usage_mapping(parsed)
    return not isinstance(value, (str, list, tuple)) or plain_attribute(key, value)


_CODE_EXECUTED_INT_NAME_KEYS = frozenset({"turn_index", "exit_code"})
_DURABILITY_INT_NAME_KEYS = frozenset({"attempt_index", "fencing_epoch"})
_HITL_USAGE_SHA_KEYS = frozenset({"response_schema_sha256", "response_sha256"})
_CODE_EXECUTED_STR_NAME_KEYS = frozenset({"code_turn_id", "lang"})
_CODE_EXECUTED_BOOL_NAME_KEYS = frozenset({"timed_out"})
_CODE_EXECUTED_USAGE_NUM_KEYS = frozenset({"duration_ms", "stdout_bytes", "stderr_bytes"})
_CODE_EXECUTED_USAGE_BOOL_KEYS = frozenset({"truncated_inline"})
_CODE_EXECUTED_USAGE_SHA_KEYS = frozenset({"script_sha256", "stdout_sha256", "stderr_sha256"})
_CODE_EXECUTED_HANDLED_KEYS = (
    _CODE_EXECUTED_INT_NAME_KEYS
    | _CODE_EXECUTED_STR_NAME_KEYS
    | _CODE_EXECUTED_BOOL_NAME_KEYS
    | _CODE_EXECUTED_USAGE_NUM_KEYS
    | _CODE_EXECUTED_USAGE_BOOL_KEYS
    | _CODE_EXECUTED_USAGE_SHA_KEYS
)


def _shown_data(event: EvidenceEvent, level: str) -> dict:
    """Filter event data fields allowed at a live viewer level."""
    data = {}
    for k, v in event.data.items():
        if event.type == _SPAN and k == "attributes" and isinstance(v, dict):
            data[k] = {a: x for a, x in attributes_for(v, level).items() if plain_name(a) and _plain_value(a, x)}
        elif event.type == _SPAN and k == "name":
            if plain_span_name(v):
                data[k] = v
        elif event.type == "sandbox_started" and k == "runtime_inventory_sha256":
            if level == "usage" and isinstance(v, str) and _SHA256.fullmatch(v):
                data[k] = v
        elif event.type == "code_executed" and k in _CODE_EXECUTED_HANDLED_KEYS:
            if k in _CODE_EXECUTED_INT_NAME_KEYS:
                if isinstance(v, int) and not isinstance(v, bool):
                    data[k] = v
            elif k in _CODE_EXECUTED_STR_NAME_KEYS:
                if isinstance(v, str) and plain_attribute(k, v, model_keys=RUN_MODEL_KEYS):
                    data[k] = v
            elif k in _CODE_EXECUTED_BOOL_NAME_KEYS:
                if isinstance(v, bool):
                    data[k] = v
            elif level == "usage":
                if k in _CODE_EXECUTED_USAGE_NUM_KEYS and _number(v) and v >= 0:
                    data[k] = v
                elif k in _CODE_EXECUTED_USAGE_BOOL_KEYS and isinstance(v, bool):
                    data[k] = v
                elif k in _CODE_EXECUTED_USAGE_SHA_KEYS and isinstance(v, str) and _SHA256.fullmatch(v):
                    data[k] = v
        elif k in _DURABILITY_INT_NAME_KEYS:
            if isinstance(v, int) and not isinstance(v, bool):
                data[k] = v
        elif k in _HITL_USAGE_SHA_KEYS:
            if level == "usage" and isinstance(v, str) and _SHA256.fullmatch(v):
                data[k] = v
        elif k in _USAGE_KEYS:
            if level == "usage" and _number(v):
                data[k] = v
        elif k in _NAME_KEYS and not _number(v) and plain_attribute(k, v, model_keys=RUN_MODEL_KEYS):
            data[k] = v
        elif k in _EXPERIMENT_KEYS and plain_experiment(v):
            data[k] = v
        elif k in _APP_KEYS and (plain_app(v) or plain_project(v)):
            data[k] = v
    return data


def shown_at(
    event: EvidenceEvent,  # The evidence event
    level: str | None,  # The viewer's level, one of `LEVELS`; `None` when the policy has no live viewer
    record: RunRecord | None = None,  # The run, to read the event's payload from at `bodies`
) -> dict | None:  # The `event` item, without its `n`; `None` when level is `None`
    """Cut an event to the ``event`` item that a viewer at a level sees.

    At ``bodies`` the item holds the event's refs, and its payload if record can read it. Raises ProveviError
    for a level that is not one."""
    if level is None:
        return None
    if level not in LEVELS:
        raise ProveviError(f"{level!r} is not a level; use one of {', '.join(LEVELS)}")
    item = {"type": "event", "run_id": event.run_id, "seq": event.seq, "time": event.time, "event": event.type}
    if level == "bodies":
        item.update(component=event.component, actor=event.actor, data=dict(event.data), refs=list(event.refs))
        if event.payload and record is not None:
            item["payload"] = payload_of(record, event.payload)
        return item
    # provrun names some components after a tool that the model asked for.
    if plain_name(event.component):
        item["component"] = event.component
    if plain_name(event.actor):
        item["actor"] = event.actor
    item["data"] = _shown_data(event, level)
    return item


def payload_of(
    record: RunRecord,  # The run that holds the payload
    digest: str,  # The payload's SHA-256, as an event's `payload` names it
) -> Any:  # Parsed JSON, UTF-8 text with bad bytes replaced, or `None` if missing
    """Read a payload of a run.

    It cuts nothing by level, unlike shown_at and replay."""
    raw = record.payload_bytes(digest)
    if raw is None:
        return None
    try:
        return json.loads(raw)
    except (ValueError, RecursionError):  # JSON nested too deep to parse is kept as text
        return raw.decode("utf-8", errors="replace")


def answer_of(
    payload: Any,  # A model call's payload, as `payload_of` reads it
) -> str | None:  # The answer's text; `None` when the payload holds none
    """Find the text of a model call's answer in its payload.

    The payload holds a text from LiteLLM, or PydanticAI's messages, whose text parts are joined. A stream
    that failed part way keeps the text so far as ``partial_response``."""
    if not isinstance(payload, dict):
        return None
    if isinstance(payload.get("partial_response"), str):
        return payload["partial_response"]
    response = payload.get("response")
    if isinstance(response, str):
        return response
    if isinstance(response, list):
        parts = [
            p.get("content")
            for m in response
            if isinstance(m, dict)
            for p in m.get("parts") or []
            if isinstance(p, dict) and p.get("part_kind") == "text" and isinstance(p.get("content"), str)
        ]
        return "".join(parts) if parts else None
    return None


class _FallbackRecord(RunRecord):
    """Wrap a RunRecord to resolve missing payloads from runs_root or a pinned catalog bundle."""

    def __init__(
        self,
        inner: RunRecord,
        run_id: str,
        *,
        runs_root: Path | None = None,
        catalog: Any = None,
        pinned_bundle: str | None = None,
    ) -> None:
        self._inner = inner
        self._run_id = run_id
        self._runs_root = Path(runs_root) if runs_root is not None else None
        self._catalog = catalog
        self._pinned_bundle = pinned_bundle
        self._cache: dict[str, bytes | None] = {}

    def lines(self) -> list[str]:
        """Delegate event lines to the wrapped record."""
        return self._inner.lines()

    def manifest_bytes(self) -> bytes | None:
        """Delegate manifest bytes to the wrapped record."""
        return self._inner.manifest_bytes()

    def payload_files(self) -> tuple[set[str], list[str]]:
        """Delegate recorded payload listing to the wrapped record."""
        return self._inner.payload_files()

    def problems(self) -> list[str]:
        """Delegate store integrity checks to the wrapped record."""
        return self._inner.problems()

    def _fallback_bytes(self, name: str) -> bytes | None:
        """Read a payload from runs_root/<run_id>/evidence/payloads or pinned_bundle."""
        if not isinstance(name, str) or not _SHA256.fullmatch(name):
            return None
        if name in self._cache:
            return self._cache[name]
        raw: bytes | None = None
        if (
            self._runs_root is not None
            and isinstance(self._run_id, str)
            and self._run_id
            and "/" not in self._run_id
            and "\\" not in self._run_id
            and self._run_id not in (".", "..")
            and "\x00" not in self._run_id
        ):
            run_dir = self._runs_root / self._run_id
            payloads_dir = run_dir / "evidence" / "payloads"
            if (
                not run_dir.is_symlink()
                and run_dir.resolve().is_relative_to(self._runs_root.resolve())
                and not (run_dir / "evidence").is_symlink()
                and not payloads_dir.is_symlink()
                and payloads_dir.is_dir()
            ):
                cand = payloads_dir / name
                if not cand.is_symlink():
                    resolved = cand.resolve()
                    if resolved.is_relative_to(payloads_dir.resolve()) and resolved.is_file():
                        raw = resolved.read_bytes()
        if raw is None and self._catalog is not None and self._pinned_bundle:
            try:
                raw = read_bundle_file(self._catalog, self._pinned_bundle, f"evidence/payloads/{name}")
            except Exception:  # pragma: no cover - defensive bundle fallback
                raw = None
        self._cache[name] = raw
        return raw

    def payload_bytes(self, name: str) -> bytes | None:
        """Read payload bytes from the primary record, falling back to verified runs_root or pinned_bundle."""
        raw = self._inner.payload_bytes(name)
        if raw is None:
            raw = self._fallback_bytes(name)
        if raw is not None and isinstance(name, str) and _SHA256.fullmatch(name) and sha256_bytes(raw) != name:
            return None
        return raw

    def payload_digest(self, name: str) -> str | None:
        """Hash payload bytes from the primary record, falling back to runs_root and pinned_bundle."""
        digest = self._inner.payload_digest(name)
        if digest is not None:
            return digest
        raw = self._fallback_bytes(name)
        return sha256_bytes(raw) if raw is not None else None


def replay(
    store: EvidenceStore,  # The store that holds the run
    run_id: str,  # The run's ID
    level: str,  # The viewer's level, one of `LEVELS`
    *,
    folder: Path | None = None,  # The run's evidence folder; the file store finds it by itself when it is left out
    catalog: Any = None,  # Optional provcat Catalog used to fetch payloads from pinned_bundle when local files moved
    runs_root: Path | None = None,  # Optional runs root fallback when recorded payload paths moved
) -> Iterator[dict]:  # The feed's items, each with its `n` from 1
    """Give the feed of a run that has ended, from its evidence.

    The feed has an ``event`` item for each event, a ``text`` item at ``bodies`` after each model call and
    after a stream that failed part way, and a ``done`` item. Raises ProveviError, before the first item, if
    the run does not verify, as a run that has not ended does not."""
    if level not in LEVELS:
        raise ProveviError(f"{level!r} is not a level; use one of {', '.join(LEVELS)}")
    record = store.read_run(run_id, folder)
    if catalog is not None or runs_root is not None:
        from .store import QueryableEvidenceStore

        pinned_bundle: str | None = None
        if catalog is not None and isinstance(store, QueryableEvidenceStore):
            row = store.run(run_id)
            raw_pin = row.get("pinned_bundle") if isinstance(row, dict) else None
            if isinstance(raw_pin, str) and raw_pin.strip():
                pinned_bundle = raw_pin.strip()
        record = _FallbackRecord(
            record,
            run_id,
            runs_root=runs_root,
            catalog=catalog,
            pinned_bundle=pinned_bundle,
        )
    problems = verify(record, run_id)
    if problems:
        raise ProveviError(f"{run_id} does not verify, so it is not replayed: " + "; ".join(problems[:3]))
    events = [EvidenceEvent.from_line(line) for line in record.lines()]
    return _items(events, record, level, run_id)


def _items(events: list[EvidenceEvent], record: RunRecord, level: str, run_id: str) -> Iterator[dict]:
    """Yield numbered live feed items for a run's events."""
    items = []
    for e in events:
        items.append(shown_at(e, level, record))
        if level == "bodies" and e.type in ("model_called", "step_failed") and e.payload:
            text = answer_of(payload_of(record, e.payload))
            if text:
                items.append({"type": "text", "text": text})
    items.append({"type": "done", "status": _status(events[-1]), "run_id": run_id})
    for n, item in enumerate(items, 1):
        yield {"n": n, **item}


def _status(ending: EvidenceEvent) -> str:
    """completed, paused, failed, or cancelled for a run that provrun cancelled, whose
    run_failed names the error CancelledError."""
    if ending.type == "run_completed":
        return "completed"
    if ending.type == "run_paused":
        return "paused"
    error = ending.data.get("error")
    return "cancelled" if isinstance(error, str) and error.startswith("CancelledError") else "failed"
