"""Errors raised by provrun.

Every error that provrun raises on purpose is a ProvrunError, so a program
that calls provrun can catch them in one place."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

import provevi

__all__ = [
    "EXIT_CODE_PAUSED",
    "ExecutionFencedError",
    "ProvrunError",
    "RunFileError",
    "RunNotFound",
    "RunPausedSignal",
    "RunSettingError",
    "UnsafeEffectAmbiguousError",
]

EXIT_CODE_PAUSED: int = 75  # Exit status used by sandboxed workers and Code Mode turns after opening a durable wait


class ProvrunError(Exception):
    """Base class for every provrun error."""


class ExecutionFencedError(ProvrunError):
    """A control-plane mutation was rejected because the execution is cancelled, terminal, or fenced."""


class RunFileError(ProvrunError, ValueError):
    """A run file, or its run section, is missing a part or has a bad one."""


class RunSettingError(ProvrunError, ValueError):
    """A setting passed to a run, such as its environment or evidence mode, is bad."""


class RunNotFound(ProvrunError, provevi.RunNotFound):
    """No run folder has the run ID or path that was given.

    It is also a provevi RunNotFound."""


class UnsafeEffectAmbiguousError(ProvrunError):
    """An effect marked ``unsafe_to_retry`` is ambiguous or interrupted and cannot be retried automatically."""

    def __init__(
        self,
        message: str,  # Human-readable description of the ambiguous effect
        *,
        effect_key: str,  # Deterministic SHA-256 effect key in provrun_effects
        tool_name: str,  # Logical tool or workflow step name
        status: str,  # Observed provrun_effects status ("ambiguous", "started", or "failed")
    ) -> None:
        super().__init__(message)
        self.effect_key = effect_key
        self.tool_name = tool_name
        self.status = status


class RunPausedSignal(ProvrunError):
    """Signal raised by a backend or ``EffectInterpreter`` to seal the current attempt with ``run_paused``."""

    def __init__(
        self,
        message: str = "run paused awaiting human input",  # Human-readable summary of why the run paused
        *,
        wait_id: str | None = None,  # Active wait identifier in provrun_waits, if opened
        reason: str = "waiting_human",  # Pause reason recorded in evidence ("waiting_human" or "paused")
        pause_data: Mapping[str, Any] | None = None,  # Non-secret scalar metadata recorded on run_paused
    ) -> None:
        super().__init__(message)
        self.wait_id = wait_id
        self.reason = reason
        meta: dict[str, Any] = dict(pause_data) if pause_data is not None else {}
        if wait_id is not None and "wait_id" not in meta:
            meta["wait_id"] = wait_id
        meta.setdefault("reason", reason)
        self.pause_data = meta
