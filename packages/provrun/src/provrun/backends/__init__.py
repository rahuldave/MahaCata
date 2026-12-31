"""Backends: run an agent spec in one place.

Every backend has the same asynchronous lifecycle, because a remote backend,
such as Foundry, starts a run, is asked about it later, and can cancel it:

    handle = await backend.start(ctx, agent, run)
    await backend.poll(handle)       # "running", "completed", "failed" or "cancelled"
    result = await backend.result(handle)
    await backend.cancel(handle)

``InProcessBackend`` runs the agent as an asyncio task in this process, so
start returns at once and result waits for the task. It writes
``sandbox_started`` and ``sandbox_completed`` around the run.
"""

from __future__ import annotations

import asyncio
import json
import math
import time
from abc import ABC, abstractmethod
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from importlib.metadata import entry_points
from typing import TYPE_CHECKING, Any

from ..errors import RunPausedSignal

if TYPE_CHECKING:
    from ..context import RunContext
    from ..spec import AgentSpec, RunSpec

__all__ = [
    "Backend",
    "InProcessBackend",
    "Pieces",
    "RunHandle",
    "RunResult",
    "backend_supports",
    "get_backend_class",
    "judge_backends",
    "list_backends",
    "load_backend",
]


@dataclass
class RunResult:
    """What a backend returns from one run."""

    output: str  # The agent's answer, as text
    duration: float  # The run's time in seconds; an in-process backend sets it
    usage: dict[str, int] = field(default_factory=dict)  # The token counts, such as input_tokens and output_tokens
    data: dict[str, Any] = field(default_factory=dict)  # Extra data reported by a backend; built-ins leave it empty


class Pieces:
    """The pieces of one streamed model request, with when the first came and the text so far.

    If the request fails partway, its ``step_failed`` holds the text that was
    already handed on, so the evidence has all that a viewer saw. A backend
    sets ``RunContext.pieces`` to the request's Pieces."""

    def __init__(self):
        self.started, self.first_ms, self.text = time.monotonic(), None, []

    def add(
        self,
        piece: str,  # One piece of the reply's text
    ) -> None:  # Nothing
        "Keep one piece, and the time to it in milliseconds if it is the first."
        if self.first_ms is None:
            self.first_ms = round((time.monotonic() - self.started) * 1000)
        self.text.append(piece)

    def record(
        self,
        data: dict,  # A step's data, which gets first_token_ms
    ) -> None:  # Nothing
        """Put the time to the first piece, if any came, into a step's data."""
        if self.first_ms is not None:
            data["first_token_ms"] = self.first_ms

    def failed(
        self,
        step: Any,  # The evidence Step of the request that failed
    ) -> None:  # Nothing
        """Put what came before a failure into the step that failed.

        The step's data gets first_token_ms and the number of pieces, and its
        payload the partial response, when there was text."""
        self.record(step.data)
        step.data["pieces"] = len(self.text)
        if self.text:
            step.payload = json.dumps({"partial_response": "".join(self.text)}, ensure_ascii=False)


@dataclass
class RunHandle:
    """A run that a backend has started, as start returns it."""

    run_id: str  # The run's ID
    backend: str  # The backend's name
    task: asyncio.Task | None = None  # The task of an in-process run
    remote_id: str | None = None  # A remote backend's own ID for the run


class Backend(ABC):
    """Runs an agent spec in one place, with the lifecycle the module shows.

    A spec names its backend by the name it is registered under in the entry
    point group provrun.backends."""

    name: str = ""  # The name the backend is registered under, such as "litellm"
    supports_tools: bool = False  # True when the backend runs native or brokered tool calls
    supports_offline_mock: bool = False  # True when the backend supports offline mock_response runs
    supports_code_pkg: bool = False  # True when the backend executes code+pkg:// workers
    accepts_tool_registry: bool = False  # True when constructor accepts registry=ToolRegistry
    allows_judge: bool = False  # True when the backend can run LLM/agentic evaluation judges

    @classmethod
    def format_model_id(
        cls,
        provider: str,  # Provider name from ModelManifest.provider
        pinned_model_id: str,  # Pinned model identifier from ModelManifest.pinned_model_id
    ) -> str:  # Model identifier formatted for this backend
        """Format a cataloged provider and pinned model ID for this backend."""
        if provider == "openrouter":
            return pinned_model_id if pinned_model_id.startswith("openrouter/") else f"openrouter/{pinned_model_id}"
        if "/" in pinned_model_id or provider == "local":
            return pinned_model_id
        return f"{provider}/{pinned_model_id}"

    @abstractmethod
    async def start(
        self,
        ctx: RunContext,  # The run; its recorder takes the evidence
        agent: AgentSpec,  # The agent to run
        run: RunSpec,  # The staged inputs and the run's folders
    ) -> RunHandle:  # The handle of the started run
        "Start one run."

    @abstractmethod
    async def poll(
        self,
        handle: RunHandle,  # The handle that start returned
    ) -> str:  # "running", "completed", "failed" or "cancelled"
        "Tell how a run stands."

    @abstractmethod
    async def result(
        self,
        handle: RunHandle,  # The handle that start returned
    ) -> RunResult:  # What the run gave back; it raises what the run raised
        "Wait for a run to end, and give its result."

    @abstractmethod
    async def cancel(
        self,
        handle: RunHandle,  # The handle that start returned
    ) -> None:  # Nothing, once the run is stopped
        "Stop a run."

    async def stream(
        self,
        handle: RunHandle,  # The handle that start returned
    ) -> AsyncIterator[dict]:  # Each event as the run makes it
        """Events as the run makes them. A backend without a stream gives none."""
        return
        yield  # pragma: no cover

    async def run(
        self,
        ctx: RunContext,  # The run
        agent: AgentSpec,  # The agent to run
        run: RunSpec,  # The staged inputs and the run's folders
    ) -> RunResult:  # What the run gave back
        "Start a run and wait for its result; a cancel while it waits cancels the run, and goes on."
        handle = await self.start(ctx, agent, run)
        try:
            return await self.result(handle)
        except asyncio.CancelledError:
            await self.cancel(handle)
            raise


class InProcessBackend(Backend):
    """A backend whose agent runs in this process."""

    @abstractmethod
    async def execute(
        self,
        ctx: RunContext,  # The run, active while execute runs, so current_run gives it
        agent: AgentSpec,  # The agent to run
        run: RunSpec,  # The staged inputs and the run's folders
    ) -> RunResult:  # What the agent gave back; the duration is set after
        "Run the agent, between sandbox_started and sandbox_completed, within the timeout in agent.limits."

    async def _supervise(self, ctx: RunContext, agent: AgentSpec, run: RunSpec) -> RunResult:
        """Run execute under timeout supervision and emit sandbox start and completion events."""
        name = self.__class__.__name__
        start_data: dict[str, Any] = {
            "agent": agent.name,
            "backend": self.name,
            "model": agent.model,
            "inputs": [i.agent_path for i in run.inputs],
        }
        if run.resolved_image is not None and hasattr(run.resolved_image, "sandbox_started_fields"):
            start_data.update(run.resolved_image.sandbox_started_fields())
        inv_payload: dict[str, Any] | None = None
        if run.runtime_inventory is not None:
            from provevi import sha256_bytes
            from provevi.events import canonical as _canonical

            inv_payload = run.runtime_inventory
            inv_sha = run.runtime_inventory_sha256 or sha256_bytes(_canonical(inv_payload).encode("utf-8"))
            start_data["runtime_inventory_sha256"] = inv_sha
        ctx.recorder.emit(
            "sandbox_started",
            name,
            refs=[ctx.run_uri],
            data=start_data,
            payload=inv_payload,
        )
        run._sandbox_started_emitted = True
        start = time.monotonic()
        with ctx.active():
            raw_timeout = agent.limits.get("timeout")
            timeout: float | None = None
            if raw_timeout is not None:
                if isinstance(raw_timeout, bool) or not isinstance(raw_timeout, (int, float)):
                    raise ValueError(f"agent.limits['timeout'] must be a positive number, got {raw_timeout!r}")
                t_val = float(raw_timeout)
                if not math.isfinite(t_val) or t_val <= 0:
                    raise ValueError(f"agent.limits['timeout'] must be a positive finite number, got {raw_timeout!r}")
                # Give isolated code+pkg and Code Mode runs a small grace margin so sandbox runners
                # kill the process group and raise cleanly instead of racing on CancelledError.
                timeout = t_val + 2.0 if (run.code_manifest is not None or agent.tool_mode != "direct") else t_val
            try:
                result = await asyncio.wait_for(self.execute(ctx, agent, run), timeout)
            except RunPausedSignal as paused:
                ctx.recorder.emit(
                    "sandbox_completed",
                    name,
                    refs=[ctx.run_uri],
                    data={
                        "status": "paused",
                        "wait_id": paused.wait_id,
                        "reason": paused.reason,
                        "duration": time.monotonic() - start,
                    },
                )
                raise
            except BaseException as e:
                ctx.recorder.emit(
                    "sandbox_completed",
                    name,
                    refs=[ctx.run_uri],
                    data={
                        "status": "failed",
                        "error": f"{e.__class__.__name__}: {e}",
                        "duration": time.monotonic() - start,
                    },
                )
                raise
        result.duration = time.monotonic() - start
        ctx.recorder.emit(
            "sandbox_completed",
            name,
            refs=[ctx.run_uri],
            data={"status": "completed", "duration": result.duration, "usage": result.usage},
        )
        return result

    async def start(
        self,
        ctx: RunContext,  # The run; its recorder takes sandbox_started and sandbox_completed
        agent: AgentSpec,  # The agent to run
        run: RunSpec,  # The staged inputs and the run's folders
    ) -> RunHandle:  # The handle, which holds the task
        "Start execute as an asyncio task, and return at once."
        task = asyncio.get_running_loop().create_task(self._supervise(ctx, agent, run))
        return RunHandle(ctx.run_id, self.name, task=task)

    async def poll(
        self,
        handle: RunHandle,  # The handle that start returned
    ) -> str:  # "running", "completed", "failed" or "cancelled", from the task
        "Tell how the task stands."
        t = handle.task
        if not t.done():
            return "running"
        if t.cancelled():
            return "cancelled"
        return "failed" if t.exception() else "completed"

    async def result(
        self,
        handle: RunHandle,  # The handle that start returned
    ) -> RunResult:  # What execute returned; it raises what execute raised
        "Wait for the task."
        return await handle.task

    async def cancel(
        self,
        handle: RunHandle,  # The handle that start returned
    ) -> None:  # Nothing, once the task has stopped; its error is dropped
        "Cancel the task if it is going on, and wait for it to stop."
        if handle.task and not handle.task.done():
            handle.task.cancel()
            try:
                await handle.task
            except (asyncio.CancelledError, Exception):
                pass


_BACKEND_CAPABILITY_NAMES: frozenset[str] = frozenset(
    {
        "supports_tools",
        "supports_offline_mock",
        "supports_code_pkg",
        "accepts_tool_registry",
        "allows_judge",
    }
)


def list_backends() -> dict[str, type[Backend]]:  # Map of registered backend names to their Backend classes
    """Return every backend class registered under the ``provrun.backends`` entry-point group."""
    found: dict[str, type[Backend]] = {}
    for ep in entry_points(group="provrun.backends"):
        loaded = ep.load()
        if isinstance(loaded, type) and issubclass(loaded, Backend):
            found[ep.name] = loaded
    return found


def get_backend_class(
    name: str,  # Registered backend name such as "litellm", "pydantic-ai", or "workflow"
) -> type[Backend] | None:  # Registered Backend class, or None when unknown
    """Look up the registered ``Backend`` class for ``name`` without instantiating it."""
    clean = name.strip() if isinstance(name, str) else ""
    if not clean:
        return None
    matched: type[Backend] | None = None
    for ep in entry_points(group="provrun.backends"):
        if ep.name == clean:
            loaded = ep.load()
            if isinstance(loaded, type) and issubclass(loaded, Backend):
                matched = loaded
    return matched


def backend_supports(
    name: str,  # Registered backend name such as "litellm", "pydantic-ai", or "workflow"
    capability: str,  # Boolean capability attribute name on Backend (e.g. "supports_tools")
) -> bool:  # True when the registered backend class declares capability=True
    """Return True when the backend registered under ``name`` declares ``capability`` as True."""
    if capability not in _BACKEND_CAPABILITY_NAMES:
        raise ValueError(
            f"unknown backend capability {capability!r}; expected one of {sorted(_BACKEND_CAPABILITY_NAMES)}"
        )
    backend_cls = get_backend_class(name)
    return bool(backend_cls is not None and getattr(backend_cls, capability, False))


def judge_backends() -> frozenset[str]:  # Set of registered backend names permitted for judge runs
    """Return the frozenset of registered backend names with ``allows_judge=True``."""
    return frozenset(name for name, cls in list_backends().items() if cls.allows_judge)


def load_backend(
    name: str,  # Registered backend name in the provrun.backends entry-point group
    **options: Any,  # Keyword arguments forwarded to the backend constructor
) -> Backend:  # Instantiated Backend registered under name
    """The backend registered under name in the entry point group provrun.backends."""
    clean = name.strip() if isinstance(name, str) else ""
    backend_cls = get_backend_class(clean)
    if backend_cls is None:
        known = sorted({ep.name for ep in entry_points(group="provrun.backends")})
        raise ValueError(f"no backend {name!r}; known: {', '.join(known)}")
    return backend_cls(**options)
