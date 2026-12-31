"""A PydanticAI agent with a filesystem sandbox, in this process.

The agent sees three core folders (plus optional read-only ``/paged``,
``/skills``, ``/context/packs`` and writable ``/workspace``):

    /input     the staged inputs, read-only
    /output    what the run hands back, writable
    /scratch   working space, writable, not part of the bundle

When the run starts a host ``BrokerGatewayServer`` (for ``mcp_servers`` or
``provcat_ro_prefixes``), the backend attaches ``broker_gateway_toolset`` so
the model calls brokered MCP tools directly over the per-run Unix socket.

provrun, not the agent, writes the evidence. One PydanticAI capability,
``evidence_capability``, sees every step of the run:

- each model request, streamed or not, writes ``model_called``;
- each call of a local function tool, from any toolset or capability, writes
  ``tool_called`` (brokered MCP calls skip duplicate recording here because
  ``BrokerGateway`` writes the single authoritative ``observed`` ``tool_called``
  event itself);
- a call that waits for approval, or is deferred, writes ``tool_called`` with
  ``deferred`` set, and writes it again when it runs;
- the output tool, when the agent answers through one, writes ``tool_called``
  with ``output_tool`` set. In a streamed request it is written before the
  ``model_called`` whose response asked for it, because PydanticAI checks the
  output while the stream is still open;
- each tool that the provider ran itself, and returned in a response, writes
  ``tool_called`` with ``provider_run`` set and confidence ``parsed``, because
  provrun sees only the provider's account of it.

The backend itself has text output and no provider tools, so it never makes
the last two; they matter to other callers of the capability.

After the run, the whole message history is imported as one
``trace_imported`` event with confidence ``parsed``.
"""

from __future__ import annotations

import asyncio
import dataclasses
import hashlib
import inspect
import itertools
import json
import logging
import math
import os
import re
import stat
import threading
import urllib.parse
import uuid
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any

from provevi.events import canonical as _canonical
from provevi.events import sha256_bytes

from .. import otel, telemetry
from ..checkpoints import (
    read_checkpoint_blob,
    restore_scratch_turns,
    restore_workspace_delta,
    snapshot_scratch_turns,
    snapshot_workspace_delta,
    write_checkpoint_blob,
)
from ..cost import estimate_call_cost, extract_usage_details
from ..durability_store import CheckpointRecord, WaitRecord, flush_journal_outbox
from ..effects import (
    MAX_WAIT_CONTEXT_BYTES,
    _DEFAULT_DEADLINE_SECONDS,
    _loads_strict_json,
    _utc_after_seconds,
    _validate_strict_json,
    current_effect_interpreter,
)
from ..errors import ExecutionFencedError, ProvrunError, RunPausedSignal, RunSettingError
from ..mcp_cli import broker_http_request
from ..mcp_gateway import McpGatewayError
from ..outputs import write_regular_file_nofollow
from . import InProcessBackend, Pieces, RunResult

if TYPE_CHECKING:
    from pydantic_ai.capabilities import AbstractCapability
    from pydantic_ai.toolsets import AbstractToolset

    from ..context import RunContext
    from ..effects import EffectInterpreter
    from ..spec import AgentSpec, RunSpec
    from ..tools import ToolRegistry

_LOG = logging.getLogger(__name__)
_RESTORED_TURN_LOG_RE = re.compile(r"^(turn_[A-Za-z0-9._-]+)_(?:stdout|stderr)\.txt\Z")

__all__ = ["PydanticAIBackend", "broker_gateway_toolset", "code_mode_toolset", "evidence_capability"]


def _needs():
    """Verify that optional pydantic-ai dependencies are installed."""
    try:
        import pydantic_ai  # noqa: F401
        import pydantic_ai_filesystem_sandbox  # noqa: F401
    except ImportError as e:
        raise ImportError("the pydantic-ai backend needs provrun[pydantic-ai]") from e


def _dump(obj: Any) -> str:
    """Serialize obj to JSON text without ASCII escaping, falling back to str."""
    return json.dumps(obj, ensure_ascii=False, default=str)


def _stream_handler(ctx: RunContext):
    """A PydanticAI event stream handler: it hands each piece of text to the
    run as it comes, and keeps it with the model request it belongs to."""
    from pydantic_ai.messages import PartDeltaEvent, PartStartEvent, TextPart, TextPartDelta

    async def handle(run_ctx, events) -> None:
        """Forward streamed text parts to the run context and active Pieces tracker."""
        async for event in events:
            piece = None
            if isinstance(event, PartStartEvent) and isinstance(event.part, TextPart):
                piece = event.part.content
            elif isinstance(event, PartDeltaEvent) and isinstance(event.delta, TextPartDelta):
                piece = event.delta.content_delta
            if piece:
                pieces = getattr(ctx, "pieces", None)
                if pieces is not None:
                    pieces.add(piece)
                ctx.text(piece)

    return handle


def evidence_capability(
    ctx: RunContext,  # The run whose recorder takes model_called, tool_called and the other events
) -> AbstractCapability:  # A capability to pass in an agent's capabilities; it needs provrun[pydantic-ai]
    """Make the PydanticAI capability that writes provrun's evidence for one run.

    Code other than the backend can pass it to its own agent, streamed or not."""
    from pydantic_ai import ApprovalRequired, CallDeferred, ModelRetry
    from pydantic_ai.capabilities import AbstractCapability
    from pydantic_ai.messages import (
        BaseToolCallPart,
        ModelMessagesTypeAdapter,
        NativeToolCallPart,
        NativeToolReturnPart,
    )
    from pydantic_ai_filesystem_sandbox import SandboxError

    def provider_tools(response, model_span) -> None:
        """Record parsed tool_called events for provider-executed tools in response."""
        results = {p.tool_call_id: p for p in response.parts if isinstance(p, NativeToolReturnPart)}
        for part in response.parts:
            if not isinstance(part, NativeToolCallPart):
                continue
            result = results.get(part.tool_call_id)
            component = f"provider:{part.tool_name}"
            data = {
                "tool": part.tool_name,
                "id": part.tool_call_id,
                "provider_run": True,
                "provider": part.provider_name,
            }
            # provrun did not see the call run, so its span marks only where the
            # call sits: a child of the model call whose response reported it.
            with otel.span("tool_called", ctx.recorder.run_id, component, parent=model_span) as s:
                otel.annotate(s, data)
                data.update(otel.ids(s))
            ctx.recorder.emit(
                "tool_called",
                component,
                confidence="parsed",
                data=data,
                payload=_dump({"args": part.args, "result": result.content if result is not None else None}),
            )

    class EvidenceCapability(AbstractCapability):
        """PydanticAI capability that records model, tool, and output tool evidence."""

        async def wrap_model_request(self, run_ctx, *, request_context, handler):
            """Record a model_called step and provider tool events around one model request."""
            with ctx.recorder.step(
                "model_called",
                "PydanticAIBackend",
                data={"model": request_context.model.model_name, "streamed": bool(request_context.streaming)},
            ) as step:
                pieces = Pieces()
                try:  # the backend's stream handler adds this request's pieces; a ctx with __slots__ goes without
                    ctx.pieces = pieces
                except AttributeError:
                    pass
                model_span = otel.current()
                telemetry.recheck(getattr(ctx, "telemetry", None))
                try:
                    response = await handler(request_context)
                except BaseException:
                    if request_context.streaming:
                        pieces.failed(step)
                    raise
                finally:
                    telemetry.recheck(getattr(ctx, "telemetry", None), fail=False)
                if getattr(ctx, "telemetry", None) is not None:
                    getattr(ctx, "telemetry", None).fail_if_found()
                usage = response.usage
                if response.model_name:
                    step.data["answered_by"] = response.model_name  # a FallbackModel names the one that answered
                details = extract_usage_details(usage)
                usage_fields: dict[str, Any] = {
                    "input_tokens": details["input_tokens"],
                    "output_tokens": details["output_tokens"],
                }
                if details["cached_tokens"] > 0:
                    usage_fields["cached_tokens"] = details["cached_tokens"]
                if details["reasoning_tokens"] > 0:
                    usage_fields["reasoning_tokens"] = details["reasoning_tokens"]
                priced_model = response.model_name or request_context.model.model_name
                custom_prices = getattr(ctx, "custom_prices", None)
                cost_info = estimate_call_cost(priced_model, **details, custom_prices=custom_prices)
                if (
                    not cost_info
                    and request_context.model.model_name
                    and priced_model != request_context.model.model_name
                ):
                    cost_info = estimate_call_cost(
                        request_context.model.model_name, **details, custom_prices=custom_prices
                    )
                step.data.update(usage_fields, **cost_info, finish_reason=response.finish_reason)
                pieces.record(step.data)
                # Every tool call the model asks for, valid or not. PydanticAI checks the
                # arguments before a tool runs, so tool_called misses a bad one.
                step.data["tool_calls"] = [
                    {"tool": part.tool_name, "id": part.tool_call_id}
                    for part in response.parts
                    if isinstance(part, BaseToolCallPart)
                ]
                step.payload = json.dumps(
                    {
                        "request": json.loads(ModelMessagesTypeAdapter.dump_json(request_context.messages)),
                        "response": json.loads(ModelMessagesTypeAdapter.dump_json([response])),
                    },
                    ensure_ascii=False,
                )
            provider_tools(response, model_span)
            return response

        async def wrap_tool_execute(self, run_ctx, *, call, tool_def, args, handler):
            """Record a tool_called step around one function tool execution."""
            if _is_broker_gateway_tool(run_ctx, call.tool_name):
                # BrokerGateway emits the authoritative observed tool_called event itself.
                return await handler(args)
            name = call.tool_name
            try:
                deferred = None
                with ctx.recorder.step("tool_called", f"tool:{name}", data={"tool": name}) as step:
                    step.payload = _dump({"args": args})
                    try:
                        result = await handler(args)
                    except (ApprovalRequired, CallDeferred) as e:
                        # Not a failure: the call waits, and runs again once approved.
                        deferred = e
                        step.data["deferred"] = type(e).__name__
                    else:
                        step.payload = _dump({"args": args, "result": result})
                if deferred is not None:
                    raise deferred
            except SandboxError as e:
                # The refusal is in the evidence as step_failed; the model is told, and can try another way.
                raise ModelRetry(str(e)) from e
            return result

        async def wrap_output_process(self, run_ctx, *, output_context, output, handler):
            """Record a tool_called step when the agent answers through an output tool."""
            call = output_context.tool_call
            if call is None or run_ctx.partial_output:
                return await handler(output)
            with ctx.recorder.step(
                "tool_called", f"tool:{call.tool_name}", data={"tool": call.tool_name, "output_tool": True}
            ) as step:
                step.payload = _dump({"args": call.args})
                result = await handler(output)
                step.payload = _dump({"args": call.args, "result": result})
            return result

    return EvidenceCapability()


_BROKER_GATEWAY_SENTINEL: Any = object()
_CODE_MODE_RUN_CODE_SENTINEL: Any = object()
_SKIP_TOOL_CALLED_SENTINELS: tuple[Any, ...] = (_BROKER_GATEWAY_SENTINEL, _CODE_MODE_RUN_CODE_SENTINEL)
_SAFE_TOOL_CHARS = re.compile(r"[^A-Za-z0-9_-]+")
_MAX_TOOL_NAME_LEN = 64
_RETRYABLE_GATEWAY_STATUSES: frozenset[int] = frozenset({400, 403, 404, 408, 413, 429, 502})


def _is_broker_gateway_tool(run_ctx: Any, tool_name: str) -> bool:
    """Return True when tool_name emits its own authoritative evidence (BrokerGateway or CodeMode run_code)."""
    tm = getattr(run_ctx, "tool_manager", None)
    tools = getattr(tm, "tools", None)
    if not isinstance(tools, Mapping):
        return False
    cur: Any = tools.get(tool_name)
    seen: set[int] = set()
    while cur is not None and id(cur) not in seen:
        seen.add(id(cur))
        marker = getattr(cur, "_provrun_broker_gateway_sentinel", None)
        if any(marker is s for s in _SKIP_TOOL_CALLED_SENTINELS):
            return True
        cur = getattr(cur, "source_tool", None)
    return False


def _make_gateway_tool_name(server_name: str, tool_name: str, server_uri: str, used: set[str]) -> str:
    """Build a provider-safe (<= 64 chars, [A-Za-z0-9_-]) unique MCP tool name."""
    safe_srv = _SAFE_TOOL_CHARS.sub("_", server_name).strip("_") or "server"
    safe_tool = _SAFE_TOOL_CHARS.sub("_", tool_name).strip("_") or "tool"
    candidate = f"mcp__{safe_srv}__{safe_tool}"
    if len(candidate) > _MAX_TOOL_NAME_LEN or candidate in used:
        digest = hashlib.sha256(f"{server_uri}\0{tool_name}".encode()).hexdigest()[:8]
        base = candidate[: _MAX_TOOL_NAME_LEN - 9].rstrip("_") or "mcp"
        candidate = f"{base}_{digest}"
        suffix = 1
        while candidate in used:
            tag = f"_{digest}_{suffix}"
            candidate = f"{base[: _MAX_TOOL_NAME_LEN - len(tag)].rstrip('_') or 'mcp'}{tag}"
            suffix += 1
    used.add(candidate)
    return candidate


def _normalize_tool_schema(raw_schema: Any) -> dict[str, Any]:
    """Normalize an MCP tool inputSchema into a valid JSON Schema object for PydanticAI."""
    if isinstance(raw_schema, Mapping):
        schema = dict(raw_schema)
        if "type" not in schema:
            schema["type"] = "object"
        if schema.get("type") == "object" and not isinstance(schema.get("properties"), Mapping):
            schema["properties"] = {}
        return schema
    return {"type": "object", "properties": {}}


def _extract_gateway_error(payload: Mapping[str, Any], status: int) -> str:
    """Extract a readable error message from a BrokerGateway JSON or JSON-RPC response."""
    err = payload.get("error")
    if isinstance(err, Mapping):
        msg = err.get("message")
        if isinstance(msg, str) and msg.strip():
            return msg.strip()
    if isinstance(err, str) and err.strip():
        return err.strip()
    return f"HTTP {status}"


def broker_gateway_toolset(
    *,
    execution_id: str,  # Per-run Broker Gateway execution ID
    token: str,  # Per-run Broker Gateway bearer token
    socket_path: str | Path | None = None,  # Path to Broker Gateway Unix domain socket
    broker_url: str | None = None,  # Optional HTTP/HTTPS Broker Gateway URL when not using UDS
    timeout: float = 30.0,  # Per-request HTTP timeout in seconds
    max_retries: int = 1,  # Maximum tool retries on ModelRetry
    toolset_id: str | None = None,  # Optional explicit PydanticAI toolset ID
) -> AbstractToolset[Any]:  # Native PydanticAI AbstractToolset proxying BrokerGateway MCP tools
    """Create a PydanticAI toolset backed directly by provrun's BrokerGateway over UDS or HTTP.

    Tool discovery runs once per agent run via ``GET /api/v1/broker/{execution_id}/tools``.
    Each exposed tool is namespaced as ``mcp__<server>__<tool>`` and routed back to the
    exact ``server_uri`` via ``POST /api/v1/broker/{execution_id}/mcp`` so all broker policy,
    credential leasing, rate limits, response caps, and ``observed`` evidence apply.
    An HTTP 202 ``waiting_human`` reply raises ``RunPausedSignal`` (or ``McpGatewayError``
    with status 502 when ``wait_id`` is missing).
    """
    _needs()
    clean_exec = execution_id.strip() if isinstance(execution_id, str) else ""
    if not clean_exec:
        raise ValueError("broker_gateway_toolset requires a non-empty execution_id")
    clean_token = token.strip() if isinstance(token, str) else ""
    if not clean_token:
        raise ValueError("broker_gateway_toolset requires a non-empty token")
    if isinstance(socket_path, Path) and not socket_path.parts:
        raise ValueError("broker_gateway_toolset socket_path cannot be empty")
    clean_sock = Path(socket_path) if socket_path is not None and str(socket_path).strip() else None
    clean_url = broker_url.strip() if isinstance(broker_url, str) and broker_url.strip() else None
    if clean_sock is None and clean_url is None:
        raise ValueError("broker_gateway_toolset requires socket_path or broker_url")
    if clean_sock is not None and clean_url is not None:
        raise ValueError("broker_gateway_toolset accepts either socket_path or broker_url, not both")
    if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or not math.isfinite(timeout) or timeout <= 0:
        raise ValueError(f"timeout must be a positive finite number, got {timeout!r}")
    if isinstance(max_retries, bool) or not isinstance(max_retries, int) or max_retries < 0:
        raise ValueError(f"max_retries must be a non-negative integer, got {max_retries!r}")

    from pydantic_ai import ModelRetry
    from pydantic_ai.mcp import TOOL_SCHEMA_VALIDATOR
    from pydantic_ai.tools import ToolDefinition
    from pydantic_ai.toolsets import AbstractToolset, ToolsetTool

    quoted_exec = urllib.parse.quote(clean_exec, safe="")
    eff_id = toolset_id if toolset_id is not None else f"broker-gateway:{clean_exec}"

    @dataclasses.dataclass(kw_only=True)
    class _BrokerGatewayToolsetTool(ToolsetTool[Any]):
        """ToolsetTool subclass carrying an unspoofable marker for BrokerGateway evidence dedup."""

        _provrun_broker_gateway_sentinel = _BROKER_GATEWAY_SENTINEL

    class BrokerGatewayToolset(AbstractToolset[Any]):
        """PydanticAI AbstractToolset proxying MCP tool discovery and calls through BrokerGateway."""

        def __init__(self) -> None:
            self._cached_tools: dict[str, ToolsetTool[Any]] | None = None
            self._routes: dict[str, tuple[str, str, str]] = {}
            self._req_id: int = 0

        @property
        def id(self) -> str | None:
            """Return the unique identifier for this BrokerGateway toolset."""
            return eff_id

        async def for_run(self, ctx: Any) -> AbstractToolset[Any]:
            """Return a fresh per-run toolset instance so tool caches stay isolated across runs."""
            return BrokerGatewayToolset()

        async def __aenter__(self) -> BrokerGatewayToolset:
            """Reset per-run tool discovery cache upon entering an agent run."""
            self._cached_tools = None
            self._routes = {}
            return self

        async def __aexit__(self, *args: Any) -> bool | None:
            """Clear cached tool definitions upon leaving an agent run."""
            self._cached_tools = None
            self._routes = {}
            return None

        async def get_tools(self, ctx: Any) -> dict[str, ToolsetTool[Any]]:
            """Fetch and cache the policy-filtered MCP tool catalog from BrokerGateway once per run."""
            if self._cached_tools is not None:
                return self._cached_tools
            try:
                status, payload = await asyncio.to_thread(
                    broker_http_request,
                    "GET",
                    f"/api/v1/broker/{quoted_exec}/tools",
                    token=clean_token,
                    socket_path=clean_sock,
                    broker_url=clean_url,
                    timeout=float(timeout),
                )
            except ProvrunError as exc:
                raise McpGatewayError(f"BrokerGateway discovery transport error: {exc}", status_code=502) from exc
            if status != 200:
                msg = _extract_gateway_error(payload, status)
                raise McpGatewayError(f"BrokerGateway tool discovery failed (HTTP {status}): {msg}", status_code=status)
            raw_tools = payload.get("tools")
            if not isinstance(raw_tools, list):
                raise McpGatewayError("BrokerGateway /tools response missing list field 'tools'", status_code=502)

            used: set[str] = set()
            tools_map: dict[str, ToolsetTool[Any]] = {}
            routes: dict[str, tuple[str, str, str]] = {}
            for item in raw_tools:
                if not isinstance(item, Mapping):
                    continue
                orig_name = str(item.get("name") or "").strip()
                server_uri = str(item.get("server_uri") or "").strip()
                server_name = str(item.get("server") or "").strip() or server_uri
                if not orig_name or not server_uri:
                    continue
                exposed = _make_gateway_tool_name(server_name, orig_name, server_uri, used)
                raw_desc = item.get("description")
                desc_parts = [f"[MCP {server_name}]"]
                if isinstance(raw_desc, str) and raw_desc.strip():
                    desc_parts.append(raw_desc.strip())
                tdef = ToolDefinition(
                    name=exposed,
                    description=" ".join(desc_parts),
                    parameters_json_schema=_normalize_tool_schema(item.get("inputSchema")),
                    metadata={
                        "broker_gateway": True,
                        "server_uri": server_uri,
                        "server_name": server_name,
                        "mcp_tool": orig_name,
                    },
                )
                tools_map[exposed] = _BrokerGatewayToolsetTool(
                    toolset=self,
                    tool_def=tdef,
                    max_retries=max_retries,
                    args_validator=TOOL_SCHEMA_VALIDATOR,
                )
                routes[exposed] = (server_uri, orig_name, server_name)
            self._cached_tools = tools_map
            self._routes = routes
            return tools_map

        async def call_tool(
            self,
            name: str,
            tool_args: dict[str, Any],
            ctx: Any,
            tool: ToolsetTool[Any],
        ) -> Any:
            """Execute one MCP tool call through BrokerGateway and map errors to ModelRetry or McpGatewayError."""
            route = self._routes.get(name)
            if route is None:
                raise ModelRetry(f"Unknown broker gateway tool {name!r}")
            server_uri, orig_name, server_name = route
            if not isinstance(tool_args, Mapping):
                raise ModelRetry(f"Arguments for {name!r} must be a JSON object")
            args_dict = dict(tool_args)
            try:
                json.dumps(args_dict, allow_nan=False)
            except (ValueError, TypeError) as exc:
                raise ModelRetry(f"Arguments for {name!r} must be valid finite JSON: {exc}") from None
            self._req_id += 1
            rpc_body = {
                "jsonrpc": "2.0",
                "id": self._req_id,
                "method": "tools/call",
                "params": {
                    "name": orig_name,
                    "arguments": args_dict,
                    "_meta": {"server": server_uri},
                },
            }
            try:
                status, payload = await asyncio.to_thread(
                    broker_http_request,
                    "POST",
                    f"/api/v1/broker/{quoted_exec}/mcp",
                    token=clean_token,
                    socket_path=clean_sock,
                    broker_url=clean_url,
                    body=rpc_body,
                    server_header=server_uri,
                    timeout=float(timeout),
                )
            except ProvrunError as exc:
                raise McpGatewayError(f"BrokerGateway call transport error: {exc}", status_code=502) from exc

            if status == 202 and payload.get("status") == "waiting_human":
                from ..errors import RunPausedSignal

                raw_wid = payload.get("wait_id")
                wait_id_val = raw_wid.strip() if isinstance(raw_wid, str) and raw_wid.strip() else None
                if wait_id_val is None:
                    raise McpGatewayError(
                        f"BrokerGateway HTTP 202 waiting_human response for {server_name}/{orig_name} "
                        "missing non-empty 'wait_id'",
                        status_code=502,
                    )
                pause_meta = {
                    k: payload[k]
                    for k in ("wait_id", "wait_key", "effect_key", "kind", "policy_rule")
                    if payload.get(k) is not None
                }
                pause_meta["wait_id"] = wait_id_val
                pause_meta["reason"] = "waiting_human"
                raise RunPausedSignal(
                    f"MCP tool {server_name}/{orig_name} paused awaiting human approval",
                    wait_id=wait_id_val,
                    reason="waiting_human",
                    pause_data=pause_meta,
                )
            if status in _RETRYABLE_GATEWAY_STATUSES:
                msg = _extract_gateway_error(payload, status)
                raise ModelRetry(f"MCP tool {server_name}/{orig_name} failed (HTTP {status}): {msg}")
            if status != 200:
                msg = _extract_gateway_error(payload, status)
                raise McpGatewayError(
                    f"BrokerGateway call failed for {server_name}/{orig_name} (HTTP {status}): {msg}",
                    status_code=status,
                )
            if payload.get("error") is not None:
                msg = _extract_gateway_error(payload, status)
                raise ModelRetry(f"MCP tool {server_name}/{orig_name} failed: {msg}")
            if "result" not in payload:
                raise McpGatewayError(
                    f"BrokerGateway response for {server_name}/{orig_name} missing 'result'",
                    status_code=502,
                )
            result = payload["result"]
            if isinstance(result, Mapping) and result.get("isError") is True:
                raise ModelRetry(f"MCP tool {server_name}/{orig_name} returned an error: {_dump(result)}")
            return result

    return BrokerGatewayToolset()


def code_mode_toolset(
    sandbox_session: Any,  # Active CodeRunner / CodeSandboxSession executing sandboxed code turns
    tool_index: Mapping[str, Any],  # Host policy-filtered MCP tool index snapshot
    ctx: RunContext,  # RunContext whose recorder receives authoritative code_executed events
    *,
    policy: Any = None,  # Optional ProfilePolicy supplying code_mode_max_turns
    max_retries: int = 1,  # Maximum tool retries on ModelRetry
    toolset_id: str | None = None,  # Optional explicit PydanticAI toolset ID
) -> AbstractToolset[Any]:  # Native PydanticAI AbstractToolset exposing search_tools and run_code
    """Create a PydanticAI toolset exposing ``search_tools`` and ``run_code`` over a ``CodeSandboxSession``.

    ``run_code`` executes inside ``sandbox_session``'s serialization lock, stamps host-authoritative
    ``code_turn_id`` on ``BrokerGatewaySession``, emits one ``code_executed`` event directly via
    ``ctx.recorder.emit()`` (never ``step_failed`` on non-zero script exit), and carries a sentinel
    suppressing duplicate ``tool_called`` recording in ``evidence_capability``.
    """
    _needs()
    from pydantic_ai import ModelRetry
    from pydantic_ai.mcp import TOOL_SCHEMA_VALIDATOR
    from pydantic_ai.tools import ToolDefinition
    from pydantic_ai.toolsets import AbstractToolset, ToolsetTool

    from ..code_sandbox import DEFAULT_CODE_MODE_MAX_TURNS, VALID_CODE_LANGS

    eff_id = toolset_id if toolset_id is not None else f"code-mode:{ctx.run_id}"
    max_turns = (
        int(policy.code_mode_max_turns)
        if policy is not None and getattr(policy, "code_mode_max_turns", None) is not None
        else int(getattr(sandbox_session, "max_turns", DEFAULT_CODE_MODE_MAX_TURNS))
    )
    raw_tools = list(tool_index.get("tools") or []) if isinstance(tool_index, Mapping) else []
    raw_servers = list(tool_index.get("servers") or []) if isinstance(tool_index, Mapping) else []

    @dataclasses.dataclass(kw_only=True)
    class _CodeModeRunCodeTool(ToolsetTool[Any]):
        """ToolsetTool subclass suppressing duplicate tool_called wrapping for run_code."""

        _provrun_broker_gateway_sentinel = _CODE_MODE_RUN_CODE_SENTINEL

    class CodeModeToolset(AbstractToolset[Any]):
        """PydanticAI AbstractToolset providing on-demand tool search and sandboxed code execution."""

        def __init__(self) -> None:
            self._turn_seq = itertools.count(1)

        @property
        def id(self) -> str | None:
            """Return the unique identifier for this Code Mode toolset."""
            return eff_id

        async def get_tools(self, run_ctx: Any) -> dict[str, ToolsetTool[Any]]:
            """Expose ``search_tools`` and ``run_code`` tool definitions to the model."""
            del run_ctx
            search_def = ToolDefinition(
                name="search_tools",
                description=(
                    "Search the policy-filtered MCP tool catalog on demand. "
                    "Returns matching tool names, descriptions, input JSON schemas, and CLI wrapper paths."
                ),
                parameters_json_schema={
                    "type": "object",
                    "properties": {
                        "query": {
                            "type": "string",
                            "description": "Case-insensitive substring query (empty string lists all tools).",
                            "default": "",
                        },
                        "server": {
                            "type": ["string", "null"],
                            "description": "Optional MCP server name or mcp:// URI filter.",
                            "default": None,
                        },
                    },
                    "additionalProperties": False,
                },
            )
            run_def = ToolDefinition(
                name="run_code",
                description=(
                    "Execute a Python or Bash script inside the zero-credential sandbox. "
                    "Import `mcp` and `llm` from `provrun_tools` (on PYTHONPATH) or run `/tools/bin/mcp-call` "
                    "and `/tools/bin/llm-query`. Files in `/scratch`, `/workspace`, and `/output` persist across turns."
                ),
                parameters_json_schema={
                    "type": "object",
                    "properties": {
                        "code": {
                            "type": "string",
                            "description": "Script source code to run inside the sandbox.",
                        },
                        "lang": {
                            "type": "string",
                            "enum": list(VALID_CODE_LANGS),
                            "description": "Script language ('python' or 'bash'). Defaults to 'python'.",
                            "default": "python",
                        },
                    },
                    "required": ["code"],
                    "additionalProperties": False,
                },
            )
            return {
                "search_tools": ToolsetTool(
                    toolset=self,
                    tool_def=search_def,
                    max_retries=max(0, max_retries),
                    args_validator=TOOL_SCHEMA_VALIDATOR,
                ),
                "run_code": _CodeModeRunCodeTool(
                    toolset=self,
                    tool_def=run_def,
                    max_retries=max(0, max_retries),
                    args_validator=TOOL_SCHEMA_VALIDATOR,
                ),
            }

        async def call_tool(
            self,
            name: str,
            tool_args: dict[str, Any],
            run_ctx: Any,
            tool: ToolsetTool[Any],
        ) -> Any:
            """Dispatch ``search_tools`` or ``run_code``."""
            del run_ctx, tool
            if name == "search_tools":
                query = str(tool_args.get("query") or "").strip().lower()
                srv_filter = tool_args.get("server")
                clean_srv = srv_filter.strip().lower() if isinstance(srv_filter, str) and srv_filter.strip() else None
                matches: list[dict[str, Any]] = []
                for item in raw_tools:
                    if not isinstance(item, Mapping):
                        continue
                    s_name = str(item.get("server") or "")
                    s_uri = str(item.get("server_uri") or "")
                    if clean_srv is not None and clean_srv not in (s_name.lower(), s_uri.lower()):
                        continue
                    hay = " ".join(
                        [
                            s_name,
                            s_uri,
                            str(item.get("name") or ""),
                            str(item.get("description") or ""),
                        ]
                    ).lower()
                    if query and query not in hay:
                        continue
                    matches.append(dict(item))
                return {
                    "servers": [
                        {"server": s.get("server"), "server_uri": s.get("server_uri")}
                        for s in raw_servers
                        if isinstance(s, Mapping)
                    ],
                    "matches": matches,
                    "total_matches": len(matches),
                }

            if name == "run_code":
                code = tool_args.get("code")
                if not isinstance(code, str) or not code.strip():
                    raise ModelRetry("run_code requires a non-empty string 'code'")
                raw_lang = tool_args.get("lang", "python")
                lang = raw_lang.strip().lower() if isinstance(raw_lang, str) else ""
                if lang not in VALID_CODE_LANGS:
                    raise ModelRetry(f"run_code 'lang' must be one of {list(VALID_CODE_LANGS)}, got {raw_lang!r}")
                if getattr(sandbox_session, "turn_count", 0) >= max_turns:
                    raise ModelRetry(
                        f"Code Mode turn limit ({max_turns}) reached; summarize your findings and return your answer."
                    )
                try:
                    from ..code_sandbox import CodeSandboxSession

                    if isinstance(sandbox_session, CodeSandboxSession):
                        res = await sandbox_session.execute(None, code, lang)
                    else:
                        res = await sandbox_session.execute(f"turn_{next(self._turn_seq)}", code, lang)
                except ProvrunError as exc:
                    raise ModelRetry(f"Code execution blocked: {exc}") from None

                ev_data: dict[str, Any] = {
                    "code_turn_id": res.turn_id,
                    "turn_index": res.turn_index,
                    "lang": res.lang,
                    "exit_code": res.exit_code,
                    "timed_out": res.timed_out,
                    "duration_ms": res.duration_ms,
                    "stdout_bytes": res.stdout_bytes,
                    "stderr_bytes": res.stderr_bytes,
                    "truncated_inline": res.truncated_inline,
                    "script_sha256": res.script_sha256,
                    "stdout_sha256": res.stdout_sha256,
                    "stderr_sha256": res.stderr_sha256,
                }
                if res.stdout_path is not None:
                    ev_data["stdout_path"] = res.stdout_path
                if res.stderr_path is not None:
                    ev_data["stderr_path"] = res.stderr_path
                if res.container_recycled:
                    ev_data["container_recycled"] = True
                if res.warnings:
                    ev_data["warnings"] = list(res.warnings)

                ctx.recorder.emit(
                    "code_executed",
                    "CodeModeToolset",
                    refs=[ctx.run_uri],
                    data=ev_data,
                    payload={"script": code, "stdout": res.stdout, "stderr": res.stderr},
                )
                if getattr(res, "paused", False) and getattr(res, "wait_id", None):
                    from ..errors import RunPausedSignal

                    pause_meta: dict[str, Any] = {
                        "wait_id": str(res.wait_id),
                        "code_turn_id": res.turn_id,
                        "reason": "waiting_human",
                    }
                    if getattr(res, "wait_key", None):
                        pause_meta["wait_key"] = str(res.wait_key)
                    if getattr(res, "wait_kind", None):
                        pause_meta["kind"] = str(res.wait_kind)
                    raise RunPausedSignal(
                        f"Code Mode turn {res.turn_id} paused awaiting human input on wait {res.wait_id}",
                        wait_id=str(res.wait_id),
                        reason="waiting_human",
                        pause_data=pause_meta,
                    )
                return res.inline_output

            raise ModelRetry(f"Unknown Code Mode tool {name!r}")

    return CodeModeToolset()


def _direct_host_mcp_toolset(
    *,
    gateway: Any,  # Host BrokerGateway executing in-process direct MCP calls with stamp_code_turn=False
    session: Any,  # Host BrokerGatewaySession owning authorized MCP manifests
    direct_mcp_tools: list[str],  # Validated list of "<server>/<tool>" or "mcp://.../<tool>" entries
    tool_index: Mapping[str, Any],  # Host policy-filtered MCP tool index snapshot
    max_retries: int = 1,  # Maximum retries on ModelRetry
) -> AbstractToolset[Any]:
    """Build a host-only PydanticAI toolset exposing selected ``direct_mcp_tools`` in ``hybrid`` mode.

    Calls execute directly via ``gateway.call_tool(session, ..., stamp_code_turn=False)`` so
    host-side direct calls never spoof or collide with ``active_code_turn_id``.
    """
    _needs()
    from pydantic_ai import ModelRetry
    from pydantic_ai.mcp import TOOL_SCHEMA_VALIDATOR
    from pydantic_ai.tools import ToolDefinition
    from pydantic_ai.toolsets import AbstractToolset, ToolsetTool

    servers_map: Mapping[str, Any] = getattr(session, "servers", {}) or {}
    by_name: dict[str, list[str]] = {}
    for s_uri, man in servers_map.items():
        s_name = getattr(man, "name", "")
        if s_name:
            by_name.setdefault(s_name, []).append(s_uri)

    indexed_by_pair: dict[tuple[str, str], Mapping[str, Any]] = {}
    for item in tool_index.get("tools") or []:
        if isinstance(item, Mapping):
            s_u = str(item.get("server_uri") or "")
            t_n = str(item.get("name") or "")
            if s_u and t_n:
                indexed_by_pair[(s_u, t_n)] = item

    used_names: set[str] = set()
    resolved_specs: list[tuple[str, str, str, str, Mapping[str, Any] | None]] = []
    seen_pairs: set[tuple[str, str]] = set()
    for entry in direct_mcp_tools:
        srv_part, _, tool_part = entry.rpartition("/")
        srv_key = srv_part.strip()
        tool_name = tool_part.strip()
        if srv_key.startswith("mcp://"):
            if srv_key not in servers_map:
                raise RunSettingError(
                    f"direct_mcp_tools entry {entry!r} references unauthorized MCP server {srv_key!r}"
                )
            server_uri = srv_key
        else:
            matches = by_name.get(srv_key, [])
            if not matches:
                raise RunSettingError(
                    f"direct_mcp_tools entry {entry!r} references unknown or unauthorized MCP server {srv_key!r}"
                )
            if len(matches) > 1:
                raise RunSettingError(
                    f"direct_mcp_tools entry {entry!r} is ambiguous across multiple MCP servers {matches!r}; "
                    "use the full 'mcp://.../<tool>' form"
                )
            server_uri = matches[0]

        manifest = servers_map[server_uri]
        allowed_tools = getattr(getattr(manifest, "policy", None), "allowed_tools", ()) or ()
        idx_item = indexed_by_pair.get((server_uri, tool_name))
        if allowed_tools and tool_name not in allowed_tools:
            raise RunSettingError(f"direct_mcp_tools entry {entry!r} is forbidden by mcp.yaml policy.allowed_tools")
        if idx_item is None:
            raise RunSettingError(
                f"direct_mcp_tools entry {entry!r} was not found in the authorized tool catalog for {server_uri!r}"
            )
        if (server_uri, tool_name) in seen_pairs:
            continue
        seen_pairs.add((server_uri, tool_name))
        server_name = getattr(manifest, "name", srv_key) or srv_key
        exposed = _make_gateway_tool_name(server_name, tool_name, server_uri, used_names)
        resolved_specs.append((exposed, server_uri, server_name, tool_name, idx_item))

    @dataclasses.dataclass(kw_only=True)
    class _HybridDirectMcpTool(ToolsetTool[Any]):
        """ToolsetTool subclass carrying the BrokerGateway dedup sentinel."""

        _provrun_broker_gateway_sentinel = _BROKER_GATEWAY_SENTINEL

    class _HybridDirectMcpToolset(AbstractToolset[Any]):
        """Host-side direct MCP toolset calling BrokerGateway.call_tool(..., stamp_code_turn=False)."""

        def __init__(self) -> None:
            self._routes: dict[str, tuple[str, str, str]] = {}
            self._tools_map: dict[str, ToolsetTool[Any]] = {}
            for exposed, server_uri, server_name, tool_name, idx_item in resolved_specs:
                raw_desc = idx_item.get("description") if isinstance(idx_item, Mapping) else None
                desc = (
                    f"[MCP {server_name}] {raw_desc.strip()}"
                    if isinstance(raw_desc, str) and raw_desc.strip()
                    else f"[MCP {server_name}]"
                )
                raw_schema = idx_item.get("inputSchema") if isinstance(idx_item, Mapping) else None
                tdef = ToolDefinition(
                    name=exposed,
                    description=desc,
                    parameters_json_schema=_normalize_tool_schema(raw_schema),
                    metadata={
                        "broker_gateway": True,
                        "hybrid_direct": True,
                        "server_uri": server_uri,
                        "server_name": server_name,
                        "mcp_tool": tool_name,
                    },
                )
                self._tools_map[exposed] = _HybridDirectMcpTool(
                    toolset=self,
                    tool_def=tdef,
                    max_retries=max(0, max_retries),
                    args_validator=TOOL_SCHEMA_VALIDATOR,
                )
                self._routes[exposed] = (server_uri, tool_name, server_name)

        @property
        def id(self) -> str | None:
            """Return the unique identifier for this hybrid direct MCP toolset."""
            return f"hybrid-direct-mcp:{getattr(session, 'execution_id', 'session')}"

        async def get_tools(self, run_ctx: Any) -> dict[str, ToolsetTool[Any]]:
            """Return the pre-authorized direct MCP tools for hybrid mode."""
            del run_ctx
            return self._tools_map

        async def call_tool(
            self,
            name: str,
            tool_args: dict[str, Any],
            run_ctx: Any,
            tool: ToolsetTool[Any],
        ) -> Any:
            """Execute one host-side direct MCP tool call with ``stamp_code_turn=False``."""
            del run_ctx, tool
            route = self._routes.get(name)
            if route is None:
                raise ModelRetry(f"Unknown direct MCP tool {name!r}")
            server_uri, orig_name, server_name = route
            if not isinstance(tool_args, Mapping):
                raise ModelRetry(f"Arguments for {name!r} must be a JSON object")
            args_dict = dict(tool_args)
            try:
                json.dumps(args_dict, allow_nan=False)
            except (ValueError, TypeError) as exc:
                raise ModelRetry(f"Arguments for {name!r} must be valid finite JSON: {exc}") from None
            try:
                from ..mcp_gateway import HumanWaitPending

                result = await asyncio.to_thread(
                    gateway.call_tool,
                    session,
                    server=server_uri,
                    tool_name=orig_name,
                    arguments=args_dict,
                    stamp_code_turn=False,
                )
            except HumanWaitPending as pending:
                from ..errors import RunPausedSignal

                raise RunPausedSignal(
                    str(pending),
                    wait_id=pending.wait_id,
                    reason="waiting_human",
                    pause_data={**pending.to_response_dict(), "reason": "waiting_human"},
                ) from None
            except McpGatewayError as exc:
                if exc.status_code in _RETRYABLE_GATEWAY_STATUSES:
                    raise ModelRetry(
                        f"MCP tool {server_name}/{orig_name} failed (HTTP {exc.status_code}): {exc}"
                    ) from None
                raise
            if isinstance(result, Mapping) and result.get("isError") is True:
                raise ModelRetry(f"MCP tool {server_name}/{orig_name} returned an error: {_dump(result)}")
            return result

    return _HybridDirectMcpToolset()


def _code_mode_instructions_block(agent: AgentSpec, run: RunSpec) -> str:
    """Build concise Code Mode capability instructions naming servers, llm.query(), and sandbox paths."""
    tool_index = run.tool_index or {}
    srv_names = sorted(
        {
            str(s.get("server") or "")
            for s in (tool_index.get("servers") or [])
            if isinstance(s, Mapping) and s.get("server")
        }
    )
    lines = [
        "## Code Mode Sandbox",
        (
            "You have `search_tools` (discover MCP tool schemas on demand) and `run_code` "
            "(run Python or Bash inside an isolated zero-credential sandbox)."
        ),
        f"- Read-only directories: {run.agent_input} (inputs), {run.agent_tools_dir} (tools SDK & CLI).",
        (
            f"- Writable persistent directories: {run.agent_scratch} (scratch & /scratch/turns/ logs), "
            f"{run.agent_output} (final artifacts)."
        ),
    ]
    if run.workspace_dir is not None and run.workspace_dir.is_dir():
        lines.append(f"- Writable workspace: {run.agent_workspace}.")
    if srv_names:
        lines.append(
            "- Authorized MCP servers (call via `from provrun_tools import mcp` "
            f"or `/tools/bin/mcp-call`): {', '.join(srv_names)}."
        )
    if (
        agent.llm_models
        or agent.rlm_default_model
        or (run.broker_session is not None and getattr(run.broker_session, "llm_models", None))
    ):
        lines.append(
            "- Recursive LLM sub-calls are available inside Python via "
            "`from provrun_tools import llm; llm.query(...)` or `/tools/bin/llm-query`."
        )
    lines.append(
        "Keep printed summaries concise; save large intermediate results to `/scratch` and inspect slices as needed."
    )
    return "\n".join(lines)


def _write_response_txt_safe(output_dir: Path, output: str) -> None:
    """Write ``/output/response.txt`` safely via ``os.lstat`` + ``O_CREAT | O_EXCL | O_NOFOLLOW`` if absent."""
    response = output_dir / "response.txt"
    try:
        st = os.lstat(response)
    except FileNotFoundError:
        try:
            write_regular_file_nofollow(
                response,
                output.encode("utf-8"),
                root=output_dir,
                label="output",
                mode=0o644,
            )
        except (ValueError, OSError) as exc:
            raise ProvrunError(f"failed to write /output/response.txt safely: {exc}") from exc
        return
    except OSError as exc:  # pragma: no cover - defensive lstat guard
        raise ProvrunError(f"cannot inspect /output/response.txt safely: {exc}") from exc
    if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode):
        raise ProvrunError("/output/response.txt must be a regular file, not a symlink or special file")
    if st.st_nlink != 1:
        raise ProvrunError("/output/response.txt must not be a hard link")


_ENV_LOCK = threading.Lock()

# Maps PydanticAI provider names to (constructor_kwarg, candidate_env_vars) pairs so leased
# credentials can be passed directly into provider constructors without mutating os.environ.
_PROVIDER_ENV_KWARGS: dict[str, tuple[tuple[str, tuple[str, ...]], ...]] = {
    "openai": (("api_key", ("OPENAI_API_KEY",)), ("base_url", ("OPENAI_BASE_URL",))),
    "openai-chat": (("api_key", ("OPENAI_API_KEY",)), ("base_url", ("OPENAI_BASE_URL",))),
    "openai-responses": (("api_key", ("OPENAI_API_KEY",)), ("base_url", ("OPENAI_BASE_URL",))),
    "openai-decisions": (("api_key", ("OPENAI_API_KEY",)), ("base_url", ("OPENAI_BASE_URL",))),
    "anthropic": (("api_key", ("ANTHROPIC_API_KEY",)), ("base_url", ("ANTHROPIC_BASE_URL",))),
    "google": (("api_key", ("GOOGLE_API_KEY", "GEMINI_API_KEY")), ("base_url", ("GOOGLE_BASE_URL",))),
    "azure": (
        ("api_key", ("AZURE_OPENAI_API_KEY",)),
        ("azure_endpoint", ("AZURE_OPENAI_ENDPOINT",)),
        ("api_version", ("OPENAI_API_VERSION", "AZURE_OPENAI_API_VERSION")),
    ),
    "azure-responses": (
        ("api_key", ("AZURE_OPENAI_API_KEY",)),
        ("azure_endpoint", ("AZURE_OPENAI_ENDPOINT",)),
        ("api_version", ("OPENAI_API_VERSION", "AZURE_OPENAI_API_VERSION")),
    ),
    "deepseek": (("api_key", ("DEEPSEEK_API_KEY",)),),
    "openrouter": (("api_key", ("OPENROUTER_API_KEY",)),),
    "groq": (("api_key", ("GROQ_API_KEY",)),),
    "mistral": (("api_key", ("MISTRAL_API_KEY",)),),
    "cohere": (("api_key", ("CO_API_KEY", "COHERE_API_KEY")),),
    "xai": (("api_key", ("XAI_API_KEY",)),),
    "together": (("api_key", ("TOGETHER_API_KEY",)),),
    "fireworks": (("api_key", ("FIREWORKS_API_KEY",)),),
    "cerebras": (("api_key", ("CEREBRAS_API_KEY",)),),
    "huggingface": (("api_key", ("HF_TOKEN", "HUGGINGFACE_API_KEY")), ("base_url", ("HF_BASE_URL",))),
    "ollama": (("api_key", ("OLLAMA_API_KEY",)), ("base_url", ("OLLAMA_BASE_URL",))),
    "litellm": (("api_key", ("LITELLM_API_KEY",)), ("api_base", ("LITELLM_API_BASE",))),
    "vllm": (("api_key", ("VLLM_API_KEY",)), ("base_url", ("VLLM_BASE_URL",))),
}


def _call_with_env_overlay(fn: Any, *args: Any, env: dict[str, str], **kwargs: Any) -> Any:
    """Temporarily overlay env onto os.environ under _ENV_LOCK for providers that only read os.environ."""
    with _ENV_LOCK:
        saved = {k: os.environ.get(k) for k in env}
        try:
            os.environ.update(env)
            return fn(*args, **kwargs)
        finally:
            for k, old in saved.items():
                if old is None:
                    os.environ.pop(k, None)
                else:
                    os.environ[k] = old


def _build_provider_factory(env: dict[str, str]) -> Any:
    """Return a PydanticAI provider_factory that passes leased credentials via explicit kwargs."""
    from pydantic_ai.providers import infer_provider, infer_provider_class

    def _provider_factory(provider_name: str) -> Any:
        """Instantiate a PydanticAI provider with explicit leased kwargs when supported."""
        mapping = _PROVIDER_ENV_KWARGS.get(provider_name)
        if mapping is not None:
            provider_cls = infer_provider_class(provider_name)
            accepted = inspect.signature(provider_cls.__init__).parameters
            kwargs: dict[str, Any] = {}
            matched_env_keys: set[str] = set()
            for kw_name, candidates in mapping:
                if kw_name not in accepted:
                    continue
                for env_key in candidates:
                    if env_key in env and env[env_key]:
                        kwargs[kw_name] = env[env_key]
                        matched_env_keys.add(env_key)
                        break
            unmatched_env = {k: v for k, v in env.items() if k not in matched_env_keys}
            if kwargs and not unmatched_env:
                return provider_cls(**kwargs)
            if unmatched_env:
                return _call_with_env_overlay(provider_cls, env=unmatched_env, **kwargs)
            return provider_cls()
        return _call_with_env_overlay(infer_provider, provider_name, env=env)

    return _provider_factory


def _accepts_provider_factory(infer_model_fn: Any) -> bool:
    """Return True when infer_model_fn explicitly declares a provider_factory parameter."""
    target = infer_model_fn
    side_effect = getattr(target, "side_effect", None)
    if callable(side_effect):
        target = side_effect
    try:
        sig = inspect.signature(target)
    except (TypeError, ValueError):
        return False
    return "provider_factory" in sig.parameters


def _infer_model_with_env(infer_model_fn: Any, model_name: str, env: dict[str, str]) -> Any:
    """Instantiate a PydanticAI model using explicit provider kwargs without mutating os.environ when supported."""
    if not env:
        return infer_model_fn(model_name)
    if _accepts_provider_factory(infer_model_fn):
        return infer_model_fn(model_name, provider_factory=_build_provider_factory(env))
    return _call_with_env_overlay(infer_model_fn, model_name, env=env)


def _resolve_durability_context(
    run: RunSpec,
    explicit_interp: EffectInterpreter | None,
) -> tuple[EffectInterpreter | None, bool, list[Any]]:
    """Resolve active ``EffectInterpreter``, deferred-tool enablement, and compiled ``human_in_loop`` policies."""
    eff_interp = current_effect_interpreter() or explicit_interp
    broker_sess = getattr(run, "broker_session", None)
    run_exec_id = (
        broker_sess.effective_store_execution_id()
        if broker_sess is not None and hasattr(broker_sess, "effective_store_execution_id")
        else getattr(run, "execution_id", None)
    )
    if run_exec_id is not None and eff_interp is not None and eff_interp.execution_id != run_exec_id:
        raise RunSettingError(
            f"EffectInterpreter execution_id {eff_interp.execution_id!r} does not match "
            f"run execution_id {run_exec_id!r}"
        )
    hil_policies = [
        pol.human_in_loop
        for pol in (getattr(run, "profile", None), getattr(eff_interp, "profile_policy", None))
        if pol is not None and getattr(pol, "human_in_loop", None) is not None
    ]
    hil_enabled = any(bool(getattr(h, "enabled", False)) for h in hil_policies)
    enable_deferred = eff_interp is not None or hil_enabled
    return eff_interp, enable_deferred, hil_policies


def _parse_tool_call_args(part: Any) -> Any:
    """Return parsed JSON arguments for a PydanticAI ``ToolCallPart``."""
    args_as_dict = getattr(part, "args_as_dict", None)
    if callable(args_as_dict):
        try:
            return args_as_dict()
        except Exception:  # noqa: BLE001 - fall back to raw args when not a JSON object
            pass
    return getattr(part, "args", None)


def _compute_deferred_wait_key(turn_index: int, requests: Any) -> str:
    """Compute the deterministic ``deferred:<turn>:<hash>`` wait key for one ``DeferredToolRequests`` batch."""
    items: list[dict[str, Any]] = []
    for part in sorted(requests.approvals, key=lambda p: str(p.tool_call_id)):
        items.append(
            {
                "kind": "approval",
                "tool_call_id": str(part.tool_call_id),
                "tool_name": str(part.tool_name),
                "args": _parse_tool_call_args(part),
            }
        )
    for part in sorted(requests.calls, key=lambda p: str(p.tool_call_id)):
        items.append(
            {
                "kind": "call",
                "tool_call_id": str(part.tool_call_id),
                "tool_name": str(part.tool_name),
                "args": _parse_tool_call_args(part),
            }
        )
    raw = json.dumps(items, sort_keys=True, ensure_ascii=False, default=str).encode("utf-8")
    digest = sha256_bytes(raw)[:16]
    return f"deferred:{turn_index}:{digest}"


def _build_deferred_wait_spec(
    requests: Any,
    *,
    turn_index: int,
) -> tuple[str, str, dict[str, Any], str, str | None]:
    """Build ``(kind, prompt_text, schema_dict, context_json, ui_doc_text)`` for ``DeferredToolRequests``."""
    from ..hitl import ApprovalResponse, schema_from_model_or_dict

    approvals = list(getattr(requests, "approvals", ()) or ())
    calls = list(getattr(requests, "calls", ()) or ())
    metadata_map = getattr(requests, "metadata", None) or {}
    if not approvals and not calls:
        raise RunSettingError("DeferredToolRequests contains neither approvals nor calls")

    seen_ids: set[str] = set()
    approval_entries: list[dict[str, Any]] = []
    call_entries: list[dict[str, Any]] = []
    for bucket_name, src_list, dst_list in (
        ("approvals", approvals, approval_entries),
        ("calls", calls, call_entries),
    ):
        for part in src_list:
            tc_id = str(getattr(part, "tool_call_id", "") or "").strip()
            if not tc_id:
                raise RunSettingError(f"DeferredToolRequests {bucket_name} entry has an empty tool_call_id")
            if tc_id in seen_ids:
                raise RunSettingError(f"DeferredToolRequests contains duplicate tool_call_id {tc_id!r}")
            seen_ids.add(tc_id)
            entry: dict[str, Any] = {
                "tool_call_id": tc_id,
                "tool_name": str(getattr(part, "tool_name", "") or "tool"),
                "args": _parse_tool_call_args(part),
            }
            if isinstance(metadata_map, Mapping) and tc_id in metadata_map:
                entry["metadata"] = metadata_map[tc_id]
            dst_list.append(entry)

    def _encode_context(app_rows: list[dict[str, Any]], call_rows: list[dict[str, Any]]) -> str:
        """Serialize full deferred request context or a compact fallback when it exceeds size or depth limits."""
        full_ctx = {"turn_index": turn_index, "approvals": app_rows, "calls": call_rows}
        try:
            clean = _validate_strict_json(full_ctx, max_depth=16, label="deferred wait context")
            raw_bytes = _canonical(clean).encode("utf-8")
            if len(raw_bytes) <= MAX_WAIT_CONTEXT_BYTES:
                return raw_bytes.decode("utf-8")
        except RunSettingError:
            pass
        compact_ctx = {
            "turn_index": turn_index,
            "approvals": [{"tool_call_id": e["tool_call_id"], "tool_name": e["tool_name"]} for e in app_rows],
            "calls": [{"tool_call_id": e["tool_call_id"], "tool_name": e["tool_name"]} for e in call_rows],
            "context_truncated": True,
        }
        return _canonical(compact_ctx)

    context_json = _encode_context(approval_entries, call_entries)

    if len(approval_entries) == 1 and not call_entries:
        entry = approval_entries[0]
        kind = "approval"
        prompt_text = f"Approve tool call {entry['tool_name']} ({entry['tool_call_id']})"
        schema_dict = schema_from_model_or_dict(ApprovalResponse)
        ui_doc_text: str | None = (
            "## Tool Approval Required\n\n"
            '<Callout kind="warning">The agent requested approval before running a tool call.</Callout>\n\n'
            '<Confirm name="approved" approve-label="Approve" reject-label="Reject" />\n'
            '<Field name="comment" label="Comment" help="Optional note for the agent" />\n'
        )
        return kind, prompt_text, schema_dict, context_json, ui_doc_text

    approval_props = {
        e["tool_call_id"]: {
            "type": "object",
            "additionalProperties": False,
            "required": ["approved"],
            "properties": {
                "approved": {"type": "boolean"},
                "comment": {"type": "string", "default": ""},
                "override_args": {"type": "object"},
            },
        }
        for e in approval_entries
    }
    if not call_entries:
        names = ", ".join(e["tool_name"] for e in approval_entries)
        kind = "approval"
        prompt_text = f"Approve {len(approval_entries)} deferred tool calls: {names}"
        schema_dict = {
            "type": "object",
            "additionalProperties": False,
            "required": ["approved", "approvals"],
            "properties": {
                "approved": {"type": "boolean"},
                "comment": {"type": "string", "default": ""},
                "approvals": {
                    "type": "object",
                    "additionalProperties": False,
                    "required": [e["tool_call_id"] for e in approval_entries],
                    "properties": approval_props,
                },
            },
        }
        return kind, prompt_text, schema_dict, context_json, None

    call_props = {
        e["tool_call_id"]: {
            "description": f"Result for deferred tool {e['tool_name']} ({e['tool_call_id']})",
        }
        for e in call_entries
    }
    properties: dict[str, Any] = {
        "calls": {
            "type": "object",
            "additionalProperties": False,
            "required": [e["tool_call_id"] for e in call_entries],
            "properties": call_props,
        }
    }
    required_keys = ["calls"]
    if approval_entries:
        properties["approvals"] = {
            "type": "object",
            "additionalProperties": False,
            "required": [e["tool_call_id"] for e in approval_entries],
            "properties": approval_props,
        }
        required_keys.append("approvals")
    names = ", ".join(e["tool_name"] for e in [*approval_entries, *call_entries])
    kind = "form"
    prompt_text = f"Provide results for {len(approval_entries) + len(call_entries)} deferred tool calls: {names}"
    schema_dict = {
        "type": "object",
        "additionalProperties": False,
        "required": required_keys,
        "properties": properties,
    }
    return kind, prompt_text, schema_dict, context_json, None


def _extract_unpaired_tool_calls(messages: Sequence[Any]) -> list[Any]:
    """Return any unpaired ``ToolCallPart``s at the tail of ``messages``."""
    from pydantic_ai.messages import ModelRequest, ModelResponse, RetryPromptPart, ToolCallPart, ToolReturnPart

    if not messages:
        return []
    last = messages[-1]
    if isinstance(last, ModelResponse):
        return [p for p in last.parts if isinstance(p, ToolCallPart)]
    idx = len(messages) - 1
    trailing_reqs: list[Any] = []
    while idx >= 0 and isinstance(messages[idx], ModelRequest):
        trailing_reqs.append(messages[idx])
        idx -= 1
    if trailing_reqs and idx >= 0 and isinstance(messages[idx], ModelResponse):
        prev_calls = [p for p in messages[idx].parts if isinstance(p, ToolCallPart)]
        if not prev_calls:
            return []
        answered_ids = {
            p.tool_call_id
            for req in trailing_reqs
            for p in req.parts
            if isinstance(p, (ToolReturnPart, RetryPromptPart)) and getattr(p, "tool_call_id", None) is not None
        }
        return [p for p in prev_calls if p.tool_call_id not in answered_ids]
    return []


def _find_matching_deferred_wait(
    store: Any,
    execution_id: str,
    *,
    turn_index: int,
    unpaired_ids: set[str],
) -> WaitRecord | None:
    """Find the ``deferred:<turn>:...`` wait whose declared tool_call_ids match ``unpaired_ids``."""
    prefix = f"deferred:{turn_index}:"
    if hasattr(store, "list_waits_by_key_prefix"):
        candidates = store.list_waits_by_key_prefix(execution_id, prefix)
    else:
        candidates = [
            w
            for w in store.list_waits(execution_id=execution_id, limit=100_000)
            if w.wait_key and w.wait_key.startswith(prefix)
        ]
    for wait in candidates:
        if not wait.wait_key or not wait.wait_key.startswith(prefix):
            continue
        try:
            ctx_obj = _loads_strict_json(wait.context_json, label="deferred wait context_json")
        except RunSettingError:
            continue
        if not isinstance(ctx_obj, Mapping):
            continue
        app_ids = {
            str(item.get("tool_call_id"))
            for item in (ctx_obj.get("approvals") or [])
            if isinstance(item, Mapping) and item.get("tool_call_id")
        }
        call_ids = {
            str(item.get("tool_call_id"))
            for item in (ctx_obj.get("calls") or [])
            if isinstance(item, Mapping) and item.get("tool_call_id")
        }
        if (app_ids | call_ids) == unpaired_ids:
            return wait
    return None


def _build_deferred_tool_results_from_wait(
    wait: WaitRecord,
    *,
    eff_interp: EffectInterpreter,
    ctx: RunContext,
    hil_policies: Sequence[Any],
) -> Any:
    """Validate a resolved ``deferred:`` wait and construct ``DeferredToolResults``."""
    from pydantic_ai import DeferredToolResults, ToolApproved, ToolDenied

    from ..hitl import validate_wait_response, validate_wait_schema

    policy_fsa = any(h.effective_forbid_self_approval() for h in hil_policies)
    eff_fsa = bool(wait.forbid_self_approval or policy_fsa)
    if wait.status == "active":
        if eff_fsa and not wait.forbid_self_approval:
            raise RunSettingError(
                f"deferred wait {wait.wait_id!r} is active with forbid_self_approval=False, "
                "violating forbid_self_approval=True"
            )
        if eff_interp.mode == "historical_replay":
            raise RunSettingError(f"historical_replay cannot resume unresolved active wait {wait.wait_id!r}")
        raise RunPausedSignal(
            f"execution paused on active wait {wait.wait_id}",
            wait_id=wait.wait_id,
            reason="waiting_human",
            pause_data={
                "wait_id": wait.wait_id,
                "wait_key": wait.wait_key,
                "kind": wait.kind,
                "reason": "waiting_human",
            },
        )
    if wait.status in ("timed_out", "cancelled"):
        raise ExecutionFencedError(f"deferred wait {wait.wait_id!r} ended with status {wait.status!r}")
    if eff_fsa and (
        wait.resolved_by_principal_id in (wait.requested_by_principal_id, eff_interp.requested_by_principal_id)
        or (
            wait.resolved_by_actor is not None
            and wait.resolved_by_actor in (wait.requested_by_actor, eff_interp.requested_by_actor)
        )
    ):
        raise ExecutionFencedError(
            f"deferred wait {wait.wait_id!r} was self-approved and cannot replay under forbid_self_approval=True"
        )
    if not wait.response_json:
        raise ExecutionFencedError(
            f"deferred wait {wait.wait_id!r} ended with status {wait.status!r} and no response payload"
        )

    schema_obj = _loads_strict_json(wait.response_schema_json, label="deferred wait response_schema_json")
    _, schema_sha256 = validate_wait_schema(schema_obj)
    parsed_resp = _loads_strict_json(wait.response_json, label="deferred wait response_json")
    validated_resp, resp_sha256 = validate_wait_response(schema_obj, parsed_resp)
    if not isinstance(validated_resp, Mapping):
        raise ExecutionFencedError(f"deferred wait {wait.wait_id!r} response must be a JSON object")

    ctx_obj = _loads_strict_json(wait.context_json, label="deferred wait context_json")
    if not isinstance(ctx_obj, Mapping):
        raise ExecutionFencedError(f"deferred wait {wait.wait_id!r} context_json must be a JSON object")
    approval_ids = [
        str(item["tool_call_id"])
        for item in (ctx_obj.get("approvals") or [])
        if isinstance(item, Mapping) and item.get("tool_call_id")
    ]
    call_ids = [
        str(item["tool_call_id"])
        for item in (ctx_obj.get("calls") or [])
        if isinstance(item, Mapping) and item.get("tool_call_id")
    ]

    if wait.kind == "approval":
        if wait.status not in ("approved", "rejected"):
            raise ExecutionFencedError(
                f"approval wait {wait.wait_id!r} ended with invalid status {wait.status!r}; "
                "expected 'approved' or 'rejected'"
            )
        top_approved = validated_resp.get("approved")
        if isinstance(top_approved, bool) and top_approved is not (wait.status == "approved"):
            raise ExecutionFencedError(
                f"approval wait {wait.wait_id!r} status {wait.status!r} contradicts response approved={top_approved!r}"
            )

    approvals_out: dict[str, Any] = {}
    calls_out: dict[str, Any] = {}

    if len(approval_ids) == 1 and not call_ids:
        tc_id = approval_ids[0]
        if validated_resp.get("approved") is True:
            approvals_out[tc_id] = ToolApproved()
        else:
            comment = str(validated_resp.get("comment") or "").strip()
            approvals_out[tc_id] = ToolDenied(message=comment or "Tool call was denied by human reviewer.")
    else:
        raw_approvals = validated_resp.get("approvals") if approval_ids else {}
        if approval_ids and not isinstance(raw_approvals, Mapping):
            raise ExecutionFencedError(f"deferred wait {wait.wait_id!r} response missing 'approvals' mapping")
        for tc_id in approval_ids:
            item = raw_approvals[tc_id] if isinstance(raw_approvals, Mapping) and tc_id in raw_approvals else None
            if not isinstance(item, Mapping) or not isinstance(item.get("approved"), bool):
                raise ExecutionFencedError(f"deferred wait {wait.wait_id!r} missing approval decision for {tc_id!r}")
            if wait.kind == "approval" and wait.status == "rejected" and item["approved"]:
                raise ExecutionFencedError(
                    f"rejected approval wait {wait.wait_id!r} cannot approve tool_call_id {tc_id!r}"
                )
            if item["approved"]:
                raw_override = item.get("override_args")
                override_args = dict(raw_override) if isinstance(raw_override, Mapping) else None
                approvals_out[tc_id] = ToolApproved(override_args=override_args)
            else:
                comment = str(item.get("comment") or "").strip()
                approvals_out[tc_id] = ToolDenied(message=comment or "Tool call was denied by human reviewer.")
        raw_calls = validated_resp.get("calls") if call_ids else {}
        if call_ids and not isinstance(raw_calls, Mapping):
            raise ExecutionFencedError(f"deferred wait {wait.wait_id!r} response missing 'calls' mapping")
        for tc_id in call_ids:
            if not isinstance(raw_calls, Mapping) or tc_id not in raw_calls:
                raise ExecutionFencedError(f"deferred wait {wait.wait_id!r} missing call result for {tc_id!r}")
            calls_out[tc_id] = raw_calls[tc_id]

    ev_data: dict[str, Any] = {
        "wait_id": wait.wait_id,
        "kind": wait.kind,
        "decision": wait.decision or wait.status,
        "response_schema_sha256": schema_sha256,
        "response_sha256": resp_sha256,
        "fencing_epoch": eff_interp.fencing_epoch,
    }
    if wait.grant_id:
        ev_data["grant_id"] = wait.grant_id
    ctx.recorder.emit(
        "human_wait_resolved",
        "PydanticAIBackend",
        data=ev_data,
        payload={"response_json": validated_resp},
    )
    if wait.kind == "approval":
        appr_ev = "human_approval_granted" if wait.status == "approved" else "human_approval_denied"
        ctx.recorder.emit(appr_ev, "PydanticAIBackend", data=ev_data)

    return DeferredToolResults(approvals=approvals_out, calls=calls_out)


def _commit_pydantic_checkpoint(
    eff_interp: EffectInterpreter,
    ctx: RunContext,
    run: RunSpec,
    messages: Sequence[Any],
    *,
    step_seq: int,
) -> CheckpointRecord:
    """Persist serialized messages plus optional scratch/workspace snapshots and commit a fenced checkpoint row."""
    from pydantic_ai.messages import ModelMessagesTypeAdapter

    msg_bytes = ModelMessagesTypeAdapter.dump_json(list(messages))
    messages_uri, messages_sha256 = write_checkpoint_blob(
        eff_interp.blob_root,
        kind="messages",
        data=msg_bytes,
    )
    scratch_uri = snapshot_scratch_turns(run.scratch_dir, eff_interp.blob_root)
    workspace_uri: str | None = None
    if run.workspace_dir is not None and run.workspace_dir.is_dir():
        workspace_uri = snapshot_workspace_delta(
            run.workspace_dir,
            eff_interp.blob_root,
            baseline_dir=run.workspace_source_dir,
        )
    journal_seq = 0
    if eff_interp.journal is not None:
        try:
            recs = eff_interp.journal.read_since(eff_interp.execution_id, fencing_epoch=eff_interp.fencing_epoch)
            journal_seq = recs[-1].seq if recs else 0
        except Exception as exc:  # noqa: BLE001 - best-effort journal_seq watermark
            _LOG.warning("cannot read journal watermark for %s: %s", eff_interp.execution_id, exc)
    rec = CheckpointRecord(
        execution_id=eff_interp.execution_id,
        attempt_id=eff_interp.attempt_id,
        step_seq=step_seq,
        fencing_epoch=eff_interp.fencing_epoch,
        run_id=ctx.run_id,
        backend_kind="pydantic_ai",
        messages_sha256=messages_sha256,
        messages_uri=messages_uri,
        scratch_snapshot_uri=scratch_uri,
        workspace_snapshot_uri=workspace_uri,
        journal_seq=journal_seq,
    )
    return eff_interp.store.record_checkpoint(rec)


def _check_wait_forbid_self_approval(
    wait: WaitRecord,
    *,
    eff_interp: EffectInterpreter,
    hil_policies: Sequence[Any],
) -> None:
    """Enforce monotonic ``forbid_self_approval`` on active or resolved waits."""
    policy_fsa = any(h.effective_forbid_self_approval() for h in hil_policies)
    eff_fsa = bool(wait.forbid_self_approval or policy_fsa)
    if not eff_fsa:
        return
    if wait.status == "active":
        if not wait.forbid_self_approval:
            raise RunSettingError(
                f"wait {wait.wait_id!r} is active with forbid_self_approval=False, violating forbid_self_approval=True"
            )
        return
    if wait.resolved_by_principal_id in (wait.requested_by_principal_id, eff_interp.requested_by_principal_id) or (
        wait.resolved_by_actor is not None
        and wait.resolved_by_actor in (wait.requested_by_actor, eff_interp.requested_by_actor)
    ):
        raise ExecutionFencedError(
            f"wait {wait.wait_id!r} was self-approved and cannot replay under forbid_self_approval=True"
        )


def _emit_human_steered(
    ctx: RunContext,
    consumed: Sequence[Any],
    *,
    fencing_epoch: int,
) -> None:
    """Emit ``observed`` ``human_steered`` events keeping body and author fields inside ``payload``."""
    for msg in consumed:
        ctx.recorder.emit(
            "human_steered",
            "PydanticAIBackend",
            data={
                "steer_id": msg.steer_id,
                "seq": msg.seq,
                "fencing_epoch": fencing_epoch,
            },
            payload={
                "steer_id": msg.steer_id,
                "seq": msg.seq,
                "author_principal_id": msg.author_principal_id,
                "author_actor": msg.author_actor,
                "body_text": msg.body_text,
                "created_at": msg.created_at,
            },
        )


def _build_pause_resume_results(
    unpaired_calls: Sequence[Any],
    pause_meta: Mapping[str, Any] | None,
    *,
    eff_interp: EffectInterpreter,
    hil_policies: Sequence[Any],
) -> Any:
    """Build ``DeferredToolResults`` for ``RunPausedSignal`` calls and fail closed on untracked calls."""
    from pydantic_ai import DeferredToolResults, ToolApproved, ToolDenied

    from ..hitl import validate_wait_response

    active_wait = eff_interp.store.get_active_wait(eff_interp.execution_id)
    if active_wait is not None:
        _check_wait_forbid_self_approval(active_wait, eff_interp=eff_interp, hil_policies=hil_policies)
        if eff_interp.mode == "historical_replay":
            raise RunSettingError(f"historical_replay cannot resume unresolved active wait {active_wait.wait_id!r}")
        raise RunPausedSignal(
            f"execution paused on active wait {active_wait.wait_id}",
            wait_id=active_wait.wait_id,
            reason="waiting_human",
            pause_data={
                "wait_id": active_wait.wait_id,
                "wait_key": active_wait.wait_key,
                "kind": active_wait.kind,
                "reason": "waiting_human",
            },
        )
    if eff_interp.mode == "historical_replay":
        raise RunSettingError("historical_replay cannot re-execute interrupted external tool calls")

    raw_paused_calls = pause_meta.get("paused_calls") if isinstance(pause_meta, Mapping) else None
    if not isinstance(raw_paused_calls, Mapping) or not raw_paused_calls:
        raise ExecutionFencedError("unpaired tool calls have no matching deferred wait or pause record")

    unpaired_ids = [str(p.tool_call_id) for p in unpaired_calls]
    if not any(tc_id in raw_paused_calls for tc_id in unpaired_ids):
        raise ExecutionFencedError("unpaired tool calls do not match recorded paused tool call IDs")

    approvals_out: dict[str, Any] = {}
    for tc_id in unpaired_ids:
        if tc_id not in raw_paused_calls:
            # Never auto-approve an untracked sibling (such as a parallel ApprovalRequired/CallDeferred tool).
            approvals_out[tc_id] = ToolDenied(
                message="Tool call was interrupted by a sibling pause; call it again if still needed."
            )
            continue
        raw_wait_id = raw_paused_calls[tc_id]
        if not isinstance(raw_wait_id, str) or not raw_wait_id.strip():
            raise ExecutionFencedError(f"invalid paused wait_id {raw_wait_id!r} for tool_call_id {tc_id!r}")
        wait = eff_interp.store.get_wait(raw_wait_id.strip())
        if wait is None or wait.execution_id != eff_interp.execution_id:
            raise ExecutionFencedError(
                f"paused wait {raw_wait_id!r} for tool_call_id {tc_id!r} was not found for this execution"
            )
        _check_wait_forbid_self_approval(wait, eff_interp=eff_interp, hil_policies=hil_policies)
        if wait.status == "active":
            raise RunPausedSignal(
                f"execution paused on active wait {wait.wait_id}",
                wait_id=wait.wait_id,
                reason="waiting_human",
                pause_data={
                    "wait_id": wait.wait_id,
                    "wait_key": wait.wait_key,
                    "kind": wait.kind,
                    "reason": "waiting_human",
                },
            )
        if wait.status in ("timed_out", "cancelled"):
            raise ExecutionFencedError(f"paused wait {wait.wait_id!r} ended with status {wait.status!r}")
        if wait.kind == "approval":
            if wait.status not in ("approved", "rejected"):
                raise ExecutionFencedError(
                    f"approval wait {wait.wait_id!r} ended with invalid status {wait.status!r}; "
                    "expected 'approved' or 'rejected'"
                )
            if not wait.response_json:
                raise ExecutionFencedError(f"approval wait {wait.wait_id!r} has no response payload")
            schema_obj = _loads_strict_json(wait.response_schema_json, label="paused wait response_schema_json")
            parsed_resp = _loads_strict_json(wait.response_json, label="paused wait response_json")
            validated_resp, _ = validate_wait_response(schema_obj, parsed_resp)
            if not isinstance(validated_resp, Mapping) or not isinstance(validated_resp.get("approved"), bool):
                raise ExecutionFencedError(f"approval wait {wait.wait_id!r} response must include boolean 'approved'")
            if validated_resp["approved"] is not (wait.status == "approved"):
                raise ExecutionFencedError(
                    f"approval wait {wait.wait_id!r} status {wait.status!r} contradicts "
                    f"response approved={validated_resp['approved']!r}"
                )
        if wait.status == "rejected":
            approvals_out[tc_id] = ToolDenied(message=f"Human wait {wait.wait_id} was rejected.")
        else:
            approvals_out[tc_id] = ToolApproved()
    return DeferredToolResults(approvals=approvals_out)


def _restore_pydantic_checkpoint(
    eff_interp: EffectInterpreter,
    ctx: RunContext,
    run: RunSpec,
    *,
    hil_policies: Sequence[Any],
) -> tuple[list[Any] | None, Any, int]:
    """Validate wait/mode invariants, restore latest ``pydantic_ai`` checkpoint blobs, and build resume results."""
    from pydantic_ai.messages import ModelMessagesTypeAdapter, ModelRequest, ModelResponse

    latest_cp = eff_interp.store.get_latest_checkpoint(eff_interp.execution_id)
    if latest_cp is None:
        return None, None, 1
    if latest_cp.backend_kind != "pydantic_ai":
        raise RunSettingError(
            f"cannot resume PydanticAIBackend from checkpoint with backend_kind={latest_cp.backend_kind!r}"
        )
    if not latest_cp.messages_uri or not latest_cp.messages_sha256:
        raise RunSettingError(
            f"checkpoint ({latest_cp.execution_id}, {latest_cp.attempt_id}, {latest_cp.step_seq}) "
            "is missing messages_uri or messages_sha256"
        )
    raw_msgs = read_checkpoint_blob(
        eff_interp.blob_root,
        uri=latest_cp.messages_uri,
        expected_sha256=latest_cp.messages_sha256,
        expected_kind="messages",
    )
    try:
        restored_messages = list(ModelMessagesTypeAdapter.validate_json(raw_msgs))
    except Exception as exc:  # noqa: BLE001 - wrap pydantic validation failure as RunSettingError
        raise RunSettingError(f"cannot decode checkpoint messages {latest_cp.messages_uri!r}: {exc}") from exc
    if not restored_messages:
        raise RunSettingError(f"checkpoint messages {latest_cp.messages_uri!r} must not be empty")

    # Reconcile steer IDs already saved in the checkpoint if a crash occurred before mark_steer_consumed.
    if eff_interp.mode != "historical_replay" and hasattr(eff_interp.store, "mark_steer_consumed"):
        persisted_steer_ids: list[str] = []
        for idx, msg in enumerate(restored_messages):
            if (
                isinstance(msg, ModelRequest)
                and isinstance(msg.metadata, Mapping)
                and "provrun_steer_ids" in msg.metadata
            ):
                ids = msg.metadata.get("provrun_steer_ids")
                if isinstance(ids, list):
                    persisted_steer_ids.extend(str(sid) for sid in ids if isinstance(sid, str) and sid.strip())
                cleaned_s_meta = {k: v for k, v in msg.metadata.items() if k != "provrun_steer_ids"}
                restored_messages[idx] = dataclasses.replace(msg, metadata=cleaned_s_meta or None)
        if persisted_steer_ids:
            reconciled_steer = eff_interp.store.mark_steer_consumed(
                eff_interp.execution_id,
                persisted_steer_ids,
                attempt_id=eff_interp.attempt_id,
                fencing_epoch=eff_interp.fencing_epoch,
            )
            _emit_human_steered(ctx, reconciled_steer, fencing_epoch=eff_interp.fencing_epoch)

    # Extract and strip internal pause metadata before validation and model execution.
    pause_meta: Mapping[str, Any] | None = None
    last_msg = restored_messages[-1]
    if isinstance(last_msg, ModelRequest) and isinstance(last_msg.metadata, Mapping):
        raw_pm = last_msg.metadata.get("provrun_pause")
        if isinstance(raw_pm, Mapping):
            pause_meta = dict(raw_pm)
            cleaned_meta = {k: v for k, v in last_msg.metadata.items() if k != "provrun_pause"}
            if not last_msg.parts and not cleaned_meta:
                restored_messages.pop()
            else:
                restored_messages[-1] = dataclasses.replace(last_msg, metadata=cleaned_meta or None)

    next_step_seq = (latest_cp.step_seq + 1) if latest_cp.attempt_id == eff_interp.attempt_id else 1
    unpaired_calls = _extract_unpaired_tool_calls(restored_messages)
    if pause_meta is not None and not unpaired_calls:
        raise ExecutionFencedError("checkpoint pause metadata has no matching unpaired tool calls")
    dtr: Any = None
    if unpaired_calls:
        if eff_interp.mode == "historical_replay":
            active_wait = eff_interp.store.get_active_wait(eff_interp.execution_id)
            if active_wait is not None:
                raise RunSettingError(f"historical_replay cannot resume unresolved active wait {active_wait.wait_id!r}")
            if pause_meta is None:
                turn_index = sum(1 for m in restored_messages if isinstance(m, ModelResponse))
                unpaired_ids = {str(p.tool_call_id) for p in unpaired_calls}
                if (
                    _find_matching_deferred_wait(
                        eff_interp.store,
                        eff_interp.execution_id,
                        turn_index=turn_index,
                        unpaired_ids=unpaired_ids,
                    )
                    is not None
                ):
                    raise RunSettingError("historical_replay forbids live model calls")
            raise RunSettingError("historical_replay cannot re-execute interrupted external tool calls")
        if pause_meta is not None:
            # Explicit RunPausedSignal metadata takes precedence over any earlier deferred wait on the same turn.
            dtr = _build_pause_resume_results(
                unpaired_calls,
                pause_meta,
                eff_interp=eff_interp,
                hil_policies=hil_policies,
            )
        else:
            turn_index = sum(1 for m in restored_messages if isinstance(m, ModelResponse))
            unpaired_ids = {str(p.tool_call_id) for p in unpaired_calls}
            matched_wait = _find_matching_deferred_wait(
                eff_interp.store,
                eff_interp.execution_id,
                turn_index=turn_index,
                unpaired_ids=unpaired_ids,
            )
            if matched_wait is not None:
                dtr = _build_deferred_tool_results_from_wait(
                    matched_wait,
                    eff_interp=eff_interp,
                    ctx=ctx,
                    hil_policies=hil_policies,
                )
            else:
                dtr = _build_pause_resume_results(
                    unpaired_calls,
                    None,
                    eff_interp=eff_interp,
                    hil_policies=hil_policies,
                )

    # Only mutate local scratch/workspace directories AFTER all mode, wait, and policy checks succeed,
    # and never touch disk during read-only historical_replay.
    if eff_interp.mode != "historical_replay":
        if latest_cp.workspace_snapshot_uri and (run.workspace_dir is None or not run.workspace_dir.is_dir()):
            raise RunSettingError("checkpoint has workspace_snapshot_uri but run has no writable workspace_dir")
        code_sess = getattr(run, "code_sandbox_session", None)
        uid_differs = bool(getattr(code_sess, "uid_differs", False))
        if latest_cp.scratch_snapshot_uri:
            restored_paths = restore_scratch_turns(
                run.scratch_dir,
                eff_interp.blob_root,
                snapshot_uri=latest_cp.scratch_snapshot_uri,
                uid_differs=uid_differs,
            )
            if code_sess is not None and hasattr(code_sess, "reserve_turn_ids"):
                turn_ids = sorted(
                    {m.group(1) for rel in restored_paths if (m := _RESTORED_TURN_LOG_RE.fullmatch(rel)) is not None}
                )
                if turn_ids:
                    code_sess.reserve_turn_ids(turn_ids)
        if latest_cp.workspace_snapshot_uri:
            assert run.workspace_dir is not None
            restore_workspace_delta(
                run.workspace_dir,
                eff_interp.blob_root,
                snapshot_uri=latest_cp.workspace_snapshot_uri,
                uid_differs=uid_differs,
            )

    return restored_messages, dtr, next_step_seq


def _peek_pending_steer(eff_interp: EffectInterpreter) -> list[Any]:
    """Read unconsumed steering rows without marking them consumed so checkpoint failures never lose messages."""
    if eff_interp.mode == "historical_replay":
        return []
    if hasattr(eff_interp.store, "list_unconsumed_steer"):
        return list(eff_interp.store.list_unconsumed_steer(eff_interp.execution_id))
    return []


def _finalize_steer_consumption(
    eff_interp: EffectInterpreter,
    ctx: RunContext,
    pending: Sequence[Any],
) -> None:
    """Mark checkpointed steering rows consumed under fencing_epoch and emit observed ``human_steered`` events."""
    if not pending:
        return
    if hasattr(eff_interp.store, "mark_steer_consumed"):
        consumed = eff_interp.store.mark_steer_consumed(
            eff_interp.execution_id,
            [m.steer_id for m in pending],
            attempt_id=eff_interp.attempt_id,
            fencing_epoch=eff_interp.fencing_epoch,
        )
    else:
        consumed = eff_interp.store.drain_steer_inbox(
            eff_interp.execution_id,
            attempt_id=eff_interp.attempt_id,
            fencing_epoch=eff_interp.fencing_epoch,
        )
    _emit_human_steered(ctx, consumed, fencing_epoch=eff_interp.fencing_epoch)


def _attach_pause_metadata(
    messages: Sequence[Any],
    *,
    paused_calls: Mapping[str, str | None],
    wait_id: str | None,
) -> list[Any]:
    """Collapse consecutive trailing ``ModelRequest``s and attach ``provrun_pause`` metadata for safe resume."""
    from pydantic_ai.messages import ModelRequest

    out = list(messages)
    pause_info = {"paused_calls": dict(paused_calls), "wait_id": wait_id}
    split_idx = len(out)
    while split_idx > 0 and isinstance(out[split_idx - 1], ModelRequest):
        split_idx -= 1
    if split_idx < len(out):
        trailing = out[split_idx:]
        merged_parts: list[Any] = []
        merged_meta: dict[str, Any] = {}
        merged_steer_ids: list[str] = []
        for req in trailing:
            merged_parts.extend(req.parts)
            if isinstance(req.metadata, Mapping):
                for key, val in req.metadata.items():
                    if key == "provrun_steer_ids" and isinstance(val, list):
                        for sid in val:
                            if isinstance(sid, str) and sid not in merged_steer_ids:
                                merged_steer_ids.append(sid)
                    elif key != "provrun_pause":
                        merged_meta[key] = val
        if merged_steer_ids:
            merged_meta["provrun_steer_ids"] = merged_steer_ids
        merged_meta["provrun_pause"] = pause_info
        out = [*out[:split_idx], ModelRequest(parts=merged_parts, metadata=merged_meta)]
    else:
        out.append(ModelRequest(parts=[], metadata={"provrun_pause": pause_info}))
    return out


def _extract_completed_replay_output(messages: Sequence[Any]) -> str | None:
    """Return final text output when ``messages`` ends in a completed ``ModelResponse`` with no unpaired tool calls."""
    from pydantic_ai.messages import ModelResponse, TextPart

    if not messages or not isinstance(messages[-1], ModelResponse):
        return None
    if _extract_unpaired_tool_calls(messages):
        return None
    text_parts = [p.content for p in messages[-1].parts if isinstance(p, TextPart)]
    if not text_parts:
        return None
    return "".join(text_parts)


def _open_deferred_wait_and_pause(
    requests: Any,
    *,
    eff_interp: EffectInterpreter | None,
    ctx: RunContext,
    run: RunSpec,
    messages: Sequence[Any],
    step_seq: int,
    hil_policies: Sequence[Any],
) -> None:
    """Checkpoint state, open one batched ``deferred:`` ``provrun_waits`` row, and raise ``RunPausedSignal``."""
    from pydantic_ai.messages import ModelResponse

    from ..hitl import validate_wait_schema
    from ..ui_doc import compile_ui_doc, serialize_ui_doc_ast

    if eff_interp is None:
        raise RunSettingError(
            "DeferredToolRequests requires an active EffectInterpreter and ExecutionStore to open a durable wait"
        )
    if eff_interp.mode == "historical_replay":
        raise RunSettingError("historical_replay forbids opening a new deferred tool wait")

    turn_index = sum(1 for m in messages if isinstance(m, ModelResponse))
    wait_key = _compute_deferred_wait_key(turn_index, requests)
    kind, prompt_text, schema_dict, context_json, ui_doc_text = _build_deferred_wait_spec(
        requests, turn_index=turn_index
    )
    clean_schema, schema_sha256 = validate_wait_schema(schema_dict)
    schema_json = _canonical(clean_schema)
    ui_doc_ast_json = serialize_ui_doc_ast(compile_ui_doc(ui_doc_text, schema=clean_schema))

    eff_fsa = any(h.effective_forbid_self_approval() for h in hil_policies)
    eff_deadline = (
        min(h.effective_deadline_seconds() for h in hil_policies) if hil_policies else _DEFAULT_DEADLINE_SECONDS
    )

    # Commit the checkpoint first so no active wait exists without resumable state.
    _commit_pydantic_checkpoint(eff_interp, ctx, run, messages, step_seq=step_seq)

    existing = eff_interp.store.get_wait_by_key(eff_interp.execution_id, wait_key)
    if existing is not None:
        if existing.status == "active":
            if eff_fsa and not existing.forbid_self_approval:
                raise RunSettingError(
                    f"deferred wait {existing.wait_id!r} is active with forbid_self_approval=False, "
                    "violating forbid_self_approval=True"
                )
            raise RunPausedSignal(
                f"execution paused awaiting human response on wait {existing.wait_id}",
                wait_id=existing.wait_id,
                reason="waiting_human",
                pause_data={
                    "wait_id": existing.wait_id,
                    "wait_key": wait_key,
                    "kind": existing.kind,
                    "reason": "waiting_human",
                },
            )
        raise ExecutionFencedError(f"deferred wait {existing.wait_id!r} already ended with status {existing.status!r}")

    wait_id = f"wait-{uuid.uuid4().hex[:16]}"
    wait_rec = WaitRecord(
        wait_id=wait_id,
        execution_id=eff_interp.execution_id,
        attempt_id=eff_interp.attempt_id,
        fencing_epoch=eff_interp.fencing_epoch,
        run_id=ctx.run_id,
        step_seq=step_seq,
        wait_key=wait_key,
        kind=kind,
        prompt_text=prompt_text,
        context_json=context_json,
        response_schema_json=schema_json,
        ui_doc_text=ui_doc_text,
        ui_doc_ast_json=ui_doc_ast_json,
        required_roles_json="[]",
        quorum_policy="first",
        forbid_self_approval=eff_fsa,
        requested_by_principal_id=eff_interp.requested_by_principal_id,
        requested_by_actor=eff_interp.requested_by_actor,
        status="active",
        deadline_at=_utc_after_seconds(eff_deadline),
    )
    persisted, _seq = eff_interp.store.open_wait(wait_rec, event_payload={"source": "pydantic_ai"})
    if eff_interp.journal is not None:
        try:
            flush_journal_outbox(eff_interp.store, eff_interp.journal, eff_interp.execution_id)
        except Exception as exc:  # noqa: BLE001 - outbox row is durably committed; retry later
            _LOG.warning("post-commit journal outbox flush failed for %s: %s", eff_interp.execution_id, exc)

    open_data: dict[str, Any] = {
        "wait_id": persisted.wait_id,
        "kind": persisted.kind,
        "response_schema_sha256": schema_sha256,
        "fencing_epoch": eff_interp.fencing_epoch,
    }
    open_payload: dict[str, Any] = {
        "wait_key": wait_key,
        "prompt_text": prompt_text,
        "ui_doc": ui_doc_text,
        "context_json": context_json,
    }
    ctx.recorder.emit("human_wait_opened", "PydanticAIBackend", data=open_data, payload=open_payload)
    if persisted.kind == "approval":
        ctx.recorder.emit("human_approval_requested", "PydanticAIBackend", data=open_data, payload=open_payload)

    raise RunPausedSignal(
        f"execution paused awaiting human response on wait {persisted.wait_id}",
        wait_id=persisted.wait_id,
        reason="waiting_human",
        pause_data={
            "wait_id": persisted.wait_id,
            "wait_key": wait_key,
            "kind": persisted.kind,
            "reason": "waiting_human",
        },
    )


class PydanticAIBackend(InProcessBackend):
    """A PydanticAI agent with a filesystem sandbox over the run's folders.

    The sandbox mounts the input, output and scratch folders. With an active
    ``EffectInterpreter`` (from ``use_effect_interpreter()`` or
    ``effect_interpreter``), it restores and commits fenced checkpoints,
    injects steering messages, and pauses on ``DeferredToolRequests`` or
    ``RunPausedSignal``. Enabling ``ProfilePolicy.human_in_loop`` also exposes
    ``DeferredToolRequests`` as an output type. It needs provrun[pydantic-ai]."""

    name = "pydantic-ai"
    supports_tools = True
    accepts_tool_registry = True
    allows_judge = True

    @classmethod
    def format_model_id(
        cls,
        provider: str,  # Provider name from a ModelManifest
        pinned_model_id: str,  # Pinned model identifier from a ModelManifest
    ) -> str:  # Model identifier formatted as provider:model for PydanticAI
        """Format a cataloged provider and pinned model ID in PydanticAI ``provider:model`` form."""
        if provider == "openrouter":
            return pinned_model_id if pinned_model_id.startswith("openrouter:") else f"openrouter:{pinned_model_id}"
        if ":" in pinned_model_id:
            return pinned_model_id
        return f"{provider}:{pinned_model_id}"

    def __init__(
        self,
        model: Any = None,  # A PydanticAI Model instead of agent.model for tests; None infers from agent.model
        registry: ToolRegistry | None = None,  # Tool registry by name; None loads entry points
        *,
        effect_interpreter: EffectInterpreter | None = None,  # Checkpoints/waits (use_effect_interpreter wins)
    ):
        self._model = model  # for tests: a PydanticAI Model to use instead of agent.model
        self._registry = registry
        self._effect_interpreter = effect_interpreter

    async def execute(
        self,
        ctx: RunContext,  # The run; its recorder takes the evidence the module lists
        agent: AgentSpec,  # The agent to run; its tools are found in the registry
        run: RunSpec,  # The staged inputs and the run's folders, mounted at /input, /output and /scratch
    ) -> RunResult:  # The agent's output as text, and its token and request counts
        """Run the agent in the sandbox, and import its message history as trace_imported.

        With an active ``EffectInterpreter``, execution resumes from the latest
        ``pydantic_ai`` checkpoint, commits fenced checkpoints between turns and
        on pause, injects ``provrun_steer_inbox`` messages, and enforces
        read-only ``historical_replay``. It writes the output to response.txt in
        the output folder unless the agent wrote that file. Raises ValueError
        for a tool that the registry lacks or that is not in_process."""
        _needs()
        from pydantic_ai import Agent, DeferredToolRequests, UsageLimits
        from pydantic_ai._agent_graph import ModelRequestNode
        from pydantic_ai.capabilities import AbstractCapability
        from pydantic_ai.messages import ModelMessagesTypeAdapter, UserPromptPart
        from pydantic_ai.models import infer_model
        from pydantic_ai.toolsets import FunctionToolset
        from pydantic_ai_filesystem_sandbox import FileSystemToolset, Mount, Sandbox, SandboxConfig

        from ..tools import RunDeps, ToolRegistry

        eff_interp, enable_deferred, hil_policies = _resolve_durability_context(run, self._effect_interpreter)
        paused_tool_calls: dict[str, str | None] = {}

        class _PauseTrackerCapability(AbstractCapability):
            """Record the exact ``tool_call_id`` values that raised ``RunPausedSignal``."""

            async def wrap_tool_execute(self, run_ctx, *, call, tool_def, args, handler):
                """Record any pausing tool call's ``wait_id`` before re-raising ``RunPausedSignal``."""
                try:
                    return await handler(args)
                except RunPausedSignal as ps:
                    paused_tool_calls[str(call.tool_call_id)] = ps.wait_id
                    raise

        mounts = [
            Mount(host_path=run.input_dir, mount_point=run.agent_input, mode="ro"),
            Mount(
                host_path=run.output_dir,
                mount_point=run.agent_output,
                mode="rw",
                write_approval=False,
                read_approval=False,
            ),
            Mount(
                host_path=run.scratch_dir,
                mount_point=run.agent_scratch,
                mode="rw",
                write_approval=False,
                read_approval=False,
            ),
        ]
        if run.paged_dir is not None and run.paged_dir.is_dir():
            mounts.append(Mount(host_path=run.paged_dir, mount_point=run.agent_paged, mode="ro"))
        if run.skills_dir is not None and run.skills_dir.is_dir():
            mounts.append(Mount(host_path=run.skills_dir, mount_point=run.agent_skills, mode="ro"))
        if run.context_packs_dir is not None and run.context_packs_dir.is_dir():
            mounts.append(Mount(host_path=run.context_packs_dir, mount_point=run.agent_context_packs, mode="ro"))
        if run.workspace_dir is not None and run.workspace_dir.is_dir():
            mounts.append(
                Mount(
                    host_path=run.workspace_dir,
                    mount_point=run.agent_workspace,
                    mode="rw",
                    write_approval=False,
                    read_approval=False,
                )
            )
        sandbox = Sandbox(SandboxConfig(mounts=mounts))
        registry = self._registry or ToolRegistry()
        raw_retries = agent.limits.get("retries", 2)
        if isinstance(raw_retries, Mapping):
            raw_tool_retries = raw_retries.get("tools", 2)
            gw_retries = (
                raw_tool_retries if isinstance(raw_tool_retries, int) and not isinstance(raw_tool_retries, bool) else 2
            )
        else:
            gw_retries = raw_retries if isinstance(raw_retries, int) and not isinstance(raw_retries, bool) else 2

        eff_instructions = agent.instructions or ""
        if agent.tool_mode != "hybrid" and agent.direct_mcp_tools:
            raise RunSettingError("direct_mcp_tools is only permitted when tool_mode='hybrid'")
        if agent.tool_mode == "direct":
            toolsets: list[Any] = [FileSystemToolset(sandbox)]
            tools = registry.get(agent.tools)
            if any(t.mode != "in_process" for t in tools):
                raise ValueError("the pydantic-ai backend runs in_process tools only")
            if tools:
                toolsets.append(FunctionToolset([t.fn for t in tools]))
            has_broker_sock = run.broker_socket_path is not None
            has_broker_url = isinstance(run.broker_url, str) and bool(run.broker_url.strip())
            if has_broker_sock or has_broker_url:
                if not run.broker_token or not run.execution_id:
                    raise RunSettingError(
                        "PydanticAIBackend requires broker_token and execution_id alongside "
                        "broker_socket_path or broker_url"
                    )
                toolsets.append(
                    broker_gateway_toolset(
                        execution_id=run.execution_id,
                        token=run.broker_token,
                        socket_path=run.broker_socket_path if has_broker_sock else None,
                        broker_url=None if has_broker_sock else run.broker_url,
                        max_retries=max(0, gw_retries),
                    )
                )
            elif agent.mcp_servers or agent.provcat_ro_prefixes:
                raise RunSettingError(
                    "PydanticAIBackend requires an active BrokerGateway session for mcp_servers or provcat_ro_prefixes"
                )
        else:
            if agent.tool_mode == "code" and agent.tools:
                raise RunSettingError(
                    "tool_mode='code' forbids in-process agent.tools; use tool_mode='hybrid' to combine them"
                )
            if run.code_sandbox_session is None:
                raise RunSettingError(
                    f"PydanticAIBackend with tool_mode={agent.tool_mode!r} requires an active CodeSandboxSession"
                )
            tool_index = run.tool_index if run.tool_index is not None else {"servers": [], "tools": []}
            toolsets = [
                code_mode_toolset(
                    run.code_sandbox_session,
                    tool_index,
                    ctx,
                    policy=run.profile,
                    max_retries=max(0, gw_retries),
                )
            ]
            if agent.tool_mode == "hybrid":
                tools = registry.get(agent.tools)
                if any(t.mode != "in_process" for t in tools):
                    raise ValueError("the pydantic-ai backend runs in_process tools only")
                if tools:
                    toolsets.append(FunctionToolset([t.fn for t in tools]))
                if agent.direct_mcp_tools:
                    if run.broker_gateway is None or run.broker_session is None:
                        raise RunSettingError(
                            "tool_mode='hybrid' with direct_mcp_tools requires an active host BrokerGateway session"
                        )
                    toolsets.append(
                        _direct_host_mcp_toolset(
                            gateway=run.broker_gateway,
                            session=run.broker_session,
                            direct_mcp_tools=agent.direct_mcp_tools,
                            tool_index=tool_index,
                            max_retries=max(0, gw_retries),
                        )
                    )
            cm_block = _code_mode_instructions_block(agent, run)
            eff_instructions = f"{eff_instructions}\n\n{cm_block}" if eff_instructions.strip() else cm_block

        raw_model = self._model if self._model is not None else _infer_model_with_env(infer_model, agent.model, run.env)
        model = telemetry.pydantic_ai_model(raw_model, getattr(ctx, "telemetry", None))
        pa = Agent(
            model,
            output_type=[str, DeferredToolRequests] if enable_deferred else str,
            instructions=eff_instructions or None,
            deps_type=RunDeps,
            toolsets=toolsets,
            capabilities=[evidence_capability(ctx), _PauseTrackerCapability()],
            retries=agent.limits.get("retries", 2),
        )
        # Set after the agent is made: MLflow's autolog patches Agent.__init__ to
        # turn instrumentation on. The agent's own value wins over instrument_all.
        tel = getattr(ctx, "telemetry", None)
        pa.instrument = telemetry.pydantic_ai_instrument(
            tel.policy if tel is not None else telemetry.TelemetryPolicy.deny_all()
        )
        listing = ", ".join(i.agent_path for i in run.inputs) or "none"
        skills_note = f"\n[Skills, read-only: {', '.join(s.agent_path for s in run.skills)}]" if run.skills else ""
        paged_note = (
            f"\n[Demand-paged catalog files, read-only: {run.agent_paged}]"
            if run.paged_dir is not None and run.paged_dir.is_dir()
            else ""
        )
        packs_note = (
            f"\n[Context packs, read-only: {run.agent_context_packs}]"
            if run.context_packs_dir is not None and run.context_packs_dir.is_dir()
            else ""
        )
        workspace_note = (
            f"\n[Workspace, writable: {run.agent_workspace}]"
            if run.workspace_dir is not None and run.workspace_dir.is_dir()
            else ""
        )
        prompt = (
            f"[Inputs, read-only: {listing}]{skills_note}{paged_note}{packs_note}{workspace_note}\n"
            f"[Write results under {run.agent_output}; work under {run.agent_scratch}]\n\n{agent.prompt}"
        )
        ctx.recorder.emit(
            "prompt_rendered",
            self.__class__.__name__,
            refs=[i.uri for i in run.inputs],
            payload={"instructions": agent.instructions, "prompt": prompt},
            data={"tools": agent.tools},
        )
        default_req_limit = 25
        if run.profile is not None and run.profile.max_request_limit is not None:
            default_req_limit = min(default_req_limit, run.profile.max_request_limit)
        raw_req_limit = agent.limits.get("request_limit")
        eff_req_limit = default_req_limit if raw_req_limit is None else raw_req_limit
        if run.profile is not None:
            run.profile.check_limits({"request_limit": eff_req_limit})
        restored_messages: list[Any] | None = None
        resume_deferred_results: Any = None
        next_step_seq = 1
        if eff_interp is not None:
            restored_messages, resume_deferred_results, next_step_seq = _restore_pydantic_checkpoint(
                eff_interp,
                ctx,
                run,
                hil_policies=hil_policies,
            )
            if eff_interp.mode == "historical_replay":
                replayed_output = (
                    _extract_completed_replay_output(restored_messages)
                    if restored_messages is not None and resume_deferred_results is None
                    else None
                )
                if replayed_output is None:
                    raise RunSettingError("historical_replay forbids live model calls")
                assert restored_messages is not None
                ctx.recorder.emit(
                    "trace_imported",
                    "PydanticAIImporter",
                    confidence="parsed",
                    payload=ModelMessagesTypeAdapter.dump_json(restored_messages).decode(),
                    data={"messages": len(restored_messages), "source": "pydantic_ai.all_messages"},
                )
                _write_response_txt_safe(run.output_dir, replayed_output)
                return RunResult(
                    replayed_output,
                    0.0,
                    usage={"input_tokens": 0, "output_tokens": 0, "requests": 0},
                )

        iter_prompt: str | None = None if restored_messages is not None else prompt
        stream_handler = _stream_handler(ctx) if agent.stream else None
        last_checkpoint_msg_count = (
            0
            if resume_deferred_results is not None
            else (len(restored_messages) if restored_messages is not None else 0)
        )
        had_model_turn = resume_deferred_results is not None

        async with pa.iter(
            iter_prompt,
            message_history=restored_messages,
            deferred_tool_results=resume_deferred_results,
            deps=RunDeps(sandbox, ctx),
            model_settings=agent.settings or None,
            usage_limits=UsageLimits(request_limit=eff_req_limit),
        ) as agent_run:
            try:
                async for node in agent_run:
                    if isinstance(node, ModelRequestNode):
                        if eff_interp is not None:
                            pending_steer = _peek_pending_steer(eff_interp)
                            steer_parts = [
                                UserPromptPart(content=f"[Human steering #{m.seq}]: {m.body_text}")
                                for m in pending_steer
                            ]
                            cur_hist = list(agent_run.ctx.state.message_history)
                            if pending_steer:
                                existing_meta = (
                                    dict(node.request.metadata) if isinstance(node.request.metadata, Mapping) else {}
                                )
                                prev_ids = list(existing_meta.get("provrun_steer_ids") or [])
                                existing_meta["provrun_steer_ids"] = prev_ids + [m.steer_id for m in pending_steer]
                                req_with_steer = dataclasses.replace(
                                    node.request,
                                    parts=[*node.request.parts, *steer_parts],
                                    metadata=existing_meta,
                                )
                                cp_hist = (
                                    [*cur_hist[:-1], req_with_steer]
                                    if (cur_hist and cur_hist[-1] is node.request)
                                    else [*cur_hist, req_with_steer]
                                )
                                # Commit checkpoint before marking steer consumed so errors never lose messages.
                                _commit_pydantic_checkpoint(eff_interp, ctx, run, cp_hist, step_seq=next_step_seq)
                                next_step_seq += 1
                                last_checkpoint_msg_count = len(cp_hist)
                                _finalize_steer_consumption(eff_interp, ctx, pending_steer)
                                node.request.parts = [*node.request.parts, *steer_parts]
                            elif had_model_turn:
                                if not cur_hist or cur_hist[-1] is not node.request:
                                    cur_hist.append(node.request)
                                if len(cur_hist) > last_checkpoint_msg_count:
                                    _commit_pydantic_checkpoint(eff_interp, ctx, run, cur_hist, step_seq=next_step_seq)
                                    next_step_seq += 1
                                    last_checkpoint_msg_count = len(cur_hist)
                        had_model_turn = True
                        if stream_handler is not None:
                            async with node.stream(agent_run.ctx) as request_stream:
                                await stream_handler(agent_run.ctx, request_stream)
            except RunPausedSignal as ps:
                if eff_interp is not None and eff_interp.mode != "historical_replay":
                    paused_hist = list(agent_run.ctx.state.message_history)
                    if paused_hist:
                        paused_hist = _attach_pause_metadata(
                            paused_hist,
                            paused_calls=paused_tool_calls,
                            wait_id=ps.wait_id,
                        )
                        _commit_pydantic_checkpoint(eff_interp, ctx, run, paused_hist, step_seq=next_step_seq)
                        next_step_seq += 1
                raise
            result = agent_run.result

        if result is None:  # pragma: no cover - pydantic_ai always populates result after End
            raise ProvrunError("PydanticAI agent iteration ended without a result")

        messages = result.all_messages()
        if isinstance(result.output, DeferredToolRequests):
            _open_deferred_wait_and_pause(
                result.output,
                eff_interp=eff_interp,
                ctx=ctx,
                run=run,
                messages=messages,
                step_seq=next_step_seq,
                hil_policies=hil_policies,
            )

        if (
            eff_interp is not None
            and eff_interp.mode != "historical_replay"
            and len(messages) > last_checkpoint_msg_count
        ):
            _commit_pydantic_checkpoint(eff_interp, ctx, run, messages, step_seq=next_step_seq)

        output = result.output if isinstance(result.output, str) else json.dumps(result.output, default=str)
        ctx.recorder.emit(
            "trace_imported",
            "PydanticAIImporter",
            confidence="parsed",
            payload=ModelMessagesTypeAdapter.dump_json(messages).decode(),
            data={"messages": len(messages), "source": "pydantic_ai.all_messages"},
        )
        _write_response_txt_safe(run.output_dir, output)
        usage = result.usage
        return RunResult(
            output,
            0.0,
            usage={
                "input_tokens": usage.input_tokens or 0,
                "output_tokens": usage.output_tokens or 0,
                "requests": usage.requests or 0,
            },
        )
