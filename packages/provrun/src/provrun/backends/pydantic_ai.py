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
import math
import os
import re
import stat
import threading
import urllib.parse
from collections.abc import Mapping
from pathlib import Path
from typing import TYPE_CHECKING, Any

from .. import otel, telemetry
from ..cost import estimate_call_cost, extract_usage_details
from ..errors import ProvrunError, RunSettingError
from ..mcp_cli import broker_http_request
from ..mcp_gateway import McpGatewayError
from ..outputs import write_regular_file_nofollow
from . import InProcessBackend, Pieces, RunResult

if TYPE_CHECKING:
    from pydantic_ai.capabilities import AbstractCapability
    from pydantic_ai.toolsets import AbstractToolset

    from ..context import RunContext
    from ..spec import AgentSpec, RunSpec
    from ..tools import ToolRegistry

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

                pause_meta = {
                    k: payload[k]
                    for k in ("wait_id", "wait_key", "effect_key", "kind", "policy_rule")
                    if payload.get(k) is not None
                }
                pause_meta["reason"] = "waiting_human"
                wait_id_val = str(payload["wait_id"]) if payload.get("wait_id") else None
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


class PydanticAIBackend(InProcessBackend):
    """A PydanticAI agent with a filesystem sandbox over the run's folders.

    The sandbox mounts the input, output and scratch folders. It needs
    provrun[pydantic-ai]."""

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
    ):
        self._model = model  # for tests: a PydanticAI Model to use instead of agent.model
        self._registry = registry

    async def execute(
        self,
        ctx: RunContext,  # The run; its recorder takes the evidence the module lists
        agent: AgentSpec,  # The agent to run; its tools are found in the registry
        run: RunSpec,  # The staged inputs and the run's folders, mounted at /input, /output and /scratch
    ) -> RunResult:  # The agent's output as text, and its token and request counts
        """Run the agent in the sandbox, and import its message history as trace_imported.

        It writes the output to response.txt in the output folder unless the
        agent wrote that file. Raises ValueError for a tool that the registry
        lacks or that is not in_process."""
        _needs()
        from pydantic_ai import Agent, UsageLimits
        from pydantic_ai.messages import ModelMessagesTypeAdapter
        from pydantic_ai.models import infer_model
        from pydantic_ai.toolsets import FunctionToolset
        from pydantic_ai_filesystem_sandbox import FileSystemToolset, Mount, Sandbox, SandboxConfig

        from ..tools import RunDeps, ToolRegistry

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
            instructions=eff_instructions or None,
            deps_type=RunDeps,
            toolsets=toolsets,
            capabilities=[evidence_capability(ctx)],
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
        result = await pa.run(
            prompt,
            deps=RunDeps(sandbox, ctx),
            event_stream_handler=_stream_handler(ctx) if agent.stream else None,
            model_settings=agent.settings or None,
            usage_limits=UsageLimits(request_limit=eff_req_limit),
        )
        output = result.output if isinstance(result.output, str) else json.dumps(result.output, default=str)
        messages = result.all_messages()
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
