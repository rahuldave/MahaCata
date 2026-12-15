"""A PydanticAI agent with a filesystem sandbox, in this process.

The agent sees three folders:

    /input     the staged inputs, read-only
    /output    what the run hands back, writable
    /scratch   working space, writable, not part of the bundle

provrun, not the agent, writes the evidence. One PydanticAI capability,
``evidence_capability``, sees every step of the run:

- each model request, streamed or not, writes ``model_called``;
- each call of a function tool, from any toolset or capability, writes
  ``tool_called``;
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

import inspect
import json
import os
import threading
from typing import TYPE_CHECKING, Any

from .. import otel, telemetry
from ..cost import estimate_call_cost, extract_usage_details
from . import InProcessBackend, Pieces, RunResult

if TYPE_CHECKING:
    from pydantic_ai.capabilities import AbstractCapability

    from ..context import RunContext
    from ..spec import AgentSpec, RunSpec
    from ..tools import ToolRegistry

__all__ = ["PydanticAIBackend", "evidence_capability"]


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


_ENV_LOCK = threading.Lock()

# Maps PydanticAI provider names to (constructor_kwarg, candidate_env_vars) pairs so leased
# credentials can be passed directly into provider constructors without mutating os.environ.
_PROVIDER_ENV_KWARGS: dict[str, tuple[tuple[str, tuple[str, ...]], ...]] = {
    "openai": (("api_key", ("OPENAI_API_KEY",)), ("base_url", ("OPENAI_BASE_URL",))),
    "openai-chat": (("api_key", ("OPENAI_API_KEY",)), ("base_url", ("OPENAI_BASE_URL",))),
    "openai-responses": (("api_key", ("OPENAI_API_KEY",)), ("base_url", ("OPENAI_BASE_URL",))),
    "openai-decisions": (("api_key", ("OPENAI_API_KEY",)), ("base_url", ("OPENAI_BASE_URL",))),
    "anthropic": (("api_key", ("ANTHROPIC_API_KEY",)), ("base_url", ("ANTHROPIC_BASE_URL",))),
    "google": (("api_key", ("GEMINI_API_KEY", "GOOGLE_API_KEY")), ("base_url", ("GOOGLE_BASE_URL",))),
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
        toolsets = [FileSystemToolset(sandbox)]
        tools = registry.get(agent.tools)
        if any(t.mode != "in_process" for t in tools):
            raise ValueError("the pydantic-ai backend runs in_process tools only")
        if tools:
            toolsets.append(FunctionToolset([t.fn for t in tools]))
        raw_model = self._model if self._model is not None else _infer_model_with_env(infer_model, agent.model, run.env)
        model = telemetry.pydantic_ai_model(raw_model, getattr(ctx, "telemetry", None))
        pa = Agent(
            model,
            instructions=agent.instructions or None,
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
        prompt = (
            f"[Inputs, read-only: {listing}]{skills_note}\n[Write results under {run.agent_output}; "
            f"work under {run.agent_scratch}]\n\n{agent.prompt}"
        )
        ctx.recorder.emit(
            "prompt_rendered",
            self.__class__.__name__,
            refs=[i.uri for i in run.inputs],
            payload={"instructions": agent.instructions, "prompt": prompt},
            data={"tools": agent.tools},
        )
        result = await pa.run(
            prompt,
            deps=RunDeps(sandbox, ctx),
            event_stream_handler=_stream_handler(ctx) if agent.stream else None,
            model_settings=agent.settings or None,
            usage_limits=UsageLimits(request_limit=agent.limits.get("request_limit", 25)),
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
        response = run.output_dir / "response.txt"
        if not response.exists():
            response.write_text(output, encoding="utf-8")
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
