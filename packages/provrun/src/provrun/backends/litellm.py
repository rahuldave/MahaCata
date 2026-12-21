"""One model call through LiteLLM, with the inputs in the message.

A text input goes into the user message as text. A PDF or an image goes in as
a content block, as a base64 data URI. A folder is refused, and so is a tool.
An agent that reads folders or calls tools needs the PydanticAI backend.

The answer is written to /output/response.txt, so every backend leaves its
output in the same place.

LiteLLM's OpenTelemetry loggers ("otel", and others built on it, such as
"logfire", "arize" and "langfuse_otel") make no span of their own when a span
is active. They write their attributes, prompts included, and an OK status
onto the active span, which is provrun's step, often after that span ended.
So before each call, provrun sets USE_OTEL_LITELLM_REQUEST_SPAN=true, and
those loggers make their own span. The setting does nothing when no such
logger is on. It stays set for the rest of the process, because LiteLLM's
loggers run after the call returns. A value that someone set already is
kept, with a warning if it is not "true".
"""

from __future__ import annotations

import base64
import codecs
import json
import mimetypes
import os
import warnings
from typing import TYPE_CHECKING, Any

from .. import telemetry
from ..cost import estimate_call_cost, extract_usage_details
from ..errors import RunSettingError
from . import InProcessBackend, Pieces, RunResult

if TYPE_CHECKING:
    from ..context import RunContext
    from ..spec import AgentSpec, RunSpec, StagedInput

__all__ = ["LiteLLMBackend"]

# Model settings that are passed on to litellm.acompletion.
SETTINGS = frozenset(
    {
        "temperature",
        "top_p",
        "max_tokens",
        "max_completion_tokens",
        "seed",
        "stop",
        "presence_penalty",
        "frequency_penalty",
        "reasoning_effort",
        "response_format",
        "thinking",
        "mock_response",  # litellm answers with this text and calls no model; for examples and tests
    }
)
TEXT_TYPES = ("text/", "application/json", "application/xml", "application/yaml")


async def _streamed(
    ctx: RunContext,
    call,
    agent: AgentSpec,
    messages: list,
    pieces: Pieces,
    call_settings: dict[str, Any],
) -> tuple[str, Any, Any]:
    """Ask for the reply in pieces, hand each piece to the run as it comes,
    and give back the whole text, the usage and why the model stopped. The
    usage comes in the last chunk."""
    stream = await call(
        model=agent.model, messages=messages, stream=True, stream_options={"include_usage": True}, **call_settings
    )
    usage, finish = None, None
    async for chunk in stream:
        usage = getattr(chunk, "usage", None) or usage
        for choice in getattr(chunk, "choices", None) or []:
            piece = getattr(getattr(choice, "delta", None), "content", None)
            if piece:
                pieces.add(piece)
                ctx.text(piece)
            finish = getattr(choice, "finish_reason", None) or finish
    return "".join(pieces.text), usage, finish


def _mime(name: str) -> str:
    """Guess the MIME type for a filename, defaulting Markdown and unknown files."""
    return mimetypes.guess_type(name)[0] or ("text/markdown" if name.endswith(".md") else "application/octet-stream")


def _is_utf8_text(path: Any) -> bool:
    """Stream-sniff a file to verify valid UTF-8 text without NUL bytes across chunk boundaries."""
    decoder = codecs.getincrementaldecoder("utf-8")()
    try:
        with path.open("rb") as f:
            while True:
                chunk = f.read(65536)
                if not chunk:
                    break
                if b"\x00" in chunk:
                    return False
                decoder.decode(chunk, final=False)
        decoder.decode(b"", final=True)
        return True
    except (OSError, UnicodeDecodeError):
        return False


def content_block(i: StagedInput) -> dict:
    """The content block of one binary input."""
    mime = _mime(i.name)
    data = f"data:{mime};base64,{base64.b64encode(i.host_path.read_bytes()).decode()}"
    if mime.startswith("image/"):
        return {"type": "image_url", "image_url": {"url": data}}
    return {"type": "file", "file": {"file_data": data, "filename": i.name}}


def build_messages(agent: AgentSpec, run: RunSpec) -> list[dict]:
    """Build chat messages from the agent instructions, staged input files, and prompt."""
    messages: list[dict] = []
    if agent.instructions:
        messages.append({"role": "system", "content": agent.instructions})
    blocks: list[dict] = []
    for i in run.inputs:
        if i.kind != "file":
            raise ValueError(f"input {i.name} is a folder; the litellm backend takes files only")
        mime = _mime(i.name)
        if mime.startswith(TEXT_TYPES) or (mime == "application/octet-stream" and _is_utf8_text(i.host_path)):
            text = i.host_path.read_text(encoding="utf-8")
            blocks.append({"type": "text", "text": f"[Document: {i.agent_path}]\n{text}"})
        else:
            blocks.append(content_block(i))
    if not blocks:
        messages.append({"role": "user", "content": agent.prompt})
    else:
        messages.append({"role": "user", "content": [*blocks, {"type": "text", "text": agent.prompt}]})
    return messages


def _redact_data_uris(messages: list[dict]) -> list[dict]:
    """The messages with each data URI replaced by its length, for the payload;
    the inputs themselves are in the evidence through their digests."""

    def fix(v: Any) -> Any:
        """Replace data URI strings recursively with a short length placeholder."""
        if isinstance(v, str) and v.startswith("data:"):
            return f"<data URI, {len(v)} characters>"
        if isinstance(v, dict):
            return {k: fix(x) for k, x in v.items()}
        if isinstance(v, list):
            return [fix(x) for x in v]
        return v

    return fix(messages)


OTEL_SPAN_SETTING = "USE_OTEL_LITELLM_REQUEST_SPAN"


def guard_otel_span() -> None:
    """Make LiteLLM's OpenTelemetry loggers write their own span, not provrun's."""
    value = os.environ.setdefault(OTEL_SPAN_SETTING, "true")
    if value.lower() != "true":
        warnings.warn(
            f"{OTEL_SPAN_SETTING}={value}: an OpenTelemetry logger of LiteLLM will write "
            f"onto provrun's model_called span",
            stacklevel=2,
        )


_PROVIDER_KEY_ENV: dict[str, tuple[str, ...]] = {
    "openai": ("OPENAI_API_KEY",),
    "anthropic": ("ANTHROPIC_API_KEY",),
    "azure": ("AZURE_API_KEY", "AZURE_OPENAI_API_KEY"),
    "azure_ai": ("AZURE_AI_API_KEY", "AZURE_API_KEY"),
    "azure-foundry": ("AZURE_AI_API_KEY", "AZURE_API_KEY"),
    "bedrock": ("AWS_BEARER_TOKEN_BEDROCK", "AWS_ACCESS_KEY_ID"),
    "aws-bedrock": ("AWS_BEARER_TOKEN_BEDROCK", "AWS_ACCESS_KEY_ID"),
    "gemini": ("GEMINI_API_KEY", "GOOGLE_API_KEY"),
    "google": ("GOOGLE_API_KEY", "GEMINI_API_KEY"),
    "vertex": ("GOOGLE_API_KEY",),
    "vertex_ai": ("GOOGLE_API_KEY",),
    "gcp-vertex": ("GOOGLE_API_KEY",),
    "deepseek": ("DEEPSEEK_API_KEY",),
    "xai": ("XAI_API_KEY",),
    "groq": ("GROQ_API_KEY",),
    "openrouter": ("OPENROUTER_API_KEY",),
    "cohere": ("COHERE_API_KEY",),
    "mistral": ("MISTRAL_API_KEY",),
    "together_ai": ("TOGETHERAI_API_KEY", "TOGETHER_API_KEY"),
}


def _leased_api_key(model: str, env: dict[str, str]) -> str | None:
    """Resolve a provider API key from RunSpec.env without mutating settings or evidence."""
    if not env:
        return None
    provider = model.split("/", 1)[0].split(":", 1)[0].strip().lower()
    for key_name in _PROVIDER_KEY_ENV.get(provider, ()):
        val = env.get(key_name)
        if isinstance(val, str) and val:
            return val
    if len(env) == 1:
        sole = next(iter(env.values()))
        return sole if isinstance(sole, str) and sole else None
    return None


class LiteLLMBackend(InProcessBackend):
    """One model call through litellm.acompletion, with the inputs in the message.

    It needs provrun[litellm]."""

    name = "litellm"
    supports_offline_mock = True
    allows_judge = True

    def __init__(
        self,
        completion: Any = None,  # Async function like litellm.acompletion for tests; None uses LiteLLM
    ):
        self._completion = completion  # for tests: an async function like litellm.acompletion

    def _acompletion(self):
        """Return the configured completion callable or import litellm.acompletion."""
        if self._completion is not None:
            return self._completion
        try:
            os.environ.setdefault("LITELLM_LOCAL_MODEL_COST_MAP", "True")
            import litellm
        except ImportError as e:
            raise ImportError("the litellm backend needs litellm: install provrun[litellm]") from e
        # LiteLLM prints notes such as its provider list on stdout, which is the
        # caller's: provr prints its JSON there.
        litellm.suppress_debug_info = True
        return litellm.acompletion

    async def execute(
        self,
        ctx: RunContext,  # The run; its recorder takes prompt_rendered and model_called
        agent: AgentSpec,  # The agent to run
        run: RunSpec,  # The staged inputs, each a file, and the output folder
    ) -> RunResult:  # The reply's text and its token counts
        """Call the model once with the inputs in the message, and write the reply to response.txt.

        The call is streamed if the spec asks. Raises ValueError for a tool, a
        model setting not in SETTINGS, or a folder input."""
        if agent.tools:
            raise ValueError("the litellm backend has no tools; use the pydantic-ai backend")
        if agent.mcp_servers or agent.provcat_ro_prefixes:
            raise RunSettingError(
                "the litellm backend does not support mcp_servers or provcat_ro_prefixes; "
                "use the workflow or pydantic-ai backend"
            )
        unknown = set(agent.settings) - SETTINGS
        if unknown:
            raise ValueError(f"settings that litellm does not take here: {sorted(unknown)}")
        messages = build_messages(agent, run)
        shown = _redact_data_uris(messages)
        ctx.recorder.emit(
            "prompt_rendered",
            self.__class__.__name__,
            refs=[i.uri for i in run.inputs],
            payload=shown,
            data={"messages": len(messages)},
        )
        call = self._acompletion()
        guard_otel_span()
        telemetry.recheck(getattr(ctx, "telemetry", None))  # LiteLLM may have been loaded just now, with callbacks set
        call_settings = dict(agent.settings)
        if (
            agent.output_schema is not None
            and "response_format" not in call_settings
            and "mock_response" not in call_settings
        ):
            call_settings["response_format"] = {
                "type": "json_schema",
                "json_schema": {"name": agent.name, "schema": agent.output_schema},
            }
        auth_kwargs: dict[str, Any] = {}
        leased_key = _leased_api_key(agent.model, run.env)
        if leased_key is not None and "api_key" not in call_settings:
            auth_kwargs["api_key"] = leased_key
        with ctx.recorder.step(
            "model_called",
            self.__class__.__name__,
            data={"model": agent.model, "settings": agent.settings, "streamed": agent.stream},
        ) as step:
            pieces = Pieces()
            try:
                if agent.stream:
                    try:
                        text, usage, finish = await _streamed(
                            ctx, call, agent, messages, pieces, {**call_settings, **auth_kwargs}
                        )
                    except BaseException:
                        pieces.failed(step)
                        raise
                    pieces.record(step.data)
                else:
                    response = await call(model=agent.model, messages=messages, **call_settings, **auth_kwargs)
                    text = response.choices[0].message.content or ""
                    usage = getattr(response, "usage", None)
                    finish = getattr(response.choices[0], "finish_reason", None)
            finally:
                telemetry.recheck(
                    getattr(ctx, "telemetry", None), fail=False
                )  # a call can leave a callback in the lists
            if getattr(ctx, "telemetry", None) is not None:
                getattr(ctx, "telemetry", None).fail_if_found()
            details = extract_usage_details(usage)
            tokens: dict[str, Any] = {
                "input_tokens": details["input_tokens"],
                "output_tokens": details["output_tokens"],
            }
            if details["cached_tokens"] > 0:
                tokens["cached_tokens"] = details["cached_tokens"]
            if details["reasoning_tokens"] > 0:
                tokens["reasoning_tokens"] = details["reasoning_tokens"]
            cost_info = estimate_call_cost(agent.model, **details, custom_prices=getattr(ctx, "custom_prices", None))
            step.data.update(tokens, **cost_info, finish_reason=finish)
            has_validated_json = False
            validated_json: Any = None
            if agent.output_schema is not None:
                try:

                    def _reject_nonfinite(constant: str) -> Any:
                        """Reject non-standard NaN and Infinity JSON constants."""
                        raise ValueError(f"non-standard JSON constant {constant!r}")

                    parsed = json.loads(text, parse_constant=_reject_nonfinite)
                    import jsonschema

                    jsonschema.validate(instance=parsed, schema=agent.output_schema)
                    json.dumps(parsed, allow_nan=False)
                    step.data["output_schema_valid"] = True
                    validated_json = parsed
                    has_validated_json = True
                except Exception:
                    step.data["output_schema_valid"] = False
            step.payload = json.dumps({"request": shown, "response": text}, ensure_ascii=False)
        (run.output_dir / "response.txt").write_text(text, encoding="utf-8")
        if has_validated_json:
            (run.output_dir / "response.json").write_text(
                json.dumps(validated_json, indent=2, ensure_ascii=False, sort_keys=True, allow_nan=False) + "\n",
                encoding="utf-8",
            )
        return RunResult(text, 0.0, usage={**tokens, **cost_info})
