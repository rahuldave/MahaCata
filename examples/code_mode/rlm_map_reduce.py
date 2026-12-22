"""Runnable Recursive Language Model (RLM) map-reduce demo in Code Mode.

Stages a multi-document text file into ``/input/documents.txt`` so the large
document never enters the orchestrator's prompt. A sandboxed Python turn slices
the file into sections, fans out ``provrun_tools.llm.query_batch()`` across
host ``BrokerGateway``'s normalized ``/llm/complete`` endpoint (enforcing
``ProfilePolicy`` RLM caps and concurrency), and writes a concise synthesis.

Run offline (no API key needed):
    uv run python examples/code_mode/rlm_map_reduce.py
"""

from __future__ import annotations

import asyncio
import http.server
import json
import tempfile
import threading
from pathlib import Path
from typing import Any

from provcat import Catalog
from provevi import compile_profile_policy, read_events, verify_run
from provrun import AgentSpec, InputSpec, LocalEnvSecretsManager, run_agent, write_model
from provrun.backends.pydantic_ai import PydanticAIBackend


def _start_mock_llm_server() -> tuple[http.server.ThreadingHTTPServer, int]:
    """Start a local OpenAI-compatible mock LLM endpoint for offline RLM sub-calls."""

    class _Handler(http.server.BaseHTTPRequestHandler):
        """Handle local OpenAI-compatible mock completion requests."""

        def log_message(self, format: str, *args: Any) -> None:
            """Silence default HTTP access logs."""
            return

        def do_POST(self) -> None:
            """Return a deterministic one-line summary for the incoming prompt."""
            length = int(self.headers.get("Content-Length") or "0")
            req = json.loads(self.rfile.read(length).decode("utf-8"))
            msgs = req.get("messages") or []
            user_text = str(msgs[-1].get("content") or "") if msgs else ""
            last_line = user_text.strip().splitlines()[-1] if user_text.strip() else "empty"
            summary = f"SUMMARY({last_line[:72]})"
            resp = {
                "choices": [{"message": {"content": summary}, "finish_reason": "stop"}],
                "usage": {"prompt_tokens": 24, "completion_tokens": 12},
            }
            body = json.dumps(resp).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    port = srv.server_address[1]
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv, port


def _make_scripted_model() -> Any:
    """Return a deterministic PydanticAI FunctionModel running an RLM map-reduce turn."""
    from pydantic_ai.messages import ModelMessage, ModelResponse, TextPart, ToolCallPart
    from pydantic_ai.models.function import AgentInfo, FunctionModel

    script = (
        "from pathlib import Path\n"
        "from provrun_tools import llm\n"
        "raw = Path('/input/documents.txt').read_text(encoding='utf-8')\n"
        "sections = [s.strip() for s in raw.split('=== SECTION ===') if s.strip()]\n"
        "items = [{'prompt': f'Summarize key metric in one line:\\n{sec}', 'max_tokens': 64} for sec in sections]\n"
        "results = llm.query_batch(items, max_concurrency=3)\n"
        "print(f'Mapped {len(results)} sections via /llm/complete:')\n"
        "for idx, r in enumerate(results, 1):\n"
        "    print(f'  [{idx}] {r[\"text\"]}')\n"
    )
    step = {"n": 0}

    def _fn(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        """Emit one run_code turn and return the captured map-reduce output."""
        del info
        step["n"] += 1
        if step["n"] == 1:
            return ModelResponse(
                parts=[ToolCallPart("run_code", {"code": script, "lang": "python"}, tool_call_id="call_rlm_1")]
            )
        last_tool_out = ""
        for m in reversed(messages):
            for p in getattr(m, "parts", ()):
                if getattr(p, "part_kind", None) == "tool-return":
                    last_tool_out = str(getattr(p, "content", ""))
                    break
            if last_tool_out:
                break
        return ModelResponse(parts=[TextPart(f"RLM map-reduce complete:\n{last_tool_out}")])

    return FunctionModel(_fn)


def run_demo(work_dir: Path | None = None) -> dict[str, Any]:
    """Run the RLM map-reduce Code Mode demo and return a verified summary dict."""
    import yaml

    profile_doc = yaml.safe_load((Path(__file__).parent / "profile.yaml").read_text(encoding="utf-8"))
    policy = compile_profile_policy(profile_doc)

    tmp_ctx = tempfile.TemporaryDirectory(prefix="mahacata-rlm-demo-") if work_dir is None else None
    root = Path(tmp_ctx.name) if tmp_ctx is not None else work_dir
    assert root is not None
    root.mkdir(parents=True, exist_ok=True)
    try:
        srv, port = _start_mock_llm_server()
        try:
            cfg = {
                "stores": {"local": {"driver": "file", "root": str(root / "store")}},
                "schemes": {
                    "data": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "local:///data/{org}/{domain}/{env}/{path}",
                    },
                    "model": {
                        "parts": ["org", "domain", "env", "name"],
                        "rest": "path",
                        "target": "local:///models/{org}/{domain}/{env}/{name}/{path}",
                    },
                },
            }
            cfg_path = root / "catalog.yaml"
            cfg_path.write_text(yaml.safe_dump(cfg), encoding="utf-8")
            cat = Catalog.open(str(cfg_path))
            corpus = "\n=== SECTION ===\n".join(
                f"Region {reg}: Q{q} revenue reached ${120 + q * 15}M with {95 + q}% uptime."
                for q, reg in ((1, "NA"), (2, "EMEA"), (3, "APAC"), (4, "LATAM"))
            )
            cat.put("data://acme/research/dev/documents.txt", corpus.encode("utf-8"))
            write_model(
                cat,
                "model://acme/research/dev/fast-worker",
                {
                    "provider": "openai",
                    "pinned_model_id": "gpt-4o-mini",
                    "backend": "pydantic-ai",
                    "endpoint": {
                        "kind": "openai_compatible",
                        "base_url": f"http://127.0.0.1:{port}/v1",
                        "credential_ref": "env:DEMO_LLM_KEY",
                    },
                    "pricing_usd_per_1m": {"input": 0.15, "output": 0.60},
                },
            )
            sm = LocalEnvSecretsManager(environ={"DEMO_LLM_KEY": "demo-host-secret"})
            outcome = asyncio.run(
                run_agent(
                    AgentSpec(
                        name="rlm-mapper",
                        backend="pydantic-ai",
                        model="scripted-demo",
                        prompt="Summarize each section of /input/documents.txt using nested RLM calls.",
                        inputs=[InputSpec(uri="data://acme/research/dev/documents.txt")],
                        tool_mode="code",
                        rlm_default_model="model://acme/research/dev/fast-worker",
                    ),
                    catalog=cat,
                    org="acme",
                    domain="research",
                    env="dev",
                    actor="demo@example.com",
                    runs_root=root / "runs",
                    profile=policy,
                    secrets_manager=sm,
                    allow_http_loopback=True,
                    backend=PydanticAIBackend(model=_make_scripted_model()),
                )
            )
            events = read_events(outcome.folder / "evidence")
            code_evs = [e for e in events if e.type == "code_executed"]
            rlm_evs = [e for e in events if e.type == "model_called" and e.data.get("source") == "llm_complete"]
            sb_ev = next(e for e in events if e.type == "sandbox_started")
            v = verify_run(outcome.folder)
            return {
                "run_id": outcome.run_id,
                "status": outcome.status,
                "verified": v.ok,
                "code_turns": len(code_evs),
                "rlm_calls_observed": len(rlm_evs),
                "rlm_call_turn_ids": [e.data.get("code_turn_id") for e in rlm_evs],
                "runtime_inventory_sha256": sb_ev.data.get("runtime_inventory_sha256"),
                "response": (outcome.folder / "output" / "response.txt").read_text(encoding="utf-8").strip(),
            }
        finally:
            srv.shutdown()
            srv.server_close()
    finally:
        if tmp_ctx is not None:  # pragma: no cover - default temp dir cleanup
            tmp_ctx.cleanup()


if __name__ == "__main__":  # pragma: no cover
    print(json.dumps(run_demo(), indent=2))
