"""Port-free CLI surface for Benefits Navigator (remote API mode + direct on-machine mode).

Demonstrates the two ways a CLI surface interacts with MahaCata without opening
any listening web port:

- ``--mode api`` (default, production pattern): thin client using ONLY
  ``provclient.PlatformClient`` against a running ``provui`` control-plane API
  (``surface="cli"``, ``external_facing=False``). Never imports ``provcat``,
  ``provevi``, ``provrun`` or ``provui``.
- ``--mode direct`` (standalone on-machine / educational pattern): executes
  ``provrun.run_agent()`` directly against a local workspace with
  ``NodeBlobCache``, ``BrokerGateway``, ``provcat-ro`` and ``verify_run()``
  without any ``provui`` server running.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import secrets
from pathlib import Path
from typing import Any, Literal

import httpx

from provclient import PlatformClient, StreamEvent

from .schema import (
    APP_V2_URI,
    BENEFIT_OUTPUT_SCHEMA,
    CODE_PKG_URI,
    CODE_PKG_V2_URI,
    DATA_INPUT_URIS,
    EXPERIMENT_URI,
    PLANS_PREFIX_URI,
    PROVIDER_MCP_URI,
    TABLE_INPUT_URIS,
    BenefitInputs,
)
from .web.app import validate_provui_url

__all__ = ["main", "run_cli_via_api", "run_cli_direct"]


def _prompt_json(member_id: str, provider_id: str, as_of_date: str, question: str) -> str:
    """Validate inputs with Pydantic and return canonical JSON prompt string."""
    inp = BenefitInputs(member_id=member_id, provider_id=provider_id, as_of_date=as_of_date)  # type: ignore[arg-type]
    return json.dumps({"question": question.strip(), "inputs": inp.model_dump(mode="json")}, sort_keys=True)


def run_cli_via_api(
    *,
    provui_url: str,  # Base URL of the running provui control-plane API
    username: str = "nav_user",  # Username for POST /auth/token (unused when token is supplied)
    password: str = "demo-nav-pass-123",  # Password for POST /auth/token (unused when token is supplied)
    token: str | None = None,  # Optional pre-issued bearer token
    member_id: str = "M003",  # Synthetic member ID (M001..M004)
    provider_id: str = "P001",  # Synthetic provider ID (P001..P002)
    as_of_date: str = "2026-11-04",  # ISO service date
    question: str = "Check whether the plan document matches the table copay.",  # Benefits question
    arch: Literal["v1", "v2"] = "v2",  # Architecture mode ("v1" upfront or "v2" NodeBlobCache + MCP)
    experiment: str | None = None,  # Optional staging experiment URI override
    session_id: str | None = None,  # Optional multi-turn session ID
    parent_run: str | None = None,  # Optional parent run ID
    transport: httpx.BaseTransport | None = None,  # Optional httpx transport for in-process testing
) -> dict[str, Any]:  # Verified run result dictionary
    """Submit a port-free CLI run (surface='cli') to provui via provclient only."""
    base_url = validate_provui_url(provui_url)
    bearer = token.strip() if isinstance(token, str) and token.strip() else ""
    if not bearer:
        with httpx.Client(base_url=base_url, timeout=30.0, transport=transport) as auth_http:
            resp = auth_http.post("/auth/token", json={"username": username, "password": password})
        if resp.status_code != 200:
            raise RuntimeError(f"provui login failed (HTTP {resp.status_code}): {resp.text}")
        bearer = str(resp.json().get("access_token") or "")
        if not bearer:
            raise RuntimeError("provui /auth/token did not return an access_token")

    sid = session_id or f"cli-{secrets.token_hex(6)}"
    is_v2 = arch == "v2"
    agent_doc: dict[str, Any] = {
        "name": "benefits-cli-v2" if is_v2 else "benefits-cli-v1",
        "backend": "workflow",
        "model": CODE_PKG_V2_URI if is_v2 else CODE_PKG_URI,
        "prompt": _prompt_json(member_id, provider_id, as_of_date, question),
        "inputs": list(TABLE_INPUT_URIS if is_v2 else DATA_INPUT_URIS),
        "output_schema": BENEFIT_OUTPUT_SCHEMA,
    }
    if is_v2:
        agent_doc["mcp_servers"] = [PROVIDER_MCP_URI]
        agent_doc["provcat_ro_prefixes"] = [PLANS_PREFIX_URI]

    payload: dict[str, Any] = {
        "run": {"org": "acme", "domain": "benefits", "env": "staging", "bundle_scheme": "run"},
        "agent": agent_doc,
        "app": APP_V2_URI,
        "surface": "cli",
        "external_facing": False,
        "session_id": sid,
    }
    if parent_run:
        payload["parent_run"] = parent_run
    if experiment:
        payload["experiment"] = experiment

    steps: list[dict[str, Any]] = []

    def _on_event(ev: StreamEvent) -> None:
        """Collect streamed tool_called events with observed vs parsed confidence."""
        if ev.type == "event" and ev.data.get("event") == "tool_called":
            data = ev.data.get("data") if isinstance(ev.data.get("data"), dict) else {}
            tool_name = data.get("tool")
            if isinstance(tool_name, str) and tool_name:
                srv_name = data.get("server_name") or data.get("server")
                conf = ev.data.get("confidence") or ("observed" if srv_name else "parsed")
                steps.append(
                    {
                        "tool": tool_name,
                        "seq": ev.data.get("seq"),
                        "confidence": conf,
                        "server": srv_name,
                    }
                )

    with PlatformClient(base_url, token=bearer, timeout=90.0, transport=transport) as client:
        completion = client.submit_and_wait(payload, level="bodies", on_event=_on_event, fetch_artifact="response.json")
        if completion.run_id is None:  # pragma: no cover - completed runs always return run_id
            raise RuntimeError("completed execution did not return a run_id")
        verification = client.verify_run(completion.run_id, require_bundle=True)

    return {
        "mode": "api",
        "arch": arch,
        "surface": "cli",
        "status": completion.status,
        "run_id": completion.run_id,
        "execution_id": completion.execution_id,
        "session_id": sid,
        "app_uri": APP_V2_URI,
        "experiment_uri": experiment or EXPERIMENT_URI,
        "provui_run_url": f"{base_url}/runs/{completion.run_id}",
        "verified": verification.ok,
        "verification_problems": list(verification.problems),
        "pinned_bundle": verification.pinned,
        "steps": steps,
        "output": completion.output,
    }


def run_cli_direct(
    *,
    workspace_dir: str | Path,  # Local bootstrapped Benefits Navigator workspace directory
    actor: str = "cli-direct@acme.example",  # Actor recorded on run_created
    member_id: str = "M003",  # Synthetic member ID (M001..M004)
    provider_id: str = "P001",  # Synthetic provider ID (P001..P002)
    as_of_date: str = "2026-11-04",  # ISO service date
    question: str = "Check whether the plan document matches the table copay.",  # Benefits question
    arch: Literal["v1", "v2"] = "v2",  # Architecture mode ("v1" upfront or "v2" NodeBlobCache + MCP)
    experiment: str | None = None,  # Optional staging experiment URI override
    session_id: str | None = None,  # Optional multi-turn session ID
    parent_run: str | None = None,  # Optional parent run ID
    runtime: str | None = None,  # Optional runtime override (bwrap, single_container, sandbox_exec)
    allow_http_loopback: bool = True,  # Permit local loopback clinic MCP server in direct demo runs
) -> dict[str, Any]:  # Verified local run result dictionary
    """Execute a Benefits Navigator run directly on the machine via provrun without a provui server."""
    # Lazy imports keep the default `--mode api` path 100% free of MahaCata core packages.
    from provcat import Catalog, NodeBlobCache, YamlConfig
    from provevi import SqliteStore, read_events, verify_run
    from provrun import AgentSpec, InputSpec, WorkflowBackend, default_secrets_manager, run_agent

    ws = Path(workspace_dir).expanduser().resolve()
    node_cache = ws / "node-cache"
    node_cache.mkdir(parents=True, exist_ok=True)
    cat = Catalog.open(YamlConfig(ws / "provcat.yaml", writable=True), cache=NodeBlobCache(node_cache))
    store = SqliteStore(ws / "evidence.db", create=True)
    sid = session_id or f"direct-{secrets.token_hex(6)}"
    is_v2 = arch == "v2"

    spec = AgentSpec(
        name="benefits-direct-v2" if is_v2 else "benefits-direct-v1",
        backend="workflow",
        model=CODE_PKG_V2_URI if is_v2 else CODE_PKG_URI,
        prompt=_prompt_json(member_id, provider_id, as_of_date, question),
        inputs=[InputSpec(u) for u in (TABLE_INPUT_URIS if is_v2 else DATA_INPUT_URIS)],
        output_schema=BENEFIT_OUTPUT_SCHEMA,
        mcp_servers=[PROVIDER_MCP_URI] if is_v2 else [],
        provcat_ro_prefixes=[PLANS_PREFIX_URI] if is_v2 else [],
    )
    outcome = asyncio.run(
        run_agent(
            spec,
            catalog=cat,
            org="acme",
            domain="benefits",
            env="staging",
            actor=actor,
            runs_root=ws / "runs",
            store=store,
            bundle_scheme="run",
            app=APP_V2_URI,
            experiment=experiment,
            parent_run=parent_run,
            session_id=sid,
            surface="cli",
            runtime=runtime,
            backend=WorkflowBackend(),
            secrets_manager=default_secrets_manager(),
            allow_http_loopback=allow_http_loopback,
        )
    )
    if outcome.status != "completed":
        raise RuntimeError(f"direct run failed ({outcome.run_id}): {outcome.error}")

    ver = verify_run(outcome.run_id, store=store, catalog=cat, require_bundle=True)
    out_file = outcome.folder / "output" / "response.json"
    out_doc = json.loads(out_file.read_text(encoding="utf-8")) if out_file.is_file() else {}
    events = read_events(outcome.folder / "evidence")
    steps = [
        {"tool": e.data.get("tool"), "seq": e.seq, "confidence": e.confidence}
        for e in events
        if e.type == "tool_called" and isinstance(e.data.get("tool"), str)
    ]
    return {
        "mode": "direct",
        "arch": arch,
        "surface": "cli",
        "status": outcome.status,
        "run_id": outcome.run_id,
        "session_id": sid,
        "app_uri": APP_V2_URI,
        "experiment_uri": experiment or EXPERIMENT_URI,
        "verified": ver.ok,
        "verification_problems": list(ver.problems),
        "pinned_bundle": ver.pinned,
        "steps": steps,
        "output": out_doc,
    }


def _format_human(result: dict[str, Any]) -> str:
    """Render a compact, readable terminal summary of a verified CLI run."""
    out = result.get("output") if isinstance(result.get("output"), dict) else {}
    lines = [
        f"Mode:        {result['mode']} (surface={result['surface']}, arch={result['arch']})",
        f"Run ID:      {result['run_id']}",
        f"App:         {result['app_uri']}",
        f"Verified:    {result['verified']} ({result.get('pinned_bundle') or 'no bundle'})",
        f"Coverage:    {out.get('coverage', 'unknown')} (escalation={out.get('escalation_recommended', False)})",
        f"Answer:      {out.get('answer', '')}",
    ]
    if out.get("paged_plan_path"):
        lines.append(f"Paged plan:  {out['paged_plan_path']} ({out.get('paged_plan_uri', '')})")
    clinics = out.get("nearby_clinics") or []
    if clinics:
        names = ", ".join(str(c.get("name", "")) for c in clinics)
        trunc = " [capped by max_rows=2]" if out.get("clinics_truncated") else ""
        lines.append(f"Clinics:     {names}{trunc}")
    if result.get("provui_run_url"):
        lines.append(f"Audit URL:   {result['provui_run_url']}")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:  # Process exit code (0 on success)
    """CLI entrypoint supporting both remote API (provclient) and direct on-machine execution."""
    parser = argparse.ArgumentParser(
        description=(
            "Port-free CLI surface for Benefits Navigator. Use --mode api (default) to call provui via "
            "provclient, or --mode direct to run directly on-machine via provrun (standalone/educational)."
        )
    )
    parser.add_argument("--mode", choices=("api", "direct"), default="api", help="Execution mode (default: api).")
    parser.add_argument("--arch", choices=("v1", "v2"), default="v2", help="Worker architecture (default: v2).")
    parser.add_argument("--member", default="M003", help="Member ID (default: M003).")
    parser.add_argument("--provider", default="P001", help="Provider ID (default: P001).")
    parser.add_argument("--as-of", default="2026-11-04", help="As-of date YYYY-MM-DD (default: 2026-11-04).")
    parser.add_argument(
        "--question",
        default="Check whether the plan document matches the table copay.",
        help="Benefits question to check.",
    )
    parser.add_argument("--experiment", default=None, help="Optional staging experiment:// URI.")
    parser.add_argument("--session-id", default=None, help="Optional session ID for multi-turn chaining.")
    parser.add_argument("--parent-run", default=None, help="Optional parent run ID.")
    parser.add_argument(
        "--provui-url",
        default=os.environ.get("PROVUI_URL", "http://127.0.0.1:8765"),
        help="Control-plane provui URL for --mode api (default: PROVUI_URL or http://127.0.0.1:8765).",
    )
    parser.add_argument("--username", default="nav_user", help="Username for --mode api login (default: nav_user).")
    parser.add_argument(
        "--password",
        default=os.environ.get("PROVUI_PASSWORD", "demo-nav-pass-123"),
        help="Password for --mode api login.",
    )
    parser.add_argument("--token", default=os.environ.get("PROVUI_TOKEN"), help="Optional bearer token for --mode api.")
    parser.add_argument(
        "--workspace",
        default=None,
        help="Local bootstrapped workspace directory (required for --mode direct).",
    )
    parser.add_argument("--actor", default="cli-direct@acme.example", help="Actor name for --mode direct.")
    parser.add_argument("--runtime", default=None, help="Optional runtime override for --mode direct.")
    parser.add_argument("--json", action="store_true", dest="as_json", help="Print full JSON result instead of text.")
    args = parser.parse_args(argv)

    if args.mode == "direct":
        if not args.workspace:
            parser.error("--workspace is required when --mode direct is selected")
        result = run_cli_direct(
            workspace_dir=args.workspace,
            actor=args.actor,
            member_id=args.member,
            provider_id=args.provider,
            as_of_date=args.as_of,
            question=args.question,
            arch=args.arch,
            experiment=args.experiment,
            session_id=args.session_id,
            parent_run=args.parent_run,
            runtime=args.runtime,
        )
    else:
        result = run_cli_via_api(
            provui_url=args.provui_url,
            username=args.username,
            password=args.password,
            token=args.token,
            member_id=args.member,
            provider_id=args.provider,
            as_of_date=args.as_of,
            question=args.question,
            arch=args.arch,
            experiment=args.experiment,
            session_id=args.session_id,
            parent_run=args.parent_run,
        )

    if args.as_json:
        print(json.dumps(result, indent=2, sort_keys=True))
    else:
        print(_format_human(result))
    return 0 if result.get("verified") else 1


if __name__ == "__main__":  # pragma: no cover - CLI entrypoint
    raise SystemExit(main())
