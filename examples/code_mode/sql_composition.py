"""Runnable Code Mode two-SQL-query composition demo.

Runs a PydanticAI agent in ``tool_mode="code"`` inside a zero-credential Linux
``bwrap`` (or macOS ``sandbox-exec``) sandbox connected to a local read-only SQL
MCP server through host ``BrokerGateway``.

Query 1 returns 600 order rows (~60 KiB) inside sandbox RAM (staying under
``max_response_bytes`` without entering the model's context window). The sandbox
Python script filters them down to the top 5 high-value customer IDs, chains
Query 2 for those IDs via ``provrun_tools.mcp.call()``, and prints a 6-line
summary. Only that short summary returns to the model while host
``BrokerGateway`` records both ``observed`` ``tool_called`` events stamped with
the host-authoritative ``code_turn_id``.

Run offline (no API key needed):
    uv run python examples/code_mode/sql_composition.py
"""

from __future__ import annotations

import asyncio
import http.server
import json
import sqlite3
import tempfile
import threading
from pathlib import Path
from typing import Any

from provcat import Catalog, McpManifest, McpPolicyConfig, write_mcp
from provevi import compile_profile_policy, read_events, verify_run
from provrun import AgentSpec, run_agent
from provrun.backends.pydantic_ai import PydanticAIBackend


def _seed_orders_db(db_path: Path) -> None:
    """Create a 600-row orders table and customer directory in SQLite."""
    conn = sqlite3.connect(db_path)
    try:
        conn.execute("CREATE TABLE customers (id INTEGER PRIMARY KEY, name TEXT, tier TEXT)")
        conn.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY, customer_id INTEGER, region TEXT, amount_usd REAL)")
        customers = [(i, f"Customer-{i:03d}", "enterprise" if i % 5 == 0 else "standard") for i in range(1, 61)]
        conn.executemany("INSERT INTO customers VALUES (?, ?, ?)", customers)
        orders = [
            (oid, ((oid - 1) % 60) + 1, ("us-east", "eu-west", "ap-south")[oid % 3], float((oid * 37) % 1200 + 50))
            for oid in range(1, 601)
        ]
        conn.executemany("INSERT INTO orders VALUES (?, ?, ?, ?)", orders)
        conn.commit()
    finally:
        conn.close()


def _start_sql_mcp_server(db_path: Path) -> tuple[http.server.ThreadingHTTPServer, int]:
    """Start a minimal read-only SQL MCP Streamable HTTP server on 127.0.0.1."""

    class _Handler(http.server.BaseHTTPRequestHandler):
        """Serve minimal JSON-RPC MCP tools/list and read-only SQLite tools/call requests."""

        def log_message(self, format: str, *args: Any) -> None:
            """Silence default HTTP access logs."""
            return

        def do_POST(self) -> None:
            """Dispatch JSON-RPC MCP requests against the read-only SQLite database."""
            length = int(self.headers.get("Content-Length") or "0")
            req = json.loads(self.rfile.read(length).decode("utf-8"))
            method = req.get("method")
            if method == "tools/list":
                result: Any = {
                    "tools": [
                        {
                            "name": "query",
                            "description": "Run a read-only SELECT query against the orders SQLite database.",
                            "inputSchema": {
                                "type": "object",
                                "properties": {"sql": {"type": "string"}},
                                "required": ["sql"],
                            },
                        }
                    ]
                }
            elif method == "tools/call":
                params = req.get("params") or {}
                sql = str((params.get("arguments") or {}).get("sql") or "").strip()
                if not sql.upper().startswith("SELECT"):  # pragma: no cover - demo guard
                    result = {"isError": True, "error": "read-only SELECT queries only"}
                else:
                    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
                    try:
                        cur = conn.execute(sql)
                        cols = [d[0] for d in (cur.description or [])]
                        rows = [dict(zip(cols, r, strict=False)) for r in cur.fetchall()]
                        result = {"rows": rows, "row_count": len(rows)}
                    finally:
                        conn.close()
            else:  # pragma: no cover - demo fallback
                result = {}
            body = json.dumps({"jsonrpc": "2.0", "id": req.get("id", 1), "result": result}).encode("utf-8")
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
    """Return a deterministic PydanticAI FunctionModel that drives search_tools and run_code."""
    from pydantic_ai.messages import ModelMessage, ModelResponse, TextPart, ToolCallPart
    from pydantic_ai.models.function import AgentInfo, FunctionModel

    script = (
        "from collections import defaultdict\n"
        "from provrun_tools import mcp\n"
        "# Query 1: pull all 600 orders into sandbox RAM (never enters LLM prompt)\n"
        "q1 = mcp.call('sql', 'query', {'sql': 'SELECT customer_id, region, amount_usd FROM orders'})\n"
        "totals = defaultdict(float)\n"
        "for r in q1['rows']:\n"
        "    if r['region'] == 'us-east':\n"
        "        totals[r['customer_id']] += r['amount_usd']\n"
        "top_ids = [cid for cid, _ in sorted(totals.items(), key=lambda kv: kv[1], reverse=True)[:5]]\n"
        "# Query 2: fetch customer names for only those 5 filtered IDs\n"
        "id_csv = ','.join(str(int(i)) for i in top_ids)\n"
        "q2 = mcp.call('sql', 'query', {'sql': f'SELECT id, name, tier FROM customers WHERE id IN ({id_csv})'})\n"
        "names = {r['id']: (r['name'], r['tier']) for r in q2['rows']}\n"
        "print(f'Filtered {q1[\"row_count\"]} orders to top {len(top_ids)} us-east customers:')\n"
        "for cid in top_ids:\n"
        "    nm, tier = names[cid]\n"
        "    print(f'  {nm} ({tier}): ${totals[cid]:,.2f}')\n"
    )
    step = {"n": 0}

    def _fn(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        """Call search_tools, then run_code, then summarize the filtered result."""
        del info
        step["n"] += 1
        if step["n"] == 1:
            return ModelResponse(parts=[ToolCallPart("search_tools", {"query": "query"}, tool_call_id="call_search_1")])
        if step["n"] == 2:
            return ModelResponse(
                parts=[ToolCallPart("run_code", {"code": script, "lang": "python"}, tool_call_id="call_code_1")]
            )
        last_tool_out = ""
        for m in reversed(messages):
            for p in getattr(m, "parts", ()):
                if getattr(p, "part_kind", None) == "tool-return":
                    last_tool_out = str(getattr(p, "content", ""))
                    break
            if last_tool_out:
                break
        return ModelResponse(parts=[TextPart(f"Completed two-query SQL composition:\n{last_tool_out}")])

    return FunctionModel(_fn)


def run_demo(work_dir: Path | None = None) -> dict[str, Any]:
    """Run the two-SQL-query Code Mode composition demo and return a verified summary dict."""
    import yaml

    profile_doc = yaml.safe_load((Path(__file__).parent / "profile.yaml").read_text(encoding="utf-8"))
    policy = compile_profile_policy(profile_doc)

    tmp_ctx = tempfile.TemporaryDirectory(prefix="mahacata-sql-demo-") if work_dir is None else None
    root = Path(tmp_ctx.name) if tmp_ctx is not None else work_dir
    assert root is not None
    root.mkdir(parents=True, exist_ok=True)
    try:
        db_path = root / "orders.db"
        _seed_orders_db(db_path)
        srv, port = _start_sql_mcp_server(db_path)
        try:
            cfg = {
                "stores": {"local": {"driver": "file", "root": str(root / "store")}},
                "schemes": {
                    "mcp": {
                        "parts": ["org", "domain", "env", "name"],
                        "rest": "path",
                        "target": "local:///mcps/{org}/{domain}/{env}/{name}/{path}",
                    }
                },
            }
            cfg_path = root / "catalog.yaml"
            cfg_path.write_text(yaml.safe_dump(cfg), encoding="utf-8")
            cat = Catalog.open(str(cfg_path))
            write_mcp(
                cat,
                "mcp://acme/analytics/dev/sql",
                McpManifest(
                    name="sql",
                    kind="external_mcp",
                    url=f"http://127.0.0.1:{port}/mcp",
                    policy=McpPolicyConfig(read_only=True, allowed_tools=("query",), max_response_bytes=524_288),
                ),
            )
            outcome = asyncio.run(
                run_agent(
                    AgentSpec(
                        name="sql-composer",
                        backend="pydantic-ai",
                        model="scripted-demo",
                        prompt="Find the top 5 us-east customers by total order spend.",
                        mcp_servers=["mcp://acme/analytics/dev/sql"],
                        tool_mode="code",
                    ),
                    catalog=cat,
                    org="acme",
                    domain="analytics",
                    env="dev",
                    actor="demo@example.com",
                    runs_root=root / "runs",
                    profile=policy,
                    allow_http_loopback=True,
                    backend=PydanticAIBackend(model=_make_scripted_model()),
                )
            )
            events = read_events(outcome.folder / "evidence")
            code_evs = [e for e in events if e.type == "code_executed"]
            mcp_evs = [e for e in events if e.type == "tool_called" and e.data.get("server_name") == "sql"]
            sb_ev = next(e for e in events if e.type == "sandbox_started")
            v = verify_run(outcome.folder)
            return {
                "run_id": outcome.run_id,
                "status": outcome.status,
                "verified": v.ok,
                "code_turns": len(code_evs),
                "sql_calls_observed": len(mcp_evs),
                "sql_call_turn_ids": [e.data.get("code_turn_id") for e in mcp_evs],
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
