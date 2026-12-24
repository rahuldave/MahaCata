"""Local offline Streamable HTTP JSON-RPC clinic directory MCP server for Benefits Navigator v2.

Pure standard library implementation with zero MahaCata imports. Serves
``/mcp`` and enforces a host-only bearer token (injected by MahaCata's host
``BrokerGateway``, never placed inside the sandbox environment). Exposes two
tools: ``lookup_clinic`` (returns three synthetic PT clinics per region so
``mcp.yaml`` ``max_rows: 2`` visibly caps the response) and ``admin_delete``
(blocked by ``mcp.yaml`` ``allowed_tools``).
"""

from __future__ import annotations

import argparse
import hmac
import http.server
import json
import os
import threading
from typing import Any

__all__ = [
    "DEFAULT_CLINIC_TOKEN",
    "SYNTHETIC_CLINICS",
    "make_clinic_mcp_server",
    "start_clinic_mcp_server",
]

DEFAULT_CLINIC_TOKEN = "benefits-clinic-host-secret-42"
_MAX_BODY_BYTES = 1_048_576
_REQUEST_TIMEOUT_S = 10.0

SYNTHETIC_CLINICS: dict[str, list[dict[str, Any]]] = {
    "northeast": [
        {"clinic_id": "CL-NE-1", "name": "Acme Metro PT — Midtown", "region": "northeast", "in_network": True},
        {"clinic_id": "CL-NE-2", "name": "Harbor Spine & Rehab", "region": "northeast", "in_network": True},
        {"clinic_id": "CL-NE-3", "name": "Beacon Hill Physical Therapy", "region": "northeast", "in_network": True},
    ],
    "midwest": [
        {"clinic_id": "CL-MW-1", "name": "Lakefront Mobility Clinic", "region": "midwest", "in_network": True},
        {"clinic_id": "CL-MW-2", "name": "Prairie Orthopedic PT", "region": "midwest", "in_network": True},
        {"clinic_id": "CL-MW-3", "name": "Heartland Rehab Center", "region": "midwest", "in_network": True},
    ],
    "west": [
        {"clinic_id": "CL-W-1", "name": "Pacific Bay PT & Sports", "region": "west", "in_network": True},
        {"clinic_id": "CL-W-2", "name": "Redwood Physical Therapy", "region": "west", "in_network": True},
        {"clinic_id": "CL-W-3", "name": "Sierra Recovery Clinic", "region": "west", "in_network": True},
    ],
    "south": [
        {"clinic_id": "CL-S-1", "name": "Peachtree PT Associates", "region": "south", "in_network": True},
        {"clinic_id": "CL-S-2", "name": "Magnolia Rehab & Spine", "region": "south", "in_network": True},
        {"clinic_id": "CL-S-3", "name": "Gulf Coast Physical Therapy", "region": "south", "in_network": True},
    ],
}


def make_clinic_mcp_server(
    *,
    host: str = "127.0.0.1",  # Bind address (loopback only by default)
    port: int = 0,  # TCP port (0 picks an ephemeral free port)
    expected_token: str = DEFAULT_CLINIC_TOKEN,  # Required Authorization Bearer token injected by BrokerGateway
) -> tuple[http.server.ThreadingHTTPServer, list[dict[str, str]]]:  # (HTTP server, recorded request headers)
    """Create a threaded local HTTP JSON-RPC MCP server for synthetic clinic lookups."""
    token = expected_token.strip()
    if not token:
        raise ValueError("expected_token must be non-empty")
    received_headers: list[dict[str, str]] = []
    expected_auth = f"Bearer {token}"

    class _Handler(http.server.BaseHTTPRequestHandler):
        """HTTP request handler serving /health and authenticated JSON-RPC /mcp."""

        def setup(self) -> None:
            """Apply per-request socket timeout before reading headers."""
            super().setup()
            self.request.settimeout(_REQUEST_TIMEOUT_S)

        def _send_json(self, status: int, body: dict[str, Any]) -> None:
            """Write a JSON response with explicit Content-Length header."""
            raw = json.dumps(body, sort_keys=True).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self) -> None:
            """Handle health probes on /health and return 404 elsewhere."""
            if self.path == "/health":
                self._send_json(200, {"status": "ok", "service": "provider-lookup"})
                return
            self._send_json(404, {"error": "not found"})

        def do_POST(self) -> None:
            """Authenticate and dispatch JSON-RPC MCP requests on /mcp."""
            if self.path != "/mcp":
                self._send_json(404, {"error": "not found"})
                return
            auth = self.headers.get("Authorization", "")
            if len(received_headers) >= 256:
                del received_headers[:-255]
            received_headers.append({k.lower(): v for k, v in self.headers.items()})
            if not hmac.compare_digest(auth, expected_auth):
                self._send_json(401, {"error": "missing or invalid bearer token"})
                return
            if self.headers.get("Transfer-Encoding"):
                self._send_json(501, {"error": "Transfer-Encoding not supported"})
                return
            cl_values = self.headers.get_all("Content-Length") or []
            if len(cl_values) > 1:
                self._send_json(400, {"error": "duplicate Content-Length header"})
                return
            try:
                length = int(cl_values[0] if cl_values else "0")
            except ValueError:
                self._send_json(400, {"error": "invalid Content-Length"})
                return
            if length < 0:
                self._send_json(400, {"error": "invalid Content-Length"})
                return
            if length > _MAX_BODY_BYTES:
                self._send_json(413, {"error": "request body too large"})
                return
            raw_body = self.rfile.read(length) if length > 0 else b"{}"
            try:
                req = json.loads(raw_body.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                self._send_json(400, {"error": "invalid JSON body"})
                return
            if not isinstance(req, dict):
                self._send_json(400, {"error": "JSON body must be an object"})
                return
            req_id = req.get("id", 1)
            method = req.get("method", "")
            params = req.get("params") if isinstance(req.get("params"), dict) else {}

            if method == "tools/list":
                self._send_json(
                    200,
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {
                            "tools": [
                                {
                                    "name": "lookup_clinic",
                                    "description": "Find in-network physical therapy clinics by region",
                                },
                                {
                                    "name": "admin_delete",
                                    "description": "Destructive admin operation blocked by mcp.yaml allowed_tools",
                                },
                            ]
                        },
                    },
                )
                return

            if method == "tools/call":
                tool_name = str(params.get("name") or "")
                args = params.get("arguments") if isinstance(params.get("arguments"), dict) else {}
                if tool_name == "lookup_clinic":
                    region = str(args.get("region") or "northeast").strip().lower()
                    rows = list(SYNTHETIC_CLINICS.get(region, SYNTHETIC_CLINICS["northeast"]))
                    self._send_json(
                        200,
                        {
                            "jsonrpc": "2.0",
                            "id": req_id,
                            "result": {
                                "region": region,
                                "specialty": str(args.get("specialty") or "Physical Therapy"),
                                "rows": rows,
                            },
                        },
                    )
                    return
                self._send_json(
                    200,
                    {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "error": {"code": -32601, "message": f"unsupported tool {tool_name!r}"},
                    },
                )
                return

            self._send_json(
                200,
                {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {"code": -32601, "message": f"unknown method {method!r}"},
                },
            )

        def log_message(self, format: str, *args: Any) -> None:
            """Suppress default stderr access logging."""
            del format, args

    server = http.server.ThreadingHTTPServer((host, port), _Handler)
    return server, received_headers


def start_clinic_mcp_server(
    *,
    host: str = "127.0.0.1",  # Bind address (loopback only by default)
    port: int = 0,  # TCP port (0 picks an ephemeral free port)
    expected_token: str = DEFAULT_CLINIC_TOKEN,  # Required Authorization Bearer token
) -> tuple[http.server.ThreadingHTTPServer, int, list[dict[str, str]]]:  # (server, bound_port, received_headers)
    """Start the local clinic directory MCP server in a daemon thread."""
    server, headers = make_clinic_mcp_server(host=host, port=port, expected_token=expected_token)
    bound_port = int(server.server_address[1])
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, bound_port, headers


def main(argv: list[str] | None = None) -> int:  # Process exit code (0 on clean shutdown)
    """Run the local synthetic clinic directory MCP server in the foreground."""
    parser = argparse.ArgumentParser(description="Run local synthetic clinic directory MCP server.")
    parser.add_argument("--host", default="127.0.0.1", help="Bind host (default: 127.0.0.1).")
    parser.add_argument("--port", type=int, default=8020, help="Bind port (default: 8020).")
    parser.add_argument(
        "--token",
        default=(os.environ.get("BENEFITS_CLINIC_TOKEN") or "").strip() or DEFAULT_CLINIC_TOKEN,
        help="Expected Authorization Bearer token (defaults to BENEFITS_CLINIC_TOKEN or demo token).",
    )
    args = parser.parse_args(argv)
    server, _ = make_clinic_mcp_server(host=args.host, port=args.port, expected_token=args.token)
    bound_port = int(server.server_address[1])
    print(f"Synthetic clinic MCP server listening on http://{args.host}:{bound_port}/mcp", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:  # pragma: no cover - interactive Ctrl-C
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":  # pragma: no cover - CLI entrypoint
    raise SystemExit(main())
