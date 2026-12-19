"""Thin ``/tools/bin/mcp-call`` CLI helper for bash-first agents inside sandboxes.

``stage_tools_bin()`` writes a standalone, zero-dependency Python executable
``mcp-call`` into ``<run>/tools_bin/mcp-call`` (mode ``0o555``), which sandboxes
mount read-only at ``/tools/bin``. Inside a sandbox, an agent runs the helper
directly from the shell.

```bash
mcp-call list
mcp-call github-readonly list_commits --arg since=2026-12-01 | jq '.[].sha'
mcp-call github-readonly list_commits --json '{"since": "2026-12-01"}'
```

``mcp-call`` connects strictly to ``PROVRUN_BROKER_SOCKET`` (Unix domain socket
``/run/mahacata/broker.sock``) or ``PROVRUN_BROKER_URL`` (loopback or internal
broker relay) using ``PROVRUN_BROKER_TOKEN`` (or ``PROVRUN_BROKER_TOKEN_FILE``)
and ``PROVRUN_EXECUTION_ID``.
"""

from __future__ import annotations

import http.client
import json
import math
import os
import socket
import sys
import urllib.parse
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from .errors import ProvrunError

__all__ = [
    "MCP_CALL_BIN_NAME",
    "RELAY_EXEC_BIN_NAME",
    "broker_http_request",
    "mcp_call_main",
    "parse_cli_arguments",
    "render_mcp_call_script",
    "render_relay_exec_script",
    "stage_tools_bin",
]

MCP_CALL_BIN_NAME: str = "mcp-call"
RELAY_EXEC_BIN_NAME: str = "provrun-relay-exec"


class _UnixHTTPConnection(http.client.HTTPConnection):
    """HTTP/1.1 client connection speaking directly over a Unix domain socket."""

    def __init__(self, socket_path: str, timeout: float = 30.0) -> None:
        super().__init__("localhost", timeout=timeout)
        self._socket_path = socket_path

    def connect(self) -> None:
        """Open the AF_UNIX stream socket to the host Broker Gateway."""
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(self.timeout)
        sock.connect(self._socket_path)
        self.sock = sock


def _reject_json_constant(token: str) -> Any:
    """Reject non-RFC8259 JSON constants such as NaN or Infinity during --arg parsing."""
    raise ValueError(f"non-standard JSON constant {token!r}")


def _parse_finite_float(token: str) -> float:
    """Parse a JSON float token and reject finite-range overflow such as 1e1000."""
    val = float(token)
    if not math.isfinite(val):
        raise ValueError(f"non-finite JSON float {token!r}")
    return val


def parse_cli_arguments(
    pairs: Sequence[str],  # Repeated key=value strings from --arg options
    json_payload: str | None = None,  # Optional JSON object string from --json
) -> dict[str, Any]:  # Merged argument dictionary for MCP tools/call
    """Parse ``--json`` and ``--arg key=value`` CLI parameters into a JSON object."""
    args: dict[str, Any] = {}
    if json_payload is not None:
        try:
            loaded = json.loads(json_payload, parse_constant=_reject_json_constant, parse_float=_parse_finite_float)
        except ValueError as exc:
            raise ProvrunError(f"--json must be valid JSON: {exc}") from None
        if not isinstance(loaded, dict):
            raise ProvrunError("--json must decode to a JSON object")
        args.update(loaded)
    for item in pairs:
        key, sep, raw_val = item.partition("=")
        if not sep or not key.strip():
            raise ProvrunError(f"--arg must have form key=value, got {item!r}")
        k = key.strip()
        try:
            val: Any = json.loads(raw_val, parse_constant=_reject_json_constant, parse_float=_parse_finite_float)
        except ValueError:
            val = raw_val
        args[k] = val
    return args


def _read_broker_token(env: Mapping[str, str]) -> str:
    """Resolve the per-run bearer token from PROVRUN_BROKER_TOKEN or PROVRUN_BROKER_TOKEN_FILE."""
    tok = env.get("PROVRUN_BROKER_TOKEN", "").strip()
    if tok:
        return tok
    tok_file = env.get("PROVRUN_BROKER_TOKEN_FILE", "").strip()
    if tok_file:
        try:
            tok = Path(tok_file).read_text(encoding="utf-8").strip()
        except OSError as exc:
            raise ProvrunError(f"cannot read PROVRUN_BROKER_TOKEN_FILE: {exc}") from None
    if not tok:
        raise ProvrunError("PROVRUN_BROKER_TOKEN is required")
    return tok


def broker_http_request(
    method: str,  # HTTP method ("GET" or "POST")
    path: str,  # Request path such as "/api/v1/broker/<exec_id>/tools"
    *,
    token: str,  # Per-run Broker Gateway bearer token
    socket_path: str | Path | None = None,  # Unix domain socket path for host Broker Gateway
    broker_url: str | None = None,  # Optional HTTP/HTTPS Broker Gateway URL when not using UDS
    body: dict[str, Any] | None = None,  # Optional JSON request payload
    server_header: str | None = None,  # Optional X-Mahacata-Mcp-Server routing header
    timeout: float = 30.0,  # Socket timeout in seconds
) -> tuple[int, dict[str, Any]]:  # (HTTP status code, decoded JSON object)
    """Send one authenticated HTTP request to the Broker Gateway over UDS or TCP."""
    clean_token = token.strip() if isinstance(token, str) else ""
    if not clean_token:
        raise ProvrunError("PROVRUN_BROKER_TOKEN is required")
    if any(ch in clean_token for ch in ("\r", "\n", "\x00")):
        raise ProvrunError("broker token contains forbidden control characters")
    if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or not math.isfinite(timeout) or timeout <= 0:
        raise ProvrunError(f"broker timeout must be a positive finite number, got {timeout!r}")

    headers: dict[str, str] = {"Authorization": f"Bearer {clean_token}", "Accept": "application/json"}
    if server_header:
        if any(ch in server_header for ch in ("\r", "\n", "\x00")):
            raise ProvrunError("server header contains forbidden control characters")
        headers["X-Mahacata-Mcp-Server"] = server_header
    raw_body: bytes | None = None
    if body is not None:
        try:
            raw_body = json.dumps(body, allow_nan=False).encode("utf-8")
        except (ValueError, TypeError) as exc:
            raise ProvrunError(f"request body must be valid finite JSON: {exc}") from None
        headers["Content-Type"] = "application/json"

    if isinstance(socket_path, Path) and not socket_path.parts:
        raise ProvrunError("PROVRUN_BROKER_SOCKET cannot be empty")
    sock_str = str(socket_path).strip() if socket_path is not None else ""
    url_str = broker_url.strip() if isinstance(broker_url, str) else ""
    if sock_str and url_str:
        raise ProvrunError("specify either socket_path or broker_url, not both")
    conn: http.client.HTTPConnection
    req_path = path
    if sock_str:
        conn = _UnixHTTPConnection(sock_str, timeout=float(timeout))
    elif url_str:
        try:
            parsed = urllib.parse.urlsplit(url_str)
            parsed_port = parsed.port
        except ValueError as exc:
            raise ProvrunError(f"invalid PROVRUN_BROKER_URL: {exc}") from None
        if parsed.scheme not in ("http", "https") or not parsed.hostname:
            raise ProvrunError("PROVRUN_BROKER_URL must be an http:// or https:// URL")
        if parsed_port is not None and parsed_port == 0:
            raise ProvrunError("invalid PROVRUN_BROKER_URL: port must be between 1 and 65535")
        port = parsed_port if parsed_port is not None else (443 if parsed.scheme == "https" else 80)
        if parsed.scheme == "https":
            conn = http.client.HTTPSConnection(parsed.hostname, port, timeout=float(timeout))
        else:
            conn = http.client.HTTPConnection(parsed.hostname, port, timeout=float(timeout))
        base_path = parsed.path.rstrip("/")
        req_path = f"{base_path}{path}" if base_path else path
    else:
        raise ProvrunError("PROVRUN_BROKER_SOCKET or PROVRUN_BROKER_URL is required")

    try:
        conn.request(method, req_path, body=raw_body, headers=headers)
        resp = conn.getresponse()
        data = resp.read()
        status = resp.status
    except (OSError, http.client.HTTPException) as exc:
        raise ProvrunError(f"broker transport error: {exc}") from None
    finally:
        conn.close()
    try:
        parsed_resp = (
            json.loads(data.decode("utf-8"), parse_constant=_reject_json_constant, parse_float=_parse_finite_float)
            if data
            else {}
        )
    except (UnicodeDecodeError, ValueError):
        raise ProvrunError(f"broker returned non-JSON response (HTTP {status})") from None
    if not isinstance(parsed_resp, dict):
        raise ProvrunError(f"broker returned unexpected JSON response (HTTP {status})")
    return status, parsed_resp


def _broker_request(
    method: str,
    path: str,
    *,
    env: Mapping[str, str],
    body: dict[str, Any] | None = None,
    server_header: str | None = None,
    timeout: float = 30.0,
) -> tuple[int, dict[str, Any]]:
    """Send one authenticated HTTP request to the Broker Gateway over UDS or TCP."""
    token = _read_broker_token(env)
    sock_path = env.get("PROVRUN_BROKER_SOCKET", "").strip() or None
    broker_url = env.get("PROVRUN_BROKER_URL", "").strip() or None
    return broker_http_request(
        method,
        path,
        token=token,
        socket_path=sock_path,
        broker_url=broker_url,
        body=body,
        server_header=server_header,
        timeout=timeout,
    )


def mcp_call_main(
    argv: Sequence[str],  # CLI arguments excluding program name
    *,
    env: Mapping[str, str] | None = None,  # Optional environment mapping; defaults to os.environ
    stdout: Any = None,  # Optional text stream for JSON output; defaults to sys.stdout
    stderr: Any = None,  # Optional text stream for error output; defaults to sys.stderr
) -> int:  # Process exit code (0 on success, 1 on CLI or broker error)
    """Run the ``mcp-call`` CLI command and print JSON results to stdout."""
    eff_env = os.environ if env is None else env
    out = sys.stdout if stdout is None else stdout
    err = sys.stderr if stderr is None else stderr
    exec_id = eff_env.get("PROVRUN_EXECUTION_ID", "").strip()
    if not exec_id:
        err.write("error: PROVRUN_EXECUTION_ID is required\n")
        return 1

    args = list(argv)
    if not args or args[0] in ("-h", "--help"):
        out.write("usage: mcp-call list [--server NAME] | mcp-call <server> <tool> [--arg k=v ...] [--json '{...}']\n")
        return 0

    try:
        if args[0] in ("list", "--list"):
            server_filter: str | None = None
            idx = 1
            while idx < len(args):
                if args[idx] == "--server" and idx + 1 < len(args):
                    server_filter = args[idx + 1]
                    idx += 2
                else:
                    raise ProvrunError(f"unexpected argument for list: {args[idx]!r}")
            query = f"?server={urllib.parse.quote(server_filter, safe='')}" if server_filter else ""
            quoted_exec = urllib.parse.quote(exec_id, safe="")
            status, payload = _broker_request("GET", f"/api/v1/broker/{quoted_exec}/tools{query}", env=eff_env)
            if status != 200:
                raise ProvrunError(str(payload.get("error") or f"HTTP {status}"))
            out.write(json.dumps(payload, indent=2) + "\n")
            return 0

        if len(args) < 2:
            raise ProvrunError("expected: mcp-call <server> <tool> [--arg k=v ...] [--json '{...}']")
        server_name, tool_name = args[0], args[1]
        kv_pairs: list[str] = []
        json_raw: str | None = None
        idx = 2
        while idx < len(args):
            tok = args[idx]
            if tok == "--arg" and idx + 1 < len(args):
                kv_pairs.append(args[idx + 1])
                idx += 2
            elif tok == "--json" and idx + 1 < len(args):
                json_raw = args[idx + 1]
                idx += 2
            else:
                raise ProvrunError(f"unexpected argument: {tok!r}")
        tool_args = parse_cli_arguments(kv_pairs, json_raw)
        rpc_req = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": tool_name, "arguments": tool_args, "_meta": {"server": server_name}},
        }
        quoted_exec = urllib.parse.quote(exec_id, safe="")
        status, payload = _broker_request(
            "POST",
            f"/api/v1/broker/{quoted_exec}/mcp",
            env=eff_env,
            body=rpc_req,
            server_header=server_name,
        )
        if status != 200 or "error" in payload:
            rpc_err = payload.get("error")
            msg = rpc_err.get("message") if isinstance(rpc_err, dict) else str(rpc_err or f"HTTP {status}")
            raise ProvrunError(str(msg))
        out.write(json.dumps(payload.get("result", {}), indent=2) + "\n")
        return 0
    except ProvrunError as exc:
        err.write(f"error: {exc}\n")
        return 1


_STANDALONE_SCRIPT = '''#!/usr/bin/env python3
"""Standalone sandbox CLI helper calling the MahaCata Broker Gateway."""
import http.client
import json
import math
import os
import socket
import sys
import urllib.parse


class _UnixHTTP(http.client.HTTPConnection):
    def __init__(self, path, timeout=30.0):
        super().__init__("localhost", timeout=timeout)
        self._path = path

    def connect(self):
        s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        s.settimeout(self.timeout)
        s.connect(self._path)
        self.sock = s


def _token():
    t = os.environ.get("PROVRUN_BROKER_TOKEN", "").strip()
    if t:
        return t
    tf = os.environ.get("PROVRUN_BROKER_TOKEN_FILE", "").strip()
    if tf:
        try:
            with open(tf, encoding="utf-8") as fh:
                t = fh.read().strip()
        except OSError as exc:
            raise RuntimeError(f"cannot read PROVRUN_BROKER_TOKEN_FILE: {exc}") from None
    if not t:
        raise RuntimeError("PROVRUN_BROKER_TOKEN is required")
    return t


def _no_const(tok):
    raise ValueError(tok)


def _finite_float(tok):
    v = float(tok)
    if not math.isfinite(v):
        raise ValueError(tok)
    return v


def _parse_args(pairs, json_raw):
    args = {}
    if json_raw is not None:
        try:
            loaded = json.loads(json_raw, parse_constant=_no_const, parse_float=_finite_float)
        except ValueError as exc:
            raise RuntimeError(f"--json must be valid JSON: {exc}") from None
        if not isinstance(loaded, dict):
            raise RuntimeError("--json must decode to a JSON object")
        args.update(loaded)
    for item in pairs:
        k, sep, v = item.partition("=")
        if not sep or not k.strip():
            raise RuntimeError(f"--arg must have form key=value, got {item!r}")
        try:
            args[k.strip()] = json.loads(v, parse_constant=_no_const, parse_float=_finite_float)
        except ValueError:
            args[k.strip()] = v
    return args


def _req(method, path, body=None, server=None):
    headers = {"Authorization": "Bearer " + _token(), "Accept": "application/json"}
    if server:
        headers["X-Mahacata-Mcp-Server"] = server
    raw = None
    if body is not None:
        try:
            raw = json.dumps(body, allow_nan=False).encode("utf-8")
        except (ValueError, TypeError) as exc:
            raise RuntimeError(f"request body must be valid finite JSON: {exc}") from None
        headers["Content-Type"] = "application/json"
    sock = os.environ.get("PROVRUN_BROKER_SOCKET", "").strip()
    url = os.environ.get("PROVRUN_BROKER_URL", "").strip()
    req_path = path
    if sock:
        conn = _UnixHTTP(sock)
    elif url:
        try:
            u = urllib.parse.urlsplit(url)
            u_port = u.port
        except ValueError as exc:
            raise RuntimeError(f"invalid PROVRUN_BROKER_URL: {exc}") from None
        if u.scheme not in ("http", "https") or not u.hostname:
            raise RuntimeError("PROVRUN_BROKER_URL must be an http:// or https:// URL")
        if u_port is not None and u_port == 0:
            raise RuntimeError("invalid PROVRUN_BROKER_URL: port must be between 1 and 65535")
        port = u_port if u_port is not None else (443 if u.scheme == "https" else 80)
        cls = http.client.HTTPSConnection if u.scheme == "https" else http.client.HTTPConnection
        conn = cls(u.hostname, port, timeout=30.0)
        base = u.path.rstrip("/")
        req_path = (base + path) if base else path
    else:
        raise RuntimeError("PROVRUN_BROKER_SOCKET or PROVRUN_BROKER_URL is required")
    try:
        conn.request(method, req_path, body=raw, headers=headers)
        r = conn.getresponse()
        data = r.read()
        status = r.status
    except (OSError, http.client.HTTPException) as exc:
        raise RuntimeError(f"broker transport error: {exc}") from None
    finally:
        conn.close()
    try:
        parsed = json.loads(data.decode("utf-8")) if data else {}
    except (UnicodeDecodeError, ValueError):
        raise RuntimeError(f"broker returned non-JSON response (HTTP {status})") from None
    if not isinstance(parsed, dict):
        raise RuntimeError(f"broker returned unexpected JSON response (HTTP {status})")
    return status, parsed


def main(argv):
    exec_id = os.environ.get("PROVRUN_EXECUTION_ID", "").strip()
    if not exec_id:
        sys.stderr.write("error: PROVRUN_EXECUTION_ID is required\\n")
        return 1
    if not argv or argv[0] in ("-h", "--help"):
        sys.stdout.write(
            "usage: mcp-call list [--server NAME] | "
            "mcp-call <server> <tool> [--arg k=v ...] [--json \\"{...}\\"]\\n"
        )
        return 0
    quoted_exec = urllib.parse.quote(exec_id, safe="")
    try:
        if argv[0] in ("list", "--list"):
            srv = None
            i = 1
            while i < len(argv):
                if argv[i] == "--server" and i + 1 < len(argv):
                    srv = argv[i + 1]
                    i += 2
                else:
                    raise RuntimeError(f"unexpected argument for list: {argv[i]!r}")
            q = ("?server=" + urllib.parse.quote(srv, safe="")) if srv else ""
            st, data = _req("GET", f"/api/v1/broker/{quoted_exec}/tools{q}")
            if st != 200:
                raise RuntimeError(data.get("error") or f"HTTP {st}")
            sys.stdout.write(json.dumps(data, indent=2) + "\\n")
            return 0
        if len(argv) < 2:
            raise RuntimeError("expected: mcp-call <server> <tool> [--arg k=v ...] [--json \\"{...}\\"]")
        srv, tool = argv[0], argv[1]
        pairs = []
        json_raw = None
        i = 2
        while i < len(argv):
            if argv[i] == "--json" and i + 1 < len(argv):
                json_raw = argv[i + 1]
                i += 2
            elif argv[i] == "--arg" and i + 1 < len(argv):
                pairs.append(argv[i + 1])
                i += 2
            else:
                raise RuntimeError(f"unexpected argument: {argv[i]!r}")
        args = _parse_args(pairs, json_raw)
        rpc = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": tool, "arguments": args, "_meta": {"server": srv}},
        }
        st, data = _req("POST", f"/api/v1/broker/{quoted_exec}/mcp", body=rpc, server=srv)
        if st != 200 or "error" in data:
            err = data.get("error")
            raise RuntimeError(err.get("message") if isinstance(err, dict) else (err or f"HTTP {st}"))
        sys.stdout.write(json.dumps(data.get("result", {}), indent=2) + "\\n")
        return 0
    except Exception as exc:
        sys.stderr.write(f"error: {exc}\\n")
        return 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
'''


_RELAY_EXEC_SCRIPT = '''#!/usr/bin/env python3
"""Standalone sandbox relay and broker-token env wrapper (/tools/bin/provrun-relay-exec)."""
import contextlib
import math
import os
import selectors
import signal
import socket
import socketserver
import stat
import subprocess
import sys
import threading
import time
import urllib.parse

_MAX_TOKEN_BYTES = 65_536


def _read_token_file(path):
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    try:
        fd = os.open(path, flags)
    except OSError as exc:
        raise RuntimeError(f"cannot open broker token file: {exc}") from None
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise RuntimeError("broker token file must be a regular file")
        if st.st_nlink != 1:
            raise RuntimeError("broker token file must not be hardlinked")
        if st.st_size > _MAX_TOKEN_BYTES:
            raise RuntimeError("broker token file exceeds maximum allowed size")
        chunks = []
        total = 0
        while True:
            chunk = os.read(fd, 4096)
            if not chunk:
                break
            total += len(chunk)
            if total > _MAX_TOKEN_BYTES:
                raise RuntimeError("broker token file exceeds maximum allowed size")
            chunks.append(chunk)
    finally:
        os.close(fd)
    tok = b"".join(chunks).decode("utf-8").strip()
    if not tok:
        raise RuntimeError("broker token file is empty")
    if any(ord(ch) <= 32 or ord(ch) == 127 for ch in tok):
        raise RuntimeError("broker token contains forbidden control characters")
    return tok


def _parse_idle_timeout(raw):
    if raw is None or not str(raw).strip():
        return 300.0
    try:
        val = float(raw)
    except (TypeError, ValueError):
        raise RuntimeError(f"invalid relay idle timeout: {raw!r}") from None
    if not math.isfinite(val) or val <= 0:
        raise RuntimeError(f"invalid relay idle timeout: {raw!r}")
    return val


def _parse_host_port(spec):
    spec = spec.strip()
    if spec.startswith("["):
        end = spec.find("]")
        if end < 0 or end + 2 > len(spec) or spec[end + 1] != ":":
            raise RuntimeError(f"invalid --sidecar-listen address: {spec!r}")
        host = spec[1:end]
        port_str = spec[end + 2 :]
    else:
        if ":" not in spec:
            raise RuntimeError(f"invalid --sidecar-listen address: {spec!r}")
        host, port_str = spec.rsplit(":", 1)
    port = int(port_str)
    if port < 0 or port > 65535:
        raise RuntimeError(f"invalid listen port: {port}")
    return host, port


class _RelayServer(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, server_address, RequestHandlerClass, max_connections=32):
        self._conn_sem = threading.BoundedSemaphore(max_connections)
        super().__init__(server_address, RequestHandlerClass)

    def process_request(self, request, client_address):
        if not self._conn_sem.acquire(blocking=False):
            self.shutdown_request(request)
            return
        try:
            super().process_request(request, client_address)
        except BaseException:
            self._conn_sem.release()
            raise

    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            self._conn_sem.release()

    def handle_error(self, request, client_address):
        pass


def _start_relay(unix_socket, host, port, idle_timeout):
    if os.path.islink(unix_socket):
        raise RuntimeError(f"relay unix socket must not be a symlink: {unix_socket}")
    stop_ev = threading.Event()

    class _Handler(socketserver.BaseRequestHandler):
        def handle(self):
            if os.path.islink(unix_socket):
                return
            upstream = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            upstream.settimeout(min(5.0, idle_timeout))
            try:
                upstream.connect(unix_socket)
            except OSError:
                upstream.close()
                return
            client = self.request
            client.setblocking(False)
            upstream.setblocking(False)
            sel = selectors.DefaultSelector()
            sel.register(client, selectors.EVENT_READ, data="client")
            sel.register(upstream, selectors.EVENT_READ, data="upstream")
            last_activity = time.monotonic()
            try:
                while not stop_ev.is_set():
                    remaining = idle_timeout - (time.monotonic() - last_activity)
                    if remaining <= 0:
                        break
                    events = sel.select(timeout=min(0.2, remaining))
                    if not events:
                        continue
                    done = False
                    for key, _ in events:
                        src = key.fileobj
                        dst = upstream if key.data == "client" else client
                        try:
                            data = src.recv(65_536)
                        except (BlockingIOError, InterruptedError):
                            continue
                        except OSError:
                            done = True
                            break
                        if not data:
                            with contextlib.suppress(OSError):
                                dst.shutdown(socket.SHUT_WR)
                            sel.unregister(src)
                            if key.data == "upstream" or not sel.get_map():
                                done = True
                                break
                            continue
                        last_activity = time.monotonic()
                        try:
                            dst.settimeout(min(5.0, idle_timeout))
                            dst.sendall(data)
                            dst.setblocking(False)
                        except OSError:
                            done = True
                            break
                    if done:
                        break
            finally:
                sel.close()
                upstream.close()

    server = _RelayServer((host, port), _Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    def _stop():
        stop_ev.set()
        with contextlib.suppress(Exception):
            server.shutdown()
        with contextlib.suppress(Exception):
            server.server_close()
        thread.join(timeout=5.0)

    bound_host, bound_port = server.server_address[:2]
    return bound_host, int(bound_port), _stop


def _prepare_child_env(base_env, broker_url, token):
    child_env = dict(base_env)
    child_env.pop("PROVRUN_RELAY_IDLE_TIMEOUT", None)
    exec_id = child_env.get("PROVRUN_EXECUTION_ID", "").strip()
    if broker_url:
        clean_url = broker_url.rstrip("/")
        child_env["PROVRUN_BROKER_URL"] = clean_url
        child_env.pop("PROVRUN_BROKER_SOCKET", None)
        if exec_id:
            q_eid = urllib.parse.quote(exec_id, safe="")
            child_env["ANTHROPIC_BASE_URL"] = f"{clean_url}/api/v1/broker/{q_eid}/llm/anthropic"
            child_env["OPENAI_BASE_URL"] = f"{clean_url}/api/v1/broker/{q_eid}/llm/openai/v1"
            child_env["OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"] = f"{clean_url}/api/v1/broker/{q_eid}/otel/v1/traces"
            child_env["OTEL_EXPORTER_OTLP_TRACES_PROTOCOL"] = "http/json"
    if token:
        child_env["PROVRUN_BROKER_TOKEN"] = token
        child_env["ANTHROPIC_API_KEY"] = token
        child_env["OPENAI_API_KEY"] = token
        if broker_url and exec_id:
            child_env["OTEL_EXPORTER_OTLP_TRACES_HEADERS"] = (
                f"Authorization=Bearer%20{urllib.parse.quote(token, safe='')}"
            )
    return child_env


def _run_sidecar(argv):
    listen_spec = None
    sock_path = os.environ.get("PROVRUN_BROKER_SOCKET", "/run/mahacata/broker.sock")
    idle_timeout = _parse_idle_timeout(os.environ.get("PROVRUN_RELAY_IDLE_TIMEOUT", "300.0"))
    i = 0
    while i < len(argv):
        arg = argv[i]
        if arg == "--sidecar-listen" and i + 1 < len(argv):
            listen_spec = argv[i + 1]
            i += 2
        elif arg == "--socket" and i + 1 < len(argv):
            sock_path = argv[i + 1]
            i += 2
        elif arg == "--idle-timeout" and i + 1 < len(argv):
            idle_timeout = _parse_idle_timeout(argv[i + 1])
            i += 2
        else:
            raise RuntimeError(f"unexpected sidecar argument: {arg!r}")
    if not listen_spec:
        raise RuntimeError("--sidecar-listen HOST:PORT is required")
    host, port = _parse_host_port(listen_spec)
    stop_flag = [False]

    def _handle_sig(_signum, _frame):
        stop_flag[0] = True

    signal.signal(signal.SIGTERM, _handle_sig)
    signal.signal(signal.SIGINT, _handle_sig)
    bound_host, bound_port, stop_fn = _start_relay(sock_path, host, port, idle_timeout)
    try:
        if stop_flag[0]:
            return 0
        sys.stdout.write(f"READY {bound_host}:{bound_port}\\n")
        sys.stdout.flush()
        while not stop_flag[0]:
            time.sleep(0.2)
    finally:
        stop_fn()
    return 0


def main(argv):
    if argv and argv[0] == "--sidecar-listen":
        try:
            return _run_sidecar(argv)
        except Exception as exc:
            sys.stderr.write(f"provrun-relay-exec error: {exc}\\n")
            return 1

    args = list(argv)
    env_only = False
    if args and args[0] == "--env-only":
        env_only = True
        args = args[1:]
    cmd = args[1:] if args and args[0] == "--" else args
    if not cmd:
        sys.stderr.write("usage: provrun-relay-exec [--env-only] [--] <command> [args...]\\n")
        return 2

    try:
        tok_file = os.environ.get("PROVRUN_BROKER_TOKEN_FILE", "").strip()
        if tok_file:
            token = _read_token_file(tok_file)
        else:
            token = os.environ.get("PROVRUN_BROKER_TOKEN", "").strip()
            if token and any(ord(ch) <= 32 or ord(ch) == 127 for ch in token):
                raise RuntimeError("broker token contains forbidden control characters")
        existing_url = os.environ.get("PROVRUN_BROKER_URL", "").strip()
        sock_path = os.environ.get("PROVRUN_BROKER_SOCKET", "").strip()

        if env_only or existing_url or not sock_path:
            child_env = _prepare_child_env(os.environ, existing_url, token)
            os.execvpe(cmd[0], cmd, child_env)

        idle_timeout = _parse_idle_timeout(os.environ.get("PROVRUN_RELAY_IDLE_TIMEOUT", "300.0"))
        pending_sigs = []

        def _record_sig(signum, _frame):
            pending_sigs.append(signum)

        signal.signal(signal.SIGTERM, _record_sig)
        signal.signal(signal.SIGINT, _record_sig)
        _, bound_port, stop_fn = _start_relay(sock_path, "127.0.0.1", 0, idle_timeout)
        child_env = _prepare_child_env(os.environ, f"http://127.0.0.1:{bound_port}", token)
        try:
            if pending_sigs:
                return 128 + pending_sigs[0]
            proc = subprocess.Popen(cmd, env=child_env)
            is_pid1 = os.getpid() == 1
            rc = None
            while rc is None:
                while pending_sigs:
                    sig = pending_sigs.pop(0)
                    with contextlib.suppress(OSError):
                        os.kill(proc.pid, sig)
                rc = proc.poll()
                if rc is not None:
                    break
                if is_pid1:
                    while True:
                        try:
                            pid, status = os.waitpid(-1, os.WNOHANG)
                        except ChildProcessError:
                            break
                        if pid <= 0:
                            break
                        if pid == proc.pid:
                            rc = os.waitstatus_to_exitcode(status)
                            proc.returncode = rc
                            break
                if rc is None:
                    time.sleep(0.05)
            return (128 + (-rc)) if rc < 0 else rc
        finally:
            stop_fn()
    except Exception as exc:
        sys.stderr.write(f"provrun-relay-exec error: {exc}\\n")
        return 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
'''


def render_mcp_call_script(
    python_shebang: str = "#!/usr/bin/env python3",  # Shebang line for the executable script
) -> str:  # Complete standalone Python script text for /tools/bin/mcp-call
    """Return the standalone stdlib-only ``mcp-call`` executable script source."""
    return _STANDALONE_SCRIPT.replace("#!/usr/bin/env python3", python_shebang, 1)


def render_relay_exec_script(
    python_shebang: str = "#!/usr/bin/env python3",  # Shebang line for the executable script
) -> str:  # Complete standalone Python script text for /tools/bin/provrun-relay-exec
    """Return the standalone stdlib-only ``provrun-relay-exec`` executable script source."""
    return _RELAY_EXEC_SCRIPT.replace("#!/usr/bin/env python3", python_shebang, 1)


def stage_tools_bin(
    dest_dir: Path,  # Host directory to populate read-only for /tools/bin mount
    *,
    python_executable: str | None = None,  # Optional explicit interpreter path for the shebang
) -> Path:  # Path to the frozen host tools_bin directory containing executable helpers
    """Write ``mcp-call`` and ``provrun-relay-exec`` into ``dest_dir`` (mode ``0o555``) and freeze ``dest_dir``."""
    if python_executable is not None and any(ch in python_executable for ch in ("\r", "\n", "\x00")):
        raise ProvrunError("python_executable must not contain CR, LF, or NUL characters")
    target = Path(dest_dir)
    if target.is_symlink():
        raise ProvrunError(f"tools_bin destination must not be a symlink: {target}")
    if target.exists():
        target.chmod(0o755)
    else:
        target.mkdir(parents=True, exist_ok=True)
    if python_executable:
        py_path = Path(python_executable)
        eff_py = str(py_path.resolve()) if py_path.exists() else python_executable
        shebang = f"#!{eff_py}"
    else:
        shebang = "#!/usr/bin/env python3"
    for bin_name, content in (
        (MCP_CALL_BIN_NAME, render_mcp_call_script(shebang)),
        (RELAY_EXEC_BIN_NAME, render_relay_exec_script(shebang)),
    ):
        script_path = target / bin_name
        if script_path.is_symlink():
            raise ProvrunError(f"{bin_name} destination must not be a symlink: {script_path}")
        if script_path.exists():
            script_path.chmod(0o644)
        script_path.write_text(content, encoding="utf-8")
        script_path.chmod(0o555)
    target.chmod(0o555)
    return target
