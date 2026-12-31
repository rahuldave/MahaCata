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

import hashlib
import http.client
import json
import math
import os
import re
import socket
import stat
import sys
import unicodedata
import urllib.parse
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from ._tools_scripts import _LLM_QUERY_SCRIPT, _PID1_WAIT_SCRIPT, _PROVRUN_TOOLS_PY, _TURN_EXEC_SCRIPT
from .errors import EXIT_CODE_PAUSED, ProvrunError

__all__ = [
    "DEFAULT_BROKER_MAX_RESPONSE_BYTES",
    "LLM_QUERY_BIN_NAME",
    "MCP_CALL_BIN_NAME",
    "PID1_WAIT_BIN_NAME",
    "RELAY_EXEC_BIN_NAME",
    "RESERVED_TOOL_SLUGS",
    "TURN_EXEC_BIN_NAME",
    "broker_http_request",
    "llm_query_main",
    "mcp_call_main",
    "parse_cli_arguments",
    "render_llm_query_script",
    "render_mcp_call_script",
    "render_pid1_wait_script",
    "render_provrun_tools_py",
    "render_relay_exec_script",
    "render_turn_exec_script",
    "stage_tools_bin",
    "stage_tools_root",
]

MCP_CALL_BIN_NAME: str = "mcp-call"
RELAY_EXEC_BIN_NAME: str = "provrun-relay-exec"
PID1_WAIT_BIN_NAME: str = "provrun-pid1-wait"
TURN_EXEC_BIN_NAME: str = "provrun-turn-exec"
LLM_QUERY_BIN_NAME: str = "llm-query"
DEFAULT_BROKER_MAX_RESPONSE_BYTES: int = 4 * 1024 * 1024
_DEFAULT_LLM_QUERY_TIMEOUT: float = 300.0
_TOOL_SLUG_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}\Z")
RESERVED_TOOL_SLUGS: frozenset[str] = frozenset(
    {
        "mcp-call",
        "llm-query",
        "provrun-relay-exec",
        "provrun-pid1-wait",
        "provrun-turn-exec",
        "bin",
        "py",
        "human",
        "agents",
        "index.json",
        "manifest.sha256.json",
    }
)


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


def _max_response_bytes_from_env(env: Mapping[str, str]) -> int:
    """Resolve bounded broker response cap from ``PROVRUN_BROKER_MAX_RESPONSE_BYTES``."""
    raw = env.get("PROVRUN_BROKER_MAX_RESPONSE_BYTES", "").strip()
    if not raw:
        return DEFAULT_BROKER_MAX_RESPONSE_BYTES
    try:
        val = int(raw)
    except ValueError:
        return DEFAULT_BROKER_MAX_RESPONSE_BYTES
    return val if val > 0 else DEFAULT_BROKER_MAX_RESPONSE_BYTES


def _safe_save_payload(raw_path: str, payload_bytes: bytes, *, env: Mapping[str, str]) -> dict[str, Any]:
    """Write ``payload_bytes`` inside ``PROVRUN_SCRATCH_DIR`` or ``PROVRUN_OUTPUT_DIR`` with O_NOFOLLOW."""
    scratch = Path(env.get("PROVRUN_SCRATCH_DIR", "/scratch") or "/scratch").resolve()
    output = Path(env.get("PROVRUN_OUTPUT_DIR", "/output") or "/output").resolve()
    cand = Path(raw_path)
    if any(part == ".." for part in cand.parts):
        raise ProvrunError(f"--save path must not contain '..': {raw_path!r}")
    if not cand.is_absolute():
        root = scratch
        rel_parts = [p for p in cand.parts if p not in ("", ".")]
    else:
        root = None  # type: ignore[assignment]
        rel_parts = []
        for allowed_root in (scratch, output):
            try:
                rel = cand.relative_to(allowed_root)
            except ValueError:
                continue
            root = allowed_root
            rel_parts = [p for p in rel.parts if p not in ("", ".")]
            break
        if root is None:
            raise ProvrunError(f"--save path must stay inside {scratch} or {output}: {raw_path!r}")
    if not rel_parts:
        raise ProvrunError(f"--save path must name a file: {raw_path!r}")
    dir_flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)
    try:
        root.mkdir(parents=True, exist_ok=True)
        cur_fd = os.open(str(root), dir_flags)
    except OSError as exc:
        raise ProvrunError(f"cannot open save root safely: {exc}") from None
    try:
        for seg in rel_parts[:-1]:
            if seg in (".", "..") or "/" in seg or "\\" in seg or "\x00" in seg:  # pragma: no cover
                raise ProvrunError(f"unsafe --save directory segment: {seg!r}")
            try:
                nxt_fd = os.open(seg, dir_flags, dir_fd=cur_fd)
            except FileNotFoundError:
                try:
                    os.mkdir(seg, 0o755, dir_fd=cur_fd)
                except FileExistsError:
                    pass
                nxt_fd = os.open(seg, dir_flags, dir_fd=cur_fd)
            except OSError as exc:
                raise ProvrunError(f"cannot traverse --save directory {seg!r} safely: {exc}") from None
            os.close(cur_fd)
            cur_fd = nxt_fd
        leaf = rel_parts[-1]
        if leaf in (".", "..") or "/" in leaf or "\\" in leaf or "\x00" in leaf:  # pragma: no cover
            raise ProvrunError(f"unsafe --save filename: {leaf!r}")
        file_flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
        try:
            file_fd = os.open(leaf, file_flags, 0o644, dir_fd=cur_fd)
        except OSError as exc:
            raise ProvrunError(f"cannot create --save file {raw_path!r} safely: {exc}") from None
        try:
            st = os.fstat(file_fd)
            if not stat.S_ISREG(st.st_mode):  # pragma: no cover - O_CREAT|O_EXCL regular file
                raise ProvrunError(f"--save target is not a regular file: {raw_path!r}")
            view = memoryview(payload_bytes)
            written = 0
            while written < len(view):
                n = os.write(file_fd, view[written:])
                if n <= 0:  # pragma: no cover - defensive short-write guard
                    raise OSError("short write")
                written += n
        finally:
            os.close(file_fd)
    finally:
        os.close(cur_fd)
    return {
        "saved_to": str(root.joinpath(*rel_parts)),
        "bytes": len(payload_bytes),
        "sha256": hashlib.sha256(payload_bytes).hexdigest(),
    }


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
    max_response_bytes: int | None = None,  # Optional bounded response byte cap (defaults to 4 MiB)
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

    eff_max = DEFAULT_BROKER_MAX_RESPONSE_BYTES if max_response_bytes is None else int(max_response_bytes)
    if eff_max <= 0:
        raise ProvrunError(f"max_response_bytes must be a positive integer, got {max_response_bytes!r}")

    try:
        conn.request(method, req_path, body=raw_body, headers=headers)
        resp = conn.getresponse()
        chunks: list[bytes] = []
        total = 0
        while True:
            piece = resp.read(min(65_536, eff_max - total + 1))
            if not piece:
                break
            total += len(piece)
            if total > eff_max:
                raise ProvrunError(f"broker response exceeded max_response_bytes ({eff_max})")
            chunks.append(piece)
        data = b"".join(chunks)
        status = resp.status
    except ProvrunError:
        raise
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
    """Send one authenticated HTTP request to the Broker Gateway (PROVRUN_BROKER_URL takes precedence over UDS)."""
    token = _read_broker_token(env)
    broker_url = env.get("PROVRUN_BROKER_URL", "").strip() or None
    sock_path = None if broker_url else (env.get("PROVRUN_BROKER_SOCKET", "").strip() or None)
    return broker_http_request(
        method,
        path,
        token=token,
        socket_path=sock_path,
        broker_url=broker_url,
        body=body,
        server_header=server_header,
        timeout=timeout,
        max_response_bytes=_max_response_bytes_from_env(env),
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
        out.write(
            "usage: mcp-call list [--server NAME] | "
            "mcp-call human ask --prompt TEXT [--kind KIND] [--schema JSON] [--ui-doc TEXT] "
            "[--wait-key KEY] [--context JSON] [--deadline-seconds N] [--required-role ROLE] "
            "[--forbid-self-approval] | "
            "mcp-call <server> <tool> [--arg k=v ...] [--json '{...}'] [--save PATH]\n"
        )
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

        if args[0] == "human":
            if len(args) < 2 or args[1] != "ask":
                raise ProvrunError("expected: mcp-call human ask --prompt TEXT [--kind KIND] [--schema JSON] ...")
            h_prompt: str | None = None
            h_kind = "form"
            h_schema: dict[str, Any] | None = None
            h_ui_doc: str | None = None
            h_wait_key: str | None = None
            h_context: dict[str, Any] | None = None
            h_deadline: int | None = None
            h_roles: list[str] = []
            h_fsa: bool | None = None
            idx = 2
            while idx < len(args):
                tok = args[idx]
                if tok == "--prompt" and idx + 1 < len(args):
                    h_prompt = args[idx + 1]
                    idx += 2
                elif tok == "--kind" and idx + 1 < len(args):
                    h_kind = args[idx + 1]
                    idx += 2
                elif tok == "--schema" and idx + 1 < len(args):
                    try:
                        loaded = json.loads(
                            args[idx + 1], parse_constant=_reject_json_constant, parse_float=_parse_finite_float
                        )
                    except ValueError as exc:
                        raise ProvrunError(f"--schema must be valid JSON: {exc}") from None
                    if not isinstance(loaded, dict):
                        raise ProvrunError("--schema must decode to a JSON object")
                    h_schema = loaded
                    idx += 2
                elif tok == "--ui-doc" and idx + 1 < len(args):
                    h_ui_doc = args[idx + 1]
                    idx += 2
                elif tok == "--wait-key" and idx + 1 < len(args):
                    h_wait_key = args[idx + 1]
                    idx += 2
                elif tok == "--context" and idx + 1 < len(args):
                    try:
                        loaded_ctx = json.loads(
                            args[idx + 1], parse_constant=_reject_json_constant, parse_float=_parse_finite_float
                        )
                    except ValueError as exc:
                        raise ProvrunError(f"--context must be valid JSON: {exc}") from None
                    if not isinstance(loaded_ctx, dict):
                        raise ProvrunError("--context must decode to a JSON object")
                    h_context = loaded_ctx
                    idx += 2
                elif tok == "--deadline-seconds" and idx + 1 < len(args):
                    try:
                        h_deadline = int(args[idx + 1])
                    except ValueError:
                        raise ProvrunError(f"--deadline-seconds must be an integer, got {args[idx + 1]!r}") from None
                    idx += 2
                elif tok == "--required-role" and idx + 1 < len(args):
                    h_roles.append(args[idx + 1])
                    idx += 2
                elif tok == "--forbid-self-approval":
                    h_fsa = True
                    idx += 1
                else:
                    raise ProvrunError(f"unexpected argument for human ask: {tok!r}")
            if not h_prompt or not h_prompt.strip():
                raise ProvrunError("human ask requires --prompt TEXT")
            req_body: dict[str, Any] = {"prompt": h_prompt, "kind": h_kind}
            if h_schema is not None:
                req_body["schema"] = h_schema
            if h_ui_doc is not None:
                req_body["ui_doc"] = h_ui_doc
            if h_wait_key is not None:
                req_body["wait_key"] = h_wait_key
            if h_context is not None:
                req_body["context"] = h_context
            if h_deadline is not None:
                req_body["deadline_seconds"] = h_deadline
            if h_roles:
                req_body["required_roles"] = h_roles
            if h_fsa is not None:
                req_body["forbid_self_approval"] = h_fsa
            quoted_exec = urllib.parse.quote(exec_id, safe="")
            status, payload = _broker_request(
                "POST",
                f"/api/v1/broker/{quoted_exec}/human/ask",
                env=eff_env,
                body=req_body,
            )
            if status == 202 and payload.get("status") == "waiting_human":
                out.write(json.dumps(payload, indent=2) + "\n")
                return EXIT_CODE_PAUSED
            if status != 200:
                raise ProvrunError(str(payload.get("error") or f"HTTP {status}"))
            out.write(json.dumps(payload.get("response"), indent=2) + "\n")
            return 0

        if len(args) < 2:
            raise ProvrunError("expected: mcp-call <server> <tool> [--arg k=v ...] [--json '{...}'] [--save PATH]")
        server_name, tool_name = args[0], args[1]
        kv_pairs: list[str] = []
        json_raw: str | None = None
        save_path: str | None = None
        idx = 2
        while idx < len(args):
            tok = args[idx]
            if tok == "--arg" and idx + 1 < len(args):
                kv_pairs.append(args[idx + 1])
                idx += 2
            elif tok == "--json" and idx + 1 < len(args):
                json_raw = args[idx + 1]
                idx += 2
            elif tok == "--save" and idx + 1 < len(args):
                save_path = args[idx + 1]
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
        if status == 202 and payload.get("status") == "waiting_human":
            out.write(json.dumps(payload, indent=2) + "\n")
            return EXIT_CODE_PAUSED
        if status != 200 or "error" in payload:
            rpc_err = payload.get("error")
            msg = rpc_err.get("message") if isinstance(rpc_err, dict) else str(rpc_err or f"HTTP {status}")
            raise ProvrunError(str(msg))
        result_text = json.dumps(payload.get("result", {}), indent=2) + "\n"
        if save_path is not None:
            meta = _safe_save_payload(save_path, result_text.encode("utf-8"), env=eff_env)
            out.write(json.dumps(meta, indent=2) + "\n")
            return 0
        out.write(result_text)
        return 0
    except ProvrunError as exc:
        err.write(f"error: {exc}\n")
        return 1


def llm_query_main(
    argv: Sequence[str],  # CLI arguments excluding program name
    *,
    env: Mapping[str, str] | None = None,  # Optional environment mapping; defaults to os.environ
    stdin: Any = None,  # Optional text stream for prompt input when --prompt is omitted
    stdout: Any = None,  # Optional text stream for JSON or text output
    stderr: Any = None,  # Optional text stream for error messages
) -> int:  # Process exit code (0 on success, 1 on CLI or broker error)
    """Run the ``llm-query`` CLI helper calling ``POST /api/v1/broker/{execution_id}/llm/complete``."""
    eff_env = os.environ if env is None else env
    inp = sys.stdin if stdin is None else stdin
    out = sys.stdout if stdout is None else stdout
    err = sys.stderr if stderr is None else stderr
    exec_id = eff_env.get("PROVRUN_EXECUTION_ID", "").strip()
    if not exec_id:
        err.write("error: PROVRUN_EXECUTION_ID is required\n")
        return 1
    args = list(argv)
    if args and args[0] in ("-h", "--help"):
        out.write(
            "usage: llm-query [--prompt TEXT] [--model MODEL] [--system TEXT] "
            "[--max-tokens N] [--temperature F] [--json-schema JSON] [--text]\n"
        )
        return 0
    prompt: str | None = None
    model: str | None = None
    system: str | None = None
    max_tokens: int | None = None
    temperature: float | None = None
    json_schema: dict[str, Any] | None = None
    text_only = False
    idx = 0
    try:
        while idx < len(args):
            tok = args[idx]
            if tok == "--prompt" and idx + 1 < len(args):
                prompt = args[idx + 1]
                idx += 2
            elif tok == "--model" and idx + 1 < len(args):
                model = args[idx + 1]
                idx += 2
            elif tok == "--system" and idx + 1 < len(args):
                system = args[idx + 1]
                idx += 2
            elif tok == "--max-tokens" and idx + 1 < len(args):
                try:
                    max_tokens = int(args[idx + 1])
                except ValueError:
                    raise ProvrunError(f"--max-tokens must be an integer, got {args[idx + 1]!r}") from None
                idx += 2
            elif tok == "--temperature" and idx + 1 < len(args):
                try:
                    temperature = float(args[idx + 1])
                except ValueError:
                    raise ProvrunError(f"--temperature must be a number, got {args[idx + 1]!r}") from None
                if not math.isfinite(temperature):
                    raise ProvrunError("--temperature must be finite")
                idx += 2
            elif tok == "--json-schema" and idx + 1 < len(args):
                try:
                    loaded = json.loads(
                        args[idx + 1], parse_constant=_reject_json_constant, parse_float=_parse_finite_float
                    )
                except ValueError as exc:
                    raise ProvrunError(f"--json-schema must be valid JSON: {exc}") from None
                if not isinstance(loaded, dict):
                    raise ProvrunError("--json-schema must decode to a JSON object")
                json_schema = loaded
                idx += 2
            elif tok == "--text":
                text_only = True
                idx += 1
            else:
                raise ProvrunError(f"unexpected argument: {tok!r}")
        if prompt is None:
            prompt = inp.read()
        if not prompt or not prompt.strip():
            raise ProvrunError("prompt text is required via --prompt or stdin")
        body: dict[str, Any] = {"prompt": prompt}
        if model is not None:
            body["model"] = model
        if system is not None:
            body["system"] = system
        if max_tokens is not None:
            body["max_tokens"] = max_tokens
        if temperature is not None:
            body["temperature"] = temperature
        if json_schema is not None:
            body["json_schema"] = json_schema
        quoted_exec = urllib.parse.quote(exec_id, safe="")
        status, resp = _broker_request(
            "POST",
            f"/api/v1/broker/{quoted_exec}/llm/complete",
            env=eff_env,
            body=body,
            timeout=_DEFAULT_LLM_QUERY_TIMEOUT,
        )
        if status != 200:
            raise ProvrunError(str(resp.get("error") or f"HTTP {status}"))
        if text_only:
            out.write(str(resp.get("text") or "") + "\n")
        else:
            out.write(json.dumps(resp, indent=2) + "\n")
        return 0
    except ProvrunError as exc:
        err.write(f"error: {exc}\n")
        return 1


_STANDALONE_SCRIPT = '''#!/usr/bin/env python3
"""Standalone sandbox CLI helper calling the MahaCata Broker Gateway."""
import hashlib
import http.client
import json
import math
import os
import socket
import stat
import sys
import urllib.parse
from pathlib import Path

_DEFAULT_MAX_RESP_BYTES = 4 * 1024 * 1024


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


def _max_resp_bytes():
    raw = os.environ.get("PROVRUN_BROKER_MAX_RESPONSE_BYTES", "").strip()
    if not raw:
        return _DEFAULT_MAX_RESP_BYTES
    try:
        val = int(raw)
    except ValueError:
        return _DEFAULT_MAX_RESP_BYTES
    return val if val > 0 else _DEFAULT_MAX_RESP_BYTES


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


def _safe_save(raw_path, payload_bytes):
    scratch = Path(os.environ.get("PROVRUN_SCRATCH_DIR", "/scratch") or "/scratch").resolve()
    output = Path(os.environ.get("PROVRUN_OUTPUT_DIR", "/output") or "/output").resolve()
    cand = Path(raw_path)
    if any(part == ".." for part in cand.parts):
        raise RuntimeError(f"--save path must not contain '..': {raw_path!r}")
    if not cand.is_absolute():
        root = scratch
        rel_parts = [p for p in cand.parts if p not in ("", ".")]
    else:
        root = None
        rel_parts = []
        for allowed in (scratch, output):
            try:
                rel = cand.relative_to(allowed)
            except ValueError:
                continue
            root = allowed
            rel_parts = [p for p in rel.parts if p not in ("", ".")]
            break
        if root is None:
            raise RuntimeError(f"--save path must stay inside {scratch} or {output}: {raw_path!r}")
    if not rel_parts:
        raise RuntimeError(f"--save path must name a file: {raw_path!r}")
    root.mkdir(parents=True, exist_ok=True)
    dir_flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)
    cur_fd = os.open(str(root), dir_flags)
    try:
        for seg in rel_parts[:-1]:
            if seg in (".", "..") or "/" in seg or "\\\\" in seg or "\\x00" in seg:
                raise RuntimeError(f"unsafe --save directory segment: {seg!r}")
            try:
                nxt_fd = os.open(seg, dir_flags, dir_fd=cur_fd)
            except FileNotFoundError:
                try:
                    os.mkdir(seg, 0o755, dir_fd=cur_fd)
                except FileExistsError:
                    pass
                nxt_fd = os.open(seg, dir_flags, dir_fd=cur_fd)
            os.close(cur_fd)
            cur_fd = nxt_fd
        leaf = rel_parts[-1]
        if leaf in (".", "..") or "/" in leaf or "\\\\" in leaf or "\\x00" in leaf:
            raise RuntimeError(f"unsafe --save filename: {leaf!r}")
        file_flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
        file_fd = os.open(leaf, file_flags, 0o644, dir_fd=cur_fd)
        try:
            st = os.fstat(file_fd)
            if not stat.S_ISREG(st.st_mode):
                raise RuntimeError(f"--save target is not a regular file: {raw_path!r}")
            view = memoryview(payload_bytes)
            written = 0
            while written < len(view):
                n = os.write(file_fd, view[written:])
                if n <= 0:
                    raise OSError("short write")
                written += n
        finally:
            os.close(file_fd)
    finally:
        os.close(cur_fd)
    return {
        "saved_to": str(root.joinpath(*rel_parts)),
        "bytes": len(payload_bytes),
        "sha256": hashlib.sha256(payload_bytes).hexdigest(),
    }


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
    url = os.environ.get("PROVRUN_BROKER_URL", "").strip()
    sock = os.environ.get("PROVRUN_BROKER_SOCKET", "").strip()
    req_path = path
    if url:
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
    elif sock:
        conn = _UnixHTTP(sock)
    else:
        raise RuntimeError("PROVRUN_BROKER_URL or PROVRUN_BROKER_SOCKET is required")
    max_bytes = _max_resp_bytes()
    try:
        conn.request(method, req_path, body=raw, headers=headers)
        r = conn.getresponse()
        chunks = []
        total = 0
        while True:
            piece = r.read(min(65536, max_bytes - total + 1))
            if not piece:
                break
            total += len(piece)
            if total > max_bytes:
                raise RuntimeError(f"broker response exceeded max_response_bytes ({max_bytes})")
            chunks.append(piece)
        data = b"".join(chunks)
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
            "mcp-call human ask --prompt TEXT [--kind KIND] [--schema JSON] [--ui-doc TEXT] "
            "[--wait-key KEY] [--context JSON] [--deadline-seconds N] [--required-role ROLE] "
            "[--forbid-self-approval] | "
            "mcp-call <server> <tool> [--arg k=v ...] [--json \\"{...}\\"] [--save PATH]\\n"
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
        if argv[0] == "human":
            if len(argv) < 2 or argv[1] != "ask":
                raise RuntimeError("expected: mcp-call human ask --prompt TEXT [--kind KIND] [--schema JSON] ...")
            h_prompt = None
            h_kind = "form"
            h_schema = None
            h_ui_doc = None
            h_wait_key = None
            h_context = None
            h_deadline = None
            h_roles = []
            h_fsa = None
            i = 2
            while i < len(argv):
                tok = argv[i]
                if tok == "--prompt" and i + 1 < len(argv):
                    h_prompt = argv[i + 1]
                    i += 2
                elif tok == "--kind" and i + 1 < len(argv):
                    h_kind = argv[i + 1]
                    i += 2
                elif tok == "--schema" and i + 1 < len(argv):
                    loaded = json.loads(argv[i + 1], parse_constant=_no_const, parse_float=_finite_float)
                    if not isinstance(loaded, dict):
                        raise RuntimeError("--schema must decode to a JSON object")
                    h_schema = loaded
                    i += 2
                elif tok == "--ui-doc" and i + 1 < len(argv):
                    h_ui_doc = argv[i + 1]
                    i += 2
                elif tok == "--wait-key" and i + 1 < len(argv):
                    h_wait_key = argv[i + 1]
                    i += 2
                elif tok == "--context" and i + 1 < len(argv):
                    loaded_ctx = json.loads(argv[i + 1], parse_constant=_no_const, parse_float=_finite_float)
                    if not isinstance(loaded_ctx, dict):
                        raise RuntimeError("--context must decode to a JSON object")
                    h_context = loaded_ctx
                    i += 2
                elif tok == "--deadline-seconds" and i + 1 < len(argv):
                    h_deadline = int(argv[i + 1])
                    i += 2
                elif tok == "--required-role" and i + 1 < len(argv):
                    h_roles.append(argv[i + 1])
                    i += 2
                elif tok == "--forbid-self-approval":
                    h_fsa = True
                    i += 1
                else:
                    raise RuntimeError(f"unexpected argument for human ask: {tok!r}")
            if not h_prompt or not h_prompt.strip():
                raise RuntimeError("human ask requires --prompt TEXT")
            req_body = {"prompt": h_prompt, "kind": h_kind}
            if h_schema is not None:
                req_body["schema"] = h_schema
            if h_ui_doc is not None:
                req_body["ui_doc"] = h_ui_doc
            if h_wait_key is not None:
                req_body["wait_key"] = h_wait_key
            if h_context is not None:
                req_body["context"] = h_context
            if h_deadline is not None:
                req_body["deadline_seconds"] = h_deadline
            if h_roles:
                req_body["required_roles"] = h_roles
            if h_fsa is not None:
                req_body["forbid_self_approval"] = h_fsa
            st, data = _req("POST", f"/api/v1/broker/{quoted_exec}/human/ask", body=req_body)
            if st == 202 and data.get("status") == "waiting_human":
                sys.stdout.write(json.dumps(data, indent=2) + "\\n")
                return 75
            if st != 200:
                raise RuntimeError(data.get("error") or f"HTTP {st}")
            sys.stdout.write(json.dumps(data.get("response"), indent=2) + "\\n")
            return 0
        if len(argv) < 2:
            raise RuntimeError("expected: mcp-call <server> <tool> [--arg k=v ...] [--json \\"{...}\\"] [--save PATH]")
        srv, tool = argv[0], argv[1]
        pairs = []
        json_raw = None
        save_path = None
        i = 2
        while i < len(argv):
            if argv[i] == "--json" and i + 1 < len(argv):
                json_raw = argv[i + 1]
                i += 2
            elif argv[i] == "--arg" and i + 1 < len(argv):
                pairs.append(argv[i + 1])
                i += 2
            elif argv[i] == "--save" and i + 1 < len(argv):
                save_path = argv[i + 1]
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
        if st == 202 and data.get("status") == "waiting_human":
            sys.stdout.write(json.dumps(data, indent=2) + "\\n")
            return 75
        if st != 200 or "error" in data:
            err = data.get("error")
            raise RuntimeError(err.get("message") if isinstance(err, dict) else (err or f"HTTP {st}"))
        result_text = json.dumps(data.get("result", {}), indent=2) + "\\n"
        if save_path is not None:
            meta = _safe_save(save_path, result_text.encode("utf-8"))
            sys.stdout.write(json.dumps(meta, indent=2) + "\\n")
            return 0
        sys.stdout.write(result_text)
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


def render_llm_query_script(
    python_shebang: str = "#!/usr/bin/env python3",  # Shebang line for the executable script
) -> str:  # Complete standalone Python script text for /tools/bin/llm-query
    """Return the standalone stdlib-only ``llm-query`` executable script source."""
    return _LLM_QUERY_SCRIPT.replace("#!/usr/bin/env python3", python_shebang, 1)


def render_pid1_wait_script(
    python_shebang: str = "#!/usr/bin/env python3",  # Shebang line for the executable script
) -> str:  # Complete standalone Python script text for /tools/bin/provrun-pid1-wait
    """Return the standalone stdlib-only ``provrun-pid1-wait`` PID-1 reaper script source."""
    return _PID1_WAIT_SCRIPT.replace("#!/usr/bin/env python3", python_shebang, 1)


def render_turn_exec_script(
    python_shebang: str = "#!/usr/bin/env python3",  # Shebang line for the executable script
) -> str:  # Complete standalone Python script text for /tools/bin/provrun-turn-exec
    """Return the standalone stdlib-only ``provrun-turn-exec`` process-group supervisor script source."""
    return _TURN_EXEC_SCRIPT.replace("#!/usr/bin/env python3", python_shebang, 1)


def render_provrun_tools_py() -> str:  # Complete standalone stdlib Python SDK source for /tools/py/provrun_tools.py
    """Return the zero-dependency ``provrun_tools.py`` SDK projected into ``/tools/py``."""
    return _PROVRUN_TOOLS_PY


def _resolve_shebang(python_executable: str | None) -> str:
    """Validate optional python_executable and format a safe script shebang line."""
    if python_executable is not None and any(ch in python_executable for ch in ("\r", "\n", "\x00")):
        raise ProvrunError("python_executable must not contain CR, LF, or NUL characters")
    if python_executable:
        py_path = Path(python_executable)
        eff_py = str(py_path.resolve()) if py_path.exists() else python_executable
        return f"#!{eff_py}"
    return "#!/usr/bin/env python3"


def _mkdir_open_nofollow(parent_fd: int, name: str) -> int:
    """Create (if absent) and open a child directory using O_DIRECTORY | O_NOFOLLOW."""
    try:
        os.mkdir(name, 0o755, dir_fd=parent_fd)
    except FileExistsError:
        pass
    except OSError as exc:  # pragma: no cover - defensive mkdir guard
        raise ProvrunError(f"cannot create tools directory {name!r}: {exc}") from None
    flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(name, flags, dir_fd=parent_fd)
    except OSError as exc:
        raise ProvrunError(f"tools directory {name!r} must not be a symlink or non-directory: {exc}") from None
    try:
        os.fchmod(fd, 0o755)
    except OSError:  # pragma: no cover - defensive fchmod guard
        os.close(fd)
        raise
    return fd


def _write_file_nofollow(parent_fd: int, name: str, data: bytes, mode: int) -> str:
    """Write a regular file under ``parent_fd`` using O_CREAT | O_EXCL | O_NOFOLLOW and return its SHA-256."""
    file_flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(name, file_flags, 0o600, dir_fd=parent_fd)
    except FileExistsError:
        try:
            st = os.lstat(name, dir_fd=parent_fd)
        except OSError as exc:  # pragma: no cover - race guard
            raise ProvrunError(f"cannot stat existing tools file {name!r}: {exc}") from None
        if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode):
            raise ProvrunError(f"tools destination {name!r} must not be a symlink or special file")
        os.unlink(name, dir_fd=parent_fd)
        try:
            fd = os.open(name, file_flags, 0o600, dir_fd=parent_fd)
        except OSError as exc:  # pragma: no cover - race guard
            raise ProvrunError(f"cannot create tools file {name!r} safely: {exc}") from None
    except OSError as exc:  # pragma: no cover - defensive open guard
        raise ProvrunError(f"cannot create tools file {name!r} safely: {exc}") from None
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):  # pragma: no cover - O_CREAT|O_EXCL regular file
            raise ProvrunError(f"tools file {name!r} is not a regular file")
        view = memoryview(data)
        written = 0
        while written < len(view):
            n = os.write(fd, view[written:])
            if n <= 0:  # pragma: no cover - defensive short-write guard
                raise OSError("short write")
            written += n
        os.fchmod(fd, mode)
    finally:
        os.close(fd)
    return hashlib.sha256(data).hexdigest()


def _fold_slug(value: str) -> str:
    """Return the NFC-normalized casefolded key for APFS/macOS collision detection."""
    return unicodedata.normalize("NFC", value).casefold()


def _valid_tool_slug(value: str) -> bool:
    """Return True if value matches the 128-char safe slug pattern and is not reserved."""
    if not value or not _TOOL_SLUG_RE.fullmatch(value):
        return False
    return _fold_slug(value) not in _RESERVED_TOOL_SLUGS_FOLDED


_RESERVED_TOOL_SLUGS_FOLDED: frozenset[str] = frozenset(_fold_slug(s) for s in RESERVED_TOOL_SLUGS)


def stage_tools_bin(
    dest_dir: Path,  # Host directory to populate read-only for /tools/bin mount
    *,
    python_executable: str | None = None,  # Optional explicit interpreter path for the shebang
) -> Path:  # Path to the frozen host tools_bin directory containing executable helpers
    """Write ``mcp-call`` and ``provrun-relay-exec`` into ``dest_dir`` (mode ``0o555``) and freeze ``dest_dir``."""
    shebang = _resolve_shebang(python_executable)
    target = Path(dest_dir)
    if target.is_symlink():
        raise ProvrunError(f"tools_bin destination must not be a symlink: {target}")
    if target.exists():
        target.chmod(0o755)
    else:
        target.mkdir(parents=True, exist_ok=True)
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


def _rmtree_nofollow(parent_fd: int, name: str) -> None:
    """Recursively remove a subdirectory under ``parent_fd`` without following symlinks."""
    flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    sub_fd = os.open(name, flags, dir_fd=parent_fd)
    try:
        os.fchmod(sub_fd, 0o700)
        for child in os.listdir(sub_fd):
            st = os.lstat(child, dir_fd=sub_fd)
            if stat.S_ISDIR(st.st_mode) and not stat.S_ISLNK(st.st_mode):
                _rmtree_nofollow(sub_fd, child)
            else:
                os.unlink(child, dir_fd=sub_fd)
    finally:
        os.close(sub_fd)
    os.rmdir(name, dir_fd=parent_fd)


def _prune_dir_nofollow(dir_fd: int, keep_names: set[str]) -> None:
    """Remove any entries under ``dir_fd`` not present in ``keep_names`` without following symlinks."""
    for entry in os.listdir(dir_fd):
        if entry in keep_names:
            continue
        st = os.lstat(entry, dir_fd=dir_fd)
        if stat.S_ISDIR(st.st_mode) and not stat.S_ISLNK(st.st_mode):
            _rmtree_nofollow(dir_fd, entry)
        else:
            os.unlink(entry, dir_fd=dir_fd)


def stage_tools_root(
    dest_dir: Path,  # Host directory to populate read-only for /tools mount
    *,
    tool_index: Mapping[str, Any] | None = None,  # Optional policy-filtered catalog snapshot from BrokerGateway
    python_executable: str | None = None,  # Optional explicit interpreter path for script shebangs
) -> tuple[Path, dict[str, Any]]:  # (staged /tools path, tools_manifest summary dict)
    """Stage the complete read-only ``/tools`` capability bus with ``O_NOFOLLOW`` and SHA-256 manifest."""
    shebang = _resolve_shebang(python_executable)
    target = Path(dest_dir)
    if target.is_symlink():
        raise ProvrunError(f"tools root destination must not be a symlink: {target}")
    if target.exists():
        st = os.lstat(target)
        if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
            raise ProvrunError(f"tools root destination must be a non-symlink directory: {target}")
        target.chmod(0o755)
    else:
        target.mkdir(parents=True, exist_ok=True)

    dir_flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)
    try:
        root_fd = os.open(str(target), dir_flags)
    except OSError as exc:  # pragma: no cover - TOCTOU race guard
        raise ProvrunError(f"cannot open tools root safely: {exc}") from None

    raw_servers = list((tool_index or {}).get("servers") or [])
    raw_tools = list((tool_index or {}).get("tools") or [])
    index_doc: dict[str, Any] = {
        "schema_version": 1,
        "servers": raw_servers,
        "tools": raw_tools,
    }
    index_bytes = (json.dumps(index_doc, indent=2, sort_keys=True) + "\n").encode("utf-8")

    manifest_map: dict[str, str] = {}
    wrappers_created: list[str] = []
    bin_fd: int | None = None
    py_fd: int | None = None
    srv_fds: dict[str, int] = {}

    try:
        manifest_map["index.json"] = _write_file_nofollow(root_fd, "index.json", index_bytes, 0o444)

        bin_fd = _mkdir_open_nofollow(root_fd, "bin")
        for bin_name, text in (
            (RELAY_EXEC_BIN_NAME, render_relay_exec_script(shebang)),
            (PID1_WAIT_BIN_NAME, render_pid1_wait_script(shebang)),
            (TURN_EXEC_BIN_NAME, render_turn_exec_script(shebang)),
            (MCP_CALL_BIN_NAME, render_mcp_call_script(shebang)),
            (LLM_QUERY_BIN_NAME, render_llm_query_script(shebang)),
        ):
            manifest_map[f"bin/{bin_name}"] = _write_file_nofollow(bin_fd, bin_name, text.encode("utf-8"), 0o555)

        py_fd = _mkdir_open_nofollow(root_fd, "py")
        manifest_map["py/provrun_tools.py"] = _write_file_nofollow(
            py_fd, "provrun_tools.py", render_provrun_tools_py().encode("utf-8"), 0o444
        )

        # Group every (server,) and (server, tool) tuple by NFC + casefold to skip all colliding members.
        server_groups: dict[str, set[tuple[str, str]]] = {}
        for s_item in raw_servers:
            if not isinstance(s_item, Mapping):
                continue
            s_name = str(s_item.get("server") or "").strip()
            s_uri = str(s_item.get("server_uri") or s_name).strip()
            if _valid_tool_slug(s_name):
                server_groups.setdefault(_fold_slug(s_name), set()).add((s_name, s_uri))

        valid_entries: list[tuple[str, str, str]] = []
        tool_groups: dict[tuple[str, str], set[tuple[str, str, str]]] = {}
        for t_item in raw_tools:
            if not isinstance(t_item, Mapping):
                continue
            s_name = str(t_item.get("server") or "").strip()
            s_uri = str(t_item.get("server_uri") or s_name).strip()
            t_name = str(t_item.get("name") or "").strip()
            if not (_valid_tool_slug(s_name) and _valid_tool_slug(t_name)):
                continue
            s_fold = _fold_slug(s_name)
            t_fold = _fold_slug(t_name)
            server_groups.setdefault(s_fold, set()).add((s_name, s_uri))
            entry = (s_name, s_uri, t_name)
            tool_groups.setdefault((s_fold, t_fold), set()).add(entry)
            valid_entries.append(entry)

        expected_srv_entries: dict[str, set[str]] = {}
        for s_name, s_uri, t_name in sorted(set(valid_entries)):
            s_fold = _fold_slug(s_name)
            t_fold = _fold_slug(t_name)
            if len(server_groups.get(s_fold, ())) > 1:
                continue
            if len(tool_groups.get((s_fold, t_fold), ())) > 1:
                continue
            if s_name not in srv_fds:
                srv_fds[s_name] = _mkdir_open_nofollow(bin_fd, s_name)
                expected_srv_entries[s_name] = set()
            wrapper_src = (
                f"{shebang}\n"
                '"""ANSI-style MCP tool wrapper delegating to /tools/bin/mcp-call."""\n'
                "import os\n"
                "import sys\n"
                f"_SERVER_URI = {json.dumps(s_uri)}\n"
                f"_TOOL_NAME = {json.dumps(t_name)}\n"
                '_MCP_CALL = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "mcp-call")\n'
                "os.execv(sys.executable, [sys.executable, _MCP_CALL, _SERVER_URI, _TOOL_NAME, *sys.argv[1:]])\n"
            ).encode("utf-8")
            rel = f"bin/{s_name}/{t_name}"
            manifest_map[rel] = _write_file_nofollow(srv_fds[s_name], t_name, wrapper_src, 0o555)
            expected_srv_entries[s_name].add(t_name)
            wrappers_created.append(f"{s_name}/{t_name}")

        manifest_bytes = (json.dumps(dict(sorted(manifest_map.items())), indent=2) + "\n").encode("utf-8")
        manifest_sha256 = _write_file_nofollow(root_fd, "manifest.sha256.json", manifest_bytes, 0o444)

        # Prune any stale wrappers, server dirs, or stray files when re-staging into an existing tools dir.
        for s_name, s_fd in srv_fds.items():
            _prune_dir_nofollow(s_fd, expected_srv_entries[s_name])
        _prune_dir_nofollow(
            bin_fd,
            {
                RELAY_EXEC_BIN_NAME,
                PID1_WAIT_BIN_NAME,
                TURN_EXEC_BIN_NAME,
                MCP_CALL_BIN_NAME,
                LLM_QUERY_BIN_NAME,
                *srv_fds.keys(),
            },
        )
        _prune_dir_nofollow(py_fd, {"provrun_tools.py"})
        _prune_dir_nofollow(root_fd, {"index.json", "bin", "py", "manifest.sha256.json"})

        # Freeze directories read-only bottom-up.
        for s_fd in srv_fds.values():
            os.fchmod(s_fd, 0o555)
        os.fchmod(bin_fd, 0o555)
        os.fchmod(py_fd, 0o555)
        os.fchmod(root_fd, 0o555)
    finally:
        for s_fd in srv_fds.values():
            os.close(s_fd)
        if bin_fd is not None:
            os.close(bin_fd)
        if py_fd is not None:
            os.close(py_fd)
        os.close(root_fd)

    servers_list = sorted(
        {
            str(s.get("server") or "").strip()
            for s in raw_servers
            if isinstance(s, Mapping) and str(s.get("server") or "").strip()
        }
    )
    if not servers_list:
        servers_list = sorted(
            {
                str(t.get("server") or "").strip()
                for t in raw_tools
                if isinstance(t, Mapping) and str(t.get("server") or "").strip()
            }
        )
    summary: dict[str, Any] = {
        "sha256": manifest_sha256,
        "servers": servers_list,
        "wrappers": sorted(wrappers_created),
    }
    return target, summary
