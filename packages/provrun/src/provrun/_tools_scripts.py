"""Standalone zero-dependency sandbox scripts and Python SDK projected under ``/tools``.

All scripts in this module run inside zero-credential sandboxes (``bwrap``,
``sandbox-exec``, and hardened Docker containers) using only the Python
standard library.
"""

from __future__ import annotations

_PID1_WAIT_SCRIPT = '''#!/usr/bin/env python3
"""Minimal PID-1 signal and SIGCHLD zombie reaper for persistent containers (/tools/bin/provrun-pid1-wait)."""
import os
import signal
import sys
import time

_stop = False


def _handle_stop(_signum, _frame):
    global _stop
    _stop = True


def _reap_children(_signum=None, _frame=None):
    while True:
        try:
            pid, _ = os.waitpid(-1, os.WNOHANG)
        except ChildProcessError:
            break
        if pid <= 0:
            break


def main():
    signal.signal(signal.SIGTERM, _handle_stop)
    signal.signal(signal.SIGINT, _handle_stop)
    if hasattr(signal, "SIGCHLD"):
        signal.signal(signal.SIGCHLD, _reap_children)
    while not _stop:
        _reap_children()
        time.sleep(0.1)
    _reap_children()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
'''


_TURN_EXEC_SCRIPT = '''#!/usr/bin/env python3
"""Per-turn process-group timeout and cleanup supervisor (/tools/bin/provrun-turn-exec)."""
import contextlib
import math
import os
import signal
import subprocess
import sys
import time


def _pg_alive(pgid):
    try:
        os.killpg(pgid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False
    return True


def _kill_pg(pgid, sig):
    with contextlib.suppress(ProcessLookupError, PermissionError, OSError):
        os.killpg(pgid, sig)


def main(argv):
    timeout = None
    args = list(argv)
    i = 0
    while i < len(args):
        tok = args[i]
        if tok == "--":
            cmd = args[i + 1 :]
            break
        if tok == "--timeout" and i + 1 < len(args):
            try:
                val = float(args[i + 1])
            except ValueError:
                sys.stderr.write(f"provrun-turn-exec: invalid --timeout {args[i + 1]!r}\\n")
                return 2
            if not math.isfinite(val) or val <= 0:
                sys.stderr.write(f"provrun-turn-exec: --timeout must be positive finite\\n")
                return 2
            timeout = val
            i += 2
        else:
            cmd = args[i:]
            break
    else:
        cmd = []

    if not cmd:
        sys.stderr.write("usage: provrun-turn-exec [--timeout SECONDS] -- <command> [args...]\\n")
        return 2

    class _TerminatedBySignal(BaseException):
        def __init__(self, signum):
            super().__init__(signum)
            self.signum = signum

    proc = subprocess.Popen(cmd, start_new_session=True)
    pgid = proc.pid

    def _on_sig(signum, _frame):
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        _kill_pg(pgid, signum)
        raise _TerminatedBySignal(signum)

    timed_out = False
    rc = -1
    try:
        signal.signal(signal.SIGTERM, _on_sig)
        signal.signal(signal.SIGINT, _on_sig)
        try:
            rc = proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            signal.signal(signal.SIGTERM, signal.SIG_IGN)
            signal.signal(signal.SIGINT, signal.SIG_IGN)
            timed_out = True
            _kill_pg(pgid, signal.SIGTERM)
            try:
                proc.wait(timeout=2.0)
            except subprocess.TimeoutExpired:
                _kill_pg(pgid, signal.SIGKILL)
                with contextlib.suppress(subprocess.TimeoutExpired):
                    proc.wait(timeout=2.0)
            rc = 124
    except _TerminatedBySignal as sig_exc:
        try:
            rc = proc.wait(timeout=0.5)
        except subprocess.TimeoutExpired:
            _kill_pg(pgid, signal.SIGKILL)
            with contextlib.suppress(subprocess.TimeoutExpired):
                proc.wait(timeout=1.0)
            rc = -sig_exc.signum
    finally:
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        # Reap any remaining background members in the turn's process group without sleeping on clean exits.
        if _pg_alive(pgid):
            _kill_pg(pgid, signal.SIGTERM)
            deadline = time.monotonic() + 0.05
            while _pg_alive(pgid) and time.monotonic() < deadline:
                time.sleep(0.01)
            if _pg_alive(pgid):
                _kill_pg(pgid, signal.SIGKILL)
        with contextlib.suppress(Exception):
            proc.wait(timeout=1.0)

    if timed_out:
        return 124
    if rc < 0:
        return 128 + (-rc)
    return rc


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
'''


_LLM_QUERY_SCRIPT = '''#!/usr/bin/env python3
"""Standalone zero-dependency sandbox CLI helper calling /llm/complete (/tools/bin/llm-query)."""
import http.client
import json
import math
import os
import socket
import sys
import urllib.parse

_DEFAULT_TIMEOUT = 300.0
_DEFAULT_MAX_RESP_BYTES = 4 * 1024 * 1024


class _UnixHTTP(http.client.HTTPConnection):
    def __init__(self, path, timeout=_DEFAULT_TIMEOUT):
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


def _req(path, body, timeout=_DEFAULT_TIMEOUT):
    headers = {
        "Authorization": "Bearer " + _token(),
        "Accept": "application/json",
        "Content-Type": "application/json",
    }
    raw = json.dumps(body, allow_nan=False).encode("utf-8")
    url = os.environ.get("PROVRUN_BROKER_URL", "").strip()
    sock = os.environ.get("PROVRUN_BROKER_SOCKET", "").strip()
    req_path = path
    if url:
        u = urllib.parse.urlsplit(url)
        try:
            u_port = u.port
        except ValueError:
            raise RuntimeError("PROVRUN_BROKER_URL has an invalid port") from None
        if u.scheme not in ("http", "https") or not u.hostname:
            raise RuntimeError("PROVRUN_BROKER_URL must be an http:// or https:// URL")
        if u_port is not None and u_port <= 0:
            raise RuntimeError("PROVRUN_BROKER_URL port must be between 1 and 65535")
        port = u_port if u_port is not None else (443 if u.scheme == "https" else 80)
        cls = http.client.HTTPSConnection if u.scheme == "https" else http.client.HTTPConnection
        conn = cls(u.hostname, port, timeout=timeout)
        base = u.path.rstrip("/")
        req_path = (base + path) if base else path
    elif sock:
        conn = _UnixHTTP(sock, timeout=timeout)
    else:
        raise RuntimeError("PROVRUN_BROKER_URL or PROVRUN_BROKER_SOCKET is required")
    max_bytes = _max_resp_bytes()
    try:
        conn.request("POST", req_path, body=raw, headers=headers)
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
    if argv and argv[0] in ("-h", "--help"):
        sys.stdout.write(
            "usage: llm-query [--prompt TEXT] [--model MODEL] [--system TEXT] "
            "[--max-tokens N] [--temperature F] [--json-schema JSON] [--text]\\n"
        )
        return 0
    prompt = None
    model = None
    system = None
    max_tokens = None
    temperature = None
    json_schema = None
    text_only = False
    i = 0
    try:
        while i < len(argv):
            tok = argv[i]
            if tok == "--prompt" and i + 1 < len(argv):
                prompt = argv[i + 1]
                i += 2
            elif tok == "--model" and i + 1 < len(argv):
                model = argv[i + 1]
                i += 2
            elif tok == "--system" and i + 1 < len(argv):
                system = argv[i + 1]
                i += 2
            elif tok == "--max-tokens" and i + 1 < len(argv):
                max_tokens = int(argv[i + 1])
                i += 2
            elif tok == "--temperature" and i + 1 < len(argv):
                tv = float(argv[i + 1])
                if not math.isfinite(tv):
                    raise RuntimeError("temperature must be finite")
                temperature = tv
                i += 2
            elif tok == "--json-schema" and i + 1 < len(argv):
                loaded = json.loads(argv[i + 1])
                if not isinstance(loaded, dict):
                    raise RuntimeError("--json-schema must decode to a JSON object")
                json_schema = loaded
                i += 2
            elif tok == "--text":
                text_only = True
                i += 1
            else:
                raise RuntimeError(f"unexpected argument: {tok!r}")
        if prompt is None:
            prompt = sys.stdin.read()
        if not prompt or not prompt.strip():
            raise RuntimeError("prompt text is required via --prompt or stdin")
        body = {"prompt": prompt}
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
        st, resp = _req(f"/api/v1/broker/{quoted_exec}/llm/complete", body)
        if st != 200:
            raise RuntimeError(resp.get("error") or f"HTTP {st}")
        if text_only:
            sys.stdout.write(str(resp.get("text") or "") + "\\n")
        else:
            sys.stdout.write(json.dumps(resp, indent=2) + "\\n")
        return 0
    except Exception as exc:
        sys.stderr.write(f"error: {exc}\\n")
        return 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
'''


_PROVRUN_TOOLS_PY = '''"""Zero-dependency stdlib Python SDK projected at ``/tools/py/provrun_tools.py``."""

from __future__ import annotations

import concurrent.futures
import hashlib
import http.client
import json
import math
import os
import secrets
import socket
import stat
import urllib.parse
from dataclasses import dataclass
from pathlib import Path
from typing import Any

_DEFAULT_TIMEOUT = 30.0
_DEFAULT_LLM_TIMEOUT = 300.0
_DEFAULT_MAX_RESP_BYTES = 4 * 1024 * 1024
_PREVIEW_CHARS = 240


@dataclass(frozen=True)
class ScratchHandle:
    """Reference to a large tool payload spilled safely into ``/scratch`` or ``/output``."""

    path: str
    bytes: int
    sha256: str
    preview: str


class _UnixHTTP(http.client.HTTPConnection):
    def __init__(self, path: str, timeout: float = _DEFAULT_TIMEOUT) -> None:
        super().__init__("localhost", timeout=timeout)
        self._path = path

    def connect(self) -> None:
        s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        s.settimeout(self.timeout)
        s.connect(self._path)
        self.sock = s


def _scratch_root() -> Path:
    return Path(os.environ.get("PROVRUN_SCRATCH_DIR", "/scratch") or "/scratch")


def _output_root() -> Path:
    return Path(os.environ.get("PROVRUN_OUTPUT_DIR", "/output") or "/output")


def _tools_root() -> Path:
    return Path(os.environ.get("PROVRUN_TOOLS_DIR", "/tools") or "/tools")


def _read_token() -> str:
    t = os.environ.get("PROVRUN_BROKER_TOKEN", "").strip()
    if t:
        return t
    tf = os.environ.get("PROVRUN_BROKER_TOKEN_FILE", "").strip()
    if tf:
        with open(tf, encoding="utf-8") as fh:
            t = fh.read().strip()
    if not t:
        raise RuntimeError("PROVRUN_BROKER_TOKEN or PROVRUN_BROKER_TOKEN_FILE is required")
    return t


def _max_response_bytes() -> int:
    raw = os.environ.get("PROVRUN_BROKER_MAX_RESPONSE_BYTES", "").strip()
    if not raw:
        return _DEFAULT_MAX_RESP_BYTES
    try:
        val = int(raw)
    except ValueError:
        return _DEFAULT_MAX_RESP_BYTES
    return val if val > 0 else _DEFAULT_MAX_RESP_BYTES


def _broker_request(
    method: str,
    path: str,
    *,
    body: dict[str, Any] | None = None,
    server_header: str | None = None,
    timeout: float = _DEFAULT_TIMEOUT,
) -> tuple[int, dict[str, Any]]:
    headers = {"Authorization": "Bearer " + _read_token(), "Accept": "application/json"}
    if server_header:
        headers["X-Mahacata-Mcp-Server"] = server_header
    raw = None
    if body is not None:
        raw = json.dumps(body, allow_nan=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
    url = os.environ.get("PROVRUN_BROKER_URL", "").strip()
    sock = os.environ.get("PROVRUN_BROKER_SOCKET", "").strip()
    req_path = path
    if url:
        u = urllib.parse.urlsplit(url)
        try:
            u_port = u.port
        except ValueError:
            raise RuntimeError("PROVRUN_BROKER_URL has an invalid port") from None
        if u.scheme not in ("http", "https") or not u.hostname:
            raise RuntimeError("PROVRUN_BROKER_URL must be an http:// or https:// URL")
        if u_port is not None and u_port <= 0:
            raise RuntimeError("PROVRUN_BROKER_URL port must be between 1 and 65535")
        port = u_port if u_port is not None else (443 if u.scheme == "https" else 80)
        cls = http.client.HTTPSConnection if u.scheme == "https" else http.client.HTTPConnection
        conn: http.client.HTTPConnection = cls(u.hostname, port, timeout=timeout)
        base = u.path.rstrip("/")
        req_path = (base + path) if base else path
    elif sock:
        conn = _UnixHTTP(sock, timeout=timeout)
    else:
        raise RuntimeError("PROVRUN_BROKER_URL or PROVRUN_BROKER_SOCKET is required")
    max_bytes = _max_response_bytes()
    try:
        conn.request(method, req_path, body=raw, headers=headers)
        r = conn.getresponse()
        chunks: list[bytes] = []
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
    finally:
        conn.close()
    try:
        parsed = json.loads(data.decode("utf-8")) if data else {}
    except (UnicodeDecodeError, ValueError):
        raise RuntimeError(f"broker returned non-JSON response (HTTP {status})") from None
    if not isinstance(parsed, dict):
        raise RuntimeError(f"broker returned unexpected JSON response (HTTP {status})")
    return status, parsed


def _open_dir_nofollow(base_fd: int, part: str, *, create: bool = False) -> int:
    if not part or part in (".", "..") or "/" in part or "\\\\" in part or "\\x00" in part:
        raise ValueError(f"unsafe path segment: {part!r}")
    flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)
    try:
        return os.open(part, flags, dir_fd=base_fd)
    except FileNotFoundError:
        if not create:
            raise
        try:
            os.mkdir(part, 0o755, dir_fd=base_fd)
        except FileExistsError:
            pass
        return os.open(part, flags, dir_fd=base_fd)


def _safe_write_confined(raw_path: str | Path, payload_bytes: bytes) -> ScratchHandle:
    """Write ``payload_bytes`` safely inside ``scratch_dir`` or ``output_dir`` using O_NOFOLLOW."""
    scratch = _scratch_root().resolve()
    output = _output_root().resolve()
    cand = Path(raw_path)
    if any(part == ".." for part in cand.parts):
        raise ValueError(f"path traversal ('..') is forbidden: {raw_path!r}")
    if not cand.is_absolute():
        root = scratch
        rel_parts = [p for p in cand.parts if p not in ("", ".")]
    else:
        resolved_root = None
        rel_parts = []
        for allowed_root in (scratch, output):
            try:
                rel = cand.relative_to(allowed_root)
            except ValueError:
                continue
            resolved_root = allowed_root
            rel_parts = [p for p in rel.parts if p not in ("", ".")]
            break
        if resolved_root is None:
            raise ValueError(f"save_to path must stay inside {scratch} or {output}: {raw_path!r}")
        root = resolved_root
    if not rel_parts:
        raise ValueError(f"save_to path must name a file: {raw_path!r}")
    root.mkdir(parents=True, exist_ok=True)
    dir_flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)
    cur_fd = os.open(str(root), dir_flags)
    try:
        for seg in rel_parts[:-1]:
            nxt_fd = _open_dir_nofollow(cur_fd, seg, create=True)
            os.close(cur_fd)
            cur_fd = nxt_fd
        leaf = rel_parts[-1]
        if leaf in (".", "..") or "/" in leaf or "\\\\" in leaf or "\\x00" in leaf:
            raise ValueError(f"unsafe filename: {leaf!r}")
        file_flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
        file_fd = os.open(leaf, file_flags, 0o644, dir_fd=cur_fd)
        try:
            st = os.fstat(file_fd)
            if not stat.S_ISREG(st.st_mode):
                raise RuntimeError(f"target is not a regular file: {raw_path!r}")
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
    final_path = str(root.joinpath(*rel_parts))
    digest = hashlib.sha256(payload_bytes).hexdigest()
    preview = payload_bytes[:_PREVIEW_CHARS].decode("utf-8", errors="replace")
    return ScratchHandle(path=final_path, bytes=len(payload_bytes), sha256=digest, preview=preview)


def _load_tool_index() -> dict[str, Any]:
    idx_path = _tools_root() / "index.json"
    if not idx_path.is_file():
        return {"schema_version": 1, "servers": [], "tools": []}
    with open(idx_path, encoding="utf-8") as fh:
        data = json.load(fh)
    return data if isinstance(data, dict) else {"schema_version": 1, "servers": [], "tools": []}


class _McpServerProxy:
    def __init__(self, client: _McpClient, server_key: str) -> None:
        self._client = client
        self._server_key = server_key

    def __getitem__(self, tool_name: str) -> Any:
        def _invoke(
            *,
            save_to: str | Path | None = None,
            auto_spill_bytes: int | None = None,
            **kwargs: Any,
        ) -> Any:
            return self._client.call(
                self._server_key,
                tool_name,
                kwargs,
                save_to=save_to,
                auto_spill_bytes=auto_spill_bytes,
            )

        return _invoke

    def __getattr__(self, name: str) -> Any:
        if name.startswith("_") or not name.isidentifier():
            raise AttributeError(name)
        return self[name]


class _McpClient:
    _RESERVED_ATTRS = frozenset({"list_tools", "search_tools", "call"})

    def list_tools(self, server: str | None = None) -> list[dict[str, Any]]:
        """List policy-filtered tools from local ``/tools/index.json``."""
        tools = list(_load_tool_index().get("tools") or [])
        if server is None:
            return tools
        clean = server.strip()
        return [t for t in tools if t.get("server") == clean or t.get("server_uri") == clean]

    def search_tools(self, query: str = "", server: str | None = None) -> list[dict[str, Any]]:
        """Search local ``/tools/index.json`` by case-insensitive substring match."""
        tools = self.list_tools(server=server)
        needle = (query or "").strip().lower()
        if not needle:
            return tools
        out: list[dict[str, Any]] = []
        for t in tools:
            hay = " ".join(
                [
                    str(t.get("server") or ""),
                    str(t.get("name") or ""),
                    str(t.get("description") or ""),
                    json.dumps(t.get("inputSchema") or {}, sort_keys=True),
                ]
            ).lower()
            if needle in hay:
                out.append(t)
        return out

    def call(
        self,
        server: str,
        tool: str,
        arguments: dict[str, Any] | None = None,
        *,
        save_to: str | Path | None = None,
        auto_spill_bytes: int | None = None,
    ) -> Any:
        """Invoke an authorized MCP tool through host ``BrokerGateway``."""
        exec_id = os.environ.get("PROVRUN_EXECUTION_ID", "").strip()
        if not exec_id:
            raise RuntimeError("PROVRUN_EXECUTION_ID is required")
        quoted_exec = urllib.parse.quote(exec_id, safe="")
        rpc = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": tool, "arguments": dict(arguments or {}), "_meta": {"server": server}},
        }
        status, payload = _broker_request(
            "POST",
            f"/api/v1/broker/{quoted_exec}/mcp",
            body=rpc,
            server_header=server,
        )
        if status == 202 and payload.get("status") == "waiting_human":
            raise HumanWaitPaused(payload)
        if status != 200 or "error" in payload:
            err = payload.get("error")
            msg = err.get("message") if isinstance(err, dict) else (err or f"HTTP {status}")
            raise RuntimeError(str(msg))
        result = payload.get("result", {})
        if save_to is not None:
            encoded = json.dumps(result, ensure_ascii=False, indent=2).encode("utf-8")
            return _safe_write_confined(save_to, encoded)
        if auto_spill_bytes is not None:
            encoded = json.dumps(result, ensure_ascii=False, indent=2).encode("utf-8")
            if len(encoded) > int(auto_spill_bytes):
                call_id = f"call-{secrets.token_hex(8)}"
                return _safe_write_confined(Path("results") / f"{call_id}.json", encoded)
        return result

    def __getitem__(self, server_name: str) -> _McpServerProxy:
        return _McpServerProxy(self, server_name)

    def __getattr__(self, name: str) -> _McpServerProxy:
        if name.startswith("_") or name in self._RESERVED_ATTRS or not name.isidentifier():
            raise AttributeError(name)
        idx = _load_tool_index()
        matches = [s for s in (idx.get("servers") or []) if str(s.get("server") or "") == name]
        if len(matches) != 1:
            raise AttributeError(f"unknown or ambiguous MCP server {name!r}; use mcp[{name!r}]")
        return _McpServerProxy(self, str(matches[0].get("server_uri") or name))


class _LlmClient:
    def query(
        self,
        prompt: str | None = None,
        *,
        messages: list[dict[str, str]] | None = None,
        model: str | None = None,
        system: str | None = None,
        max_tokens: int | None = None,
        temperature: float | None = None,
        json_schema: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Call ``POST /api/v1/broker/{execution_id}/llm/complete`` through host ``BrokerGateway``."""
        exec_id = os.environ.get("PROVRUN_EXECUTION_ID", "").strip()
        if not exec_id:
            raise RuntimeError("PROVRUN_EXECUTION_ID is required")
        body: dict[str, Any] = {}
        if prompt is not None:
            body["prompt"] = prompt
        if messages is not None:
            body["messages"] = messages
        if model is not None:
            body["model"] = model
        if system is not None:
            body["system"] = system
        if max_tokens is not None:
            body["max_tokens"] = max_tokens
        if temperature is not None:
            if not math.isfinite(float(temperature)):
                raise ValueError("temperature must be finite")
            body["temperature"] = float(temperature)
        if json_schema is not None:
            body["json_schema"] = json_schema
        quoted_exec = urllib.parse.quote(exec_id, safe="")
        status, resp = _broker_request(
            "POST",
            f"/api/v1/broker/{quoted_exec}/llm/complete",
            body=body,
            timeout=_DEFAULT_LLM_TIMEOUT,
        )
        if status != 200:
            raise RuntimeError(str(resp.get("error") or f"HTTP {status}"))
        return resp

    def query_batch(
        self,
        items: list[str | dict[str, Any]],
        *,
        max_concurrency: int = 4,
    ) -> list[dict[str, Any]]:
        """Run a batch of ``llm.query()`` calls concurrently while preserving input order."""
        workers = max(1, int(max_concurrency))

        def _one(item: str | dict[str, Any]) -> dict[str, Any]:
            if isinstance(item, str):
                return self.query(item)
            return self.query(**item)

        with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
            return list(pool.map(_one, items))


EXIT_CODE_PAUSED = 75


class HumanWaitPaused(SystemExit):
    """Raised when ``human.ask()`` or an approval-gated ``mcp.call()`` pauses for human input (exit 75)."""

    def __init__(self, payload: dict[str, Any]) -> None:
        super().__init__(EXIT_CODE_PAUSED)
        self.payload = dict(payload)
        self.wait_id = payload.get("wait_id")
        self.wait_key = payload.get("wait_key")
        self.effect_key = payload.get("effect_key")
        self.kind = payload.get("kind")


class _HumanNamespace:
    def ask(
        self,
        prompt: str,
        *,
        schema: Any = None,
        ui_doc: str | None = None,
        kind: str = "form",
        wait_key: str | None = None,
        context: dict[str, Any] | None = None,
        deadline_seconds: int | None = None,
        required_roles: list[str] | tuple[str, ...] | None = None,
        forbid_self_approval: bool | None = None,
    ) -> Any:
        """Open a durable human wait or replay its resolved response through host ``BrokerGateway``."""
        exec_id = os.environ.get("PROVRUN_EXECUTION_ID", "").strip()
        if not exec_id:
            raise RuntimeError("PROVRUN_EXECUTION_ID is required")
        body: dict[str, Any] = {"prompt": prompt, "kind": kind}
        if schema is not None:
            if hasattr(schema, "model_json_schema") and callable(schema.model_json_schema):
                body["schema"] = schema.model_json_schema()
            else:
                body["schema"] = schema
        if ui_doc is not None:
            body["ui_doc"] = ui_doc
        if wait_key is not None:
            body["wait_key"] = wait_key
        if context is not None:
            body["context"] = context
        if deadline_seconds is not None:
            body["deadline_seconds"] = deadline_seconds
        if required_roles is not None:
            body["required_roles"] = list(required_roles)
        if forbid_self_approval is not None:
            body["forbid_self_approval"] = forbid_self_approval
        quoted_exec = urllib.parse.quote(exec_id, safe="")
        status, payload = _broker_request(
            "POST",
            f"/api/v1/broker/{quoted_exec}/human/ask",
            body=body,
        )
        if status == 202 and payload.get("status") == "waiting_human":
            raise HumanWaitPaused(payload)
        if status != 200:
            raise RuntimeError(str(payload.get("error") or f"HTTP {status}"))
        return payload.get("response")


class _AgentsNamespace:
    def spawn(self, *args: Any, **kwargs: Any) -> Any:
        """Reserved for Stage 3 child agent orchestration."""
        del args, kwargs
        raise NotImplementedError("agents.spawn() is reserved for Stage 3 child agent orchestration")


mcp = _McpClient()
llm = _LlmClient()
human = _HumanNamespace()
agents = _AgentsNamespace()
'''
