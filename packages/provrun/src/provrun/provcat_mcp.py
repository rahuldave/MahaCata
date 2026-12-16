"""Built-in read-only ``provcat-ro`` WebMCP handler for demand-paged catalog access.

``ProvcatReadOnlyMcp`` runs inside the host ``BrokerGateway`` so isolated
sandboxes can discover, inspect, search, and lazily stage pinned catalog
artifacts into ``/paged/<digest>`` without copying multi-gigabyte corpora into
``/input`` or granting direct store credentials. Every read is authorized
through the run's ``Broker`` and ``ProfilePolicy``, pins an exact catalog
version, and writes ``observed`` ``input_staged`` (``role="paged"``) lineage
edges into ``provevi`` so ``SqliteStore.runs_reading()`` tracks lazy reads
identically to upfront inputs.
"""

from __future__ import annotations

import contextlib
import itertools
import json
import math
import os
import re
import secrets
import shutil
import stat
import subprocess
import sys
import threading
from collections import deque
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any

from provcat import (
    Catalog,
    NotFound,
    ProvcatError,
    Selector,
    Uri,
    UriError,
    parse,
    project_readonly,
)
from provcat.cache import tree_digest
from provcat.mcp import McpManifest, McpPolicyConfig
from provcat.stores.local import LocalStore
from provevi import ProveviError

from .mcp_gateway import BrokerGatewaySession, BuiltinMcpHandler, McpGatewayError

if TYPE_CHECKING:
    from provcat import Snapshot

__all__ = [
    "DEFAULT_GREP_MAX_FILES",
    "DEFAULT_GREP_MAX_FILE_BYTES",
    "DEFAULT_GREP_MAX_FOLDERS",
    "DEFAULT_GREP_MAX_MATCHES",
    "DEFAULT_GREP_TIMEOUT_SECONDS",
    "DEFAULT_LIST_MAX_ENTRIES",
    "DEFAULT_READ_RANGE_MAX_BYTES",
    "DEFAULT_READ_RANGE_MAX_LINES",
    "DEFAULT_STAGE_MAX_BYTES",
    "PROVCAT_RO_BUILTIN_NAME",
    "PROVCAT_RO_TOOLS",
    "ProvcatReadOnlyMcp",
    "default_provcat_ro_manifest",
]

PROVCAT_RO_BUILTIN_NAME: str = "provcat-ro"
PROVCAT_RO_TOOLS: tuple[str, ...] = (
    "provcat.list",
    "provcat.stat",
    "provcat.read_range",
    "provcat.grep",
    "provcat.stage",
)

DEFAULT_LIST_MAX_ENTRIES: int = 1000
DEFAULT_READ_RANGE_MAX_LINES: int = 200
DEFAULT_READ_RANGE_MAX_BYTES: int = 65_536
DEFAULT_GREP_MAX_MATCHES: int = 50
DEFAULT_GREP_MAX_FILES: int = 200
DEFAULT_GREP_MAX_FOLDERS: int = 1000
DEFAULT_GREP_MAX_FILE_BYTES: int = 2 * 1024 * 1024
DEFAULT_GREP_TIMEOUT_SECONDS: float = 5.0
DEFAULT_STAGE_MAX_BYTES: int = 100 * 1024 * 1024

_MAX_PATTERN_CHARS = 512
_MAX_MATCH_LINE_CHARS = 500
_MAX_GREP_LINE_BYTES = 65_536
_READ_CHUNK_BYTES = 16_384
_BINARY_SNIFF_BYTES = 8192
_MAX_GREP_DEPTH = 16
_MAX_STAGE_DEPTH = 32
_SHA256_RE = re.compile(r"\A[0-9a-f]{64}\Z")

_REGEX_GREP_WORKER = """
import json, os, re, stat, sys
from pathlib import Path

def open_regular_ro(path: Path):
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(path, flags)
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise OSError("not a regular file")
    except Exception:
        os.close(fd)
        raise
    return os.fdopen(fd, "rb")

def iter_bounded_lines(path: Path, max_line_bytes: int):
    with open_regular_ro(path) as fh:
        line_no = 0
        while True:
            raw = fh.readline(max_line_bytes + 1)
            if not raw:
                break
            line_no += 1
            if len(raw) > max_line_bytes and not raw.endswith(b"\\n"):
                while True:
                    extra = fh.readline(max_line_bytes)
                    if not extra or extra.endswith(b"\\n"):
                        break
            yield line_no, raw[:max_line_bytes]

payload = json.loads(sys.stdin.read())
flags = 0 if payload["case_sensitive"] else re.IGNORECASE
compiled = re.compile(payload["pattern"], flags)
max_matches = int(payload["max_matches"])
max_line_bytes = int(payload["max_line_bytes"])
max_match_chars = int(payload["max_match_chars"])
matches = []
truncated = False
files_scanned = 0
for item in payload["files"]:
    if len(matches) >= max_matches:
        truncated = True
        break
    try:
        gen = iter_bounded_lines(Path(item["path"]), max_line_bytes)
        first = True
        for line_no, raw in gen:
            if first:
                files_scanned += 1
                first = False
            text_line = raw.decode("utf-8", errors="replace").rstrip("\\r\\n")
            if compiled.search(text_line):
                matches.append({"index": item["index"], "line": line_no, "text": text_line[:max_match_chars]})
                if len(matches) >= max_matches:
                    truncated = True
                    break
        if first:
            files_scanned += 1
    except OSError:
        continue
sys.stdout.write(json.dumps({"matches": matches, "truncated": truncated, "files_scanned": files_scanned}))
""".strip()


def _require_positive_int(name: str, value: int) -> int:
    """Validate that a handler configuration cap is a positive integer."""
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValueError(f"{name} must be a positive integer, got {value!r}")
    return value


def _require_positive_float(name: str, value: float) -> float:
    """Validate that a timeout configuration value is a finite positive number."""
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be a finite positive number, got {value!r}")
    return float(value)


def default_provcat_ro_manifest(
    name: str = PROVCAT_RO_BUILTIN_NAME,  # Logical MCP service name in mcp://org/domain/env/<name>
    *,
    allowed_callers: Sequence[str] = (),  # Optional fnmatch patterns matching caller project:// or app:// URIs
    max_response_bytes: int = 262_144,  # Maximum response size in bytes enforced by BrokerGateway
    rate_limit_rpm: int = 120,  # Maximum calls per rolling 60-second window per run
) -> McpManifest:  # Validated builtin_mcp manifest exposing the 5 read-only provcat tools
    """Build the canonical ``builtin_mcp`` manifest for the host ``provcat-ro`` service."""
    return McpManifest(
        name=name,
        kind="builtin_mcp",
        description="Built-in read-only provcat demand-paging MCP service",
        builtin=PROVCAT_RO_BUILTIN_NAME,
        policy=McpPolicyConfig(
            read_only=True,
            allowed_tools=PROVCAT_RO_TOOLS,
            allowed_callers=tuple(allowed_callers),
            max_response_bytes=max_response_bytes,
            rate_limit_rpm=rate_limit_rpm,
        ),
    )


def _normalize_uri_arg(arguments: Mapping[str, Any], key: str) -> tuple[str, Uri]:
    """Validate and parse a required catalog URI string argument."""
    raw = arguments.get(key)
    if not isinstance(raw, str) or not raw.strip():
        raise McpGatewayError(f"{key} must be a non-empty URI string", status_code=400, rpc_code=-32602)
    clean = raw.strip()
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in clean):
        raise McpGatewayError(f"{key} contains invalid control characters", status_code=400, rpc_code=-32602)
    try:
        parsed = parse(clean)
    except UriError as exc:
        raise McpGatewayError(f"invalid catalog URI for {key}: {exc}", status_code=400, rpc_code=-32602) from None
    return str(parsed), parsed


def _check_int_arg(
    arguments: Mapping[str, Any],
    key: str,
    *,
    default: int,
    minimum: int,
    maximum: int,
) -> int:
    """Validate an optional bounded integer argument, rejecting booleans and out-of-range values."""
    raw = arguments.get(key)
    if raw is None:
        return default
    if isinstance(raw, bool) or not isinstance(raw, int):
        raise McpGatewayError(f"{key} must be an integer", status_code=400, rpc_code=-32602)
    if raw < minimum or raw > maximum:
        raise McpGatewayError(f"{key} must be between {minimum} and {maximum}", status_code=400, rpc_code=-32602)
    return raw


def _check_bool_arg(arguments: Mapping[str, Any], key: str, *, default: bool) -> bool:
    """Validate an optional boolean argument."""
    raw = arguments.get(key)
    if raw is None:
        return default
    if not isinstance(raw, bool):
        raise McpGatewayError(f"{key} must be a boolean", status_code=400, rpc_code=-32602)
    return raw


def _prefix_matches(uri: str, prefix: str) -> bool:
    """Return True when selectorless uri equals or descends from selectorless prefix."""
    clean_uri = uri.split("?", 1)[0].rstrip("/")
    clean_prefix = prefix.split("?", 1)[0].strip()
    if not clean_prefix:
        return False
    if clean_prefix.endswith("://"):
        return clean_uri.startswith(clean_prefix)
    trimmed = clean_prefix.rstrip("/")
    return clean_uri == trimmed or clean_uri.startswith(trimmed + "/")


def _child_uri_for_entry(parent_uri: Uri, entry_uri: Uri) -> str:
    """Map a physical listed Entry URI back onto parent_uri's logical namespace when possible."""
    if not entry_uri.segments:
        return str(entry_uri)
    leaf = entry_uri.segments[-1]
    try:
        child = parent_uri.without_selector().child(leaf)
    except UriError:
        return str(entry_uri)
    if parent_uri.selector is not None:
        child = child.with_selector(parent_uri.selector)
    return str(child)


def _raise_walk_error(exc: OSError) -> None:
    """Fail closed when os.walk cannot read a directory."""
    raise exc


def _open_regular_readonly(path: Path) -> Any:
    """Open path read-only with O_NOFOLLOW and require a regular file via fstat."""
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(path, flags)
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise OSError(f"{path} is not a regular file")
    except Exception:
        os.close(fd)
        raise
    return os.fdopen(fd, "rb")


def _path_total_bytes(path: Path) -> int:
    """Compute total byte size of a plain file or directory tree without following symlinks."""
    try:
        st = path.lstat()
        if stat.S_ISLNK(st.st_mode):
            raise McpGatewayError("snapshot path must not be a symlink", status_code=500, rpc_code=-32002)
        if stat.S_ISREG(st.st_mode):
            return st.st_size
        total = 0
        for root, dirs, files in os.walk(path, followlinks=False, onerror=_raise_walk_error):
            root_p = Path(root)
            for d in dirs:
                if (root_p / d).is_symlink():
                    raise McpGatewayError("snapshot directory contains a symlink", status_code=500, rpc_code=-32002)
            for f in files:
                fp = root_p / f
                if fp.is_symlink():
                    raise McpGatewayError("snapshot directory contains a symlink", status_code=500, rpc_code=-32002)
                total += fp.stat().st_size
        return total
    except McpGatewayError:
        raise
    except OSError as exc:
        raise McpGatewayError(f"failed to inspect snapshot bytes: {exc}", status_code=500, rpc_code=-32002) from None


def _safe_chmod(path: Path, mode: int) -> None:
    """Best-effort chmod on a non-symlink path during temporary cleanup."""
    if not path.is_symlink():
        with contextlib.suppress(OSError):
            os.chmod(path, mode)


def _cleanup_readonly_path(path: Path) -> None:
    """Thaw read-only permissions and remove a temporary staged file or directory."""
    if not path.exists() and not path.is_symlink():
        return
    if path.is_symlink() or path.is_file():
        _safe_chmod(path, stat.S_IRUSR | stat.S_IWUSR)
        path.unlink(missing_ok=True)
        return
    for root, dirs, files in os.walk(path, topdown=True, followlinks=False):
        root_p = Path(root)
        _safe_chmod(root_p, stat.S_IRWXU)
        for d in dirs:
            _safe_chmod(root_p / d, stat.S_IRWXU)
        for f in files:
            _safe_chmod(root_p / f, stat.S_IRUSR | stat.S_IWUSR)
    shutil.rmtree(path, ignore_errors=True)


def _is_binary_file(path: Path) -> bool:
    """Return True when the leading chunk of path contains a NUL byte."""
    with _open_regular_readonly(path) as fh:
        sample = fh.read(_BINARY_SNIFF_BYTES)
    return b"\x00" in sample


def _clip_utf8_to_bytes(text: str, max_bytes: int) -> str:
    """Trim characters from the end of text so its UTF-8 encoding never exceeds max_bytes."""
    encoded = text.encode("utf-8")
    if len(encoded) <= max_bytes:
        return text
    return encoded[:max_bytes].decode("utf-8", errors="ignore")


def _read_bounded_line_range(
    path: Path,
    *,
    offset_line: int,
    limit_lines: int,
    max_bytes: int,
) -> tuple[str, int, int, int | None, bool]:
    """Stream lines [offset_line, offset_line + limit_lines) within max_bytes using O(max_bytes) RAM."""
    with _open_regular_readonly(path) as fh:
        buf = b""
        eof_stream = False
        cur_line = 1

        # Phase A: skip lines before offset_line in fixed chunks without buffering long lines.
        while cur_line < offset_line:
            chunk = fh.read(_READ_CHUNK_BYTES)
            if not chunk:
                return "", 0, 0, None, False
            nl_count = chunk.count(b"\n")
            if cur_line + nl_count < offset_line:
                cur_line += nl_count
                continue
            needed = offset_line - cur_line
            pos = -1
            for _ in range(needed):
                pos = chunk.find(b"\n", pos + 1)
            buf = chunk[pos + 1 :]
            cur_line = offset_line
            break

        # Phase B: collect bounded lines starting at offset_line.
        lines: list[str] = []
        used_bytes = 0
        truncated = False
        eof = True
        next_offset: int | None = None

        while True:
            if not buf and not eof_stream:
                more = fh.read(_READ_CHUNK_BYTES)
                if more:
                    buf = more
                else:
                    eof_stream = True
            if not buf:
                break
            if len(lines) >= limit_lines:
                truncated = True
                eof = False
                next_offset = offset_line + len(lines)
                break

            remaining = max_bytes - used_bytes
            line_parts: list[bytes] = []
            line_len = 0
            found_nl = False
            over_limit = False

            while True:
                nl_idx = buf.find(b"\n")
                if nl_idx != -1:
                    seg = buf[: nl_idx + 1]
                    if line_len + len(seg) > remaining:
                        take = max(0, remaining - line_len)
                        line_parts.append(seg[:take])
                        over_limit = True
                    else:
                        line_parts.append(seg)
                        buf = buf[nl_idx + 1 :]
                        found_nl = True
                    break
                if line_len + len(buf) > remaining:
                    take = max(0, remaining - line_len)
                    line_parts.append(buf[:take])
                    over_limit = True
                    break
                line_parts.append(buf)
                line_len += len(buf)
                buf = b""
                more = fh.read(_READ_CHUNK_BYTES)
                if not more:
                    eof_stream = True
                    found_nl = True
                    break
                buf = more

            raw_piece = b"".join(line_parts)
            decoded = raw_piece.decode("utf-8", errors="replace")
            line_bytes = len(decoded.encode("utf-8"))
            if over_limit or used_bytes + line_bytes > max_bytes:
                if not lines:
                    clipped = _clip_utf8_to_bytes(decoded, max_bytes)
                    if clipped:
                        lines.append(clipped)
                        used_bytes = len(clipped.encode("utf-8"))
                    next_offset = offset_line + 1
                else:
                    next_offset = offset_line + len(lines)
                truncated = True
                eof = False
                break

            lines.append(decoded)
            used_bytes += line_bytes
            if not found_nl:  # pragma: no cover - defensive guard
                break

    text = "".join(lines)
    return text, len(lines), used_bytes, (next_offset if not eof else None), truncated


def _iter_bounded_grep_lines(path: Path) -> Any:
    """Yield (line_no, raw_bytes_capped) pairs without buffering unbounded single lines."""
    with _open_regular_readonly(path) as fh:
        line_no = 0
        while True:
            raw = fh.readline(_MAX_GREP_LINE_BYTES + 1)
            if not raw:
                break
            line_no += 1
            if len(raw) > _MAX_GREP_LINE_BYTES and not raw.endswith(b"\n"):
                while True:
                    extra = fh.readline(_MAX_GREP_LINE_BYTES)
                    if not extra or extra.endswith(b"\n"):
                        break
            yield line_no, raw[:_MAX_GREP_LINE_BYTES]


def _tool_descriptors() -> list[dict[str, Any]]:
    """Return the five MCP tool descriptors exposed by ProvcatReadOnlyMcp."""
    return [
        {
            "name": "provcat.list",
            "description": "List catalog entries and versions under an allowed URI prefix.",
            "inputSchema": {
                "type": "object",
                "properties": {"uri_prefix": {"type": "string", "description": "Allowed catalog folder URI prefix"}},
                "required": ["uri_prefix"],
                "additionalProperties": False,
            },
        },
        {
            "name": "provcat.stat",
            "description": "Inspect kind, byte size, version, and commit pin for one URI without fetching bytes.",
            "inputSchema": {
                "type": "object",
                "properties": {"uri": {"type": "string", "description": "Allowed catalog file or folder URI"}},
                "required": ["uri"],
                "additionalProperties": False,
            },
        },
        {
            "name": "provcat.read_range",
            "description": "Read a bounded line and byte slice from a pinned text artifact and record paged lineage.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "uri": {"type": "string", "description": "Allowed catalog file URI"},
                    "offset_line": {"type": "integer", "minimum": 1, "default": 1},
                    "limit_lines": {"type": "integer", "minimum": 1, "default": DEFAULT_READ_RANGE_MAX_LINES},
                    "max_bytes": {"type": "integer", "minimum": 1, "default": DEFAULT_READ_RANGE_MAX_BYTES},
                },
                "required": ["uri"],
                "additionalProperties": False,
            },
        },
        {
            "name": "provcat.grep",
            "description": "Search pinned text files host-side under an allowed URI prefix and record matched lineage.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "uri_prefix": {"type": "string", "description": "Allowed catalog file or folder URI"},
                    "pattern": {"type": "string", "description": "Regex or fixed-string search pattern"},
                    "max_matches": {"type": "integer", "minimum": 1, "default": DEFAULT_GREP_MAX_MATCHES},
                    "fixed_string": {"type": "boolean", "default": False},
                    "case_sensitive": {"type": "boolean", "default": True},
                },
                "required": ["uri_prefix", "pattern"],
                "additionalProperties": False,
            },
        },
        {
            "name": "provcat.stage",
            "description": "Materialize a pinned artifact read-only into /paged/<digest> and record paged lineage.",
            "inputSchema": {
                "type": "object",
                "properties": {"uri": {"type": "string", "description": "Allowed catalog file or folder URI"}},
                "required": ["uri"],
                "additionalProperties": False,
            },
        },
    ]


class ProvcatReadOnlyMcp(BuiltinMcpHandler):
    """Built-in read-only ``provcat`` WebMCP handler for demand-paged catalog access.

    Pair this handler with ``ResourceBroker`` so immutable ``?at=commit:`` and
    ``?at=version:`` pins authorize cleanly for staged folders and files.
    """

    def __init__(
        self,
        catalog: Catalog,  # Host provcat Catalog resolving allowed URIs
        *,
        paged_dirs: Mapping[str, Path] | None = None,  # Optional execution_id -> host /paged directory mapping
        allowed_uri_prefixes: Sequence[str] = (),  # Optional extra URI prefixes restricting all provcat-ro calls
        max_list_entries: int = DEFAULT_LIST_MAX_ENTRIES,  # Maximum entries returned by provcat.list
        max_lines: int = 1000,  # Hard upper bound on limit_lines for provcat.read_range
        max_read_bytes: int = 196_608,  # Hard upper bound on max_bytes for provcat.read_range
        max_grep_matches: int = 200,  # Hard upper bound on max_matches for provcat.grep
        max_grep_files: int = DEFAULT_GREP_MAX_FILES,  # Maximum files scanned per provcat.grep call
        max_grep_folders: int = DEFAULT_GREP_MAX_FOLDERS,  # Maximum folders visited per provcat.grep call
        max_grep_file_bytes: int = DEFAULT_GREP_MAX_FILE_BYTES,  # Skip files larger than this in provcat.grep
        grep_timeout_seconds: float = DEFAULT_GREP_TIMEOUT_SECONDS,  # Wall-clock timeout for regex provcat.grep
        max_stage_bytes: int = DEFAULT_STAGE_MAX_BYTES,  # Maximum artifact size materialized by provcat.stage
    ) -> None:
        self.catalog = catalog
        self.allowed_uri_prefixes = tuple(p.strip() for p in allowed_uri_prefixes if p and p.strip())
        self.max_list_entries = _require_positive_int("max_list_entries", max_list_entries)
        self.max_lines = _require_positive_int("max_lines", max_lines)
        self.max_read_bytes = _require_positive_int("max_read_bytes", max_read_bytes)
        self.max_grep_matches = _require_positive_int("max_grep_matches", max_grep_matches)
        self.max_grep_files = _require_positive_int("max_grep_files", max_grep_files)
        self.max_grep_folders = _require_positive_int("max_grep_folders", max_grep_folders)
        self.max_grep_file_bytes = _require_positive_int("max_grep_file_bytes", max_grep_file_bytes)
        self.grep_timeout_seconds = _require_positive_float("grep_timeout_seconds", grep_timeout_seconds)
        self.max_stage_bytes = _require_positive_int("max_stage_bytes", max_stage_bytes)
        self._lock = threading.Lock()
        self._stage_lock = threading.Lock()
        self._paged_dirs: dict[str, Path] = {}
        if paged_dirs:
            for exec_id, pdir in paged_dirs.items():
                self.bind_paged_dir(exec_id, pdir)

    def bind_paged_dir(
        self,
        execution_id: str,  # Execution identifier matching BrokerGatewaySession.execution_id
        paged_dir: Path,  # Host directory mounted read-only inside the sandbox at /paged
    ) -> None:  # Binds paged_dir for provcat.stage calls on execution_id
        """Register the host ``/paged`` staging directory for one active run."""
        target = Path(paged_dir)
        if target.is_symlink():
            raise McpGatewayError(f"paged_dir must not be a symlink: {target}", status_code=500)
        with self._lock:
            self._paged_dirs[execution_id] = target

    def unbind_paged_dir(
        self,
        execution_id: str,  # Execution identifier to detach when the run finishes
    ) -> None:  # Removes the execution's paged_dir binding
        """Remove the host ``/paged`` staging directory binding for a finished run."""
        with self._lock:
            self._paged_dirs.pop(execution_id, None)

    def _get_paged_dir(self, execution_id: str) -> Path:
        """Look up the bound host /paged directory for execution_id."""
        with self._lock:
            pdir = self._paged_dirs.get(execution_id)
        if pdir is None:
            raise McpGatewayError(
                "provcat.stage requires a /paged mount bound to this execution", status_code=400, rpc_code=-32003
            )
        if pdir.is_symlink():
            raise McpGatewayError(f"paged_dir must not be a symlink: {pdir}", status_code=500)
        return pdir

    def _check_no_local_symlinks(self, parsed: Uri) -> None:
        """Reject any symlink component along unpinned LocalStore paths (file:// and rooted local://)."""
        stores = getattr(self.catalog, "stores", None)
        if not isinstance(stores, Mapping):
            return
        if parsed.scheme in stores:
            physical = parsed
        else:
            resolver = getattr(self.catalog, "resolver", None)
            if resolver is None:
                return
            try:
                physical = resolver.resolve(parsed).physical
            except ProvcatError:
                return
        if physical.selector is not None:
            return
        store = stores.get(physical.scheme)
        if not isinstance(store, LocalStore):
            return
        root_opt = store.options.get("root")
        cur = Path(root_opt).expanduser().resolve() if root_opt else Path("/")
        for idx, seg in enumerate(physical.segments):
            cur = cur / seg
            if cur.is_symlink():
                if not root_opt and idx == 0 and sys.platform == "darwin" and str(cur) in ("/tmp", "/var", "/etc"):
                    cur = cur.resolve()  # pragma: no cover - macOS root OS alias
                    continue  # pragma: no cover - macOS root OS alias
                raise McpGatewayError(
                    f"symlink component rejected in catalog path: {parsed}",
                    status_code=403,
                    rpc_code=-32001,
                )

    def _check_scope_policy(self, session: BrokerGatewaySession, uri: str, parsed: Uri) -> None:
        """Enforce layered ProfilePolicy allowed_schemes, allowed_uri_prefixes, metadata, and symlink checks."""
        if ".provcat" in parsed.segments:
            raise McpGatewayError(
                "access denied for internal catalog metadata .provcat", status_code=403, rpc_code=-32001
            )
        for prof in session.broker.effective_profiles():
            try:
                prof.check_uri_scheme(parsed.scheme)
            except ProveviError as exc:
                raise McpGatewayError(str(exc), status_code=403, rpc_code=-32001) from None
        if self.allowed_uri_prefixes and not any(_prefix_matches(uri, p) for p in self.allowed_uri_prefixes):
            raise McpGatewayError(
                f"URI {uri!r} is outside provcat-ro allowed_uri_prefixes", status_code=403, rpc_code=-32001
            )
        self._check_no_local_symlinks(parsed)

    def _authorize_uri(self, session: BrokerGatewaySession, uri: str, parsed: Uri, *, tool_name: str) -> None:
        """Enforce scope policy and record an authoritative Broker pinned_read grant under session lock."""
        self._check_scope_policy(session, uri, parsed)
        session.request_access(uri, "pinned_read", purpose=f"provcat_ro:{tool_name}")

    def _child_allowed(self, session: BrokerGatewaySession, child_uri: str) -> bool:
        """Return True when child_uri passes scope policy and broker.decide without emitting noise."""
        try:
            parsed = parse(child_uri)
            self._check_scope_policy(session, child_uri, parsed)
        except (UriError, McpGatewayError):
            return False
        return session.broker.decide(session.ctx, child_uri, "pinned_read", "provcat_ro:child").granted

    def _record_paged_input(
        self,
        session: BrokerGatewaySession,
        snap: Snapshot,
        *,
        agent_path: str,
        name: str,
        logical_uri: str | None = None,
        extra: Mapping[str, Any] | None = None,
    ) -> None:
        """Emit an observed input_staged event with role='paged' indexed by SqliteStore.runs_reading()."""
        data: dict[str, Any] = {
            "name": name,
            "sha256": snap.digest,
            "kind": snap.kind,
            "role": "paged",
            "agent_path": agent_path,
        }
        if extra:
            data.update(extra)
        ref_logical = logical_uri if logical_uri is not None else str(snap.uri)
        session.emit_observed(
            "input_staged",
            "ProvcatReadOnlyMcp",
            refs=[ref_logical, str(snap.pinned)],
            data=data,
        )

    def _record_context_event(
        self,
        session: BrokerGatewaySession,
        *,
        refs: list[str],
        data: dict[str, Any],
    ) -> None:
        """Emit an observed context_resolved event for catalog list and stat lookups."""
        session.emit_observed(
            "context_resolved",
            "ProvcatReadOnlyMcp",
            refs=refs,
            data=data,
        )

    def list_tools(
        self,
        session: BrokerGatewaySession,  # Active scoped run session
        manifest: McpManifest,  # Manifest for this built-in MCP server
    ) -> list[dict[str, Any]]:  # Tool descriptors for list, stat, read_range, grep, and stage
        """Return the five read-only ``provcat`` tool descriptors."""
        return _tool_descriptors()

    def call_tool(
        self,
        session: BrokerGatewaySession,  # Active scoped run session
        manifest: McpManifest,  # Manifest for this built-in MCP server
        tool_name: str,  # Authorized provcat.* tool name
        arguments: Mapping[str, Any],  # Validated tool arguments mapping
    ) -> dict[str, Any]:  # Structured MCP tool result dictionary
        """Dispatch one authorized ``provcat-ro`` tool call."""
        if tool_name == "provcat.list":
            return self._do_list(session, arguments)
        if tool_name == "provcat.stat":
            return self._do_stat(session, arguments)
        if tool_name == "provcat.read_range":
            return self._do_read_range(session, arguments)
        if tool_name == "provcat.grep":
            return self._do_grep(session, arguments)
        if tool_name == "provcat.stage":
            return self._do_stage(session, arguments)
        raise McpGatewayError(f"unknown provcat-ro tool {tool_name!r}", status_code=400, rpc_code=-32601)

    def _do_list(self, session: BrokerGatewaySession, arguments: Mapping[str, Any]) -> dict[str, Any]:
        """List direct catalog children under an authorized URI prefix."""
        uri_prefix, parsed = _normalize_uri_arg(arguments, "uri_prefix")
        self._authorize_uri(session, uri_prefix, parsed, tool_name="provcat.list")
        try:
            raw_entries = self.catalog.list(uri_prefix)
        except (NotFound, FileNotFoundError) as exc:
            raise McpGatewayError(f"catalog prefix not found: {exc}", status_code=404, rpc_code=-32002) from None
        except (ProvcatError, OSError) as exc:
            raise McpGatewayError(f"catalog list error: {exc}", status_code=502, rpc_code=-32002) from None

        entries: list[dict[str, Any]] = []
        truncated = False
        for entry in raw_entries:
            child_uri = _child_uri_for_entry(parsed, entry.uri)
            if not self._child_allowed(session, child_uri):
                continue
            if len(entries) >= self.max_list_entries:
                truncated = True
                break
            name = entry.uri.segments[-1] if entry.uri.segments else str(entry.uri)
            entries.append(
                {
                    "name": name,
                    "uri": child_uri,
                    "kind": entry.kind,
                    "size": entry.size,
                    "version": entry.version,
                }
            )
        self._record_context_event(
            session,
            refs=[uri_prefix],
            data={
                "operation": "provcat.list",
                "uri_prefix": uri_prefix,
                "count": len(entries),
                "truncated": truncated,
            },
        )
        return {"uri_prefix": uri_prefix, "entries": entries, "count": len(entries), "truncated": truncated}

    def _stat_or_raise(self, uri: str) -> Any:
        """Call catalog.stat(uri) and translate NotFound/ProvcatError/OSError into McpGatewayError."""
        try:
            return self.catalog.stat(uri)
        except (NotFound, FileNotFoundError) as exc:
            raise McpGatewayError(f"catalog URI not found: {exc}", status_code=404, rpc_code=-32002) from None
        except (ProvcatError, OSError) as exc:
            raise McpGatewayError(f"catalog stat error: {exc}", status_code=502, rpc_code=-32002) from None

    def _snapshot_or_raise(self, uri: str) -> Snapshot:
        """Call catalog.snapshot(uri) and translate NotFound/ProvcatError/OSError into McpGatewayError."""
        try:
            return self.catalog.snapshot(uri)
        except (NotFound, FileNotFoundError) as exc:
            raise McpGatewayError(f"catalog URI not found: {exc}", status_code=404, rpc_code=-32002) from None
        except (ProvcatError, OSError) as exc:
            raise McpGatewayError(f"catalog snapshot error: {exc}", status_code=502, rpc_code=-32002) from None

    def _do_stat(self, session: BrokerGatewaySession, arguments: Mapping[str, Any]) -> dict[str, Any]:
        """Inspect entry metadata and commit pin for one URI without fetching bytes."""
        uri, parsed = _normalize_uri_arg(arguments, "uri")
        self._authorize_uri(session, uri, parsed, tool_name="provcat.stat")
        entry = self._stat_or_raise(uri)

        pinned: str | None = None
        try:
            pinned = str(self.catalog.pin(uri))
        except ProvcatError:
            pinned = None

        refs = [uri] + ([pinned] if pinned else [])
        self._record_context_event(
            session,
            refs=refs,
            data={
                "operation": "provcat.stat",
                "uri": uri,
                "pinned": pinned,
                "kind": entry.kind,
                "size": entry.size,
                "version": entry.version,
            },
        )
        return {
            "uri": uri,
            "pinned": pinned,
            "kind": entry.kind,
            "size": entry.size,
            "version": entry.version,
        }

    def _do_read_range(self, session: BrokerGatewaySession, arguments: Mapping[str, Any]) -> dict[str, Any]:
        """Read a bounded line/byte slice from a pinned file and record paged lineage."""
        uri, parsed = _normalize_uri_arg(arguments, "uri")
        offset_line = _check_int_arg(arguments, "offset_line", default=1, minimum=1, maximum=10_000_000)
        limit_lines = _check_int_arg(
            arguments,
            "limit_lines",
            default=min(DEFAULT_READ_RANGE_MAX_LINES, self.max_lines),
            minimum=1,
            maximum=self.max_lines,
        )
        max_bytes = _check_int_arg(
            arguments,
            "max_bytes",
            default=min(DEFAULT_READ_RANGE_MAX_BYTES, self.max_read_bytes),
            minimum=1,
            maximum=self.max_read_bytes,
        )
        self._authorize_uri(session, uri, parsed, tool_name="provcat.read_range")
        entry = self._stat_or_raise(uri)
        if entry.kind != "file":
            raise McpGatewayError(f"provcat.read_range requires a file URI, got {entry.kind!r}", status_code=400)

        snap = self._snapshot_or_raise(uri)
        if snap.path.is_symlink():
            raise McpGatewayError("snapshot path must not be a symlink", status_code=500, rpc_code=-32002)
        if snap.kind != "file":
            raise McpGatewayError(f"provcat.read_range requires a file URI, got {snap.kind!r}", status_code=400)

        try:
            text, lines_returned, used_bytes, next_offset, truncated = _read_bounded_line_range(
                snap.path,
                offset_line=offset_line,
                limit_lines=limit_lines,
                max_bytes=max_bytes,
            )
        except OSError as exc:
            raise McpGatewayError(f"failed to read snapshot file: {exc}", status_code=500, rpc_code=-32002) from None

        if lines_returned > 0:
            self._record_paged_input(
                session,
                snap,
                agent_path="paged:read_range",
                name=snap.path.name,
                extra={
                    "offset_line": offset_line,
                    "limit_lines": limit_lines,
                    "lines_returned": lines_returned,
                    "bytes_returned": used_bytes,
                },
            )
        else:
            self._record_context_event(
                session,
                refs=[str(snap.uri), str(snap.pinned)],
                data={
                    "operation": "provcat.read_range",
                    "uri": str(snap.uri),
                    "pinned": str(snap.pinned),
                    "offset_line": offset_line,
                    "lines_returned": 0,
                    "bytes_returned": 0,
                },
            )
        return {
            "uri": str(snap.uri),
            "pinned": str(snap.pinned),
            "sha256": snap.digest,
            "offset_line": offset_line,
            "lines_returned": lines_returned,
            "bytes_returned": used_bytes,
            "next_offset_line": next_offset,
            "truncated": truncated,
            "text": text,
        }

    def _collect_grep_files(
        self, session: BrokerGatewaySession, root_uri: str, root_parsed: Uri
    ) -> tuple[list[str], bool]:
        """Collect up to max_grep_files authorized file URIs under root_uri."""
        root_entry = self._stat_or_raise(root_uri)
        if root_entry.kind == "file":
            if root_entry.size is not None and root_entry.size > self.max_grep_file_bytes:
                return [], False
            return [root_uri], False

        file_uris: list[str] = []
        capped = False
        queue: deque[tuple[str, Uri, int]] = deque([(root_uri, root_parsed, 0)])
        seen_folders: set[str] = {root_uri}
        folders_visited = 0
        while queue:
            cur_uri, cur_parsed, depth = queue.popleft()
            if depth > _MAX_GREP_DEPTH:
                capped = True
                continue
            if folders_visited >= self.max_grep_folders:
                capped = True
                break
            folders_visited += 1
            try:
                children = self.catalog.list(cur_uri)
            except (ProvcatError, OSError):
                continue
            for entry in children:
                child_uri = _child_uri_for_entry(cur_parsed, entry.uri)
                if not self._child_allowed(session, child_uri):
                    continue
                if entry.kind == "folder":
                    if child_uri not in seen_folders:
                        seen_folders.add(child_uri)
                        queue.append((child_uri, parse(child_uri), depth + 1))
                elif entry.kind == "file":
                    if entry.size is not None and entry.size > self.max_grep_file_bytes:
                        continue
                    if len(file_uris) >= self.max_grep_files:
                        capped = True
                        break
                    file_uris.append(child_uri)
            if capped:
                break
        return file_uris, capped

    def _grep_regex_isolated(
        self,
        candidates: list[Snapshot],
        *,
        pattern: str,
        case_sensitive: bool,
        max_matches: int,
    ) -> tuple[list[tuple[int, int, str]], int, bool]:
        """Run untrusted regex search in an isolated Python subprocess with a hard timeout."""
        worker_input = json.dumps(
            {
                "pattern": pattern,
                "case_sensitive": case_sensitive,
                "max_matches": max_matches,
                "max_line_bytes": _MAX_GREP_LINE_BYTES,
                "max_match_chars": _MAX_MATCH_LINE_CHARS,
                "files": [{"index": i, "path": str(snap.path)} for i, snap in enumerate(candidates)],
            }
        )
        worker_env = {k: v for k, v in os.environ.items() if k in ("LANG", "LC_ALL", "LC_CTYPE", "SYSTEMROOT")}
        try:
            proc = subprocess.run(
                [sys.executable, "-I", "-c", _REGEX_GREP_WORKER],
                input=worker_input,
                capture_output=True,
                text=True,
                timeout=self.grep_timeout_seconds,
                env=worker_env,
                check=False,
            )
        except subprocess.TimeoutExpired:
            raise McpGatewayError(
                f"provcat.grep regex timed out after {self.grep_timeout_seconds}s",
                status_code=408,
                rpc_code=-32002,
            ) from None
        except OSError as exc:
            raise McpGatewayError(
                f"provcat.grep worker launch failed: {exc}", status_code=500, rpc_code=-32002
            ) from None
        if proc.returncode != 0:
            raise McpGatewayError("provcat.grep worker failed", status_code=500, rpc_code=-32002)
        try:
            parsed_out = json.loads(proc.stdout)
        except ValueError:
            raise McpGatewayError(
                "provcat.grep worker returned invalid output", status_code=500, rpc_code=-32002
            ) from None
        hits = [(int(m["index"]), int(m["line"]), str(m["text"])) for m in parsed_out.get("matches", ())]
        return hits, int(parsed_out.get("files_scanned", 0)), bool(parsed_out.get("truncated", False))

    def _do_grep(self, session: BrokerGatewaySession, arguments: Mapping[str, Any]) -> dict[str, Any]:
        """Search pinned text files host-side under an allowed prefix and record matched lineage."""
        uri_prefix, parsed = _normalize_uri_arg(arguments, "uri_prefix")
        raw_pattern = arguments.get("pattern")
        if not isinstance(raw_pattern, str) or not raw_pattern:
            raise McpGatewayError("pattern must be a non-empty string", status_code=400, rpc_code=-32602)
        if len(raw_pattern) > _MAX_PATTERN_CHARS:
            raise McpGatewayError(
                f"pattern length exceeds maximum ({_MAX_PATTERN_CHARS} chars)", status_code=400, rpc_code=-32602
            )
        max_matches = _check_int_arg(
            arguments,
            "max_matches",
            default=min(DEFAULT_GREP_MAX_MATCHES, self.max_grep_matches),
            minimum=1,
            maximum=self.max_grep_matches,
        )
        fixed_string = _check_bool_arg(arguments, "fixed_string", default=False)
        case_sensitive = _check_bool_arg(arguments, "case_sensitive", default=True)

        if not fixed_string:
            flags = 0 if case_sensitive else re.IGNORECASE
            try:
                re.compile(raw_pattern, flags)
            except re.error as exc:
                raise McpGatewayError(f"invalid grep pattern: {exc}", status_code=400, rpc_code=-32602) from None

        self._authorize_uri(session, uri_prefix, parsed, tool_name="provcat.grep")
        file_uris, truncated = self._collect_grep_files(session, uri_prefix, parsed)

        candidates: list[Snapshot] = []
        for furi in file_uris:
            try:
                snap = self.catalog.snapshot(furi)
            except (ProvcatError, OSError):
                continue
            try:
                if snap.kind != "file" or snap.path.is_symlink() or snap.path.stat().st_size > self.max_grep_file_bytes:
                    continue
                if _is_binary_file(snap.path):
                    continue
            except OSError:
                continue
            candidates.append(snap)

        matches: list[dict[str, Any]] = []
        files_scanned = 0
        per_file_counts: dict[int, int] = {}

        if candidates:
            if fixed_string:
                needle = raw_pattern if case_sensitive else raw_pattern.lower()
                for idx, snap in enumerate(candidates):
                    if len(matches) >= max_matches:
                        truncated = True
                        break
                    try:
                        lines_iter = iter(_iter_bounded_grep_lines(snap.path))
                        first = next(lines_iter, None)
                        files_scanned += 1
                        if first is not None:
                            for line_no, raw_line in itertools.chain((first,), lines_iter):
                                text_line = raw_line.decode("utf-8", errors="replace").rstrip("\r\n")
                                haystack = text_line if case_sensitive else text_line.lower()
                                if needle in haystack:
                                    matches.append(
                                        {
                                            "uri": str(snap.uri),
                                            "pinned": str(snap.pinned),
                                            "sha256": snap.digest,
                                            "line": line_no,
                                            "text": text_line[:_MAX_MATCH_LINE_CHARS],
                                        }
                                    )
                                    per_file_counts[idx] = per_file_counts.get(idx, 0) + 1
                                    if len(matches) >= max_matches:
                                        truncated = True
                                        break
                    except OSError:
                        continue
            else:
                hits, scanned, worker_trunc = self._grep_regex_isolated(
                    candidates,
                    pattern=raw_pattern,
                    case_sensitive=case_sensitive,
                    max_matches=max_matches,
                )
                files_scanned = scanned
                truncated = truncated or worker_trunc
                for idx, line_no, text_line in hits:
                    snap = candidates[idx]
                    matches.append(
                        {
                            "uri": str(snap.uri),
                            "pinned": str(snap.pinned),
                            "sha256": snap.digest,
                            "line": line_no,
                            "text": text_line,
                        }
                    )
                    per_file_counts[idx] = per_file_counts.get(idx, 0) + 1

        for idx in per_file_counts:
            child_uri = str(candidates[idx].uri)
            if child_uri != uri_prefix:
                session.request_access(child_uri, "pinned_read", purpose="provcat_ro:provcat.grep_match")
        for idx, count in per_file_counts.items():
            snap = candidates[idx]
            self._record_paged_input(
                session,
                snap,
                agent_path="paged:grep",
                name=snap.path.name,
                extra={"match_count": count, "pattern": raw_pattern},
            )

        self._record_context_event(
            session,
            refs=[uri_prefix],
            data={
                "operation": "provcat.grep",
                "uri_prefix": uri_prefix,
                "pattern": raw_pattern,
                "files_scanned": files_scanned,
                "match_count": len(matches),
                "truncated": truncated,
            },
        )
        return {
            "uri_prefix": uri_prefix,
            "pattern": raw_pattern,
            "matches": matches,
            "match_count": len(matches),
            "files_scanned": files_scanned,
            "truncated": truncated,
        }

    def _verify_folder_stage_allowed(self, session: BrokerGatewaySession, root_uri: str, root_parsed: Uri) -> None:
        """Require every descendant of a staged folder to pass scope policy and broker authorization."""
        queue: deque[tuple[str, Uri, int]] = deque([(root_uri, root_parsed, 0)])
        seen_folders: set[str] = {root_uri}
        known_bytes = 0
        while queue:
            cur_uri, cur_parsed, depth = queue.popleft()
            if depth > _MAX_STAGE_DEPTH:
                raise McpGatewayError(
                    f"folder depth exceeds provcat.stage limit ({_MAX_STAGE_DEPTH})",
                    status_code=413,
                    rpc_code=-32002,
                )
            try:
                children = self.catalog.list(cur_uri)
            except (ProvcatError, OSError) as exc:
                raise McpGatewayError(
                    f"catalog list error during stage check: {exc}", status_code=502, rpc_code=-32002
                ) from None
            for entry in children:
                child_uri = _child_uri_for_entry(cur_parsed, entry.uri)
                if not self._child_allowed(session, child_uri):
                    raise McpGatewayError(
                        f"access denied for folder descendant {child_uri}",
                        status_code=403,
                        rpc_code=-32001,
                    )
                if entry.kind == "folder":
                    if child_uri not in seen_folders:
                        seen_folders.add(child_uri)
                        queue.append((child_uri, parse(child_uri), depth + 1))
                elif entry.size is not None:
                    known_bytes += entry.size
                    if known_bytes > self.max_stage_bytes:
                        raise McpGatewayError(
                            f"folder size exceeds provcat.stage limit ({self.max_stage_bytes} bytes)",
                            status_code=413,
                            rpc_code=-32002,
                        )

    def _verify_snapshot_tree_allowed(
        self,
        session: BrokerGatewaySession,
        snap_path: Path,
        root_parsed: Uri,
    ) -> None:
        """Verify every materialized file and directory inside snap_path passes authorization before staging."""
        base = root_parsed.without_selector()
        try:
            walk_iter = os.walk(snap_path, followlinks=False, onerror=_raise_walk_error)
            for root, dirs, files in walk_iter:
                rel_root = Path(root).relative_to(snap_path)
                rel_prefix = () if rel_root == Path(".") else rel_root.parts
                if len(rel_prefix) > _MAX_STAGE_DEPTH:
                    raise McpGatewayError(
                        f"folder depth exceeds provcat.stage limit ({_MAX_STAGE_DEPTH})",
                        status_code=413,
                        rpc_code=-32002,
                    )
                for name in (*dirs, *files):
                    if name == ".provcat":
                        raise McpGatewayError(
                            "access denied for internal catalog metadata .provcat",
                            status_code=403,
                            rpc_code=-32001,
                        )
                    child = base
                    try:
                        for part in (*rel_prefix, name):
                            child = child.child(part)
                    except UriError:
                        raise McpGatewayError(
                            f"access denied for invalid folder descendant {name!r}",
                            status_code=403,
                            rpc_code=-32001,
                        ) from None
                    if root_parsed.selector is not None:
                        child = child.with_selector(root_parsed.selector)
                    child_str = str(child)
                    if not self._child_allowed(session, child_str):
                        raise McpGatewayError(
                            f"access denied for folder descendant {child_str}",
                            status_code=403,
                            rpc_code=-32001,
                        )
        except OSError as exc:
            raise McpGatewayError(
                f"failed to inspect snapshot folder: {exc}", status_code=500, rpc_code=-32002
            ) from None

    def _resolve_stage_pin(self, uri: str, parsed: Uri) -> tuple[str, Uri]:
        """Return a pinned stage URI only when the catalog resolver accepts the pin selector."""
        if parsed.selector is not None:
            return uri, parsed
        try:
            pinned = self.catalog.pin(uri)
        except ProvcatError:
            return uri, parsed
        stores = getattr(self.catalog, "stores", None)
        if isinstance(stores, Mapping) and parsed.scheme in stores:
            return str(pinned), pinned
        resolver = getattr(self.catalog, "resolver", None)
        candidate: Uri | None = None
        if pinned.selector is not None:
            candidate = parsed.with_selector(pinned.selector)
        elif isinstance(stores, Mapping):
            store = stores.get(pinned.scheme)
            if (
                store is not None
                and getattr(store, "commit", None) is not None
                and getattr(store, "refs_in_path", False)
                and pinned.segments
            ):
                candidate = parsed.with_selector(Selector("commit", pinned.segments[0]))
        if candidate is not None and resolver is not None:
            try:
                if resolver.resolve(candidate).physical == pinned:
                    return str(candidate), candidate
            except ProvcatError:
                return uri, parsed
        return uri, parsed

    def _do_stage(self, session: BrokerGatewaySession, arguments: Mapping[str, Any]) -> dict[str, Any]:
        """Materialize a pinned artifact read-only into /paged/<digest> and record paged lineage."""
        uri, parsed = _normalize_uri_arg(arguments, "uri")
        paged_dir = self._get_paged_dir(session.execution_id)
        self._authorize_uri(session, uri, parsed, tool_name="provcat.stage")

        stage_uri, stage_parsed = self._resolve_stage_pin(uri, parsed)
        entry = self._stat_or_raise(stage_uri)

        if entry.kind == "file":
            if entry.size is not None and entry.size > self.max_stage_bytes:
                raise McpGatewayError(
                    f"artifact size ({entry.size} bytes) exceeds provcat.stage limit ({self.max_stage_bytes} bytes)",
                    status_code=413,
                    rpc_code=-32002,
                )
        else:
            self._verify_folder_stage_allowed(session, stage_uri, stage_parsed)

        snap = self._snapshot_or_raise(stage_uri)

        if not isinstance(snap.digest, str) or not _SHA256_RE.fullmatch(snap.digest):
            raise McpGatewayError(f"invalid snapshot digest {snap.digest!r}", status_code=500, rpc_code=-32002)

        size_bytes = _path_total_bytes(snap.path)
        if size_bytes > self.max_stage_bytes:
            raise McpGatewayError(
                f"artifact size ({size_bytes} bytes) exceeds provcat.stage limit ({self.max_stage_bytes} bytes)",
                status_code=413,
                rpc_code=-32002,
            )

        is_dir_path = snap.path.is_dir()
        if (snap.kind == "folder") != is_dir_path:
            raise McpGatewayError(
                f"snapshot kind {snap.kind!r} does not match path type at {snap.path}",
                status_code=500,
                rpc_code=-32002,
            )
        if snap.kind == "folder" or is_dir_path:
            self._verify_snapshot_tree_allowed(session, snap.path, stage_parsed)

        with self._stage_lock:
            if paged_dir.is_symlink():
                raise McpGatewayError(f"paged_dir must not be a symlink: {paged_dir}", status_code=500)
            try:
                paged_dir.mkdir(parents=True, exist_ok=True)
            except OSError as exc:
                raise McpGatewayError(
                    f"failed to prepare paged directory: {exc}", status_code=500, rpc_code=-32002
                ) from None

            dest = paged_dir / snap.digest
            cached = False
            if dest.exists() or dest.is_symlink():
                if dest.is_symlink():
                    raise McpGatewayError(f"paged target must not be a symlink: {dest}", status_code=500)
                if (snap.kind == "file") != dest.is_file():
                    raise McpGatewayError(
                        f"existing paged artifact kind mismatch for {snap.digest}", status_code=500, rpc_code=-32002
                    )
                try:
                    existing_digest = tree_digest(dest)
                except (ProvcatError, OSError) as exc:
                    raise McpGatewayError(
                        f"failed to verify existing paged artifact: {exc}", status_code=500, rpc_code=-32002
                    ) from None
                if existing_digest != snap.digest:
                    raise McpGatewayError(
                        f"existing paged artifact digest mismatch for {snap.digest}", status_code=500, rpc_code=-32002
                    )
                cached = True
            else:
                staging_root = paged_dir.parent / f".{paged_dir.name}.staging"
                if staging_root.is_symlink():
                    raise McpGatewayError(f"paged staging root must not be a symlink: {staging_root}", status_code=500)
                try:
                    staging_root.mkdir(parents=True, exist_ok=True)
                except OSError as exc:
                    raise McpGatewayError(
                        f"failed to prepare paged staging root: {exc}", status_code=500, rpc_code=-32002
                    ) from None
                tmp_dest = staging_root / f"{snap.digest}.{os.getpid()}.{secrets.token_hex(6)}"
                placed_dest = False
                try:
                    staged_digest = project_readonly(snap.path, tmp_dest)
                    if staged_digest != snap.digest:
                        raise McpGatewayError(
                            f"staged paged artifact digest {staged_digest} != snapshot {snap.digest}",
                            status_code=500,
                            rpc_code=-32002,
                        )
                    is_dir = tmp_dest.is_dir()
                    if is_dir:
                        # Moving a directory across parent directories updates its '..' entry, requiring owner +w.
                        os.chmod(tmp_dest, 0o755)
                    os.replace(tmp_dest, dest)
                    placed_dest = True
                    if is_dir:
                        os.chmod(dest, 0o555)
                except McpGatewayError:
                    _cleanup_readonly_path(dest if placed_dest else tmp_dest)
                    raise
                except (ProvcatError, OSError) as exc:
                    _cleanup_readonly_path(dest if placed_dest else tmp_dest)
                    raise McpGatewayError(
                        f"provcat.stage projection failed: {exc}", status_code=500, rpc_code=-32002
                    ) from None

        agent_path = f"/paged/{snap.digest}"
        self._record_paged_input(
            session,
            snap,
            agent_path=agent_path,
            name=snap.digest,
            logical_uri=uri,
            extra={"size_bytes": size_bytes, "cached": cached},
        )
        return {
            "uri": uri,
            "pinned": str(snap.pinned),
            "sha256": snap.digest,
            "kind": snap.kind,
            "size_bytes": size_bytes,
            "agent_path": agent_path,
            "cached": cached,
        }
