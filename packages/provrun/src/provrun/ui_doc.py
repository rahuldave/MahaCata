"""Pure-data ``ui_doc`` constrained Markdown parser, AST compiler, and artifact confinement.

Domain authors and agents supply declarative interactive forms and review screens
without writing JavaScript or React code. ``compile_ui_doc()`` parses a constrained
Markdown document with seven allowlisted declarative tags into a typed JSON AST.
``provui``, external web apps, CLI terminals, and chat adapters can render that AST
safely.

The parser fails closed on raw HTML, ``<script>``, ``<iframe>``, ``on*`` event
attributes, and ``{...}`` template expressions outside backtick code spans. It
also rejects Markdown image embeds, fenced code blocks, link reference definitions,
non-HTTP(S) link schemes, prototype-pollution table paths, unknown tags, and
unsafe artifact paths.
"""

from __future__ import annotations

import os
import re
import stat
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlsplit

from provcat import UriError, parse as parse_uri
from provevi.events import canonical as _canonical
from pydantic import BaseModel

from .errors import RunSettingError
from .hitl import MAX_INT_BITS, resolve_local_ref, schema_from_model_or_dict

__all__ = [
    "ALLOWED_UI_DOC_TAGS",
    "CALLOUT_KINDS",
    "CHOICE_MODES",
    "FORBIDDEN_PATH_KEYS",
    "MAX_TABLE_CELL_CHARS",
    "MAX_TABLE_COLUMNS",
    "MAX_TABLE_ROWS",
    "MAX_UI_DOC_BYTES",
    "MAX_UI_DOC_NODES",
    "UI_DOC_AST_VERSION",
    "compile_ui_doc",
    "parse_ui_doc",
    "resolve_output_artifact_path",
    "resolve_table_rows",
    "serialize_ui_doc_ast",
    "validate_ui_doc_artifact_ref",
]

#: Schema version stamped onto compiled ``ui_doc`` AST documents.
UI_DOC_AST_VERSION: int = 1
#: Maximum UTF-8 byte length accepted for a ``ui_doc`` Markdown document.
MAX_UI_DOC_BYTES: int = 64 * 1024
#: Maximum total AST block nodes permitted in one compiled ``ui_doc`` document.
MAX_UI_DOC_NODES: int = 512
#: Maximum rows returned by ``resolve_table_rows()`` for a ``<Table />`` tag.
MAX_TABLE_ROWS: int = 200
#: Maximum columns permitted in a ``<Table />`` or Markdown table.
MAX_TABLE_COLUMNS: int = 32
#: Maximum characters retained per cell string in ``resolve_table_rows()``.
MAX_TABLE_CELL_CHARS: int = 1024

#: The seven declarative tags accepted inside a ``ui_doc`` document.
ALLOWED_UI_DOC_TAGS: frozenset[str] = frozenset({"Callout", "Table", "Artifact", "Diff", "Field", "Choice", "Confirm"})
#: Allowed values for ``<Callout kind="...">``.
CALLOUT_KINDS: tuple[str, ...] = ("info", "warning", "danger")
#: Allowed values for ``<Choice mode="...">``.
CHOICE_MODES: tuple[str, ...] = ("single", "multi")
#: Prototype-pollution keys forbidden in ``<Table from="...">``, column names, and field names.
FORBIDDEN_PATH_KEYS: frozenset[str] = frozenset({"__proto__", "constructor", "prototype"})

_SELF_CLOSING_TAGS: frozenset[str] = frozenset({"Table", "Artifact", "Diff", "Field", "Choice", "Confirm"})
_TAG_ALLOWED_ATTRS: dict[str, frozenset[str]] = {
    "Callout": frozenset({"kind", "title"}),
    "Table": frozenset({"from", "columns", "max-rows", "caption"}),
    "Artifact": frozenset({"ref", "label"}),
    "Diff": frozenset({"ref", "label"}),
    "Field": frozenset({"name", "label", "help", "placeholder", "multiline", "readonly"}),
    "Choice": frozenset({"name", "mode", "label", "help"}),
    "Confirm": frozenset({"name", "approve-label", "reject-label", "label", "help"}),
}
_SAFE_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_-]*$")
_BULLET_RE = re.compile(r"^\s{0,3}[-*]\s+(.+)$")
_LINK_DEF_RE = re.compile(r"^\s{0,3}\[[^\]]+\]:\s*")
_MD_TABLE_SEP_RE = re.compile(r"^\|?(?:\s*:?-{3,}:?\s*\|)*\s*:?-{3,}:?\s*\|?$")
_ATTR_TOKEN_RE = re.compile(r"""\s+([A-Za-z_:][A-Za-z0-9_.:-]*)\s*=\s*(?:"([^"]*)"|'([^']*)')""")
_ASCII_POS_INT_RE = re.compile(r"^[1-9][0-9]{0,3}$")
_ENCODED_TRAVERSAL_RE = re.compile(r"%(?:2f|5c|2e|00)", re.IGNORECASE)
_ENCODED_URL_CRLF_RE = re.compile(r"%(?:0d|0a|00)", re.IGNORECASE)


def _parse_heading_line(stripped: str) -> tuple[int, str] | None:
    """Parse an ATX Markdown heading line in linear O(n) time without regex backtracking."""
    if not stripped.startswith("#"):
        return None
    level = 0
    while level < len(stripped) and stripped[level] == "#" and level < 7:
        level += 1
    if level > 6 or level >= len(stripped) or stripped[level] not in (" ", "\t"):
        return None
    text = stripped[level:].strip()
    # Optional closing ATX '#' run only when separated by whitespace.
    trimmed = text.rstrip("#")
    if trimmed != text and (not trimmed or trimmed[-1] in (" ", "\t")):
        text = trimmed.strip()
    return (level, text) if text else None


def _parse_open_tag_line(stripped: str) -> tuple[str, str, bool] | None:
    """Parse one ``<Tag attrs />`` or ``<Tag attrs>`` line in linear O(n) time without regex backtracking."""
    if not stripped.startswith("<") or not stripped.endswith(">") or len(stripped) < 3:
        return None
    inner = stripped[1:-1]
    if "<" in inner or ">" in inner:
        return None
    self_close = inner.endswith("/")
    if self_close:
        inner = inner[:-1]
    inner_r = inner.rstrip()
    if not inner_r or inner_r[0].isspace():
        return None
    split_idx = 0
    while split_idx < len(inner_r) and not inner_r[split_idx].isspace():
        split_idx += 1
    tag_name = inner_r[:split_idx]
    if not _SAFE_IDENT_RE.fullmatch(tag_name) or tag_name[0] == "_":
        return None
    return tag_name, inner_r[split_idx:], self_close


def _check_ident_segment(seg: str, *, label: str, allow_dot: bool = False) -> str:
    """Validate a path, column, or field identifier segment against prototype-pollution keys."""
    clean = seg.strip()
    if not clean:
        raise RunSettingError(f"invalid {label} segment {seg!r}")
    parts = clean.split(".") if allow_dot else [clean]
    for part in parts:
        if not part or not _SAFE_IDENT_RE.fullmatch(part):
            raise RunSettingError(f"invalid {label} segment {seg!r}")
        low = part.lower()
        if low in FORBIDDEN_PATH_KEYS or (part.startswith("__") and part.endswith("__")):
            raise RunSettingError(f"forbidden {label} segment {seg!r}")
    return clean


def _validate_table_from_path(raw_path: str) -> tuple[str, ...]:
    """Validate a ``<Table from="context.key" />`` dot path and reject prototype-pollution segments."""
    if not isinstance(raw_path, str) or not raw_path.strip():
        raise RunSettingError("<Table> requires a non-empty 'from' attribute")
    parts = raw_path.strip().split(".")
    if len(parts) > 8:
        raise RunSettingError(f"<Table> 'from' path {raw_path!r} exceeds maximum depth 8")
    return tuple(_check_ident_segment(part, label="table path") for part in parts)


def validate_ui_doc_artifact_ref(
    ref: str,  # Artifact reference string from ``<Artifact ref="...">`` or ``<Diff ref="...">``
) -> tuple[str, str]:  # (scheme, normalized_ref) where scheme is ``"output"`` or ``"run"``
    """Validate an ``<Artifact>`` or ``<Diff>`` ``ref`` attribute fail-closed.

    Accepts only ``output:<rel_path>`` or ``run://<org>/<domain>/<env>/<project>/<experiment>/<run_id>/<path>``.
    Rejects ``..``, ``%2f``, ``%5c``, ``%2e``, ``%00``, backslashes, leading ``/``, and NUL bytes.
    """
    if not isinstance(ref, str) or not ref.strip():
        raise RunSettingError("artifact ref must be a non-empty string")
    if ref != ref.strip():
        raise RunSettingError(f"artifact ref {ref!r} must not have leading or trailing whitespace")
    if "\x00" in ref or "\\" in ref or any(ord(ch) < 32 or ord(ch) == 127 for ch in ref):
        raise RunSettingError(f"artifact ref {ref!r} contains forbidden control or backslash characters")
    if _ENCODED_TRAVERSAL_RE.search(ref):
        raise RunSettingError(f"artifact ref {ref!r} contains forbidden percent-encoded path characters")

    decoded = unquote(ref)
    if "\x00" in decoded or "\\" in decoded or any(ord(ch) < 32 or ord(ch) == 127 for ch in decoded):
        raise RunSettingError(f"artifact ref {ref!r} decodes to forbidden characters")

    if ref.startswith("output:"):
        rel = ref[len("output:") :]
        if not rel or rel.startswith("/"):
            raise RunSettingError(f"output artifact ref {ref!r} must be a relative path with no leading '/'")
        decoded_rel = decoded[len("output:") :]
        for candidate in (rel, decoded_rel):
            if candidate.startswith("/") or candidate.endswith("/"):
                raise RunSettingError(f"output artifact ref {ref!r} has an invalid path boundary")
            segs = candidate.split("/")
            if any(not s or s in (".", "..") or ":" in s for s in segs):
                raise RunSettingError(f"output artifact ref {ref!r} contains forbidden path segment")
        return "output", ref

    if ref.startswith("run://"):
        if "#" in ref:
            raise RunSettingError(f"run artifact ref {ref!r} must not contain a URI fragment")
        try:
            parsed = parse_uri(ref)
        except UriError as exc:
            raise RunSettingError(f"invalid run artifact ref {ref!r}: {exc}") from exc
        if parsed.scheme != "run" or not parsed.authority or len(parsed.segments) < 6:
            raise RunSettingError(
                f"run artifact ref {ref!r} must name run://org/domain/env/project/experiment/run_id/<path>"
            )
        base_no_query = ref.split("?", 1)[0]
        decoded_base = unquote(base_no_query)
        raw_parts = decoded_base[len("run://") :].split("/")
        if len(raw_parts) < 7 or any(not seg or seg in (".", "..") for seg in raw_parts):
            raise RunSettingError(f"run artifact ref {ref!r} must include a safe relative file path under the run")
        return "run", ref

    raise RunSettingError(f"artifact ref {ref!r} must start with 'output:' or 'run://'")


def resolve_output_artifact_path(
    run_folder: Path,  # Host run folder containing ``output/``
    ref: str,  # Validated ``output:<rel_path>`` reference
) -> Path:  # Resolved regular file path strictly under ``run_folder / "output"``
    """Resolve an ``output:`` ref under ``run_folder / 'output'``, rejecting symlinks, FIFOs, and hardlinks."""
    scheme, clean_ref = validate_ui_doc_artifact_ref(ref)
    if scheme != "output":
        raise RunSettingError(f"resolve_output_artifact_path requires an 'output:' ref, got {ref!r}")
    rel = clean_ref[len("output:") :]
    dir_flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)
    leaf_flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)

    if run_folder.is_symlink():
        raise RunSettingError("run folder must not be a symlink")
    try:
        run_fd = os.open(run_folder, dir_flags)
    except OSError as exc:
        raise RunSettingError(f"run folder is missing or is a symlink: {exc}") from exc

    cur_fd = run_fd
    try:
        try:
            out_fd = os.open("output", dir_flags, dir_fd=cur_fd)
        except OSError as exc:
            raise RunSettingError(f"run output folder is missing or is a symlink: {exc}") from exc
        os.close(cur_fd)
        cur_fd = out_fd

        parts = rel.split("/")
        for part in parts[:-1]:
            try:
                next_fd = os.open(part, dir_flags, dir_fd=cur_fd)
            except OSError as exc:
                raise RunSettingError(f"artifact ref {ref!r} traverses a missing or symlink directory: {exc}") from exc
            os.close(cur_fd)
            cur_fd = next_fd

        leaf = parts[-1]
        try:
            leaf_fd = os.open(leaf, leaf_flags, dir_fd=cur_fd)
        except OSError as exc:
            raise RunSettingError(f"artifact ref {ref!r} cannot be opened safely (missing or symlink): {exc}") from exc
        try:
            st = os.fstat(leaf_fd)
            if not stat.S_ISREG(st.st_mode):
                raise RunSettingError(f"artifact ref {ref!r} is not a regular file")
            if st.st_nlink > 1:
                raise RunSettingError(f"artifact ref {ref!r} must not be a hardlink")
            output_root = (run_folder / "output").resolve()
            resolved = (output_root / rel).resolve()
            if not resolved.is_relative_to(output_root):  # pragma: no cover - post-dir_fd defense in depth
                raise RunSettingError(f"artifact ref {ref!r} escapes the run output directory")
            return resolved
        finally:
            os.close(leaf_fd)
    finally:
        os.close(cur_fd)


def resolve_table_rows(
    context: Mapping[str, Any],  # Wait context mapping backing ``<Table from="...">``
    from_path: str | Sequence[str],  # Dot path string or validated segment tuple
    *,
    columns: Sequence[str] | None = None,  # Optional explicit column names (capped at MAX_TABLE_COLUMNS)
    max_rows: int = MAX_TABLE_ROWS,  # Maximum rows to return (capped at MAX_TABLE_ROWS)
) -> tuple[list[str], list[list[str]]]:  # (column_headers, stringified_rows)
    """Extract bounded, prototype-safe table headers and string rows from wait ``context``."""
    segs = (
        _validate_table_from_path(from_path)
        if isinstance(from_path, str)
        else tuple(_check_ident_segment(s, label="table path") for s in from_path)
    )
    validated_cols: list[str] | None = (
        [_check_ident_segment(c, label="table column") for c in list(columns)[:MAX_TABLE_COLUMNS]]
        if columns is not None
        else None
    )
    cap_rows = max(1, min(int(max_rows), MAX_TABLE_ROWS))
    cur: Any = context
    for idx, seg in enumerate(segs):
        if not isinstance(cur, Mapping):
            return (list(validated_cols) if validated_cols else []), []
        if idx == 0 and seg == "context" and seg not in cur:
            # Allow <Table from="context.items" /> against either {"items": [...]} or {"context": {"items": [...]}}.
            continue
        if seg not in cur:
            return (list(validated_cols) if validated_cols else []), []
        cur = cur[seg]
    if not isinstance(cur, list):
        return (list(validated_cols) if validated_cols else []), []

    if validated_cols:
        headers = validated_cols
    else:
        seen: list[str] = []
        for row in cur[:cap_rows]:
            if isinstance(row, Mapping):
                for k in row:
                    if (
                        isinstance(k, str)
                        and k == k.strip()
                        and _SAFE_IDENT_RE.fullmatch(k)
                        and k.lower() not in FORBIDDEN_PATH_KEYS
                        and not (k.startswith("__") and k.endswith("__"))
                    ):
                        if k not in seen:
                            seen.append(k)
                            if len(seen) >= MAX_TABLE_COLUMNS:
                                break
            if len(seen) >= MAX_TABLE_COLUMNS:
                break
        headers = seen

    def _check_cell_value_safe(val: Any, *, depth: int = 0) -> None:
        """Recursively reject huge integers or overly deep concrete containers before calling ``str()``."""
        if depth > 16:
            raise RunSettingError("table cell value exceeds maximum nesting depth 16")
        if isinstance(val, int) and not isinstance(val, bool):
            if val.bit_length() > MAX_INT_BITS:
                raise RunSettingError(f"table cell integer exceeds maximum magnitude ({MAX_INT_BITS} bits)")
            return
        if isinstance(val, range):
            for bound in (val.start, val.stop, val.step):
                if bound.bit_length() > MAX_INT_BITS:
                    raise RunSettingError(f"table cell integer exceeds maximum magnitude ({MAX_INT_BITS} bits)")
            return
        if isinstance(val, (list, tuple, set, frozenset)):
            for item in val:
                _check_cell_value_safe(item, depth=depth + 1)
            return
        if isinstance(val, Mapping):
            for k, v in val.items():
                _check_cell_value_safe(k, depth=depth + 1)
                _check_cell_value_safe(v, depth=depth + 1)

    def _safe_cell_text(val: Any) -> str:
        """Convert one table cell value to a bounded string without huge-int string-conversion crashes."""
        _check_cell_value_safe(val)
        try:
            return str(val)[:MAX_TABLE_CELL_CHARS]
        except ValueError as exc:
            raise RunSettingError(f"table cell value cannot be safely converted to string: {exc}") from exc

    out_rows: list[list[str]] = []
    for row in cur[:cap_rows]:
        if isinstance(row, Mapping):
            vals = [_safe_cell_text(row.get(col, "")) for col in headers]
            out_rows.append(vals)
    return headers, out_rows


def _validate_http_url(url: str) -> str:
    """Allow only safe ``http://`` and ``https://`` Markdown link URLs without template or injection characters."""
    clean = url.strip()
    if not clean or any(ord(ch) < 32 or ord(ch) == 127 or ch.isspace() for ch in clean):
        raise RunSettingError(f"unsafe link URL {url!r} in ui_doc")
    if any(ch in clean for ch in ("{", "}", "<", ">", '"', "'", "\\", "`")) or _ENCODED_URL_CRLF_RE.search(clean):
        raise RunSettingError(f"unsafe characters in link URL {url!r} in ui_doc")
    try:
        parts = urlsplit(clean)
    except ValueError as exc:
        raise RunSettingError(f"malformed link URL {url!r} in ui_doc: {exc}") from exc
    if parts.scheme.lower() not in ("http", "https") or not parts.netloc:
        raise RunSettingError(f"ui_doc links allow only http:// and https:// URLs, got {url!r}")
    return clean


def _parse_inline(text: str) -> list[dict[str, Any]]:
    """Parse constrained inline Markdown (code spans, bold, italic, http(s) links) fail-closed."""
    tokens: list[dict[str, Any]] = []
    buf: list[str] = []

    def _flush() -> None:
        """Append any buffered plain text characters as a text span."""
        if buf:
            tokens.append({"type": "text", "text": "".join(buf)})
            buf.clear()

    i = 0
    n = len(text)
    while i < n:
        ch = text[i]
        # 1. Inline code span (`...`) — literal text; braces/angle brackets allowed ONLY inside code spans.
        if ch == "`":
            end = text.find("`", i + 1)
            if end == -1:
                raise RunSettingError("unclosed inline code span in ui_doc")
            _flush()
            tokens.append({"type": "code", "code": text[i + 1 : end]})
            i = end + 1
            continue
        # 2. Reject template expressions outside code spans.
        if ch in ("{", "}"):
            raise RunSettingError("ui_doc forbids template expressions ('{...}') outside backtick code spans")
        # 3. Reject raw HTML or inline tags outside code spans.
        if ch == "<":
            raise RunSettingError("ui_doc forbids raw HTML or inline tags outside allowlisted block tags")
        # 4. Reject Markdown image embeds (![alt](url)).
        if ch == "!" and i + 1 < n and text[i + 1] == "[":
            raise RunSettingError("ui_doc forbids Markdown image embeds")
        # 5. Markdown links [label](url).
        if ch == "[":
            close_b = text.find("]", i + 1)
            if close_b != -1 and close_b + 1 < n and text[close_b + 1] == "(":
                close_p = text.find(")", close_b + 2)
                if close_p == -1:
                    raise RunSettingError("unclosed Markdown link in ui_doc")
                label_raw = text[i + 1 : close_b]
                href_raw = text[close_b + 2 : close_p]
                if any(c in label_raw for c in ("<", "{", "}")) or "![" in label_raw:
                    raise RunSettingError("unsafe content inside Markdown link label in ui_doc")
                safe_href = _validate_http_url(href_raw)
                _flush()
                tokens.append({"type": "link", "text": label_raw, "href": safe_href})
                i = close_p + 1
                continue
        # 6. Bold (**...**).
        if ch == "*" and i + 1 < n and text[i + 1] == "*":
            end = text.find("**", i + 2)
            if end != -1 and end > i + 2:
                _flush()
                inner = _parse_inline(text[i + 2 : end])
                tokens.append({"type": "strong", "children": inner})
                i = end + 2
                continue
        # 7. Italic (*...*).
        if ch == "*":
            end = text.find("*", i + 1)
            if end != -1 and end > i + 1 and not text[i + 1].isspace():
                _flush()
                inner = _parse_inline(text[i + 1 : end])
                tokens.append({"type": "em", "children": inner})
                i = end + 1
                continue
        buf.append(ch)
        i += 1
    _flush()
    return tokens


def _parse_tag_attrs(tag_name: str, raw_attrs: str) -> dict[str, str]:
    """Parse and validate quoted attributes on one allowlisted tag fail-closed."""
    allowed = _TAG_ALLOWED_ATTRS[tag_name]
    attrs: dict[str, str] = {}
    pos = 0
    trimmed = raw_attrs.rstrip()
    while pos < len(trimmed):
        m = _ATTR_TOKEN_RE.match(trimmed, pos)
        if m is None:
            raise RunSettingError(f"invalid or unquoted attribute syntax in <{tag_name}>: {trimmed[pos:]!r}")
        attr_name = m.group(1)
        attr_val = m.group(2) if m.group(2) is not None else m.group(3)
        assert attr_val is not None
        if attr_name.lower().startswith("on"):
            raise RunSettingError(f"ui_doc forbids event handler attribute {attr_name!r} on <{tag_name}>")
        if attr_name not in allowed:
            raise RunSettingError(f"unsupported attribute {attr_name!r} on <{tag_name}>")
        if attr_name in attrs:
            raise RunSettingError(f"duplicate attribute {attr_name!r} on <{tag_name}>")
        if any(c in attr_val for c in ("{", "}", "<", ">", "\x00")):
            raise RunSettingError(f"attribute {attr_name!r} on <{tag_name}> contains forbidden characters")
        attrs[attr_name] = attr_val
        pos = m.end()
    return attrs


def _parse_bool_attr(tag_name: str, attr_name: str, raw_val: str | None) -> bool:
    """Parse an optional ``'true'``/``'false'`` tag attribute."""
    if raw_val is None:
        return False
    low = raw_val.strip().lower()
    if low == "true":
        return True
    if low == "false":
        return False
    raise RunSettingError(f"<{tag_name}> attribute {attr_name!r} must be 'true' or 'false', got {raw_val!r}")


def _build_self_closing_node(tag_name: str, attrs: dict[str, str]) -> dict[str, Any]:
    """Build and validate one typed AST node for a self-closing allowlisted tag."""
    if tag_name == "Table":
        from_segs = _validate_table_from_path(attrs.get("from", ""))
        raw_cols = attrs.get("columns")
        cols: list[str] = []
        if raw_cols is not None:
            parts = [c.strip() for c in raw_cols.split(",") if c.strip()]
            if not parts:
                raise RunSettingError("<Table> 'columns' attribute must list at least one column")
            if len(parts) > MAX_TABLE_COLUMNS:
                raise RunSettingError(f"<Table> column count {len(parts)} exceeds limit {MAX_TABLE_COLUMNS}")
            cols = [_check_ident_segment(c, label="table column") for c in parts]
        max_rows = MAX_TABLE_ROWS
        if "max-rows" in attrs:
            raw_mr = attrs["max-rows"].strip()
            if not _ASCII_POS_INT_RE.fullmatch(raw_mr) or int(raw_mr) > MAX_TABLE_ROWS:
                raise RunSettingError(f"<Table> 'max-rows' must be an integer between 1 and {MAX_TABLE_ROWS}")
            max_rows = int(raw_mr)
        node: dict[str, Any] = {
            "type": "table",
            "from": ".".join(from_segs),
            "from_path": list(from_segs),
            "columns": cols,
            "max_rows": max_rows,
        }
        if "caption" in attrs:
            node["caption"] = attrs["caption"]
        return node

    if tag_name in ("Artifact", "Diff"):
        ref = attrs.get("ref", "")
        scheme, clean_ref = validate_ui_doc_artifact_ref(ref)
        node = {"type": tag_name.lower(), "ref": clean_ref, "scheme": scheme}
        if "label" in attrs:
            node["label"] = attrs["label"]
        return node

    if tag_name == "Field":
        name = _check_ident_segment(attrs.get("name", ""), label="field name", allow_dot=True)
        node = {
            "type": "field",
            "name": name,
            "label": attrs.get("label", name),
            "multiline": _parse_bool_attr("Field", "multiline", attrs.get("multiline")),
            "readonly": _parse_bool_attr("Field", "readonly", attrs.get("readonly")),
            "generated": False,
        }
        if "help" in attrs:
            node["help"] = attrs["help"]
        if "placeholder" in attrs:
            node["placeholder"] = attrs["placeholder"]
        return node

    if tag_name == "Choice":
        name = _check_ident_segment(attrs.get("name", ""), label="choice name", allow_dot=True)
        mode = attrs.get("mode", "single").strip()
        if mode not in CHOICE_MODES:
            raise RunSettingError(f"<Choice> 'mode' must be one of {CHOICE_MODES}, got {mode!r}")
        node = {
            "type": "choice",
            "name": name,
            "mode": mode,
            "label": attrs.get("label", name),
            "generated": False,
        }
        if "help" in attrs:
            node["help"] = attrs["help"]
        return node

    # Confirm
    name = _check_ident_segment(attrs.get("name", ""), label="confirm name", allow_dot=True)
    node = {
        "type": "confirm",
        "name": name,
        "label": attrs.get("label", name),
        "approve_label": attrs.get("approve-label", "Approve"),
        "reject_label": attrs.get("reject-label", "Reject"),
        "generated": False,
    }
    if "help" in attrs:
        node["help"] = attrs["help"]
    return node


def _split_md_table_row(line: str) -> list[str]:
    """Split one Markdown pipe-table row into trimmed cell strings."""
    text = line.strip()
    if text.startswith("|"):
        text = text[1:]
    if text.endswith("|"):
        text = text[:-1]
    return [cell.strip() for cell in text.split("|")]


def _parse_blocks(lines: list[str], *, allow_tags: bool, node_counter: list[int]) -> list[dict[str, Any]]:
    """Parse constrained Markdown lines and allowlisted tags into typed AST block nodes."""
    nodes: list[dict[str, Any]] = []

    def _add_node(node: dict[str, Any]) -> None:
        """Append one block node while enforcing ``MAX_UI_DOC_NODES``."""
        node_counter[0] += 1
        if node_counter[0] > MAX_UI_DOC_NODES:
            raise RunSettingError(f"ui_doc exceeds maximum node count {MAX_UI_DOC_NODES}")
        nodes.append(node)

    i = 0
    total = len(lines)
    while i < total:
        raw = lines[i]
        stripped = raw.strip()
        if not stripped:
            i += 1
            continue
        if stripped.startswith("```") or stripped.startswith("~~~"):
            raise RunSettingError("ui_doc forbids fenced code blocks; use inline backtick code spans")
        if _LINK_DEF_RE.match(raw):
            raise RunSettingError("ui_doc forbids Markdown link reference definitions; use inline [text](https://...)")
        if stripped.startswith("</"):
            raise RunSettingError(f"unexpected closing tag {stripped!r} in ui_doc")

        # Handle tags starting with '<'.
        if stripped.startswith("<"):
            if not allow_tags:
                raise RunSettingError("nested declarative tags are forbidden inside <Callout>")
            # Inline single-line <Callout ...>body</Callout>
            if stripped.startswith("<Callout") and stripped.endswith("</Callout>"):
                gt = stripped.find(">")
                if gt == -1:  # pragma: no cover - stripped ends with '</Callout>' so '>' always exists
                    raise RunSettingError("malformed <Callout> tag")
                open_part = stripped[: gt + 1]
                body_text = stripped[gt + 1 : -len("</Callout>")]
                parsed_open = _parse_open_tag_line(open_part)
                if parsed_open is None or parsed_open[0] != "Callout" or parsed_open[2]:
                    raise RunSettingError(f"malformed <Callout> tag: {open_part!r}")
                attrs = _parse_tag_attrs("Callout", parsed_open[1])
                kind = attrs.get("kind", "")
                if kind not in CALLOUT_KINDS:
                    raise RunSettingError(f"<Callout> 'kind' must be one of {CALLOUT_KINDS}, got {kind!r}")
                children = _parse_blocks([body_text], allow_tags=False, node_counter=node_counter)
                callout_node: dict[str, Any] = {"type": "callout", "kind": kind, "children": children}
                if "title" in attrs:
                    callout_node["title"] = attrs["title"]
                _add_node(callout_node)
                i += 1
                continue

            parsed_tag = _parse_open_tag_line(stripped)
            if parsed_tag is None:
                raise RunSettingError(f"raw HTML or malformed tag is forbidden in ui_doc: {stripped!r}")
            tag_name, raw_attrs, self_close = parsed_tag
            if tag_name not in ALLOWED_UI_DOC_TAGS:
                raise RunSettingError(f"unknown or forbidden tag <{tag_name}> in ui_doc")
            attrs = _parse_tag_attrs(tag_name, raw_attrs)

            if tag_name == "Callout":
                if self_close:
                    raise RunSettingError("<Callout> must have a body and closing </Callout> tag")
                kind = attrs.get("kind", "")
                if kind not in CALLOUT_KINDS:
                    raise RunSettingError(f"<Callout> 'kind' must be one of {CALLOUT_KINDS}, got {kind!r}")
                body_lines: list[str] = []
                i += 1
                closed = False
                while i < total:
                    if lines[i].strip() == "</Callout>":
                        closed = True
                        i += 1
                        break
                    body_lines.append(lines[i])
                    i += 1
                if not closed:
                    raise RunSettingError("unclosed <Callout> tag in ui_doc")
                children = _parse_blocks(body_lines, allow_tags=False, node_counter=node_counter)
                callout_node = {"type": "callout", "kind": kind, "children": children}
                if "title" in attrs:
                    callout_node["title"] = attrs["title"]
                _add_node(callout_node)
                continue

            if tag_name in _SELF_CLOSING_TAGS and not self_close:
                raise RunSettingError(f"<{tag_name} /> must be self-closing")
            _add_node(_build_self_closing_node(tag_name, attrs))
            i += 1
            continue

        # Headings (# .. ######)
        parsed_heading = _parse_heading_line(stripped)
        if parsed_heading is not None:
            level, heading_text = parsed_heading
            _add_node({"type": "heading", "level": level, "children": _parse_inline(heading_text)})
            i += 1
            continue

        # Bullet list (- item / * item)
        bm = _BULLET_RE.match(raw)
        if bm is not None:
            items: list[list[dict[str, Any]]] = []
            while i < total:
                cur_bm = _BULLET_RE.match(lines[i])
                if cur_bm is None:
                    break
                items.append(_parse_inline(cur_bm.group(1).strip()))
                i += 1
            _add_node({"type": "list", "ordered": False, "items": items})
            continue

        # Markdown pipe table (header row + separator row + 0..N data rows)
        if "|" in stripped and i + 1 < total and _MD_TABLE_SEP_RE.match(lines[i + 1].strip()):
            raw_headers = _split_md_table_row(stripped)
            if not raw_headers or len(raw_headers) > MAX_TABLE_COLUMNS:
                raise RunSettingError(f"Markdown table column count must be between 1 and {MAX_TABLE_COLUMNS}")
            header_cells = [_parse_inline(h) for h in raw_headers]
            i += 2
            table_rows: list[list[list[dict[str, Any]]]] = []
            while i < total and "|" in lines[i].strip() and not lines[i].strip().startswith("<"):
                if len(table_rows) >= MAX_TABLE_ROWS:
                    raise RunSettingError(f"Markdown table exceeds maximum row count {MAX_TABLE_ROWS}")
                cells = _split_md_table_row(lines[i])
                if len(cells) > len(raw_headers):
                    raise RunSettingError(
                        f"Markdown table row has {len(cells)} cells, exceeding header count {len(raw_headers)}"
                    )
                padded = cells + [""] * (len(raw_headers) - len(cells))
                table_rows.append([_parse_inline(c) for c in padded])
                i += 1
            _add_node({"type": "markdown_table", "headers": header_cells, "rows": table_rows})
            continue

        # Paragraph (consecutive plain lines until blank line or next block construct)
        para_lines: list[str] = []
        while i < total:
            cur_line = lines[i]
            cur_strip = cur_line.strip()
            if (
                not cur_strip
                or cur_strip.startswith(("<", "```", "~~~"))
                or _parse_heading_line(cur_strip) is not None
                or _BULLET_RE.match(cur_line)
                or _LINK_DEF_RE.match(cur_line)
                or ("|" in cur_strip and i + 1 < total and _MD_TABLE_SEP_RE.match(lines[i + 1].strip()))
            ):
                break
            para_lines.append(cur_strip)
            i += 1
        _add_node({"type": "paragraph", "children": _parse_inline(" ".join(para_lines))})
    return nodes


def _merge_schema_overlays(
    base: Mapping[str, Any],
    overlay: Mapping[str, Any],
    *,
    skip_keys: frozenset[str],
    prefer_overlay: bool,
) -> dict[str, Any]:
    """Merge ``overlay`` keywords onto ``base`` while combining ``properties`` dicts and unioning ``required``."""
    merged = dict(base)
    for k, v in overlay.items():
        if k in skip_keys:
            continue
        if k == "properties" and isinstance(merged.get("properties"), Mapping) and isinstance(v, Mapping):
            combined_props = dict(merged["properties"])
            for prop_name, prop_overlay in v.items():
                existing = combined_props.get(prop_name)
                if isinstance(existing, Mapping) and isinstance(prop_overlay, Mapping):
                    combined_props[prop_name] = (
                        {**existing, **prop_overlay} if prefer_overlay else {**prop_overlay, **existing}
                    )
                elif prefer_overlay or prop_name not in combined_props:
                    combined_props[prop_name] = prop_overlay
            merged["properties"] = combined_props
        elif k == "required" and isinstance(merged.get("required"), list) and isinstance(v, list):
            merged["required"] = list(dict.fromkeys([*merged["required"], *v]))
        elif prefer_overlay or k not in merged:
            merged[k] = v
    return merged


def _resolve_prop_schema(root_schema: Mapping[str, Any], prop_schema: Mapping[str, Any]) -> dict[str, Any]:
    """Resolve one property schema, following local ``$ref`` pointers and unwrapping nullable ``anyOf``/``oneOf``."""
    cur = dict(prop_schema)
    while "$ref" in cur:
        ref = cur["$ref"]
        target = resolve_local_ref(root_schema, ref)
        cur = _merge_schema_overlays(target, cur, skip_keys=frozenset({"$ref"}), prefer_overlay=True)
    for union_key in ("anyOf", "oneOf"):
        variants = cur.get(union_key)
        if isinstance(variants, list):
            non_null = [v for v in variants if isinstance(v, Mapping) and v.get("type") != "null"]
            if len(non_null) == 1 and len(non_null) < len(variants):
                inner = _resolve_prop_schema(root_schema, non_null[0])
                return _merge_schema_overlays(inner, cur, skip_keys=frozenset({union_key}), prefer_overlay=False)
    return cur


def _extract_choice_options(root_schema: Mapping[str, Any], prop_schema: Mapping[str, Any], mode: str) -> list[Any]:
    """Extract allowed ``enum`` options for a ``<Choice>`` control, failing closed if absent."""
    eff = _resolve_prop_schema(root_schema, prop_schema)
    if mode == "single":
        enum_vals = eff.get("enum")
        if isinstance(enum_vals, list) and enum_vals:
            return list(enum_vals)
        raise RunSettingError("<Choice mode='single'> requires a schema property with a non-empty 'enum'")
    # multi
    if eff.get("type") == "array" and isinstance(eff.get("items"), Mapping):
        items_eff = _resolve_prop_schema(root_schema, eff["items"])
        enum_vals = items_eff.get("enum")
        if isinstance(enum_vals, list) and enum_vals:
            return list(enum_vals)
    raise RunSettingError("<Choice mode='multi'> requires an array schema property whose items have a non-empty 'enum'")


def _make_fallback_control(
    root_schema: Mapping[str, Any], prop_name: str, prop_schema: Mapping[str, Any]
) -> dict[str, Any]:
    """Generate a deterministic fallback control node for an unbound schema property."""
    eff = _resolve_prop_schema(root_schema, prop_schema)
    label = str(eff.get("title") or prop_name)
    prop_type = eff.get("type")
    if prop_type == "boolean":
        return {
            "type": "confirm",
            "name": prop_name,
            "label": label,
            "approve_label": "Approve",
            "reject_label": "Reject",
            "generated": True,
        }
    if isinstance(eff.get("enum"), list) and eff["enum"]:
        return {
            "type": "choice",
            "name": prop_name,
            "mode": "single",
            "label": label,
            "options": list(eff["enum"]),
            "generated": True,
        }
    if prop_type == "array" and isinstance(eff.get("items"), Mapping):
        items_eff = _resolve_prop_schema(root_schema, eff["items"])
        if isinstance(items_eff.get("enum"), list) and items_eff["enum"]:
            return {
                "type": "choice",
                "name": prop_name,
                "mode": "multi",
                "label": label,
                "options": list(items_eff["enum"]),
                "generated": True,
            }
    return {
        "type": "field",
        "name": prop_name,
        "label": label,
        "multiline": False,
        "readonly": False,
        "generated": True,
    }


def parse_ui_doc(
    text: str,  # Constrained Markdown ``ui_doc`` source text
) -> dict[str, Any]:  # Typed JSON AST mapping
    """Parse a constrained ``ui_doc`` Markdown document into a typed JSON AST without schema binding."""
    if not isinstance(text, str):
        raise RunSettingError(f"ui_doc must be a string, got {type(text).__name__}")
    try:
        raw_bytes = text.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise RunSettingError(f"ui_doc must be valid UTF-8 text: {exc}") from exc
    if len(raw_bytes) > MAX_UI_DOC_BYTES:
        raise RunSettingError(f"ui_doc size {len(raw_bytes)} bytes exceeds limit {MAX_UI_DOC_BYTES}")
    if "\x00" in text or any(ord(ch) < 32 and ch not in ("\n", "\r", "\t") for ch in text) or "\x7f" in text:
        raise RunSettingError("ui_doc contains forbidden control or NUL characters")

    lines = text.replace("\r\n", "\n").replace("\r", "\n").split("\n")
    node_counter = [0]
    nodes = _parse_blocks(lines, allow_tags=True, node_counter=node_counter)

    bound_fields: list[str] = []
    artifact_refs: list[str] = []
    for node in nodes:
        ntype = node["type"]
        if ntype in ("field", "choice", "confirm"):
            fname = node["name"]
            if fname in bound_fields:
                raise RunSettingError(f"ui_doc binds form field {fname!r} more than once")
            bound_fields.append(fname)
        elif ntype in ("artifact", "diff"):
            artifact_refs.append(node["ref"])

    return {
        "version": UI_DOC_AST_VERSION,
        "nodes": nodes,
        "bound_fields": bound_fields,
        "fallback_fields": [],
        "artifact_refs": artifact_refs,
    }


def _count_ast_nodes(nodes: Sequence[Mapping[str, Any]]) -> int:
    """Count total AST block nodes recursively, including ``<Callout>`` children."""
    total = 0
    for node in nodes:
        total += 1
        if node.get("type") == "callout" and isinstance(node.get("children"), list):
            total += _count_ast_nodes(node["children"])
    return total


def compile_ui_doc(
    text: str | None,  # Optional ``ui_doc`` Markdown text; ``None`` generates controls from ``schema``
    *,
    schema: type[BaseModel] | Mapping[str, Any] | None = None,  # Optional response or app input schema
) -> dict[str, Any]:  # Compiled typed JSON AST with validated bindings and required-field fallbacks
    """Parse ``ui_doc`` text, validate control bindings against ``schema``, and append required fallbacks.

    Any required property in ``schema`` omitted from ``<Field>``, ``<Choice>``, or
    ``<Confirm>`` receives an appended fallback control with ``generated`` set to ``true``.
    When ``text`` is ``None``, it generates controls for required properties first and
    then remaining properties.
    """
    schema_dict = schema_from_model_or_dict(schema) if schema is not None else None
    if text is None:
        ast: dict[str, Any] = {
            "version": UI_DOC_AST_VERSION,
            "nodes": [],
            "bound_fields": [],
            "fallback_fields": [],
            "artifact_refs": [],
        }
    else:
        ast = parse_ui_doc(text)

    if schema_dict is None:
        return ast

    eff_root = _resolve_prop_schema(schema_dict, schema_dict)
    raw_props = eff_root.get("properties")
    props: Mapping[str, Any] = raw_props if isinstance(raw_props, Mapping) else {}
    raw_required = eff_root.get("required")
    required: list[str] = [str(r) for r in raw_required] if isinstance(raw_required, list) else []

    for node in ast["nodes"]:
        ntype = node["type"]
        if ntype not in ("field", "choice", "confirm"):
            continue
        fname = node["name"]
        if fname not in props or not isinstance(props[fname], Mapping):
            raise RunSettingError(f"ui_doc control <{ntype.capitalize()} name={fname!r} /> does not exist in schema")
        eff = _resolve_prop_schema(schema_dict, props[fname])
        if ntype == "confirm" and eff.get("type") != "boolean":
            raise RunSettingError(f"<Confirm name={fname!r} /> requires a boolean schema property")
        if ntype == "choice":
            node["options"] = _extract_choice_options(schema_dict, props[fname], node["mode"])

    bound_set = set(ast["bound_fields"])
    fallback_fields: list[str] = []
    total_nodes = _count_ast_nodes(ast["nodes"])
    # When text is None, generate controls for required properties first, then remaining properties.
    candidate_names = list(dict.fromkeys([*required, *props.keys()])) if text is None else required
    for pname in candidate_names:
        if pname in bound_set:
            continue
        if pname not in props or not isinstance(props[pname], Mapping):
            continue
        _check_ident_segment(pname, label="schema field name", allow_dot=True)
        if total_nodes >= MAX_UI_DOC_NODES:
            raise RunSettingError(f"ui_doc exceeds maximum node count {MAX_UI_DOC_NODES}")
        ast["nodes"].append(_make_fallback_control(schema_dict, pname, props[pname]))
        total_nodes += 1
        fallback_fields.append(pname)
        bound_set.add(pname)

    ast["fallback_fields"] = fallback_fields
    return ast


def serialize_ui_doc_ast(
    ast: Mapping[str, Any],  # Compiled ``ui_doc`` AST dictionary
) -> str:  # Canonical JSON string suitable for ``provrun_waits.ui_doc_ast_json``
    """Serialize a compiled ``ui_doc`` AST to canonical JSON."""
    return _canonical(dict(ast))
