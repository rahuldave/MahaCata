"""Human-in-the-loop (HITL) response models and hardened JSON Schema validation.

Every wait opened in ``provrun`` validates its response schema and human response
payload through this module before storage or replay. Built-in Pydantic models
cover approvals, free-text questions, and choices. Workflows and tools can also
supply custom Pydantic ``BaseModel`` subclasses or JSON Schema mappings.

Schema validation uses ``jsonschema.Draft202012Validator`` with remote ``$ref``
resolution disabled and forbids ``$id``, ``$dynamicRef``, and ``$recursiveRef``.
It limits schema depth and byte size, and validates ``pattern`` and
``patternProperties`` with bounded regular expressions. Local ``$ref`` pointers
must stay under ``#/$defs/`` or ``#/definitions/`` and pass RFC 6901 §6 decoding
and cycle checks.
"""

from __future__ import annotations

import json
import math
import re
from collections.abc import Mapping
from contextvars import ContextVar
from typing import Any
from urllib.parse import unquote

import referencing
import referencing.exceptions
from jsonschema import Draft202012Validator
from jsonschema.exceptions import SchemaError, ValidationError as JsonSchemaValidationError
from jsonschema.validators import extend as extend_jsonschema_validator
from provevi.events import canonical as _canonical
from provevi.events import sha256_bytes
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from .errors import RunSettingError

__all__ = [
    "BUILTIN_HITL_MODELS",
    "MAX_EXPANDED_SCHEMA_NODES",
    "MAX_INT_BITS",
    "MAX_PATTERN_FIXED_TOTAL",
    "MAX_PATTERN_GROUP_ALTERNATIONS",
    "MAX_PATTERN_LENGTH",
    "MAX_PATTERN_MATCH_CHARS",
    "MAX_PATTERN_PROPERTIES_PER_OBJECT",
    "MAX_PATTERN_REPEAT",
    "MAX_PATTERN_TOP_ALTERNATIONS",
    "MAX_REGEX_EVALUATIONS",
    "MAX_RESPONSE_BYTES",
    "MAX_RESPONSE_DEPTH",
    "MAX_SCHEMA_BYTES",
    "MAX_SCHEMA_DEPTH",
    "MAX_SCHEMA_NODES",
    "ApprovalResponse",
    "ChoiceResponse",
    "QuestionResponse",
    "resolve_local_ref",
    "schema_from_model_or_dict",
    "validate_safe_regex",
    "validate_wait_response",
    "validate_wait_schema",
]

#: Maximum canonical JSON byte size accepted for a wait response schema.
MAX_SCHEMA_BYTES: int = 64 * 1024
#: Maximum nesting depth accepted inside a wait response schema.
MAX_SCHEMA_DEPTH: int = 16
#: Maximum total JSON nodes (dicts and lists) allowed inside a wait response schema.
MAX_SCHEMA_NODES: int = 1024
#: Maximum expanded nodes permitted when traversing local ``$ref`` graphs.
MAX_EXPANDED_SCHEMA_NODES: int = 2048
#: Maximum bit length accepted for integers inside schemas and responses (prevents string-conversion DoS).
MAX_INT_BITS: int = 1024
#: Maximum character length accepted for any JSON Schema ``pattern`` or ``patternProperties`` regex.
MAX_PATTERN_LENGTH: int = 256
#: Maximum string or key length evaluated against a JSON Schema regex (bounds worst-case matching runtime).
MAX_PATTERN_MATCH_CHARS: int = 1024
#: Maximum numeric repetition bound accepted in ``{m,n}`` regex quantifiers.
MAX_PATTERN_REPEAT: int = 64
#: Maximum sum of fixed ``{m}`` repetitions across a single regex pattern.
MAX_PATTERN_FIXED_TOTAL: int = 256
#: Maximum top-level ``|`` alternations permitted in a single regex pattern.
MAX_PATTERN_TOP_ALTERNATIONS: int = 4
#: Maximum parenthesized ``|`` alternations permitted across a single regex pattern.
MAX_PATTERN_GROUP_ALTERNATIONS: int = 2
#: Maximum ``patternProperties`` entries allowed on a single object schema.
MAX_PATTERN_PROPERTIES_PER_OBJECT: int = 4
#: Maximum total regex evaluations permitted during one ``validate_wait_response`` call.
MAX_REGEX_EVALUATIONS: int = 256
#: Maximum canonical JSON byte size accepted for a wait response payload.
MAX_RESPONSE_BYTES: int = 256 * 1024
#: Maximum nesting depth accepted inside a wait response payload.
MAX_RESPONSE_DEPTH: int = 16

_FORBIDDEN_REF_KEYS = frozenset({"$dynamicRef", "$recursiveRef"})
_SUBSCHEMA_SINGLE_KEYS = frozenset(
    {
        "additionalItems",
        "additionalProperties",
        "contains",
        "contentSchema",
        "else",
        "if",
        "items",
        "not",
        "propertyNames",
        "then",
        "unevaluatedItems",
        "unevaluatedProperties",
    }
)
_SUBSCHEMA_LIST_KEYS = frozenset({"allOf", "anyOf", "oneOf", "prefixItems"})
_SUBSCHEMA_MAP_KEYS = frozenset(
    {"$defs", "definitions", "dependencies", "dependentSchemas", "patternProperties", "properties"}
)
_REPEAT_RE = re.compile(r"^\{(?:(\d+)(?:,(\d*))?|,(\d+))\}")
_NAMED_GROUP_RE = re.compile(r"^\(\?P<[A-Za-z_][A-Za-z0-9_]*>")
_REGEX_BUDGET_VAR: ContextVar[list[int] | None] = ContextVar("_hitl_regex_budget", default=None)


class ApprovalResponse(BaseModel):
    """Built-in HITL response model for binary approval gates."""

    model_config = ConfigDict(extra="forbid")

    approved: bool  # True to approve the gated action, False to deny it
    comment: str = ""  # Optional reviewer comment recorded with the decision
    conditions: list[str] = Field(default_factory=list)  # Optional approval conditions


class QuestionResponse(BaseModel):
    """Built-in HITL response model for free-text questions."""

    model_config = ConfigDict(extra="forbid")

    answer: str  # Reviewer's answer text


class ChoiceResponse(BaseModel):
    """Built-in HITL response model for single- or multi-choice prompts."""

    model_config = ConfigDict(extra="forbid")

    selected: list[str]  # One or more chosen option values
    other_text: str = ""  # Optional free-text elaboration when an "other" option is picked


#: Built-in HITL Pydantic models keyed by wait kind.
BUILTIN_HITL_MODELS: dict[str, type[BaseModel]] = {
    "approval": ApprovalResponse,
    "question": QuestionResponse,
    "choice": ChoiceResponse,
}


def _consume_regex_eval_budget() -> None:
    """Decrement the active per-validation regex evaluation budget and fail closed when exhausted."""
    budget = _REGEX_BUDGET_VAR.get()
    if budget is not None:
        budget[0] -= 1
        if budget[0] < 0:
            raise RunSettingError(f"wait response exceeded maximum regex evaluations ({MAX_REGEX_EVALUATIONS})")


def _bounded_pattern_validator(validator: Any, patrn: str, instance: Any, schema: Any) -> Any:
    """Draft 2020-12 ``pattern`` validator enforcing ``MAX_PATTERN_MATCH_CHARS`` and the regex budget."""
    if not validator.is_type(instance, "string"):
        return
    if len(instance) > MAX_PATTERN_MATCH_CHARS:
        yield JsonSchemaValidationError(
            f"string length {len(instance)} exceeds maximum {MAX_PATTERN_MATCH_CHARS} for pattern matching"
        )
        return
    _consume_regex_eval_budget()
    if not re.search(patrn, instance):
        yield JsonSchemaValidationError(f"{instance!r} does not match {patrn!r}")


def _bounded_pattern_properties_validator(validator: Any, pattern_properties: Any, instance: Any, schema: Any) -> Any:
    """Draft 2020-12 ``patternProperties`` validator enforcing the per-call regex evaluation budget."""
    if not validator.is_type(instance, "object"):
        return
    for pattern, subschema in pattern_properties.items():
        for k, v in instance.items():
            _consume_regex_eval_budget()
            if re.search(pattern, k):
                yield from validator.descend(v, subschema, path=k, schema_path=pattern)


_BOUNDED_VALIDATOR_CLS = extend_jsonschema_validator(
    Draft202012Validator,
    validators={
        "pattern": _bounded_pattern_validator,
        "patternProperties": _bounded_pattern_properties_validator,
    },
)


def _refuse_remote_retrieve(uri: str) -> Any:
    """Block all external ``$ref`` lookups by raising ``NoSuchResource``."""
    raise referencing.exceptions.NoSuchResource(ref=uri)


_NO_REMOTE_REGISTRY: referencing.Registry[Any] = referencing.Registry(retrieve=_refuse_remote_retrieve)


def _check_valid_utf8_str(value: str, *, label: str) -> str:
    """Reject lone UTF-16 surrogate code points so strings serialize cleanly as UTF-8."""
    try:
        value.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise RunSettingError(f"{label} contains invalid Unicode surrogate characters") from exc
    return value


def _validate_and_clone_json(value: Any, *, max_depth: int, label: str, depth: int = 0) -> Any:
    """Validate finite JSON types within ``max_depth`` and return an isolated copy without ``copy.deepcopy``."""
    if depth > max_depth:
        raise RunSettingError(f"{label} exceeds maximum nesting depth {max_depth}")
    if value is None or isinstance(value, bool):
        return value
    if isinstance(value, str):
        return _check_valid_utf8_str(value, label=label)
    if isinstance(value, int):
        if value.bit_length() > MAX_INT_BITS:
            raise RunSettingError(f"{label} integer exceeds maximum magnitude ({MAX_INT_BITS} bits)")
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise RunSettingError(f"{label} must contain only finite JSON numbers")
        return value
    if isinstance(value, list):
        return [_validate_and_clone_json(item, max_depth=max_depth, label=label, depth=depth + 1) for item in value]
    if isinstance(value, Mapping):
        out: dict[str, Any] = {}
        for k, v in value.items():
            if not isinstance(k, str):
                raise RunSettingError(f"{label} mapping keys must be strings, got {type(k).__name__}")
            clean_k = _check_valid_utf8_str(k, label=label)
            out[clean_k] = _validate_and_clone_json(v, max_depth=max_depth, label=label, depth=depth + 1)
        return out
    raise RunSettingError(f"{label} contains non-JSON value of type {type(value).__name__}")


def _unescape_json_pointer_segment(segment: str, *, ref: str) -> str:
    """Unescape one RFC 6901 JSON Pointer segment (``~1`` -> ``/``, ``~0`` -> ``~``) fail-closed."""
    out: list[str] = []
    i = 0
    n = len(segment)
    while i < n:
        ch = segment[i]
        if ch == "~":
            if i + 1 >= n or segment[i + 1] not in ("0", "1"):
                raise RunSettingError(f"schema $ref {ref!r} contains an invalid JSON Pointer escape")
            out.append("~" if segment[i + 1] == "0" else "/")
            i += 2
        else:
            out.append(ch)
            i += 1
    return "".join(out)


def _parse_local_ref_parts(ref: str) -> tuple[str, ...]:
    """Parse and canonicalize a local ``#/$defs/...`` or ``#/definitions/...`` pointer per RFC 6901 §6."""
    if not isinstance(ref, str) or not ref.startswith("#/"):
        raise RunSettingError(
            f"schema $ref {ref!r} is forbidden; only local #/$defs/... or #/definitions/... references are allowed"
        )
    # RFC 6901 §6: percent-decode the entire URI fragment BEFORE splitting on '/'.
    fragment = unquote(ref[1:])
    raw_parts = fragment[1:].split("/")
    parts = tuple(_unescape_json_pointer_segment(p, ref=ref) for p in raw_parts)
    if len(parts) < 2 or parts[0] not in ("$defs", "definitions"):
        raise RunSettingError(
            f"schema $ref {ref!r} is forbidden; only local #/$defs/... or #/definitions/... references are allowed"
        )
    if any(not p for p in parts):
        raise RunSettingError(f"schema $ref {ref!r} contains an empty pointer segment")
    return parts


def resolve_local_ref(
    root_schema: Mapping[str, Any],  # Root JSON Schema mapping containing ``$defs`` or ``definitions``
    ref: str,  # Local JSON Pointer reference starting with ``#/$defs/`` or ``#/definitions/``
) -> dict[str, Any]:  # Referenced schema node as a dict
    """Resolve one local ``$ref`` pointer inside ``root_schema`` and fail closed if missing or non-local."""
    parts = _parse_local_ref_parts(ref)
    cur: Any = root_schema
    for seg in parts:
        if not isinstance(cur, Mapping) or seg not in cur:
            raise RunSettingError(f"schema $ref {ref!r} does not resolve inside schema")
        cur = cur[seg]
    if not isinstance(cur, Mapping):
        raise RunSettingError(f"schema $ref {ref!r} must resolve to a schema object")
    return dict(cur)


def _consume_regex_escape(pattern: str, idx: int) -> tuple[int, str]:
    """Consume one regex backslash escape starting at ``idx`` and return ``(next_idx, token_kind)``."""
    nxt = pattern[idx + 1]
    if nxt.isdigit():
        raise RunSettingError(f"schema regex pattern {pattern!r} forbids backreferences and octal escapes")
    if nxt in ("A", "Z", "b", "B"):
        return idx + 2, "anchor"
    if nxt == "x":
        return idx + 4, "atom"
    if nxt == "u":
        return idx + 6, "atom"
    if nxt == "U":
        return idx + 10, "atom"
    if nxt == "N":
        return pattern.index("}", idx + 2) + 1, "atom"
    return idx + 2, "atom"


def validate_safe_regex(
    pattern: str,  # Regular expression string from a JSON Schema ``pattern`` or ``patternProperties`` key
) -> None:  # Nothing; raises RunSettingError when unsafe or invalid
    """Validate that a regex compiles and stays strictly within a bounded $O(L^2)$ subset.

    Enforces ``MAX_PATTERN_LENGTH`` (256), ``MAX_PATTERN_REPEAT`` (64),
    ``MAX_PATTERN_FIXED_TOTAL`` (256), ``MAX_PATTERN_TOP_ALTERNATIONS`` (4), and
    ``MAX_PATTERN_GROUP_ALTERNATIONS`` (2). Forbids backreferences, lookarounds,
    inline flags, comments, quantified groups, and more than two variable
    quantifiers per start-anchored top-level branch (or one when unanchored).
    """
    if not isinstance(pattern, str):
        raise RunSettingError(f"schema regex pattern must be a string, got {type(pattern).__name__}")
    if "\x00" in pattern:
        raise RunSettingError("schema regex pattern must not contain NUL bytes")
    if len(pattern) > MAX_PATTERN_LENGTH:
        raise RunSettingError(f"schema regex pattern length {len(pattern)} exceeds limit {MAX_PATTERN_LENGTH}")
    try:
        re.compile(pattern)
    except re.error as exc:
        raise RunSettingError(f"invalid schema regex pattern {pattern!r}: {exc}") from exc

    paren_depth = 0
    in_char_class = False
    top_alternations = 0
    group_alternations = 0
    total_fixed_reps = 0
    branch_at_start = True
    branch_anchored_start = False
    branch_var_quantifiers = 0
    last_token_kind = "none"  # "none", "anchor", "atom", "group", "quantifier"

    i = 0
    n = len(pattern)
    while i < n:
        ch = pattern[i]
        if in_char_class:
            if ch == "\\":
                i += 2
                continue
            if ch == "]":
                in_char_class = False
                last_token_kind = "atom"
            i += 1
            continue

        if ch == "\\":
            nxt = pattern[i + 1]
            next_i, kind = _consume_regex_escape(pattern, i)
            if paren_depth == 0 and branch_at_start:
                branch_anchored_start = nxt == "A"
                branch_at_start = False
            last_token_kind = kind
            i = next_i
            continue

        if ch == "[":
            if paren_depth == 0 and branch_at_start:
                branch_at_start = False
            in_char_class = True
            last_token_kind = "none"
            i += 1
            # A leading ']' right after '[' or '[^' is a literal member in Python regex classes.
            if i < n and pattern[i] == "^":
                i += 1
            if i < n and pattern[i] == "]":
                i += 1
            continue

        if ch == "(":
            if paren_depth == 0 and branch_at_start:
                branch_at_start = False
            step_open = 1
            if i + 1 < n and pattern[i + 1] == "?":
                if pattern.startswith("(?:", i):
                    step_open = 3
                elif (named_m := _NAMED_GROUP_RE.match(pattern[i:])) is not None:
                    step_open = len(named_m.group(0))
                else:
                    raise RunSettingError(
                        f"schema regex pattern {pattern!r} forbids inline flags, lookarounds, backreferences, and "
                        "unsafe extensions"
                    )
            paren_depth += 1
            last_token_kind = "none"
            i += step_open
            continue

        if ch == ")":
            paren_depth -= 1
            last_token_kind = "group"
            i += 1
            continue

        if ch == "|":
            if paren_depth == 0:
                top_alternations += 1
                if top_alternations > MAX_PATTERN_TOP_ALTERNATIONS:
                    raise RunSettingError(
                        f"schema regex pattern {pattern!r} exceeds maximum top-level alternations "
                        f"({MAX_PATTERN_TOP_ALTERNATIONS})"
                    )
                branch_at_start = True
                branch_anchored_start = False
                branch_var_quantifiers = 0
            else:
                group_alternations += 1
                if group_alternations > MAX_PATTERN_GROUP_ALTERNATIONS:
                    raise RunSettingError(
                        f"schema regex pattern {pattern!r} exceeds maximum parenthesized alternations "
                        f"({MAX_PATTERN_GROUP_ALTERNATIONS})"
                    )
            last_token_kind = "none"
            i += 1
            continue

        if ch in ("*", "+", "?") or ch == "{":
            is_variable = False
            step = 1
            if ch in ("*", "+", "?"):
                is_variable = True
            else:
                m = _REPEAT_RE.match(pattern[i:])
                if m is None:
                    if paren_depth == 0 and branch_at_start:
                        branch_at_start = False
                    last_token_kind = "atom"
                    i += 1
                    continue
                low_s, high_s, upper_only_s = m.group(1), m.group(2), m.group(3)
                if upper_only_s is not None:
                    low = 0
                    high: int | None = int(upper_only_s)
                    is_variable = high != 0
                else:
                    low = int(low_s)
                    if high_s is None:
                        high = low
                        is_variable = False
                    elif high_s == "":
                        high = None
                        is_variable = True
                    else:
                        high = int(high_s)
                        is_variable = high != low
                if low > MAX_PATTERN_REPEAT or (high is not None and high > MAX_PATTERN_REPEAT):
                    raise RunSettingError(
                        f"schema regex quantifier bound exceeds limit {MAX_PATTERN_REPEAT} in {pattern!r}"
                    )
                if not is_variable:
                    total_fixed_reps += low
                    if total_fixed_reps > MAX_PATTERN_FIXED_TOTAL:
                        raise RunSettingError(
                            f"schema regex total fixed repetitions exceed limit {MAX_PATTERN_FIXED_TOTAL} "
                            f"in {pattern!r}"
                        )
                step = len(m.group(0))

            if last_token_kind == "group":
                raise RunSettingError(
                    f"schema regex pattern {pattern!r} forbids quantified groups (nested quantifiers/alternations)"
                )
            if last_token_kind != "atom":
                raise RunSettingError(
                    f"schema regex pattern {pattern!r} forbids stacked, possessive, or anchor quantifiers"
                )
            if is_variable:
                branch_var_quantifiers += 1
                var_limit = 2 if branch_anchored_start else 1
                if branch_var_quantifiers > var_limit:
                    raise RunSettingError(
                        f"schema regex pattern {pattern!r} exceeds maximum variable quantifiers ({var_limit}) "
                        "for its branch"
                    )
            last_token_kind = "quantifier"
            i += step
            # Allow a single lazy modifier ('?') after a quantifier; reject possessive ('+') or further chaining.
            if i < n and pattern[i] == "?":
                i += 1
            continue

        if ch in ("^", "$"):
            if paren_depth == 0 and branch_at_start:
                branch_anchored_start = ch == "^"
                branch_at_start = False
            last_token_kind = "anchor"
            i += 1
            continue

        if paren_depth == 0 and branch_at_start:
            branch_at_start = False
        last_token_kind = "atom"
        i += 1


def _bump_schema_node(counter: list[int]) -> None:
    """Increment the schema node counter and fail closed when ``MAX_SCHEMA_NODES`` is exceeded."""
    counter[0] += 1
    if counter[0] > MAX_SCHEMA_NODES:
        raise RunSettingError(f"schema exceeds maximum node count {MAX_SCHEMA_NODES}")


def _count_json_nodes(node: Any, counter: list[int]) -> None:
    """Count every JSON dict/list node in a schema tree and fail closed past ``MAX_SCHEMA_NODES``."""
    if isinstance(node, list):
        _bump_schema_node(counter)
        for item in node:
            _count_json_nodes(item, counter)
        return
    if isinstance(node, Mapping):
        _bump_schema_node(counter)
        for val in node.values():
            _count_json_nodes(val, counter)


def _iter_child_subschemas(node: Mapping[str, Any], *, skip_defs_key: bool = False) -> list[Mapping[str, Any]]:
    """Return child JSON Schema objects found in Draft 2020-12 schema-valued keywords only."""
    children: list[Mapping[str, Any]] = []
    for key, val in node.items():
        if skip_defs_key and key in ("$defs", "definitions"):
            continue
        if key in _SUBSCHEMA_SINGLE_KEYS:
            if isinstance(val, Mapping):
                children.append(val)
        elif key in _SUBSCHEMA_LIST_KEYS and isinstance(val, list):
            children.extend(item for item in val if isinstance(item, Mapping))
        elif key in _SUBSCHEMA_MAP_KEYS and isinstance(val, Mapping):
            children.extend(sub for sub in val.values() if isinstance(sub, Mapping))
    return children


def _walk_schema_security(
    node: Mapping[str, Any],
    root: Mapping[str, Any],
    *,
    seen_refs: set[tuple[str, ...]],
) -> None:
    """Walk schema-valued positions only to enforce local-only ``$ref``, forbid ``$id``, and validate regexes."""
    for bad_key in _FORBIDDEN_REF_KEYS:
        if bad_key in node:
            raise RunSettingError(f"schema forbids {bad_key}")
    if "$id" in node:
        raise RunSettingError(f"schema forbids $id ({node['$id']!r}); wait schemas must be self-contained")
    if "$ref" in node:
        ref = node["$ref"]
        canon_parts = _parse_local_ref_parts(ref)
        target = resolve_local_ref(root, ref)
        if canon_parts not in seen_refs:
            seen_refs.add(canon_parts)
            _walk_schema_security(target, root, seen_refs=seen_refs)
    if "pattern" in node:
        validate_safe_regex(node["pattern"])
    if "patternProperties" in node:
        pp = node["patternProperties"]
        if not isinstance(pp, Mapping):
            raise RunSettingError("schema patternProperties must be a mapping")
        if len(pp) > MAX_PATTERN_PROPERTIES_PER_OBJECT:
            raise RunSettingError(
                f"schema patternProperties entry count {len(pp)} exceeds limit {MAX_PATTERN_PROPERTIES_PER_OBJECT}"
            )
        for pat in pp:
            validate_safe_regex(pat)

    for child in _iter_child_subschemas(node):
        _walk_schema_security(child, root, seen_refs=seen_refs)


def _schema_has_pattern_properties(
    node: Mapping[str, Any],
    root: Mapping[str, Any] | None = None,
    *,
    seen_refs: set[tuple[str, ...]] | None = None,
) -> bool:
    """Return True if any schema-valued object or local ``$ref`` target uses ``patternProperties``."""
    root_map = root if root is not None else node
    visited = seen_refs if seen_refs is not None else set()
    if "patternProperties" in node:
        return True
    if "$ref" in node:
        canon_parts = _parse_local_ref_parts(node["$ref"])
        if canon_parts not in visited:
            visited.add(canon_parts)
            target = resolve_local_ref(root_map, node["$ref"])
            if _schema_has_pattern_properties(target, root_map, seen_refs=visited):
                return True
    for child in _iter_child_subschemas(node):
        if _schema_has_pattern_properties(child, root_map, seen_refs=visited):
            return True
    return False


def _enforce_pattern_property_key_limits(payload: Any) -> None:
    """Fail closed when ``payload`` has oversized keys or too many keys for ``patternProperties`` matching."""
    key_count = [0]

    def _walk(node: Any) -> None:
        """Traverse JSON containers enforcing key length and count caps."""
        if isinstance(node, list):
            for item in node:
                _walk(item)
            return
        if isinstance(node, Mapping):
            for k, v in node.items():
                if len(k) > MAX_PATTERN_MATCH_CHARS:
                    raise RunSettingError(
                        f"wait response object key length {len(k)} exceeds maximum {MAX_PATTERN_MATCH_CHARS} "
                        "for patternProperties matching"
                    )
                key_count[0] += 1
                if key_count[0] > MAX_REGEX_EVALUATIONS:
                    raise RunSettingError(
                        f"wait response exceeds maximum object keys ({MAX_REGEX_EVALUATIONS}) "
                        "for patternProperties matching"
                    )
                _walk(v)

    _walk(payload)


def _check_ref_graph(root: Mapping[str, Any]) -> None:
    """Reject cyclic local ``$ref`` pointers (including percent-encoded sub-pointers) and exponential DAG blowup."""
    budget = [0]

    def _expand(node: Mapping[str, Any], visiting: frozenset[tuple[str, ...]], *, skip_defs_key: bool) -> None:
        """Traverse schema-valued positions expanding every local ``$ref`` within ``MAX_EXPANDED_SCHEMA_NODES``."""
        budget[0] += 1
        if budget[0] > MAX_EXPANDED_SCHEMA_NODES:
            raise RunSettingError(f"schema $ref expansion exceeds maximum node budget {MAX_EXPANDED_SCHEMA_NODES}")
        if "$ref" in node:
            ref = node["$ref"]
            canon_parts = _parse_local_ref_parts(ref)
            if canon_parts in visiting:
                raise RunSettingError(f"schema contains cyclic $ref involving {ref!r}")
            target = resolve_local_ref(root, ref)
            _expand(target, visiting | {canon_parts}, skip_defs_key=False)
        for child in _iter_child_subschemas(node, skip_defs_key=skip_defs_key):
            _expand(child, visiting, skip_defs_key=False)

    _expand(root, frozenset(), skip_defs_key=True)
    # Also verify every definition entry directly so unreferenced cyclic definitions cannot slip through.
    for defs_key in ("$defs", "definitions"):
        defs_map = root.get(defs_key)
        if isinstance(defs_map, Mapping):
            for def_name, def_schema in defs_map.items():
                if isinstance(def_schema, Mapping):
                    _expand(def_schema, frozenset({(defs_key, def_name)}), skip_defs_key=False)


def schema_from_model_or_dict(
    schema: type[BaseModel] | Mapping[str, Any],  # Pydantic BaseModel subclass or JSON Schema mapping
) -> dict[str, Any]:  # Validated deep-copied JSON Schema mapping
    """Normalize and validate a Pydantic model or JSON Schema mapping under Draft 2020-12.

    Enforces finite JSON, byte/depth/node/integer limits, forbidden
    ``$id``/``$dynamicRef``/``$recursiveRef`` keywords, local-only acyclic ``$ref``
    pointers (RFC 6901 §6), and ReDoS-safe regexes before running
    ``Draft202012Validator.check_schema``.
    """
    if isinstance(schema, type) and issubclass(schema, BaseModel):
        raw_input: Any = schema.model_json_schema()
        if not isinstance(raw_input, Mapping):  # pragma: no cover - defensive guard against custom model_json_schema
            raise RunSettingError("wait schema must produce a JSON object")
    elif isinstance(schema, Mapping):
        raw_input = schema
    else:
        raise RunSettingError(
            f"wait schema must be a Pydantic BaseModel subclass or JSON Schema mapping, got {type(schema).__name__}"
        )

    raw = _validate_and_clone_json(raw_input, max_depth=MAX_SCHEMA_DEPTH, label="wait schema")
    encoded = _canonical(raw).encode("utf-8")
    if len(encoded) > MAX_SCHEMA_BYTES:
        raise RunSettingError(f"wait schema size {len(encoded)} bytes exceeds limit {MAX_SCHEMA_BYTES}")

    _count_json_nodes(raw, [0])
    _walk_schema_security(raw, raw, seen_refs=set())
    _check_ref_graph(raw)

    try:
        Draft202012Validator.check_schema(raw)
    except SchemaError as exc:
        raise RunSettingError(f"invalid JSON Schema (Draft 2020-12): {exc.message}") from exc
    return raw


def validate_wait_schema(
    schema: type[BaseModel] | Mapping[str, Any],  # Pydantic BaseModel subclass or JSON Schema mapping
) -> tuple[dict[str, Any], str]:  # (validated_schema_dict, canonical_sha256)
    """Validate a wait response schema and return ``(schema_dict, schema_sha256)``."""
    validated = schema_from_model_or_dict(schema)
    digest = sha256_bytes(_canonical(validated).encode("utf-8"))
    return validated, digest


def validate_wait_response(
    schema: type[BaseModel] | Mapping[str, Any],  # Pydantic BaseModel subclass or JSON Schema mapping
    response: Any,  # Human response payload (JSON-compatible value or BaseModel instance)
) -> tuple[Any, str]:  # (validated_response_value, canonical_sha256)
    """Validate a human response payload against ``schema`` with remote ``$ref`` resolution disabled.

    Enforces ``MAX_RESPONSE_BYTES`` (262,144), ``MAX_RESPONSE_DEPTH`` (16),
    ``MAX_PATTERN_MATCH_CHARS`` (1,024), and ``MAX_REGEX_EVALUATIONS`` (256).
    Returns an isolated JSON-compatible response and its canonical SHA-256 hex digest.
    Raises ``RunSettingError`` when either the schema or the response is invalid.
    """
    is_model = isinstance(schema, type) and issubclass(schema, BaseModel)
    schema_dict = schema_from_model_or_dict(schema)
    raw_payload: Any = response.model_dump(mode="json") if isinstance(response, BaseModel) else response
    payload = _validate_and_clone_json(raw_payload, max_depth=MAX_RESPONSE_DEPTH, label="wait response")
    encoded = _canonical(payload).encode("utf-8")
    if len(encoded) > MAX_RESPONSE_BYTES:
        raise RunSettingError(f"wait response size {len(encoded)} bytes exceeds limit {MAX_RESPONSE_BYTES}")

    if _schema_has_pattern_properties(schema_dict):
        _enforce_pattern_property_key_limits(payload)

    validator = _BOUNDED_VALIDATOR_CLS(schema_dict, registry=_NO_REMOTE_REGISTRY)
    budget_token = _REGEX_BUDGET_VAR.set([MAX_REGEX_EVALUATIONS])
    try:
        try:
            errors = sorted(validator.iter_errors(payload), key=lambda e: list(e.absolute_path))
        except referencing.exceptions.Unresolvable as exc:  # pragma: no cover - defensive guard after pre-validation
            raise RunSettingError(f"wait response schema $ref failed to resolve: {exc}") from exc
    finally:
        _REGEX_BUDGET_VAR.reset(budget_token)
    if errors:
        first = errors[0]
        loc = ".".join(str(p) for p in first.absolute_path) or "<root>"
        raise RunSettingError(f"wait response failed schema validation at {loc}: {first.message}")

    if is_model:
        try:
            schema.model_validate(payload)
        except ValidationError as exc:
            raise RunSettingError(f"wait response failed {schema.__name__} validation: {exc}") from exc

    digest = sha256_bytes(json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8"))
    return payload, digest
