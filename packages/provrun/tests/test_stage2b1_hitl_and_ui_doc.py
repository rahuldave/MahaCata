"""Focused tests for PR 2B-1: provrun.hitl, provrun.ui_doc, and HITL evidence/OTel events."""

from __future__ import annotations

import collections
import json
import os
import subprocess
import sys
from enum import Enum
from pathlib import Path
from typing import Any, Literal

import pytest
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from provevi.events import canonical as canonical_json
from provevi.events import sha256_bytes
from pydantic import BaseModel, ConfigDict

import provrun.otel as provrun_otel
from provrun.errors import RunSettingError
from provrun.evidence import EVENT_TYPES, EvidenceRecorder
from provrun.hitl import (
    BUILTIN_HITL_MODELS,
    MAX_PATTERN_LENGTH,
    MAX_PATTERN_MATCH_CHARS,
    MAX_PATTERN_PROPERTIES_PER_OBJECT,
    MAX_REGEX_EVALUATIONS,
    MAX_RESPONSE_BYTES,
    MAX_RESPONSE_DEPTH,
    MAX_SCHEMA_BYTES,
    MAX_SCHEMA_NODES,
    ApprovalResponse,
    ChoiceResponse,
    QuestionResponse,
    resolve_local_ref,
    schema_from_model_or_dict,
    validate_safe_regex,
    validate_wait_response,
    validate_wait_schema,
)
from provrun.ui_doc import (
    MAX_TABLE_CELL_CHARS,
    MAX_TABLE_COLUMNS,
    MAX_TABLE_ROWS,
    MAX_UI_DOC_BYTES,
    MAX_UI_DOC_NODES,
    compile_ui_doc,
    parse_ui_doc,
    resolve_output_artifact_path,
    resolve_table_rows,
    serialize_ui_doc_ast,
    validate_ui_doc_artifact_ref,
)


def test_builtin_hitl_models_and_response_validation() -> None:
    """Built-in HITL Pydantic models validate valid payloads and reject extra or wrong-typed fields."""
    assert set(BUILTIN_HITL_MODELS) == {"approval", "question", "choice"}

    # Importing provrun lazily resolves HITL/ui_doc symbols without loading pydantic/logfire at import time.
    import provrun

    assert provrun.ApprovalResponse is ApprovalResponse
    assert provrun.compile_ui_doc is compile_ui_doc
    with pytest.raises(AttributeError, match="has no attribute"):
        _ = provrun._nonexistent_stage2b1_attr  # type: ignore[attr-defined] - testing PEP 562 __getattr__
    probe = subprocess.run(
        [
            sys.executable,
            "-c",
            "import sys, provrun; assert 'logfire' not in sys.modules and 'pydantic' not in sys.modules",
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    assert probe.returncode == 0, probe.stderr

    schema, schema_sha = validate_wait_schema(ApprovalResponse)
    assert schema_sha == sha256_bytes(canonical_json(schema).encode("utf-8"))
    assert len(schema_sha) == 64 and schema_sha == schema_sha.lower()
    assert schema["additionalProperties"] is False

    # Canonical SHA-256 digests are key-order invariant for both schema dicts and response dicts.
    s1, s1_sha = validate_wait_schema(
        {"type": "object", "properties": {"b": {"type": "string"}, "a": {"type": "integer"}}}
    )
    s2, s2_sha = validate_wait_schema(
        {"properties": {"a": {"type": "integer"}, "b": {"type": "string"}}, "type": "object"}
    )
    assert s1 == s2 and s1_sha == s2_sha == sha256_bytes(canonical_json(s1).encode("utf-8"))

    ok_val, resp_sha = validate_wait_response(
        ApprovalResponse, {"approved": True, "comment": "looks good", "conditions": ["read-only"]}
    )
    assert ok_val == {"approved": True, "comment": "looks good", "conditions": ["read-only"]}
    assert resp_sha == sha256_bytes(canonical_json(ok_val).encode("utf-8"))
    _, resp_sha_reordered = validate_wait_response(
        ApprovalResponse, {"conditions": ["read-only"], "comment": "looks good", "approved": True}
    )
    assert resp_sha_reordered == resp_sha

    model_inst = QuestionResponse(answer="Proceed with option B")
    q_val, _ = validate_wait_response(QuestionResponse, model_inst)
    assert q_val == {"answer": "Proceed with option B"}

    c_val, _ = validate_wait_response(ChoiceResponse, {"selected": ["opt1"], "other_text": ""})
    assert c_val["selected"] == ["opt1"]

    with pytest.raises(RunSettingError, match="failed schema validation"):
        validate_wait_response(ApprovalResponse, {"approved": True, "unexpected": 1})
    with pytest.raises(RunSettingError, match="failed schema validation"):
        validate_wait_response(ApprovalResponse, {"approved": "yes"})
    with pytest.raises(RunSettingError, match="must be a Pydantic BaseModel"):
        schema_from_model_or_dict("not-a-schema")  # type: ignore[arg-type] - testing runtime guard

    # Custom Pydantic field_validator is enforced even after Draft 2020-12 passes.
    from pydantic import field_validator

    class _CustomValidated(BaseModel):
        code: str

        @field_validator("code")
        @classmethod
        def _must_start_ok(cls, v: str) -> str:
            if not v.startswith("OK-"):
                raise ValueError("must start with OK-")
            return v

    assert validate_wait_response(_CustomValidated, {"code": "OK-1"})[0] == {"code": "OK-1"}
    with pytest.raises(RunSettingError, match="failed _CustomValidated validation"):
        validate_wait_response(_CustomValidated, {"code": "BAD-1"})


def test_hitl_schema_blocks_remote_refs_cycles_limits_and_non_finite() -> None:
    """Schema validation disables remote $ref/$id, blocks $ref cycles, and enforces byte/depth/node limits."""
    # Valid local $defs with escaped pointer token (~1 -> /) and diamond (acyclic) $ref graph.
    valid_local = {
        "type": "object",
        "$defs": {
            "sub/type": {"type": "string", "minLength": 1, "pattern": "^[a-z]+$"},
            "left": {"$ref": "#/$defs/sub~1type"},
            "right": {"$ref": "#/$defs/sub~1type"},
        },
        "properties": {
            "name": {"$ref": "#/$defs/left"},
            "alias": {"$ref": "#/$defs/right"},
            "count": {"type": "integer", "minimum": 1},
            "score": {"type": "number", "minimum": 0.5},
        },
        "required": ["name"],
    }
    res = resolve_local_ref(valid_local, "#/$defs/sub~1type")
    assert res == {"type": "string", "minLength": 1, "pattern": "^[a-z]+$"}
    val, _ = validate_wait_response(valid_local, {"name": "alice", "alias": "bob", "count": 3, "score": 1.25})
    assert val == {"name": "alice", "alias": "bob", "count": 3, "score": 1.25}

    # Defense-in-depth remote retrieval hook always refuses external URIs.
    import referencing.exceptions

    from provrun.hitl import _NO_REMOTE_REGISTRY

    with pytest.raises(referencing.exceptions.NoSuchResource):
        _NO_REMOTE_REGISTRY.get_or_retrieve("https://evil.example/schema.json")

    for bad_ref in ("https://evil.example/schema.json", "file:///etc/passwd", "#", "#/$defs/"):
        with pytest.raises(RunSettingError, match=r"forbidden|empty pointer"):
            schema_from_model_or_dict({"$ref": bad_ref})

    with pytest.raises(RunSettingError, match="does not resolve"):
        schema_from_model_or_dict({"$defs": {}, "properties": {"a": {"$ref": "#/$defs/missing"}}})

    with pytest.raises(RunSettingError, match="must resolve to a schema object"):
        schema_from_model_or_dict({"$defs": {"bad": 42}, "properties": {"a": {"$ref": "#/$defs/bad"}}})

    for bad_key in ("$dynamicRef", "$recursiveRef"):
        with pytest.raises(RunSettingError, match=r"forbids \$"):
            schema_from_model_or_dict({bad_key: "#/$defs/x"})

    for bad_id in ("https://evil.example/s.json", "inner.json"):
        with pytest.raises(RunSettingError, match="forbids \\$id"):
            schema_from_model_or_dict({"$id": bad_id, "type": "object"})

    # Percent-encoded local $ref resolves consistently with Draft 2020-12 and catches encoded self-cycles.
    pct_cycle = {
        "type": "object",
        "$defs": {
            "a b": {"anyOf": [{"$ref": "#/$defs/a%20b"}, {"type": "null"}]},
            "a%20b": {"type": "boolean"},
        },
        "properties": {"x": {"$ref": "#/$defs/a b"}},
    }
    with pytest.raises(RunSettingError, match="cyclic \\$ref"):
        schema_from_model_or_dict(pct_cycle)

    pct_valid = {
        "type": "object",
        "$defs": {"a b": {"type": "string"}, "a%20b": {"type": "boolean"}},
        "properties": {"flag": {"$ref": "#/$defs/a%20b"}},
        "required": ["flag"],
    }
    with pytest.raises(RunSettingError, match="requires a boolean schema property"):
        compile_ui_doc('<Confirm name="flag" />', schema=pct_valid)
    assert validate_wait_response(pct_valid, {"flag": "yes"})[0] == {"flag": "yes"}

    # RFC 6901 §6: %2F percent-decodes BEFORE splitting on '/', matching referencing (no cycle bypass or confusion).
    pct_slash_cycle = {
        "type": "object",
        "$defs": {
            "foo/bar": {"type": "string"},
            "foo": {"bar": {"$ref": "#/$defs/foo%2Fbar"}},
        },
        "properties": {"ok": {"$ref": "#/$defs/foo%2Fbar"}},
    }
    with pytest.raises(RunSettingError, match="cyclic \\$ref"):
        schema_from_model_or_dict(pct_slash_cycle)

    pct_slash_missing = {
        "type": "object",
        "$defs": {"foo/bar": {"type": "boolean"}},
        "properties": {"ok": {"$ref": "#/$defs/foo%2Fbar"}},
    }
    with pytest.raises(RunSettingError, match="does not resolve"):
        schema_from_model_or_dict(pct_slash_missing)

    pct_slash_consistent = {
        "type": "object",
        "$defs": {"foo/bar": {"type": "boolean"}, "foo": {"bar": {"type": "string"}}},
        "properties": {"ok": {"$ref": "#/$defs/foo%2Fbar"}, "esc": {"$ref": "#/$defs/foo~1bar"}},
    }
    with pytest.raises(RunSettingError, match="requires a boolean schema property"):
        compile_ui_doc('<Confirm name="ok" />', schema=pct_slash_consistent)
    assert compile_ui_doc('<Field name="ok" />\n<Confirm name="esc" />', schema=pct_slash_consistent)[
        "bound_fields"
    ] == ["ok", "esc"]
    assert validate_wait_response(pct_slash_consistent, {"ok": "hello", "esc": True})[0] == {
        "ok": "hello",
        "esc": True,
    }
    with pytest.raises(RunSettingError, match="invalid JSON Pointer escape"):
        schema_from_model_or_dict({"$defs": {"a": {"type": "string"}}, "$ref": "#/$defs/a~2b"})
    with pytest.raises(RunSettingError, match="only local #/\\$defs"):
        schema_from_model_or_dict({"$ref": "#/other/a"})

    # Direct, indirect, and sub-pointer $ref cycles fail closed (and compile_ui_doc fails via schema check too).
    cyclic_schema = {
        "$defs": {
            "A": {"type": "object", "properties": {"b": {"$ref": "#/$defs/B"}}},
            "B": {"type": "object", "properties": {"a": {"$ref": "#/$defs/A"}}},
        },
        "$ref": "#/$defs/A",
    }
    with pytest.raises(RunSettingError, match="cyclic \\$ref"):
        schema_from_model_or_dict(cyclic_schema)

    sub_pointer_cycle = {
        "$defs": {
            "A": {
                "type": "object",
                "properties": {
                    "loop": {"$ref": "#/$defs/A/properties/loop"},
                },
            }
        },
        "type": "object",
        "properties": {"x": {"$ref": "#/$defs/A/properties/loop"}},
    }
    with pytest.raises(RunSettingError, match="cyclic \\$ref"):
        schema_from_model_or_dict(sub_pointer_cycle)
    with pytest.raises(RunSettingError, match="cyclic \\$ref"):
        compile_ui_doc('<Field name="x" />', schema=sub_pointer_cycle)

    # Exponential diamond $ref DAG fails closed within node expansion budget instead of hanging.
    dag_defs: dict[str, Any] = {"d0": {"type": "string", "minLength": 1}}
    for k in range(1, 19):
        dag_defs[f"d{k}"] = {"allOf": [{"$ref": f"#/$defs/d{k - 1}"}, {"$ref": f"#/$defs/d{k - 1}"}]}
    with pytest.raises(RunSettingError, match="expansion exceeds maximum node budget"):
        schema_from_model_or_dict({"$defs": dag_defs, "$ref": "#/$defs/d18"})

    # Huge integers fail with RunSettingError instead of uncaught ValueError on JSON string conversion.
    with pytest.raises(RunSettingError, match="exceeds maximum magnitude"):
        schema_from_model_or_dict({"type": "integer", "maximum": 10**5000})
    with pytest.raises(RunSettingError, match="exceeds maximum magnitude"):
        validate_wait_response({"type": "integer"}, 10**5000)

    # Non-finite JSON, non-string keys, non-JSON objects, depth, size, node count, invalid Draft 2020-12.
    with pytest.raises(RunSettingError, match="finite JSON numbers"):
        schema_from_model_or_dict({"type": "number", "maximum": float("nan")})
    with pytest.raises(RunSettingError, match="mapping keys must be strings"):
        schema_from_model_or_dict({1: "bad"})  # type: ignore[dict-item] - testing runtime guard
    with pytest.raises(RunSettingError, match="non-JSON value"):
        schema_from_model_or_dict({"type": "string", "default": object()})
    with pytest.raises(RunSettingError, match="invalid JSON Schema"):
        schema_from_model_or_dict({"type": "not-a-valid-json-type"})

    deep: dict[str, Any] = {"type": "string"}
    for _ in range(1200):
        deep = {"items": deep}
    with pytest.raises(RunSettingError, match="maximum nesting depth"):
        schema_from_model_or_dict(deep)

    deep_resp_huge: Any = "leaf"
    for _ in range(1200):
        deep_resp_huge = [deep_resp_huge]
    with pytest.raises(RunSettingError, match="maximum nesting depth"):
        validate_wait_response({"type": "array"}, deep_resp_huge)

    with pytest.raises(RunSettingError, match="exceeds limit"):
        schema_from_model_or_dict({"type": "string", "description": "x" * (MAX_SCHEMA_BYTES + 64)})

    wide = {"type": "object", "properties": {f"k{i}": {"type": "string"} for i in range(MAX_SCHEMA_NODES + 5)}}
    with pytest.raises(RunSettingError, match="maximum node count"):
        schema_from_model_or_dict(wide)

    # User property/definition names and raw data keywords (default/const) must not be misread as schema keywords.
    class _KeywordNamedModel(BaseModel):
        pattern: str
        patternProperties: str = "x"

    kw_schema, _ = validate_wait_schema(_KeywordNamedModel)
    assert "pattern" in kw_schema["properties"]
    assert compile_ui_doc(None, schema=_KeywordNamedModel)["fallback_fields"] == ["pattern", "patternProperties"]
    assert validate_wait_response(
        {
            "type": "object",
            "properties": {
                "$id": {"type": "string"},
                "$ref": {"type": "string"},
                "$dynamicRef": {"type": "string"},
                "patternProperties": {"type": "string"},
            },
            "default": {"pattern": "[not-a-regex", "$id": "http://example.invalid"},
            "const": {"k": "v"},
        },
        {"k": "v"},
    )[0] == {"k": "v"}
    # A user property literally named 'patternProperties' must NOT trigger the patternProperties 256-key cap.
    assert (
        len(
            validate_wait_response(
                {"type": "object", "properties": {"patternProperties": {"type": "string"}}},
                {f"k{i}": "v" for i in range(MAX_REGEX_EVALUATIONS + 20)},
            )[0]
        )
        == MAX_REGEX_EVALUATIONS + 20
    )
    # Nested sub-pointer $ref targets still get validated for unsafe regexes and patternProperties!
    with pytest.raises(RunSettingError, match="quantified groups"):
        schema_from_model_or_dict(
            {
                "$defs": {"box": {"hidden": {"type": "string", "pattern": "(a+)+"}}},
                "type": "object",
                "properties": {"v": {"$ref": "#/$defs/box/hidden"}},
            }
        )
    ref_pp_schema = {
        "$defs": {"box": {"hidden": {"type": "object", "patternProperties": {"^[a]+$": {"type": "string"}}}}},
        "$ref": "#/$defs/box/hidden",
    }
    with pytest.raises(RunSettingError, match="for patternProperties matching"):
        validate_wait_response(ref_pp_schema, {"a" * (MAX_PATTERN_MATCH_CHARS + 1): "v"})

    # Response payload limits (size, depth, NaN)
    with pytest.raises(RunSettingError, match="exceeds limit"):
        validate_wait_response({"type": "string"}, "a" * (MAX_RESPONSE_BYTES + 16))
    deep_resp: Any = "leaf"
    for _ in range(MAX_RESPONSE_DEPTH + 2):
        deep_resp = [deep_resp]
    with pytest.raises(RunSettingError, match="maximum nesting depth"):
        validate_wait_response({"type": "array"}, deep_resp)
    with pytest.raises(RunSettingError, match="finite JSON numbers"):
        validate_wait_response({"type": "number"}, float("inf"))


def test_hitl_safe_regex_validator_allows_safe_and_rejects_redos() -> None:
    """Regex validator accepts practical O(L^2)-bounded patterns and rejects ReDoS, backrefs, and unsafe extensions."""
    for good in (
        r"^[A-Z0-9_-]{1,32}$",
        r"^(?:yes|no)$",
        r"^[a-z]+@[a-z]+\.[a-z]{3}$",
        r"^[A-Z]{2,5}-[0-9]{1,6}$",
        r"^[]a-z][^]0-9]+?$",
        r"^foo{bar}$",
        r"^(?P<id>[0-9]{4})$",
        r"^[a-z]+[0-9]+$",
        r"^approve|reject$",
        r"\A[a-z]{,8}\Z",
        r"^[a-z]{2,2}\x41\u0041\U00000041\N{LATIN CAPITAL LETTER A}$",
        r"^[\]a]+$",
        r"[a-z]+",
        r"{literal}",
    ):
        validate_safe_regex(good)

    bad_cases = [
        (r"(a+)+$", "quantified groups"),
        (r"(a|aa)+$", "quantified groups"),
        (r"([a-z]+)*$", "quantified groups"),
        (r"(a{1,5}){1,5}$", "quantified groups"),
        (r"(a{1,}){1,}$", "quantified groups"),
        (r"(a?){30}a{30}", "quantified groups"),
        (r"(a{0,1}){28}a{28}", "quantified groups"),
        (r"^(?:[a-z]{0,1}){28}[a-z]{28}$", "quantified groups"),
        (r"(?:a)+a+!", "quantified groups"),
        (r"(?P<a>a)+a+!", "quantified groups"),
        (r"(?:a){1,64}a{1,64}!", "quantified groups"),
        (r"(?i)(a?){28}a{28}", "inline flags"),
        (r"(?x)(a+) +$", "inline flags"),
        (r"(?x:(a+) +)$", "inline flags"),
        ("(?x)#))\n", "inline flags"),
        (r"[a]+[aa]+!", "variable quantifiers"),
        (r"[a]+[aa]+[aaa]{0,64}!", "variable quantifiers"),
        (r"[a-z]*[a-zA-Z]*[a-z0-9]{0,64}!", "variable quantifiers"),
        (r"[\x00-\xff]*a[\x00-\xff]*b", "variable quantifiers"),
        (r"[ -~]+a[ -~]+b", "variable quantifiers"),
        (r"\x2e*\x2e*!", "variable quantifiers"),
        (r"[]a]+[a]+!", "variable quantifiers"),
        (r"^a+b+c+!", "variable quantifiers"),
        (r"^a|b+c+", "variable quantifiers"),
        (r"a*b*c*d*e*f", "variable quantifiers"),
        (r"a{0,5}b{0,5}c{0,5}d{0,5}", "variable quantifiers"),
        (r"a{0,50}a{0,50}b", "variable quantifiers"),
        (r".*.*x", "variable quantifiers"),
        (r".*a.*x", "variable quantifiers"),
        (r"(?:a|b)(?:c|d)(?:e|f)", "parenthesized alternations"),
        (r"a|b|c|d|e|f", "top-level alternations"),
        (r"a{60}a{60}a{60}a{60}a{60}", "total fixed repetitions"),
        (r"(a)\1+$", "backreferences"),
        (r"\0", "backreferences and octal"),
        (r"\b+", "invalid schema regex"),
        (r"(a)(?(1)b|c)", "unsafe extensions"),
        (r"(?P<x>a)(?P=x)$", "lookarounds"),
        (r"(?=foo)foo$", "lookarounds"),
        (r"(?!bar)foo$", "lookarounds"),
        (r"(?<=a)b$", "lookarounds"),
        (r"(?<!a)b$", "lookarounds"),
        (r"(?#comment)a$", "unsafe extensions"),
        (r"a{65}$", "exceeds limit"),
        (r"a{1,65}$", "exceeds limit"),
        (r"a{,65}$", "exceeds limit"),
        (r"a++$", "stacked, possessive, or anchor"),
        (r"[unclosed", "invalid schema regex"),
        ("a\x00b", "NUL"),
        ("a" * (MAX_PATTERN_LENGTH + 1), "exceeds limit"),
    ]
    for pat, msg in bad_cases:
        with pytest.raises(RunSettingError, match=msg):
            validate_safe_regex(pat)

    with pytest.raises(RunSettingError, match="must be a string"):
        validate_safe_regex(123)  # type: ignore[arg-type] - testing runtime guard
    with pytest.raises(RunSettingError, match="patternProperties must be a mapping"):
        schema_from_model_or_dict({"type": "object", "patternProperties": ["bad"]})
    with pytest.raises(RunSettingError, match="quantified groups"):
        schema_from_model_or_dict({"type": "object", "patternProperties": {"(a+)+": {"type": "string"}}})
    with pytest.raises(RunSettingError, match="patternProperties entry count"):
        schema_from_model_or_dict(
            {
                "type": "object",
                "patternProperties": {
                    f"^k{i}$": {"type": "string"} for i in range(MAX_PATTERN_PROPERTIES_PER_OBJECT + 1)
                },
            }
        )

    # Runtime pattern + patternProperties validators enforce length caps and regex evaluation budgets.
    pat_schema = {"type": "object", "properties": {"v": {"pattern": "^[a-z]+$"}}}
    assert validate_wait_response(pat_schema, {"v": 42})[0] == {"v": 42}
    with pytest.raises(RunSettingError, match="does not match"):
        validate_wait_response(pat_schema, {"v": "BAD123"})
    with pytest.raises(RunSettingError, match="exceeds maximum"):
        validate_wait_response(pat_schema, {"v": "a" * (MAX_PATTERN_MATCH_CHARS + 1)})

    pp_schema = {
        "type": "object",
        "patternProperties": {"^[a]+$": {"type": "string"}},
        "additionalProperties": False,
    }
    assert validate_wait_response(pp_schema, {"aaa": "ok"})[0] == {"aaa": "ok"}
    with pytest.raises(RunSettingError, match="failed schema validation"):
        validate_wait_response(pp_schema, {"aaa": 123})
    assert validate_wait_response({"patternProperties": {"^a": {"type": "string"}}}, ["not-an-object"])[0] == [
        "not-an-object"
    ]
    assert validate_wait_response({"type": "array", "items": pp_schema}, [{"aaa": "ok"}])[0] == [{"aaa": "ok"}]
    with pytest.raises(RunSettingError, match="exceeds maximum .* for patternProperties matching"):
        validate_wait_response(pp_schema, {"a" * (MAX_PATTERN_MATCH_CHARS + 1): "v"})
    with pytest.raises(RunSettingError, match="exceeds maximum object keys"):
        validate_wait_response(pp_schema, {f"a{i}": "v" for i in range(MAX_REGEX_EVALUATIONS + 1)})
    # Exceeding MAX_REGEX_EVALUATIONS via array of pattern-validated strings or multi-pattern patternProperties fails.
    arr_pat_schema = {"type": "array", "items": {"type": "string", "pattern": "^[a-z]+$"}}
    with pytest.raises(RunSettingError, match="exceeded maximum regex evaluations"):
        validate_wait_response(arr_pat_schema, ["abc"] * (MAX_REGEX_EVALUATIONS + 1))
    multi_pp_schema = {
        "type": "object",
        "patternProperties": {f"^p{i}$": {"type": "string"} for i in range(MAX_PATTERN_PROPERTIES_PER_OBJECT)},
    }
    with pytest.raises(RunSettingError, match="exceeded maximum regex evaluations"):
        validate_wait_response(
            multi_pp_schema,
            {f"k{i}": "v" for i in range((MAX_REGEX_EVALUATIONS // MAX_PATTERN_PROPERTIES_PER_OBJECT) + 1)},
        )


def test_ui_doc_parses_allowed_markdown_and_all_seven_tags() -> None:
    """compile_ui_doc parses allowed Markdown, all 7 tags, schema bindings, and appends required fallbacks."""

    class _Mode(str, Enum):
        FAST = "fast"
        SAFE = "safe"

    class _ReviewForm(BaseModel):
        model_config = ConfigDict(extra="forbid")

        approved: bool
        mode: _Mode
        tags: list[Literal["pii", "finance", "ops"]]
        comment: str
        reason: str  # Required and omitted from ui_doc -> must get generated fallback!
        priority: Literal["low", "high"]  # Required enum omitted -> choice fallback!
        flags: list[Literal["audit", "notify"]]  # Required array-enum omitted -> multi choice fallback!
        confirm_backup: bool  # Required bool omitted -> confirm fallback!
        optional_note: str | None = None

    doc = """
# Review SQL Export

Inspect the **target** *query* with `SELECT {col} FROM <tbl>` and [policy docs](https://example.com/policy).

- Verify row count
* Confirm schema

| Column | Type |
|---|---|
| id | int |
| email | text |

<Callout kind="warning" title="High Impact">
This operation writes to `prod` tables.
</Callout>

<Callout kind="danger">Single-line **danger** note.</Callout>

<Table from="context.rows" columns="id,email" max-rows="50" caption="Preview" />
<Artifact ref="output:reports/query.sql" label="Export SQL" />
<Diff ref="run://acme/fin/dev/proj/exp/run-20260101T000000Z-12345678/output/workspace.patch" label="Patch" />
<Field name="comment" label="Comment" help="Explain decision" placeholder="Notes" multiline="true" readonly="false" />
<Choice name="mode" mode="single" label="Execution Mode" help="Pick one" />
<Choice name="tags" mode="multi" label="Data Tags" />
<Confirm name="approved" approve-label="Approve Export" reject-label="Reject Export" label="Decision" help="Required" />
"""
    ast = compile_ui_doc(doc, schema=_ReviewForm)
    assert ast["version"] == 1
    assert ast["bound_fields"] == ["comment", "mode", "tags", "approved"]
    assert ast["fallback_fields"] == ["reason", "priority", "flags", "confirm_backup"]
    assert ast["artifact_refs"] == [
        "output:reports/query.sql",
        "run://acme/fin/dev/proj/exp/run-20260101T000000Z-12345678/output/workspace.patch",
    ]
    node_types = [n["type"] for n in ast["nodes"]]
    assert "heading" in node_types
    assert "paragraph" in node_types
    assert "list" in node_types
    assert "markdown_table" in node_types
    assert node_types.count("callout") == 2
    assert "table" in node_types
    assert "artifact" in node_types
    assert "diff" in node_types

    # Assert exact compiled AST payloads for heading, paragraph, list, markdown_table, callouts, artifact, diff, tags.
    heading_node = next(n for n in ast["nodes"] if n["type"] == "heading")
    assert heading_node == {"type": "heading", "level": 1, "children": [{"type": "text", "text": "Review SQL Export"}]}

    para_node = next(n for n in ast["nodes"] if n["type"] == "paragraph")
    assert para_node == {
        "type": "paragraph",
        "children": [
            {"type": "text", "text": "Inspect the "},
            {"type": "strong", "children": [{"type": "text", "text": "target"}]},
            {"type": "text", "text": " "},
            {"type": "em", "children": [{"type": "text", "text": "query"}]},
            {"type": "text", "text": " with "},
            {"type": "code", "code": "SELECT {col} FROM <tbl>"},
            {"type": "text", "text": " and "},
            {"type": "link", "text": "policy docs", "href": "https://example.com/policy"},
            {"type": "text", "text": "."},
        ],
    }

    list_node = next(n for n in ast["nodes"] if n["type"] == "list")
    assert list_node == {
        "type": "list",
        "ordered": False,
        "items": [
            [{"type": "text", "text": "Verify row count"}],
            [{"type": "text", "text": "Confirm schema"}],
        ],
    }

    md_table_node = next(n for n in ast["nodes"] if n["type"] == "markdown_table")
    assert md_table_node == {
        "type": "markdown_table",
        "headers": [[{"type": "text", "text": "Column"}], [{"type": "text", "text": "Type"}]],
        "rows": [
            [[{"type": "text", "text": "id"}], [{"type": "text", "text": "int"}]],
            [[{"type": "text", "text": "email"}], [{"type": "text", "text": "text"}]],
        ],
    }

    callouts = [n for n in ast["nodes"] if n["type"] == "callout"]
    assert callouts == [
        {
            "type": "callout",
            "kind": "warning",
            "title": "High Impact",
            "children": [
                {
                    "type": "paragraph",
                    "children": [
                        {"type": "text", "text": "This operation writes to "},
                        {"type": "code", "code": "prod"},
                        {"type": "text", "text": " tables."},
                    ],
                }
            ],
        },
        {
            "type": "callout",
            "kind": "danger",
            "children": [
                {
                    "type": "paragraph",
                    "children": [
                        {"type": "text", "text": "Single-line "},
                        {"type": "strong", "children": [{"type": "text", "text": "danger"}]},
                        {"type": "text", "text": " note."},
                    ],
                }
            ],
        },
    ]

    artifact_node = next(n for n in ast["nodes"] if n["type"] == "artifact")
    assert artifact_node == {
        "type": "artifact",
        "ref": "output:reports/query.sql",
        "scheme": "output",
        "label": "Export SQL",
    }
    diff_node = next(n for n in ast["nodes"] if n["type"] == "diff")
    assert diff_node == {
        "type": "diff",
        "ref": "run://acme/fin/dev/proj/exp/run-20260101T000000Z-12345678/output/workspace.patch",
        "scheme": "run",
        "label": "Patch",
    }

    by_name = {n["name"]: n for n in ast["nodes"] if "name" in n}
    assert by_name["comment"]["label"] == "Comment"
    assert by_name["comment"]["help"] == "Explain decision"
    assert by_name["comment"]["placeholder"] == "Notes"
    assert by_name["comment"]["multiline"] is True and by_name["comment"]["readonly"] is False
    assert by_name["mode"]["options"] == ["fast", "safe"] and by_name["mode"]["mode"] == "single"
    assert by_name["tags"]["options"] == ["pii", "finance", "ops"] and by_name["tags"]["mode"] == "multi"
    assert by_name["approved"]["approve_label"] == "Approve Export"
    assert by_name["approved"]["reject_label"] == "Reject Export"
    tbl_node = next(n for n in ast["nodes"] if n["type"] == "table")
    assert tbl_node["from_path"] == ["context", "rows"]
    assert tbl_node["columns"] == ["id", "email"]
    assert tbl_node["max_rows"] == 50 and tbl_node["caption"] == "Preview"

    # Check generated fallback control types and extracted options
    generated = {n["name"]: n for n in ast["nodes"] if n.get("generated") is True}
    assert generated["reason"]["type"] == "field"
    assert generated["priority"]["type"] == "choice" and generated["priority"]["mode"] == "single"
    assert generated["priority"]["options"] == ["low", "high"]
    assert generated["flags"]["type"] == "choice" and generated["flags"]["mode"] == "multi"
    assert generated["flags"]["options"] == ["audit", "notify"]
    assert generated["confirm_backup"]["type"] == "confirm"

    # Nullable Optional[bool] / Optional[Literal] unwrapping works with <Confirm> and <Choice>
    class _OptModel(BaseModel):
        maybe_ok: bool | None = None
        maybe_pick: Literal["a", "b"] | None = None

    opt_ast = compile_ui_doc(
        '<Confirm name="maybe_ok" />\n<Choice name="maybe_pick" mode="single" />',
        schema=_OptModel,
    )
    assert [n["type"] for n in opt_ast["nodes"]] == ["confirm", "choice"]

    # None text generates controls from schema cleanly and serializes canonically.
    auto_ast = compile_ui_doc(None, schema=ApprovalResponse)
    assert [n["name"] for n in auto_ast["nodes"]] == ["approved", "comment", "conditions"]
    encoded = serialize_ui_doc_ast(auto_ast)
    assert json.loads(encoded) == auto_ast

    # Single-line <Callout title="...">, schema=None pass-through, $ref sibling title, and missing required prop.
    titled_ast = compile_ui_doc('# Title ##\n\n#not-a-heading\n\n<Callout kind="info" title="Tip">Check `x`.</Callout>')
    assert titled_ast["nodes"] == [
        {"type": "heading", "level": 1, "children": [{"type": "text", "text": "Title"}]},
        {"type": "paragraph", "children": [{"type": "text", "text": "#not-a-heading"}]},
        {
            "type": "callout",
            "kind": "info",
            "title": "Tip",
            "children": [
                {
                    "type": "paragraph",
                    "children": [
                        {"type": "text", "text": "Check "},
                        {"type": "code", "code": "x"},
                        {"type": "text", "text": "."},
                    ],
                }
            ],
        },
    ]
    ref_sibling_ast = compile_ui_doc(
        None,
        schema={
            "type": "object",
            "$defs": {"flag": {"type": "boolean"}},
            "properties": {"ok": {"$ref": "#/$defs/flag", "title": "Confirm OK"}},
            "required": ["ok", "missing_from_props"],
        },
    )
    assert ref_sibling_ast["nodes"][0]["label"] == "Confirm OK"
    assert ref_sibling_ast["fallback_fields"] == ["ok"]

    # Root $ref with sibling properties and required merges properties and unions required per Draft 2020-12.
    sibling_ref_schema = {
        "$defs": {
            "Base": {
                "type": "object",
                "properties": {"approved": {"type": "boolean"}, "reason": {"type": "string"}},
                "required": ["approved", "reason"],
            }
        },
        "$ref": "#/$defs/Base",
        "properties": {"comment": {"type": "string"}},
        "required": ["reason", "comment"],
    }
    sib_ast = compile_ui_doc('<Confirm name="approved" />\n<Field name="comment" />', schema=sibling_ref_schema)
    assert sib_ast["bound_fields"] == ["approved", "comment"]
    assert sib_ast["fallback_fields"] == ["reason"]
    sib_empty_ast = compile_ui_doc("", schema=sibling_ref_schema)
    assert sib_empty_ast["fallback_fields"] == ["approved", "reason", "comment"]

    # Overlapping $ref property refinement preserves target type/items while applying sibling title/constraints.
    refined_ref_schema = {
        "$defs": {
            "Base": {
                "type": "object",
                "properties": {"approved": {"type": "boolean"}},
                "required": ["approved"],
            }
        },
        "$ref": "#/$defs/Base",
        "properties": {"approved": {"title": "Confirm Production Deploy"}},
    }
    ref_confirm = compile_ui_doc('<Confirm name="approved" />', schema=refined_ref_schema)
    assert ref_confirm["bound_fields"] == ["approved"]
    ref_fallback = compile_ui_doc(None, schema=refined_ref_schema)
    assert ref_fallback["nodes"][0]["type"] == "confirm"
    assert ref_fallback["nodes"][0]["label"] == "Confirm Production Deploy"

    # Nullable anyOf/oneOf root wrapper preserves outer/sibling properties and required fields.
    nullable_combo_schema = {
        "$defs": {
            "Base": {
                "type": "object",
                "properties": {"approved": {"type": "boolean"}},
                "required": ["approved"],
            }
        },
        "$ref": "#/$defs/Base",
        "anyOf": [
            {
                "type": "object",
                "properties": {"reason": {"type": "string"}, "approved": {"description": "inner"}},
                "required": ["reason"],
            },
            {"type": "null"},
        ],
    }
    combo_ast = compile_ui_doc(None, schema=nullable_combo_schema)
    assert combo_ast["fallback_fields"] == ["reason", "approved"]
    assert {n["name"]: n["type"] for n in combo_ast["nodes"]} == {"reason": "field", "approved": "confirm"}

    # Root $ref schema binds controls and generates fallbacks properly.
    root_ref_schema = {
        "$defs": {
            "Form": {
                "type": "object",
                "properties": {"approved": {"type": "boolean"}, "reason": {"type": "string"}},
                "required": ["approved", "reason"],
            }
        },
        "$ref": "#/$defs/Form",
    }
    root_ref_ast = compile_ui_doc('<Confirm name="approved" />', schema=root_ref_schema)
    assert root_ref_ast["bound_fields"] == ["approved"]
    assert root_ref_ast["fallback_fields"] == ["reason"]


def test_ui_doc_rejects_xss_html_templates_images_bad_links_and_bad_bindings() -> None:
    """ui_doc parser fails closed on raw HTML, event attrs, templates, images, bad URLs, and invalid tags."""
    reject_cases = [
        ("<script>alert(1)</script>", "raw HTML|unknown or forbidden tag"),
        ('<iframe src="https://evil.com" />', "unknown or forbidden tag"),
        ("Hello <script>x</script>", "raw HTML"),
        ("<!-- hidden comment -->", "raw HTML"),
        ("</Callout>", "unexpected closing tag"),
        ("Hello {user.secret} world", "template expressions"),
        ("Hello } world", "template expressions"),
        ("![pixel](https://evil.example/track.gif)", "image embeds"),
        ("[click](javascript:alert(1))", "http:// and https://"),
        ("[click](data:text/plain,hello)", "http:// and https://"),
        ("[click](vbscript:msgbox(1))", "http:// and https://"),
        ("[click](file:///etc/passwd)", "http:// and https://"),
        ("[click](//evil.example/x)", "http:// and https://"),
        ("[click](https://evil.example/a b)", "unsafe link URL"),
        ("[click](https://example.com/{user.secret})", "unsafe characters in link URL"),
        ('[click](https://example.com/a"onclick="alert(1))', "unsafe characters in link URL"),
        ("[click](https://example.com/a\\b)", "unsafe characters in link URL"),
        ("[click](https://example.com/a%0d%0aSet-Cookie:x)", "unsafe characters in link URL"),
        ("| h |\n|---|\n| [x](https://example.com/{secret}) |", "unsafe characters in link URL"),
        ("[ref]: https://example.com", "link reference definitions"),
        ("```python\nprint(1)\n```", "fenced code blocks"),
        ("Unclosed `code span", "unclosed inline code span"),
        ("[unclosed](https://example.com", "unclosed Markdown link"),
        ("[![img](https://a)](https://b)", "unsafe content inside Markdown link label"),
        ('<Field name="x" onClick="alert(1)" />', "event handler attribute"),
        ('<Field name="x" style="color:red" />', "unsupported attribute"),
        ('<Field name="x" name="y" />', "duplicate attribute"),
        ("<Field name={foo} />", "invalid or unquoted attribute"),
        ('<Field name="x" label="{bad}" />', "forbidden characters"),
        ('<Field name="x" multiline="maybe" />', "must be 'true' or 'false'"),
        ('<Field name="x">', "must be self-closing"),
        ('<Callout kind="info" />', "must have a body"),
        ('<Callout kind="bogus">hi</Callout>', "must be one of"),
        ('<Callout kind="info" />bad</Callout>', "malformed <Callout>"),
        ('<Callout kind="bogus">\nhi\n</Callout>', "must be one of"),
        ('<Callout kind="info">\nNo close', "unclosed <Callout>"),
        ('<Callout kind="info">\n<Field name="x" />\n</Callout>', "nested declarative tags"),
        ("<Table />", "requires a non-empty 'from'"),
        ('<Field name="" />', "invalid field name"),
        ('<Field name="123bad" />', "invalid field name"),
        ('<Field name="a.__proto__" />', "forbidden field name"),
        ('<Field name="user.constructor" />', "forbidden field name"),
        ('<Choice name="x.prototype" mode="single" />', "forbidden choice name"),
        ('<Field name="foo." />', "invalid field name"),
        ('<Field name="a..b" />', "invalid field name"),
        ('<Table from="__proto__.rows" />', "forbidden table path"),
        ('<Table from="context.constructor" />', "forbidden table path"),
        ('<Table from="context.prototype" />', "forbidden table path"),
        ('<Table from="a.b.c.d.e.f.g.h.i" />', "maximum depth"),
        ('<Table from="context.rows" columns=" , " />', "at least one column"),
        (
            '<Table from="context.rows" columns="' + ",".join(f"c{i}" for i in range(MAX_TABLE_COLUMNS + 1)) + '" />',
            "exceeds limit",
        ),
        ('<Table from="context.rows" max-rows="999" />', "between 1 and"),
        ('<Table from="context.rows" max-rows="²" />', "between 1 and"),
        ('<Table from="context.rows" max-rows="٣" />', "between 1 and"),
        ('<Table from="context.rows" max-rows="' + "1" * 5000 + '" />', "between 1 and"),
        ("| a |\n|---|\n| ok | <script>alert(1)</script> | {user.secret} |", "exceeding header count"),
        ("<Field " + " " * 2000 + "x", "raw HTML or malformed tag"),
        ("< />", "raw HTML or malformed tag"),
        ("# a" + " " * 2000 + "{bad}", "template expressions"),
        ('<Choice name="x" mode="triple" />', "must be one of"),
        ('<Field name="dup" />\n<Field name="dup" />', "more than once"),
        ("bad\x00nul", "forbidden control or NUL"),
        ("hi\ud800", "valid UTF-8 text"),
        ("[click](http://[::1)", "malformed link URL"),
        ("[click](http://[abc/)", "malformed link URL"),
        ("a" * (MAX_UI_DOC_BYTES + 10), "exceeds limit"),
    ]
    for bad_doc, match in reject_cases:
        with pytest.raises(RunSettingError, match=match):
            parse_ui_doc(bad_doc)

    with pytest.raises(RunSettingError, match="must be a string"):
        parse_ui_doc(123)  # type: ignore[arg-type] - testing runtime guard

    # Node cap and Markdown table caps
    too_many_nodes = "\n\n".join(f"p{i}" for i in range(MAX_UI_DOC_NODES + 2))
    with pytest.raises(RunSettingError, match="maximum node count"):
        parse_ui_doc(too_many_nodes)

    wide_cols = "|".join(f"c{i}" for i in range(MAX_TABLE_COLUMNS + 1))
    wide_sep = "|".join("---" for _ in range(MAX_TABLE_COLUMNS + 1))
    with pytest.raises(RunSettingError, match="column count"):
        parse_ui_doc(f"|{wide_cols}|\n|{wide_sep}|")

    tall_rows = "\n".join(f"| r{i} |" for i in range(MAX_TABLE_ROWS + 1))
    with pytest.raises(RunSettingError, match="maximum row count"):
        parse_ui_doc(f"| h |\n|---|\n{tall_rows}")

    # Schema binding mismatches fail closed
    with pytest.raises(RunSettingError, match="does not exist in schema"):
        compile_ui_doc('<Field name="ghost" />', schema=ApprovalResponse)
    with pytest.raises(RunSettingError, match="requires a boolean schema property"):
        compile_ui_doc('<Confirm name="comment" />', schema=ApprovalResponse)
    with pytest.raises(RunSettingError, match="non-empty 'enum'"):
        compile_ui_doc('<Choice name="comment" mode="single" />', schema=ApprovalResponse)
    with pytest.raises(RunSettingError, match="array schema property whose items have a non-empty 'enum'"):
        compile_ui_doc('<Choice name="conditions" mode="multi" />', schema=ApprovalResponse)

    # Generated fallback controls also reject prototype-pollution property names.
    with pytest.raises(RunSettingError, match="forbidden schema field name"):
        compile_ui_doc(
            None,
            schema={
                "type": "object",
                "properties": {"__proto__": {"type": "string"}},
                "required": ["__proto__"],
            },
        )

    # Fallback appending enforces MAX_UI_DOC_NODES cap (including <Callout> children) too.
    max_nodes_doc = "\n\n".join(f"p{i}" for i in range(MAX_UI_DOC_NODES))
    with pytest.raises(RunSettingError, match="maximum node count"):
        compile_ui_doc(
            max_nodes_doc,
            schema={"type": "object", "properties": {"x": {"type": "string"}}, "required": ["x"]},
        )
    callout_full = (
        "<Callout kind='info'>\n" + "\n\n".join(f"c{i}" for i in range(MAX_UI_DOC_NODES - 1)) + "\n</Callout>"
    )
    with pytest.raises(RunSettingError, match="maximum node count"):
        compile_ui_doc(
            callout_full,
            schema={"type": "object", "properties": {"x": {"type": "string"}}, "required": ["x"]},
        )


def test_ui_doc_artifact_ref_confinement_and_table_row_resolution(tmp_path: Path) -> None:
    """Artifact refs reject traversal, encoding tricks, symlinks, and hardlinks; table resolver enforces caps."""
    assert validate_ui_doc_artifact_ref("output:sub/report.md") == ("output", "output:sub/report.md")
    assert validate_ui_doc_artifact_ref("run://acme/fin/dev/proj/exp/run-1/output/a.txt")[0] == "run"

    bad_refs = [
        ("", "non-empty string"),
        (" output:a.txt", "leading or trailing whitespace"),
        ("output:/etc/passwd", "no leading '/'"),
        ("output:../secret.txt", "forbidden path segment"),
        ("output:a/%2e%2e/secret.txt", "percent-encoded path characters"),
        ("output:a%2fb.txt", "percent-encoded path characters"),
        ("output:a\\b.txt", "control or backslash"),
        ("output:a\x00b.txt", "control or backslash"),
        ("output:a%01b.txt", "decodes to forbidden"),
        ("output:a/b/", "invalid path boundary"),
        ("file:///etc/passwd", "must start with 'output:' or 'run://'"),
        ("https://evil.example/a.txt", "must start with 'output:' or 'run://'"),
        ("run://acme/fin/dev/proj/exp/run-1/output/a.txt#frag", "URI fragment"),
        ("run://acme/fin/dev/proj/exp", "must name run://"),
        ("run://acme/fin/dev/proj/exp/run-1", "must name run://"),
        ("run://acme/fin/dev/proj/exp/run-1/output/", "safe relative file path"),
        ("run://acme/fin/dev/proj/exp/run-1/../other", "invalid run artifact ref|safe relative file path"),
    ]
    for ref, match in bad_refs:
        with pytest.raises(RunSettingError, match=match):
            validate_ui_doc_artifact_ref(ref)

    # Host-side output path confinement: regular file OK; symlink file/subdir/output/run, FIFO, hardlink, dir rejected!
    run_dir = tmp_path / "run-1"
    out_dir = run_dir / "output"
    (out_dir / "sub").mkdir(parents=True)
    good_file = out_dir / "sub" / "ok.txt"
    good_file.write_text("safe", encoding="utf-8")
    assert resolve_output_artifact_path(run_dir, "output:sub/ok.txt") == good_file.resolve()

    outside = tmp_path / "outside.txt"
    outside.write_text("secret", encoding="utf-8")
    outside_dir = tmp_path / "outside_dir"
    outside_dir.mkdir()
    (outside_dir / "leak.txt").write_text("secret", encoding="utf-8")

    sym_file = out_dir / "sym.txt"
    sym_file.symlink_to(outside)
    with pytest.raises(RunSettingError, match="symlink"):
        resolve_output_artifact_path(run_dir, "output:sym.txt")

    link_sub = out_dir / "linkdir"
    link_sub.symlink_to(outside_dir)
    with pytest.raises(RunSettingError, match="symlink"):
        resolve_output_artifact_path(run_dir, "output:linkdir/leak.txt")

    sym_out_run = tmp_path / "run-sym-out"
    sym_out_run.mkdir()
    (sym_out_run / "output").symlink_to(outside_dir)
    with pytest.raises(RunSettingError, match="symlink"):
        resolve_output_artifact_path(sym_out_run, "output:leak.txt")

    fifo_path = out_dir / "pipe"
    os.mkfifo(fifo_path)
    with pytest.raises(RunSettingError, match="not a regular file"):
        resolve_output_artifact_path(run_dir, "output:pipe")

    hard_file = out_dir / "hard.txt"
    os.link(outside, hard_file)
    with pytest.raises(RunSettingError, match="hardlink"):
        resolve_output_artifact_path(run_dir, "output:hard.txt")

    with pytest.raises(RunSettingError, match="not a regular file"):
        resolve_output_artifact_path(run_dir, "output:sub")

    with pytest.raises(RunSettingError, match="cannot be opened safely"):
        resolve_output_artifact_path(run_dir, "output:missing.txt")

    with pytest.raises(RunSettingError, match="requires an 'output:' ref"):
        resolve_output_artifact_path(run_dir, "run://acme/fin/dev/proj/exp/run-1/output/ok.txt")

    sym_run = tmp_path / "sym_run"
    sym_run.symlink_to(run_dir)
    with pytest.raises(RunSettingError, match="must not be a symlink"):
        resolve_output_artifact_path(sym_run, "output:sub/ok.txt")
    missing_run = tmp_path / "no_run_dir"
    with pytest.raises(RunSettingError, match="run folder is missing"):
        resolve_output_artifact_path(missing_run, "output:ok.txt")
    no_out_run = tmp_path / "no_out_dir"
    no_out_run.mkdir()
    with pytest.raises(RunSettingError, match="run output folder is missing"):
        resolve_output_artifact_path(no_out_run, "output:ok.txt")

    # Table row resolver: handles context prefix, prototype filtering, explicit columns, non-mapping, and caps.
    huge_cell = "z" * (MAX_TABLE_CELL_CHARS + 50)
    ctx = {
        "rows": [
            {"id": i, "val": huge_cell, "__proto__": "drop", "constructor": "drop"} for i in range(MAX_TABLE_ROWS + 10)
        ]
    }
    headers, rows = resolve_table_rows(ctx, "context.rows")
    assert headers == ["id", "val"]
    assert len(rows) == MAX_TABLE_ROWS
    assert len(rows[0][1]) == MAX_TABLE_CELL_CHARS
    exp_headers, exp_rows = resolve_table_rows(ctx, "context.rows", columns=["id"], max_rows=2)
    assert exp_headers == ["id"] and exp_rows == [["0"], ["1"]]
    wide_ctx = {"rows": [{f"k{i}": i for i in range(MAX_TABLE_COLUMNS + 5)} for _ in range(2)]}
    wide_headers, _ = resolve_table_rows(wide_ctx, "rows")
    assert len(wide_headers) == MAX_TABLE_COLUMNS
    assert resolve_table_rows(ctx, "context.missing", columns=["a"]) == (["a"], [])
    assert resolve_table_rows({"x": "not-a-list"}, "x") == ([], [])
    assert resolve_table_rows(None, "context.rows") == ([], [])  # type: ignore[arg-type] - testing runtime guard
    with pytest.raises(RunSettingError, match="forbidden table column"):
        resolve_table_rows({}, "missing", columns=["__proto__"])
    with pytest.raises(RunSettingError, match="forbidden table column"):
        resolve_table_rows({"rows": "not-a-list"}, "rows", columns=["constructor"])
    # Auto-inferred headers skip unsafe/whitespace/HTML keys, and huge cell ints fail cleanly.
    unsafe_headers, unsafe_rows = resolve_table_rows(
        {"rows": [{" __proto__ ": 1, "<script>alert(1)</script>": 2, "safe_col": [1, 2], "meta": {"ok": True}}]},
        "rows",
    )
    assert unsafe_headers == ["safe_col", "meta"] and unsafe_rows == [["[1, 2]", "{'ok': True}"]]
    with pytest.raises(RunSettingError, match="exceeds maximum magnitude"):
        resolve_table_rows({"rows": [{"x": 10**5000}]}, "rows")
    with pytest.raises(RunSettingError, match="exceeds maximum magnitude"):
        resolve_table_rows({"rows": [{"x": [10**5000]}]}, "rows")
    with pytest.raises(RunSettingError, match="exceeds maximum magnitude"):
        resolve_table_rows({"rows": [{"x": {"nested": 10**5000}}]}, "rows")
    with pytest.raises(RunSettingError, match="exceeds maximum magnitude"):
        resolve_table_rows({"rows": [{"x": {10**5000}}]}, "rows")
    with pytest.raises(RunSettingError, match="exceeds maximum magnitude"):
        resolve_table_rows({"rows": [{"x": frozenset([10**5000])}]}, "rows")
    assert resolve_table_rows({"rows": [{"x": frozenset([1])}]}, "rows") == (["x"], [["frozenset({1})"]])
    # range and memoryview are handled in O(1) without iteration hangs or uncaught huge-int ValueError.
    with pytest.raises(RunSettingError, match="exceeds maximum magnitude"):
        resolve_table_rows({"rows": [{"x": range(10**5000)}]}, "rows")
    with pytest.raises(RunSettingError, match="exceeds maximum magnitude"):
        resolve_table_rows({"rows": [{"x": range(10**5000, 10**5000)}]}, "rows")
    with pytest.raises(RunSettingError, match="exceeds maximum magnitude"):
        resolve_table_rows({"rows": [{"x": range(0, 10**5000, 10**5000)}]}, "rows")
    assert resolve_table_rows({"rows": [{"x": range(10)}]}, "rows") == (["x"], [["range(0, 10)"]])
    mv_headers, mv_rows = resolve_table_rows({"rows": [{"x": memoryview(b"abc")}]}, "rows")
    assert mv_headers == ["x"] and mv_rows[0][0].startswith("<memory at ")
    assert resolve_table_rows({"rows": [{"x": collections.UserString("hello")}]}, "rows") == (["x"], [["hello"]])
    with pytest.raises(RunSettingError, match="cannot be safely converted to string"):
        resolve_table_rows({"rows": [{"x": {1: 10**5000}.values()}]}, "rows")
    deep_cell: Any = 1
    for _ in range(20):
        deep_cell = [deep_cell]
    with pytest.raises(RunSettingError, match="maximum nesting depth"):
        resolve_table_rows({"rows": [{"x": deep_cell}]}, "rows")


def test_hitl_and_recovery_evidence_events_and_otel_attributes(tmp_path: Path) -> None:
    """All 8 HITL/recovery event types emit through EvidenceRecorder and map safe scalar OTel attributes."""
    expected_eight = {
        "human_approval_requested",
        "human_approval_granted",
        "human_approval_denied",
        "human_wait_opened",
        "human_wait_resolved",
        "human_steered",
        "attempt_recovered",
        "unsafe_effect_ambiguous",
    }
    assert expected_eight.issubset(EVENT_TYPES)

    ev_dir = tmp_path / "run-1" / "evidence"
    ev_dir.mkdir(parents=True)
    rec = EvidenceRecorder("run-1", "tester", ev_dir)
    rec.emit("run_created", "RunContext", data={"org": "acme"})
    for ev_type in sorted(expected_eight):
        ev = rec.emit(
            ev_type,
            "BrokerGateway",
            data={
                "wait_id": "wait-1",
                "policy_rule": "write-sql-export",
                "grant_id": "grant-1",
                "decision": "approved",
                "attempt_index": 2,
                "fencing_epoch": 3,
                "prompt_text": "SECRET PROMPT BODY",
            },
        )
        assert ev is not None and ev.type == ev_type
    rec.emit("run_completed", "RunContext")
    rec.close()

    # Verify OTel span operation + non-body attributes only.
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    orig_tracer = provrun_otel._tracer
    try:
        provrun_otel.use(provider)
        for ev_type in sorted(expected_eight):
            with provrun_otel.span(ev_type, "run-1", "BrokerGateway") as sp:
                provrun_otel.annotate(
                    sp,
                    {
                        "wait_id": "wait-1",
                        "policy_rule": "write-sql-export",
                        "grant_id": "grant-1",
                        "decision": "approved",
                        "attempt_index": 2,
                        "fencing_epoch": 3,
                        "prompt_text": "MUST NOT LEAK TO OTEL",
                        "response_json": '{"approved":true}',
                    },
                )
    finally:
        provrun_otel._tracer = orig_tracer

    spans = exporter.get_finished_spans()
    assert len(spans) == len(expected_eight)
    for sp in spans:
        attrs = dict(sp.attributes or {})
        assert "gen_ai.operation.name" in attrs
        assert attrs["provrun.wait_id"] == "wait-1"
        assert attrs["provrun.policy_rule"] == "write-sql-export"
        assert attrs["provrun.grant_id"] == "grant-1"
        assert attrs["provrun.decision"] == "approved"
        assert attrs["provrun.attempt_index"] == 2
        assert attrs["provrun.fencing_epoch"] == 3
        assert "prompt_text" not in attrs
        assert "response_json" not in attrs
