"""Focused tests for PR 2B-1: ProfilePolicy.human_in_loop compilation, monotonic inheritance, and live visibility."""

from __future__ import annotations

import pytest

from provevi import (
    DEFAULT_HITL_DEADLINE_SECONDS,
    HITL_QUORUM_POLICIES,
    ApprovalRule,
    EvidenceEvent,
    HumanInLoopPolicy,
    ProveviError,
    compile_profile_policy,
    resolve_profile,
    shown_at,
)
from provevi import _cli_ops, mlflow_copy


def _base_strict_parent() -> dict:
    return {
        "inheritance": {"override_policy": "strict"},
        "human_in_loop": {
            "enabled": True,
            "default_deadline_seconds": 86400,
            "forbid_self_approval": False,
            "approval_rules": [
                {
                    "id": "write-sql-export",
                    "mcp_server": "mcp://acme/*/dev/sql-write",
                    "tools": ["export_*", "delete_*"],
                    "required_roles": ["compliance", "systems"],
                    "forbid_self_approval": True,
                    "quorum_policy": "first",
                    "deadline_seconds": 7200,
                }
            ],
        },
    }


def test_human_in_loop_profile_compilation_and_rule_matching() -> None:
    """ProfilePolicy compiles human_in_loop rules and matches MCP URI globs, server names, and tool globs."""
    assert HITL_QUORUM_POLICIES == ("first",)
    assert DEFAULT_HITL_DEADLINE_SECONDS == 86400

    # Profile without human_in_loop or with null booleans defaults cleanly.
    default_pol = compile_profile_policy({})
    assert default_pol.human_in_loop == HumanInLoopPolicy()
    assert default_pol.matching_approval_rules("sql-write", "export_csv") == ()
    null_pol = compile_profile_policy({"human_in_loop": {"enabled": None, "forbid_self_approval": None}})
    assert null_pol.human_in_loop.enabled is False and null_pol.human_in_loop.forbid_self_approval is False

    # Disabled policy with non-empty matching rules returns empty (Test Review R2 Open #1).
    disabled_with_rule = compile_profile_policy(
        {
            "human_in_loop": {
                "enabled": False,
                "forbid_self_approval": True,
                "default_deadline_seconds": 1800,
                "approval_rules": [
                    {
                        "id": "r-disabled",
                        "mcp_server": "sql-write",
                        "tools": ["export_*"],
                        "forbid_self_approval": False,
                        "deadline_seconds": 7200,
                    }
                ],
            }
        }
    )
    assert disabled_with_rule.matching_approval_rules("sql-write", "export_csv") == ()
    # Monotonic policy precedence: policy forbid_self_approval=True and tighter default_deadline_seconds win (Open #2).
    r_dis = disabled_with_rule.human_in_loop.approval_rules[0]
    assert disabled_with_rule.human_in_loop.effective_forbid_self_approval(r_dis) is True
    assert disabled_with_rule.human_in_loop.effective_forbid_self_approval(None) is True
    assert disabled_with_rule.human_in_loop.effective_deadline_seconds(r_dis) == 1800

    doc = {
        "human_in_loop": {
            "enabled": True,
            "default_deadline_seconds": 3600,
            "forbid_self_approval": False,
            "approval_rules": [
                {
                    "id": "write-sql-export",
                    "mcp_server": "mcp://acme/*/dev/sql-write",
                    "tools": ["export_*", "delete_*"],
                    "required_roles": ["compliance", "systems"],
                    "forbid_self_approval": True,
                    "quorum_policy": "first",
                    "deadline_seconds": 1800,
                },
                {
                    "id": "plain-billing",
                    "mcp_server": "billing-*",
                    "tools": ["charge"],
                },
            ],
        }
    }
    pol = compile_profile_policy(doc)
    assert pol.human_in_loop.enabled is True
    assert pol.human_in_loop.default_deadline_seconds == 3600
    assert len(pol.human_in_loop.approval_rules) == 2

    # Matches canonical mcp:// URI with wildcard segment, percent-encoding, and /mcp.yaml suffix
    matched = pol.matching_approval_rules(
        "sql-write", "export_csv", mcp_uri="mcp://acme/finance/dev/sql-write?at=commit:abc"
    )
    assert [r.id for r in matched] == ["write-sql-export"]
    assert [
        r.id
        for r in pol.matching_approval_rules("sql-write", "export_csv", mcp_uri="mcp://acme/finance/dev/sql%2dwrite")
    ] == ["write-sql-export"]
    assert [
        r.id
        for r in pol.matching_approval_rules(
            "sql-write", "export_csv", mcp_uri="mcp://acme/finance/dev/sql-write/mcp.yaml"
        )
    ] == ["write-sql-export"]
    # Percent-encoded '/' and '#fragment' in mcp_uri still match approval rules (Code Review R3 Open #2).
    assert [
        r.id for r in pol.matching_approval_rules("other", "export_csv", mcp_uri="mcp://acme/finance/dev/sql-write%2f")
    ] == ["write-sql-export"]
    assert [
        r.id
        for r in pol.matching_approval_rules(
            "other", "export_csv", mcp_uri="mcp://acme/finance/dev/sql-write%2fmcp.yaml"
        )
    ] == ["write-sql-export"]
    assert [
        r.id
        for r in pol.matching_approval_rules("other", "export_csv", mcp_uri="mcp://acme/finance/dev/sql-write#frag")
    ] == ["write-sql-export"]
    assert [
        r.id
        for r in pol.matching_approval_rules("other", "charge", mcp_uri="mcp://acme/fin/prod/billing-eu%2fmcp.yaml")
    ] == ["plain-billing"]
    assert [
        r.id
        for r in pol.matching_approval_rules("other", "charge", mcp_uri="mcp://acme/fin/prod/billing%2deu/mcp.yaml")
    ] == ["plain-billing"]
    # Non-mcp:// or conflicting mcp_uri cannot shadow a matching mcp:// mcp_server (Code Review R2 Open #11).
    assert [
        r.id for r in pol.matching_approval_rules("mcp://acme/finance/dev/sql-write", "export_csv", mcp_uri="sql-write")
    ] == ["write-sql-export"]
    assert [
        r.id
        for r in pol.matching_approval_rules(
            "mcp://acme/finance/dev/sql-write", "export_csv", mcp_uri="https://evil.example/x"
        )
    ] == ["write-sql-export"]
    assert [
        r.id
        for r in pol.matching_approval_rules(
            "mcp://acme/finance/dev/sql-write", "export_csv", mcp_uri="mcp://acme/finance/prod/other"
        )
    ] == ["write-sql-export"]
    rule = matched[0]
    assert isinstance(rule, ApprovalRule)
    assert pol.human_in_loop.effective_forbid_self_approval(rule) is True
    assert pol.human_in_loop.effective_deadline_seconds(rule) == 1800

    # Non-matching env, blank server, missing mcp:// URI for URI rule, or non-matching tool returns empty
    assert pol.matching_approval_rules("", "charge") == ()
    assert pol.matching_approval_rules("sql-write", "export_csv") == ()
    assert pol.matching_approval_rules("sql-write", "export_csv", mcp_uri="mcp://acme/finance/prod/sql-write") == ()
    assert pol.matching_approval_rules("sql-write", "select_rows", mcp_uri="mcp://acme/finance/dev/sql-write") == ()

    # Plain server glob matches plain name, mcp:// server arg tail, and mcp_uri tail
    assert [r.id for r in pol.matching_approval_rules("billing-prod", "charge")] == ["plain-billing"]
    assert [r.id for r in pol.matching_approval_rules("mcp://acme/fin/prod/billing-us", "charge")] == ["plain-billing"]
    assert [r.id for r in pol.matching_approval_rules("other", "charge", mcp_uri="mcp://acme/fin/prod/billing-eu")] == [
        "plain-billing"
    ]
    assert pol.human_in_loop.effective_deadline_seconds(pol.human_in_loop.approval_rules[1]) == 3600

    # Serialization round-trip via as_dict()
    pol_dict = pol.as_dict()
    assert pol_dict["human_in_loop"]["enabled"] is True
    assert pol_dict["human_in_loop"]["approval_rules"][0]["deadline_seconds"] == 1800


def test_human_in_loop_validation_rejects_malformed_configs() -> None:
    """Unknown keys, duplicate rule IDs, invalid types, and unsupported quorum policies fail closed."""
    bad_docs = [
        ({"human_in_loop": {"unknown_key": True}}, "unknown human_in_loop keys"),
        ({"human_in_loop": {"enabled": "yes"}}, "enabled must be true or false"),
        ({"human_in_loop": {"forbid_self_approval": "no"}}, "forbid_self_approval must be true or false"),
        ({"human_in_loop": {"default_deadline_seconds": 0}}, "positive integer"),
        ({"human_in_loop": {"default_deadline_seconds": True}}, "positive integer"),
        ({"human_in_loop": {"approval_rules": "bad"}}, "must be a list"),
        ({"human_in_loop": {"approval_rules": ["not-a-dict"]}}, "must be a mapping"),
        ({"human_in_loop": {"approval_rules": [{"id": "r1", "mcp_server": "s", "tools": ["t"], "bad": 1}]}}, "unknown"),
        ({"human_in_loop": {"approval_rules": [{"id": "", "mcp_server": "s", "tools": ["t"]}]}}, "id must be"),
        ({"human_in_loop": {"approval_rules": [{"id": "r1", "mcp_server": "", "tools": ["t"]}]}}, "mcp_server must"),
        ({"human_in_loop": {"approval_rules": [{"id": "r1", "mcp_server": "s", "tools": []}]}}, "tools must"),
        (
            {
                "human_in_loop": {
                    "approval_rules": [{"id": "r1", "mcp_server": "s", "tools": ["t"], "required_roles": 1}]
                }
            },
            "required_roles must",
        ),
        (
            {
                "human_in_loop": {
                    "approval_rules": [{"id": "r1", "mcp_server": "s", "tools": ["t"], "forbid_self_approval": "yes"}]
                }
            },
            "forbid_self_approval must",
        ),
        (
            {
                "human_in_loop": {
                    "approval_rules": [{"id": "r1", "mcp_server": "s", "tools": ["t"], "quorum_policy": "majority"}]
                }
            },
            "quorum_policy must",
        ),
        (
            {
                "human_in_loop": {
                    "approval_rules": [{"id": "r1", "mcp_server": "s", "tools": ["t"], "deadline_seconds": False}]
                }
            },
            "deadline_seconds must",
        ),
        (
            {
                "human_in_loop": {
                    "approval_rules": [
                        {"id": "dup", "mcp_server": "s", "tools": ["a"]},
                        {"id": "dup", "mcp_server": "s", "tools": ["b"]},
                    ]
                }
            },
            "duplicate rule id",
        ),
    ]
    for doc, match in bad_docs:
        with pytest.raises(ProveviError, match=match):
            compile_profile_policy(doc)


def test_human_in_loop_monotonic_inheritance_strict_and_additive() -> None:
    """Strict mode allows safe HITL narrowing and fails closed on any loosening; additive warns on loosening."""
    # 1. Parent with HITL disabled -> strict child may turn it on and add rules.
    disabled_parent = {
        "inheritance": {"override_policy": "strict"},
        "human_in_loop": {"enabled": False, "forbid_self_approval": False},
    }
    narrow_child = {
        "human_in_loop": {
            "enabled": True,
            "forbid_self_approval": True,
            "default_deadline_seconds": 3600,
            "approval_rules": [{"id": "r1", "mcp_server": "sql", "tools": ["drop_*"]}],
        }
    }
    res_on = resolve_profile(narrow_child, disabled_parent)
    assert res_on.warnings == ()
    pol_on = compile_profile_policy(res_on)
    assert pol_on.human_in_loop.enabled is True
    assert pol_on.human_in_loop.forbid_self_approval is True
    assert pol_on.human_in_loop.default_deadline_seconds == 3600

    # 2. Strict parent with rule -> child lowers deadline, sets forbid_self_approval=True, tightens rule, appends rule.
    parent = _base_strict_parent()
    stricter_child = {
        "human_in_loop": {
            "default_deadline_seconds": 14400,
            "forbid_self_approval": True,
            "approval_rules": [
                {
                    "id": "write-sql-export",
                    "mcp_server": "mcp://acme/*/dev/sql-write/",
                    "tools": ["export_*", "delete_*", "truncate_*"],
                    "required_roles": ["compliance"],
                    "forbid_self_approval": True,
                    "quorum_policy": "first",
                    "deadline_seconds": 3600,
                },
                {
                    "id": "deploy-prod",
                    "mcp_server": "deploy",
                    "tools": ["release_*"],
                    "required_roles": ["release_mgr"],
                },
            ],
        }
    }
    res_strict = resolve_profile(stricter_child, parent)
    assert res_strict.warnings == ()
    pol_strict = compile_profile_policy(res_strict)
    assert [r.id for r in pol_strict.human_in_loop.approval_rules] == ["write-sql-export", "deploy-prod"]

    # 3. Strict mode fails closed on EVERY loosening mutation!
    strict_parent_fsa = {
        "inheritance": {"override_policy": "strict"},
        "human_in_loop": {
            "enabled": True,
            "default_deadline_seconds": 3600,
            "forbid_self_approval": True,
            "approval_rules": parent["human_in_loop"]["approval_rules"],
        },
    }
    loosening_children = [
        ({"human_in_loop": {"enabled": False}}, "loosening human_in_loop.enabled"),
        ({"human_in_loop": {"enabled": None}}, "loosening human_in_loop.enabled"),
        ({"human_in_loop": {"forbid_self_approval": False}}, "loosening human_in_loop.forbid_self_approval"),
        ({"human_in_loop": {"forbid_self_approval": None}}, "loosening human_in_loop.forbid_self_approval"),
        ({"human_in_loop": {"default_deadline_seconds": 7200}}, "raising human_in_loop.default_deadline_seconds"),
        ({"human_in_loop": {"approval_rules": None}}, "approval_rules cleared"),
        ({"human_in_loop": {"approval_rules": []}}, "dropped parent rule 'write-sql-export'"),
        (
            {
                "human_in_loop": {
                    "approval_rules": [
                        {
                            "id": "write-sql-export",
                            "mcp_server": "mcp://acme/*/dev/sql-write",
                            "tools": ["export_*", "delete_*"],
                            "required_roles": ["compliance", "systems"],
                            "forbid_self_approval": None,
                            "deadline_seconds": 7200,
                        }
                    ]
                }
            },
            "forbid_self_approval loosened",
        ),
        (
            {
                "human_in_loop": {
                    "approval_rules": [
                        {
                            "id": "write-sql-export",
                            "mcp_server": "mcp://acme/*/dev/sql-write",
                            "tools": ["export_*", "delete_*"],
                            "required_roles": ["compliance", "systems"],
                            "forbid_self_approval": True,
                            "deadline_seconds": None,
                        }
                    ]
                }
            },
            "deadline_seconds raised or cleared",
        ),
        (
            {
                "human_in_loop": {
                    "approval_rules": [
                        {
                            "id": "write-sql-export",
                            "mcp_server": "mcp://acme/*/dev/sql-write",
                            "tools": ["export_*", "delete_*"],
                            "required_roles": ["compliance", "systems"],
                            "forbid_self_approval": True,
                        }
                    ]
                }
            },
            "deadline_seconds raised or cleared",
        ),
        (
            {
                "human_in_loop": {
                    "approval_rules": [
                        {
                            "id": "write-sql-export",
                            "mcp_server": "mcp://acme/*/dev/other",
                            "tools": ["export_*", "delete_*"],
                            "required_roles": ["compliance", "systems"],
                            "forbid_self_approval": True,
                            "deadline_seconds": 7200,
                        }
                    ]
                }
            },
            "mcp_server changed",
        ),
        (
            {
                "human_in_loop": {
                    "approval_rules": [
                        {
                            "id": "write-sql-export",
                            "mcp_server": "mcp://acme/*/dev/sql-write",
                            "tools": ["export_*"],
                            "required_roles": ["compliance", "systems"],
                            "forbid_self_approval": True,
                            "deadline_seconds": 7200,
                        }
                    ]
                }
            },
            "tools dropped",
        ),
        (
            {
                "human_in_loop": {
                    "approval_rules": [
                        {
                            "id": "write-sql-export",
                            "mcp_server": "mcp://acme/*/dev/sql-write",
                            "tools": ["export_*", "delete_*"],
                            "required_roles": [],
                            "forbid_self_approval": True,
                            "deadline_seconds": 7200,
                        }
                    ]
                }
            },
            "required_roles cleared",
        ),
        (
            {
                "human_in_loop": {
                    "approval_rules": [
                        {
                            "id": "write-sql-export",
                            "mcp_server": "mcp://acme/*/dev/sql-write",
                            "tools": ["export_*", "delete_*"],
                            "required_roles": ["compliance", "systems", "guest"],
                            "forbid_self_approval": True,
                            "deadline_seconds": 7200,
                        }
                    ]
                }
            },
            "required_roles widened",
        ),
        (
            {
                "human_in_loop": {
                    "approval_rules": [
                        {
                            "id": "write-sql-export",
                            "mcp_server": "mcp://acme/*/dev/sql-write",
                            "tools": ["export_*", "delete_*"],
                            "required_roles": ["compliance", "systems"],
                            "forbid_self_approval": False,
                            "deadline_seconds": 7200,
                        }
                    ]
                }
            },
            "forbid_self_approval loosened",
        ),
        (
            {
                "human_in_loop": {
                    "approval_rules": [
                        {
                            "id": "write-sql-export",
                            "mcp_server": "mcp://acme/*/dev/sql-write",
                            "tools": ["export_*", "delete_*"],
                            "required_roles": ["compliance", "systems"],
                            "forbid_self_approval": True,
                            "deadline_seconds": 14400,
                        }
                    ]
                }
            },
            "deadline_seconds raised or cleared",
        ),
    ]
    for bad_child, match in loosening_children:
        with pytest.raises(ProveviError, match=match):
            resolve_profile(bad_child, strict_parent_fsa)

    # Omitted-parent strict_default=DEFAULT_HITL_DEADLINE_SECONDS (86400) blocks raising valid deadlines in strict mode
    # and warns in additive mode.
    strict_empty_parent = {"inheritance": {"override_policy": "strict"}}
    with pytest.raises(ProveviError, match="above default 86400"):
        resolve_profile({"human_in_loop": {"default_deadline_seconds": 90000}}, strict_empty_parent)
    strict_no_dl_parent = {
        "inheritance": {"override_policy": "strict"},
        "human_in_loop": {"enabled": True},
    }
    with pytest.raises(ProveviError, match="raising human_in_loop.default_deadline_seconds"):
        resolve_profile({"human_in_loop": {"default_deadline_seconds": 90000}}, strict_no_dl_parent)
    add_empty_parent = {"inheritance": {"override_policy": "additive"}}
    res_add_omitted = resolve_profile({"human_in_loop": {"default_deadline_seconds": 90000}}, add_empty_parent)
    assert any("default_deadline_seconds" in w for w in res_add_omitted.warnings)

    # Huge integer deadlines fail cleanly with ProveviError across standalone, strict, and additive resolve_profile.
    with pytest.raises(ProveviError, match="default_deadline_seconds must be a positive integer"):
        resolve_profile({"human_in_loop": {"default_deadline_seconds": 10**5000}}, strict_empty_parent)
    with pytest.raises(ProveviError, match="strict parent profile forbids raising execution.rlm_max_calls"):
        resolve_profile({"execution": {"rlm_max_calls": 10**5000}}, strict_empty_parent)
    with pytest.raises(ProveviError, match="default_deadline_seconds must be a positive integer"):
        resolve_profile({"human_in_loop": {"default_deadline_seconds": 10**5000}}, strict_no_dl_parent)
    with pytest.raises(ProveviError, match="default_deadline_seconds must be a positive integer"):
        resolve_profile({"human_in_loop": {"default_deadline_seconds": 10**5000}}, strict_parent_fsa)
    with pytest.raises(ProveviError, match="default_deadline_seconds must be a positive integer"):
        resolve_profile({"human_in_loop": {"enabled": True, "default_deadline_seconds": 10**5000}})
    with pytest.raises(ProveviError, match="deadline_seconds must be a positive integer"):
        resolve_profile(
            {
                "human_in_loop": {
                    "enabled": True,
                    "approval_rules": [{"id": "r1", "mcp_server": "s", "tools": ["t"], "deadline_seconds": 10**5000}],
                }
            }
        )

    # 4. Additive mode allows loosening with explicit control-loosening warnings.
    additive_parent = {**strict_parent_fsa, "inheritance": {"override_policy": "additive"}}
    res_add = resolve_profile(
        {
            "human_in_loop": {
                "enabled": False,
                "forbid_self_approval": False,
                "default_deadline_seconds": 7200,
                "approval_rules": [],
            }
        },
        additive_parent,
    )
    joined = "\n".join(res_add.warnings)
    assert "human_in_loop.enabled loosened" in joined
    assert "human_in_loop.forbid_self_approval loosened" in joined
    assert "human_in_loop.default_deadline_seconds raised" in joined
    assert "dropped parent rule 'write-sql-export'" in joined


def test_live_visibility_trace_events_and_mlflow_copy_for_hitl_events() -> None:
    """live.shown_at enforces names/usage/bodies visibility for HITL keys; CLI trace and MLflow register all 8."""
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
    assert expected_eight.issubset(_cli_ops._TRACE_EVENTS)
    assert expected_eight.issubset(mlflow_copy._OPERATION)
    for attr_key in ("wait_id", "policy_rule", "grant_id", "decision", "attempt_index", "fencing_epoch"):
        assert attr_key in mlflow_copy._ATTRIBUTES

    good_sha = "a" * 64
    good_resp_sha = "b" * 64
    ev = EvidenceEvent(
        run_id="run-1",
        seq=1,
        time="2026-01-01T00:00:00.000000Z",
        type="human_approval_granted",
        component="BrokerGateway",
        actor="alice",
        refs=("mcp://acme/fin/dev/sql-write",),
        data={
            "wait_id": "wait-20260101T000000Z-abcd1234",
            "kind": "approval",
            "decision": "approved",
            "policy_rule": "write-sql-export",
            "grant_id": "grant-001",
            "attempt_index": 2,
            "fencing_epoch": 3,
            "response_schema_sha256": good_sha,
            "response_sha256": good_resp_sha,
            "resolved_by_principal_id": "user-42",
            "resolved_by_actor": "alice@example.com",
            "prompt_text": "Approve export of sensitive data?",
            "ui_doc": "# Secret Form",
            "context_json": '{"rows":[]}',
            "response_json": '{"approved":true}',
            "body_text": "Please narrow filter",
        },
        payload=None,
        confidence="observed",
        prev=None,
    )

    at_names = shown_at(ev, "names")
    assert at_names is not None
    assert at_names["data"] == {
        "wait_id": "wait-20260101T000000Z-abcd1234",
        "kind": "approval",
        "decision": "approved",
        "policy_rule": "write-sql-export",
        "grant_id": "grant-001",
        "attempt_index": 2,
        "fencing_epoch": 3,
    }

    at_usage = shown_at(ev, "usage")
    assert at_usage is not None
    assert at_usage["data"]["response_schema_sha256"] == good_sha
    assert at_usage["data"]["response_sha256"] == good_resp_sha
    for body_key in (
        "resolved_by_principal_id",
        "resolved_by_actor",
        "prompt_text",
        "ui_doc",
        "context_json",
        "response_json",
        "body_text",
    ):
        assert body_key not in at_names["data"]
        assert body_key not in at_usage["data"]

    # Invalid SHA-256 values and boolean attempt_index/fencing_epoch are dropped below bodies.
    bad_ev = EvidenceEvent(
        run_id="run-1",
        seq=2,
        time="2026-01-01T00:00:01.000000Z",
        type="human_wait_resolved",
        component="BrokerGateway",
        actor="alice",
        refs=(),
        data={
            "attempt_index": True,
            "fencing_epoch": False,
            "response_schema_sha256": "not-a-sha",
            "response_sha256": "secret text with spaces",
        },
        payload=None,
        confidence="observed",
        prev=None,
    )
    assert shown_at(bad_ev, "usage")["data"] == {}  # type: ignore[index] - shown_at returns dict for valid level

    at_bodies = shown_at(ev, "bodies")
    assert at_bodies is not None
    assert at_bodies["data"]["prompt_text"] == "Approve export of sensitive data?"
    assert at_bodies["data"]["resolved_by_principal_id"] == "user-42"
