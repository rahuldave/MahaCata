"""Pure schema and URI constants shared by the workflow and the stateless web adapter.

Depends only on the Python standard library and Pydantic so the web adapter
never imports ``provcat``, ``provevi``, ``provrun`` or ``provui`` transitively.
"""

from __future__ import annotations

from datetime import date
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

__all__ = [
    "APP_URI",
    "APP_V2_URI",
    "BENEFIT_OUTPUT_SCHEMA",
    "BenefitInputs",
    "BenefitRequest",
    "CANARY_EXPERIMENT_URI",
    "CODE_PKG_URI",
    "CODE_PKG_V2_URI",
    "DATA_INPUT_URIS",
    "DEFAULT_CLINIC_MCP_URL",
    "EXPERIMENT_URI",
    "IMAGE_URI",
    "OVERRIDE_REVIEW_UI_DOC",
    "OverrideReviewForm",
    "PLANS_PREFIX_URI",
    "PROFILE_URI",
    "PROFILE_V2_URI",
    "PROJECT_URI",
    "PROVIDER_MCP_CRED_REF",
    "PROVIDER_MCP_URI",
    "SAMPLE_SCENARIOS",
    "TABLE_INPUT_URIS",
    "WORKFLOW_MODEL",
    "WORKFLOW_TOOLS",
]

PROJECT_URI = "project://acme/benefits/staging/navigator"
APP_URI = "app://acme/benefits/staging/navigator/web"
APP_V2_URI = "app://acme/benefits/staging/navigator/web-v2"
EXPERIMENT_URI = "experiment://acme/benefits/staging/navigator/online-staging"
CANARY_EXPERIMENT_URI = "experiment://acme/benefits/staging/navigator/canary-staging"
PROFILE_URI = "profile://acme/benefits/staging/navigator-app"
PROFILE_V2_URI = "profile://acme/benefits/staging/navigator-app-v2"
CODE_PKG_URI = "code+pkg://acme/benefits/staging/benefits-v1"
CODE_PKG_V2_URI = "code+pkg://acme/benefits/staging/benefits-v2"
IMAGE_URI = "image://acme/benefits/staging/benefits-navigator-worker"
WORKFLOW_MODEL = CODE_PKG_URI
PLANS_PREFIX_URI = "data://acme/benefits/staging/plans"
PROVIDER_MCP_URI = "mcp://acme/benefits/staging/provider-lookup"
PROVIDER_MCP_CRED_REF = "env:BENEFITS_CLINIC_TOKEN"
DEFAULT_CLINIC_MCP_URL = "http://127.0.0.1:8020/mcp"

WORKFLOW_TOOLS: tuple[str, ...] = (
    "lookup_members",
    "lookup_benefits",
    "lookup_eligibility",
    "lookup_provider",
    "lookup_accumulator",
    "structured_record_checks",
    "plan_document_retrieval",
    "document_consistency_checks",
    "deterministic_benefits_composer",
)

TABLE_INPUT_URIS: tuple[str, ...] = (
    "data://acme/benefits/staging/tables/members.csv",
    "data://acme/benefits/staging/tables/benefit_config.csv",
    "data://acme/benefits/staging/tables/eligibility.csv",
    "data://acme/benefits/staging/tables/provider_directory.csv",
    "data://acme/benefits/staging/tables/accumulators.csv",
)

DATA_INPUT_URIS: tuple[str, ...] = (
    *TABLE_INPUT_URIS,
    "data://acme/benefits/staging/plans/acme_gold_ppo_2026.txt",
    "data://acme/benefits/staging/plans/acme_silver_hmo_2026.txt",
    "data://acme/benefits/staging/plans/acme_bronze_hdhp_2026.txt",
    "data://acme/benefits/staging/plans/acme_platinum_epo_2026.txt",
)

BENEFIT_OUTPUT_SCHEMA: dict[str, Any] = {
    "type": "object",
    "required": [
        "coverage",
        "answer",
        "estimate",
        "escalation_recommended",
        "issues",
        "limitations",
        "citations",
        "source_records_used",
    ],
    "properties": {
        "coverage": {"type": "string", "enum": ["conditional", "not_covered", "needs_review"]},
        "answer": {"type": "string"},
        "estimate": {
            "type": ["object", "null"],
            "properties": {
                "amount": {"type": "string"},
                "currency": {"type": "string"},
                "basis": {"type": "string"},
            },
            "required": ["amount", "currency", "basis"],
        },
        "escalation_recommended": {"type": "boolean"},
        "issues": {"type": "array", "items": {"type": "string"}},
        "limitations": {"type": "array", "items": {"type": "string"}},
        "citations": {"type": "array", "items": {"type": "object"}},
        "source_records_used": {"type": "object"},
    },
}

SAMPLE_SCENARIOS: tuple[dict[str, Any], ...] = (
    {
        "id": "gold_in_network",
        "label": "Gold PPO in-network ($35 copay)",
        "member_id": "M001",
        "provider_id": "P001",
        "as_of_date": "2026-11-04",
        "question": "Is physical therapy covered in-network and what is the copay?",
    },
    {
        "id": "silver_oon_excluded",
        "label": "Silver HMO out-of-network (excluded)",
        "member_id": "M002",
        "provider_id": "P002",
        "as_of_date": "2026-11-04",
        "question": "Will my Silver HMO plan cover physical therapy with provider P002?",
    },
    {
        "id": "bronze_copay_conflict",
        "label": "Bronze HDHP document conflict (escalates)",
        "member_id": "M003",
        "provider_id": "P001",
        "as_of_date": "2026-11-04",
        "question": "Check whether the plan document matches the table copay for M003.",
    },
    {
        "id": "platinum_prior_auth",
        "label": "Platinum EPO prior auth required",
        "member_id": "M004",
        "provider_id": "P001",
        "as_of_date": "2026-11-04",
        "question": "Does physical therapy require prior authorization for M004?",
    },
    {
        "id": "high_value_override",
        "label": "High-value copay override (HITL v2)",
        "member_id": "M003",
        "provider_id": "P001",
        "as_of_date": "2026-11-04",
        "override_threshold_usd": 30.0,
        "arch_mode": "v2",
        "question": "Review high out-of-pocket physical therapy copay and approve reviewer override if eligible.",
    },
)

OVERRIDE_REVIEW_UI_DOC = (
    "## High-Value Benefits Override Review\n\n"
    '<Callout kind="warning" title="Manual override required">\n'
    "Estimated out-of-pocket copay exceeds the automated threshold. "
    "Review the member summary below before resuming.\n"
    "</Callout>\n\n"
    '<Table from="context.cost_breakdown" '
    'columns="member_id,plan_id,estimated_copay_usd,threshold_usd,escalation" '
    'caption="Cost breakdown" />\n\n'
    '<Choice name="decision" mode="single" label="Reviewer decision" />\n'
    '<Field name="approved_copay_usd" label="Approved copay override (USD, optional)" />\n'
    '<Field name="reviewer_notes" label="Reviewer notes" multiline="true" />\n'
)


class OverrideReviewForm(BaseModel):
    """Structured human reviewer override decision for high-value benefits estimates."""

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    decision: Literal["approve_override", "deny_override", "request_docs"]
    approved_copay_usd: float | None = Field(default=None, ge=0.0, le=10000.0)
    reviewer_notes: str = Field(default="", max_length=1000)


class BenefitInputs(BaseModel):
    """Structured member, provider and date parameters for a benefits lookup."""

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    member_id: str = Field(min_length=1, max_length=40)
    provider_id: str = Field(min_length=1, max_length=40)
    as_of_date: date
    service_category: Literal["Physical Therapy"] = "Physical Therapy"
    override_threshold_usd: float | None = Field(default=None, ge=0.0, le=10000.0)


class BenefitRequest(BaseModel):
    """JSON prompt payload passed from the web adapter to ``benefits_v1``."""

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    question: str = Field(min_length=1, max_length=2000)
    inputs: BenefitInputs
