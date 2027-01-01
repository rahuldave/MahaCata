"""Pure-stdlib deterministic benefits evaluation core for ``code+pkg://acme/benefits/staging/benefits-v1``.

Has zero imports from ``provcat``, ``provevi``, ``provrun``, ``provui``, or
third-party libraries so it executes directly inside ``bwrap``,
``sandbox-exec``, or minimal OCI containers via ``benefits_navigator.worker``.
"""

from __future__ import annotations

import csv
import io
import json
import re
from collections.abc import Callable
from datetime import date
from decimal import Decimal
from typing import Any

__all__ = [
    "evaluate_benefits",
]


def _read_csv_rows(read_input_text: Callable[[str], str], filename: str) -> list[dict[str, str]]:
    """Read one staged CSV table under /input into a list of stripped string dicts."""
    text = read_input_text(filename)
    reader = csv.DictReader(io.StringIO(text))
    return [{str(k): str(v or "").strip() for k, v in row.items() if k is not None} for row in reader]


def _filter_rows(rows: list[dict[str, str]], filters: dict[str, Any]) -> list[dict[str, str]]:
    """Return rows matching every key/value pair in filters."""
    return [row for row in rows if all(row.get(k) == str(v) for k, v in filters.items())]


def _parse_sections(doc_name: str, text: str) -> list[dict[str, str]]:
    """Split a plain-text plan summary into titled sections."""
    sections: list[dict[str, str]] = []
    current_title = "Overview"
    buf: list[str] = []
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if line.startswith("## "):
            if buf:
                sections.append({"document": doc_name, "section": current_title, "text": "\n".join(buf).strip()})
                buf = []
            current_title = line[3:].strip()
        elif line:
            buf.append(line)
    if buf:
        sections.append({"document": doc_name, "section": current_title, "text": "\n".join(buf).strip()})
    return sections


def _retrieve_plan_sections(read_input_text: Callable[[str], str], plan_id: str, query: str) -> list[dict[str, str]]:
    """Retrieve matching plan document excerpts for plan_id from staged /input files."""
    filename = f"{plan_id}.txt"
    try:
        text = read_input_text(filename)
    except (FileNotFoundError, ValueError):
        return []
    tokens = [tok for tok in re.findall(r"[a-z0-9]+", query.lower()) if len(tok) >= 3]
    sections = _parse_sections(filename, text)
    matched: list[dict[str, str]] = []
    for sec in sections:
        haystack = f"{sec['section']} {sec['text']}".lower()
        if any(tok in haystack for tok in tokens):
            matched.append(sec)
    return matched


def _check_benefit_records(records: dict[str, list[dict[str, str]]], as_of_date: date) -> list[str]:
    """Validate completeness, plan year match and active eligibility date bounds."""
    issues: list[str] = []
    for key in ("members", "benefits", "eligibility", "providers", "accumulators"):
        if len(records[key]) == 0:
            issues.append(f"{key}_not_found")
        elif len(records[key]) > 1:
            issues.append(f"{key}_ambiguous")

    if len(records["members"]) == 1:
        member = records["members"][0]
        if not member["plan_id"].endswith(str(as_of_date.year)):
            issues.append("plan_year_not_available")

    if len(records["eligibility"]) == 1:
        elig = records["eligibility"][0]
        effective = date.fromisoformat(elig["effective_date"])
        term_raw = elig.get("termination_date") or ""
        termination = date.fromisoformat(term_raw) if term_raw else None
        if elig.get("active") != "true":
            issues.append("eligibility_inactive")
        if as_of_date < effective:
            issues.append("coverage_not_started")
        if termination is not None and as_of_date > termination:
            issues.append("coverage_ended")

    return issues


def _check_document_consistency(
    records: dict[str, list[dict[str, str]]],
    citations: list[dict[str, str]],
) -> list[str]:
    """Compare explicit copay wording in plan excerpts against structured benefit config."""
    if len(records["benefits"]) != 1:
        return []
    benefit = records["benefits"][0]
    excerpts = [c["text"] for c in citations if c["section"].strip().lower() == "physical therapy"]
    if not excerpts:
        return ["benefit_section_not_found"]
    plan_text = "\n".join(excerpts)
    matches = re.findall(r"\bcopay\s+is\s+\$(\d+(?:\.\d+)?)", plan_text, flags=re.IGNORECASE)
    if not matches:
        return ["document_copay_not_verified"]
    expected = Decimal(benefit["in_network_copay"])
    if any(Decimal(found) != expected for found in matches):
        return ["conflicting_structured_and_document_data"]
    return []


def _compose_result(
    records: dict[str, list[dict[str, str]]],
    issues: list[str],
    citations: list[dict[str, str]],
) -> dict[str, Any]:
    """Compose the deterministic structured benefit assessment."""
    result: dict[str, Any] = {
        "coverage": "needs_review",
        "answer": "Unable to establish the benefit from these records.",
        "estimate": None,
        "escalation_recommended": bool(issues),
        "issues": list(issues),
        "limitations": [
            "Synthetic demonstration data only.",
            "Document consistency checks cover only explicit copay wording.",
            "Remaining visits and medical necessity are not verified.",
            "A copay is not a guaranteed total cost.",
        ],
        "citations": citations,
        "source_records_used": records,
    }
    if issues:
        return result

    benefit = records["benefits"][0]
    provider = records["providers"][0]
    in_network = provider.get("in_network") == "true"
    oon_covered = benefit.get("out_of_network_covered") == "true"
    prior_auth = benefit.get("prior_auth_required") == "true"

    if not in_network and not oon_covered:
        result["coverage"] = "not_covered"
        result["answer"] = "The structured benefit rule excludes routine out-of-network physical therapy."
        return result

    if prior_auth:
        result["coverage"] = "conditional"
        result["answer"] = "A physical therapy benefit exists, but prior authorization must be verified."
        result["escalation_recommended"] = True
        result["issues"].append("prior_authorization_not_verified")
        return result

    if in_network:
        copay = Decimal(benefit["in_network_copay"])
        result["coverage"] = "conditional"
        result["estimate"] = {
            "amount": str(copay),
            "currency": "USD",
            "basis": "per_visit_copay_only",
        }
        result["answer"] = (
            f"The structured rule lists a ${copay} in-network copay and a "
            f"{benefit['visit_limit']}-visit annual limit. "
            "Plan terms and remaining visits must still be verified."
        )
        return result

    coinsurance = (Decimal(benefit["out_of_network_coinsurance"]) * 100).normalize()
    result["coverage"] = "conditional"
    result["answer"] = (
        f"The structured rule lists {coinsurance:f}% out-of-network member coinsurance. "
        "An allowed charge and applicable deductible terms are needed for a dollar estimate."
    )
    result["escalation_recommended"] = True
    result["issues"].append("cost_inputs_not_available")
    return result


def _parse_request_payload(prompt_text: str) -> tuple[str, str, date, str]:
    """Parse and validate the JSON benefits request payload using pure stdlib."""
    try:
        raw = json.loads(prompt_text)
        if not isinstance(raw, dict):
            raise ValueError("request must be a JSON object")
        question = raw.get("question")
        if not isinstance(question, str) or not (1 <= len(question.strip()) <= 2000):
            raise ValueError("invalid question")
        inputs = raw.get("inputs")
        if not isinstance(inputs, dict):
            raise ValueError("inputs must be an object")
        allowed_top = {"question", "inputs"}
        if set(raw) - allowed_top:
            raise ValueError("unexpected top-level keys")
        allowed_inp = {"member_id", "provider_id", "as_of_date", "service_category", "override_threshold_usd"}
        if set(inputs) - allowed_inp:
            raise ValueError("unexpected input keys")
        threshold = inputs.get("override_threshold_usd")
        if threshold is not None and (
            isinstance(threshold, bool) or not isinstance(threshold, (int, float)) or float(threshold) < 0
        ):
            raise ValueError("invalid override_threshold_usd")
        member_id = str(inputs.get("member_id", "")).strip()
        provider_id = str(inputs.get("provider_id", "")).strip()
        if not (1 <= len(member_id) <= 40) or not (1 <= len(provider_id) <= 40):
            raise ValueError("invalid member_id or provider_id")
        as_of_date = date.fromisoformat(str(inputs.get("as_of_date", "")).strip())
        service_category = str(inputs.get("service_category", "Physical Therapy")).strip()
        if service_category != "Physical Therapy":
            raise ValueError("unsupported service_category")
        return member_id, provider_id, as_of_date, service_category
    except Exception as exc:
        raise ValueError("Invalid member, provider, date or question payload") from exc


def evaluate_benefits(
    prompt_text: str,  # JSON-serialized BenefitRequest payload
    *,
    read_input_text: Callable[[str], str],  # Callback reading one UTF-8 file from /input
    record_step: Callable[[str, dict[str, Any], Callable[[], Any]], Any],  # Callback recording each logical step
) -> tuple[str, dict[str, Any], dict[str, int]]:  # (answer_text, output_dict, usage_counters)
    """Execute the deterministic physical-therapy benefits check against staged input files."""
    member_id, provider_id, as_of_date, service_category = _parse_request_payload(prompt_text)
    step_count = 0

    members = record_step(
        "lookup_members",
        {"member_id": member_id},
        lambda: _filter_rows(_read_csv_rows(read_input_text, "members.csv"), {"member_id": member_id}),
    )
    step_count += 1

    benefits: list[dict[str, str]] = []
    eligibility: list[dict[str, str]] = []
    if len(members) == 1:
        plan_id = members[0]["plan_id"]
        benefits = record_step(
            "lookup_benefits",
            {"plan_id": plan_id, "service_category": service_category},
            lambda: _filter_rows(
                _read_csv_rows(read_input_text, "benefit_config.csv"),
                {"plan_id": plan_id, "service_category": service_category},
            ),
        )
        eligibility = record_step(
            "lookup_eligibility",
            {"member_id": member_id, "plan_id": plan_id},
            lambda: _filter_rows(
                _read_csv_rows(read_input_text, "eligibility.csv"),
                {"member_id": member_id, "plan_id": plan_id},
            ),
        )
        step_count += 2

    providers = record_step(
        "lookup_provider",
        {"provider_id": provider_id},
        lambda: _filter_rows(_read_csv_rows(read_input_text, "provider_directory.csv"), {"provider_id": provider_id}),
    )
    accumulators = record_step(
        "lookup_accumulator",
        {"member_id": member_id, "plan_year": as_of_date.year},
        lambda: _filter_rows(
            _read_csv_rows(read_input_text, "accumulators.csv"),
            {"member_id": member_id, "plan_year": as_of_date.year},
        ),
    )
    step_count += 2

    records = {
        "members": members,
        "benefits": benefits,
        "eligibility": eligibility,
        "providers": providers,
        "accumulators": accumulators,
    }

    issues: list[str] = list(
        record_step(
            "structured_record_checks",
            {"as_of_date": str(as_of_date)},
            lambda: _check_benefit_records(records, as_of_date),
        )
    )
    step_count += 1

    citations: list[dict[str, str]] = []
    if len(members) == 1:
        plan_id = members[0]["plan_id"]
        citations = record_step(
            "plan_document_retrieval",
            {"plan_id": plan_id, "query": "physical therapy"},
            lambda: _retrieve_plan_sections(read_input_text, plan_id, "physical therapy"),
        )
        step_count += 1

    if not citations:
        issues.append("missing_plan_document")
    else:
        doc_issues = record_step(
            "document_consistency_checks",
            {"citation_count": len(citations)},
            lambda: _check_document_consistency(records, citations),
        )
        issues.extend(doc_issues)
        step_count += 1

    output = record_step(
        "deterministic_benefits_composer",
        {"issues": list(issues)},
        lambda: _compose_result(records, issues, citations),
    )
    step_count += 1

    return str(output["answer"]), output, {"steps": step_count, "citations": len(citations)}
