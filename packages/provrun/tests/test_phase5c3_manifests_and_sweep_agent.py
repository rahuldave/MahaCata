"""Phase 5C-3 unit tests for provrun.models parse/write helpers and SweepSetup.agent."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
import yaml

from provcat import Catalog, YamlConfig
from provevi import SqliteStore
from provrun import (
    RunFileError,
    RunSettingError,
    SweepSpec,
    lint_sweep_spec,
    parse_agent_manifest,
    parse_model_manifest,
    run_sweep_sync,
    write_agent,
    write_model,
)


def _local_catalog(tmp_path: Path, *, versioned: bool = True) -> Catalog:
    """Create a local rooted catalog supporting model://, agent://, prompt:// and skill://."""
    tmp_path.mkdir(parents=True, exist_ok=True)
    for folder in ("models", "agents", "prompts", "skills"):
        (tmp_path / folder).mkdir(exist_ok=True)
    cfg = tmp_path / "provcat.yaml"
    cfg.write_text(
        yaml.safe_dump(
            {
                "stores": {
                    "s-models": {"driver": "file", "root": str(tmp_path / "models"), "versioned": versioned},
                    "s-agents": {"driver": "file", "root": str(tmp_path / "agents"), "versioned": versioned},
                    "s-prompts": {"driver": "file", "root": str(tmp_path / "prompts"), "versioned": versioned},
                    "s-skills": {"driver": "file", "root": str(tmp_path / "skills"), "versioned": versioned},
                },
                "schemes": {
                    "model": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "s-models:///{org}/{domain}/{env}/{path}",
                        "tenant": "org",
                    },
                    "agent": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "s-agents:///{org}/{domain}/{env}/{path}",
                        "tenant": "org",
                    },
                    "prompt": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "s-prompts:///{org}/{domain}/{env}/{path}",
                        "tenant": "org",
                    },
                    "skill": {
                        "parts": ["org", "domain", "env"],
                        "rest": "path",
                        "target": "s-skills:///{org}/{domain}/{env}/{path}",
                        "tenant": "org",
                    },
                },
            }
        ),
        encoding="utf-8",
    )
    return Catalog.open(YamlConfig(cfg), cache_root=tmp_path / "cache")


def test_parse_and_write_model_and_agent_manifests(tmp_path: Path) -> None:
    """Verify parse/write helpers, cross-env browsing, strict validation and org=='observed' rejection."""
    cat = _local_catalog(tmp_path)
    m_uri = "model://acme/eval/dev/openai/gpt-4o-mini"
    m_doc = {
        "provider": "openai",
        "pinned_model_id": "gpt-4o-mini-2024-07-18",
        "backend": "litellm",
        "endpoint": {
            "kind": "openai_compatible",
            "base_url": "https://api.example.com/v1",
            "region": "us-east-1",
            "credential_ref": "env:OPENAI_API_KEY",
        },
        "limits": {"max_context_tokens": 128000, "max_output_tokens": 16384},
        "pricing_usd_per_1m": {"input": 0.15, "output": 0.60},
        "policy": {"allowed_envs": ["prod"], "data_classification_max": "confidential"},
    }
    # parse_model_manifest does NOT fail on allowed_envs=['prod'] (cross-env inspection)
    parsed = parse_model_manifest(yaml.safe_dump(m_doc), uri=m_uri)
    assert parsed.provider == "openai"
    assert parsed.allowed_envs == ("prod",)
    assert parsed.endpoint.base_url == "https://api.example.com/v1"

    # Reject bad base_url, userinfo in base_url, bad backend, non-int limits, non-str optional fields
    with pytest.raises(RunSettingError, match="http:// or https://"):
        parse_model_manifest(yaml.safe_dump({**m_doc, "endpoint": {"base_url": "ftp://bad"}}), uri=m_uri)
    with pytest.raises(RunSettingError, match="embedded credentials"):
        parse_model_manifest(
            yaml.safe_dump({**m_doc, "endpoint": {"base_url": "https://user:pass@api.example.com/v1"}}), uri=m_uri
        )
    with pytest.raises(RunSettingError, match="base_url must be null or a non-empty"):
        parse_model_manifest(yaml.safe_dump({**m_doc, "endpoint": {"base_url": ""}}), uri=m_uri)
    with pytest.raises(RunSettingError, match="region must be null or a string"):
        parse_model_manifest(yaml.safe_dump({**m_doc, "endpoint": {"region": 123}}), uri=m_uri)
    with pytest.raises(RunSettingError, match="backend must be one of"):
        parse_model_manifest(yaml.safe_dump({**m_doc, "backend": "unknown"}), uri=m_uri)
    with pytest.raises(RunSettingError, match="non-negative integer"):
        parse_model_manifest(yaml.safe_dump({**m_doc, "limits": {"max_context_tokens": True}}), uri=m_uri)

    # write_model rejects bad URI forms and writes cleanly on unversioned rooted store
    with pytest.raises(RunSettingError, match="must be a mapping"):
        write_model(cat, m_uri, ["not-a-map"])  # type: ignore[arg-type]
    with pytest.raises(RunSettingError, match="must start with model://"):
        write_model(cat, "agent://acme/x/dev/a", m_doc)
    with pytest.raises(RunSettingError, match="unpinned"):
        write_model(cat, f"{m_uri}?at=commit:abc", m_doc)
    with pytest.raises(RunSettingError, match="org and path segments"):
        write_model(cat, "model://acme", m_doc)
    with pytest.raises(RunSettingError, match="must name the folder or model.yaml"):
        write_model(cat, f"{m_uri}/OTHER.YAML", m_doc)
    with pytest.raises(RunSettingError, match="org and path segments"):
        write_model(cat, "model://acme/model.yaml", m_doc)
    with pytest.raises(RunSettingError, match="not a valid model:// URI"):
        write_model(cat, "model://acme/bad uri\x00", m_doc)

    pinned_m, sha_m = write_model(cat, f"{m_uri}/model.yaml", m_doc)
    assert pinned_m.startswith(f"{m_uri}?at=commit:") and sha_m

    # Pin fallback when fs.pin raises on an unversioned store (versioned: false)
    unver_cat = _local_catalog(tmp_path / "unversioned", versioned=False)
    orig_fs = unver_cat.fs

    def _fs_no_pin(*args, **kwargs):
        fs = orig_fs(*args, **kwargs)
        fs.pin = lambda _u: (_ for _ in ()).throw(RuntimeError("no pin"))  # type: ignore[method-assign]
        return fs

    unver_cat.fs = _fs_no_pin  # type: ignore[method-assign]
    fallback_p, _ = write_model(unver_cat, m_uri, m_doc)
    assert fallback_p == m_uri
    unver_cat.fs = orig_fs  # type: ignore[method-assign]

    # parse_agent_manifest allows bare model & literal prompt without resolving URIs
    a_uri = "agent://acme/risk/dev/analyst"
    a_doc = {
        "model": m_uri,
        "system_prompt": "Be concise.",
        "skills": [],
        "tools": ["calc"],
        "limits": {"max_turns": 4},
    }
    parsed_a = parse_agent_manifest(yaml.safe_dump(a_doc), uri=a_uri)
    assert parsed_a.model == m_uri
    assert parsed_a.tools == ("calc",)

    # write_agent rejects org == "observed" and non-mapping
    with pytest.raises(RunSettingError, match="must be a mapping"):
        write_agent(cat, a_uri, ["bad"])  # type: ignore[arg-type]
    with pytest.raises(RunSettingError, match="reserved"):
        write_agent(cat, "agent://observed/risk/dev/analyst", a_doc)

    pinned_a, sha_a = write_agent(cat, a_uri, a_doc)
    assert pinned_a.startswith(f"{a_uri}?at=commit:") and sha_a


def test_sweep_setup_agent_resolution_lint_and_execution(tmp_path: Path) -> None:
    """Verify SweepSetup.agent resolves agent:// in lint_sweep_spec and DagRunExecutor with gap-fill."""
    cat = _local_catalog(tmp_path)
    m_uri = "model://acme/eval/dev/openai/gpt-4o-mini"
    a_uri = "agent://acme/risk/dev/analyst"
    p_uri = "prompt://acme/risk/dev/sys.md"
    cat.put(p_uri, b"You are a disciplined financial analyst.")

    write_model(
        cat,
        m_uri,
        {
            "provider": "openai",
            "pinned_model_id": "gpt-4o-mini-2024-07-18",
            "backend": "litellm",
            "endpoint": {"kind": "direct", "credential_ref": "env:OPENAI_API_KEY"},
            "pricing_usd_per_1m": {"input": 0.15, "output": 0.60},
            "policy": {"allowed_envs": ["dev", "prod"]},
        },
    )
    write_agent(
        cat,
        a_uri,
        {
            "model": m_uri,
            "system_prompt": p_uri,
            "skills": [],
            "tools": [],
            "limits": {"max_turns": 5},
        },
    )

    sweep_doc = {
        "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice@acme.example"},
        "setups": [
            {
                "name": "analyst-from-registry",
                "agent": a_uri,
                "limits": {"max_tokens": 512},
            }
        ],
        "questions": [
            {"id": "q1", "prompt": "What was revenue?", "mock_response": "Revenue was $45M."},
        ],
    }

    # Lint passes cleanly on dev, warns about unpinned agent in prod
    lint_ok = lint_sweep_spec(sweep_doc, catalog=cat)
    assert lint_ok.ok is True
    prod_doc = {**sweep_doc, "run": {**sweep_doc["run"], "env": "prod"}}
    lint_prod = lint_sweep_spec(prod_doc, catalog=cat)
    assert lint_prod.ok is True
    assert any("unpinned agent URI" in i.message for i in lint_prod.issues)

    # Lint catches missing agent, missing prompt, and missing skill
    bad_agent_doc = {**sweep_doc, "setups": [{"name": "x", "agent": "agent://acme/risk/dev/missing"}]}
    assert lint_sweep_spec(bad_agent_doc, catalog=cat).ok is False
    write_agent(
        cat,
        "agent://acme/risk/dev/broken-refs",
        {"model": m_uri, "system_prompt": "prompt://acme/risk/dev/nope.md", "skills": ["skill://acme/risk/dev/no"]},
    )
    lint_broken = lint_sweep_spec(
        {**sweep_doc, "setups": [{"name": "x", "agent": "agent://acme/risk/dev/broken-refs"}]}, catalog=cat
    )
    assert lint_broken.ok is False
    assert any("system_prompt" in i.path for i in lint_broken.issues)

    # Validation errors on SweepSetup.agent
    with pytest.raises(RunFileError, match="agent must be an agent:// URI"):
        SweepSpec.from_dict({**sweep_doc, "setups": [{"name": "x", "agent": "model://acme/x"}]})
    with pytest.raises(RunFileError, match="must be an agent:// URI"):
        SweepSpec.from_dict({**sweep_doc, "setups": [{"name": "x", "agent": 123}]})
    with pytest.raises(RunFileError, match="backend must be a non-empty string"):
        SweepSpec.from_dict({**sweep_doc, "setups": [{"name": "x", "agent": a_uri, "backend": ""}]})
    with pytest.raises(RunFileError, match="skills must be a list of strings"):
        SweepSpec.from_dict({**sweep_doc, "setups": [{"name": "x", "agent": a_uri, "skills": "bad"}]})
    # R2-MF-1: Empty or whitespace-only entries in setups[idx].models are rejected
    with pytest.raises(RunFileError, match="non-empty list of strings"):
        SweepSpec.from_dict({**sweep_doc, "setups": [{"name": "x", "agent": a_uri, "models": [""]}]})
    with pytest.raises(RunFileError, match="non-empty list of strings"):
        SweepSpec.from_dict({**sweep_doc, "setups": [{"name": "x", "agent": a_uri, "models": ["  "]}]})
    with pytest.raises(RunFileError, match="must specify model, models, or agent"):
        SweepSpec.from_dict({**sweep_doc, "setups": [{"name": "x", "backend": "litellm"}]})

    # Non-skill:// schemes in setup.skills are rejected up front by AgentSpec validation
    with pytest.raises(RunFileError, match="skill must start with skill://"):
        SweepSpec.from_dict(
            {**sweep_doc, "setups": [{"name": "x", "agent": a_uri, "skills": ["unknown-scheme://a/b"]}]}
        )

    # lint_sweep_spec catches missing explicit setup.model model:// URI and unresolvable skill:// URI
    missing_model_lint = lint_sweep_spec(
        {
            **sweep_doc,
            "setups": [
                {
                    "name": "m",
                    "backend": "litellm",
                    "model": "model://acme/eval/dev/openai/missing",
                    "skills": ["skill://acme/too-short"],
                }
            ],
        },
        catalog=cat,
    )
    assert missing_model_lint.ok is False
    assert any(i.path == "setups[0].model" for i in missing_model_lint.issues)
    assert any(i.path == "setups[0].skills[0]" for i in missing_model_lint.issues)

    # Execute sweep through DagRunExecutor and verify agent_uri / agent_pinned recorded + gap-fill works!
    store = SqliteStore(tmp_path / "evidence.db", create=True)
    spec = SweepSpec.from_dict(sweep_doc)
    res1 = run_sweep_sync(spec, catalog=cat, runs_root=tmp_path / "runs", store=store)
    assert res1.completed == 1 and res1.executed == 1 and res1.skipped == 0
    cell_rid = res1.cells[0].run_id
    assert cell_rid is not None
    created_ev = next(
        json.loads(line) for line in store.read_run(cell_rid).lines() if json.loads(line)["type"] == "run_created"
    )
    assert created_ev["data"]["agent_uri"] == a_uri
    assert created_ev["data"]["agent_pinned"].startswith(f"{a_uri}?at=commit:")
    assert created_ev["data"]["model_uri"] == m_uri

    # Re-running with skip_existing=True reuses the completed run
    res2 = run_sweep_sync(spec, catalog=cat, runs_root=tmp_path / "runs", store=store)
    assert res2.completed == 1 and res2.executed == 0 and res2.skipped == 1

    # Modifying and committing agent.yaml bytes (comment change, same AgentSpec) invalidates skip_existing
    agent_file = tmp_path / "agents" / "acme" / "risk" / "dev" / "analyst" / "agent.yaml"
    agent_file.write_text("# comment update\n" + agent_file.read_text(encoding="utf-8"), encoding="utf-8")
    cat.commit(a_uri, "comment update")
    res3 = run_sweep_sync(spec, catalog=cat, runs_root=tmp_path / "runs", store=store)
    assert res3.completed == 1 and res3.executed == 1 and res3.skipped == 0

    # Agent with a bare model string defaults eff_backend to litellm in DagRunExecutor
    bare_ag = "agent://acme/risk/dev/bare-model-agent"
    write_agent(cat, bare_ag, {"model": "openai/gpt-4o-mini", "system_prompt": "Be brief."})
    bare_spec = SweepSpec.from_dict(
        {
            "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice@acme.example"},
            "setups": [{"name": "bare-ag", "agent": bare_ag}],
            "questions": [{"id": "q1", "prompt": "Hi?", "mock_response": "Hello."}],
        }
    )
    bare_res = run_sweep_sync(bare_spec, catalog=cat, runs_root=tmp_path / "runs", store=store)
    assert bare_res.completed == 1 and bare_res.executed == 1

    # MF-6: Skills gap-fill + setup.model override when agent.yaml's model is disallowed in dev + prompt:// lint
    cat.put("skill://acme/risk/dev/audit/SKILL.md", b"# Audit Skill\n")
    prod_only_m = "model://acme/eval/prod/openai/prod-only"
    write_model(
        cat,
        prod_only_m,
        {
            "provider": "openai",
            "pinned_model_id": "gpt-4o-mini-2024-07-18",
            "backend": "litellm",
            "policy": {"allowed_envs": ["prod"]},
        },
    )
    ag_with_skill = "agent://acme/risk/dev/skilled-analyst"
    write_agent(
        cat,
        ag_with_skill,
        {
            "model": prod_only_m,
            "system_prompt": p_uri,
            "skills": ["skill://acme/risk/dev/audit"],
        },
    )
    override_doc = {
        "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice@acme.example"},
        "setups": [
            {
                "name": "skilled-override",
                "agent": ag_with_skill,
                "model": m_uri,
            }
        ],
        "questions": [
            {"id": "q1", "prompt": p_uri, "instructions": p_uri, "mock_response": "Audited $45M."},
        ],
    }
    assert lint_sweep_spec(override_doc, catalog=cat).ok is True
    # Missing question prompt:// and instructions prompt:// are caught by lint_sweep_spec
    bad_q_doc = {
        **override_doc,
        "setups": [
            {"name": "s", "agent": ag_with_skill, "model": m_uri, "instructions": "prompt://acme/risk/dev/no.md"}
        ],
        "questions": [
            {"id": "q1", "prompt": "prompt://acme/risk/dev/no1.md", "instructions": "prompt://acme/risk/dev/no2.md"}
        ],
    }
    bad_q_lint = lint_sweep_spec(bad_q_doc, catalog=cat)
    assert bad_q_lint.ok is False
    assert {i.path for i in bad_q_lint.issues} >= {
        "setups[0].instructions",
        "questions[0].prompt",
        "questions[0].instructions",
    }

    spec_skill = SweepSpec.from_dict(override_doc)
    sr1 = run_sweep_sync(spec_skill, catalog=cat, runs_root=tmp_path / "runs", store=store)
    assert sr1.completed == 1 and sr1.executed == 1 and sr1.skipped == 0
    sr2 = run_sweep_sync(spec_skill, catalog=cat, runs_root=tmp_path / "runs", store=store)
    assert sr2.completed == 1 and sr2.executed == 0 and sr2.skipped == 1
