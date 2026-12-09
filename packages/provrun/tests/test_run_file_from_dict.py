"""Tests for in-memory RunFile.from_dict and RunFile.from_yaml validation."""

from __future__ import annotations

import pytest

from provrun import RunFile, RunFileError


def test_run_file_from_dict_and_yaml_valid():
    doc = {
        "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice@example.com"},
        "project": "project://acme/risk/dev/revenue-assistant",
        "app": "app://acme/risk/dev/revenue-assistant/chat",
        "experiment": "experiment://acme/risk/dev/revenue/baseline",
        "agent": {
            "name": "revenue-agent",
            "backend": "litellm",
            "model": "gpt-4o-mini",
            "prompt": "Summarize Q4 revenue.",
            "inputs": ["data://acme/demo/dev/reports/revenue-q4.txt"],
            "settings": {"temperature": 0.1},
        },
        "telemetry": {"live": "usage"},
    }
    rf = RunFile.from_dict(doc)
    assert rf.settings.org == "acme"
    assert rf.project == "project://acme/risk/dev/revenue-assistant"
    assert rf.app == "app://acme/risk/dev/revenue-assistant/chat"
    assert rf.experiment == "experiment://acme/risk/dev/revenue/baseline"
    assert rf.agent.name == "revenue-agent"
    assert rf.telemetry == {"live": "usage"}

    yaml_text = """
run:
  org: acme
  domain: risk
  env: dev
  actor: alice@example.com
agent:
  name: revenue-agent
  backend: litellm
  model: gpt-4o-mini
  prompt: Hello
"""
    rf2 = RunFile.from_yaml(yaml_text)
    assert rf2.agent.prompt == "Hello"


def test_run_file_from_dict_and_yaml_reject_secrets_and_bad_yaml():
    with pytest.raises(RunFileError, match="can carry a credential"):
        RunFile.from_dict(
            {
                "run": {"org": "acme", "domain": "risk", "env": "dev", "actor": "alice"},
                "agent": {
                    "name": "a",
                    "backend": "litellm",
                    "model": "gpt-4o",
                    "prompt": "hi",
                    "settings": {"api_key": "sk-secret"},
                },
            }
        )
    with pytest.raises(RunFileError, match="cannot read"):
        RunFile.from_yaml("run:\n  org: [unclosed")
    with pytest.raises(RunFileError, match="cannot read"):
        RunFile.from_yaml("run:\n  org: a\n  org: b\nagent: {}\n")
    with pytest.raises(RunFileError, match="unknown sections"):
        RunFile.from_dict({"run": {}, "agent": {}, "extra": 1})
