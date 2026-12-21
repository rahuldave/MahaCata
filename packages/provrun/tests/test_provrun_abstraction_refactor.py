"""Unit tests for provrun Backend capabilities, SandboxDriver registry, and AttestationVerifiers."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from provrun.backends import (
    Backend,
    backend_supports,
    get_backend_class,
    judge_backends,
    list_backends,
)
from provrun.backends.litellm import LiteLLMBackend
from provrun.backends.pydantic_ai import PydanticAIBackend
from provrun.backends.workflow import WorkflowBackend
from provrun.docker_orchestrator import DockerProbeResult
from provrun.errors import ProvrunError, RunSettingError
from provrun.image_resolver import (
    ATTESTATION_VERIFIERS,
    AttestationRequest,
    extract_slsa_commit_matches,
    get_attestation_verifier,
    register_attestation_verifier,
    verify_attestation,
)
from provrun.sandbox_uv import (
    SANDBOX_DRIVERS,
    BwrapProbeResult,
    BwrapSandboxDriver,
    SandboxDriver,
    SandboxExecDriver,
    SandboxExecProbeResult,
    SandboxProbeResult,
    UnisolatedSandboxDriver,
    build_worker_base_env,
    get_sandbox_driver,
    register_sandbox_driver,
)


def test_backend_capability_helpers_and_format_model_id() -> None:
    """Backend registry helpers expose capability flags and backend-specific model ID formatting."""
    all_backends = list_backends()
    assert {"litellm", "pydantic-ai", "workflow"} <= set(all_backends)

    assert get_backend_class("litellm") is LiteLLMBackend
    assert get_backend_class("  pydantic-ai ") is PydanticAIBackend
    assert get_backend_class("workflow") is WorkflowBackend
    assert get_backend_class("") is None
    assert get_backend_class("nonexistent-backend") is None

    assert backend_supports("litellm", "supports_offline_mock") is True
    assert backend_supports("litellm", "supports_tools") is False
    assert backend_supports("litellm", "allows_judge") is True
    assert backend_supports("pydantic-ai", "supports_tools") is True
    assert backend_supports("pydantic-ai", "accepts_tool_registry") is True
    assert backend_supports("pydantic-ai", "allows_judge") is True
    assert backend_supports("workflow", "supports_code_pkg") is True
    assert backend_supports("workflow", "allows_judge") is False
    assert backend_supports("unknown-backend", "supports_tools") is False

    assert judge_backends() == frozenset({"litellm", "pydantic-ai"})

    assert Backend.format_model_id("openai", "gpt-4o-mini") == "openai/gpt-4o-mini"
    assert Backend.format_model_id("openai", "openai/gpt-4o-mini") == "openai/gpt-4o-mini"
    assert PydanticAIBackend.format_model_id("openai", "gpt-4o-mini") == "openai:gpt-4o-mini"
    assert PydanticAIBackend.format_model_id("openai", "openai:gpt-4o-mini") == "openai:gpt-4o-mini"
    assert WorkflowBackend.format_model_id("workflow", "my_wf") == "my_wf"

    from provrun.models import ModelEndpoint, ModelManifest

    manifest = ModelManifest(
        uri="model://acme/ops/dev/m1",
        provider="openai",
        pinned_model_id="gpt-4o-mini",
        backend="litellm",
        endpoint=ModelEndpoint(base_url="https://api.openai.com/v1"),
    )
    assert manifest.backend_model_id("unknown-custom-backend") == "openai/gpt-4o-mini"


def test_sandbox_probe_result_and_build_worker_base_env() -> None:
    """SandboxProbeResult unifies local probes; DockerProbeResult keeps legacy field order; base env filters keys."""
    import dataclasses

    assert BwrapProbeResult is SandboxProbeResult
    assert SandboxExecProbeResult is SandboxProbeResult
    dp = DockerProbeResult(ok=True, binary="/usr/bin/docker", version="27.0.0")
    assert dp.version == "27.0.0"
    # Positional constructor, fields(), astuple(), and match keep legacy (ok, binary, version, error, remediation) order
    assert tuple(f.name for f in dataclasses.fields(DockerProbeResult)) == (
        "ok",
        "binary",
        "version",
        "error",
        "remediation",
    )
    dp_pos = DockerProbeResult(True, "/usr/bin/docker", "27.5.1", "e", "r")
    assert dataclasses.astuple(dp_pos) == (True, "/usr/bin/docker", "27.5.1", "e", "r")
    match dp_pos:
        case DockerProbeResult(ok, binary, version, error, remediation):
            assert (ok, binary, version, error, remediation) == (True, "/usr/bin/docker", "27.5.1", "e", "r")

    env_with_token_file = build_worker_base_env(
        home="/scratch",
        tmpdir="/tmp",
        input_dir="/input",
        output_dir="/output",
        scratch_dir="/scratch",
        request_path="/input/_request.json",
        events_out="/events.ndjson",
        path_env="/usr/bin",
        pythonpath="/code",
        skills_dir="/skills",
        paged_dir="/paged",
        context_packs_dir="/packs",
        workspace_dir="/workspace",
        tools_bin_dir="/tools/bin",
        broker_socket="/run/broker.sock",
        broker_url="http://127.0.0.1:8080",
        broker_token_file="/run/broker.token",
        broker_token="should-not-appear-when-file-set",
        execution_id="exec-1",
        extra_env={"SAFE_FLAG": "1", "LD_PRELOAD": "/evil.so", "RESERVED_KEY": "nope"},
        reserved_keys=frozenset({"RESERVED_KEY"}),
    )
    assert env_with_token_file["PROVRUN_BROKER_TOKEN_FILE"] == "/run/broker.token"
    assert "PROVRUN_BROKER_TOKEN" not in env_with_token_file
    assert env_with_token_file["SAFE_FLAG"] == "1"
    assert "LD_PRELOAD" not in env_with_token_file
    assert "RESERVED_KEY" not in env_with_token_file

    env_with_token = build_worker_base_env(
        home="/scratch",
        tmpdir="/tmp",
        input_dir="/input",
        output_dir="/output",
        scratch_dir="/scratch",
        request_path="/input/_request.json",
        events_out="/events.ndjson",
        broker_token="dev-inline-token",
    )
    assert env_with_token["PROVRUN_BROKER_TOKEN"] == "dev-inline-token"

    with pytest.raises(RunSettingError, match="custom bad key"):
        build_worker_base_env(
            home="/scratch",
            tmpdir="/tmp",
            input_dir="/input",
            output_dir="/output",
            scratch_dir="/scratch",
            request_path="/input/_request.json",
            events_out="/events.ndjson",
            extra_env={"1BAD": "x"},
            invalid_key_exc=RunSettingError,
            invalid_key_label="custom bad key",
        )


def test_sandbox_driver_registry_and_capabilities(tmp_path: Path) -> None:
    """SANDBOX_DRIVERS registers built-ins and accepts custom SandboxDriver subclasses."""
    assert {"bwrap", "sandbox_exec", "none"} <= set(SANDBOX_DRIVERS)
    assert isinstance(get_sandbox_driver("bwrap"), BwrapSandboxDriver)
    assert isinstance(get_sandbox_driver("sandbox_exec"), SandboxExecDriver)
    assert isinstance(get_sandbox_driver("none"), UnisolatedSandboxDriver)
    assert get_sandbox_driver("none").probe() == SandboxProbeResult(ok=True)

    with pytest.raises(RunSettingError, match="unsupported local sandbox driver"):
        get_sandbox_driver("firecracker-unknown")

    class _DummyDriver(SandboxDriver):
        name = "dummy_test_driver"

        def prepare_command(self, **kwargs: Any) -> tuple[list[str], dict[str, str], str | None, Any]:
            return (["true"], {}, None, None)

    dummy = _DummyDriver()
    try:
        assert register_sandbox_driver(dummy) is dummy
        assert get_sandbox_driver("DUMMY_TEST_DRIVER") is dummy
        assert dummy.probe().ok is True
    finally:
        SANDBOX_DRIVERS.pop("dummy_test_driver", None)

    fail_probe = SandboxProbeResult(ok=False, binary=None, error="missing", remediation="install it")
    with pytest.raises(ProvrunError, match="bwrap sandbox preflight failed"):
        BwrapSandboxDriver().prepare_command(
            entrypoint=("python", "-c", "pass"),
            code_dir=tmp_path,
            run=None,  # type: ignore[arg-type]
            events_dir=tmp_path,
            eff_tools_bin=None,
            tok_file=None,
            execution_id=None,
            needs_relay=False,
            relay_idle_timeout=60.0,
            venv_dir=None,
            extra_env=None,
            probe_result=fail_probe,
        )
    with pytest.raises(ProvrunError, match="sandbox-exec preflight failed"):
        SandboxExecDriver().prepare_command(
            entrypoint=("python", "-c", "pass"),
            code_dir=tmp_path,
            run=None,  # type: ignore[arg-type]
            events_dir=tmp_path,
            eff_tools_bin=None,
            tok_file=None,
            execution_id=None,
            needs_relay=False,
            relay_idle_timeout=60.0,
            venv_dir=None,
            extra_env=None,
            probe_result=fail_probe,
        )


def test_attestation_verifier_registry_and_slsa_parser(tmp_path: Path) -> None:
    """ATTESTATION_VERIFIERS dispatches built-in and custom verifiers cleanly."""
    assert {"mounted_source", "cosign", "slsa"} <= set(ATTESTATION_VERIFIERS)
    assert get_attestation_verifier("mounted_source") is not None
    assert get_attestation_verifier("unknown_kind") is None

    ref = "ghcr.io/acme/worker@sha256:" + "a" * 64
    verify_attestation(AttestationRequest(kind="mounted_source", image_ref=ref, code_dir=tmp_path, package_name="pkg"))

    with pytest.raises(RunSettingError, match="verified source snapshot"):
        verify_attestation(AttestationRequest(kind="mounted_source", image_ref=ref, code_dir=None, package_name="pkg"))

    with pytest.raises(RunSettingError, match="strict mode forbids container attestation kind"):
        verify_attestation(AttestationRequest(kind="none", image_ref=ref))

    called: list[str] = []

    def _custom_verifier(req: AttestationRequest) -> None:
        called.append(req.image_ref)

    try:
        register_attestation_verifier("custom_sig", _custom_verifier)
        verify_attestation(AttestationRequest(kind="CUSTOM_SIG", image_ref=ref))
        assert called == [ref]
    finally:
        ATTESTATION_VERIFIERS.pop("custom_sig", None)

    assert extract_slsa_commit_matches('{"commit": "deadbeef"}\n', "DEADBEEF") is True
    assert extract_slsa_commit_matches("not-json\n", "deadbeef") is False
    assert extract_slsa_commit_matches("", "deadbeef") is False
    assert extract_slsa_commit_matches('{"commit": "deadbeef"}', "") is False


def test_attestation_normalizes_case_and_rejects_slsa_commit_mismatch(monkeypatch: pytest.MonkeyPatch) -> None:
    """Uppercase/padded SLSA and COSIGN kinds normalize before command choice and SLSA commit verification."""
    import subprocess
    from provrun.image_resolver import _verify_cosign_or_slsa_request

    ref = "ghcr.io/acme/worker@sha256:" + "b" * 64
    seen_cmds: list[list[str]] = []

    def _fake_run(cmd: list[str], **_kw: Any) -> subprocess.CompletedProcess[str]:
        seen_cmds.append(list(cmd))
        return subprocess.CompletedProcess(cmd, 0, stdout='{"commit": "00000000"}\n', stderr="")

    monkeypatch.setattr(subprocess, "run", _fake_run)

    # Uppercase/padded " COSIGN " invokes `cosign verify` (not verify-attestation)
    verify_attestation(
        AttestationRequest(
            kind=" COSIGN ",
            image_ref=ref,
            cosign_bin="/usr/bin/cosign",
            cosign_key="/tmp/cosign.pub",
        )
    )
    assert seen_cmds[-1][1] == "verify"

    # Uppercase/padded " SLSA " still enforces SLSA commit binding and rejects mismatched commit
    with pytest.raises(RunSettingError, match="does not match source.commit"):
        verify_attestation(
            AttestationRequest(
                kind=" SLSA ",
                image_ref=ref,
                cosign_bin="/usr/bin/cosign",
                cosign_key="/tmp/cosign.pub",
                expected_source_commit="deadbeef",
            )
        )
    assert seen_cmds[-1][1] == "verify-attestation"

    # Direct call with unsupported kind raises RunSettingError
    with pytest.raises(RunSettingError, match="expected 'cosign' or 'slsa'"):
        _verify_cosign_or_slsa_request(AttestationRequest(kind="other", image_ref=ref))


def test_sandbox_drivers_close_host_relay_when_command_build_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """SandboxExecDriver and UnisolatedSandboxDriver close host_relay if command assembly raises."""
    import provrun.sandbox_uv as suv
    from provrun.spec import RunSpec

    closed: list[bool] = []

    class _FakeRelay:
        url = "http://127.0.0.1:9999"
        bound_port = 9999

        def __init__(self, *_a: Any, **_kw: Any) -> None:
            pass

        def start(self) -> _FakeRelay:
            return self

        def close(self) -> None:
            closed.append(True)

    def _boom_se(**_kw: Any) -> Any:
        raise RuntimeError("boom-se")

    def _boom_none(**_kw: Any) -> Any:
        raise RuntimeError("boom-none")

    monkeypatch.setattr(suv, "TcpToUdsRelay", _FakeRelay)
    monkeypatch.setattr(suv, "build_sandbox_exec_command", _boom_se)
    monkeypatch.setattr(suv, "_build_unisolated_command", _boom_none)

    run = RunSpec(
        run_id="r1",
        inputs=[],
        input_dir=tmp_path / "in",
        output_dir=tmp_path / "out",
        scratch_dir=tmp_path / "scratch",
        broker_socket_path=tmp_path / "broker.sock",
    )
    with pytest.raises(RuntimeError, match="boom-se"):
        SandboxExecDriver().prepare_command(
            entrypoint=("python", "-c", "pass"),
            code_dir=tmp_path,
            run=run,
            events_dir=tmp_path,
            eff_tools_bin=None,
            tok_file=None,
            execution_id="exec-1",
            needs_relay=True,
            relay_idle_timeout=60.0,
            venv_dir=None,
            extra_env=None,
            probe_result=SandboxProbeResult(ok=True, binary="/usr/bin/sandbox-exec"),
        )
    assert len(closed) == 1

    with pytest.raises(RuntimeError, match="boom-none"):
        UnisolatedSandboxDriver().prepare_command(
            entrypoint=("python", "-c", "pass"),
            code_dir=tmp_path,
            run=run,
            events_dir=tmp_path,
            eff_tools_bin=None,
            tok_file=None,
            execution_id="exec-1",
            needs_relay=True,
            relay_idle_timeout=60.0,
            venv_dir=None,
            extra_env=None,
            probe_result=SandboxProbeResult(ok=True),
        )
    assert len(closed) == 2
