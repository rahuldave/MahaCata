"""Single-container Docker runtime and ``LocalDockerOrchestrator`` over ``provrun-worker-v1``.

Runs ``code+pkg://`` packages inside hardened OCI containers with read-only
root filesystems, dropped capabilities, non-root users, and ``--network=none``
by default. Enforces immutable ``image@sha256:...`` digest pins and source
attestation (``mounted_source``, ``cosign``, or ``slsa``) in ``strict`` mode.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import math
import os
import re
import secrets
import shutil
import stat
import subprocess
import tempfile
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any

from provevi import ProfilePolicy, ProveviError

from .code_pkg import (
    ATTESTATION_MODES,
    CodeManifest,
    _validate_oci_image_ref,
    resolve_container_runtime,
)
from .context import evidence_mode
from .durability_store import flush_journal_outbox
from .errors import EXIT_CODE_PAUSED, ExecutionFencedError, ProvrunError, RunPausedSignal, RunSettingError
from .journal import JournalBackend, LocalFileJournalBackend
from .image_resolver import (
    AttestationRequest,
    ImageResolver,
    ResolvedImageContext,
    _docker_inspect_json,
    _effective_registry_host,
    _resolve_registry_username,
    _safe_registry_config,
    _sanitized_host_env,
    _verify_resolved_image_matches_runtime,
    ephemeral_docker_config,
    extract_credentials_from_lease,
    extract_slsa_commit_matches,
    map_ref_to_mirror,
    resolve_registry_host,
    verify_attestation,
)
from .mcp_cli import RELAY_EXEC_BIN_NAME, stage_tools_bin
from .orchestrator import (
    _NEVER_FORWARD_ENV_KEYS,
    _QUEUED_RECONCILE_GRACE_SECONDS,
    _UNFENCED_STOP,
    PARKED_EXECUTION_STATUSES,
    TERMINAL_EXECUTION_STATUSES,
    ExecutionHandle,
    ExecutionOutcome,
    ExecutionPlan,
    ExecutionStore,
    Orchestrator,
    SqliteExecutionStore,
    _append_cancelled_event_idempotent,
    _epoch_fence_kwargs,
    _extract_run_ids,
    _handle_runner_parked_outcome,
    _is_current_attempt_epoch,
    _parked_epoch_moved,
    _reconcile_execution_with_lease,
    _record_park_journal_and_event,
    _safe_event_log_path,
    _safe_get_lease,
    _utc_now,
    default_executions_db,
)
from .sandbox_uv import (
    _BLOCKED_EXTRA_ENV,
    _DEFAULT_RELAY_IDLE_TIMEOUT,
    WorkerRunResult,
    _paths_overlap,
    _pythonpath_entries,
    _validate_relay_idle_timeout,
    _validate_sandbox_mount_target,
    build_worker_base_env,
)
from .secrets import SecretLease, SecretsManager, default_secrets_manager
from .worker_protocol import (
    TraceImporter,
    WorkerRequest,
    collect_worker_output,
    verify_host_pause_exit,
    write_worker_request,
    write_worker_resume_files,
)

if TYPE_CHECKING:
    from provcat import Catalog

    from .context import RunContext
    from .spec import RunSpec

_logger = logging.getLogger(__name__)

__all__ = [
    "DOCKER_LABEL_EXECUTION_ID",
    "DOCKER_LABEL_MANAGED",
    "DOCKER_LABEL_ROLE",
    "DOCKER_LABEL_RUN_ID",
    "DOCKER_NETWORK_MODES",
    "DockerProbeResult",
    "LocalDockerOrchestrator",
    "build_docker_run_command",
    "build_docker_sidecar_command",
    "extract_image_digest",
    "probe_docker",
    "run_container_worker",
    "verify_container_attestation",
]

DOCKER_LABEL_EXECUTION_ID = "com.mahacata.execution_id"
DOCKER_LABEL_RUN_ID = "com.mahacata.run_id"
DOCKER_LABEL_MANAGED = "com.mahacata.managed"
DOCKER_LABEL_ROLE = "com.mahacata.role"
DOCKER_ROLE_WORKER = "worker"
DOCKER_ROLE_SIDECAR = "sidecar"
DOCKER_SIDECAR_ALIAS = "broker"
DOCKER_SIDECAR_PORT = 8080
DOCKER_NETWORK_MODES: tuple[str, ...] = ("none", "internal", "host")

_IMAGE_DIGEST_RE = re.compile(r"@(sha256:[0-9a-f]{64})\Z")
_SHA256_IMAGE_ID_RE = re.compile(r"^sha256:[0-9a-f]{64}\Z")
_UID_GID_RE = re.compile(r"^([0-9]+):([0-9]+)\Z")
_CONTAINER_NAME_SAFE_RE = re.compile(r"[^A-Za-z0-9_.-]+")
_CONTAINER_NAME_VALID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}\Z")
_LABEL_ID_VALID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}\Z")
_MEMORY_LIMIT_RE = re.compile(r"^[0-9]+(?:\.[0-9]+)?[bBkKmMgG]?\Z")
_CPU_LIMIT_RE = re.compile(r"^[0-9]+(?:\.[0-9]+)?\Z")
_RESERVED_CONTAINER_ENV = (
    frozenset(_BLOCKED_EXTRA_ENV)
    | frozenset(_NEVER_FORWARD_ENV_KEYS)
    | frozenset(
        {
            "PATH",
            "PYTHONPATH",
            "PYTHONHOME",
            "PROVRUN_SKILLS_DIR",
            "PROVRUN_PAGED_DIR",
            "PROVRUN_CONTEXT_PACKS_DIR",
            "PROVRUN_WORKSPACE_DIR",
            "PROVRUN_TOOLS_DIR",
            "PROVRUN_TOOLS_BIN_DIR",
        }
    )
)
_NETWORK_ORDER: dict[str, int] = {"none": 0, "internal": 1, "host": 2}
_DEFAULT_CONTAINER_TIMEOUT = 120.0
_DEFAULT_PIDS_LIMIT = 256
_SIDECAR_STARTUP_TIMEOUT_SECONDS = 15.0
_SIDECAR_RUN_TIMEOUT_SECONDS = 30.0
_UNKNOWN_ORPHAN_SWEEP_AGE_SECONDS = max(60.0, _SIDECAR_RUN_TIMEOUT_SECONDS + _SIDECAR_STARTUP_TIMEOUT_SECONDS)


@dataclass(frozen=True)
class DockerProbeResult:
    """Result of probing the local Docker daemon."""

    ok: bool  # True when the Docker CLI and daemon respond to docker info
    binary: str | None = None  # Resolved path to the docker binary if found
    version: str | None = None  # Docker daemon server version when reachable
    error: str | None = None  # Failure reason when ok is False
    remediation: str | None = None  # Actionable steps for the operator


_extract_slsa_commit_matches = extract_slsa_commit_matches


def extract_image_digest(
    image: str,  # OCI image reference (for example ghcr.io/acme/worker@sha256:...)
) -> str | None:  # Digest string shaped sha256:<64 hex>, or None if unpinned or invalid
    """Extract the trailing ``sha256:<64 hex>`` digest from a validated OCI image reference."""
    try:
        clean = _validate_oci_image_ref(image, field_name="container image")
    except RunSettingError:
        return None
    match = _IMAGE_DIGEST_RE.search(clean)
    return match.group(1) if match else None


def _validate_container_user(user: str, *, mode: str) -> str:
    """Validate non-root ``uid:gid`` format for container execution."""
    clean = user.strip()
    match = _UID_GID_RE.fullmatch(clean)
    if not match:
        raise RunSettingError(
            f"container user must use numeric 'uid:gid' format (for example '1000:1000'), got {user!r}"
        )
    uid = int(match.group(1))
    gid = int(match.group(2))
    if mode == "strict" and (uid == 0 or gid == 0):
        raise RunSettingError(f"strict mode forbids running container as root user {clean!r}")
    return clean


def _validate_network_mode(network_mode: str, *, profile: ProfilePolicy | None = None) -> str:
    """Validate container network mode against allowed modes and ProfilePolicy."""
    clean = network_mode.strip().lower()
    if clean not in DOCKER_NETWORK_MODES:
        raise RunSettingError(f"container network_mode must be one of {DOCKER_NETWORK_MODES}, got {network_mode!r}")
    if profile is not None and profile.network_mode in _NETWORK_ORDER:
        if _NETWORK_ORDER[clean] > _NETWORK_ORDER[profile.network_mode]:
            raise RunSettingError(
                f"profile policy forbids network_mode {clean!r}; maximum allowed is {profile.network_mode!r}"
            )
    return clean


def _read_regular_file_nofollow(path: Path, *, max_bytes: int = 2 * 1024 * 1024) -> bytes | None:
    """Read a regular non-symlink file safely via O_NOFOLLOW|O_NONBLOCK, returning None if absent/invalid."""
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    try:
        fd = os.open(str(path), flags)
    except OSError:
        return None
    f_obj = None
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode) or st.st_size > max_bytes:
            return None
        f_obj = os.fdopen(fd, "rb")
        chunk = f_obj.read(max_bytes + 1)
        if len(chunk) > max_bytes:
            return None
        return chunk
    except OSError:
        return None
    finally:
        if f_obj is not None:
            f_obj.close()
        else:
            with contextlib.suppress(OSError):
                os.close(fd)


def _validate_cli_token(value: str, *, pattern: re.Pattern[str], label: str) -> str:
    """Validate a Docker CLI identifier or limit token against flag injection."""
    clean = value.strip()
    if not clean or not pattern.fullmatch(clean):
        raise RunSettingError(f"invalid container {label} {value!r}")
    return clean


def _validate_safe_option(value: str, *, label: str) -> str:
    """Reject leading dashes, NUL bytes, or newlines on CLI option values."""
    clean = value.strip()
    if not clean or clean.startswith("-") or any(ch in clean for ch in ("\x00", "\n", "\r")):
        raise RunSettingError(f"invalid {label} {value!r}")
    return clean


def _validate_mount_path(
    path: Path,
    *,
    label: str,
    reject_symlink: bool = True,
    must_be_dir: bool = False,
) -> Path:
    """Validate and resolve a host bind-mount path, rejecting mount-syntax delimiters, symlinks, and wrong types."""
    if reject_symlink and path.is_symlink():
        raise RunSettingError(f"container {label} path must not be a symlink: {path}")
    resolved = path.resolve()
    if must_be_dir and resolved.exists() and not resolved.is_dir():
        raise RunSettingError(f"container {label} path must be a directory: {path}")
    raw = str(resolved)
    if any(ch in raw for ch in (":", ",", "\x00", "\n", "\r")):
        raise RunSettingError(f"container {label} path {raw!r} contains disallowed bind-mount characters")
    return resolved


def _safe_container_name(execution_id: str | None, run_id: str) -> str:
    """Build a deterministic, Docker-valid container name for one worker launch."""
    base = execution_id or run_id or uuid.uuid4().hex[:8]
    cleaned = _CONTAINER_NAME_SAFE_RE.sub("-", base).strip(".-") or "worker"
    suffix = uuid.uuid4().hex[:6]
    return f"mahacata-{cleaned[:40]}-{suffix}"


def probe_docker(
    *,
    docker_bin: str | None = None,  # Optional explicit path to the docker CLI binary
) -> DockerProbeResult:  # Probe result with daemon version or remediation guidance
    """Check whether the local Docker CLI and daemon are accessible."""
    binary = docker_bin or shutil.which("docker")
    if not binary:
        return DockerProbeResult(
            ok=False,
            binary=None,
            error="docker binary not found on PATH",
            remediation="Install Docker (or OrbStack/Colima on macOS) and ensure `docker info` succeeds.",
        )
    try:
        proc = subprocess.run(
            [binary, "info", "--format", "{{.ServerVersion}}"],
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        return DockerProbeResult(
            ok=False,
            binary=binary,
            error=str(exc),
            remediation="Verify Docker CLI permissions and daemon status.",
        )
    if proc.returncode != 0:
        err = (proc.stderr or proc.stdout or f"docker info exited with code {proc.returncode}").strip()
        return DockerProbeResult(
            ok=False,
            binary=binary,
            error=err,
            remediation=(
                "Start the Docker daemon and ensure your user can access /var/run/docker.sock "
                "(for example `sudo usermod -aG docker $USER` and start a new login shell)."
            ),
        )
    return DockerProbeResult(ok=True, binary=binary, version=proc.stdout.strip() or None)


def verify_container_attestation(
    manifest: CodeManifest,  # Validated CodeManifest declaring runtime.container
    *,
    mode: str = "lenient",  # Evidence mode: "strict" enforces digest pin and verified source correspondence
    code_dir: Path | None = None,  # Verified local code snapshot directory for mounted_source attestation
    dirty: bool = False,  # Whether code_dir is an uncommitted working tree
    attestation_verifier: Callable[[CodeManifest], bool] | None = None,  # Optional custom cosign/slsa verifier hook
    cosign_bin: str | None = None,  # Optional explicit path to the cosign binary
    cosign_key: str | None = None,  # Optional public key path or URI for cosign --key verification
    certificate_identity: str | None = None,  # Optional OIDC certificate identity for keyless cosign verification
    certificate_identity_regexp: str | None = None,  # Optional OIDC identity regexp for keyless cosign verification
    certificate_oidc_issuer: str | None = None,  # Optional OIDC issuer URL for keyless cosign verification
    env: Mapping[str, str] | None = None,  # Optional explicit subprocess environment (for ephemeral DOCKER_CONFIG)
    resolved_image_ref: str | None = None,  # Optional resolved OCI ref when manifest.container.image is image://
    attestation_override: str | None = None,  # Optional resolved effective attestation kind from image.yaml
) -> str:  # Verified image digest string (sha256:<64 hex>) or empty string in lenient untagged mode
    """Verify container image digest pinning and source-correspondence attestation."""
    if manifest.container is None:
        raise RunSettingError(f"code package {manifest.name!r} has no runtime.container section")
    raw_img = resolved_image_ref if resolved_image_ref is not None else manifest.container.image
    clean_img = _validate_oci_image_ref(raw_img, field_name="runtime.container.image")
    if clean_img.startswith("image://"):
        raise RunSettingError(
            f"container image {clean_img!r} must be resolved from the catalog before attestation verification"
        )
    digest = extract_image_digest(clean_img)
    if mode == "strict":
        if dirty:
            raise RunSettingError("dirty local code (--code-dir) is forbidden in strict mode")
        if digest is None:
            raise RunSettingError(
                f"strict mode requires a SHA-256 digest-pinned container image (@sha256:...); got {clean_img!r}"
            )
        att = attestation_override if attestation_override is not None else (manifest.container.attestation or "none")
        verify_attestation(
            AttestationRequest(
                kind=att,
                image_ref=clean_img,
                code_dir=code_dir,
                package_name=manifest.name,
                cosign_bin=cosign_bin,
                cosign_key=cosign_key,
                certificate_identity=certificate_identity,
                certificate_identity_regexp=certificate_identity_regexp,
                certificate_oidc_issuer=certificate_oidc_issuer,
                expected_source_commit=manifest.source.commit,
                env=env,
                custom_verifier=(
                    (lambda _ref: bool(attestation_verifier(manifest))) if attestation_verifier is not None else None
                ),
                failure_noun="attestation",
            )
        )
    return digest or ""


def _create_internal_network(docker_bin: str, execution_id: str) -> str:
    """Create a dedicated ephemeral ``--internal`` Docker bridge network for one execution."""
    clean_exec_id = _validate_cli_token(execution_id, pattern=_LABEL_ID_VALID_RE, label="execution_id")
    net_name = f"mahacata-net-{uuid.uuid4().hex[:12]}"
    proc = subprocess.run(
        [
            docker_bin,
            "network",
            "create",
            "--driver",
            "bridge",
            "--internal",
            "--label",
            f"{DOCKER_LABEL_MANAGED}=true",
            "--label",
            f"{DOCKER_LABEL_EXECUTION_ID}={clean_exec_id}",
            net_name,
        ],
        capture_output=True,
        text=True,
        timeout=15,
        check=False,
    )
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout or f"exit {proc.returncode}").strip()
        raise ProvrunError(f"failed to create --internal docker network: {detail}")
    return net_name


def _remove_internal_network(docker_bin: str, net_name: str) -> None:
    """Remove an ephemeral ``--internal`` Docker bridge network cleanly."""
    try:
        subprocess.run(
            [docker_bin, "network", "rm", net_name],
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):  # pragma: no cover - defensive cleanup
        pass


def _safe_sidecar_name(execution_id: str, run_id: str) -> str:
    """Build a valid Docker sidecar container name scoped to an execution and run."""
    eid_part = _CONTAINER_NAME_SAFE_RE.sub("-", execution_id).strip("-")[:28] or "exec"
    rid_part = _CONTAINER_NAME_SAFE_RE.sub("-", run_id).strip("-")[:16] or "run"
    return f"mahacata-sidecar-{eid_part}-{rid_part}-{uuid.uuid4().hex[:6]}"


def build_docker_sidecar_command(
    *,
    image: str,  # OCI image reference with Python 3 for the stdlib relay sidecar
    container_name: str,  # Unique sidecar container name
    execution_id: str,  # Execution ID attached as com.mahacata.execution_id label
    run_id: str,  # Provevi run ID attached as com.mahacata.run_id label
    internal_network_name: str,  # Per-execution --internal Docker bridge network name
    broker_socket_path: Path,  # Host Broker Gateway Unix socket mounted into the sidecar only
    tools_bin_dir: Path | None = None,  # Host read-only /tools/bin directory containing provrun-relay-exec
    tools_dir: Path | None = None,  # Optional host read-only /tools root (supersedes tools_bin_dir)
    agent_tools_dir: str = "/tools",  # Sidecar mount target for tools_dir
    agent_tools_bin: str = "/tools/bin",  # Sidecar mount target for tools_bin_dir
    agent_broker_socket: str = "/run/mahacata/broker.sock",  # Sidecar mount target for broker_socket_path
    user: str | None = None,  # Sidecar uid:gid matching host socket owner (defaults to host uid:gid)
    idle_timeout: float = _DEFAULT_RELAY_IDLE_TIMEOUT,  # Relay idle timeout in seconds
    pull_policy: str | None = None,  # Optional Docker --pull policy ("always", "missing", or "never")
    docker_bin: str = "docker",  # Path to the docker binary
) -> list[str]:  # Complete detached docker run argv for the proxy sidecar container
    """Construct a hardened detached ``docker run`` command for the per-execution broker proxy sidecar."""
    clean_img = _validate_oci_image_ref(image, field_name="sidecar image")
    if clean_img.startswith("image://"):
        raise RunSettingError(
            f"sidecar image {clean_img!r} must be resolved before calling build_docker_sidecar_command"
        )
    clean_pull: str | None = None
    if pull_policy is not None:
        clean_pull = pull_policy.strip().lower()
        if clean_pull not in ("always", "missing", "never"):
            raise RunSettingError(f"pull_policy must be 'always', 'missing', or 'never', got {pull_policy!r}")
    clean_name = _validate_cli_token(container_name, pattern=_CONTAINER_NAME_VALID_RE, label="name")
    clean_exec_id = _validate_cli_token(execution_id, pattern=_LABEL_ID_VALID_RE, label="execution_id")
    clean_run_id = _validate_cli_token(run_id, pattern=_LABEL_ID_VALID_RE, label="run_id")
    docker_net = _validate_cli_token(
        internal_network_name, pattern=_CONTAINER_NAME_VALID_RE, label="internal_network_name"
    )
    eff_user = _validate_container_user(
        user if user is not None else f"{os.getuid()}:{os.getgid()}",
        mode="lenient",
    )
    eff_idle = _validate_relay_idle_timeout(idle_timeout)
    if tools_dir is not None:
        host_tools_mount = _validate_mount_path(tools_dir, label="tools_dir", reject_symlink=True, must_be_dir=True)
        relay_host = host_tools_mount / "bin" / RELAY_EXEC_BIN_NAME
        if relay_host.is_symlink() or not relay_host.is_file():
            raise ProvrunError(f"tools_dir must contain regular executable bin/{RELAY_EXEC_BIN_NAME}: {tools_dir}")
        clean_tools_mount = _validate_sandbox_mount_target(
            agent_tools_dir, label="agent_tools_dir", allow_internal=frozenset({"/tools"})
        )
        relay_bin = f"{clean_tools_mount.rstrip('/')}/bin/{RELAY_EXEC_BIN_NAME}"
    elif tools_bin_dir is not None:
        host_tools_mount = _validate_mount_path(
            tools_bin_dir, label="tools_bin_dir", reject_symlink=True, must_be_dir=True
        )
        relay_host = host_tools_mount / RELAY_EXEC_BIN_NAME
        if relay_host.is_symlink() or not relay_host.is_file():
            raise ProvrunError(f"tools_bin_dir must contain regular executable {RELAY_EXEC_BIN_NAME}: {tools_bin_dir}")
        clean_tools_mount = _validate_sandbox_mount_target(
            agent_tools_bin, label="agent_tools_bin", allow_internal=frozenset({"/tools/bin"})
        )
        relay_bin = f"{clean_tools_mount.rstrip('/')}/{RELAY_EXEC_BIN_NAME}"
    else:
        raise ProvrunError("build_docker_sidecar_command requires tools_dir or tools_bin_dir")
    host_broker_sock = _validate_mount_path(broker_socket_path, label="broker_socket_path", reject_symlink=True)
    clean_broker_sock = _validate_sandbox_mount_target(
        agent_broker_socket, label="agent_broker_socket", allow_internal=frozenset({"/run/mahacata/broker.sock"})
    )
    if _paths_overlap(clean_tools_mount, clean_broker_sock):
        raise ProvrunError(
            f"tools mount ({clean_tools_mount!r}) and agent_broker_socket ({clean_broker_sock!r}) must not overlap"
        )
    return [
        docker_bin,
        "run",
        "-d",
        "--rm",
        *(["--pull", clean_pull] if clean_pull is not None else []),
        "--name",
        clean_name,
        "--label",
        f"{DOCKER_LABEL_MANAGED}=true",
        "--label",
        f"{DOCKER_LABEL_EXECUTION_ID}={clean_exec_id}",
        "--label",
        f"{DOCKER_LABEL_RUN_ID}={clean_run_id}",
        "--label",
        f"{DOCKER_LABEL_ROLE}={DOCKER_ROLE_SIDECAR}",
        "--read-only",
        "--cap-drop=ALL",
        "--security-opt=no-new-privileges:true",
        "--pids-limit=64",
        "--memory=128m",
        "--user",
        eff_user,
        "--network",
        docker_net,
        "--network-alias",
        DOCKER_SIDECAR_ALIAS,
        "--tmpfs",
        "/tmp:rw,noexec,nosuid,size=32m",
        "-v",
        f"{host_tools_mount}:{clean_tools_mount}:ro",
        "-v",
        f"{host_broker_sock}:{clean_broker_sock}:rw",
        "-e",
        "PYTHONUNBUFFERED=1",
        "-e",
        "PYTHONDONTWRITEBYTECODE=1",
        "--entrypoint",
        relay_bin,
        clean_img,
        "--sidecar-listen",
        f"0.0.0.0:{DOCKER_SIDECAR_PORT}",
        "--socket",
        clean_broker_sock,
        "--idle-timeout",
        str(eff_idle),
    ]


def _start_and_wait_sidecar(
    docker_bin: str,
    argv: list[str],
    sidecar_name: str,
    *,
    timeout: float = _SIDECAR_STARTUP_TIMEOUT_SECONDS,
) -> None:
    """Start the proxy sidecar container and wait until it logs READY on stdout."""
    try:
        proc = subprocess.run(argv, capture_output=True, text=True, timeout=_SIDECAR_RUN_TIMEOUT_SECONDS, check=False)
        if proc.returncode != 0:
            detail = (proc.stderr or proc.stdout or f"exit {proc.returncode}").strip()
            raise ProvrunError(f"failed to start Docker broker proxy sidecar {sidecar_name}: {detail}")
        deadline = time.monotonic() + max(0.5, float(timeout))
        last_logs = ""
        while time.monotonic() < deadline:
            logs = subprocess.run(
                [docker_bin, "logs", sidecar_name],
                capture_output=True,
                text=True,
                timeout=5,
                check=False,
            )
            stdout_text = logs.stdout or ""
            combined = f"{stdout_text}\n{logs.stderr or ''}"
            last_logs = combined.strip()
            if any(line.startswith("READY ") for line in stdout_text.splitlines()):
                return
            insp = subprocess.run(
                [docker_bin, "inspect", "--format", "{{.State.Running}}", sidecar_name],
                capture_output=True,
                text=True,
                timeout=5,
                check=False,
            )
            if insp.returncode != 0 or insp.stdout.strip().lower() != "true":
                raise ProvrunError(
                    f"Docker broker proxy sidecar {sidecar_name} exited before becoming ready: {last_logs or 'no logs'}"
                )
            time.sleep(0.05)
        raise ProvrunError(
            f"Docker broker proxy sidecar {sidecar_name} timed out waiting for READY after {timeout}s: "
            f"{last_logs or 'no logs'}"
        )
    except BaseException:
        _force_remove_container(docker_bin, sidecar_name)
        raise


def build_docker_run_command(
    *,
    image: str,  # OCI image reference
    entrypoint: tuple[str, ...],  # Worker command argv executed inside the container
    container_name: str,  # Unique container name for cancellation and tracking
    execution_id: str,  # Orchestration execution ID attached as com.mahacata.execution_id label
    run_id: str,  # Provevi run ID attached as com.mahacata.run_id label
    input_dir: Path,  # Host staged /input directory mounted read-only at /input
    output_dir: Path,  # Host /output directory mounted read-write at /output
    scratch_dir: Path,  # Host /scratch directory mounted read-write at /scratch
    events_file: Path | None = None,  # Optional host pre-created events.ndjson bind-mounted at /run/provrun-events
    turns_dir: Path | None = None,  # Optional host read-only turns directory bind-mounted at /run/provrun-turns
    detached: bool = False,  # When True, start a detached persistent container (-d without --rm)
    code_dir: Path | None = None,  # Optional host verified code directory mounted read-only at /code
    skills_dir: Path | None = None,  # Optional host staged /skills directory mounted read-only at /skills
    paged_dir: Path | None = None,  # Optional host sibling /paged directory mounted read-only at /paged
    context_packs_dir: Path | None = None,  # Optional host staged /context/packs directory mounted read-only
    workspace_dir: Path | None = None,  # Optional host mutable /workspace directory mounted read-write
    tools_dir: Path | None = None,  # Optional host read-only /tools root (supersedes tools_bin_dir)
    agent_tools_dir: str = "/tools",  # Container mount target for tools_dir
    tools_bin_dir: Path | None = None,  # Optional host read-only /tools/bin helper directory
    agent_tools_bin: str = "/tools/bin",  # Container mount target for tools_bin_dir
    broker_socket_path: Path | None = None,  # Host Broker Gateway UDS bound at /run/mahacata/broker.sock
    agent_broker_socket: str = "/run/mahacata/broker.sock",  # Container mount target for broker_socket_path
    broker_url: str | None = None,  # Optional Broker Gateway HTTP URL exposed via PROVRUN_BROKER_URL
    broker_token_file: Path | None = None,  # Optional host token file mounted :ro at /run/mahacata/broker.token
    wrap_with_relay_exec: bool = False,  # When True, wrap entrypoint with /tools/bin/provrun-relay-exec
    relay_env_only: bool = False,  # When True, pass --env-only so provrun-relay-exec never opens a TCP listener
    container_path: str | None = None,  # Optional base PATH preserved when prepending agent_tools_bin
    network_mode: str = "none",  # Container network mode (none, internal, host)
    internal_network_name: str | None = None,  # Verified --internal Docker network name when network_mode="internal"
    user: str = "1000:1000",  # Non-root uid:gid passed to --user
    mode: str = "lenient",  # Evidence mode controlling non-root enforcement
    memory_limit: str | None = None,  # Optional Docker --memory cap (for example "1g")
    cpu_limit: str | None = None,  # Optional Docker --cpus cap (for example "2")
    pids_limit: int = _DEFAULT_PIDS_LIMIT,  # Maximum PIDs inside the container
    extra_env: Mapping[str, str] | None = None,  # Optional non-secret environment variables
    pull_policy: str | None = None,  # Optional Docker --pull policy ("always", "missing", or "never")
    docker_bin: str = "docker",  # Path to the docker binary
) -> list[str]:  # Complete docker run argv ready for subprocess execution
    """Construct a hardened ``docker run`` command enforcing read-only rootfs and dropped capabilities."""
    clean_img = _validate_oci_image_ref(image, field_name="container image")
    if clean_img.startswith("image://"):
        raise RunSettingError(f"container image {clean_img!r} must be resolved before calling build_docker_run_command")
    clean_pull: str | None = None
    if pull_policy is not None:
        clean_pull = pull_policy.strip().lower()
        if clean_pull not in ("always", "missing", "never"):
            raise RunSettingError(f"pull_policy must be 'always', 'missing', or 'never', got {pull_policy!r}")
    if not entrypoint:
        raise RunSettingError("container entrypoint must be non-empty")
    ep0 = _validate_safe_option(entrypoint[0], label="container entrypoint[0]")
    clean_name = _validate_cli_token(container_name, pattern=_CONTAINER_NAME_VALID_RE, label="name")
    clean_exec_id = _validate_cli_token(execution_id, pattern=_LABEL_ID_VALID_RE, label="execution_id")
    clean_run_id = _validate_cli_token(run_id, pattern=_LABEL_ID_VALID_RE, label="run_id")
    clean_user = _validate_container_user(user, mode=mode)
    clean_net = _validate_network_mode(network_mode)

    if clean_net == "internal":
        if not internal_network_name:
            raise RunSettingError(
                "network_mode='internal' requires a verified --internal Docker bridge network name; "
                "pass internal_network_name or use network_mode='none'"
            )
        docker_net = _validate_cli_token(
            internal_network_name, pattern=_CONTAINER_NAME_VALID_RE, label="internal_network_name"
        )
    else:
        docker_net = clean_net

    host_events: Path | None = None
    if events_file is not None:
        if events_file.is_symlink():
            raise RunSettingError(f"container events_file must not be a symlink: {events_file}")
        if events_file.exists() and not events_file.is_file():
            raise RunSettingError(f"container events_file must be a regular file: {events_file}")
        if not events_file.exists():
            events_file.parent.mkdir(parents=True, exist_ok=True)
            events_file.touch()
        host_events = _validate_mount_path(events_file, label="events_file", reject_symlink=True)

    host_in = _validate_mount_path(input_dir, label="input_dir", must_be_dir=True)
    host_out = _validate_mount_path(output_dir, label="output_dir", must_be_dir=True)
    host_scratch = _validate_mount_path(scratch_dir, label="scratch_dir", must_be_dir=True)
    host_turns = (
        _validate_mount_path(turns_dir, label="turns_dir", reject_symlink=True, must_be_dir=True)
        if turns_dir is not None
        else None
    )
    host_skills = (
        _validate_mount_path(skills_dir, label="skills_dir", must_be_dir=True) if skills_dir is not None else None
    )
    host_paged = _validate_mount_path(paged_dir, label="paged_dir", must_be_dir=True) if paged_dir is not None else None
    host_packs = (
        _validate_mount_path(context_packs_dir, label="context_packs_dir", must_be_dir=True)
        if context_packs_dir is not None
        else None
    )
    host_workspace = (
        _validate_mount_path(workspace_dir, label="workspace_dir", must_be_dir=True)
        if workspace_dir is not None
        else None
    )
    host_tools_dir = (
        _validate_mount_path(tools_dir, label="tools_dir", reject_symlink=True, must_be_dir=True)
        if tools_dir is not None
        else None
    )
    host_tools_bin = (
        _validate_mount_path(tools_bin_dir, label="tools_bin_dir", reject_symlink=True, must_be_dir=True)
        if (host_tools_dir is None and tools_bin_dir is not None)
        else None
    )
    host_broker_sock = (
        _validate_mount_path(broker_socket_path, label="broker_socket_path", reject_symlink=True)
        if broker_socket_path is not None
        else None
    )
    host_broker_tok: Path | None = None
    if broker_token_file is not None:
        host_broker_tok = _validate_mount_path(broker_token_file, label="broker_token_file", reject_symlink=True)
        if not host_broker_tok.is_file():
            raise RunSettingError(f"container broker_token_file must be a regular file: {broker_token_file}")
    if wrap_with_relay_exec:
        relay_parent = (host_tools_dir / "bin") if host_tools_dir is not None else host_tools_bin
        if relay_parent is None:
            raise ProvrunError("wrap_with_relay_exec requires tools_bin_dir or tools_dir containing provrun-relay-exec")
        relay_host = relay_parent / RELAY_EXEC_BIN_NAME
        if relay_host.is_symlink() or not relay_host.is_file():
            raise ProvrunError(f"wrap_with_relay_exec requires regular {RELAY_EXEC_BIN_NAME} in {relay_parent}")
    host_code = _validate_mount_path(code_dir, label="code_dir", must_be_dir=True) if code_dir is not None else None

    cmd: list[str] = [
        docker_bin,
        "run",
        "-d" if detached else "--rm",
        *(["--pull", clean_pull] if clean_pull is not None else []),
        "--name",
        clean_name,
        "--label",
        f"{DOCKER_LABEL_MANAGED}=true",
        "--label",
        f"{DOCKER_LABEL_EXECUTION_ID}={clean_exec_id}",
        "--label",
        f"{DOCKER_LABEL_RUN_ID}={clean_run_id}",
        "--label",
        f"{DOCKER_LABEL_ROLE}={DOCKER_ROLE_WORKER}",
        "--read-only",
        "--cap-drop=ALL",
        "--security-opt=no-new-privileges:true",
        f"--pids-limit={max(16, int(pids_limit))}",
        "--user",
        clean_user,
        "--network",
        docker_net,
        "--tmpfs",
        "/tmp:rw,noexec,nosuid,size=64m" if detached else "/tmp:rw,noexec,nosuid,size=256m",
    ]
    if host_events is not None:
        cmd.extend(["--tmpfs", "/run/provrun-events:rw,noexec,nosuid,size=16m"])
    if host_broker_tok is not None:
        cmd.extend(["--tmpfs", "/run/mahacata:rw,noexec,nosuid,size=4m"])
    if memory_limit is not None:
        clean_mem = _validate_cli_token(str(memory_limit), pattern=_MEMORY_LIMIT_RE, label="memory_limit")
        cmd.extend(["--memory", clean_mem])
    if cpu_limit is not None:
        clean_cpu = _validate_cli_token(str(cpu_limit), pattern=_CPU_LIMIT_RE, label="cpu_limit")
        if float(clean_cpu) <= 0:
            raise RunSettingError(f"invalid container cpu_limit {cpu_limit!r}")
        cmd.extend(["--cpus", clean_cpu])

    cmd.extend(["-v", f"{host_in}:/input:ro"])
    if host_paged is not None:
        cmd.extend(["-v", f"{host_paged}:/paged:ro"])
    if host_skills is not None:
        cmd.extend(["-v", f"{host_skills}:/skills:ro"])
    if host_packs is not None:
        cmd.extend(["-v", f"{host_packs}:/context/packs:ro"])
    clean_tools_dir = _validate_sandbox_mount_target(
        agent_tools_dir, label="agent_tools_dir", allow_internal=frozenset({"/tools"})
    )
    clean_tools_bin = _validate_sandbox_mount_target(
        agent_tools_bin, label="agent_tools_bin", allow_internal=frozenset({"/tools/bin"})
    )
    clean_broker_sock = _validate_sandbox_mount_target(
        agent_broker_socket, label="agent_broker_socket", allow_internal=frozenset({"/run/mahacata/broker.sock"})
    )
    eff_tools_mount = (
        clean_tools_dir if host_tools_dir is not None else (clean_tools_bin if host_tools_bin is not None else None)
    )
    eff_agent_tools_bin = (
        f"{clean_tools_dir.rstrip('/')}/bin"
        if host_tools_dir is not None
        else (clean_tools_bin if host_tools_bin is not None else None)
    )
    eff_agent_tools_py = f"{clean_tools_dir.rstrip('/')}/py" if host_tools_dir is not None else None
    if (
        eff_tools_mount is not None
        and host_broker_sock is not None
        and _paths_overlap(eff_tools_mount, clean_broker_sock)
    ):
        raise ProvrunError(
            f"tools mount ({eff_tools_mount!r}) and agent_broker_socket ({clean_broker_sock!r}) must not overlap"
        )
    if host_broker_tok is not None and host_broker_sock is not None:
        if _paths_overlap(clean_broker_sock, "/run/mahacata/broker.token"):
            raise ProvrunError("agent_broker_socket must not collide with /run/mahacata/broker.token")
    if host_tools_dir is not None:
        cmd.extend(["-v", f"{host_tools_dir}:{clean_tools_dir}:ro"])
    elif host_tools_bin is not None:
        cmd.extend(["-v", f"{host_tools_bin}:{clean_tools_bin}:ro"])
    if host_code is not None:
        cmd.extend(["-v", f"{host_code}:/code:ro"])
    if host_workspace is not None:
        cmd.extend(["-v", f"{host_workspace}:/workspace:rw"])
    cmd.extend(["-v", f"{host_out}:/output:rw"])
    cmd.extend(["-v", f"{host_scratch}:/scratch:rw"])
    if host_events is not None:
        cmd.extend(["-v", f"{host_events}:/run/provrun-events/events.ndjson:rw"])
    if host_turns is not None:
        cmd.extend(["-v", f"{host_turns}:/run/provrun-turns:ro"])
    if host_broker_sock is not None:
        cmd.extend(["-v", f"{host_broker_sock}:{clean_broker_sock}:rw"])
    if host_broker_tok is not None:
        cmd.extend(["-v", f"{host_broker_tok}:/run/mahacata/broker.token:ro"])
    workdir_target = "/code" if host_code is not None else ("/workspace" if host_workspace is not None else "/scratch")
    cmd.extend(["--workdir", workdir_target])

    path_env: str | None = None
    if eff_agent_tools_bin is not None:
        if container_path is not None and any(ch in container_path for ch in ("\r", "\n", "\x00")):
            raise RunSettingError("container_path must not contain control characters (CR, LF, or NUL)")
        base_path = container_path or "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
        parts = [p for p in base_path.split(":") if p]
        if eff_agent_tools_bin not in parts:
            parts.insert(0, eff_agent_tools_bin)
        path_env = ":".join(parts)
    py_entries: list[str] = []
    if host_code is not None:
        py_entries.append(_pythonpath_entries("/code", host_code))
    if eff_agent_tools_py is not None:
        py_entries.append(eff_agent_tools_py)
    eff_pythonpath = ":".join(p for p in py_entries if p) or None
    env_vars = build_worker_base_env(
        home="/scratch",
        tmpdir="/tmp",
        input_dir="/input",
        output_dir="/output",
        scratch_dir="/scratch",
        request_path="/input/_request.json" if host_events is not None else None,
        events_out="/run/provrun-events/events.ndjson" if host_events is not None else None,
        path_env=path_env,
        pythonpath=eff_pythonpath,
        skills_dir="/skills" if host_skills is not None else None,
        paged_dir="/paged" if host_paged is not None else None,
        context_packs_dir="/context/packs" if host_packs is not None else None,
        workspace_dir="/workspace" if host_workspace is not None else None,
        tools_dir=clean_tools_dir if host_tools_dir is not None else None,
        tools_bin_dir=eff_agent_tools_bin,
        broker_socket=clean_broker_sock if host_broker_sock is not None else None,
        broker_url=broker_url,
        broker_token_file="/run/mahacata/broker.token" if host_broker_tok is not None else None,
        execution_id=clean_exec_id,
        extra_env=extra_env,
        reserved_keys=_RESERVED_CONTAINER_ENV,
        invalid_key_exc=RunSettingError,
        invalid_key_label="invalid container extra_env key",
    )
    for k, v in sorted(env_vars.items()):
        cmd.extend(["-e", f"{k}={v}"])

    if wrap_with_relay_exec:
        assert eff_agent_tools_bin is not None
        relay_bin = f"{eff_agent_tools_bin.rstrip('/')}/{RELAY_EXEC_BIN_NAME}"
        relay_flags = ["--env-only"] if relay_env_only else []
        cmd.extend(["--entrypoint", relay_bin, clean_img, *relay_flags, "--", ep0, *entrypoint[1:]])
    else:
        cmd.extend(["--entrypoint", ep0, clean_img, *entrypoint[1:]])
    return cmd


def _force_remove_container(docker_bin: str, container_name: str) -> None:
    """Stop and remove a running container cleanly on timeout, abort, or cancellation."""
    try:
        subprocess.run(
            [docker_bin, "rm", "-f", container_name],
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):  # pragma: no cover - defensive docker cleanup
        pass


def _chmod_tree_no_symlinks(
    root: Path,
    *,
    dir_mode: int,
    file_mode: int,
    exec_file_mode: int | None = None,
) -> None:
    """Recursively chmod directories and plain files under root without following symlinks."""
    try:
        root_st = os.lstat(root)
    except OSError:
        return
    if stat.S_ISLNK(root_st.st_mode) or not stat.S_ISDIR(root_st.st_mode):
        return
    with contextlib.suppress(OSError):
        root.chmod(dir_mode)
    for cur_dir, dirnames, filenames in os.walk(root, followlinks=False):
        cur_path = Path(cur_dir)
        kept_dirs: list[str] = []
        for dname in dirnames:
            dpath = cur_path / dname
            try:
                dst = os.lstat(dpath)
            except OSError:
                continue
            if not stat.S_ISLNK(dst.st_mode) and stat.S_ISDIR(dst.st_mode):
                kept_dirs.append(dname)
                with contextlib.suppress(OSError):
                    dpath.chmod(dir_mode)
        dirnames[:] = kept_dirs
        for fname in filenames:
            fpath = cur_path / fname
            try:
                fst = os.lstat(fpath)
            except OSError:
                continue
            if not stat.S_ISLNK(fst.st_mode) and stat.S_ISREG(fst.st_mode):
                target_mode = exec_file_mode if (exec_file_mode is not None and (fst.st_mode & 0o111)) else file_mode
                with contextlib.suppress(OSError):
                    fpath.chmod(target_mode)


async def run_container_worker(
    ctx: RunContext,  # Active RunContext receiving imported provrun-worker-v1 events
    run: RunSpec,  # Staged RunSpec with input_dir, output_dir, scratch_dir, and optional skills_dir
    request: WorkerRequest,  # WorkerRequest serialized to /input/_request.json
    *,
    manifest: CodeManifest,  # Validated CodeManifest declaring runtime.container
    code_dir: Path | None = None,  # Optional verified source directory mounted read-only at /code
    mode: str = "lenient",  # Effective evidence mode ("lenient" or "strict")
    dirty: bool = False,  # Whether code_dir is an unpinned local working tree
    profile: ProfilePolicy | None = None,  # Optional compiled ProfilePolicy enforced before launch
    network_mode: str = "none",  # Container network policy (none, internal, host)
    timeout: float = _DEFAULT_CONTAINER_TIMEOUT,  # Maximum container runtime in seconds
    execution_id: str | None = None,  # Optional orchestration execution ID for container labels
    on_event: Callable[[dict[str, Any]], None] | None = None,  # Optional live worker event callback
    docker_bin: str | None = None,  # Optional explicit path to the docker CLI binary
    attestation_verifier: Callable[[CodeManifest], bool] | None = None,  # Optional custom cosign/slsa verifier
    cosign_key: str | None = None,  # Optional public key path or URI for cosign --key verification
    certificate_identity: str | None = None,  # Optional OIDC certificate identity for keyless cosign verification
    certificate_oidc_issuer: str | None = None,  # Optional OIDC issuer URL for keyless cosign verification
    resolved_image: ResolvedImageContext | None = None,  # Optional host-verified image context (--pull=never)
    catalog: Catalog | None = None,  # Optional provcat Catalog for resolving image:// manifests
    secrets_manager: SecretsManager | None = None,  # Optional SecretsManager for host-side image pull auth
    env_name: str | None = None,  # Optional lifecycle environment override (defaults to ctx.env, else "dev")
    sidecar_image: str | None = None,  # Optional OCI image for the broker proxy sidecar (defaults to worker image)
    relay_idle_timeout: float = _DEFAULT_RELAY_IDLE_TIMEOUT,  # Idle timeout (s) for the broker proxy sidecar
    execution_store: ExecutionStore | None = None,  # Optional ExecutionStore verifying exit-75 pauses
    attempt_id: str | None = None,  # Optional active attempt ID verified on exit-75 pauses
    fencing_epoch: int | None = None,  # Optional active fencing epoch verified on exit-75 pauses
    checkpoint: Mapping[str, Any] | None = None,  # Optional checkpoint object staged to /input/_checkpoint.json
    wait_response: Mapping[str, Any] | None = None,  # Optional resolved wait staged to /input/_wait_response.json
) -> WorkerRunResult:  # Validated output summary, parsed JSON, usage, and imported event count
    """Run one ``provrun-worker-v1`` process inside a hardened single OCI container."""
    if manifest.container is None:
        raise RunSettingError(f"code package {manifest.name!r} has no runtime.container section")
    clean_mode = mode.strip().lower()
    eff_env = env_name or getattr(ctx, "env", None) or "dev"
    clean_net = _validate_network_mode(network_mode, profile=profile)
    if clean_mode == "strict" and clean_net != "none" and profile is None:
        raise RunSettingError("strict mode requires a governance profile allowing network_mode != 'none'")
    eff_relay_idle = _validate_relay_idle_timeout(relay_idle_timeout)

    eff_resolved = resolved_image
    eff_img_manifest: Any = None
    pull_policy: str | None = None
    eff_user: str
    eff_att: str
    eff_run_image: str

    if eff_resolved is not None:
        eff_user = _validate_container_user(eff_resolved.user, mode=clean_mode)
        eff_att = eff_resolved.attestation_kind
        eff_run_image = eff_resolved.image_resolved_ref or eff_resolved.image_id
        pull_policy = "never"
        eff_ct_check = (
            resolve_container_runtime(manifest, catalog=catalog, mode=clean_mode)
            if (catalog is not None or not manifest.container.image.startswith("image://"))
            else None
        )
        if eff_ct_check is not None:
            eff_img_manifest = eff_ct_check.image_manifest
        img_policy_uri, img_origin, img_src_kind, img_mirrors = _verify_resolved_image_matches_runtime(
            eff_resolved,
            eff_ct_check,
            image_ref_or_uri=manifest.container.image,
            catalog=catalog,
            org=getattr(ctx, "org", None),
            env=eff_env,
            mode=clean_mode,
            expected_user=manifest.container.user,
            expected_attestation=manifest.container.attestation,
        )
        reg_ref = eff_run_image if img_src_kind == "registry" else None
        if profile is not None:
            try:
                if manifest.container.image.strip().startswith("image://") or img_policy_uri is not None:
                    profile.check_uri_scheme("image")
                profile.check_code_pkg(
                    manifest.pinned_uri or manifest.uri or None,
                    dirty=dirty,
                    runtime="single_container",
                    image=reg_ref,
                )
                profile.check_image(
                    img_policy_uri,
                    raw_ref=None if img_policy_uri else eff_run_image,
                    origin=img_origin,
                    source_kind=img_src_kind,
                    resolved_ref=reg_ref,
                    mirrors=img_mirrors,
                    mode=clean_mode,
                )
            except ProveviError as exc:
                raise RunSettingError(str(exc)) from exc
        mount_code_dir = code_dir if (eff_att == "mounted_source" or dirty) else None
        if clean_mode == "strict":
            if dirty:
                raise RunSettingError("dirty local code (--code-dir) is forbidden in strict mode")
            if eff_att == "mounted_source" and (mount_code_dir is None or not Path(mount_code_dir).is_dir()):
                raise RunSettingError(
                    f"container attestation 'mounted_source' requires a verified source snapshot for {manifest.name!r}"
                )
    else:
        eff_rt = resolve_container_runtime(manifest, catalog=catalog, mode=clean_mode)
        eff_user = eff_rt.user
        eff_att = eff_rt.attestation
        eff_run_image = eff_rt.resolved_ref
        src_kind = eff_rt.image_manifest.source.kind if eff_rt.image_manifest is not None else "registry"
        reg_ref = eff_rt.resolved_ref if src_kind == "registry" else None
        img_policy_uri = (
            (eff_rt.image_manifest.pinned_uri or eff_rt.image_manifest.uri)
            if eff_rt.image_manifest is not None
            else None
        )
        mapped_mirrors: tuple[str, ...] = ()
        if eff_rt.image_manifest is not None and src_kind == "registry":
            r_host = _effective_registry_host(eff_rt.image_manifest.source)
            r_cfg = _safe_registry_config(catalog, r_host, tenant=getattr(ctx, "org", None))
            mapped_mirrors = tuple(
                dict.fromkeys(
                    [
                        *(
                            map_ref_to_mirror(eff_rt.image_manifest.source.ref, m, digest=eff_rt.image_manifest.digest)
                            for m in eff_rt.image_manifest.source.mirrors
                        ),
                        *(
                            map_ref_to_mirror(
                                eff_rt.image_manifest.source.ref, str(m).strip(), digest=eff_rt.image_manifest.digest
                            )
                            for m in (r_cfg.get("mirrors") or ())
                            if isinstance(m, str) and m.strip()
                        ),
                    ]
                )
            )
        if profile is not None:
            try:
                if manifest.container.image.strip().startswith("image://") or img_policy_uri is not None:
                    profile.check_uri_scheme("image")
                profile.check_code_pkg(
                    manifest.pinned_uri or manifest.uri or None,
                    dirty=dirty,
                    runtime="single_container",
                    image=reg_ref,
                )
                profile.check_image(
                    img_policy_uri,
                    raw_ref=None if eff_rt.image_manifest is not None else eff_rt.resolved_ref,
                    origin=eff_rt.image_manifest.origin if eff_rt.image_manifest is not None else None,
                    source_kind=src_kind,
                    resolved_ref=reg_ref,
                    mirrors=mapped_mirrors,
                    mode=clean_mode,
                )
            except ProveviError as exc:
                raise RunSettingError(str(exc)) from exc
        mount_code_dir = code_dir if (eff_att == "mounted_source" or dirty) else None
        if eff_rt.image_manifest is not None:
            if catalog is None:
                raise RunSettingError(f"catalog is required to resolve container image {manifest.container.image!r}")
            eff_sm = secrets_manager if secrets_manager is not None else ctx.broker.secrets_manager
            img_grant, img_manifest, img_lease = ctx.broker.authorize_container_image(
                ctx,
                manifest.container.image,
                catalog=catalog,
                env=eff_env,
                code_uri=manifest.pinned_uri or manifest.uri or None,
                mode=clean_mode,
                secrets_manager=eff_sm,
            )
            eff_img_manifest = img_manifest
            try:
                ctx.broker.record(ctx, img_grant, purpose="container_image")
                custom_v = (
                    (lambda _ref: bool(attestation_verifier(manifest))) if attestation_verifier is not None else None
                )
                eff_resolved = await asyncio.to_thread(
                    ImageResolver(
                        docker_bin=docker_bin,
                        cosign_key=cosign_key,
                        attestation_verifier=custom_v,
                    ).ensure_image,
                    img_grant,
                    img_manifest,
                    img_lease,
                    catalog=catalog,
                    env=eff_env,
                    secrets_manager=eff_sm,
                    policy=profile,
                    mode=clean_mode,
                    expected_source_commit=manifest.source.commit,
                    effective_user=eff_user,
                    effective_attestation=eff_att,
                    tenant=getattr(ctx, "org", None),
                )
            finally:
                if img_lease is not None and eff_sm is not None:
                    eff_sm.revoke(img_lease)
            eff_run_image = eff_resolved.image_resolved_ref or eff_resolved.image_id
            pull_policy = "never"
            if clean_mode == "strict":
                if dirty:
                    raise RunSettingError("dirty local code (--code-dir) is forbidden in strict mode")
                if eff_att == "mounted_source" and (mount_code_dir is None or not Path(mount_code_dir).is_dir()):
                    raise RunSettingError(
                        "container attestation 'mounted_source' requires a verified source snapshot for "
                        f"{manifest.name!r}"
                    )
        else:
            ambient_ok = True if profile is None else profile.ambient_credentials_allowed
            if not ambient_ok:
                eff_sm = secrets_manager if secrets_manager is not None else ctx.broker.secrets_manager
                img_grant, _, img_lease = ctx.broker.authorize_container_image(
                    ctx,
                    eff_run_image,
                    catalog=catalog,
                    env=eff_env,
                    code_uri=manifest.pinned_uri or manifest.uri or None,
                    mode=clean_mode,
                    secrets_manager=eff_sm,
                )
                try:
                    ctx.broker.record(ctx, img_grant, purpose="container_image")
                    reg_host = resolve_registry_host(eff_run_image)
                    reg_cfg = _safe_registry_config(catalog, reg_host, tenant=getattr(ctx, "org", None))
                    default_user = _resolve_registry_username(reg_cfg, eff_sm) if img_lease is not None else None
                    att_creds = (
                        extract_credentials_from_lease(img_lease, default_username=default_user, registry_host=reg_host)
                        if img_lease is not None
                        else None
                    )
                    with ephemeral_docker_config(
                        registry_host=reg_host if att_creds else None,
                        credentials=att_creds,
                        secrets_manager=eff_sm,
                        lease_id=img_lease.lease_id if img_lease is not None else None,
                    ) as iso_cfg:
                        iso_env = _sanitized_host_env(iso_cfg, ambient_credentials_allowed=False)
                        verify_container_attestation(
                            manifest,
                            mode=clean_mode,
                            code_dir=mount_code_dir,
                            dirty=dirty,
                            attestation_verifier=attestation_verifier,
                            cosign_key=cosign_key,
                            certificate_identity=certificate_identity,
                            certificate_oidc_issuer=certificate_oidc_issuer,
                            env=iso_env,
                            resolved_image_ref=eff_run_image,
                            attestation_override=eff_att,
                        )
                    eff_resolved = await asyncio.to_thread(
                        ImageResolver(docker_bin=docker_bin).ensure_image,
                        img_grant,
                        None,
                        img_lease,
                        catalog=catalog,
                        env=eff_env,
                        secrets_manager=eff_sm,
                        policy=profile,
                        mode=clean_mode,
                        raw_image_ref=eff_run_image,
                        effective_user=eff_user,
                        effective_attestation=eff_att,
                        tenant=getattr(ctx, "org", None),
                    )
                finally:
                    if img_lease is not None and eff_sm is not None:
                        eff_sm.revoke(img_lease)
                eff_run_image = eff_resolved.image_resolved_ref or eff_resolved.image_id
                pull_policy = "never"
            else:
                from .image_resolver import _check_raw_oci_http_policy

                _check_raw_oci_http_policy(
                    catalog, eff_run_image, tenant=getattr(ctx, "org", None), env=eff_env, mode=clean_mode
                )
                verify_container_attestation(
                    manifest,
                    mode=clean_mode,
                    code_dir=mount_code_dir,
                    dirty=dirty,
                    attestation_verifier=attestation_verifier,
                    cosign_key=cosign_key,
                    certificate_identity=certificate_identity,
                    certificate_oidc_issuer=certificate_oidc_issuer,
                    resolved_image_ref=eff_run_image,
                    attestation_override=eff_att,
                )

    probe = await asyncio.to_thread(probe_docker, docker_bin=docker_bin)
    if not probe.ok or not probe.binary:
        raise ProvrunError(f"docker preflight failed: {probe.error}. {probe.remediation}")

    if eff_resolved is not None:
        if not _SHA256_IMAGE_ID_RE.fullmatch(eff_resolved.image_id or ""):
            raise ProvrunError(
                f"resolved container image {eff_run_image!r} has invalid image_id {eff_resolved.image_id!r}"
            )
        local_info = await asyncio.to_thread(_docker_inspect_json, probe.binary, eff_run_image)
        if local_info is None and eff_run_image != eff_resolved.image_id:
            local_info = await asyncio.to_thread(_docker_inspect_json, probe.binary, eff_resolved.image_id)
            if local_info is not None:
                eff_run_image = eff_resolved.image_id
        if local_info is None:
            raise ProvrunError(
                f"pre-resolved container image {eff_run_image!r} ({eff_resolved.image_id}) is absent from local Docker"
            )
        actual_id = str(local_info.get("Id") or "").strip()
        if actual_id != eff_resolved.image_id:
            raise ProvrunError(
                f"local Docker image ID mismatch for {eff_run_image!r}: expected {eff_resolved.image_id!r}, "
                f"got {actual_id!r}"
            )

    if getattr(run, "runtime_inventory", None) is None:
        from .runtime_inventory import (
            build_runtime_inventory,
            code_pkg_inventory_section,
            collect_docker_inventory_facts,
            image_inventory_section,
        )

        direct_img_id: str | None = None
        if eff_resolved is not None and _SHA256_IMAGE_ID_RE.fullmatch(eff_resolved.image_id or ""):
            direct_img_id = eff_resolved.image_id
        else:
            direct_info = await asyncio.to_thread(_docker_inspect_json, probe.binary, eff_run_image)
            if isinstance(direct_info, dict):
                cand_id = str(direct_info.get("Id") or "").strip()
                if _SHA256_IMAGE_ID_RE.fullmatch(cand_id):
                    direct_img_id = cand_id
        if direct_img_id is not None or clean_mode == "lenient":
            if direct_img_id is not None:
                inv_facts = await asyncio.to_thread(
                    collect_docker_inventory_facts,
                    direct_img_id,
                    user=eff_user,
                    mode=clean_mode,
                    docker_bin=probe.binary,
                )
            else:
                inv_facts = {
                    "os": "linux",
                    "arch": "",
                    "interpreters": {},
                    "packages": [],
                    "path_executables": [],
                }
            direct_tools_manifest: dict[str, Any] | None = None
            run_tools_dir = getattr(run, "tools_dir", None)
            if run_tools_dir is not None:
                m_bytes = _read_regular_file_nofollow(run_tools_dir / "manifest.sha256.json")
                if m_bytes is not None:
                    import hashlib as _hashlib
                    import json as _json

                    m_sha = _hashlib.sha256(m_bytes).hexdigest()
                    idx_bytes = _read_regular_file_nofollow(run_tools_dir / "index.json")
                    srvs: list[str] = []
                    if idx_bytes is not None:
                        with contextlib.suppress(ValueError, UnicodeDecodeError):
                            idx_doc = _json.loads(idx_bytes.decode("utf-8"))
                            srvs = sorted(
                                {
                                    str(s.get("server") or "").strip()
                                    for s in (idx_doc.get("servers") or [])
                                    if isinstance(s, dict) and str(s.get("server") or "").strip()
                                }
                            )
                    wrappers_list: list[str] = []
                    with contextlib.suppress(ValueError, UnicodeDecodeError):
                        m_doc = _json.loads(m_bytes.decode("utf-8"))
                        if isinstance(m_doc, dict):
                            wrappers_list = sorted(
                                k[4:]
                                for k in m_doc
                                if isinstance(k, str) and k.startswith("bin/") and k.count("/") == 2
                            )
                    direct_tools_manifest = {"sha256": m_sha, "servers": srvs, "wrappers": wrappers_list}
            eff_uri = (
                (eff_resolved.image_pinned_uri or eff_resolved.image_uri or eff_resolved.image_resolved_ref)
                if eff_resolved is not None
                else eff_run_image
            )
            eff_dig = (
                (eff_resolved.image_digest or None) if eff_resolved is not None else extract_image_digest(eff_run_image)
            )
            inv_dict, inv_sha = build_runtime_inventory(
                runtime_kind="docker",
                facts=inv_facts,
                image=image_inventory_section(
                    uri=eff_uri,
                    digest=eff_dig,
                    image_id=direct_img_id,
                    image_manifest=eff_img_manifest,
                ),
                code_pkg=code_pkg_inventory_section(manifest),
                tools_manifest=direct_tools_manifest,
            )
            run.runtime_inventory = inv_dict
            run.runtime_inventory_sha256 = inv_sha
            if not getattr(run, "_sandbox_started_emitted", False) and hasattr(ctx, "recorder"):
                sb_data: dict[str, Any] = {
                    "runtime": "docker",
                    "container_image": eff_run_image,
                    "image_id": direct_img_id,
                    "runtime_inventory_sha256": inv_sha,
                }
                if eff_resolved is not None and hasattr(eff_resolved, "sandbox_started_fields"):
                    sb_data.update(eff_resolved.sandbox_started_fields())
                ctx.recorder.emit(
                    "sandbox_started",
                    "run_container_worker",
                    refs=[ctx.run_uri],
                    data=sb_data,
                    payload=inv_dict,
                )
                run._sandbox_started_emitted = True

    events_dir = ctx.folder / "worker_events"
    if events_dir.is_symlink():
        raise ProvrunError(f"worker events directory must not be a symlink: {events_dir}")
    events_dir.mkdir(parents=True, exist_ok=True)
    events_dir.chmod(0o700)
    events_path = events_dir / "events.ndjson"
    if events_path.is_symlink():
        raise ProvrunError(f"worker events path must not be a symlink: {events_path}")
    if events_path.exists() and not events_path.is_file():
        raise ProvrunError(f"worker events path must be a regular file: {events_path}")
    events_path.write_bytes(b"")
    run.output_dir.mkdir(parents=True, exist_ok=True)
    run.scratch_dir.mkdir(parents=True, exist_ok=True)

    req_path = await asyncio.to_thread(write_worker_request, run.input_dir, request)
    if checkpoint is not None or wait_response is not None:
        await asyncio.to_thread(
            write_worker_resume_files,
            run.input_dir,
            checkpoint=checkpoint,
            wait_response=wait_response,
        )

    # Keep input_dir frozen read-only (0o555/0o444) and isolate host worker_events at 0o700.
    # When container UID differs from host UID (for example 1000:1000 on a UID-1001 CI runner),
    # temporarily apply sticky 0o1777 on output/scratch and 0o666 on the 0o700-guarded events file.
    uid_differs = eff_user.strip() != f"{os.getuid()}:{os.getgid()}"
    events_path.chmod(0o666 if uid_differs else 0o600)
    if uid_differs:
        with contextlib.suppress(OSError):
            req_path.chmod(0o444)
        run.output_dir.chmod(0o1777)
        run.scratch_dir.chmod(0o1777)
        if run.workspace_dir is not None and run.workspace_dir.exists() and not run.workspace_dir.is_symlink():
            _chmod_tree_no_symlinks(run.workspace_dir, dir_mode=0o777, file_mode=0o666, exec_file_mode=0o777)

    eff_exec_id = execution_id or request.execution_id or run.execution_id or f"run-{ctx.run_id}"
    container_name = _safe_container_name(eff_exec_id, ctx.run_id)
    sidecar_name = _safe_sidecar_name(eff_exec_id, ctx.run_id)
    needs_sidecar = bool(run.broker_socket_path is not None and not run.broker_url and clean_net != "host")
    eff_net = "internal" if needs_sidecar else clean_net
    internal_net: str | None = None
    sidecar_started = False
    broker_tok_tmp: tempfile.TemporaryDirectory[str] | None = None
    tok_file: Path | None = None
    tools_tmp_dir: tempfile.TemporaryDirectory[str] | None = None
    try:
        eff_tools_dir = run.tools_dir
        eff_tools_bin = None if eff_tools_dir is not None else run.tools_bin_dir
        if (needs_sidecar or run.broker_token) and eff_tools_dir is None and eff_tools_bin is None:
            tools_tmp_dir = tempfile.TemporaryDirectory(prefix="mahacata-tools-")
            eff_tools_bin = stage_tools_bin(Path(tools_tmp_dir.name) / "tools_bin")

        if run.broker_token:
            broker_tok_tmp = tempfile.TemporaryDirectory(prefix="mahacata-tok-")
            os.chmod(broker_tok_tmp.name, 0o700)
            tok_file = Path(broker_tok_tmp.name) / f"broker-{secrets.token_hex(16)}.token"
            tok_mode = 0o444 if uid_differs else 0o400
            fd = os.open(str(tok_file), os.O_WRONLY | os.O_CREAT | os.O_EXCL, tok_mode)
            try:
                tok_view = memoryview(run.broker_token.encode("utf-8"))
                written = 0
                while written < len(tok_view):
                    n = os.write(fd, tok_view[written:])
                    if n <= 0:
                        raise OSError("short write creating broker token file")
                    written += n
            finally:
                os.close(fd)
            os.chmod(tok_file, tok_mode)

        if eff_net == "internal":
            internal_net = await asyncio.to_thread(_create_internal_network, probe.binary, eff_exec_id)

        eff_worker_url = run.broker_url
        eff_worker_sock = None if eff_worker_url else run.broker_socket_path
        if needs_sidecar:
            assert internal_net is not None
            assert run.broker_socket_path is not None
            assert eff_tools_dir is not None or eff_tools_bin is not None
            if sidecar_image is not None:
                from .image_resolver import _check_raw_oci_http_policy

                sidecar_img = _validate_oci_image_ref(sidecar_image, field_name="sidecar image")
                if sidecar_img.startswith("image://"):
                    if catalog is None:
                        raise RunSettingError(
                            f"sidecar image {sidecar_img!r} must be resolved before calling run_container_worker"
                        )
                    if profile is not None:
                        try:
                            profile.check_uri_scheme("image")
                        except ProveviError as exc:
                            raise RunSettingError(str(exc)) from exc
                    sc_sm = secrets_manager if secrets_manager is not None else ctx.broker.secrets_manager
                    sc_grant, sc_manifest, sc_lease = ctx.broker.authorize_container_image(
                        ctx,
                        sidecar_img,
                        catalog=catalog,
                        env=eff_env,
                        code_uri=manifest.pinned_uri or manifest.uri or None,
                        mode=clean_mode,
                        secrets_manager=sc_sm,
                    )
                    try:
                        if profile is not None and sc_manifest is not None:
                            sc_src_kind = sc_manifest.source.kind
                            sc_reg_ref = (
                                (sc_manifest.source.ref.split("@", 1)[0] + f"@{sc_manifest.digest}")
                                if (sc_src_kind == "registry" and sc_manifest.digest)
                                else (sc_manifest.source.ref if sc_src_kind == "registry" else None)
                            )
                            sc_mirrors: list[str] = []
                            if sc_src_kind == "registry":
                                sc_reg_host = resolve_registry_host(sc_manifest.source.ref)
                                sc_reg_cfg = _safe_registry_config(
                                    catalog, sc_reg_host, tenant=getattr(ctx, "org", None)
                                )
                                if sc_reg_cfg is not None:
                                    sc_mirrors = [
                                        m for m in (getattr(sc_reg_cfg, "mirrors", None) or ()) if isinstance(m, str)
                                    ]
                            try:
                                profile.check_image(
                                    sc_manifest.pinned_uri or sc_manifest.uri,
                                    raw_ref=None,
                                    origin=sc_manifest.origin,
                                    source_kind=sc_src_kind,
                                    resolved_ref=sc_reg_ref,
                                    mirrors=sc_mirrors,
                                    mode=clean_mode,
                                )
                            except ProveviError as exc:
                                raise RunSettingError(str(exc)) from exc
                        ctx.broker.record(ctx, sc_grant, purpose="sidecar_image")
                        sc_resolved = await asyncio.to_thread(
                            ImageResolver(
                                docker_bin=docker_bin,
                                cosign_key=cosign_key,
                                attestation_verifier=None,
                            ).ensure_image,
                            sc_grant,
                            sc_manifest,
                            sc_lease,
                            catalog=catalog,
                            env=eff_env,
                            secrets_manager=sc_sm,
                            policy=profile,
                            mode=clean_mode,
                            effective_user=sc_manifest.user if sc_manifest is not None else "1000:1000",
                            effective_attestation=(
                                sc_manifest.attestation.kind if sc_manifest is not None else "mounted_source"
                            ),
                            tenant=getattr(ctx, "org", None),
                        )
                    finally:
                        if sc_lease is not None and sc_sm is not None:
                            sc_sm.revoke(sc_lease)
                    sidecar_img = sc_resolved.image_resolved_ref or sc_resolved.image_id
                    sidecar_pull = "never"
                else:
                    if clean_mode == "strict" and extract_image_digest(sidecar_img) is None:
                        raise RunSettingError(
                            f"strict mode requires digest-pinned sidecar image (image@sha256:...), got {sidecar_img!r}"
                        )
                    _check_raw_oci_http_policy(
                        catalog,
                        sidecar_img,
                        tenant=getattr(ctx, "org", None),
                        env=eff_env,
                        mode=clean_mode,
                    )
                    if profile is not None:
                        try:
                            profile.check_image(
                                None,
                                raw_ref=sidecar_img,
                                origin="ext",
                                source_kind="registry",
                                resolved_ref=sidecar_img,
                                mode=clean_mode,
                            )
                        except ProveviError as exc:
                            raise RunSettingError(str(exc)) from exc
                    forbid_ambient_pull = clean_mode == "strict" or (
                        profile is not None and not profile.ambient_credentials_allowed
                    )
                    sidecar_pull = "never" if forbid_ambient_pull else None
            else:
                sidecar_img = eff_run_image
                sidecar_pull = pull_policy
            sidecar_argv = build_docker_sidecar_command(
                image=sidecar_img,
                container_name=sidecar_name,
                execution_id=eff_exec_id,
                run_id=ctx.run_id,
                internal_network_name=internal_net,
                broker_socket_path=run.broker_socket_path,
                tools_dir=eff_tools_dir,
                agent_tools_dir=run.agent_tools_dir,
                tools_bin_dir=eff_tools_bin,
                agent_tools_bin=run.agent_tools_bin,
                agent_broker_socket=run.agent_broker_socket,
                idle_timeout=eff_relay_idle,
                pull_policy=sidecar_pull,
                docker_bin=probe.binary,
            )
            sidecar_started = True
            await asyncio.to_thread(_start_and_wait_sidecar, probe.binary, sidecar_argv, sidecar_name)
            eff_worker_sock = None
            eff_worker_url = f"http://{DOCKER_SIDECAR_ALIAS}:{DOCKER_SIDECAR_PORT}"

        wrap_worker = bool(needs_sidecar or tok_file is not None)
        argv = build_docker_run_command(
            image=eff_run_image,
            entrypoint=manifest.container.entrypoint,
            container_name=container_name,
            execution_id=eff_exec_id,
            run_id=ctx.run_id,
            input_dir=run.input_dir,
            output_dir=run.output_dir,
            scratch_dir=run.scratch_dir,
            events_file=events_path,
            code_dir=mount_code_dir,
            skills_dir=run.skills_dir,
            paged_dir=run.paged_dir,
            context_packs_dir=run.context_packs_dir,
            workspace_dir=run.workspace_dir,
            tools_dir=eff_tools_dir,
            agent_tools_dir=run.agent_tools_dir,
            tools_bin_dir=eff_tools_bin,
            agent_tools_bin=run.agent_tools_bin,
            broker_socket_path=eff_worker_sock,
            agent_broker_socket=run.agent_broker_socket,
            broker_url=eff_worker_url,
            broker_token_file=tok_file,
            wrap_with_relay_exec=wrap_worker,
            relay_env_only=not needs_sidecar,
            network_mode=eff_net,
            internal_network_name=internal_net,
            user=eff_user,
            mode=clean_mode,
            pull_policy=pull_policy,
            docker_bin=probe.binary,
        )

        importer = TraceImporter(ctx, events_path, on_event=on_event)
        proc = await asyncio.create_subprocess_exec(
            *argv,
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        comm_task = asyncio.create_task(proc.communicate())
        loop = asyncio.get_running_loop()
        deadline = loop.time() + max(0.1, float(timeout))

        try:
            while not comm_task.done():
                importer.poll(final=False)
                remaining = deadline - loop.time()
                if remaining <= 0:
                    await asyncio.to_thread(_force_remove_container, probe.binary, container_name)
                    try:
                        proc.kill()
                    except ProcessLookupError:  # pragma: no cover - already exited
                        pass
                    await comm_task
                    raise ProvrunError(f"container worker timed out after {timeout}s")
                try:
                    await asyncio.wait_for(asyncio.shield(comm_task), timeout=min(0.05, remaining))
                except TimeoutError:
                    pass
            _, stderr_bytes = await comm_task
            if proc.returncode == EXIT_CODE_PAUSED:
                importer.poll(final=True)
                broker_sess = getattr(run, "broker_session", None)
                eff_pause_exec = (
                    broker_sess.effective_store_execution_id()
                    if broker_sess is not None and hasattr(broker_sess, "effective_store_execution_id")
                    else eff_exec_id
                )
                verified_wait = verify_host_pause_exit(
                    execution_store,
                    execution_id=eff_pause_exec,
                    attempt_id=attempt_id,
                    fencing_epoch=fencing_epoch,
                )
                if verified_wait is not None:
                    raise RunPausedSignal(
                        f"container worker paused on host-verified wait {verified_wait.wait_id}",
                        wait_id=verified_wait.wait_id,
                        reason="waiting_human",
                        pause_data={
                            "wait_id": verified_wait.wait_id,
                            "wait_key": verified_wait.wait_key,
                            "kind": verified_wait.kind,
                            "reason": "waiting_human",
                        },
                    )
                err_msg = (stderr_bytes or b"").decode("utf-8", errors="replace").strip()
                raise ProvrunError(
                    f"container worker exited with code {EXIT_CODE_PAUSED} without a host-verified active wait: "
                    f"{err_msg or 'no stderr'}"
                )
            if proc.returncode != 0:
                importer.poll(final=False)
                err_msg = (stderr_bytes or b"").decode("utf-8", errors="replace").strip()
                raise ProvrunError(f"container worker exited with code {proc.returncode}: {err_msg or 'no stderr'}")
            importer.poll(final=True)
        except BaseException:
            if not comm_task.done():
                await asyncio.to_thread(_force_remove_container, probe.binary, container_name)
                try:
                    proc.kill()
                except ProcessLookupError:  # pragma: no cover - already exited
                    pass
                try:
                    await comm_task
                except Exception:  # pragma: no cover - defensive cleanup on abort
                    pass
            raise
    finally:
        try:
            try:
                if sidecar_started:
                    with contextlib.suppress(Exception):
                        await asyncio.to_thread(_force_remove_container, probe.binary, sidecar_name)
            finally:
                if internal_net is not None:
                    with contextlib.suppress(Exception):
                        await asyncio.to_thread(_remove_internal_network, probe.binary, internal_net)
        finally:
            try:
                if broker_tok_tmp is not None:
                    with contextlib.suppress(OSError):
                        broker_tok_tmp.cleanup()
            finally:
                try:
                    if tools_tmp_dir is not None:
                        with contextlib.suppress(OSError):
                            tools_tmp_dir.cleanup()
                finally:
                    if uid_differs:
                        with contextlib.suppress(OSError):
                            run.output_dir.chmod(0o755)
                        with contextlib.suppress(OSError):
                            run.scratch_dir.chmod(0o755)
                        if (
                            run.workspace_dir is not None
                            and run.workspace_dir.exists()
                            and not run.workspace_dir.is_symlink()
                        ):
                            _chmod_tree_no_symlinks(
                                run.workspace_dir, dir_mode=0o755, file_mode=0o644, exec_file_mode=0o755
                            )
                        with contextlib.suppress(OSError):
                            events_path.chmod(0o600)

    try:
        text_val, json_val = await asyncio.to_thread(
            collect_worker_output,
            run.output_dir,
            output_schema=request.output_schema,
        )
    except PermissionError as exc:
        raise ProvrunError(
            f"cannot read container output written by user {eff_user!r}: {exc}; "
            "ensure container writes world-readable artifacts or matches the host UID:GID"
        ) from exc
    return WorkerRunResult(
        text=text_val,
        data=json_val,
        usage=dict(importer.usage),
        events_imported=importer.imported_count,
        runtime="single_container",
        exit_code=0,
    )


class LocalDockerOrchestrator(Orchestrator):
    """Local single-container OCI orchestrator backed by Docker labels and ``ExecutionStore``."""

    name = "local_docker"

    def __init__(
        self,
        store: ExecutionStore | None = None,  # Optional ExecutionStore; None opens default_executions_db()
        *,
        work_dir: str | Path | None = None,  # Folder storing NDJSON execution event logs and journal
        journal: JournalBackend | None = None,  # Optional JournalBackend; None uses LocalFileJournalBackend
        secrets_manager: SecretsManager | None = None,  # Host-side SecretsManager for credential_refs
        docker_bin: str | None = None,  # Optional explicit path to the docker CLI binary
        catalog: Catalog | None = None,  # Optional provcat Catalog for resolving image:// URIs in plans
        environ: Mapping[str, str] | None = None,  # Optional host environment mapping
        evidence_store: Any = None,  # Optional provevi EvidenceStore for Seal-on-Pause crash sealing
        runs_root: str | Path | None = None,  # Optional provevi runs_root for Seal-on-Pause crash sealing
        worker_node_id: str = "local",  # Host or node identifier recorded in provrun_worker_leases
    ) -> None:
        self.store = store if store is not None else SqliteExecutionStore(default_executions_db(environ=environ))
        base_dir = self.store.storage_dir()
        if base_dir is None:
            base_dir = default_executions_db(environ=environ).parent
        self.work_dir = Path(work_dir).expanduser().resolve() if work_dir is not None else base_dir / "executions"
        self.journal: JournalBackend = journal if journal is not None else LocalFileJournalBackend(self.work_dir)
        self.secrets_manager = (
            secrets_manager if secrets_manager is not None else default_secrets_manager(environ=environ)
        )
        self.catalog = catalog
        self._docker_bin = docker_bin
        self.evidence_store = evidence_store
        self.runs_root = Path(runs_root).expanduser().resolve() if runs_root is not None else None
        self.worker_node_id = worker_node_id
        self._tasks: dict[str, asyncio.Task[ExecutionHandle]] = {}
        self._results: dict[str, Any] = {}
        self._leases: dict[str, list[SecretLease]] = {}
        self._cancelling: set[str] = set()
        self._max_cached_entries: int = 256

    def _evict_finished(self) -> None:
        """Bound in-memory task and result caches by evicting oldest completed entries."""
        for eid in [k for k, t in list(self._tasks.items()) if t.done()]:
            if len(self._tasks) <= self._max_cached_entries:
                break
            self._tasks.pop(eid, None)
        while len(self._results) > self._max_cached_entries:
            oldest = next(iter(self._results))
            self._results.pop(oldest, None)

    @staticmethod
    def _id_of(handle_or_id: ExecutionHandle | str) -> str:
        """Extract the execution_id string from an ExecutionHandle or raw ID."""
        return handle_or_id.execution_id if isinstance(handle_or_id, ExecutionHandle) else str(handle_or_id)

    @staticmethod
    def _is_within_startup_grace(handle: ExecutionHandle, *, grace_seconds: float) -> bool:
        """Return True when a newly submitted handle is still inside the container startup grace window."""
        if grace_seconds <= 0 or not handle.started_at:
            return False
        if bool((handle.metadata or {}).get("cancel_requested")):
            return False
        try:
            started = datetime.strptime(handle.started_at, "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=timezone.utc)
        except ValueError:  # pragma: no cover - legacy timestamp format guard
            return False
        return (datetime.now(timezone.utc) - started).total_seconds() < grace_seconds

    def storage_roots(self) -> tuple[Path, ...]:  # Local storage roots owned by this orchestrator
        """Return local storage roots owned by this orchestrator for confined log reads."""
        return (self.work_dir,)

    def release_leases(
        self,
        execution_id: str,  # Execution identifier whose host SecretLeases should be revoked
    ) -> None:  # Nothing; revokes and drops tracked leases for execution_id
        """Revoke any host SecretLeases tracked for execution_id."""
        for lease in self._leases.pop(execution_id, ()):
            try:
                self.secrets_manager.revoke(lease)
            except Exception:  # pragma: no cover - defensive lease cleanup
                pass

    def _resolve_docker_bin(self) -> str:
        """Return the configured or discovered docker binary path, raising ProvrunError if absent."""
        binary = self._docker_bin or shutil.which("docker")
        if not binary:
            raise ProvrunError("docker binary not found on PATH")
        return binary

    def _validate_plan(self, plan: ExecutionPlan) -> None:
        """Validate topology, ProfilePolicy, network mode, and image digest pinning for plan."""
        if plan.runtime_config.topology != "single_container":
            raise RunSettingError(
                f"LocalDockerOrchestrator supports topology='single_container', got {plan.runtime_config.topology!r}"
            )
        clean_net = _validate_network_mode(plan.runtime_config.network_mode, profile=plan.profile)
        eff_mode = evidence_mode(
            plan.run_settings.env,
            plan.payload.get("mode") if isinstance(plan.payload.get("mode"), str) else None,
        )
        if eff_mode == "strict" and clean_net != "none" and plan.profile is None:
            raise RunSettingError("strict mode requires a governance profile allowing network_mode != 'none'")
        resolved_img_ref: str | None = plan.runtime_config.image
        resolved_img_uri: str | None = None
        resolved_img_origin: str | None = None
        resolved_img_source_kind: str = "registry"
        resolved_img_mirrors: tuple[str, ...] = ()
        if plan.runtime_config.image is not None:
            canon_plan_img = _validate_oci_image_ref(plan.runtime_config.image, field_name="runtime_config.image")
            resolved_img_ref = canon_plan_img
            has_pre_resolved = "resolved_image" in plan.payload and plan.payload.get("resolved_image") is not None
            if has_pre_resolved:
                raw_pre = plan.payload.get("resolved_image")
                if not isinstance(raw_pre, Mapping) or not raw_pre.get("image_resolved_ref"):
                    raise RunSettingError(
                        "plan.payload['resolved_image'] must be a valid ResolvedImageContext mapping "
                        "with non-empty image_resolved_ref"
                    )
                pre_ctx = ResolvedImageContext.from_dict(raw_pre)
                plan_img_manifest = None
                if canon_plan_img.startswith("image://") and self.catalog is not None:
                    from provcat import ConfigError, read_image

                    try:
                        plan_img_manifest = read_image(self.catalog, canon_plan_img, mode=eff_mode)
                    except ConfigError as exc:
                        raise RunSettingError(f"cannot resolve image {plan.runtime_config.image!r}: {exc}") from exc
                (
                    resolved_img_uri,
                    resolved_img_origin,
                    resolved_img_source_kind,
                    resolved_img_mirrors,
                ) = _verify_resolved_image_matches_runtime(
                    pre_ctx,
                    image_ref_or_uri=canon_plan_img,
                    image_manifest=plan_img_manifest,
                    catalog=self.catalog,
                    org=plan.run_settings.org,
                    env=plan.run_settings.env,
                    mode=eff_mode,
                )
                resolved_img_ref = pre_ctx.image_resolved_ref
            elif canon_plan_img.startswith("image://"):
                if self.catalog is None:
                    raise RunSettingError(
                        "LocalDockerOrchestrator requires catalog or pre-resolved 'resolved_image' in plan.payload "
                        f"to validate image URI {plan.runtime_config.image!r}"
                    )
                from provcat import ConfigError, read_image

                try:
                    img_manifest = read_image(self.catalog, canon_plan_img, mode=eff_mode)
                except ConfigError as exc:
                    raise RunSettingError(f"cannot resolve image {plan.runtime_config.image!r}: {exc}") from exc
                resolved_img_uri = img_manifest.pinned_uri or img_manifest.uri
                resolved_img_origin = img_manifest.origin
                resolved_img_source_kind = img_manifest.source.kind
                _validate_container_user(img_manifest.user, mode=eff_mode)
                if eff_mode == "strict":
                    if resolved_img_source_kind != "registry":
                        raise RunSettingError(
                            f"strict mode forbids {resolved_img_source_kind!r} image {plan.runtime_config.image!r}"
                        )
                    if not img_manifest.digest:
                        raise RunSettingError(
                            "strict mode requires a digest-pinned image (@sha256:...); "
                            f"got {plan.runtime_config.image!r}"
                        )
                    if img_manifest.attestation.kind not in ATTESTATION_MODES:
                        raise RunSettingError(
                            f"strict mode forbids container attestation kind {img_manifest.attestation.kind!r} "
                            f"for {plan.runtime_config.image!r}; allowed: {ATTESTATION_MODES}"
                        )
                if img_manifest.source.kind == "registry":
                    from .image_resolver import _check_registry_and_mirrors_http_policy

                    r_host = _effective_registry_host(img_manifest.source)
                    r_cfg = _safe_registry_config(self.catalog, r_host, tenant=plan.run_settings.org)
                    head = img_manifest.source.ref.split("@", 1)[0]
                    if "/" in head:
                        pref, last = head.rsplit("/", 1)
                        base_no_tag = f"{pref}/{last.rsplit(':', 1)[0]}" if ":" in last else head
                    else:
                        base_no_tag = head.split(":", 1)[0]
                    resolved_img_ref = (
                        f"{base_no_tag}@{img_manifest.digest}" if img_manifest.digest else img_manifest.source.ref
                    )
                    resolved_img_mirrors = tuple(
                        dict.fromkeys(
                            [
                                *(
                                    map_ref_to_mirror(img_manifest.source.ref, m, digest=img_manifest.digest)
                                    for m in img_manifest.source.mirrors
                                ),
                                *(
                                    map_ref_to_mirror(
                                        img_manifest.source.ref, str(m).strip(), digest=img_manifest.digest
                                    )
                                    for m in (r_cfg.get("mirrors") or ())
                                    if isinstance(m, str) and m.strip()
                                ),
                            ]
                        )
                    )
                    _check_registry_and_mirrors_http_policy(
                        self.catalog,
                        r_host,
                        resolved_img_mirrors,
                        tenant=plan.run_settings.org,
                        env=plan.run_settings.env,
                        mode=eff_mode,
                    )
                else:
                    resolved_img_ref = img_manifest.image_id or img_manifest.source.ref
            else:
                from .image_resolver import _check_raw_oci_http_policy

                if eff_mode == "strict" and extract_image_digest(canon_plan_img) is None:
                    raise RunSettingError(
                        f"strict mode requires a digest-pinned image (@sha256:...); got {plan.runtime_config.image!r}"
                    )
                _check_raw_oci_http_policy(
                    self.catalog, canon_plan_img, tenant=plan.run_settings.org, env=plan.run_settings.env, mode=eff_mode
                )
        elif "resolved_image" in plan.payload and plan.payload.get("resolved_image") is not None:
            raw_pre = plan.payload.get("resolved_image")
            if not isinstance(raw_pre, Mapping) or not raw_pre.get("image_resolved_ref"):
                raise RunSettingError(
                    "plan.payload['resolved_image'] must be a valid ResolvedImageContext mapping "
                    "with non-empty image_resolved_ref"
                )
            pre_ctx = ResolvedImageContext.from_dict(raw_pre)
            plan_img_manifest = None
            pre_ref_or_uri = pre_ctx.image_pinned_uri or pre_ctx.image_uri or pre_ctx.image_resolved_ref
            if pre_ref_or_uri.startswith("image://") and self.catalog is not None:
                from provcat import ConfigError, read_image

                try:
                    plan_img_manifest = read_image(self.catalog, pre_ref_or_uri, mode=eff_mode)
                except ConfigError as exc:
                    raise RunSettingError(f"cannot resolve image {pre_ref_or_uri!r}: {exc}") from exc
            (
                resolved_img_uri,
                resolved_img_origin,
                resolved_img_source_kind,
                resolved_img_mirrors,
            ) = _verify_resolved_image_matches_runtime(
                pre_ctx,
                image_ref_or_uri=pre_ref_or_uri,
                image_manifest=plan_img_manifest,
                catalog=self.catalog,
                org=plan.run_settings.org,
                env=plan.run_settings.env,
                mode=eff_mode,
            )
            resolved_img_ref = pre_ctx.image_resolved_ref
        if plan.profile is not None:
            if plan.profile.allowed_image_registries and not plan.runtime_config.image:
                raise RunSettingError(
                    "profile policy restricts allowed_image_registries and requires an explicit runtime_config.image"
                )
            reg_ref_for_pol = resolved_img_ref if resolved_img_source_kind == "registry" else None
            try:
                plan.profile.check_runtime(
                    topology="single_container",
                    network_mode=clean_net,
                    read_only_rootfs=True,
                    privileged=False,
                    node_count=max(1, len(plan.nodes)),
                )
                plan.profile.check_code_pkg(
                    runtime="single_container",
                    image=reg_ref_for_pol,
                )
                if plan.runtime_config.image is not None or resolved_img_ref is not None:
                    if (
                        plan.runtime_config.image is not None
                        and plan.runtime_config.image.strip().startswith("image://")
                    ) or resolved_img_uri is not None:
                        plan.profile.check_uri_scheme("image")
                    plan.profile.check_image(
                        resolved_img_uri,
                        raw_ref=None if resolved_img_uri else resolved_img_ref,
                        origin=resolved_img_origin,
                        source_kind=resolved_img_source_kind,
                        resolved_ref=reg_ref_for_pol,
                        mirrors=resolved_img_mirrors,
                        mode=eff_mode,
                    )
            except ProveviError as exc:
                raise RunSettingError(str(exc)) from exc

    async def submit(
        self,
        plan: ExecutionPlan,  # Declarative execution plan targeting single_container topology
        *,
        callable_fn: Callable[[], Awaitable[Any]] | None = None,  # Coroutine executing the container run
    ) -> ExecutionHandle:  # Persistent ExecutionHandle tracked in ExecutionStore
        """Validate plan, record an execution handle, and launch the container execution task."""
        self._validate_plan(plan)
        if callable_fn is None:
            raise RunSettingError("LocalDockerOrchestrator.submit() requires callable_fn for single_container runs")

        leases: list[SecretLease] = []
        try:
            for ref in plan.runtime_config.credential_refs:
                leases.append(self.secrets_manager.resolve(ref))
            if leases:
                self._leases[plan.execution_id] = leases

            self.work_dir.mkdir(parents=True, exist_ok=True)
            event_log = self.work_dir / f"{plan.execution_id}.events.jsonl"
            now = _utc_now()
            container_ref = f"docker:mahacata-{_CONTAINER_NAME_SAFE_RE.sub('-', plan.execution_id)[:40]}"
            handle = ExecutionHandle(
                execution_id=plan.execution_id,
                kind=plan.kind,
                orchestrator_name=self.name,
                topology="single_container",
                status="running",
                external_ref=container_ref,
                requested_by=plan.requested_by or plan.run_settings.actor,
                event_log_path=str(event_log),
                started_at=now,
                metadata={
                    "org": plan.run_settings.org,
                    "domain": plan.run_settings.domain,
                    "env": plan.run_settings.env,
                    "image": plan.runtime_config.image,
                    "network_mode": plan.runtime_config.network_mode,
                },
            )
            self.store.upsert(handle)
            attempt_lease, supports_leases = _safe_get_lease(self.store, plan.execution_id)
            if supports_leases and attempt_lease is None:
                attempt_lease = self.store.acquire_lease(
                    plan.execution_id,
                    attempt_id=f"att-1-{uuid.uuid4().hex[:8]}",
                    worker_node_id=self.worker_node_id,
                )
            attempt_epoch = attempt_lease.fencing_epoch if attempt_lease is not None else None
            self.store.append_event(
                event_log,
                {
                    "type": "execution_started",
                    "execution_id": plan.execution_id,
                    "topology": "single_container",
                    "ts": now,
                },
            )
        except BaseException:
            if plan.execution_id in self._leases:
                self.release_leases(plan.execution_id)
            else:
                for lease in leases:
                    try:
                        self.secrets_manager.revoke(lease)
                    except Exception:  # pragma: no cover - defensive cleanup
                        pass
            raise

        epoch_kw = _epoch_fence_kwargs(
            self.store,
            plan.execution_id,
            attempt_epoch,
            supports_leases=supports_leases,
        )

        async def _runner() -> ExecutionHandle:
            """Execute `callable_fn`, persist terminal or parked status, and release leases."""
            try:
                res = await callable_fn()
            except asyncio.CancelledError:
                fin = _utc_now()
                updated, transitioned = self.store.transition_status(
                    plan.execution_id,
                    "cancelled",
                    finished_at=fin,
                    error="cancelled",
                    **epoch_kw,
                )
                if transitioned:
                    self.store.append_event(
                        event_log,
                        {"type": "execution_cancelled", "execution_id": plan.execution_id, "ts": fin},
                    )
                return updated or handle
            except Exception as exc:
                if plan.execution_id in self._cancelling:
                    fin = _utc_now()
                    updated, transitioned = self.store.transition_status(
                        plan.execution_id,
                        "cancelled",
                        finished_at=fin,
                        error="cancelled",
                        **epoch_kw,
                    )
                    if transitioned:
                        self.store.append_event(
                            event_log,
                            {"type": "execution_cancelled", "execution_id": plan.execution_id, "ts": fin},
                        )
                    return updated or handle
                fin = _utc_now()
                err_text = f"{type(exc).__name__}: {exc}"
                updated, transitioned = self.store.transition_status(
                    plan.execution_id,
                    "failed",
                    finished_at=fin,
                    error=err_text,
                    **epoch_kw,
                )
                if transitioned:
                    self.store.append_event(
                        event_log,
                        {"type": "execution_failed", "execution_id": plan.execution_id, "error": err_text, "ts": fin},
                    )
                return updated or handle
            else:
                fin = _utc_now()
                run_ids = _extract_run_ids(res)
                res_json = (
                    res.to_dict() if hasattr(res, "to_dict") else (res if isinstance(res, (dict, list)) else None)
                )
                if plan.execution_id in self._cancelling:
                    updated, transitioned = self.store.transition_status(
                        plan.execution_id,
                        "cancelled",
                        run_ids=run_ids,
                        finished_at=fin,
                        error="cancelled",
                        result=res_json,
                        **epoch_kw,
                    )
                    if transitioned:
                        self._results[plan.execution_id] = res
                        self._evict_finished()
                        self.store.append_event(
                            event_log,
                            {"type": "execution_cancelled", "execution_id": plan.execution_id, "ts": fin},
                        )
                    return updated or handle
                outcome_status = getattr(res, "status", None)
                if outcome_status in PARKED_EXECUTION_STATUSES:
                    parked_out = _handle_runner_parked_outcome(
                        store=self.store,
                        journal=self.journal,
                        execution_id=plan.execution_id,
                        outcome_status=str(outcome_status),
                        run_ids=run_ids,
                        result_json=res_json,
                        event_log=event_log,
                        fallback_handle=handle,
                        pause_reason=str(getattr(res, "pause_reason", None) or "paused"),
                        fencing_epoch=attempt_epoch,
                    )
                    if parked_out.status in PARKED_EXECUTION_STATUSES and _is_current_attempt_epoch(
                        self.store, plan.execution_id, attempt_epoch
                    ):
                        self._results[plan.execution_id] = res
                        self._evict_finished()
                    return parked_out
                if outcome_status in ("failed", "cancelled"):
                    err_obj = getattr(res, "error", None)
                    err_text = str(err_obj) if err_obj is not None else f"execution {outcome_status}"
                    ev_type = "execution_cancelled" if outcome_status == "cancelled" else "execution_failed"
                    updated, transitioned = self.store.transition_status(
                        plan.execution_id,
                        outcome_status,
                        run_ids=run_ids,
                        finished_at=fin,
                        exit_code=1,
                        error=err_text,
                        result=res_json,
                        **epoch_kw,
                    )
                    if transitioned:
                        self._results[plan.execution_id] = res
                        self._evict_finished()
                        self.store.append_event(
                            event_log,
                            {
                                "type": ev_type,
                                "execution_id": plan.execution_id,
                                "run_ids": list(run_ids),
                                "error": err_text,
                                "ts": fin,
                            },
                        )
                    return updated or handle
                updated, transitioned = self.store.transition_status(
                    plan.execution_id,
                    "completed",
                    run_ids=run_ids,
                    finished_at=fin,
                    exit_code=0,
                    result=res_json,
                    **epoch_kw,
                )
                if transitioned:
                    self._results[plan.execution_id] = res
                    self._evict_finished()
                    self.store.append_event(
                        event_log,
                        {
                            "type": "execution_completed",
                            "execution_id": plan.execution_id,
                            "run_ids": list(run_ids),
                            "ts": fin,
                        },
                    )
                return updated or handle
            finally:
                if _is_current_attempt_epoch(self.store, plan.execution_id, attempt_epoch):
                    self._cancelling.discard(plan.execution_id)
                    if self._leases.get(plan.execution_id) is leases:
                        self.release_leases(plan.execution_id)
                else:
                    if self._leases.get(plan.execution_id) is leases:
                        self._leases.pop(plan.execution_id, None)
                    for sec_lease in leases:
                        try:
                            self.secrets_manager.revoke(sec_lease)
                        except Exception:  # pragma: no cover - defensive cleanup guard
                            pass

        self._tasks[plan.execution_id] = asyncio.create_task(_runner())
        return handle

    async def status(
        self,
        handle_or_id: ExecutionHandle | str,  # ExecutionHandle or execution_id string
    ) -> ExecutionHandle:  # Latest persisted ExecutionHandle
        """Return the latest persisted status for execution_id."""
        eid = self._id_of(handle_or_id)
        found = self.store.get(eid)
        if found is None:
            raise ProvrunError(f"execution {eid!r} not found")
        return found

    async def list_executions(
        self,
        *,
        status: str | None = None,  # Optional status filter
        kind: str | None = None,  # Optional execution kind filter
        limit: int = 100,  # Maximum handles returned
    ) -> list[ExecutionHandle]:  # Matching handles ordered most-recent first
        """List tracked executions from the backing ExecutionStore."""
        return self.store.list(status=status, kind=kind, limit=limit)

    async def stream_events(
        self,
        handle_or_id: ExecutionHandle | str,  # ExecutionHandle or execution_id string
    ) -> AsyncIterator[dict[str, Any]]:  # Async iterator yielding event dicts until terminal or parked status
        """Stream NDJSON execution events until the execution reaches a terminal or parked status."""
        eid = self._id_of(handle_or_id)
        offset = 0
        while True:
            cur = await self.status(eid)
            events, offset = self.store.read_events_with_offset(cur.event_log_path, offset=offset)
            for item in events:
                yield item
            if cur.status in TERMINAL_EXECUTION_STATUSES or cur.status in PARKED_EXECUTION_STATUSES:
                break
            await asyncio.sleep(0.05)

    def _stop_containers_by_label(self, execution_id: str) -> None:
        """Stop and remove managed Docker containers carrying ``com.mahacata.execution_id=<execution_id>``."""
        _stop_managed_containers_by_label(execution_id, docker_bin=self._resolve_docker_bin())

    def _remove_networks_by_label(self, execution_id: str) -> None:
        """Remove managed Docker ``--internal`` networks carrying ``com.mahacata.execution_id=<execution_id>``."""
        docker_bin = self._resolve_docker_bin()
        try:
            ls = subprocess.run(
                [
                    docker_bin,
                    "network",
                    "ls",
                    "-q",
                    "--filter",
                    f"label={DOCKER_LABEL_MANAGED}=true",
                    "--filter",
                    f"label={DOCKER_LABEL_EXECUTION_ID}={execution_id}",
                ],
                capture_output=True,
                text=True,
                timeout=10,
                check=False,
            )
        except (OSError, subprocess.SubprocessError):
            return
        if ls.returncode != 0:
            return
        for nid in (line.strip() for line in ls.stdout.splitlines() if line.strip()):
            _remove_internal_network(docker_bin, nid)

    async def cancel(
        self,
        handle_or_id: ExecutionHandle | str,  # ExecutionHandle or execution_id string
    ) -> ExecutionHandle:  # Updated ExecutionHandle after cancellation
        """Cancel a running or parked container execution and stop its labeled Docker container(s)."""
        eid = self._id_of(handle_or_id)
        cur = await self.status(eid)
        if cur.status in TERMINAL_EXECUTION_STATUSES:
            return cur
        self._cancelling.add(eid)
        try:
            self.store.mark_cancel_requested(eid)
            await asyncio.to_thread(self._stop_containers_by_label, eid)
            await asyncio.to_thread(self._remove_networks_by_label, eid)
            task = self._tasks.get(eid)
            if task is not None and not task.done():
                task.cancel()
                try:
                    await asyncio.shield(task)
                except asyncio.CancelledError:
                    cur_task = asyncio.current_task()
                    if cur_task is not None and cur_task.cancelling() > 0:
                        raise
            cur_after = await self.status(eid)
            if cur_after.status in TERMINAL_EXECUTION_STATUSES:
                if cur_after.status == "cancelled":
                    _append_cancelled_event_idempotent(self.store, cur_after.event_log_path, eid, reason="cancelled")
                return cur_after
            fin = _utc_now()
            updated, transitioned = self.store.transition_status(
                eid, "cancelled", finished_at=fin, error="cancelled", allow_from_parked=True
            )
            if updated is not None and (transitioned or updated.status == "cancelled"):
                _append_cancelled_event_idempotent(
                    self.store,
                    updated.event_log_path or cur_after.event_log_path,
                    eid,
                    reason="cancelled",
                )
            return updated or await self.status(eid)
        finally:
            self._cancelling.discard(eid)
            self.release_leases(eid)

    async def wait(
        self,
        handle_or_id: ExecutionHandle | str,  # ExecutionHandle or execution_id string
    ) -> ExecutionOutcome:  # Terminal or parked ExecutionOutcome with result or error
        """Wait until the execution reaches a terminal or parked status and return its outcome."""
        eid = self._id_of(handle_or_id)
        task = self._tasks.get(eid)
        if task is not None and not task.done():
            try:
                await asyncio.shield(task)
            except asyncio.CancelledError:
                cur_task = asyncio.current_task()
                if cur_task is not None and cur_task.cancelling() > 0:
                    raise
        while True:
            cur = await self.status(eid)
            if cur.status in TERMINAL_EXECUTION_STATUSES or cur.status in PARKED_EXECUTION_STATUSES:
                return ExecutionOutcome(
                    handle=cur,
                    result=self._results.get(eid, cur.result),
                    error=cur.error,
                )
            if task is None:
                await self.reconcile(predicate=lambda h: h.execution_id == eid)
                cur = await self.status(eid)
                if cur.status in TERMINAL_EXECUTION_STATUSES or cur.status in PARKED_EXECUTION_STATUSES:
                    return ExecutionOutcome(
                        handle=cur,
                        result=self._results.get(eid, cur.result),
                        error=cur.error,
                    )
            await asyncio.sleep(0.05)

    def _list_live_container_eids(self) -> set[str]:
        """Query Docker for execution IDs of currently running managed worker containers (excluding sidecars)."""
        docker_bin = self._resolve_docker_bin()
        proc = subprocess.run(
            [
                docker_bin,
                "ps",
                "--filter",
                f"label={DOCKER_LABEL_MANAGED}=true",
                "--format",
                f'{{{{.Label "{DOCKER_LABEL_EXECUTION_ID}"}}}}\t{{{{.Label "{DOCKER_LABEL_ROLE}"}}}}',
            ],
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
        if proc.returncode != 0:
            err = (proc.stderr or proc.stdout or f"docker ps exited {proc.returncode}").strip()
            raise ProvrunError(f"docker reconcile query failed: {err}")
        live: set[str] = set()
        for raw_line in proc.stdout.splitlines():
            line = raw_line.strip()
            if not line:
                continue
            eid_part, _, role_part = line.partition("\t")
            eid = eid_part.strip()
            role = role_part.strip().lower()
            if eid and role != DOCKER_ROLE_SIDECAR:
                live.add(eid)
        return live

    @staticmethod
    def _parse_docker_created_at(raw: str) -> datetime | None:
        """Parse Docker's ``{{.CreatedAt}}`` timestamp string into an aware UTC datetime, or None."""
        text = raw.strip()
        if not text:
            return None
        # Docker formats CreatedAt as e.g. "2026-12-18 19:00:00 +0000 UTC" or ISO-8601 "2026-12-18T19:00:00Z".
        try:
            iso = text[:-1] + "+00:00" if text.endswith("Z") else text
            dt = datetime.fromisoformat(iso)
            return dt.astimezone(timezone.utc) if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
        except ValueError:
            pass
        parts = text.split()
        if len(parts) >= 3:
            try:
                time_part = parts[1].split(".", 1)[0]
                dt = datetime.strptime(f"{parts[0]} {time_part} {parts[2]}", "%Y-%m-%d %H:%M:%S %z")
                return dt.astimezone(timezone.utc)
            except ValueError:
                return None
        return None

    def _is_orphan_safe_to_sweep(
        self,
        eid: str,
        created_raw: str,
        *,
        keep_eids: set[str],
        terminal_eids: set[str],
        min_orphan_age_seconds: float,
        now_utc: datetime,
    ) -> bool:
        """Return True only when an unmanaged/terminal sidecar or network is safe to remove without racing startup."""
        if eid in keep_eids:
            return False
        if eid in terminal_eids:
            return True
        created_dt = self._parse_docker_created_at(created_raw)
        if created_dt is None:
            return False
        if isinstance(min_orphan_age_seconds, bool):
            eff_age = _UNKNOWN_ORPHAN_SWEEP_AGE_SECONDS
        else:
            age_f = float(min_orphan_age_seconds)
            if math.isinf(age_f) and age_f > 0:
                return False
            if not math.isfinite(age_f):
                eff_age = _UNKNOWN_ORPHAN_SWEEP_AGE_SECONDS
            else:
                eff_age = max(0.0, age_f)
        return (now_utc - created_dt).total_seconds() >= eff_age

    def _cleanup_orphan_sidecars_and_networks(
        self,
        *,
        keep_eids: set[str],
        terminal_eids: set[str],
        min_orphan_age_seconds: float = _UNKNOWN_ORPHAN_SWEEP_AGE_SECONDS,
    ) -> None:
        """Stop/remove terminal or aged orphan sidecar containers and ``mahacata-net-*`` networks."""
        docker_bin = self._resolve_docker_bin()
        now_utc = datetime.now(timezone.utc)
        ps = subprocess.run(
            [
                docker_bin,
                "ps",
                "-a",
                "--filter",
                f"label={DOCKER_LABEL_MANAGED}=true",
                "--filter",
                f"label={DOCKER_LABEL_ROLE}={DOCKER_ROLE_SIDECAR}",
                "--format",
                f'{{{{.ID}}}}\t{{{{.Label "{DOCKER_LABEL_EXECUTION_ID}"}}}}\t{{{{.CreatedAt}}}}',
            ],
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
        if ps.returncode == 0:
            for raw_line in ps.stdout.splitlines():
                line = raw_line.strip()
                if not line:
                    continue
                parts = line.split("\t")
                cid = parts[0].strip() if len(parts) >= 1 else ""
                eid = parts[1].strip() if len(parts) >= 2 else ""
                created_raw = parts[2].strip() if len(parts) >= 3 else ""
                if cid and self._is_orphan_safe_to_sweep(
                    eid,
                    created_raw,
                    keep_eids=keep_eids,
                    terminal_eids=terminal_eids,
                    min_orphan_age_seconds=min_orphan_age_seconds,
                    now_utc=now_utc,
                ):
                    _force_remove_container(docker_bin, cid)
        net_ls = subprocess.run(
            [
                docker_bin,
                "network",
                "ls",
                "--filter",
                f"label={DOCKER_LABEL_MANAGED}=true",
                "--format",
                f'{{{{.ID}}}}\t{{{{.Label "{DOCKER_LABEL_EXECUTION_ID}"}}}}\t{{{{.CreatedAt}}}}',
            ],
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
        if net_ls.returncode == 0:
            for raw_line in net_ls.stdout.splitlines():
                line = raw_line.strip()
                if not line:
                    continue
                parts = line.split("\t")
                nid = parts[0].strip() if len(parts) >= 1 else ""
                eid = parts[1].strip() if len(parts) >= 2 else ""
                created_raw = parts[2].strip() if len(parts) >= 3 else ""
                if nid and self._is_orphan_safe_to_sweep(
                    eid,
                    created_raw,
                    keep_eids=keep_eids,
                    terminal_eids=terminal_eids,
                    min_orphan_age_seconds=min_orphan_age_seconds,
                    now_utc=now_utc,
                ):
                    _remove_internal_network(docker_bin, nid)

    def _sweep_orphan_resources(self, *, skip_ids: Iterable[str], grace_seconds: float) -> None:
        """Refresh active, grace, live, and terminal execution sets and clean up safe orphans."""
        fresh_skip = set(skip_ids) | {eid for eid, t in self._tasks.items() if not t.done()}
        fresh_reconcilable = [h for h in self.store.list_reconcilable() if h.orchestrator_name == self.name]
        fresh_grace = {
            h.execution_id for h in fresh_reconcilable if self._is_within_startup_grace(h, grace_seconds=grace_seconds)
        }
        fresh_live = self._list_live_container_eids()
        terminal_eids = {
            h.execution_id
            for h in self.store.list(limit=1000)
            if h.orchestrator_name == self.name and h.status in TERMINAL_EXECUTION_STATUSES
        }
        safe_grace = (
            float(grace_seconds)
            if not isinstance(grace_seconds, bool) and math.isfinite(float(grace_seconds))
            else _QUEUED_RECONCILE_GRACE_SECONDS
        )
        orphan_age = max(safe_grace, _UNKNOWN_ORPHAN_SWEEP_AGE_SECONDS)
        self._cleanup_orphan_sidecars_and_networks(
            keep_eids=fresh_live | fresh_skip | fresh_grace,
            terminal_eids=terminal_eids,
            min_orphan_age_seconds=orphan_age,
        )

    async def _stop_parked_runtime(
        self,
        eid: str,
        *,
        parked_epoch: Any = _UNFENCED_STOP,
    ) -> None:
        """Stop labeled Docker containers and networks, cancel any runner task, and revoke leases.

        Skips remaining steps if the fencing epoch has moved past `parked_epoch`.
        """
        if _parked_epoch_moved(self.store, eid, parked_epoch):
            return
        with contextlib.suppress(ProvrunError, OSError, subprocess.SubprocessError):
            await asyncio.to_thread(self._stop_containers_by_label, eid)
        if _parked_epoch_moved(self.store, eid, parked_epoch):
            return
        with contextlib.suppress(ProvrunError, OSError, subprocess.SubprocessError):
            await asyncio.to_thread(self._remove_networks_by_label, eid)
        if _parked_epoch_moved(self.store, eid, parked_epoch):
            return
        task = self._tasks.get(eid)
        if task is not None:
            if not task.done():
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await task
            if not _parked_epoch_moved(self.store, eid, parked_epoch) and self._tasks.get(eid) is task:
                self._tasks.pop(eid, None)
        if not _parked_epoch_moved(self.store, eid, parked_epoch):
            self.release_leases(eid)

    async def park(
        self,
        handle_or_id: ExecutionHandle | str,  # ExecutionHandle or execution_id string
        *,
        reason: str,  # Human-readable pause or wait reason
        wait_id: str | None = None,  # Optional active wait_id transitioning to waiting_human
    ) -> ExecutionHandle:  # Updated parked ExecutionHandle (waiting_human or paused)
        """Commit `park_execution()`, flush the outbox, and emit an idempotent parked event.

        Stops labeled containers and networks, cancels any runner task, and revokes leases if
        the epoch has not moved. If `cancel_requested` committed `cancelled`, cleanup runs unfenced.
        """
        eid = self._id_of(handle_or_id)
        try:
            updated, lease, transitioned = self.store.park_execution(
                eid,
                reason=reason,
                active_wait_id=wait_id,
            )
        except ExecutionFencedError:
            cur_after = self.store.get(eid)
            if cur_after is not None and cur_after.status == "cancelled":
                try:
                    flush_journal_outbox(self.store, self.journal, eid)
                except Exception as flush_exc:
                    _logger.debug("outbox flush failed after cancel on %s: %s", eid, flush_exc)
                _append_cancelled_event_idempotent(
                    self.store,
                    cur_after.event_log_path,
                    eid,
                    reason="cancelled by user",
                )
                await self._stop_parked_runtime(eid)
            raise
        parked_epoch = lease.fencing_epoch if lease is not None else None
        try:
            _record_park_journal_and_event(
                store=self.store,
                journal=self.journal,
                updated=updated,
                lease=lease,
                transitioned=transitioned,
                fallback_reason=reason,
            )
        finally:
            await self._stop_parked_runtime(eid, parked_epoch=parked_epoch)
        return updated

    async def resume(
        self,
        handle_or_id: ExecutionHandle | str,  # ExecutionHandle or execution_id string
    ) -> ExecutionHandle:  # Re-queued ExecutionHandle with rotated shim token and bumped attempt_index
        """Rotate `shim_token_sha256`, bump `attempt_index` and `fencing_epoch`, and requeue a parked execution."""
        eid = self._id_of(handle_or_id)
        updated, new_lease, _ = self.store.prepare_resume(eid, worker_node_id=self.worker_node_id)
        self._tasks.pop(eid, None)
        self._results.pop(eid, None)
        flush_journal_outbox(self.store, self.journal, eid)
        if updated.event_log_path:
            safe_log = _safe_event_log_path(updated.event_log_path, allowed_roots=self.storage_roots())
            if safe_log is not None:
                self.store.append_event(
                    safe_log,
                    {
                        "type": "execution_resumed",
                        "execution_id": eid,
                        "attempt_index": new_lease.attempt_index,
                        "fencing_epoch": new_lease.fencing_epoch,
                        "ts": _utc_now(),
                    },
                )
        return updated

    async def reconcile(
        self,
        *,
        predicate: Callable[[ExecutionHandle], bool] | None = None,  # Optional per-handle filter
        skip_ids: Iterable[str] = (),  # Optional execution IDs actively supervised in-memory
        grace_seconds: float = _QUEUED_RECONCILE_GRACE_SECONDS,  # Startup grace window before marking missing
    ) -> list[ExecutionHandle]:  # Handles recovered as failed or cancelled during reconciliation
        """Inspect Docker labels, recover orphaned or mid-recovery executions with fenced CAS, and clean up orphans."""
        caller_skip = frozenset(skip_ids)
        skip_set = set(caller_skip) | {eid for eid, t in self._tasks.items() if not t.done()}
        all_reconcilable = [h for h in self.store.list_reconcilable() if h.orchestrator_name == self.name]
        grace_eids: set[str] = set()
        for h in all_reconcilable:
            if not self._is_within_startup_grace(h, grace_seconds=grace_seconds):
                continue
            h_lease, _ = _safe_get_lease(self.store, h.execution_id)
            if h_lease is None or h_lease.recovered_from_epoch == h_lease.fencing_epoch:
                grace_eids.add(h.execution_id)
        candidates = [
            h
            for h in all_reconcilable
            if h.execution_id not in skip_set
            and h.execution_id not in grace_eids
            and (predicate is None or predicate(h))
        ]
        if not candidates:
            if predicate is None:
                with contextlib.suppress(ProvrunError, OSError, subprocess.SubprocessError):
                    await asyncio.to_thread(
                        self._sweep_orphan_resources, skip_ids=caller_skip, grace_seconds=grace_seconds
                    )
            return []
        live_eids = await asyncio.to_thread(self._list_live_container_eids)
        transitioned: list[ExecutionHandle] = []
        now = _utc_now()
        for handle in candidates:
            eid = handle.execution_id
            lease, supports_leases = _safe_get_lease(self.store, eid)
            mid_recovery = lease is not None and lease.recovered_from_epoch != lease.fencing_epoch
            if not mid_recovery:
                if handle.status in PARKED_EXECUTION_STATUSES:
                    continue
                if handle.status == "queued" and bool((handle.metadata or {}).get("queued_for_dispatch")):
                    continue
                if eid in live_eids:
                    continue

            def _cleanup_docker_for_eid(target_eid: str = eid) -> None:
                """Stop labeled containers and remove labeled networks once recovery CAS is won."""
                with contextlib.suppress(ProvrunError, OSError, subprocess.SubprocessError):
                    self._stop_containers_by_label(target_eid)
                with contextlib.suppress(ProvrunError, OSError, subprocess.SubprocessError):
                    self._remove_networks_by_label(target_eid)

            cancel_requested = bool((handle.metadata or {}).get("cancel_requested"))
            target_status = "cancelled" if cancel_requested else "failed"
            err_msg = "cancelled" if cancel_requested else "reconciled: container no longer running"
            if lease is not None:
                updated = await asyncio.to_thread(
                    _reconcile_execution_with_lease,
                    store=self.store,
                    journal=self.journal,
                    handle=handle,
                    lease=lease,
                    mid_recovery=mid_recovery,
                    worker_node_id=self.worker_node_id,
                    target_error=err_msg,
                    failed_event_error=err_msg,
                    runs_root=self.runs_root,
                    evidence_store=self.evidence_store,
                    now_iso=now,
                    on_cas_won=_cleanup_docker_for_eid,
                )
                if updated is not None:
                    transitioned.append(updated)
                    rec_ep = (updated.metadata or {}).get("fencing_epoch")
                    clean_ep = rec_ep if isinstance(rec_ep, int) and not isinstance(rec_ep, bool) else None
                    if _is_current_attempt_epoch(self.store, eid, clean_ep):
                        self.release_leases(eid)
            else:
                no_lease_kw: dict[str, Any] = {"require_no_lease": True} if supports_leases else {}
                updated, did_transition = self.store.transition_status(
                    eid,
                    target_status,
                    finished_at=now,
                    error=err_msg,
                    expected_status=handle.status,
                    respect_cancel_requested=True,
                    **no_lease_kw,
                )
                if did_transition:
                    await asyncio.to_thread(_cleanup_docker_for_eid)
                    if handle.event_log_path:
                        ev_type = (
                            "execution_cancelled"
                            if updated is not None and updated.status == "cancelled"
                            else "execution_failed"
                        )
                        ev_doc = {"type": ev_type, "execution_id": eid, "ts": now}
                        if ev_type != "execution_cancelled":
                            ev_doc["error"] = err_msg
                        self.store.append_event(handle.event_log_path, ev_doc)
                    if updated is not None:
                        transitioned.append(updated)
                    self.release_leases(eid)
        if predicate is None:
            with contextlib.suppress(ProvrunError, OSError, subprocess.SubprocessError):
                await asyncio.to_thread(self._sweep_orphan_resources, skip_ids=caller_skip, grace_seconds=grace_seconds)
        return transitioned


def _stop_managed_containers_by_label(execution_id: str, *, docker_bin: str | None = None) -> None:
    """Stop and remove managed Docker containers for execution_id without opening ExecutionStore."""
    resolved_bin = docker_bin or shutil.which("docker")
    if not resolved_bin:
        return
    ps = subprocess.run(
        [
            resolved_bin,
            "ps",
            "-aq",
            "--filter",
            f"label={DOCKER_LABEL_MANAGED}=true",
            "--filter",
            f"label={DOCKER_LABEL_EXECUTION_ID}={execution_id}",
        ],
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )
    if ps.returncode != 0:
        err = (ps.stderr or ps.stdout or f"docker ps exited {ps.returncode}").strip()
        raise ProvrunError(f"docker cancel query failed for {execution_id}: {err}")
    for cid in (line.strip() for line in ps.stdout.splitlines() if line.strip()):
        subprocess.run([resolved_bin, "stop", "-t", "5", cid], capture_output=True, text=True, timeout=15, check=False)
        rm = subprocess.run([resolved_bin, "rm", "-f", cid], capture_output=True, text=True, timeout=10, check=False)
        if rm.returncode != 0:
            detail = (rm.stderr or rm.stdout or f"exit {rm.returncode}").strip()
            lower = detail.lower()
            # Containers started with --rm are auto-removed by Docker immediately after stop.
            if "no such container" not in lower and "already in progress" not in lower:
                raise ProvrunError(f"docker rm failed for container {cid}: {detail}")
