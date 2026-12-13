"""Tests for LocalDockerOrchestrator, hardened OCI single_container runtime, and Dockerized examples."""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import stat
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest
import yaml

from provcat import Catalog, YamlConfig
from provevi import Experiment, ProfilePolicy, ProjectManifest, open_store, verify_run, write_experiment, write_project
from provevi.profiles import write_profile
from provrun import (
    DOCKER_LABEL_EXECUTION_ID,
    DOCKER_LABEL_MANAGED,
    DOCKER_LABEL_RUN_ID,
    AgentSpec,
    CodeManifest,
    CodeSource,
    ContainerRuntime,
    DagNodePlan,
    DockerProbeResult,
    ExecutionPlan,
    InputSpec,
    LocalDockerOrchestrator,
    LocalEnvSecretsManager,
    LocalUvRuntime,
    ProvrunError,
    RunContext,
    RunSettingError,
    RunSettings,
    RuntimeConfig,
    SqliteExecutionStore,
    WorkflowBackend,
    build_docker_run_command,
    extract_image_digest,
    probe_docker,
    run_agent,
    run_container_worker,
    verify_container_attestation,
    write_code_pkg,
)
from provrun import ProvcatResolver, ResourceBroker
from provrun.cli import main as provr_main
from provrun.spec import RunSpec
from provrun.worker_protocol import WorkerRequest

REPO_ROOT = Path(__file__).resolve().parents[3]
BENEFITS_EXAMPLE = REPO_ROOT / "examples" / "benefits_navigator"
FINANCE_EXAMPLE = REPO_ROOT / "examples" / "financial_analysis"
DIGEST_A = "sha256:" + "a" * 64
DIGEST_B = "sha256:" + "b" * 64


def _make_catalog(tmp_path: Path, *, versioned: bool = True) -> Catalog:
    """Create a local provcat catalog with code+pkg, data, profile, experiment, project, and run schemes."""
    root = tmp_path / "cat_root"
    store_root = root / "store"
    cache_root = root / "cache"
    store_root.mkdir(parents=True, exist_ok=True)
    cache_root.mkdir(parents=True, exist_ok=True)
    cfg: dict[str, Any] = {
        "stores": {
            "local": {"driver": "file", "root": str(store_root), "versioned": versioned},
        },
        "schemes": {
            "data": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "local:///data/{org}/{domain}/{env}/{path}",
            },
            "code+pkg": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///code/{org}/{domain}/{env}/{name}/{path}",
            },
            "profile": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///profiles/{org}/{domain}/{env}/{name}/{path}",
            },
            "experiment": {
                "parts": ["org", "domain", "env", "project", "name"],
                "rest": "path",
                "target": "local:///experiments/{org}/{domain}/{env}/{project}/{name}/{path}",
            },
            "project": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///projects/{org}/{domain}/{env}/{name}/{path}",
            },
            "run": {
                "parts": ["org", "domain", "env", "project", "experiment", "run_id"],
                "rest": "path",
                "target": "local:///runs/{org}/{domain}/{env}/{project}/{experiment}/{run_id}/{path}",
            },
        },
        "cache": {"root": str(cache_root)},
    }
    cfg_path = tmp_path / "catalog.yaml"
    cfg_path.write_text(yaml.safe_dump(cfg, sort_keys=False), encoding="utf-8")
    return Catalog.open(YamlConfig(cfg_path, writable=True), cache_root=cache_root)


def _seed_default_exp(cat: Catalog, org: str = "acme", domain: str = "finance", env: str = "dev") -> str:
    """Seed the default project and default experiment for (org, domain, env)."""
    proj_uri = f"project://{org}/{domain}/{env}/default"
    exp_uri = f"experiment://{org}/{domain}/{env}/default/default"
    write_project(cat, proj_uri, ProjectManifest(kind="workflow", description="default", default_experiment=exp_uri))
    write_experiment(
        cat, exp_uri, Experiment(kind="agent-eval", description="default", project=proj_uri), message="seed default"
    )
    return exp_uri


def _write_fake_docker_shim(tmp_path: Path) -> tuple[Path, Path]:
    """Write a realistic executable fake ``docker`` CLI shim and return ``(docker_bin, state_dir)``."""
    state_dir = tmp_path / "docker_shim_state"
    state_dir.mkdir(parents=True, exist_ok=True)
    shim = tmp_path / "fake-docker"
    shim.write_text(
        f"""#!{sys.executable}
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

STATE = Path({str(state_dir)!r})
STATE.mkdir(parents=True, exist_ok=True)
LOG = STATE / "invocations.jsonl"
PIDS_FILE = STATE / "pids.json"

def _log(entry):
    with LOG.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(entry) + "\\n")

args = sys.argv[1:]
_log({{"argv": args}})
if not args:
    sys.exit(1)

sub = args[0]
if sub == "info":
    if (STATE / "fail_info").exists():
        sys.stderr.write("permission denied while trying to connect to docker.sock\\n")
        sys.exit(1)
    print("27.5.1")
    sys.exit(0)

if sub == "ps":
    if (STATE / "fail_ps").exists():
        sys.stderr.write("daemon unreachable\\n")
        sys.exit(1)
    live_file = STATE / "live_containers.json"
    items = json.loads(live_file.read_text(encoding="utf-8")) if live_file.is_file() else []
    filter_val = None
    for idx, tok in enumerate(args):
        if tok == "--filter" and idx + 1 < len(args):
            filter_val = args[idx + 1]
    if "-aq" in args:
        for item in items:
            if filter_val and filter_val.startswith("label="):
                k, _, v = filter_val.removeprefix("label=").partition("=")
                if item.get("labels", {{}}).get(k) != v:
                    continue
            print(item["id"])
    else:
        for item in items:
            if item.get("labels", {{}}).get("{DOCKER_LABEL_MANAGED}") == "true":
                eid = item.get("labels", {{}}).get("{DOCKER_LABEL_EXECUTION_ID}", "")
                if eid:
                    print(eid)
    sys.exit(0)

if sub == "network":
    if len(args) >= 2 and args[1] == "create":
        if (STATE / "fail_net_create").exists():
            sys.stderr.write("cannot create internal network\\n")
            sys.exit(1)
        print("net-id-123")
        sys.exit(0)
    sys.exit(0)

if sub in ("stop", "rm"):
    target = args[-1]
    if sub == "rm":
        if (STATE / "fail_rm").exists():
            sys.stderr.write("cannot remove container\\n")
            sys.exit(1)
        if (STATE / f"stopped-{{target}}").exists():
            # Simulate Docker --rm auto-removal immediately after docker stop (MUST-FIX #1).
            sys.stderr.write(f"Error response from daemon: No such container: {{target}}\\n")
            sys.exit(1)
    if sub == "stop":
        (STATE / f"stopped-{{target}}").write_text("1", encoding="utf-8")
    # Terminate any live shim subprocess registered by name or container id.
    pid_file = STATE / f"pid-{{target}}.txt"
    if pid_file.is_file():
        try:
            os.kill(int(pid_file.read_text(encoding="utf-8").strip()), signal.SIGTERM)
        except OSError:
            pass
    sys.exit(0)

if sub == "run":
    mounts = {{}}
    env_map = {{}}
    labels = {{}}
    entrypoint = None
    name = "unknown"
    i = 1
    while i < len(args):
        tok = args[i]
        if tok in ("--rm", "--read-only"):
            i += 1
        elif tok.startswith("--cap-drop=") or tok.startswith("--security-opt=") or tok.startswith("--pids-limit="):
            i += 1
        elif tok in ("--name", "--user", "--network", "--tmpfs", "--workdir", "--memory", "--cpus", "--entrypoint"):
            val = args[i + 1]
            if tok == "--name":
                name = val
            elif tok == "--entrypoint":
                entrypoint = val
            i += 2
        elif tok == "--label":
            k, _, v = args[i + 1].partition("=")
            labels[k] = v
            i += 2
        elif tok == "-v":
            spec = args[i + 1]
            parts = spec.split(":")
            mounts[parts[1]] = parts[0]
            i += 2
        elif tok == "-e":
            k, _, v = args[i + 1].partition("=")
            env_map[k] = v
            i += 2
        else:
            break
    image = args[i] if i < len(args) else ""
    cmd_tail = args[i + 1 :] if i + 1 < len(args) else []
    _log({{"run_parsed": {{"name": name, "image": image, "labels": labels, "mounts": mounts, "env": env_map}}}})

    if (STATE / "exit_nonzero").exists():
        msg = (STATE / "exit_nonzero").read_text(encoding="utf-8")
        sys.stderr.write(msg)
        sys.exit(42)
    if (STATE / "hang_seconds").exists():
        secs = float((STATE / "hang_seconds").read_text(encoding="utf-8").strip())
        (STATE / f"pid-{{name}}.txt").write_text(str(os.getpid()), encoding="utf-8")
        time.sleep(secs)
        sys.exit(0)

    # Translate container paths back to host mounted paths for local execution.
    proc_env = {{
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "PYTHONUNBUFFERED": "1",
        "PYTHONDONTWRITEBYTECODE": "1",
        "HOME": mounts["/scratch"],
        "TMPDIR": mounts["/scratch"],
        "PROVRUN_INPUT_DIR": mounts["/input"],
        "PROVRUN_OUTPUT_DIR": mounts["/output"],
        "PROVRUN_SCRATCH_DIR": mounts["/scratch"],
        "PROVRUN_REQUEST_PATH": str(Path(mounts["/input"]) / "_request.json"),
        "PROVRUN_EVENTS_OUT": mounts["/run/provrun-events/events.ndjson"],
    }}
    if "/skills" in mounts:
        proc_env["PROVRUN_SKILLS_DIR"] = mounts["/skills"]
    if "/code" in mounts:
        code_host = Path(mounts["/code"])
        py_entries = [str(code_host / "src"), str(code_host)] if (code_host / "src").is_dir() else [str(code_host)]
        proc_env["PYTHONPATH"] = os.pathsep.join(py_entries)
    elif (STATE / "baked_pythonpath").exists():
        proc_env["PYTHONPATH"] = (STATE / "baked_pythonpath").read_text(encoding="utf-8").strip()

    real_ep = sys.executable if entrypoint in ("python", "python3") else entrypoint
    child_cmd = [real_ep, *cmd_tail]
    child = subprocess.run(child_cmd, env=proc_env, cwd=mounts.get("/code", mounts["/scratch"]))
    sys.exit(child.returncode)

sys.exit(0)
""",
        encoding="utf-8",
    )
    shim.chmod(0o755)
    return shim, state_dir


def test_probe_docker_and_extract_digest(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify probe_docker success, missing binary, permission error, OSError, and extract_image_digest."""
    assert extract_image_digest(f"ghcr.io/acme/worker@{DIGEST_A}") == DIGEST_A
    assert extract_image_digest("ghcr.io/acme/worker:latest") is None
    assert extract_image_digest("ghcr.io/acme/worker@sha256:short") is None
    # Reject flag injection disguised with a trailing @sha256 digest (MUST-FIX #1).
    assert extract_image_digest(f"-v=/:/host@{DIGEST_A}") is None
    assert extract_image_digest("--privileged") is None
    with pytest.raises(RunSettingError, match="valid image ref"):
        ContainerRuntime(image=f"-v=/:/host@{DIGEST_A}", entrypoint=("sh",))
    with pytest.raises(RunSettingError, match="valid image ref"):
        ContainerRuntime(image="--privileged", entrypoint=("sh",))

    monkeypatch.setattr(shutil, "which", lambda _name: None)
    missing = probe_docker()
    assert not missing.ok and missing.binary is None and "not found" in (missing.error or "")

    shim, state_dir = _write_fake_docker_shim(tmp_path)
    ok_res = probe_docker(docker_bin=str(shim))
    assert ok_res == DockerProbeResult(ok=True, binary=str(shim), version="27.5.1")

    (state_dir / "fail_info").write_text("1", encoding="utf-8")
    denied = probe_docker(docker_bin=str(shim))
    assert not denied.ok and "docker.sock" in (denied.error or "") and "usermod" in (denied.remediation or "")

    bad_bin = tmp_path / "not-executable"
    bad_bin.write_text("x", encoding="utf-8")
    os_err = probe_docker(docker_bin=str(bad_bin))
    assert not os_err.ok and os_err.binary == str(bad_bin)


def test_verify_container_attestation_modes_and_strict_enforcement(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify mounted_source, cosign, slsa attestation checks in lenient and strict modes."""
    src_dir = tmp_path / "src"
    src_dir.mkdir()
    src = CodeSource(repo="code+pkg://acme/demo/dev/pkg", commit="a" * 40, lockfile="")

    no_ct = CodeManifest(
        kind="workflow",
        name="local-only",
        source=src,
        local_uv=LocalUvRuntime(entrypoint=("python", "-m", "w"), sandbox="bwrap"),
    )
    with pytest.raises(RunSettingError, match="no runtime.container"):
        verify_container_attestation(no_ct)

    unpinned = CodeManifest(
        kind="workflow",
        name="unpinned",
        source=src,
        container=ContainerRuntime(image="mahacata/worker:local", entrypoint=("python", "-m", "w")),
    )
    assert verify_container_attestation(unpinned, mode="lenient", code_dir=src_dir) == ""
    with pytest.raises(RunSettingError, match="SHA-256 digest-pinned"):
        verify_container_attestation(unpinned, mode="strict", code_dir=src_dir)

    pinned_ms = CodeManifest(
        kind="workflow",
        name="ms-pkg",
        source=src,
        container=ContainerRuntime(
            image=f"ghcr.io/acme/worker@{DIGEST_A}",
            entrypoint=("python", "-m", "w"),
            attestation="mounted_source",
        ),
    )
    assert verify_container_attestation(pinned_ms, mode="strict", code_dir=src_dir) == DIGEST_A
    with pytest.raises(RunSettingError, match="dirty local code"):
        verify_container_attestation(pinned_ms, mode="strict", code_dir=src_dir, dirty=True)
    with pytest.raises(RunSettingError, match="requires a verified source snapshot"):
        verify_container_attestation(pinned_ms, mode="strict", code_dir=None)

    pinned_cosign = CodeManifest(
        kind="workflow",
        name="cosign-pkg",
        source=src,
        container=ContainerRuntime(
            image=f"ghcr.io/acme/worker@{DIGEST_A}",
            entrypoint=("python", "-m", "w"),
            attestation="cosign",
        ),
    )
    assert verify_container_attestation(pinned_cosign, mode="strict", attestation_verifier=lambda _m: True) == DIGEST_A
    with pytest.raises(RunSettingError, match="cosign attestation verification failed"):
        verify_container_attestation(pinned_cosign, mode="strict", attestation_verifier=lambda _m: False)

    # Without custom verifier: missing cosign fails closed, missing signer identity fails closed,
    # and key/identity + SLSA provenance commit verification succeeds/fails cleanly (MUST-FIX #8).
    monkeypatch.setattr(shutil, "which", lambda _name: None)
    with pytest.raises(RunSettingError, match="cosign is not installed"):
        verify_container_attestation(pinned_cosign, mode="strict")

    import base64

    good_prov = json.dumps(
        {"payload": base64.b64encode(json.dumps({"commit": "a" * 40}).encode("utf-8")).decode("ascii")}
    )
    bad_prov = json.dumps({"payload": base64.b64encode(b'{"commit": "deadbeef"}').decode("ascii")})
    plain_prov = json.dumps({"commit": "a" * 40})
    fake_cosign = tmp_path / "fake-cosign"
    fake_cosign.write_text(
        f"#!{sys.executable}\n"
        "import sys\n"
        "sub = sys.argv[1]\n"
        "if sub == 'verify':\n"
        "    sys.exit(0 if ('--key' in sys.argv or '--certificate-identity' in sys.argv) else 1)\n"
        "if sub == 'verify-attestation':\n"
        "    if 'BAD_EXIT' in sys.argv:\n"
        "        sys.stderr.write('signature invalid\\n')\n"
        "        sys.exit(1)\n"
        "    if 'BAD_COMMIT' in sys.argv:\n"
        f"        print('not-json')\n        print({bad_prov!r})\n"
        "        sys.exit(0)\n"
        "    if 'PLAIN_JSON' in sys.argv:\n"
        f"        print({plain_prov!r})\n"
        "        sys.exit(0)\n"
        f"    print({good_prov!r})\n"
        "    sys.exit(0)\n"
        "sys.exit(1)\n",
        encoding="utf-8",
    )
    fake_cosign.chmod(0o755)
    with pytest.raises(RunSettingError, match="requires cosign_key"):
        verify_container_attestation(pinned_cosign, mode="strict", cosign_bin=str(fake_cosign))
    assert (
        verify_container_attestation(
            pinned_cosign, mode="strict", cosign_bin=str(fake_cosign), cosign_key="/keys/cosign.pub"
        )
        == DIGEST_A
    )
    assert (
        verify_container_attestation(
            pinned_cosign,
            mode="strict",
            cosign_bin=str(fake_cosign),
            certificate_identity="ci@acme.example",
            certificate_oidc_issuer="https://token.actions.githubusercontent.com",
        )
        == DIGEST_A
    )
    with pytest.raises(RunSettingError, match="invalid cosign_key"):
        verify_container_attestation(pinned_cosign, mode="strict", cosign_bin=str(fake_cosign), cosign_key="--evil")

    pinned_slsa = CodeManifest(
        kind="workflow",
        name="slsa-pkg",
        source=src,
        container=ContainerRuntime(
            image=f"ghcr.io/acme/worker@{DIGEST_B}",
            entrypoint=("python", "-m", "w"),
            attestation="slsa",
        ),
    )
    assert (
        verify_container_attestation(
            pinned_slsa, mode="strict", cosign_bin=str(fake_cosign), cosign_key="/keys/cosign.pub"
        )
        == DIGEST_B
    )
    assert (
        verify_container_attestation(pinned_slsa, mode="strict", cosign_bin=str(fake_cosign), cosign_key="PLAIN_JSON")
        == DIGEST_B
    )
    with pytest.raises(RunSettingError, match="slsa attestation failed"):
        verify_container_attestation(pinned_slsa, mode="strict", cosign_bin=str(fake_cosign), cosign_key="BAD_EXIT")
    with pytest.raises(RunSettingError, match="does not match source.commit"):
        verify_container_attestation(pinned_slsa, mode="strict", cosign_bin=str(fake_cosign), cosign_key="BAD_COMMIT")
    from provrun.docker_orchestrator import _extract_slsa_commit_matches

    assert not _extract_slsa_commit_matches("", "")
    assert not _extract_slsa_commit_matches('\n{"payload": "!!!not-b64!!!"}\n', "a" * 40)


def test_build_docker_run_command_hardening_and_validation(tmp_path: Path) -> None:
    """Verify hardened docker run flags, mounts, clean env, non-root validation, and network checks."""
    in_dir = tmp_path / "in"
    out_dir = tmp_path / "out"
    scr_dir = tmp_path / "scratch"
    code_dir = tmp_path / "code"
    skills_dir = tmp_path / "skills"
    for d in (in_dir, out_dir, scr_dir, code_dir, skills_dir):
        d.mkdir()
    events_file = tmp_path / "events" / "events.ndjson"

    argv = build_docker_run_command(
        image=f"ghcr.io/acme/worker@{DIGEST_A}",
        entrypoint=("python", "-m", "worker"),
        container_name="mahacata-test-1",
        execution_id="exec-1",
        run_id="run-1",
        input_dir=in_dir,
        output_dir=out_dir,
        scratch_dir=scr_dir,
        events_file=events_file,
        code_dir=code_dir,
        skills_dir=skills_dir,
        network_mode="none",
        user="1000:1000",
        mode="strict",
        memory_limit="512m",
        cpu_limit="1.5",
        pids_limit=128,
        extra_env={"SAFE_FLAG": "1", "LD_PRELOAD": "/evil.so", "PYTHONPATH": "/evil"},
        docker_bin="/usr/bin/docker",
    )
    assert events_file.is_file()
    assert argv[:4] == ["/usr/bin/docker", "run", "--rm", "--name"]
    assert "--read-only" in argv
    assert "--cap-drop=ALL" in argv
    assert "--security-opt=no-new-privileges:true" in argv
    assert "--pids-limit=128" in argv
    assert "--memory" in argv and "512m" in argv
    assert "--cpus" in argv and "1.5" in argv
    assert f"{DOCKER_LABEL_MANAGED}=true" in argv
    assert f"{DOCKER_LABEL_EXECUTION_ID}=exec-1" in argv
    assert f"{DOCKER_LABEL_RUN_ID}=run-1" in argv
    assert f"{in_dir.resolve()}:/input:ro" in argv
    assert f"{skills_dir.resolve()}:/skills:ro" in argv
    assert f"{code_dir.resolve()}:/code:ro" in argv
    assert f"{out_dir.resolve()}:/output:rw" in argv
    assert f"{scr_dir.resolve()}:/scratch:rw" in argv
    assert f"{events_file.resolve()}:/run/provrun-events/events.ndjson:rw" in argv
    assert "SAFE_FLAG=1" in argv
    assert not any("LD_PRELOAD" in tok for tok in argv)
    assert argv[-4:] == ["--entrypoint", "python", f"ghcr.io/acme/worker@{DIGEST_A}", "-m", "worker"][-4:]

    # Validation failures: empty entrypoint, bad user, root in strict, bad network mode.
    with pytest.raises(RunSettingError, match="non-empty"):
        build_docker_run_command(
            image="img:1",
            entrypoint=(),
            container_name="c",
            execution_id="e",
            run_id="r",
            input_dir=in_dir,
            output_dir=out_dir,
            scratch_dir=scr_dir,
            events_file=events_file,
        )
    with pytest.raises(RunSettingError, match="numeric 'uid:gid'"):
        build_docker_run_command(
            image="img:1",
            entrypoint=("python",),
            container_name="c",
            execution_id="e",
            run_id="r",
            input_dir=in_dir,
            output_dir=out_dir,
            scratch_dir=scr_dir,
            events_file=events_file,
            user="root",
        )
    with pytest.raises(RunSettingError, match="forbids running container as root"):
        build_docker_run_command(
            image="img:1",
            entrypoint=("python",),
            container_name="c",
            execution_id="e",
            run_id="r",
            input_dir=in_dir,
            output_dir=out_dir,
            scratch_dir=scr_dir,
            events_file=events_file,
            user="0:0",
            mode="strict",
        )
    with pytest.raises(RunSettingError, match="network_mode"):
        build_docker_run_command(
            image="img:1",
            entrypoint=("python",),
            container_name="c",
            execution_id="e",
            run_id="r",
            input_dir=in_dir,
            output_dir=out_dir,
            scratch_dir=scr_dir,
            events_file=events_file,
            network_mode="bridge",
        )
    # MUST-FIX #1 & #4 regressions: internal network requires verified name, mount path colon rejection,
    # symlink/dir events_file rejection, bad extra_env keys, bad cpu/memory/container_name/entrypoint[0].
    with pytest.raises(RunSettingError, match="verified --internal"):
        build_docker_run_command(
            image="img:1",
            entrypoint=("python",),
            container_name="c",
            execution_id="e",
            run_id="r",
            input_dir=in_dir,
            output_dir=out_dir,
            scratch_dir=scr_dir,
            events_file=events_file,
            network_mode="internal",
        )
    int_cmd = build_docker_run_command(
        image="img:1",
        entrypoint=("python",),
        container_name="c",
        execution_id="e",
        run_id="r",
        input_dir=in_dir,
        output_dir=out_dir,
        scratch_dir=scr_dir,
        events_file=events_file,
        network_mode="internal",
        internal_network_name="mahacata-net-abc",
    )
    assert "--network" in int_cmd and "mahacata-net-abc" in int_cmd

    colon_dir = tmp_path / "bad:colon"
    colon_dir.mkdir()
    with pytest.raises(RunSettingError, match="disallowed bind-mount"):
        build_docker_run_command(
            image="img:1",
            entrypoint=("python",),
            container_name="c",
            execution_id="e",
            run_id="r",
            input_dir=colon_dir,
            output_dir=out_dir,
            scratch_dir=scr_dir,
            events_file=events_file,
        )
    sym_events = tmp_path / "sym_events.ndjson"
    sym_events.symlink_to(events_file)
    with pytest.raises(RunSettingError, match="must not be a symlink"):
        build_docker_run_command(
            image="img:1",
            entrypoint=("python",),
            container_name="c",
            execution_id="e",
            run_id="r",
            input_dir=in_dir,
            output_dir=out_dir,
            scratch_dir=scr_dir,
            events_file=sym_events,
        )
    with pytest.raises(RunSettingError, match="must be a regular file"):
        build_docker_run_command(
            image="img:1",
            entrypoint=("python",),
            container_name="c",
            execution_id="e",
            run_id="r",
            input_dir=in_dir,
            output_dir=out_dir,
            scratch_dir=scr_dir,
            events_file=in_dir,
        )
    with pytest.raises(RunSettingError, match="invalid container extra_env key"):
        build_docker_run_command(
            image="img:1",
            entrypoint=("python",),
            container_name="c",
            execution_id="e",
            run_id="r",
            input_dir=in_dir,
            output_dir=out_dir,
            scratch_dir=scr_dir,
            events_file=events_file,
            extra_env={"LD_PRELOAD=x": "1"},
        )
    with pytest.raises(RunSettingError, match="invalid container cpu_limit"):
        build_docker_run_command(
            image="img:1",
            entrypoint=("python",),
            container_name="c",
            execution_id="e",
            run_id="r",
            input_dir=in_dir,
            output_dir=out_dir,
            scratch_dir=scr_dir,
            events_file=events_file,
            cpu_limit="0",
        )
    with pytest.raises(RunSettingError, match="invalid container name"):
        build_docker_run_command(
            image="img:1",
            entrypoint=("python",),
            container_name="--privileged",
            execution_id="e",
            run_id="r",
            input_dir=in_dir,
            output_dir=out_dir,
            scratch_dir=scr_dir,
            events_file=events_file,
        )
    from provrun.docker_orchestrator import _validate_mount_path

    with pytest.raises(RunSettingError, match="must not be a symlink"):
        _validate_mount_path(sym_events, label="events_file", reject_symlink=True)


def test_run_container_worker_end_to_end_timeout_errors_and_uid_permissions(tmp_path: Path) -> None:
    """Exercise run_container_worker via fake docker shim: success, policy checks, UID chmod, timeout, crash, abort."""
    cat = _make_catalog(tmp_path)
    _seed_default_exp(cat, "acme", "finance", "dev")
    _seed_default_exp(cat, "acme", "finance", "staging")
    shim, state_dir = _write_fake_docker_shim(tmp_path)
    store = open_store(f"sqlite:///{tmp_path / 'evidence.db'}")
    runs_root = tmp_path / "runs"

    # Copy financial_analysis worker into a local dir and stage acme_annual_report.txt.
    code_dir = tmp_path / "fin_code"
    code_dir.mkdir()
    shutil.copy(FINANCE_EXAMPLE / "worker.py", code_dir / "worker.py")
    other_uid = "65534:65534" if os.getuid() != 65534 else "65533:65533"

    manifest = CodeManifest(
        kind="workflow",
        name="financial-analysis-v1",
        uri="code+pkg://acme/finance/dev/financial-analysis-v1",
        pinned_uri="code+pkg://acme/finance/dev/financial-analysis-v1?at=commit:abc",
        source=CodeSource(repo="code+pkg://acme/finance/dev/financial-analysis-v1", commit="a" * 40, lockfile=""),
        container=ContainerRuntime(
            image=f"ghcr.io/acme/financial-analysis@{DIGEST_A}",
            entrypoint=("python", "-m", "worker"),
            attestation="mounted_source",
            user=other_uid,
        ),
    )

    def _open_ctx_and_run(mode: str = "strict") -> tuple[RunContext, RunSpec]:
        """Open a RunContext and stage acme_annual_report.txt into input_dir."""
        ctx = RunContext.open(
            org="acme",
            domain="finance",
            env="staging" if mode == "strict" else "dev",
            actor="alice",
            broker=ResourceBroker([], physical_schemes=cat.stores.keys()),
            resolver=ProvcatResolver(cat),
            runs_root=runs_root,
            store=store,
            mode=mode,
        )
        in_dir = ctx.folder / "input"
        out_dir = ctx.folder / "output"
        scr_dir = ctx.folder / "scratch"
        for d in (in_dir, out_dir, scr_dir):
            d.mkdir(parents=True, exist_ok=True)
        shutil.copy(FINANCE_EXAMPLE / "data" / "acme_annual_report.txt", in_dir / "acme_annual_report.txt")
        run = RunSpec(
            run_id=ctx.run_id,
            inputs=(),
            input_dir=in_dir,
            output_dir=out_dir,
            scratch_dir=scr_dir,
        )
        return ctx, run

    # 1. Successful strict container execution with different container UID -> permissions restored in finally.
    ctx, run = _open_ctx_and_run("strict")
    seen_events: list[dict[str, Any]] = []
    pol = ProfilePolicy(
        network_mode="none",
        allowed_runtimes=("single_container",),
        allowed_image_registries=("ghcr.io/acme",),
    )
    try:
        res = asyncio.run(
            run_container_worker(
                ctx,
                run,
                WorkerRequest(run_id=ctx.run_id, prompt="analyze acme"),
                manifest=manifest,
                code_dir=code_dir,
                mode="strict",
                profile=pol,
                network_mode="none",
                on_event=seen_events.append,
                docker_bin=str(shim),
            )
        )
        assert res.runtime == "single_container"
        assert res.exit_code == 0
        assert res.events_imported == 2
        assert len(seen_events) == 2
        assert res.data is not None and res.data["ratios"]["gross_margin_pct"] == 37.2
        assert res.data["ratios"]["yoy_growth_pct"] == 12.0
        # Verify output_dir permissions were tightened back to 0o755 and events_dir stays 0o700 (MUST-FIX #5).
        assert stat.S_IMODE(run.output_dir.stat().st_mode) == 0o755
        assert stat.S_IMODE((ctx.folder / "worker_events").stat().st_mode) == 0o700

        # 1b. Ephemeral --internal Docker network creation & cleanup (MUST-FIX #4) + strict profile requirement.
        int_pol = ProfilePolicy(
            network_mode="internal",
            allowed_runtimes=("single_container",),
            allowed_image_registries=("ghcr.io/acme",),
        )
        res_int = asyncio.run(
            run_container_worker(
                ctx,
                run,
                WorkerRequest(run_id=ctx.run_id, prompt="analyze acme"),
                manifest=manifest,
                code_dir=code_dir,
                mode="strict",
                profile=int_pol,
                network_mode="internal",
                docker_bin=str(shim),
            )
        )
        assert res_int.exit_code == 0
        with pytest.raises(RunSettingError, match="requires a governance profile"):
            asyncio.run(
                run_container_worker(
                    ctx,
                    run,
                    WorkerRequest(run_id=ctx.run_id, prompt="x"),
                    manifest=manifest,
                    code_dir=code_dir,
                    mode="strict",
                    profile=None,
                    network_mode="internal",
                    docker_bin=str(shim),
                )
            )
        (state_dir / "fail_net_create").write_text("1", encoding="utf-8")
        with pytest.raises(ProvrunError, match="failed to create --internal"):
            asyncio.run(
                run_container_worker(
                    ctx,
                    run,
                    WorkerRequest(run_id=ctx.run_id, prompt="x"),
                    manifest=manifest,
                    code_dir=code_dir,
                    mode="lenient",
                    network_mode="internal",
                    docker_bin=str(shim),
                )
            )
        (state_dir / "fail_net_create").unlink()

        # 1c. PermissionError when reading container-written output raises clear ProvrunError (MUST-FIX #5).
        import provrun.docker_orchestrator as _do_mod

        orig_collect = _do_mod.collect_worker_output

        def _deny_collect(*_a: Any, **_kw: Any) -> Any:
            """Simulate unreadable container-UID output file."""
            raise PermissionError("owned by uid 1000")

        _do_mod.collect_worker_output = _deny_collect  # type: ignore[assignment]
        try:
            with pytest.raises(ProvrunError, match="cannot read container output"):
                asyncio.run(
                    run_container_worker(
                        ctx,
                        run,
                        WorkerRequest(run_id=ctx.run_id, prompt="x"),
                        manifest=manifest,
                        code_dir=code_dir,
                        mode="lenient",
                        docker_bin=str(shim),
                    )
                )
        finally:
            _do_mod.collect_worker_output = orig_collect  # type: ignore[assignment]
    finally:
        ctx.finish("completed")

    # 2. Policy violations & missing container section & docker preflight failure.
    ctx2, run2 = _open_ctx_and_run("strict")
    try:
        no_ct = CodeManifest(
            kind="workflow",
            name="no-ct",
            source=manifest.source,
            local_uv=LocalUvRuntime(entrypoint=("python", "-m", "worker")),
        )
        with pytest.raises(RunSettingError, match="no runtime.container"):
            asyncio.run(
                run_container_worker(
                    ctx2, run2, WorkerRequest(run_id=ctx2.run_id, prompt="x"), manifest=no_ct, docker_bin=str(shim)
                )
            )
        with pytest.raises(RunSettingError, match="profile policy forbids network_mode"):
            asyncio.run(
                run_container_worker(
                    ctx2,
                    run2,
                    WorkerRequest(run_id=ctx2.run_id, prompt="x"),
                    manifest=manifest,
                    code_dir=code_dir,
                    profile=pol,
                    network_mode="host",
                    docker_bin=str(shim),
                )
            )
        bad_reg = ProfilePolicy(allowed_image_registries=("docker.io/other",))
        with pytest.raises(RunSettingError, match="forbids container image"):
            asyncio.run(
                run_container_worker(
                    ctx2,
                    run2,
                    WorkerRequest(run_id=ctx2.run_id, prompt="x"),
                    manifest=manifest,
                    code_dir=code_dir,
                    profile=bad_reg,
                    docker_bin=str(shim),
                )
            )
        (state_dir / "fail_info").write_text("1", encoding="utf-8")
        with pytest.raises(ProvrunError, match="docker preflight failed"):
            asyncio.run(
                run_container_worker(
                    ctx2,
                    run2,
                    WorkerRequest(run_id=ctx2.run_id, prompt="x"),
                    manifest=manifest,
                    code_dir=code_dir,
                    mode="lenient",
                    docker_bin=str(shim),
                )
            )
        (state_dir / "fail_info").unlink()

        # 3. Non-zero exit captures stderr.
        (state_dir / "exit_nonzero").write_text("container boom\n", encoding="utf-8")
        with pytest.raises(ProvrunError, match="exited with code 42: container boom"):
            asyncio.run(
                run_container_worker(
                    ctx2,
                    run2,
                    WorkerRequest(run_id=ctx2.run_id, prompt="x"),
                    manifest=manifest,
                    code_dir=code_dir,
                    mode="lenient",
                    docker_bin=str(shim),
                )
            )
        (state_dir / "exit_nonzero").unlink()

        # 4. Timeout force-removes the container and raises ProvrunError.
        (state_dir / "hang_seconds").write_text("30", encoding="utf-8")
        with pytest.raises(ProvrunError, match="timed out"):
            asyncio.run(
                run_container_worker(
                    ctx2,
                    run2,
                    WorkerRequest(run_id=ctx2.run_id, prompt="x"),
                    manifest=manifest,
                    code_dir=code_dir,
                    mode="lenient",
                    timeout=0.15,
                    docker_bin=str(shim),
                )
            )

        # 5. External cancellation also force-removes container cleanly.
        async def _cancel_mid_run() -> None:
            """Launch container worker and cancel its asyncio task mid-flight."""
            task = asyncio.create_task(
                run_container_worker(
                    ctx2,
                    run2,
                    WorkerRequest(run_id=ctx2.run_id, prompt="x"),
                    manifest=manifest,
                    code_dir=code_dir,
                    mode="lenient",
                    timeout=30.0,
                    docker_bin=str(shim),
                )
            )
            await asyncio.sleep(0.1)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

        asyncio.run(_cancel_mid_run())
        (state_dir / "hang_seconds").unlink()
    finally:
        ctx2.finish("completed")


def test_local_docker_orchestrator_lifecycle_cancel_reconcile_and_leases(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Exercise LocalDockerOrchestrator submit, status, list, stream_events, cancel, wait, reconcile, and leases."""
    shim, state_dir = _write_fake_docker_shim(tmp_path)
    exec_db = tmp_path / "executions.db"
    store = SqliteExecutionStore(exec_db)
    sm = LocalEnvSecretsManager(environ={"DEMO_KEY": "s3cr3t"})
    orch = LocalDockerOrchestrator(
        store,
        work_dir=tmp_path / "work",
        secrets_manager=sm,
        docker_bin=str(shim),
    )
    assert orch.storage_roots() == ((tmp_path / "work").resolve(),)

    # Default constructor path when store has no storage_dir or default db.
    default_orch = LocalDockerOrchestrator(environ={"PROVEVI_EXECUTIONS_DB": str(tmp_path / "def.db")})
    assert default_orch.work_dir == (tmp_path / "executions").resolve()

    class _NoDirStore(SqliteExecutionStore):
        def storage_dir(self) -> Path | None:
            """Simulate a non-local store with no local storage_dir."""
            return None

    nodir_orch = LocalDockerOrchestrator(
        _NoDirStore(tmp_path / "nd.db"),
        environ={"PROVEVI_EXECUTIONS_DB": str(tmp_path / "nd.db")},
    )
    assert nodir_orch.work_dir == (tmp_path / "executions").resolve()

    rs = RunSettings(org="acme", domain="finance", env="dev", actor="alice")
    node = DagNodePlan(node_id="n1", setup_name="s1", question_id="q1")

    # Plan validation failures: wrong topology, strict unpinned image, policy denial, missing callable_fn.
    bad_topo = ExecutionPlan(kind="single_run", run_settings=rs, nodes=(node,), runtime_config=RuntimeConfig())
    with pytest.raises(RunSettingError, match="single_container"):
        asyncio.run(orch.submit(bad_topo, callable_fn=lambda: asyncio.sleep(0)))

    strict_rs = RunSettings(org="acme", domain="finance", env="prod", actor="alice")
    unpinned_plan = ExecutionPlan(
        kind="single_run",
        run_settings=strict_rs,
        nodes=(node,),
        runtime_config=RuntimeConfig(topology="single_container", image="ghcr.io/acme/w:latest"),
    )
    with pytest.raises(RunSettingError, match="digest-pinned"):
        asyncio.run(orch.submit(unpinned_plan, callable_fn=lambda: asyncio.sleep(0)))

    pol_plan = ExecutionPlan(
        kind="single_run",
        run_settings=rs,
        nodes=(node, DagNodePlan(node_id="n2", setup_name="s2", question_id="q2")),
        runtime_config=RuntimeConfig(topology="single_container", image=f"ghcr.io/acme/w@{DIGEST_A}"),
        profile=ProfilePolicy(per_node_isolation=True),
    )
    with pytest.raises(RunSettingError, match="per_node_isolation"):
        asyncio.run(orch.submit(pol_plan, callable_fn=lambda: asyncio.sleep(0)))

    reg_plan = ExecutionPlan(
        kind="single_run",
        run_settings=rs,
        nodes=(node,),
        runtime_config=RuntimeConfig(topology="single_container", image=f"docker.io/evil/w@{DIGEST_A}"),
        profile=ProfilePolicy(allowed_image_registries=("ghcr.io/acme",)),
    )
    with pytest.raises(RunSettingError, match="forbids container image"):
        asyncio.run(orch.submit(reg_plan, callable_fn=lambda: asyncio.sleep(0)))

    # MUST-FIX #2 & #6: strict non-none network without profile & allowed_image_registries without image fail closed.
    strict_net_plan = ExecutionPlan(
        kind="single_run",
        run_settings=strict_rs,
        nodes=(node,),
        runtime_config=RuntimeConfig(topology="single_container", network_mode="host"),
    )
    with pytest.raises(RunSettingError, match="requires a governance profile"):
        asyncio.run(orch.submit(strict_net_plan, callable_fn=lambda: asyncio.sleep(0)))

    missing_img_plan = ExecutionPlan(
        kind="single_run",
        run_settings=rs,
        nodes=(node,),
        runtime_config=RuntimeConfig(topology="single_container", image=None),
        profile=ProfilePolicy(allowed_image_registries=("ghcr.io/acme",)),
    )
    with pytest.raises(RunSettingError, match="requires an explicit runtime_config.image"):
        asyncio.run(orch.submit(missing_img_plan, callable_fn=lambda: asyncio.sleep(0)))

    good_plan = ExecutionPlan(
        kind="single_run",
        run_settings=rs,
        nodes=(node,),
        runtime_config=RuntimeConfig(
            topology="single_container",
            image=f"ghcr.io/acme/w@{DIGEST_A}",
            credential_refs=("env:DEMO_KEY",),
        ),
    )
    with pytest.raises(RunSettingError, match="requires callable_fn"):
        asyncio.run(orch.submit(good_plan))

    # Submit error after lease resolution revokes leases cleanly (MUST-FIX #3).
    class _FailUpsertStore(SqliteExecutionStore):
        def upsert(self, handle: Any) -> None:
            """Simulate SQLite failure after leases are acquired."""
            raise RuntimeError("db locked")

    fail_orch = LocalDockerOrchestrator(_FailUpsertStore(tmp_path / "fail_up.db"), secrets_manager=sm)
    with pytest.raises(RuntimeError, match="db locked"):
        asyncio.run(fail_orch.submit(good_plan, callable_fn=lambda: asyncio.sleep(0)))
    assert good_plan.execution_id not in fail_orch._leases

    # Secret lease failure revokes earlier leases cleanly.
    bad_cred_plan = ExecutionPlan(
        kind="single_run",
        run_settings=rs,
        nodes=(node,),
        runtime_config=RuntimeConfig(
            topology="single_container",
            credential_refs=("env:DEMO_KEY", "env:MISSING_KEY"),
        ),
    )
    with pytest.raises(Exception, match="MISSING_KEY"):
        asyncio.run(orch.submit(bad_cred_plan, callable_fn=lambda: asyncio.sleep(0)))

    # Complete lifecycle: submit -> stream_events -> wait -> list -> status.
    async def _run_lifecycle() -> None:
        """Verify completed, failed, and cancelled execution lifecycles."""
        handle = await orch.submit(good_plan, callable_fn=lambda: asyncio.sleep(0.02, result={"run_id": "run-123"}))
        events = [ev async for ev in orch.stream_events(handle)]
        assert any(ev["type"] == "execution_started" for ev in events)
        assert any(ev["type"] == "execution_completed" for ev in events)
        out = await orch.wait(handle)
        assert out.handle.status == "completed"
        assert out.result == {"run_id": "run-123"}
        assert out.handle.run_ids == ("run-123",)
        listed = await orch.list_executions(status="completed", kind="single_run")
        assert any(h.execution_id == handle.execution_id for h in listed)
        # Cancel on already terminal handle is a no-op.
        same = await orch.cancel(handle)
        assert same.status == "completed"

        # Failure path.
        fail_plan = ExecutionPlan(
            kind="single_run",
            run_settings=rs,
            nodes=(node,),
            runtime_config=RuntimeConfig(topology="single_container"),
        )

        async def _boom() -> None:
            """Raise a deterministic error to test failed execution persistence."""
            raise RuntimeError("boom")

        fh = await orch.submit(fail_plan, callable_fn=_boom)
        fout = await orch.wait(fh)
        assert fout.handle.status == "failed" and "RuntimeError: boom" in (fout.error or "")

        # Cancel path (both CancelledError and exception-during-cancel race).
        cancel_plan = ExecutionPlan(
            kind="single_run",
            run_settings=rs,
            nodes=(node,),
            runtime_config=RuntimeConfig(topology="single_container"),
        )
        (state_dir / "live_containers.json").write_text(
            json.dumps(
                [
                    {
                        "id": "cid-cancel",
                        "labels": {
                            DOCKER_LABEL_MANAGED: "true",
                            DOCKER_LABEL_EXECUTION_ID: cancel_plan.execution_id,
                        },
                    }
                ]
            ),
            encoding="utf-8",
        )
        ch = await orch.submit(cancel_plan, callable_fn=lambda: asyncio.sleep(10))
        await asyncio.sleep(0.02)
        cancelled = await orch.cancel(ch)
        assert cancelled.status == "cancelled"

        # Cancel path where callable raises an error because docker stop killed its subprocess.
        cancel_err_plan = ExecutionPlan(
            kind="single_run",
            run_settings=rs,
            nodes=(node,),
            runtime_config=RuntimeConfig(topology="single_container"),
        )
        gate = asyncio.Event()

        async def _raise_when_stopped() -> None:
            """Simulate docker run exiting non-zero right as cancel() stops the container."""
            await gate.wait()
            raise ProvrunError("container killed 137")

        ceh = await orch.submit(cancel_err_plan, callable_fn=_raise_when_stopped)
        orch._cancelling.add(ceh.execution_id)
        gate.set()
        ce_out = await orch.wait(ceh)
        assert ce_out.handle.status == "cancelled"

        # R2 MUST-FIX #2: callable returning RunOutcome(status='failed') marks handle 'failed' (exit_code=1),
        # and returning RunOutcome(status='failed') while _cancelling marks handle 'cancelled' (not 'completed').
        class _FakeOutcome:
            def __init__(self, status: str, error: Exception | None = None) -> None:
                self.status = status
                self.error = error
                self.run_id = "run-fake-outcome"

            def to_dict(self) -> dict[str, Any]:
                """Return summary dict like RunOutcome."""
                return {"run_id": self.run_id, "status": self.status, "error": str(self.error) if self.error else None}

        fail_out_plan = ExecutionPlan(
            kind="single_run",
            run_settings=rs,
            nodes=(node,),
            runtime_config=RuntimeConfig(topology="single_container"),
        )
        foh = await orch.submit(
            fail_out_plan,
            callable_fn=lambda: asyncio.sleep(0.01, result=_FakeOutcome("failed", RuntimeError("worker crashed"))),
        )
        fo_res = await orch.wait(foh)
        assert fo_res.handle.status == "failed"
        assert fo_res.handle.exit_code == 1
        assert "worker crashed" in (fo_res.error or "")

        cancel_out_plan = ExecutionPlan(
            kind="single_run",
            run_settings=rs,
            nodes=(node,),
            runtime_config=RuntimeConfig(topology="single_container"),
        )
        gate2 = asyncio.Event()

        async def _return_failed_on_stop() -> Any:
            """Return RunOutcome(status='failed') when docker stop triggers container exit."""
            await gate2.wait()
            return _FakeOutcome("failed", ProvrunError("container stopped"))

        coh = await orch.submit(cancel_out_plan, callable_fn=_return_failed_on_stop)
        orch._cancelling.add(coh.execution_id)
        gate2.set()
        co_res = await orch.wait(coh)
        assert co_res.handle.status == "cancelled"
        co_events = [ev["type"] async for ev in orch.stream_events(coh)]
        assert "execution_cancelled" in co_events
        assert "execution_completed" not in co_events

        # Wait handles external cancellation of caller while shielding underlying task, and wait-without-task polling.
        poll_plan = ExecutionPlan(
            kind="single_run",
            run_settings=rs,
            nodes=(node,),
            runtime_config=RuntimeConfig(topology="single_container"),
        )
        ph = await orch.submit(poll_plan, callable_fn=lambda: asyncio.sleep(0.05, result={"ok": True}))
        waiter = asyncio.create_task(orch.wait(ph))
        await asyncio.sleep(0.01)
        waiter.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiter
        pout = await orch.wait(ph)
        assert pout.handle.status == "completed"

        # status() missing ID raises ProvrunError.
        with pytest.raises(ProvrunError, match="not found"):
            await orch.status("exec-does-not-exist")

    asyncio.run(_run_lifecycle())

    # Reconcile: empty candidates -> []; startup grace skips fresh handles; live kept; dead -> failed;
    # cancel_requested -> cancelled (MUST-FIX #3).
    assert asyncio.run(orch.reconcile()) == []
    from provrun.orchestrator import ExecutionHandle, _utc_now

    fresh_h = ExecutionHandle(
        execution_id="exec-fresh-grace",
        kind="single_run",
        orchestrator_name=orch.name,
        topology="single_container",
        status="running",
        requested_by="alice",
        started_at=_utc_now(),
    )
    live_h = ExecutionHandle(
        execution_id="exec-live-orphan",
        kind="single_run",
        orchestrator_name=orch.name,
        topology="single_container",
        status="running",
        requested_by="alice",
        started_at="2020-01-01T00:00:00.000000Z",
    )
    dead_log = tmp_path / "work" / "exec-dead-orphan.events.jsonl"
    dead_h = ExecutionHandle(
        execution_id="exec-dead-orphan",
        kind="single_run",
        orchestrator_name=orch.name,
        topology="single_container",
        status="running",
        requested_by="alice",
        event_log_path=str(dead_log),
        started_at="2020-01-01T00:00:00.000000Z",
    )
    cancel_req_log = tmp_path / "work" / "exec-cancel-req.events.jsonl"
    cancel_req_h = ExecutionHandle(
        execution_id="exec-cancel-req",
        kind="single_run",
        orchestrator_name=orch.name,
        topology="single_container",
        status="running",
        requested_by="alice",
        event_log_path=str(cancel_req_log),
        started_at=_utc_now(),
        metadata={"cancel_requested": True},
    )
    for h in (fresh_h, live_h, dead_h, cancel_req_h):
        store.upsert(h)
    (state_dir / "live_containers.json").write_text(
        json.dumps(
            [
                {
                    "id": "cid-live",
                    "labels": {
                        DOCKER_LABEL_MANAGED: "true",
                        DOCKER_LABEL_EXECUTION_ID: "exec-live-orphan",
                    },
                }
            ]
        ),
        encoding="utf-8",
    )
    reconciled = asyncio.run(orch.reconcile())
    assert {h.execution_id for h in reconciled} == {"exec-dead-orphan", "exec-cancel-req"}
    assert store.get("exec-dead-orphan").status == "failed"
    assert store.get("exec-cancel-req").status == "cancelled"
    assert store.get("exec-fresh-grace").status == "running"
    assert store.get("exec-live-orphan").status == "running"
    assert "execution_failed" in dead_log.read_text(encoding="utf-8")
    assert "execution_cancelled" in cancel_req_log.read_text(encoding="utf-8")

    # Cross-process cancel emits execution_cancelled event and fails cleanly on docker ps/rm errors.
    xproc_log = tmp_path / "work" / "exec-xproc.events.jsonl"
    store.upsert(
        ExecutionHandle(
            execution_id="exec-xproc",
            kind="single_run",
            orchestrator_name=orch.name,
            topology="single_container",
            status="running",
            requested_by="alice",
            event_log_path=str(xproc_log),
        )
    )
    xc = asyncio.run(orch.cancel("exec-xproc"))
    assert xc.status == "cancelled"
    assert "execution_cancelled" in xproc_log.read_text(encoding="utf-8")

    # Reconcile error path when docker ps fails + _stop_containers_by_label ps/rm failure raises ProvrunError.
    (state_dir / "fail_ps").write_text("1", encoding="utf-8")
    with pytest.raises(ProvrunError, match="docker reconcile query failed"):
        asyncio.run(orch.reconcile(grace_seconds=0))
    with pytest.raises(ProvrunError, match="docker cancel query failed"):
        orch._stop_containers_by_label("exec-live-orphan")
    (state_dir / "fail_ps").unlink()

    (state_dir / "fail_rm").write_text("1", encoding="utf-8")
    with pytest.raises(ProvrunError, match="docker rm failed"):
        orch._stop_containers_by_label("exec-live-orphan")
    (state_dir / "fail_rm").unlink()

    monkeypatch.setattr(shutil, "which", lambda _name: None)
    no_bin_orch = LocalDockerOrchestrator(store, docker_bin=None)
    with pytest.raises(ProvrunError, match="docker binary not found"):
        no_bin_orch._resolve_docker_bin()

    # Cross-process wait() reconciles orphaned container immediately instead of hanging forever (MUST-FIX #3).
    (state_dir / "live_containers.json").write_text("[]", encoding="utf-8")
    dead_wait_res = asyncio.run(orch.wait("exec-live-orphan"))
    assert dead_wait_res.handle.status == "failed"

    # Cross-process wait() polling when container is still live and transitions to completed via store.
    store.upsert(
        ExecutionHandle(
            execution_id="exec-live-poll",
            kind="single_run",
            orchestrator_name=orch.name,
            topology="single_container",
            status="running",
            requested_by="alice",
            started_at=_utc_now(),
        )
    )

    async def _wait_external() -> None:
        """Verify wait() polls ExecutionStore when the handle is within grace and finishes externally."""

        async def _finish_soon() -> None:
            """Flip exec-live-poll to completed after a brief delay."""
            await asyncio.sleep(0.06)
            store.update_status("exec-live-poll", "completed")

        finisher = asyncio.create_task(_finish_soon())
        res = await orch.wait("exec-live-poll")
        await finisher
        assert res.handle.status == "completed"

    asyncio.run(_wait_external())


def test_runner_cli_and_jobs_api_single_container_paths(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Exercise runner.py, WorkflowBackend, provr CLI (--runtime docker, --dry-run, --isolated), and cosign skip."""
    cat = _make_catalog(tmp_path)
    _seed_default_exp(cat, "acme", "finance", "dev")
    _seed_default_exp(cat, "acme", "finance", "staging")
    shim, state_dir = _write_fake_docker_shim(tmp_path)
    store_uri = f"sqlite:///{tmp_path / 'ev.db'}"
    store = open_store(store_uri)
    runs_root = tmp_path / "runs"

    # Write acme_annual_report.txt into data:// and financial-analysis-v1 into code+pkg://
    fs = cat.fs(register=False)
    report_uri = "data://acme/finance/dev/reports/acme_annual_report.txt"
    fs.write_bytes(report_uri, (FINANCE_EXAMPLE / "data" / "acme_annual_report.txt").read_bytes())
    fs.commit("data://acme/finance/dev/reports", "seed report")

    pkg_uri = "code+pkg://acme/finance/dev/financial-analysis-v1"
    fs.write_bytes(f"{pkg_uri}/worker.py", (FINANCE_EXAMPLE / "worker.py").read_bytes())
    src_commit_uri = fs.commit(pkg_uri, "seed worker source")
    src_commit = src_commit_uri.split("at=commit:", 1)[1]

    manifest_ms = CodeManifest(
        kind="workflow",
        name="financial-analysis-v1",
        source=CodeSource(repo=pkg_uri, commit=src_commit, subdir=".", lockfile=""),
        local_uv=LocalUvRuntime(entrypoint=("python", "-m", "worker"), sandbox="none"),
        container=ContainerRuntime(
            image=f"ghcr.io/acme/financial-analysis@{DIGEST_A}",
            entrypoint=("python", "-m", "worker"),
            attestation="mounted_source",
            user=f"{os.getuid()}:{os.getgid()}",
        ),
    )
    pinned_pkg, _ = write_code_pkg(cat, pkg_uri, manifest_ms)

    # 1. Run via run_agent(..., runtime="docker") -> normalized to single_container, records container metadata!
    backend = WorkflowBackend(docker_bin=str(shim))
    out = asyncio.run(
        run_agent(
            AgentSpec(
                name="fin-docker",
                backend="workflow",
                model=pinned_pkg,
                prompt="Extract FY2025 Acme financial ratios.",
                inputs=[InputSpec(uri=report_uri, name="acme_annual_report.txt")],
            ),
            catalog=cat,
            org="acme",
            domain="finance",
            env="dev",
            actor="alice",
            runs_root=runs_root,
            store=store,
            bundle_scheme="run",
            backend=backend,
            runtime="docker",
            image_digest=DIGEST_A,
        )
    )
    assert out.status == "completed", out.error
    rep = verify_run(out.folder, catalog=cat, store=store, require_bundle=True)
    assert rep.ok, rep.problems
    from provrun import read_events

    created_ev = read_events(out.folder / "evidence")[0]
    created_data = created_ev.data
    assert created_data["runtime"] == "single_container"
    assert created_data["container_image"] == f"ghcr.io/acme/financial-analysis@{DIGEST_A}"
    assert created_data["image_digest"] == DIGEST_A
    resp_json = json.loads((out.folder / "output" / "response.json").read_text(encoding="utf-8"))
    assert resp_json["company"] == "ACME WIDGETS INCORPORATED"
    assert resp_json["ratios"]["gross_margin_pct"] == 37.2

    # 2. Explicit image_digest conflict & fabricated image_digest on unpinned image raise RunSettingError (MUST-FIX #6).
    with pytest.raises(RunSettingError, match="conflicts with container image digest"):
        asyncio.run(
            run_agent(
                AgentSpec(
                    name="fin-bad-digest",
                    backend="workflow",
                    model=pinned_pkg,
                    prompt="x",
                    inputs=[InputSpec(uri=report_uri, name="acme_annual_report.txt")],
                ),
                catalog=cat,
                org="acme",
                domain="finance",
                env="dev",
                actor="alice",
                runs_root=runs_root,
                store=store,
                backend=backend,
                runtime="single_container",
                image_digest=DIGEST_B,
            )
        )
    unpinned_pkg_uri = "code+pkg://acme/finance/dev/fin-unpinned"
    unpinned_pkg_pin, _ = write_code_pkg(
        cat,
        unpinned_pkg_uri,
        CodeManifest(
            kind="workflow",
            name="fin-unpinned",
            source=CodeSource(repo=pkg_uri, commit=src_commit, subdir=".", lockfile=""),
            container=ContainerRuntime(image="mahacata/fin:local", entrypoint=("python", "-m", "worker")),
        ),
    )
    with pytest.raises(RunSettingError, match="not SHA-256 digest-pinned"):
        asyncio.run(
            run_agent(
                AgentSpec(
                    name="fin-unpinned-digest",
                    backend="workflow",
                    model=unpinned_pkg_pin,
                    prompt="x",
                    inputs=[InputSpec(uri=report_uri, name="acme_annual_report.txt")],
                ),
                catalog=cat,
                org="acme",
                domain="finance",
                env="dev",
                actor="alice",
                runs_root=runs_root,
                store=store,
                backend=backend,
                runtime="docker",
                image_digest=DIGEST_A,
            )
        )

    # settings["runtime"] checks, strict network_mode without profile, and non-code-pkg docker (MUST-FIX #2/#6).
    with pytest.raises(RunSettingError, match="agent.settings\\['runtime'\\] must be a non-empty string"):
        asyncio.run(
            run_agent(
                AgentSpec(
                    name="bad-rt-type", backend="workflow", model=pinned_pkg, prompt="x", settings={"runtime": 42}
                ),
                catalog=cat,
                org="acme",
                domain="finance",
                env="dev",
                actor="alice",
                runs_root=runs_root,
            )
        )
    with pytest.raises(RunSettingError, match="agent.settings\\['runtime'\\] must be one of"):
        asyncio.run(
            run_agent(
                AgentSpec(
                    name="bad-rt-val", backend="workflow", model=pinned_pkg, prompt="x", settings={"runtime": "podman"}
                ),
                catalog=cat,
                org="acme",
                domain="finance",
                env="dev",
                actor="alice",
                runs_root=runs_root,
            )
        )
    with pytest.raises(RunSettingError, match="conflicts with agent.settings\\['runtime'\\]"):
        asyncio.run(
            run_agent(
                AgentSpec(
                    name="rt-conflict", backend="workflow", model=pinned_pkg, prompt="x", settings={"runtime": "bwrap"}
                ),
                catalog=cat,
                org="acme",
                domain="finance",
                env="dev",
                actor="alice",
                runs_root=runs_root,
                runtime="docker",
            )
        )
    with pytest.raises(RunSettingError, match="requires a governance profile"):
        asyncio.run(
            run_agent(
                AgentSpec(
                    name="strict-net",
                    backend="workflow",
                    model=pinned_pkg,
                    prompt="x",
                    settings={"network_mode": "host"},
                ),
                catalog=cat,
                org="acme",
                domain="finance",
                env="staging",
                actor="alice",
                runs_root=runs_root,
                mode="strict",
            )
        )
    with pytest.raises(RunSettingError, match="requires a code\\+pkg:// manifest"):
        asyncio.run(
            run_agent(
                AgentSpec(name="non-code-ct", backend="litellm", model="gpt-4o-mini", prompt="x"),
                catalog=cat,
                org="acme",
                domain="finance",
                env="dev",
                actor="alice",
                runs_root=runs_root,
                runtime="docker",
            )
        )

    # R2 MUST-FIX #3: broker denial on code+pkg:// with runtime="docker" records access_denied evidence
    # instead of raising RunSettingError before RunContext.open.
    denied_out = asyncio.run(
        run_agent(
            AgentSpec(name="fin-denied", backend="workflow", model=pinned_pkg, prompt="x"),
            catalog=cat,
            org="acme",
            domain="finance",
            env="dev",
            actor="alice",
            broker=ResourceBroker([], physical_schemes=cat.stores.keys()),
            runs_root=runs_root,
            store=store,
            backend=backend,
            runtime="docker",
        )
    )
    assert denied_out.status == "failed"
    denied_events = [ev.type for ev in read_events(denied_out.folder / "evidence")]
    assert "access_denied" in denied_events

    # 3. Dirty --code-dir + runtime="docker" in lenient mode works and records code_dirty + container_image.
    dirty_dir = tmp_path / "dirty_fin"
    dirty_dir.mkdir()
    shutil.copy(FINANCE_EXAMPLE / "worker.py", dirty_dir / "worker.py")
    (dirty_dir / "code.yaml").write_text(yaml.safe_dump(manifest_ms.to_dict(), sort_keys=False), encoding="utf-8")
    dirty_out = asyncio.run(
        run_agent(
            AgentSpec(
                name="fin-dirty-docker",
                backend="workflow",
                model="workflow:ignored-with-code-dir",
                prompt="x",
                inputs=[InputSpec(uri=report_uri, name="acme_annual_report.txt")],
            ),
            catalog=cat,
            org="acme",
            domain="finance",
            env="dev",
            actor="alice",
            runs_root=runs_root,
            store=store,
            backend=backend,
            runtime="docker",
            code_dir=dirty_dir,
        )
    )
    assert dirty_out.status == "completed", dirty_out.error

    # 4. Attestation=cosign skips catalog.snapshot(src_uri) and defaults to single_container in strict mode!
    staging_report_uri = "data://acme/finance/staging/reports/acme_annual_report.txt"
    fs.write_bytes(staging_report_uri, (FINANCE_EXAMPLE / "data" / "acme_annual_report.txt").read_bytes())
    fs.commit("data://acme/finance/staging/reports", "seed staging report")

    cosign_uri = "code+pkg://acme/finance/staging/fin-cosign"
    manifest_cosign = CodeManifest(
        kind="workflow",
        name="fin-cosign",
        source=CodeSource(repo="code+pkg://acme/finance/staging/nonexistent-src", commit="a" * 40, lockfile=""),
        local_uv=LocalUvRuntime(entrypoint=("python", "-m", "worker"), sandbox="bwrap"),
        container=ContainerRuntime(
            image=f"ghcr.io/acme/financial-analysis@{DIGEST_A}",
            entrypoint=("python", "-m", "worker"),
            attestation="cosign",
            user=f"{os.getuid()}:{os.getgid()}",
        ),
    )
    pinned_cosign, _ = write_code_pkg(cat, cosign_uri, manifest_cosign)
    (state_dir / "baked_pythonpath").write_text(str(FINANCE_EXAMPLE), encoding="utf-8")
    strict_backend = WorkflowBackend(docker_bin=str(shim), attestation_verifier=lambda _m: True)
    strict_pol = ProfilePolicy(
        network_mode="none",
        allowed_runtimes=("single_container",),
        allowed_image_registries=("ghcr.io/acme",),
    )
    cosign_out = asyncio.run(
        run_agent(
            AgentSpec(
                name="fin-cosign",
                backend="workflow",
                model=pinned_cosign,
                prompt="Analyze Acme",
                inputs=[InputSpec(uri=staging_report_uri, name="acme_annual_report.txt")],
            ),
            catalog=cat,
            org="acme",
            domain="finance",
            env="staging",
            actor="alice",
            runs_root=runs_root,
            store=store,
            backend=strict_backend,
            profile=strict_pol,
            mode="strict",
        )
    )
    assert cosign_out.status == "completed", cosign_out.error
    (state_dir / "baked_pythonpath").unlink()

    # 5. Error paths: missing container section for runtime='docker', missing local_uv for runtime='bwrap',
    #    conflicting explicit runtime, bad network_mode setting, WorkflowBackend missing container section.
    local_only_uri = "code+pkg://acme/finance/dev/local-only"
    local_only_pin, _ = write_code_pkg(
        cat,
        local_only_uri,
        CodeManifest(
            kind="workflow",
            name="local-only",
            source=CodeSource(repo=pkg_uri, commit=src_commit, subdir=".", lockfile=""),
            local_uv=LocalUvRuntime(entrypoint=("python", "-m", "worker"), sandbox="none"),
        ),
    )
    with pytest.raises(RunSettingError, match="no runtime.container"):
        asyncio.run(
            run_agent(
                AgentSpec(name="e1", backend="workflow", model=local_only_pin, prompt="x"),
                catalog=cat,
                org="acme",
                domain="finance",
                env="dev",
                actor="alice",
                runs_root=runs_root,
                runtime="docker",
            )
        )
    ct_only_uri = "code+pkg://acme/finance/dev/ct-only"
    ct_only_pin, _ = write_code_pkg(
        cat,
        ct_only_uri,
        CodeManifest(
            kind="workflow",
            name="ct-only",
            source=CodeSource(repo=pkg_uri, commit=src_commit, subdir=".", lockfile=""),
            container=ContainerRuntime(image=f"ghcr.io/acme/w@{DIGEST_A}", entrypoint=("python", "-m", "worker")),
        ),
    )
    with pytest.raises(RunSettingError, match="no runtime.local_uv"):
        asyncio.run(
            run_agent(
                AgentSpec(name="e2", backend="workflow", model=ct_only_pin, prompt="x"),
                catalog=cat,
                org="acme",
                domain="finance",
                env="dev",
                actor="alice",
                runs_root=runs_root,
                runtime="bwrap",
            )
        )
    with pytest.raises(RunSettingError, match="conflicts with resolved code runtime"):
        asyncio.run(
            run_agent(
                AgentSpec(name="e3", backend="workflow", model=local_only_pin, prompt="x"),
                catalog=cat,
                org="acme",
                domain="finance",
                env="dev",
                actor="alice",
                runs_root=runs_root,
                runtime="bwrap",
            )
        )
    # Matching explicit local sandbox runtime returns that sandbox cleanly (covers _select_code_runtime return sb).
    from provrun.runner import _select_code_runtime

    assert (
        _select_code_runtime(
            CodeManifest(
                kind="workflow",
                name="local-only",
                source=CodeSource(repo=pkg_uri, commit=src_commit, lockfile=""),
                local_uv=LocalUvRuntime(entrypoint=("python", "-m", "worker"), sandbox="none"),
            ),
            {},
            explicit_runtime="none",
            mode="lenient",
        )
        == "none"
    )
    with pytest.raises(RunSettingError, match="network_mode"):
        asyncio.run(
            run_agent(
                AgentSpec(
                    name="e4",
                    backend="workflow",
                    model=pinned_pkg,
                    prompt="x",
                    settings={"network_mode": 123},
                ),
                catalog=cat,
                org="acme",
                domain="finance",
                env="dev",
                actor="alice",
                runs_root=runs_root,
                runtime="docker",
            )
        )
    wf_ctx = RunContext.open(
        org="acme",
        domain="finance",
        env="dev",
        actor="alice",
        broker=ResourceBroker([], physical_schemes=cat.stores.keys()),
        resolver=ProvcatResolver(cat),
        runs_root=runs_root,
        mode="lenient",
    )
    try:
        with pytest.raises(RunSettingError, match="no runtime.container"):
            asyncio.run(
                WorkflowBackend().execute(
                    wf_ctx,
                    AgentSpec(name="a", backend="workflow", model=local_only_pin, prompt="x"),
                    RunSpec(
                        run_id=wf_ctx.run_id,
                        inputs=(),
                        input_dir=wf_ctx.folder / "input",
                        output_dir=wf_ctx.folder / "output",
                        scratch_dir=wf_ctx.folder / "scratch",
                        code_manifest=CodeManifest(
                            kind="workflow",
                            name="local-only",
                            source=CodeSource(repo=pkg_uri, commit=src_commit, lockfile=""),
                            local_uv=LocalUvRuntime(entrypoint=("python", "-m", "worker")),
                        ),
                        runtime="single_container",
                    ),
                )
            )
    finally:
        wf_ctx.finish("completed")

    # 6. CLI: provr run --dry-run --runtime docker AND provr run --runtime docker (using PATH shim).
    run_yaml = tmp_path / "fin_docker_run.yaml"
    run_yaml.write_text(
        yaml.safe_dump(
            {
                "run": {"org": "acme", "domain": "finance", "env": "dev", "actor": "alice"},
                "agent": {
                    "name": "fin-cli",
                    "backend": "workflow",
                    "model": pinned_pkg,
                    "prompt": "Analyze Acme",
                    "inputs": [{"uri": report_uri, "name": "acme_annual_report.txt"}],
                },
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    cfg_path = tmp_path / "catalog.yaml"
    rc_dry = provr_main(
        [
            "run",
            str(run_yaml),
            "--config",
            str(cfg_path),
            "--store",
            store_uri,
            "--dry-run",
            "--runtime",
            "docker",
        ]
    )
    assert rc_dry == 0
    dry_doc = json.loads(capsys.readouterr().out)
    assert dry_doc["agent"]["runtime"] == "single_container"
    assert dry_doc["agent"]["container_image"] == f"ghcr.io/acme/financial-analysis@{DIGEST_A}"
    assert dry_doc["agent"]["image_digest"] == DIGEST_A

    # Symlink fake-docker as "docker" on PATH so CLI LocalDockerOrchestrator + WorkflowBackend find it.
    bin_dir = tmp_path / "shim_bin"
    bin_dir.mkdir()
    (bin_dir / "docker").symlink_to(shim)
    monkeypatch.setenv("PATH", f"{bin_dir}{os.pathsep}{os.environ.get('PATH', '')}")
    rc_run = provr_main(
        [
            "run",
            str(run_yaml),
            "--config",
            str(cfg_path),
            "--store",
            store_uri,
            "--runs",
            str(runs_root),
            "--runtime",
            "docker",
        ]
    )
    assert rc_run == 0
    cli_doc = json.loads(capsys.readouterr().out)
    assert cli_doc["status"] == "completed"

    # Verify the container launched by provr run carried the Orchestrator's real exec-... label (MUST-FIX #3).
    invocations = [
        json.loads(line) for line in (state_dir / "invocations.jsonl").read_text(encoding="utf-8").splitlines()
    ]
    run_parsed = [item["run_parsed"] for item in invocations if "run_parsed" in item]
    assert any(rp["labels"].get(DOCKER_LABEL_EXECUTION_ID, "").startswith("exec-") for rp in run_parsed)

    # Verify provr run --dry-run rejects unpinned strict container image, bad network_mode, and non-code-pkg docker.
    unpinned_yaml = tmp_path / "unpinned_strict.yaml"
    unpinned_yaml.write_text(
        yaml.safe_dump(
            {
                "run": {"org": "acme", "domain": "finance", "env": "staging", "actor": "alice"},
                "agent": {"name": "u1", "backend": "workflow", "model": unpinned_pkg_pin, "prompt": "x"},
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    assert provr_main(["run", str(unpinned_yaml), "--config", str(cfg_path), "--dry-run", "--mode", "strict"]) == 1
    capsys.readouterr()

    bad_net_yaml = tmp_path / "bad_net.yaml"
    bad_net_yaml.write_text(
        yaml.safe_dump(
            {
                "run": {"org": "acme", "domain": "finance", "env": "staging", "actor": "alice"},
                "agent": {
                    "name": "u2",
                    "backend": "workflow",
                    "model": pinned_pkg,
                    "prompt": "x",
                    "settings": {"network_mode": "host"},
                },
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    assert provr_main(["run", str(bad_net_yaml), "--config", str(cfg_path), "--dry-run", "--mode", "strict"]) == 1
    capsys.readouterr()

    non_int_net_yaml = tmp_path / "non_str_net.yaml"
    non_int_net_yaml.write_text(
        yaml.safe_dump(
            {
                "run": {"org": "acme", "domain": "finance", "env": "dev", "actor": "alice"},
                "agent": {
                    "name": "u3",
                    "backend": "workflow",
                    "model": pinned_pkg,
                    "prompt": "x",
                    "settings": {"network_mode": 99},
                },
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    assert provr_main(["run", str(non_int_net_yaml), "--config", str(cfg_path), "--dry-run"]) == 1
    assert provr_main(["run", str(non_int_net_yaml), "--config", str(cfg_path), "--store", store_uri]) == 1
    capsys.readouterr()

    litellm_yaml = tmp_path / "litellm_docker.yaml"
    litellm_yaml.write_text(
        yaml.safe_dump(
            {
                "run": {"org": "acme", "domain": "finance", "env": "dev", "actor": "alice"},
                "agent": {"name": "l1", "backend": "litellm", "model": "gpt-4o-mini", "prompt": "x"},
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    assert provr_main(["run", str(litellm_yaml), "--config", str(cfg_path), "--dry-run", "--runtime", "docker"]) == 1
    assert provr_main(["run", str(litellm_yaml), "--config", str(cfg_path), "--runtime", "docker"]) == 1
    capsys.readouterr()

    # Verify provr executions cancel & reconcile dispatch local_docker handles (MUST-FIX #3).
    exec_db_path = tmp_path / "ev.db"
    sib_exec_store = SqliteExecutionStore(exec_db_path.parent / "executions.db")
    from provrun.orchestrator import ExecutionHandle

    sib_exec_store.upsert(
        ExecutionHandle(
            execution_id="exec-cli-docker-cancel",
            kind="single_run",
            orchestrator_name=LocalDockerOrchestrator.name,
            topology="single_container",
            status="running",
            requested_by="alice",
            started_at="2020-01-01T00:00:00.000000Z",
        )
    )
    sib_exec_store.upsert(
        ExecutionHandle(
            execution_id="exec-cli-docker-orphan",
            kind="single_run",
            orchestrator_name=LocalDockerOrchestrator.name,
            topology="single_container",
            status="running",
            requested_by="alice",
            started_at="2020-01-01T00:00:00.000000Z",
        )
    )
    (state_dir / "live_containers.json").write_text("[]", encoding="utf-8")
    assert provr_main(["executions", "cancel", "exec-cli-docker-cancel", "--store", store_uri, "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["status"] == "cancelled"
    assert provr_main(["executions", "reconcile", "--store", store_uri, "--json"]) == 0
    rec_list = json.loads(capsys.readouterr().out)
    assert any(item["execution_id"] == "exec-cli-docker-orphan" for item in rec_list)


def test_financial_analysis_worker_unit_and_live_bwrap(tmp_path: Path) -> None:
    """Cover examples/financial_analysis/worker.py helpers and prove live bwrap execution on Acme & Globex."""
    import importlib.util

    spec = importlib.util.spec_from_file_location("fin_worker_mod", FINANCE_EXAMPLE / "worker.py")
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    # Unit checks for Globex & missing report_file branches.
    globex_text = (FINANCE_EXAMPLE / "data" / "globex_annual_report.txt").read_text(encoding="utf-8")
    g_ext = mod.extract_financials(globex_text)
    assert g_ext["company"] == "GLOBEX CORPORATION"
    g_ratios = mod.compute_ratios(g_ext["figures_millions"])
    assert g_ratios == {
        "gross_margin_pct": 50.0,
        "operating_margin_pct": 15.8,
        "net_margin_pct": 11.5,
        "yoy_growth_pct": 7.0,
    }

    in_d = tmp_path / "in"
    out_d = tmp_path / "out"
    ev_f = tmp_path / "events.ndjson"
    in_d.mkdir()
    out_d.mkdir()
    with pytest.raises(FileNotFoundError, match="no annual report"):
        mod._find_report_file(in_d, {})
    shutil.copy(FINANCE_EXAMPLE / "data" / "globex_annual_report.txt", in_d / "globex_annual_report.txt")
    assert mod._find_report_file(in_d, {"settings": {"report_file": "globex_annual_report.txt"}}).name == (
        "globex_annual_report.txt"
    )
    with pytest.raises(FileNotFoundError, match="not found"):
        mod._find_report_file(in_d, {"settings": {"report_file": "missing.txt"}})

    # MUST-FIX #7 regressions: non-finite floats, _request.json, symlink traversal, non-dict settings, empty highlights.
    with pytest.raises(ValueError, match="non-finite"):
        mod.extract_financials(f"CORP\nTotal Revenue ${'9' * 400}M $10.0M\n")
    with pytest.raises(ValueError, match="non-finite prior_revenue"):
        mod.extract_financials(f"CORP\nTotal Revenue $10.0M ${'9' * 400}M\n")
    with pytest.raises(ValueError, match="JSON object"):
        mod._find_report_file(in_d, {"settings": ["bad"]})
    with pytest.raises(ValueError, match="non-empty relative path"):
        mod._find_report_file(in_d, {"settings": {"report_file": ""}})
    with pytest.raises(ValueError, match="invalid report_file"):
        mod._find_report_file(in_d, {"settings": {"report_file": "/etc/passwd"}})
    with pytest.raises(ValueError, match="disallowed report_file"):
        mod._find_report_file(in_d, {"settings": {"report_file": "_request.json"}})
    sym_rep = in_d / "link.txt"
    sym_rep.symlink_to(in_d / "globex_annual_report.txt")
    with pytest.raises(ValueError, match="traverses a symlink"):
        mod._find_report_file(in_d, {"settings": {"report_file": "link.txt"}})
    sym_rep.unlink()

    empty_dir = tmp_path / "empty_in"
    empty_dir.mkdir()
    (empty_dir / "blank.txt").write_text("COMPANY WITH NO TABLES\n", encoding="utf-8")
    empty_req = empty_dir / "_request.json"
    empty_req.write_text(json.dumps({"run_id": "r0", "prompt": "x", "settings": {}}), encoding="utf-8")
    old_env0 = dict(os.environ)
    try:
        os.environ["PROVRUN_INPUT_DIR"] = str(empty_dir)
        os.environ["PROVRUN_OUTPUT_DIR"] = str(out_d)
        os.environ["PROVRUN_REQUEST_PATH"] = str(empty_req)
        os.environ["PROVRUN_EVENTS_OUT"] = str(ev_f)
        with pytest.raises(ValueError, match="no financial highlights extracted"):
            mod.run_worker()
    finally:
        os.environ.clear()
        os.environ.update(old_env0)

    # Direct run_worker invocation covering all lines in worker.py.
    req_f = in_d / "_request.json"
    req_f.write_text(json.dumps({"run_id": "r1", "prompt": "analyze globex", "settings": {}}), encoding="utf-8")
    old_env = dict(os.environ)
    try:
        os.environ["PROVRUN_INPUT_DIR"] = str(in_d)
        os.environ["PROVRUN_OUTPUT_DIR"] = str(out_d)
        os.environ["PROVRUN_REQUEST_PATH"] = str(req_f)
        os.environ["PROVRUN_EVENTS_OUT"] = str(ev_f)
        assert mod.run_worker() == 0
    finally:
        os.environ.clear()
        os.environ.update(old_env)
    out_doc = json.loads((out_d / "response.json").read_text(encoding="utf-8"))
    assert out_doc["ratios"]["gross_margin_pct"] == 50.0
    assert len(ev_f.read_text(encoding="utf-8").strip().splitlines()) == 2

    # Live bwrap E2E on Acme annual report when bwrap is available.
    from provrun import probe_bwrap

    if not probe_bwrap().ok:
        pytest.skip("bwrap unavailable on this host")

    cat = _make_catalog(tmp_path / "bwrap_cat")
    _seed_default_exp(cat, "acme", "finance", "dev")
    fs = cat.fs(register=False)
    rep_uri = "data://acme/finance/dev/reports/acme_annual_report.txt"
    fs.write_bytes(rep_uri, (FINANCE_EXAMPLE / "data" / "acme_annual_report.txt").read_bytes())
    fs.commit("data://acme/finance/dev/reports", "seed acme")

    pkg_dir = tmp_path / "fin_pkg"
    pkg_dir.mkdir()
    shutil.copy(FINANCE_EXAMPLE / "worker.py", pkg_dir / "worker.py")
    shutil.copy(FINANCE_EXAMPLE / "code.yaml", pkg_dir / "code.yaml")

    store = open_store(f"sqlite:///{tmp_path / 'bwrap_ev.db'}")
    out = asyncio.run(
        run_agent(
            AgentSpec(
                name="fin-bwrap-live",
                backend="workflow",
                model="workflow:ignored",
                prompt="Extract Acme FY2025 ratios",
                inputs=[InputSpec(uri=rep_uri, name="acme_annual_report.txt")],
            ),
            catalog=cat,
            org="acme",
            domain="finance",
            env="dev",
            actor="alice",
            runs_root=tmp_path / "bwrap_runs",
            store=store,
            bundle_scheme="run",
            code_dir=pkg_dir,
        )
    )
    assert out.status == "completed", out.error
    assert verify_run(out.folder, catalog=cat, store=store, require_bundle=True).ok
    res_doc = json.loads((out.folder / "output" / "response.json").read_text(encoding="utf-8"))
    assert res_doc["ratios"] == {
        "gross_margin_pct": 37.2,
        "operating_margin_pct": 15.2,
        "net_margin_pct": 11.1,
        "yoy_growth_pct": 12.0,
    }


def test_provui_jobs_api_container_preflight(tmp_path: Path) -> None:
    """Verify provui jobs_api preflight accepts strict single_container cosign and container-only code+pkg:// runs."""
    from fastapi.testclient import TestClient
    from provui.app import AppConfig, _build_app_from_config
    from provui.auth import hash_password

    cat = _make_catalog(tmp_path)
    cfg_path = tmp_path / "catalog.yaml"
    open_store(f"sqlite:///{tmp_path / 'ui_ev.db'}")
    _seed_default_exp(cat, "acme", "finance", "staging")

    # Seed profile allowing single_container + ghcr.io/acme.
    prof_uri = "profile://acme/finance/staging/container-policy"
    prof_pin, _ = write_profile(
        cat,
        prof_uri,
        {
            "sandbox": {"network_mode": "none"},
            "execution": {
                "allowed_backends": ["workflow"],
                "allowed_runtimes": ["single_container"],
                "allowed_image_registries": ["ghcr.io/acme"],
            },
        },
        message="container policy",
    )

    # Seed container-only cosign code+pkg:// manifest.
    pkg_uri = "code+pkg://acme/finance/staging/fin-cosign"
    pkg_pin, _ = write_code_pkg(
        cat,
        pkg_uri,
        CodeManifest(
            kind="workflow",
            name="fin-cosign",
            source=CodeSource(repo="code+pkg://acme/finance/staging/baked-only", commit="a" * 40, lockfile=""),
            container=ContainerRuntime(
                image=f"ghcr.io/acme/financial-analysis@{DIGEST_A}",
                entrypoint=("python", "-m", "worker"),
                attestation="cosign",
            ),
        ),
    )

    users_file = tmp_path / "users.yaml"
    users_file.write_text(
        yaml.safe_dump(
            {
                "users": [
                    {
                        "id": "alice",
                        "actor": "alice",
                        "org": "acme",
                        "password_hash": hash_password("test-pass-123"),
                        "roles": ["systems"],
                    }
                ]
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    ui_app = _build_app_from_config(
        AppConfig(
            catalog_config=str(cfg_path),
            catalog_writable=True,
            catalog_cache=tmp_path / "cat_root" / "cache",
            evidence_db=tmp_path / "ui_ev.db",
            executions_db=tmp_path / "ui_exec.db",
            runs_root=tmp_path / "ui_runs",
            users_file=users_file,
            session_secret="test-secret-0123456789abcdef",
        )
    )
    with TestClient(ui_app) as client:
        tok = client.post("/auth/token", json={"username": "alice", "password": "test-pass-123"})
        assert tok.status_code == 200, tok.text
        headers = {"Authorization": f"Bearer {tok.json()['access_token']}"}
        resp = client.post(
            "/api/v1/runs",
            headers=headers,
            json={
                "dry_run": True,
                "profile_pin": prof_pin,
                "experiment": "experiment://acme/finance/staging/default/default",
                "run": {
                    "org": "acme",
                    "domain": "finance",
                    "env": "staging",
                    "actor": "alice",
                },
                "agent": {
                    "name": "fin-ui-ct",
                    "backend": "workflow",
                    "model": pkg_pin,
                    "prompt": "Analyze",
                },
            },
        )
        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert body["dry_run"] is True

        # MUST-FIX #2 regressions in jobs_api preflight:
        # (a) network_mode=host denied by profile network_mode=none -> 400
        bad_net = client.post(
            "/api/v1/runs",
            headers=headers,
            json={
                "dry_run": True,
                "profile_pin": prof_pin,
                "experiment": "experiment://acme/finance/staging/default/default",
                "run": {"org": "acme", "domain": "finance", "env": "staging", "actor": "alice"},
                "agent": {
                    "name": "fin-ui-bad-net",
                    "backend": "workflow",
                    "model": pkg_pin,
                    "prompt": "Analyze",
                    "settings": {"network_mode": "host"},
                },
            },
        )
        assert bad_net.status_code == 400, bad_net.text

        # (b) strict network_mode=host without profile -> 400; non-string network_mode -> 400
        for bad_nm in ("host", 123):
            bad_nm_resp = client.post(
                "/api/v1/runs",
                headers=headers,
                json={
                    "dry_run": True,
                    "experiment": "experiment://acme/finance/staging/default/default",
                    "run": {"org": "acme", "domain": "finance", "env": "staging", "actor": "alice"},
                    "agent": {
                        "name": "fin-ui-nm",
                        "backend": "workflow",
                        "model": pkg_pin,
                        "prompt": "Analyze",
                        "settings": {"network_mode": bad_nm},
                    },
                },
            )
            assert bad_nm_resp.status_code == 400, bad_nm_resp.text

        # (c) unpinned container image in strict mode -> 400
        unpinned_uri = "code+pkg://acme/finance/staging/fin-unpinned"
        unpinned_pin, _ = write_code_pkg(
            cat,
            unpinned_uri,
            CodeManifest(
                kind="workflow",
                name="fin-unpinned",
                source=CodeSource(repo="code+pkg://acme/finance/staging/baked-only", commit="a" * 40, lockfile=""),
                container=ContainerRuntime(
                    image="ghcr.io/acme/financial-analysis:latest",
                    entrypoint=("python", "-m", "worker"),
                    attestation="cosign",
                ),
            ),
        )
        unpinned_resp = client.post(
            "/api/v1/runs",
            headers=headers,
            json={
                "dry_run": True,
                "profile_pin": prof_pin,
                "experiment": "experiment://acme/finance/staging/default/default",
                "run": {"org": "acme", "domain": "finance", "env": "staging", "actor": "alice"},
                "agent": {"name": "fin-unp", "backend": "workflow", "model": unpinned_pin, "prompt": "Analyze"},
            },
        )
        assert unpinned_resp.status_code == 400, unpinned_resp.text

        # (d) runtime=docker on non-code-pkg -> 400; runtime=bwrap on non-code-pkg checked by profile -> 400
        non_code_docker = client.post(
            "/api/v1/runs",
            headers=headers,
            json={
                "dry_run": True,
                "profile_pin": prof_pin,
                "experiment": "experiment://acme/finance/staging/default/default",
                "run": {"org": "acme", "domain": "finance", "env": "staging", "actor": "alice"},
                "agent": {
                    "name": "non-code-d",
                    "backend": "workflow",
                    "model": "workflow:echo",
                    "prompt": "hi",
                    "settings": {"runtime": "docker"},
                },
            },
        )
        assert non_code_docker.status_code == 400, non_code_docker.text

        non_code_bwrap = client.post(
            "/api/v1/runs",
            headers=headers,
            json={
                "dry_run": True,
                "profile_pin": prof_pin,
                "experiment": "experiment://acme/finance/staging/default/default",
                "run": {"org": "acme", "domain": "finance", "env": "staging", "actor": "alice"},
                "agent": {
                    "name": "non-code-b",
                    "backend": "workflow",
                    "model": "workflow:echo",
                    "prompt": "hi",
                    "settings": {"runtime": "bwrap"},
                },
            },
        )
        assert non_code_bwrap.status_code == 400, non_code_bwrap.text


def test_live_docker_hardened_examples_and_isolation(tmp_path: Path) -> None:
    """Build and run BOTH Benefits Navigator and Financial Analysis inside real hardened Docker containers.

    Skipped automatically when the local Docker daemon is unreachable; executes live on CI (ubuntu-latest).
    """
    probe = probe_docker()
    if not probe.ok or not probe.binary:
        pytest.skip(f"Docker daemon unavailable: {probe.error}")
    docker_bin = probe.binary

    fin_tag = f"mahacata-test-fin:{os.getpid()}"
    ben_tag = f"mahacata-test-ben:{os.getpid()}"
    try:
        subprocess.run(
            [docker_bin, "build", "-t", fin_tag, str(FINANCE_EXAMPLE)],
            check=True,
            capture_output=True,
            text=True,
        )
        subprocess.run(
            [docker_bin, "build", "-t", ben_tag, str(BENEFITS_EXAMPLE)],
            check=True,
            capture_output=True,
            text=True,
        )

        cat = _make_catalog(tmp_path)
        _seed_default_exp(cat, "acme", "finance", "dev")
        _seed_default_exp(cat, "acme", "benefits", "dev")
        fs = cat.fs(register=False)
        store = open_store(f"sqlite:///{tmp_path / 'live_docker_ev.db'}")
        runs_root = tmp_path / "live_docker_runs"

        # 1. Financial Analysis live inside hardened Docker (--read-only --cap-drop=ALL --network=none).
        rep_uri = "data://acme/finance/dev/reports/acme_annual_report.txt"
        fs.write_bytes(rep_uri, (FINANCE_EXAMPLE / "data" / "acme_annual_report.txt").read_bytes())
        fs.commit("data://acme/finance/dev/reports", "seed acme")

        fin_pkg_uri = "code+pkg://acme/finance/dev/financial-analysis-v1"
        fs.write_bytes(f"{fin_pkg_uri}/worker.py", (FINANCE_EXAMPLE / "worker.py").read_bytes())
        fin_src_pin = fs.commit(fin_pkg_uri, "seed fin worker")
        fin_commit = fin_src_pin.split("at=commit:", 1)[1]
        fin_pin, _ = write_code_pkg(
            cat,
            fin_pkg_uri,
            CodeManifest(
                kind="workflow",
                name="financial-analysis-v1",
                source=CodeSource(repo=fin_pkg_uri, commit=fin_commit, subdir=".", lockfile=""),
                container=ContainerRuntime(
                    image=fin_tag,
                    entrypoint=("python", "-m", "worker"),
                    attestation="mounted_source",
                    user="1000:1000",
                ),
            ),
        )
        fin_out = asyncio.run(
            run_agent(
                AgentSpec(
                    name="fin-live-docker",
                    backend="workflow",
                    model=fin_pin,
                    prompt="Compute Acme FY2025 ratios",
                    inputs=[InputSpec(uri=rep_uri, name="acme_annual_report.txt")],
                ),
                catalog=cat,
                org="acme",
                domain="finance",
                env="dev",
                actor="alice",
                runs_root=runs_root,
                store=store,
                bundle_scheme="run",
                runtime="docker",
            )
        )
        assert fin_out.status == "completed", fin_out.error
        assert verify_run(fin_out.folder, catalog=cat, store=store, require_bundle=True).ok
        fin_data = json.loads((fin_out.folder / "output" / "response.json").read_text(encoding="utf-8"))
        assert fin_data["ratios"]["gross_margin_pct"] == 37.2
        assert fin_data["ratios"]["yoy_growth_pct"] == 12.0

        # 2. Benefits Navigator live inside hardened Docker via LocalDockerOrchestrator (R2 MUST-FIX #4).
        import importlib.util

        boot_spec = importlib.util.spec_from_file_location(
            "benefits_bootstrap_mod", BENEFITS_EXAMPLE / "src" / "benefits_navigator" / "bootstrap.py"
        )
        assert boot_spec is not None and boot_spec.loader is not None
        boot_mod = importlib.util.module_from_spec(boot_spec)
        boot_spec.loader.exec_module(boot_mod)

        ben_inputs: list[InputSpec] = []
        for fname, content in sorted(boot_mod.SYNTHETIC_TABLES.items()):
            u = f"data://acme/benefits/dev/tables/{fname}"
            fs.write_bytes(u, content.encode("utf-8"))
            ben_inputs.append(InputSpec(uri=u, name=fname))
        fs.commit("data://acme/benefits/dev/tables", "seed benefits tables")
        for fname, content in sorted(boot_mod.SYNTHETIC_PLANS.items()):
            u = f"data://acme/benefits/dev/plans/{fname}"
            fs.write_bytes(u, content.encode("utf-8"))
            ben_inputs.append(InputSpec(uri=u, name=fname))
        fs.commit("data://acme/benefits/dev/plans", "seed benefits plans")

        ben_pkg_uri = "code+pkg://acme/benefits/dev/benefits-v1"
        src_root = BENEFITS_EXAMPLE / "src"
        for fpath in sorted(src_root.rglob("*")):
            if fpath.is_file() and "__pycache__" not in fpath.parts:
                rel = fpath.relative_to(BENEFITS_EXAMPLE).as_posix()
                fs.write_bytes(f"{ben_pkg_uri}/{rel}", fpath.read_bytes())
        ben_src_pin = fs.commit(ben_pkg_uri, "seed benefits source")
        ben_commit = ben_src_pin.split("at=commit:", 1)[1]
        ben_pin, _ = write_code_pkg(
            cat,
            ben_pkg_uri,
            CodeManifest(
                kind="workflow",
                name="benefits-v1",
                source=CodeSource(repo=ben_pkg_uri, commit=ben_commit, subdir=".", lockfile=""),
                container=ContainerRuntime(
                    image=ben_tag,
                    entrypoint=("python", "-m", "benefits_navigator.worker"),
                    attestation="mounted_source",
                    user="1000:1000",
                ),
            ),
        )
        orch = LocalDockerOrchestrator(SqliteExecutionStore(tmp_path / "live_exec.db"))
        plan = ExecutionPlan(
            kind="single_run",
            run_settings=RunSettings(org="acme", domain="benefits", env="dev", actor="alice"),
            nodes=(DagNodePlan(node_id="ben", setup_name="benefits", question_id="pt"),),
            runtime_config=RuntimeConfig(topology="single_container", image=ben_tag, network_mode="none"),
        )
        ben_prompt = json.dumps(
            {
                "question": "Is outpatient physical therapy covered for M001 at P001?",
                "inputs": {
                    "member_id": "M001",
                    "provider_id": "P001",
                    "as_of_date": "2026-06-15",
                    "service_category": "Physical Therapy",
                },
            }
        )

        async def _run_ben_docker() -> Any:
            """Submit Benefits Navigator single_container run through LocalDockerOrchestrator."""
            handle = await orch.submit(
                plan,
                callable_fn=lambda: run_agent(
                    AgentSpec(
                        name="ben-live-docker",
                        backend="workflow",
                        model=ben_pin,
                        prompt=ben_prompt,
                        inputs=ben_inputs,
                    ),
                    catalog=cat,
                    org="acme",
                    domain="benefits",
                    env="dev",
                    actor="alice",
                    runs_root=runs_root,
                    store=store,
                    bundle_scheme="run",
                    runtime="single_container",
                    execution_id=plan.execution_id,
                ),
            )
            return await orch.wait(handle)

        ben_exec = asyncio.run(_run_ben_docker())
        assert ben_exec.handle.status == "completed", ben_exec.error
        ben_outcome = ben_exec.result
        assert ben_outcome.status == "completed", ben_outcome.error
        assert verify_run(ben_outcome.folder, catalog=cat, store=store, require_bundle=True).ok
        ben_data = json.loads((ben_outcome.folder / "output" / "response.json").read_text(encoding="utf-8"))
        assert ben_data["coverage"] == "conditional"
        assert ben_data["escalation_recommended"] is False

        # 3. Prove live container isolation: RO rootfs, RO /input, RO /code, and --network=none.
        probe_dir = tmp_path / "iso_probe"
        probe_dir.mkdir()
        (probe_dir / "probe_worker.py").write_text(
            """
import json, os, socket
from pathlib import Path

checks = {}
for label, target in [
    ("rootfs_ro", Path("/cannot_write_rootfs")),
    ("input_ro", Path("/input/evil.txt")),
    ("code_ro", Path("/code/evil.txt")),
]:
    try:
        target.write_text("x", encoding="utf-8")
        checks[label] = "WRITABLE"
    except OSError:
        checks[label] = "BLOCKED"

try:
    s = socket.create_connection(("1.1.1.1", 80), timeout=1.0)
    s.close()
    checks["net_none"] = "REACHABLE"
except OSError:
    checks["net_none"] = "BLOCKED"

out = Path(os.environ["PROVRUN_OUTPUT_DIR"])
(out / "response.json").write_text(json.dumps(checks), encoding="utf-8")
(out / "response.txt").write_text(json.dumps(checks) + "\\n", encoding="utf-8")
""",
            encoding="utf-8",
        )
        (probe_dir / "code.yaml").write_text(
            yaml.safe_dump(
                {
                    "api_version": "provrun.code/v1",
                    "kind": "workflow",
                    "name": "iso-probe",
                    "source": {"repo": "code+pkg://acme/finance/dev/iso-probe", "commit": "a" * 40, "lockfile": ""},
                    "runtime": {
                        "container": {
                            "image": fin_tag,
                            "entrypoint": ["python", "/code/probe_worker.py"],
                            "attestation": "mounted_source",
                            "user": "1000:1000",
                        }
                    },
                },
                sort_keys=False,
            ),
            encoding="utf-8",
        )
        iso_out = asyncio.run(
            run_agent(
                AgentSpec(name="iso-probe", backend="workflow", model="workflow:ignored", prompt="probe"),
                catalog=cat,
                org="acme",
                domain="finance",
                env="dev",
                actor="alice",
                runs_root=runs_root,
                store=store,
                code_dir=probe_dir,
                runtime="docker",
            )
        )
        assert iso_out.status == "completed", iso_out.error
        iso_res = json.loads((iso_out.folder / "output" / "response.json").read_text(encoding="utf-8"))
        assert iso_res == {
            "rootfs_ro": "BLOCKED",
            "input_ro": "BLOCKED",
            "code_ro": "BLOCKED",
            "net_none": "BLOCKED",
        }
    finally:
        subprocess.run([docker_bin, "rmi", "-f", fin_tag, ben_tag], capture_output=True, check=False)
