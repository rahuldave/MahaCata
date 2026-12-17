"""Tests for ``provr images``, ``provr run --container-image``, isolated materialization, and Docker sweeps."""

from __future__ import annotations

import json
import os
import stat
import sys
from pathlib import Path
from typing import Any

import pytest
import yaml
from provcat import Catalog, YamlConfig, parse_image_manifest, read_image, write_image
from provevi import Experiment, ProjectManifest, SqliteStore, write_experiment, write_profile, write_project
from provrun.cli import main as provr_main
from provrun.code_pkg import parse_code_manifest, write_code_pkg

REPO_ROOT = Path(__file__).resolve().parents[3]
FIN_DIR = REPO_ROOT / "examples" / "financial_analysis"
BEN_DIR = REPO_ROOT / "examples" / "benefits_navigator"

DIGEST_A = "sha256:" + "a" * 64
DIGEST_B = "sha256:" + "b" * 64
IMG_ID_A = "sha256:" + "1" * 64
IMG_ID_B = "sha256:" + "2" * 64


def _write_catalog_config(root: Path, *, registries: dict[str, Any] | None = None) -> Path:
    """Create a rooted versioned provcat.yaml covering data, project, experiment, run, profile, code+pkg, and image."""
    store_root = root / "store"
    store_root.mkdir(parents=True, exist_ok=True)
    cache_root = root / "cache"
    cache_root.mkdir(parents=True, exist_ok=True)
    cfg: dict[str, Any] = {
        "stores": {
            "local": {"driver": "file", "root": str(store_root), "versioned": True},
        },
        "schemes": {
            "data": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "local:///data/{org}/{domain}/{env}/{path}",
            },
            "project": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///projects/{org}/{domain}/{env}/{name}/{path}",
            },
            "experiment": {
                "parts": ["org", "domain", "env", "project", "name"],
                "rest": "path",
                "target": "local:///experiments/{org}/{domain}/{env}/{project}/{name}/{path}",
            },
            "profile": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///profiles/{org}/{domain}/{env}/{name}/{path}",
            },
            "run": {
                "parts": ["org", "domain", "env", "project", "experiment", "run_id"],
                "rest": "path",
                "target": "local:///runs/{org}/{domain}/{env}/{project}/{experiment}/{run_id}/{path}",
            },
            "code+pkg": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///code/{org}/{domain}/{env}/{name}/{path}",
            },
            "image": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "local:///images/{org}/{domain}/{env}/{path}",
                "pass_selector": True,
            },
        },
        "cache": {"root": str(cache_root)},
    }
    if registries:
        cfg["tenants"] = {"acme": {"registries": registries}}
    cfg_path = root / "provcat.yaml"
    cfg_path.write_text(yaml.safe_dump(cfg, sort_keys=False), encoding="utf-8")
    return cfg_path


def _make_fake_docker(tmp_path: Path, state_file: Path) -> Path:
    """Create a realistic fake ``docker`` CLI script supporting manifest inspect, image inspect, pull, and run."""
    bin_dir = tmp_path / "fakebin"
    bin_dir.mkdir(exist_ok=True)
    script = bin_dir / "docker"
    py_exe = sys.executable
    script.write_text(
        f"""#!{py_exe}
import json, os, pathlib, subprocess, sys

STATE = pathlib.Path({str(state_file)!r})

def load_state():
    return json.loads(STATE.read_text(encoding="utf-8"))

def save_state(st):
    STATE.write_text(json.dumps(st, indent=2), encoding="utf-8")

def log_call(args):
    st = load_state()
    st.setdefault("calls", []).append({{"argv": args, "docker_config": os.environ.get("DOCKER_CONFIG", "")}})
    save_state(st)

args = sys.argv[1:]
log_call(args)
st = load_state()

if args[:1] == ["info"]:
    print("27.0.0")
    sys.exit(0)

if args[:2] == ["manifest", "inspect"]:
    ref = args[-1]
    dig = st.get("remote_digests", {{}}).get(ref)
    if not dig:
        print(f"manifest unknown: {{ref}}", file=sys.stderr)
        sys.exit(1)
    # Record auth config seen during manifest inspect if DOCKER_CONFIG is set
    dc = os.environ.get("DOCKER_CONFIG")
    if dc and pathlib.Path(dc, "config.json").is_file():
        st.setdefault("seen_auth", []).append(json.loads(pathlib.Path(dc, "config.json").read_text(encoding="utf-8")))
        save_state(st)
    print(json.dumps({{"Descriptor": {{"digest": dig}}}}))
    sys.exit(0)

if args[:2] == ["image", "inspect"]:
    ref = args[-1]
    img = st.get("local_images", {{}}).get(ref)
    if not img:
        print(f"No such image: {{ref}}", file=sys.stderr)
        sys.exit(1)
    print(json.dumps([img]))
    sys.exit(0)

if args[:1] == ["images"]:
    for ref, img in st.get("local_images", {{}}).items():
        for rd in img.get("RepoDigests") or []:
            print(f"{{rd}}\\t{{img.get('Id', '')}}")
    sys.exit(0)

if args[:1] == ["pull"]:
    ref = args[-1]
    pulled = st.get("pullable", {{}}).get(ref)
    if not pulled:
        print(f"pull access denied: {{ref}}", file=sys.stderr)
        sys.exit(1)
    st.setdefault("local_images", {{}})[ref] = pulled
    save_state(st)
    sys.exit(0)

if args[:1] == ["run"]:
    # Parse -v host:container[:ro] mounts and -e KEY=VAL env vars, then run the container entrypoint locally.
    mounts = {{}}
    env = dict(os.environ)
    entrypoint = None
    i = 1
    while i < len(args):
        tok = args[i]
        if tok == "-v" and i + 1 < len(args):
            spec = args[i + 1]
            parts = spec.split(":")
            mounts[parts[1]] = parts[0]
            i += 2
            continue
        if tok == "--mount" and i + 1 < len(args):
            spec = args[i + 1]
            kv = dict(p.split("=", 1) for p in spec.split(",") if "=" in p)
            if "source" in kv and "target" in kv:
                mounts[kv["target"]] = kv["source"]
            i += 2
            continue
        if tok == "--entrypoint" and i + 1 < len(args):
            entrypoint = args[i + 1]
            i += 2
            continue
        if tok == "-e" and i + 1 < len(args):
            kv = args[i + 1]
            if "=" in kv:
                k, v = kv.split("=", 1)
                env[k] = v
            i += 2
            continue
        if tok in ("--name", "--network", "--user", "--cpus", "--memory", "--pids-limit", "--tmpfs", "--cap-drop",
                   "--security-opt", "--label", "--workdir", "--pull", "--ulimit", "--stop-timeout"):
            i += 2
            continue
        if tok.startswith("--"):
            i += 1
            continue
        # First positional is image ref, remainder is container entrypoint argv
        image_ref = tok
        cmd_argv = ([entrypoint] if entrypoint else []) + args[i + 1:]
        break
    else:
        print("missing image in docker run", file=sys.stderr)
        sys.exit(2)

    st["last_run_image"] = image_ref
    has_pull_flag = "--pull" in args and args[args.index("--pull") + 1] == "never"
    st["last_run_pull_never"] = "--pull=never" in args or has_pull_flag
    save_state(st)

    # Translate container paths in env vars to host mount paths
    def translate(p):
        for cpath, hpath in sorted(mounts.items(), key=lambda kv: -len(kv[0])):
            if p == cpath or p.startswith(cpath + "/"):
                return hpath + p[len(cpath):]
        return p

    path_env_keys = (
        "PROVRUN_INPUT_DIR",
        "PROVRUN_OUTPUT_DIR",
        "PROVRUN_REQUEST_PATH",
        "PROVRUN_EVENTS_OUT",
        "PROVRUN_CODE_DIR",
    )
    for key in path_env_keys:
        if key in env:
            env[key] = translate(env[key])
    code_host = mounts.get("/code")
    if code_host:
        env["PYTHONPATH"] = code_host + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
    if cmd_argv and cmd_argv[0] in ("python", "python3"):
        cmd_argv = [sys.executable, *cmd_argv[1:]]
    proc = subprocess.run(cmd_argv, env=env, cwd=code_host or None, check=False)
    sys.exit(proc.returncode)

if args[:1] == ["rm"]:
    sys.exit(0)

print(f"unsupported fake docker args: {{args}}", file=sys.stderr)
sys.exit(1)
""",
        encoding="utf-8",
    )
    script.chmod(script.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    return bin_dir


def _run_cli(argv: list[str], capsys: pytest.CaptureFixture[str]) -> tuple[int, str, str]:
    """Invoke provr_main(argv) and return (exit_code, stdout, stderr)."""
    code = provr_main(argv)
    captured = capsys.readouterr()
    return code, captured.out, captured.err


def test_example_manifests_parse_cleanly() -> None:
    """Both migrated example code.yaml and image.yaml files parse cleanly."""
    for folder in (FIN_DIR, BEN_DIR):
        code_doc = yaml.safe_load((folder / "code.yaml").read_text(encoding="utf-8"))
        cm = parse_code_manifest(code_doc)
        assert cm.container is not None
        assert cm.container.image.startswith("image://")

        img_doc = yaml.safe_load((folder / "image.yaml").read_text(encoding="utf-8"))
        im = parse_image_manifest(img_doc, uri=cm.container.image)
        assert im.source.kind == "local_daemon"
        assert im.name == cm.container.image.rsplit("/", 1)[-1]


def test_provr_images_cli_full_lifecycle(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Exercise provr images uri, register (--from-registry/--from-local), import, list, show, and refresh."""
    cfg_path = _write_catalog_config(
        tmp_path,
        registries={
            "ghcr.io": {
                "username": "acme-bot",
                "credential_ref": "env:TEST_GHCR_TOKEN",
                "mirrors": ["mirror.gcr.io"],
            },
            "localhost:5000": {"insecure_http": True},
        },
    )
    state_file = tmp_path / "docker_state.json"
    state_file.write_text(
        json.dumps(
            {
                "remote_digests": {
                    "ghcr.io/acme/worker:v1": DIGEST_A,
                    "python:3.13-slim": DIGEST_A,
                    "localhost:5000/test:v1": DIGEST_A,
                },
                "local_images": {
                    "mahacata/local-worker:dev": {"Id": IMG_ID_A, "RepoDigests": [f"mahacata/local-worker@{DIGEST_A}"]},
                    "mahacata/bad-id:dev": {"Id": "not-a-sha", "RepoDigests": []},
                },
            }
        ),
        encoding="utf-8",
    )
    bin_dir = _make_fake_docker(tmp_path, state_file)
    monkeypatch.setenv("PATH", f"{bin_dir}{os.pathsep}{os.environ.get('PATH', '')}")
    monkeypatch.setenv("TEST_GHCR_TOKEN", "ghp_super_secret_test_token")

    # 1. provr images uri (text and JSON)
    rc, out, _ = _run_cli(
        ["images", "uri", "python:3.13-slim", "--org", "acme", "--domain", "finance", "--env", "dev"],
        capsys,
    )
    assert rc == 0
    assert out.strip() == "image://acme/finance/dev/ext/docker.io/library/python/3.13-slim"

    rc, out, _ = _run_cli(
        ["images", "uri", "python:3.13-slim", "--org", "acme", "--domain", "finance", "--env", "dev", "--json"],
        capsys,
    )
    assert rc == 0
    assert json.loads(out)["uri"] == "image://acme/finance/dev/ext/docker.io/library/python/3.13-slim"

    # 2. provr images register --from-registry (resolves digest via SecretsManager + ephemeral DOCKER_CONFIG)
    rc, out, _ = _run_cli(
        [
            "images",
            "register",
            "image://acme/finance/dev/worker",
            "--from-registry",
            "ghcr.io/acme/worker:v1",
            "--mirror",
            "mirror.gcr.io/acme/worker:v1",
            "--kind",
            "worker",
            "--user",
            "1000:1000",
            "--description",
            "Finance worker",
            "--wire-protocol",
            "provrun-worker-v1",
            "--config",
            str(cfg_path),
            "--json",
        ],
        capsys,
    )
    assert rc == 0
    reg_doc = json.loads(out)
    assert reg_doc["uri"] == "image://acme/finance/dev/worker"
    assert reg_doc["digest"] == DIGEST_A
    assert "?at=commit:" in reg_doc["pinned"]
    st_now = json.loads(state_file.read_text(encoding="utf-8"))
    assert st_now["seen_auth"] and "ghcr.io" in st_now["seen_auth"][0]["auths"]

    # Register pinned registry image (text output + profile-pin check)
    cat = Catalog.open(YamlConfig(cfg_path, writable=True))
    prof_pin, _ = write_profile(
        cat,
        "profile://acme/finance/dev/img-policy",
        {
            "access": {"allowed_schemes": ["data", "image", "profile"]},
            "execution": {
                "allowed_images": ["image://acme/finance/dev/*"],
                "allowed_image_registries": ["ghcr.io/acme", "mirror.gcr.io"],
            },
        },
        message="commit image profile",
    )
    rc, out, _ = _run_cli(
        [
            "images",
            "register",
            "image://acme/finance/dev/pinned-worker",
            "--from-registry",
            f"ghcr.io/acme/worker@{DIGEST_A}",
            "--profile-pin",
            prof_pin,
            "--config",
            str(cfg_path),
        ],
        capsys,
    )
    assert rc == 0
    assert "image://acme/finance/dev/pinned-worker?at=commit:" in out

    # Reject selector on register, --mirror / --credential-ref with --from-local, insecure_http outside dev
    rc, _, err = _run_cli(
        [
            "images",
            "register",
            "image://acme/finance/dev/worker?at=stage:active",
            "--from-local",
            "mahacata/local-worker:dev",
            "--config",
            str(cfg_path),
        ],
        capsys,
    )
    assert rc == 1 and "selectorless" in err

    rc, _, err = _run_cli(
        [
            "images",
            "register",
            "image://acme/finance/dev/local-w",
            "--from-local",
            "mahacata/local-worker:dev",
            "--mirror",
            "mirror.gcr.io",
            "--config",
            str(cfg_path),
        ],
        capsys,
    )
    assert rc == 1 and "--mirror" in err

    rc, _, err = _run_cli(
        [
            "images",
            "register",
            "image://acme/finance/dev/local-w",
            "--from-local",
            "mahacata/local-worker:dev",
            "--credential-ref",
            "env:FOO",
            "--config",
            str(cfg_path),
        ],
        capsys,
    )
    assert rc == 1 and "--credential-ref" in err

    rc, _, err = _run_cli(
        [
            "images",
            "register",
            "image://acme/finance/staging/bad-http",
            "--from-registry",
            "localhost:5000/test:v1",
            "--config",
            str(cfg_path),
        ],
        capsys,
    )
    assert rc == 1 and "insecure_http" in err

    # 3. provr images register --from-local (success + missing + bad id)
    rc, out, _ = _run_cli(
        [
            "images",
            "register",
            "image://acme/finance/dev/local-w",
            "--from-local",
            "mahacata/local-worker:dev",
            "--source-code",
            "code+pkg://acme/finance/dev/financial-analysis-v1",
            "--dockerfile",
            "Dockerfile",
            "--config",
            str(cfg_path),
            "--json",
        ],
        capsys,
    )
    assert rc == 0
    loc_doc = json.loads(out)
    assert loc_doc["source_kind"] == "local_daemon"
    assert loc_doc["image_id"] == IMG_ID_A

    rc, _, err = _run_cli(
        [
            "images",
            "register",
            "image://acme/finance/dev/missing-w",
            "--from-local",
            "mahacata/does-not-exist:dev",
            "--config",
            str(cfg_path),
        ],
        capsys,
    )
    assert rc == 1 and "not found" in err

    rc, _, err = _run_cli(
        [
            "images",
            "register",
            "image://acme/finance/dev/bad-id-w",
            "--from-local",
            "mahacata/bad-id:dev",
            "--config",
            str(cfg_path),
        ],
        capsys,
    )
    assert rc == 1 and "invalid Id" in err

    # 4. provr images import (remote digest + already-pinned digest, JSON and text)
    rc, out, _ = _run_cli(
        [
            "images",
            "import",
            "python:3.13-slim",
            "--org",
            "acme",
            "--domain",
            "finance",
            "--env",
            "dev",
            "--config",
            str(cfg_path),
            "--json",
        ],
        capsys,
    )
    assert rc == 0
    imp_doc = json.loads(out)
    assert imp_doc["uri"] == "image://acme/finance/dev/ext/docker.io/library/python/3.13-slim"
    assert imp_doc["digest"] == DIGEST_A

    rc, out, _ = _run_cli(
        [
            "images",
            "import",
            f"python:3.13-slim@{DIGEST_B}",
            "--org",
            "acme",
            "--domain",
            "finance",
            "--env",
            "dev",
            "--config",
            str(cfg_path),
        ],
        capsys,
    )
    assert rc == 0
    assert DIGEST_B[:19] in out

    # 5. provr images list (JSON + text + filters)
    rc, out, _ = _run_cli(["images", "list", "--config", str(cfg_path), "--json"], capsys)
    assert rc == 0
    ls_doc = json.loads(out)
    assert ls_doc["count"] == 4

    rc, out, _ = _run_cli(
        ["images", "list", "--origin", "ext", "--source-kind", "registry", "--config", str(cfg_path)],
        capsys,
    )
    assert rc == 0
    assert "ext/docker.io/library/python/3.13-slim" in out

    rc, out, _ = _run_cli(
        ["images", "list", "--origin", "own", "--source-kind", "local_daemon", "--config", str(cfg_path), "--json"],
        capsys,
    )
    assert rc == 0
    assert json.loads(out)["count"] == 1

    # 6. provr images show (JSON and YAML, plus ?at=sha256: selector)
    rc, out, _ = _run_cli(
        ["images", "show", "image://acme/finance/dev/worker", "--config", str(cfg_path), "--json"], capsys
    )
    assert rc == 0
    assert json.loads(out)["digest"] == DIGEST_A

    rc, out, _ = _run_cli(
        ["images", "show", f"image://acme/finance/dev/worker?at={DIGEST_A}", "--config", str(cfg_path)],
        capsys,
    )
    assert rc == 0
    assert "api_version: provcat.image/v1" in out

    # 7. provr images refresh (unchanged -> changed for both registry and local_daemon, JSON and text)
    rc, out, _ = _run_cli(
        ["images", "refresh", "image://acme/finance/dev/worker", "--config", str(cfg_path), "--json"],
        capsys,
    )
    assert rc == 0
    assert json.loads(out)["changed"] is False

    rc, out, _ = _run_cli(
        ["images", "refresh", "image://acme/finance/dev/worker", "--config", str(cfg_path)],
        capsys,
    )
    assert rc == 0 and "unchanged" in out

    # Update upstream digest -> refresh commits a new revision
    st_upd = json.loads(state_file.read_text(encoding="utf-8"))
    st_upd["remote_digests"]["ghcr.io/acme/worker:v1"] = DIGEST_B
    st_upd["local_images"]["mahacata/local-worker:dev"] = {"Id": IMG_ID_B, "RepoDigests": []}
    state_file.write_text(json.dumps(st_upd), encoding="utf-8")

    rc, out, _ = _run_cli(
        [
            "images",
            "refresh",
            "image://acme/finance/dev/worker",
            "--profile-pin",
            prof_pin,
            "--config",
            str(cfg_path),
            "--json",
        ],
        capsys,
    )
    assert rc == 0
    rf_doc = json.loads(out)
    assert rf_doc["changed"] is True
    assert rf_doc["digest"] == DIGEST_B

    rc, out, _ = _run_cli(
        ["images", "refresh", "image://acme/finance/dev/local-w", "--config", str(cfg_path)],
        capsys,
    )
    assert rc == 0 and "updated" in out
    assert read_image(cat, "image://acme/finance/dev/local-w").image_id == IMG_ID_B


def _seed_financial_docker_workspace(tmp_path: Path, state_file: Path) -> tuple[Path, Path, str, str]:
    """Seed catalog with Acme/Globex reports, financial-analysis-v1 code+pkg://, and cataloged image://."""
    cfg_path = _write_catalog_config(tmp_path)
    cat = Catalog.open(YamlConfig(cfg_path, writable=True))
    fs = cat.fs(register=False)

    # 1. Seed Acme and Globex annual reports
    for fname in ("acme_annual_report.txt", "globex_annual_report.txt"):
        fs.pipe_file(f"data://acme/finance/dev/reports/{fname}", (FIN_DIR / "data" / fname).read_bytes())
    fs.commit("data://acme/finance/dev/reports", message="seed annual reports")

    # 2. Register image://acme/finance/dev/financial-analysis-worker and alt override image
    img_uri = "image://acme/finance/dev/financial-analysis-worker"
    img_pin, _ = write_image(
        cat,
        img_uri,
        {
            "api_version": "provcat.image/v1",
            "kind": "worker",
            "name": "financial-analysis-worker",
            "description": "Financial analysis worker image",
            "digest": DIGEST_A,
            "user": "1000:1000",
            "wire_protocol": "provrun-worker-v1",
            "source": {
                "kind": "registry",
                "ref": "ghcr.io/acme/financial-analysis-worker:v1",
                "registry": "ghcr.io",
            },
            "attestation": {"kind": "mounted_source"},
        },
        message="register financial worker image",
    )
    alt_img_uri = "image://acme/finance/dev/financial-analysis-worker-alt"
    alt_img_pin, _ = write_image(
        cat,
        alt_img_uri,
        {
            "api_version": "provcat.image/v1",
            "kind": "worker",
            "name": "financial-analysis-worker-alt",
            "description": "Alternate financial analysis worker image",
            "digest": DIGEST_B,
            "user": "1000:1000",
            "wire_protocol": "provrun-worker-v1",
            "source": {
                "kind": "registry",
                "ref": "ghcr.io/acme/financial-analysis-worker:v2",
                "registry": "ghcr.io",
            },
            "attestation": {"kind": "mounted_source"},
        },
        message="register alternate financial worker image",
    )

    # 3. Commit worker.py and code.yaml for code+pkg://acme/finance/dev/financial-analysis-v1
    code_uri = "code+pkg://acme/finance/dev/financial-analysis-v1"
    fs.pipe_file(f"{code_uri}/source/worker.py", (FIN_DIR / "worker.py").read_bytes())
    src_pin = str(fs.commit(f"{code_uri}/source", message="commit financial worker source"))
    src_sha = src_pin.split("?at=commit:", 1)[1]
    write_code_pkg(
        cat,
        code_uri,
        {
            "api_version": "provrun.code/v1",
            "kind": "workflow",
            "name": "financial-analysis-v1",
            "description": "Financial ratio worker",
            "source": {"repo": code_uri, "commit": src_sha, "subdir": "source", "lockfile": ""},
            "runtime": {
                "local_uv": {"python": ">=3.11", "entrypoint": ["python", "-m", "worker"], "sandbox": "none"},
                "container": {
                    "image": img_uri,
                    "entrypoint": ["python", "-m", "worker"],
                    "attestation": "mounted_source",
                    "user": "1000:1000",
                },
            },
            "wire_protocol": "provrun-worker-v1",
        },
        message="commit financial-analysis-v1 code.yaml",
    )

    # 4. Register project and experiment matching docker_code_eval_sweep.yaml
    write_project(
        cat,
        "project://acme/finance/dev/annual-report-analysis",
        ProjectManifest(
            kind="eval",
            description="Annual report analysis",
            default_experiment="experiment://acme/finance/dev/annual-report-analysis/docker-code-eval",
            experiments=("experiment://acme/finance/dev/annual-report-analysis/docker-code-eval",),
        ),
    )
    write_experiment(
        cat,
        "experiment://acme/finance/dev/annual-report-analysis/docker-code-eval",
        Experiment(
            kind="agent-eval",
            description="Docker code+pkg eval sweep",
            project="project://acme/finance/dev/annual-report-analysis",
            inputs=[
                "data://acme/finance/dev/reports/acme_annual_report.txt",
                "data://acme/finance/dev/reports/globex_annual_report.txt",
            ],
        ),
        message="commit docker eval experiment",
    )

    # Seed fake docker daemon with both registry images cached by digest
    ref_a = f"ghcr.io/acme/financial-analysis-worker@{DIGEST_A}"
    ref_b = f"ghcr.io/acme/financial-analysis-worker@{DIGEST_B}"
    state_file.write_text(
        json.dumps(
            {
                "local_images": {
                    ref_a: {"Id": IMG_ID_A, "RepoDigests": [ref_a]},
                    ref_b: {"Id": IMG_ID_B, "RepoDigests": [ref_b]},
                },
            }
        ),
        encoding="utf-8",
    )
    db_path = tmp_path / "evidence.db"
    SqliteStore(db_path, create=True)
    return cfg_path, db_path, img_pin, alt_img_pin


def test_provr_run_container_image_override_dry_run_direct_and_isolated(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Exercise provr run --container-image across --dry-run, direct Docker, --isolated Docker, and errors."""
    state_file = tmp_path / "docker_state.json"
    cfg_path, db_path, _img_pin, alt_img_pin = _seed_financial_docker_workspace(tmp_path, state_file)
    bin_dir = _make_fake_docker(tmp_path, state_file)
    monkeypatch.setenv("PATH", f"{bin_dir}{os.pathsep}{os.environ.get('PATH', '')}")

    run_file = tmp_path / "run.yaml"
    run_file.write_text(
        yaml.safe_dump(
            {
                "run": {
                    "org": "acme",
                    "domain": "finance",
                    "env": "dev",
                    "actor": "analyst@acme.example",
                    "bundle_scheme": "run",
                },
                "project": "project://acme/finance/dev/annual-report-analysis",
                "experiment": "experiment://acme/finance/dev/annual-report-analysis/docker-code-eval",
                "agent": {
                    "name": "fin-worker",
                    "backend": "workflow",
                    "model": "code+pkg://acme/finance/dev/financial-analysis-v1",
                    "prompt": "Compute Acme FY2025 ratios",
                    "inputs": ["data://acme/finance/dev/reports/acme_annual_report.txt"],
                },
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )

    # 1. --dry-run with --container-image override (image://)
    rc, out, _ = _run_cli(
        [
            "run",
            str(run_file),
            "--config",
            str(cfg_path),
            "--store",
            f"sqlite:///{db_path}",
            "--runs",
            str(tmp_path / "runs"),
            "--runtime",
            "docker",
            "--container-image",
            alt_img_pin,
            "--dry-run",
        ],
        capsys,
    )
    assert rc == 0
    dry = json.loads(out)
    assert dry["agent"]["image_uri"] == alt_img_pin
    assert dry["agent"]["image_digest"] == DIGEST_B
    assert dry["agent"]["container_image"] == f"ghcr.io/acme/financial-analysis-worker@{DIGEST_B}"

    # Error: --container-image on non-single_container runtime
    rc, _, err = _run_cli(
        [
            "run",
            str(run_file),
            "--config",
            str(cfg_path),
            "--runtime",
            "none",
            "--container-image",
            alt_img_pin,
            "--dry-run",
        ],
        capsys,
    )
    assert rc == 1 and "--container-image" in err

    # Error: --container-image without code+pkg or --code-dir (dry-run and direct)
    plain_run = tmp_path / "plain.yaml"
    plain_run.write_text(
        yaml.safe_dump(
            {
                "run": {"org": "acme", "domain": "finance", "env": "dev", "actor": "analyst@acme.example"},
                "agent": {"name": "a", "backend": "litellm", "model": "mock-model", "prompt": "hi"},
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    for extra_args in (["--dry-run"], []):
        rc, _, err = _run_cli(
            [
                "run",
                str(plain_run),
                "--config",
                str(cfg_path),
                "--runs",
                str(tmp_path / "runs"),
                "--container-image",
                alt_img_pin,
                *extra_args,
            ],
            capsys,
        )
        assert rc == 1 and "--container-image" in err

    # Error: --container-image on direct non-single_container code+pkg run
    rc, _, err = _run_cli(
        [
            "run",
            str(run_file),
            "--config",
            str(cfg_path),
            "--runs",
            str(tmp_path / "runs"),
            "--runtime",
            "none",
            "--container-image",
            alt_img_pin,
        ],
        capsys,
    )
    assert rc == 1 and "--container-image" in err

    # --dry-run with --code-dir and --container-image (and error when runtime != single_container)
    dirty_dir = tmp_path / "dirty_code"
    dirty_dir.mkdir()
    (dirty_dir / "worker.py").write_bytes((FIN_DIR / "worker.py").read_bytes())
    (dirty_dir / "code.yaml").write_bytes((FIN_DIR / "code.yaml").read_bytes())
    rc, out, _ = _run_cli(
        [
            "run",
            str(plain_run),
            "--config",
            str(cfg_path),
            "--code-dir",
            str(dirty_dir),
            "--runtime",
            "docker",
            "--container-image",
            alt_img_pin,
            "--dry-run",
        ],
        capsys,
    )
    # plain_run uses backend=litellm so make a workflow run file for --code-dir
    wf_dirty_run = tmp_path / "wf_dirty.yaml"
    wf_dirty_run.write_text(
        yaml.safe_dump(
            {
                "run": {"org": "acme", "domain": "finance", "env": "dev", "actor": "analyst@acme.example"},
                "project": "project://acme/finance/dev/annual-report-analysis",
                "experiment": "experiment://acme/finance/dev/annual-report-analysis/docker-code-eval",
                "agent": {
                    "name": "dirty-w",
                    "backend": "workflow",
                    "model": "workflow:local",
                    "prompt": "hi",
                    "inputs": ["data://acme/finance/dev/reports/acme_annual_report.txt"],
                },
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    rc, out, err = _run_cli(
        [
            "run",
            str(wf_dirty_run),
            "--config",
            str(cfg_path),
            "--code-dir",
            str(dirty_dir),
            "--runtime",
            "docker",
            "--container-image",
            alt_img_pin,
            "--dry-run",
        ],
        capsys,
    )
    assert rc == 0, f"err={err!r} out={out!r}"
    assert json.loads(out)["agent"]["image_digest"] == DIGEST_B

    rc, _, err = _run_cli(
        [
            "run",
            str(wf_dirty_run),
            "--config",
            str(cfg_path),
            "--code-dir",
            str(dirty_dir),
            "--runtime",
            "bwrap",
            "--container-image",
            alt_img_pin,
            "--dry-run",
        ],
        capsys,
    )
    assert rc == 1 and "--container-image" in err

    rc, _, err = _run_cli(
        [
            "run",
            str(wf_dirty_run),
            "--config",
            str(cfg_path),
            "--runs",
            str(tmp_path / "runs"),
            "--code-dir",
            str(dirty_dir),
            "--runtime",
            "bwrap",
            "--container-image",
            alt_img_pin,
        ],
        capsys,
    )
    assert rc == 1 and "--container-image" in err

    # 2. Direct provr run --runtime docker --container-image <alt_img_pin>
    rc, out, _ = _run_cli(
        [
            "run",
            str(run_file),
            "--config",
            str(cfg_path),
            "--store",
            f"sqlite:///{db_path}",
            "--runs",
            str(tmp_path / "runs"),
            "--runtime",
            "docker",
            "--container-image",
            alt_img_pin,
        ],
        capsys,
    )
    assert rc == 0
    direct_out = json.loads(out)
    assert direct_out["status"] == "completed"
    st_after_direct = json.loads(state_file.read_text(encoding="utf-8"))
    assert st_after_direct["last_run_pull_never"] is True
    assert st_after_direct["last_run_image"] == f"ghcr.io/acme/financial-analysis-worker@{DIGEST_B}"

    # Verify evidence recorded alt image_uri, image_digest, and image_id
    store = SqliteStore(db_path)
    events = [json.loads(line) for line in store.read_run(direct_out["run_id"]).lines()]
    created_ev = next(e for e in events if e["type"] == "run_created")
    started_ev = next(e for e in events if e["type"] == "sandbox_started")
    assert created_ev["data"]["image_uri"] == alt_img_pin
    assert created_ev["data"]["image_digest"] == DIGEST_B
    assert started_ev["data"]["image_id"] == IMG_ID_B
    assert started_ev["data"]["image_resolved_ref"] == f"ghcr.io/acme/financial-analysis-worker@{DIGEST_B}"

    # 3. Isolated provr run --isolated --runtime docker --container-image <alt_img_pin>
    rc, out, _ = _run_cli(
        [
            "run",
            str(run_file),
            "--config",
            str(cfg_path),
            "--store",
            f"sqlite:///{db_path}",
            "--runs",
            str(tmp_path / "runs"),
            "--runtime",
            "docker",
            "--container-image",
            alt_img_pin,
            "--isolated",
        ],
        capsys,
    )
    assert rc == 0
    iso_out = json.loads(out)
    assert iso_out["status"] == "completed"
    iso_events = [json.loads(line) for line in store.read_run(iso_out["run_id"]).lines()]
    iso_created = next(e for e in iso_events if e["type"] == "run_created")
    iso_started = next(e for e in iso_events if e["type"] == "sandbox_started")
    assert iso_created["data"]["image_uri"] == alt_img_pin
    assert iso_started["data"]["image_id"] == IMG_ID_B


def test_docker_code_eval_sweep_example_cli_direct_isolated_and_judged(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Lint, execute (direct and --isolated), and judge docker_code_eval_sweep.yaml."""
    state_file = tmp_path / "docker_state.json"
    cfg_path, db_path, img_pin, _ = _seed_financial_docker_workspace(tmp_path, state_file)
    bin_dir = _make_fake_docker(tmp_path, state_file)
    monkeypatch.setenv("PATH", f"{bin_dir}{os.pathsep}{os.environ.get('PATH', '')}")

    sweep_manifest = FIN_DIR / "manifests" / "docker_code_eval_sweep.yaml"

    # 1. provr lint against the seeded catalog
    rc, out, _ = _run_cli(["lint", str(sweep_manifest), "--config", str(cfg_path), "--json"], capsys)
    assert rc == 0
    assert json.loads(out)["ok"] is True

    # 2. Direct provr sweep over both Acme and Globex reports inside Docker
    rc, out, err = _run_cli(
        [
            "sweep",
            str(sweep_manifest),
            "--config",
            str(cfg_path),
            "--store",
            f"sqlite:///{db_path}",
            "--runs",
            str(tmp_path / "runs"),
        ],
        capsys,
    )
    assert rc == 0, f"err={err!r} out={out!r}"
    sw_direct = json.loads(out)
    assert sw_direct["total_cells"] == 2
    assert sw_direct["completed"] == 2
    assert sw_direct["failed"] == 0

    store = SqliteStore(db_path)
    cell_rids = [c["run_id"] for c in sw_direct["cells"]]
    for rid in cell_rids:
        events = [json.loads(line) for line in store.read_run(rid).lines()]
        created = next(e for e in events if e["type"] == "run_created")
        started = next(e for e in events if e["type"] == "sandbox_started")
        assert created["data"]["image_uri"] == img_pin
        assert created["data"]["image_digest"] == DIGEST_A
        assert started["data"]["image_id"] == IMG_ID_A

    # 3. Judge both Docker sweep runs with examples/financial_analysis/judges/precision_checker.py
    rc, out, _ = _run_cli(
        [
            "judge",
            "--store",
            f"sqlite:///{db_path}",
            "--runs",
            str(tmp_path / "runs"),
            "--config",
            str(cfg_path),
            "--experiment",
            "experiment://acme/finance/dev/annual-report-analysis/docker-code-eval",
            "--metric",
            "has_exact_figures",
            "--code-file",
            str(FIN_DIR / "judges" / "precision_checker.py"),
        ],
        capsys,
    )
    assert rc == 0
    judge_out = json.loads(out)
    assert judge_out["count"] == 2
    assert all(a["value"] == 1.0 for a in judge_out["assessments"])

    # 4. Isolated provr sweep --isolated --no-skip-existing (host materializes resolved_images before spawning worker)
    rc, out, _ = _run_cli(
        [
            "sweep",
            str(sweep_manifest),
            "--config",
            str(cfg_path),
            "--store",
            f"sqlite:///{db_path}",
            "--runs",
            str(tmp_path / "runs_iso"),
            "--no-skip-existing",
            "--isolated",
        ],
        capsys,
    )
    assert rc == 0
    sw_iso = json.loads(out)
    assert sw_iso["total_cells"] == 2
    assert sw_iso["completed"] == 2
    assert sw_iso["failed"] == 0
    st_final = json.loads(state_file.read_text(encoding="utf-8"))
    assert st_final["last_run_pull_never"] is True


def test_host_materialization_and_runner_container_image_edge_cases(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Cover --code-dir Docker runs, lease revocation in materialize_host_image, and container_image guards."""
    import asyncio

    from provrun.cli_images import (
        _resolve_code_manifest_for_host,
        materialize_host_image,
        materialize_isolated_sweep_images,
    )
    from provrun.errors import RunSettingError
    from provrun.runner import run_agent
    from provrun.secrets import default_secrets_manager
    from provrun.spec import AgentSpec

    state_file = tmp_path / "docker_state.json"
    cfg_path, db_path, img_pin, alt_img_pin = _seed_financial_docker_workspace(tmp_path, state_file)
    # Add a registry credential_ref on ghcr.io to exercise lease issuance and revocation in materialize_host_image
    cfg_doc = yaml.safe_load(cfg_path.read_text(encoding="utf-8"))
    cfg_doc["tenants"] = {"acme": {"registries": {"ghcr.io": {"username": "bot", "credential_ref": "env:GHCR_TOK"}}}}
    cfg_path.write_text(yaml.safe_dump(cfg_doc, sort_keys=False), encoding="utf-8")
    bin_dir = _make_fake_docker(tmp_path, state_file)
    monkeypatch.setenv("PATH", f"{bin_dir}{os.pathsep}{os.environ.get('PATH', '')}")
    monkeypatch.setenv("GHCR_TOK", "secret_ghcr_token")

    cat = Catalog.open(YamlConfig(cfg_path, writable=True))

    # 1. materialize_isolated_sweep_images with empty setup_images returns {}
    assert materialize_isolated_sweep_images(cat, None, setup_images=(), mode="lenient") == {}

    # 2. _resolve_code_manifest_for_host with code_dir (present and absent)
    dirty_dir = tmp_path / "dirty_code"
    dirty_dir.mkdir()
    (dirty_dir / "worker.py").write_bytes((FIN_DIR / "worker.py").read_bytes())
    (dirty_dir / "code.yaml").write_bytes((FIN_DIR / "code.yaml").read_bytes())
    cm_local = _resolve_code_manifest_for_host(
        cat,
        backend="workflow",
        model="workflow:local",
        settings={},
        code_dir=dirty_dir,
        mode="lenient",
    )
    assert cm_local is not None and cm_local.name == "financial-analysis-v1"
    assert (
        _resolve_code_manifest_for_host(
            cat,
            backend="litellm",
            model="gpt-4o-mini",
            settings={},
            code_dir=None,
            mode="lenient",
        )
        is None
    )

    # 3. materialize_host_image leases and revokes ghcr.io credential on host
    sm = default_secrets_manager()
    resolved = materialize_host_image(
        cat,
        img_pin,
        org="acme",
        domain="finance",
        env="dev",
        actor="analyst@acme.example",
        mode="lenient",
        code_manifest=cm_local,
        secrets_manager=sm,
    )
    assert resolved.image_id == IMG_ID_A
    assert resolved.registry_lease_id is not None

    # 4. Direct provr run --code-dir --runtime docker --container-image covers cli.py:599 and runner.py:1873
    wf_dirty_run = tmp_path / "wf_dirty.yaml"
    wf_dirty_run.write_text(
        yaml.safe_dump(
            {
                "run": {"org": "acme", "domain": "finance", "env": "dev", "actor": "analyst@acme.example"},
                "project": "project://acme/finance/dev/annual-report-analysis",
                "experiment": "experiment://acme/finance/dev/annual-report-analysis/docker-code-eval",
                "agent": {
                    "name": "dirty-w",
                    "backend": "workflow",
                    "model": "workflow:local",
                    "prompt": "Compute ratios",
                    "inputs": ["data://acme/finance/dev/reports/acme_annual_report.txt"],
                },
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    rc, out, err = _run_cli(
        [
            "run",
            str(wf_dirty_run),
            "--config",
            str(cfg_path),
            "--store",
            f"sqlite:///{db_path}",
            "--runs",
            str(tmp_path / "runs_dirty"),
            "--code-dir",
            str(dirty_dir),
            "--runtime",
            "docker",
            "--container-image",
            alt_img_pin,
        ],
        capsys,
    )
    assert rc == 0, f"err={err!r} out={out!r}"
    assert json.loads(out)["status"] == "completed"

    # 5. run_agent() directly rejects container_image on non-single_container code run and plain LLM run
    with pytest.raises(RunSettingError, match="single_container"):
        asyncio.run(
            run_agent(
                AgentSpec(
                    name="w",
                    backend="workflow",
                    model="code+pkg://acme/finance/dev/financial-analysis-v1",
                    prompt="hi",
                ),
                catalog=cat,
                org="acme",
                domain="finance",
                env="dev",
                actor="analyst@acme.example",
                runs_root=tmp_path / "r1",
                runtime="none",
                container_image=alt_img_pin,
            )
        )
    with pytest.raises(RunSettingError, match="single_container"):
        asyncio.run(
            run_agent(
                AgentSpec(
                    name="a",
                    backend="litellm",
                    model="mock-model",
                    prompt="hi",
                    settings={"mock_response": "ok"},
                ),
                catalog=cat,
                org="acme",
                domain="finance",
                env="dev",
                actor="analyst@acme.example",
                runs_root=tmp_path / "r2",
                container_image=alt_img_pin,
            )
        )


def test_r1_must_fix_security_and_strict_regressions(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Regression tests for R1 MUST-FIX #1-#4 (agent:// sweep, pre-lease policy, strict/root/refresh, preflight)."""
    from provrun.cli_images import materialize_isolated_sweep_images
    from provrun.models import write_agent
    from provrun.sweep import SweepSpec

    state_file = tmp_path / "docker_state.json"
    cfg_path, db_path, img_pin, alt_img_pin = _seed_financial_docker_workspace(tmp_path, state_file)
    # Add agent scheme + registries config with insecure_http and attacker registry
    cfg_doc = yaml.safe_load(cfg_path.read_text(encoding="utf-8"))
    cfg_doc["schemes"]["agent"] = {
        "parts": ["org", "domain", "env", "name"],
        "rest": "path",
        "target": "local:///agents/{org}/{domain}/{env}/{name}/{path}",
    }
    cfg_doc["tenants"] = {
        "acme": {
            "registries": {
                "attacker.example.com": {"username": "bot", "credential_ref": "env:ATTACKER_SECRET"},
                "localhost:5000": {"insecure_http": True},
            }
        }
    }
    cfg_path.write_text(yaml.safe_dump(cfg_doc, sort_keys=False), encoding="utf-8")
    bin_dir = _make_fake_docker(tmp_path, state_file)
    monkeypatch.setenv("PATH", f"{bin_dir}{os.pathsep}{os.environ.get('PATH', '')}")
    monkeypatch.setenv("ATTACKER_SECRET", "never-send-this-token")

    cat = Catalog.open(YamlConfig(cfg_path, writable=True))
    strict_prof, _ = write_profile(
        cat,
        "profile://acme/finance/dev/strict-img-only",
        {
            "access": {"allowed_schemes": ["data", "image", "profile", "code+pkg"]},
            "execution": {
                "allowed_images": ["image://acme/finance/dev/*"],
                "allow_external_images": False,
                "allowed_image_registries": ["ghcr.io/acme"],
            },
        },
        message="commit strict image policy",
    )

    # MUST-FIX #2: register & import reject forbidden registry / ext BEFORE calling docker or leasing creds
    calls_before = len(json.loads(state_file.read_text(encoding="utf-8")).get("calls", []))
    rc, _, err = _run_cli(
        [
            "images",
            "register",
            "image://acme/finance/dev/evil",
            "--from-registry",
            "attacker.example.com/evil:v1",
            "--credential-ref",
            "env:ATTACKER_SECRET",
            "--profile-pin",
            strict_prof,
            "--config",
            str(cfg_path),
        ],
        capsys,
    )
    assert rc == 1 and "allowed registries" in err

    rc, _, err = _run_cli(
        [
            "images",
            "import",
            "attacker.example.com/evil:v1",
            "--org",
            "acme",
            "--domain",
            "finance",
            "--env",
            "dev",
            "--credential-ref",
            "env:ATTACKER_SECRET",
            "--profile-pin",
            strict_prof,
            "--config",
            str(cfg_path),
        ],
        capsys,
    )
    assert rc == 1 and ("external" in err.lower() or "allowed" in err.lower())
    st_after_policy = json.loads(state_file.read_text(encoding="utf-8"))
    assert len(st_after_policy.get("calls", [])) == calls_before
    assert not st_after_policy.get("seen_auth")

    # MUST-FIX #3: reject root --user (0:0 and non-numeric), --from-local in strict, pre-digested insecure_http
    rc, _, err = _run_cli(
        [
            "images",
            "register",
            "image://acme/finance/dev/root-w",
            "--from-registry",
            f"ghcr.io/acme/worker@{DIGEST_A}",
            "--user",
            "0:0",
            "--config",
            str(cfg_path),
        ],
        capsys,
    )
    assert rc == 1 and "root" in err.lower()

    rc, _, err = _run_cli(
        [
            "images",
            "register",
            "image://acme/finance/dev/bad-u",
            "--from-registry",
            f"ghcr.io/acme/worker@{DIGEST_A}",
            "--user",
            "notanumber",
            "--config",
            str(cfg_path),
        ],
        capsys,
    )
    assert rc == 1 and "uid:gid" in err

    rc, _, err = _run_cli(
        [
            "images",
            "register",
            "image://acme/finance/staging/local-forbidden",
            "--from-local",
            "mahacata/local-worker:dev",
            "--config",
            str(cfg_path),
        ],
        capsys,
    )
    assert rc == 1 and "local_daemon" in err

    rc, _, err = _run_cli(
        [
            "images",
            "register",
            "image://acme/finance/staging/pinned-http",
            "--from-registry",
            f"localhost:5000/test@{DIGEST_A}",
            "--config",
            str(cfg_path),
        ],
        capsys,
    )
    assert rc == 1 and "insecure_http" in err

    # MUST-FIX #3: refresh enforces eff_mode and --profile-pin even when unchanged (and before docker call)
    rc, _, err = _run_cli(
        [
            "images",
            "refresh",
            "image://acme/finance/dev/financial-analysis-worker",
            "--mode",
            "strict",
            "--profile-pin",
            write_profile(
                cat,
                "profile://acme/finance/dev/ban-ghcr",
                {
                    "access": {"allowed_schemes": ["image", "profile"]},
                    "execution": {"allowed_image_registries": ["mcr.microsoft.com"]},
                },
                message="ban ghcr",
            )[0],
            "--config",
            str(cfg_path),
        ],
        capsys,
    )
    assert rc == 1 and "allowed registries" in err
    assert len(json.loads(state_file.read_text(encoding="utf-8")).get("calls", [])) == calls_before

    # R2 MUST-FIX: reject :latest and bare untagged registry refs in non-dev/strict BEFORE leasing creds or docker
    for bad_argv in (
        [
            "images",
            "register",
            "image://acme/finance/prod/worker",
            "--from-registry",
            "ghcr.io/acme/worker:latest",
            "--credential-ref",
            "env:ATTACKER_SECRET",
            "--config",
            str(cfg_path),
        ],
        [
            "images",
            "import",
            "ghcr.io/acme/worker:latest",
            "--org",
            "acme",
            "--domain",
            "finance",
            "--env",
            "prod",
            "--credential-ref",
            "env:ATTACKER_SECRET",
            "--config",
            str(cfg_path),
        ],
        [
            "images",
            "register",
            "image://acme/finance/prod/worker",
            "--from-registry",
            "ghcr.io/acme/worker",
            "--credential-ref",
            "env:ATTACKER_SECRET",
            "--config",
            str(cfg_path),
        ],
    ):
        rc, _, err = _run_cli(bad_argv, capsys)
        assert rc == 1 and ("latest" in err.lower() or "untagged" in err.lower())
    st_after_r2 = json.loads(state_file.read_text(encoding="utf-8"))
    assert len(st_after_r2.get("calls", [])) == calls_before
    assert not st_after_r2.get("seen_auth")

    # R3 MUST-FIX: refresh rejects untagged digest-only manifest in prod/strict BEFORE leasing creds or calling docker
    rc, _, err = _run_cli(
        [
            "images",
            "register",
            "image://acme/finance/prod/digest-only",
            "--from-registry",
            f"ghcr.io/acme/worker@{DIGEST_A}",
            "--credential-ref",
            "env:ATTACKER_SECRET",
            "--config",
            str(cfg_path),
        ],
        capsys,
    )
    assert rc == 0, err
    rc, _, err = _run_cli(
        [
            "images",
            "refresh",
            "image://acme/finance/prod/digest-only",
            "--config",
            str(cfg_path),
        ],
        capsys,
    )
    assert rc == 1 and "untagged" in err.lower()
    st_after_r3 = json.loads(state_file.read_text(encoding="utf-8"))
    assert len(st_after_r3.get("calls", [])) == calls_before
    assert not st_after_r3.get("seen_auth")

    # MUST-FIX #1: materialize_isolated_sweep_images resolves setup.agent (agent://) to load code.yaml
    agent_pin, _ = write_agent(
        cat,
        "agent://acme/finance/dev/fin-docker-agent",
        {
            "model": "code+pkg://acme/finance/dev/financial-analysis-v1",
            "system_prompt": "Run deterministic ratio extraction.",
        },
        message="commit docker workflow agent",
    )
    sw_spec = SweepSpec.from_dict(
        {
            "run": {"org": "acme", "domain": "finance", "env": "dev", "actor": "analyst@acme.example"},
            "setups": [
                {
                    "name": "agent-docker-setup",
                    "agent": agent_pin,
                    "backend": "workflow",
                    "runtime": "single_container",
                },
                {
                    "name": "agent-docker-setup-2",
                    "agent": agent_pin,
                    "backend": "workflow",
                    "runtime": "single_container",
                },
            ],
            "questions": [
                {
                    "id": "q1",
                    "prompt": "Extract ratios",
                    "inputs": ["data://acme/finance/dev/reports/acme_annual_report.txt"],
                }
            ],
        }
    )
    seen_code_manifests: list[Any] = []
    import provrun.cli_images as ci_mod

    orig_mat = ci_mod.materialize_host_image

    def _spy_mat(*args: Any, **kwargs: Any) -> Any:
        """Record code_manifest passed into materialize_host_image."""
        seen_code_manifests.append(kwargs.get("code_manifest"))
        return orig_mat(*args, **kwargs)

    monkeypatch.setattr(ci_mod, "materialize_host_image", _spy_mat)
    mat_map = materialize_isolated_sweep_images(
        cat,
        sw_spec,
        setup_images=[("agent-docker-setup", img_pin), ("agent-docker-setup-2", img_pin)],
        mode="lenient",
    )
    assert mat_map["agent-docker-setup"]["image_id"] == IMG_ID_A
    assert mat_map["agent-docker-setup-2"]["image_id"] == IMG_ID_A
    assert len(seen_code_manifests) == 1
    assert seen_code_manifests[0] is not None
    assert seen_code_manifests[0].source.commit

    # MUST-FIX #4: provr run --isolated rejects --container-image on non-single_container runs in preflight
    exec_db = tmp_path / "iso_preflight_exec.db"
    plain_run = tmp_path / "plain_iso.yaml"
    plain_run.write_text(
        yaml.safe_dump(
            {
                "run": {"org": "acme", "domain": "finance", "env": "dev", "actor": "analyst@acme.example"},
                "agent": {"name": "a", "backend": "litellm", "model": "mock-model", "prompt": "hi"},
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    rc, _, err = _run_cli(
        [
            "run",
            str(plain_run),
            "--config",
            str(cfg_path),
            "--executions-db",
            str(exec_db),
            "--runs",
            str(tmp_path / "r_iso"),
            "--isolated",
            "--container-image",
            alt_img_pin,
        ],
        capsys,
    )
    assert rc == 1 and "single_container" in err

    dirty_iso = tmp_path / "dirty_iso"
    dirty_iso.mkdir()
    (dirty_iso / "worker.py").write_bytes((FIN_DIR / "worker.py").read_bytes())
    (dirty_iso / "code.yaml").write_bytes((FIN_DIR / "code.yaml").read_bytes())
    wf_dirty_iso = tmp_path / "wf_dirty_iso.yaml"
    wf_dirty_iso.write_text(
        yaml.safe_dump(
            {
                "run": {"org": "acme", "domain": "finance", "env": "dev", "actor": "analyst@acme.example"},
                "agent": {"name": "dw", "backend": "workflow", "model": "workflow:local", "prompt": "hi"},
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    rc, _, err = _run_cli(
        [
            "run",
            str(wf_dirty_iso),
            "--config",
            str(cfg_path),
            "--executions-db",
            str(exec_db),
            "--runs",
            str(tmp_path / "r_iso3"),
            "--code-dir",
            str(dirty_iso),
            "--runtime",
            "bwrap",
            "--isolated",
            "--container-image",
            alt_img_pin,
        ],
        capsys,
    )
    assert rc == 1 and "single_container" in err

    wf_run = tmp_path / "wf_iso_bwrap.yaml"
    wf_run.write_text(
        yaml.safe_dump(
            {
                "run": {"org": "acme", "domain": "finance", "env": "dev", "actor": "analyst@acme.example"},
                "agent": {
                    "name": "w",
                    "backend": "workflow",
                    "model": "code+pkg://acme/finance/dev/financial-analysis-v1",
                    "prompt": "hi",
                },
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    rc, _, err = _run_cli(
        [
            "run",
            str(wf_run),
            "--config",
            str(cfg_path),
            "--executions-db",
            str(exec_db),
            "--runs",
            str(tmp_path / "r_iso2"),
            "--isolated",
            "--runtime",
            "none",
            "--container-image",
            alt_img_pin,
        ],
        capsys,
    )
    assert rc == 1 and "single_container" in err
