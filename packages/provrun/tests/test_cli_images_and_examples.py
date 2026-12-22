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
    rc, out, err = _run_cli(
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
    assert rc == 1 and "code-package-capable backend" in err.lower()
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


def test_pr2_minor_followups_provrun(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: Any) -> None:
    """Cover PR 2 provrun minor follow-ups across access, cli, code_pkg, docker, resolver, secrets, and sweep."""
    from provcat import (
        Catalog,
        ImageAttestation,
        ImageManifest,
        ImageSource,
        YamlConfig,
        write_image,
    )
    from provevi import EvidenceEvent, SqliteStore, compile_profile_policy, sha256_bytes
    from provrun.access import Grant, ResourceBroker, RunScope, StubBroker
    from provrun.code_pkg import CodeManifest, CodeSource, ContainerRuntime, resolve_container_runtime
    from provrun.docker_orchestrator import LocalDockerOrchestrator
    from provrun.errors import ProvrunError, RunSettingError
    from provrun.image_resolver import (
        ImageResolver,
        ResolvedImageContext,
        _canonical_hub_source_ref,
        _resolve_registry_username,
        _verify_resolved_image_matches_runtime,
    )
    from provrun.models import ModelResolver
    from provrun.orchestrator import ExecutionPlan, RuntimeConfig
    from provrun.runner import _preflight_container_image
    from provrun.secrets import ChainedSecretsManager, LocalEnvSecretsManager
    from provrun.spec import RunSettings
    from provrun.sweep import _find_existing_cell_run

    # 1. code_pkg: strict raw OCI root user rejection & empty container_image override
    cm_root = CodeManifest(
        kind="workflow",
        name="rootpkg",
        source=CodeSource(repo="code://acme/fin/prod/r", commit="a" * 40),
        container=ContainerRuntime(image=f"ghcr.io/acme/r@{DIGEST_A}", entrypoint=("python", "w.py"), user="0:0"),
    )
    with pytest.raises(RunSettingError, match="forbids root container user"):
        resolve_container_runtime(cm_root, mode="strict")
    with pytest.raises(RunSettingError, match="valid image ref"):
        resolve_container_runtime(cm_root, mode="lenient", image_override="")

    # 2. models.py: resolve_model allows code+pkg:// in strict mode
    store_root = tmp_path / "store"
    store_root.mkdir()
    cfg_path = tmp_path / "provcat.yaml"
    cfg_doc = {
        "stores": {"local": {"driver": "file", "root": str(store_root), "versioned": True}},
        "schemes": {
            "model": {
                "parts": ["org", "domain", "env", "provider", "name"],
                "rest": "path",
                "target": "local:///m/{org}/{domain}/{env}/{provider}/{name}/{path}",
            },
            "image": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "local:///i/{org}/{domain}/{env}/{path}",
                "pass_selector": True,
            },
            "code+pkg": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///c/{org}/{domain}/{env}/{name}/{path}",
            },
        },
        "registries": {
            "insecure.local": {"insecure_http": True, "username_ref": "env:REG_USER"},
            "ghcr.io": {
                "username_ref": "env:REG_USER",
                "credential_ref": "env:REG_PASS",
                "mirrors": ["mirror.local/ghcr"],
            },
            "mirror.local": {"insecure_http": True},
        },
        "cache": {"root": str(tmp_path / "cache")},
    }
    cfg_path.write_text(yaml.safe_dump(cfg_doc, sort_keys=False), encoding="utf-8")
    cat = Catalog.open(YamlConfig(cfg_path, writable=True))
    assert ModelResolver().resolve_model(cat, "code+pkg://acme/fin/prod/w", env="prod", mode="strict") is None

    # 3. runner._preflight_container_image: insecure_http rejected outside dev even when profile is None
    ins_pin, _ = write_image(
        cat,
        "image://acme/fin/prod/ins",
        ImageManifest(
            kind="worker",
            name="ins",
            digest=DIGEST_A,
            source=ImageSource(kind="registry", ref="insecure.local/acme/ins:v1"),
            attestation=ImageAttestation(kind="mounted_source"),
        ),
        mode="strict",
    )
    cm_ins = CodeManifest(
        kind="workflow",
        name="inspkg",
        source=CodeSource(repo="code://acme/fin/prod/r", commit="a" * 40),
        container=ContainerRuntime(image=ins_pin, entrypoint=("python", "w.py")),
    )
    with pytest.raises(RunSettingError, match="insecure_http=true"):
        _preflight_container_image(cat, cm_ins, org="acme", env="prod", mode="strict", profile=None)

    # 4. image_resolver helpers: empty ref, invalid URIs in from_dict, username_ref, canonical Hub ref, auto_register
    with pytest.raises(RunSettingError, match="non-empty"):
        _verify_resolved_image_matches_runtime(
            ResolvedImageContext(image_resolved_ref="", image_id=IMG_ID_A, image_uri="image://acme/fin/dev/x"),
            image_ref_or_uri="image://acme/fin/dev/x",
            mode="lenient",
        )
    with pytest.raises(RunSettingError, match="non-empty"):
        _verify_resolved_image_matches_runtime(
            ResolvedImageContext(image_resolved_ref="", image_id=IMG_ID_A),
            image_ref_or_uri="ghcr.io/acme/x:v1",
            mode="lenient",
        )
    with pytest.raises(RunSettingError, match="invalid resolved image_uri"):
        ResolvedImageContext.from_dict({"image_resolved_ref": "x", "image_id": IMG_ID_A, "image_uri": "data://a/b/c"})
    with pytest.raises(RunSettingError, match="invalid resolved image_pinned_uri"):
        ResolvedImageContext.from_dict({"image_resolved_ref": "x", "image_id": IMG_ID_A, "image_pinned_uri": "bad://x"})

    sm_u = LocalEnvSecretsManager(environ={"REG_USER": "bot-user", "EMPTY_USER": "   ", "REG_PASS": "tok"})
    assert _resolve_registry_username({"username_ref": "env:REG_USER"}, sm_u) == "bot-user"
    with pytest.raises(RunSettingError, match="SecretsManager required"):
        _resolve_registry_username({"username_ref": "env:REG_USER"}, None)
    with pytest.raises(RunSettingError, match="empty value"):
        _resolve_registry_username({"username_ref": "env:EMPTY_USER"}, sm_u)

    assert _canonical_hub_source_ref("python:3.13") == "docker.io/library/python:3.13"
    assert _canonical_hub_source_ref("index.docker.io/python:3.13") == "docker.io/library/python:3.13"
    assert _canonical_hub_source_ref("index.docker.io/org/app:v1") == "docker.io/org/app:v1"
    assert _canonical_hub_source_ref("org/app:v1") == "docker.io/org/app:v1"
    assert _canonical_hub_source_ref("ghcr.io/acme/app:v1") == "ghcr.io/acme/app:v1"

    # auto_register_external_image re-validates existing manifest against policy & filters RepoDigests by repo
    ext_uri = "image://acme/fin/dev/ext/docker.io/library/python/3.13-slim"
    write_image(
        cat,
        ext_uri,
        ImageManifest(
            kind="base",
            name="3.13-slim",
            digest=DIGEST_A,
            source=ImageSource(kind="registry", ref="docker.io/library/python:3.13-slim"),
            uri=ext_uri,
            origin="ext",
        ),
    )
    pol_deny_hub = compile_profile_policy(
        {
            "execution": {
                "allow_external_images": True,
                "image_auto_register": True,
                "allowed_image_registries": ["ghcr.io"],
            }
        }
    )
    with pytest.raises(Exception, match="allowed registries"):
        ImageResolver().auto_register_external_image(
            cat, "python:3.13-slim", org="acme", domain="fin", env="dev", policy=pol_deny_hub
        )
    pol_allow_hub = compile_profile_policy(
        {
            "execution": {
                "allow_external_images": True,
                "image_auto_register": True,
                "allowed_image_registries": ["docker.io"],
            }
        }
    )
    got_ex = ImageResolver().auto_register_external_image(
        cat, "python:3.13-slim", org="acme", domain="fin", env="dev", policy=pol_allow_hub
    )
    assert got_ex.digest == DIGEST_A

    # 5. access.py: _ProfileBoundBroker delegation and outer profile enforcement
    scope_dev = RunScope("r1", "acme", "fin", "dev", "alice")
    unreg_ext_tag = "image://acme/fin/dev/ext/ghcr.io/acme/newapp/v2"
    g_unreg, _, _ = ResourceBroker(
        [unreg_ext_tag], profile=pol_allow_hub, secrets_manager=sm_u
    ).authorize_container_image(scope_dev, unreg_ext_tag, catalog=cat, env="dev", auto_register=True)
    assert not g_unreg.granted and "allowed registries" in g_unreg.reason

    minted = ImageManifest(
        kind="base",
        name="v2",
        digest=DIGEST_A,
        source=ImageSource(kind="registry", ref="ghcr.io/acme/newapp:v2"),
        uri=unreg_ext_tag,
        origin="ext",
    )

    # _ProfileBoundBroker delegates to custom inner broker and revokes lease on outer profile deny
    called_inner: list[str] = []

    class _CustomBroker(StubBroker):
        def authorize_container_image(self, ctx, image_ref, **kw):
            called_inner.append(image_ref)
            lease = sm_u.resolve("env:REG_PASS")
            m_ret = minted if image_ref.startswith("image://") else None
            if image_ref == "image://acme/fin/dev/with-mirror":
                from provcat import read_image

                m_ret = read_image(cat, image_ref)
            return (
                Grant("g-c", image_ref, "pinned_read", "grant", "ok", None, "custom", lease_id=lease.lease_id),
                m_ret,
                lease,
            )

    pol_ghcr_only = compile_profile_policy(
        {"execution": {"allow_external_images": True, "allowed_image_registries": ["ghcr.io", "mirror.local"]}}
    )
    pb_ok = _CustomBroker([unreg_ext_tag], physical_schemes=frozenset()).with_profile(pol_ghcr_only)
    g_pb1, m_pb1, l_pb1 = pb_ok.authorize_container_image(
        scope_dev, unreg_ext_tag, catalog=cat, env="dev", secrets_manager=sm_u
    )
    assert g_pb1.granted and m_pb1 is minted and called_inner == [unreg_ext_tag]
    assert l_pb1 is not None
    sm_u.revoke(l_pb1)

    pol_deny_reg = compile_profile_policy(
        {"execution": {"allow_external_images": True, "allowed_image_registries": ["docker.io"]}}
    )
    pb_deny = _CustomBroker([unreg_ext_tag], physical_schemes=frozenset()).with_profile(pol_deny_reg)
    g_pb2, _, l_pb2 = pb_deny.authorize_container_image(
        scope_dev, unreg_ext_tag, catalog=cat, env="dev", secrets_manager=sm_u
    )
    assert not g_pb2.granted and l_pb2 is None
    g_pb3, _, _ = pb_deny.authorize_container_image(
        scope_dev, "image://bad", catalog=cat, env="dev", secrets_manager=sm_u
    )
    assert not g_pb3.granted
    # profile=None fast-path + source.mirrors propagation in _ProfileBoundBroker
    from provrun.access import _ProfileBoundBroker

    mir_uri = "image://acme/fin/dev/with-mirror"
    write_image(
        cat,
        mir_uri,
        ImageManifest(
            kind="worker",
            name="with-mirror",
            digest=DIGEST_A,
            source=ImageSource(
                kind="registry",
                ref=f"ghcr.io/acme/mir@{DIGEST_A}",
                mirrors=("mirror.local/cache",),
            ),
            uri=mir_uri,
        ),
    )
    g_none, m_none, _ = _ProfileBoundBroker(
        inner=_CustomBroker([mir_uri], physical_schemes=frozenset()), profile=None
    ).authorize_container_image(scope_dev, mir_uri, catalog=cat, env="dev", secrets_manager=sm_u)
    assert g_none.granted and m_none is not None
    pol_allow_mir = compile_profile_policy(
        {"execution": {"allowed_image_registries": ["ghcr.io/acme", "mirror.local"]}}
    )
    g_mir, _, _ = (
        _CustomBroker([mir_uri], physical_schemes=frozenset())
        .with_profile(pol_allow_mir)
        .authorize_container_image(scope_dev, mir_uri, catalog=cat, env="dev", secrets_manager=sm_u)
    )
    assert g_mir.granted

    # ResolvedImageContext.from_dict pinned URI validation (valid + invalid)
    valid_pin_uri = f"{mir_uri}?at=commit:{'a' * 40}"
    ctx_pin = ResolvedImageContext.from_dict(
        {"image_resolved_ref": f"ghcr.io/acme/mir@{DIGEST_A}", "image_id": IMG_ID_A, "image_pinned_uri": valid_pin_uri}
    )
    assert ctx_pin.image_pinned_uri == valid_pin_uri
    with pytest.raises(RunSettingError, match="invalid resolved image_pinned_uri"):
        ResolvedImageContext.from_dict(
            {
                "image_resolved_ref": f"ghcr.io/acme/mir@{DIGEST_A}",
                "image_id": IMG_ID_A,
                "image_pinned_uri": "image://bad",
            }
        )

    # 6. docker_orchestrator._validate_plan when runtime_config.image is None and resolved_image is present
    orch = LocalDockerOrchestrator(work_dir=tmp_path / "orch", catalog=cat)
    rs_strict = RunSettings(org="acme", domain="fin", env="prod", actor="alice")
    p_ok = ExecutionPlan(
        kind="single_run",
        run_settings=rs_strict,
        runtime_config=RuntimeConfig(topology="single_container", image=None),
        payload={
            "mode": "strict",
            "resolved_image": ResolvedImageContext(
                image_resolved_ref=f"docker.io/acme/a@{DIGEST_A}",
                image_id=IMG_ID_A,
                image_digest=DIGEST_A,
                image_source_kind="registry",
                attestation_verified=True,
            ).to_dict(),
        },
    )
    orch._validate_plan(p_ok)
    for bad_payload, msg in (
        ({"mode": "strict", "resolved_image": {"image_resolved_ref": ""}}, "valid ResolvedImageContext"),
        (
            {
                "mode": "strict",
                "resolved_image": {"image_resolved_ref": "ghcr.io/a", "image_id": IMG_ID_A, "image_uri": "data://a/b"},
            },
            "invalid resolved image_uri",
        ),
        (
            {
                "mode": "strict",
                "resolved_image": {
                    "image_resolved_ref": "ghcr.io/a:v1",
                    "image_id": IMG_ID_A,
                    "image_source_kind": "local_daemon",
                },
            },
            "local_daemon|registry",
        ),
    ):
        with pytest.raises(RunSettingError, match=msg):
            orch._validate_plan(
                ExecutionPlan(
                    kind="single_run",
                    run_settings=rs_strict,
                    runtime_config=RuntimeConfig(topology="single_container", image=None),
                    payload=bad_payload,
                )
            )
    with pytest.raises(RunSettingError, match="invalid resolved image_uri"):
        orch._validate_plan(
            ExecutionPlan(
                kind="single_run",
                run_settings=rs_strict,
                runtime_config=RuntimeConfig(topology="single_container", image=f"ghcr.io/acme/a@{DIGEST_A}"),
                payload={
                    "mode": "strict",
                    "resolved_image": {
                        "image_resolved_ref": f"ghcr.io/acme/a@{DIGEST_A}",
                        "image_id": IMG_ID_A,
                        "image_uri": "data://a/b",
                    },
                },
            )
        )

    # 7. ChainedSecretsManager.register_temp_path deletes immediately if revoked on child manager
    child_sm = LocalEnvSecretsManager(environ={"K": "V"})
    chain_sm = ChainedSecretsManager([child_sm])
    l_ch = child_sm.resolve("env:K")
    child_sm.revoke(l_ch)
    tmp_auth = tmp_path / "already-revoked-dir"
    tmp_auth.mkdir()
    chain_sm.register_temp_path(l_ch.lease_id, tmp_auth)
    assert not tmp_auth.exists()

    # 8. cli.py --code-dir missing code.yaml & cli_images corrupt manifest + digest-only refresh + selector refresh
    empty_dir = tmp_path / "empty_code_dir"
    empty_dir.mkdir()
    run_wf = tmp_path / "run_wf.yaml"
    run_wf.write_text(
        yaml.safe_dump(
            {
                "run": {"org": "acme", "domain": "fin", "env": "dev", "actor": "alice"},
                "agent": {"name": "w", "backend": "workflow", "model": "workflow:x", "prompt": "hi"},
            }
        ),
        encoding="utf-8",
    )
    rc_cd, _, err_cd = _run_cli(["run", str(run_wf), "--config", str(cfg_path), "--code-dir", str(empty_dir)], capsys)
    assert rc_cd == 1 and "does not contain a code.yaml" in err_cd

    # cli.py valid --code-dir selects single_container and constructs LocalDockerOrchestrator with secrets_manager
    valid_code_dir = tmp_path / "valid_code_dir"
    valid_code_dir.mkdir()
    (valid_code_dir / "code.yaml").write_text(
        yaml.safe_dump(
            {
                "api_version": "provrun.code/v1",
                "kind": "workflow",
                "name": "cd-worker",
                "source": {"repo": "code://acme/fin/dev/cd-worker", "commit": "a" * 40},
                "runtime": {
                    "container": {
                        "image": f"ghcr.io/acme/mir@{DIGEST_A}",
                        "entrypoint": ["python3", "-c", "print(1)"],
                    }
                },
            }
        ),
        encoding="utf-8",
    )
    captured_orch_sm: list[Any] = []
    orig_orch_init = LocalDockerOrchestrator.__init__

    def _spy_orch_init(self, *a, **kw):
        captured_orch_sm.append(kw.get("secrets_manager"))
        orig_orch_init(self, *a, **kw)

    async def _stop_submit(self, plan, **kw):
        raise ProvrunError("stop-after-init")

    with monkeypatch.context() as mp:
        mp.setattr(LocalDockerOrchestrator, "__init__", _spy_orch_init)
        mp.setattr(LocalDockerOrchestrator, "submit", _stop_submit)
        rc_cd_ok, _, err_cd_ok = _run_cli(
            [
                "run",
                str(run_wf),
                "--config",
                str(cfg_path),
                "--code-dir",
                str(valid_code_dir),
                "--runtime",
                "docker",
            ],
            capsys,
        )
    assert rc_cd_ok == 1 and "stop-after-init" in err_cd_ok
    assert captured_orch_sm and captured_orch_sm[0] is not None

    cat.put("image://acme/fin/dev/corrupt/image.yaml", b"api_version: bad\nname: corrupt\n")
    cat.commit("image://acme/fin/dev/corrupt", "corrupt manifest")
    rc_ls1, out_ls1, _ = _run_cli(["images", "list", "--config", str(cfg_path), "--json"], capsys)
    assert rc_ls1 == 0 and any(i.get("valid") is False for i in json.loads(out_ls1)["images"])
    rc_ls2, _, err_ls2 = _run_cli(["images", "list", "--config", str(cfg_path)], capsys)
    assert rc_ls2 == 0 and "ERROR=" in err_ls2

    rc_rsel, _, err_rsel = _run_cli(
        ["images", "refresh", f"{ext_uri}?at=commit:{'a' * 40}", "--config", str(cfg_path)], capsys
    )
    assert rc_rsel == 1 and "selectorless" in err_rsel

    dig_only_uri = "image://acme/fin/dev/ext/ghcr.io/acme/digonly/_digest"
    write_image(
        cat,
        dig_only_uri,
        ImageManifest(
            kind="base",
            name="_digest",
            digest=DIGEST_A,
            source=ImageSource(kind="registry", ref="ghcr.io/acme/digonly"),
            uri=dig_only_uri,
            origin="ext",
        ),
    )
    rc_rdig, _, err_rdig = _run_cli(["images", "refresh", dig_only_uri, "--config", str(cfg_path)], capsys)
    assert rc_rdig == 1 and "cannot refresh digest-only" in err_rdig

    # 9. sweep._find_existing_cell_run image_uri, image_yaml_sha256, and image_id staleness checks
    ev_store = SqliteStore(tmp_path / "sweep_ev.db")
    rdir = tmp_path / "r1"
    rdir.mkdir()
    rw = ev_store.open_run("run-20260101T000030Z-00000030", rdir)
    rc_ev = EvidenceEvent(
        run_id="run-20260101T000030Z-00000030",
        seq=0,
        time="2026-01-01T00:00:00Z",
        type="run_created",
        component="RunContext",
        actor="alice",
        data={
            "org": "acme",
            "domain": "fin",
            "env": "dev",
            "mode": "lenient",
            "agent": "s1",
            "spec": {"name": "s1", "backend": "workflow", "model": "m", "prompt": "p"},
            "runtime": "single_container",
            "code_pin": "cp1",
            "image_digest": DIGEST_A,
            "image_uri": "image://acme/fin/dev/w?at=commit:1111111111111111111111111111111111111111",
            "image_yaml_sha256": "sha1",
            "container_image": IMG_ID_A,
        },
    ).line()
    rw.append(rc_ev)
    rw.append(
        EvidenceEvent(
            run_id="run-20260101T000030Z-00000030",
            seq=1,
            time="2026-01-01T00:00:01Z",
            type="run_completed",
            component="RunContext",
            actor="alice",
            data={"status": "completed"},
            prev=sha256_bytes(rc_ev.encode()),
        ).line()
    )
    rw.seal({"run_id": "run-20260101T000030Z-00000030", "status": "completed", "complete": True})
    from provevi.sqlite import spec_sha256

    base_kw = dict(
        agent_id="acme/fin/dev/s1",
        spec_hash=spec_sha256({"name": "s1", "backend": "workflow", "model": "m", "prompt": "p"}),
        experiment=None,
        app=None,
        mode="lenient",
        bundle_scheme=None,
        parent_run=None,
        prompt="p",
        expected_inputs=(),
        expected_runtime="single_container",
        expected_code_pin="cp1",
        expected_image_digest=DIGEST_A,
    )
    assert _find_existing_cell_run(ev_store, **base_kw, expected_image_uri="image://acme/fin/dev/other") is None
    assert _find_existing_cell_run(ev_store, **base_kw, expected_image_yaml_sha256="sha2") is None
    assert _find_existing_cell_run(ev_store, **base_kw, expected_image_id="sha256:" + "f" * 64) is None
    assert (
        _find_existing_cell_run(
            ev_store,
            **base_kw,
            expected_image_uri="image://acme/fin/dev/w?at=commit:1111111111111111111111111111111111111111",
            expected_image_yaml_sha256="sha1",
            expected_image_id=IMG_ID_A,
        )
        is not None
    )


def test_pr2_r1_adversarial_must_fix_regressions(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: Any) -> None:
    """Regression tests for PR 2 Round 1 adversarial MUST-FIX findings (#1, #2, #4, #5, #6)."""
    import asyncio

    from provcat import (
        Catalog,
        ImageAttestation,
        ImageManifest,
        ImageSource,
        YamlConfig,
        read_image,
        write_image,
    )
    from provevi import EvidenceEvent, SqliteStore, compile_profile_policy, sha256_bytes
    from provevi.sqlite import spec_sha256
    from provrun.access import Grant, RunScope, StubBroker
    from provrun.docker_orchestrator import LocalDockerOrchestrator
    from provrun.errors import RunSettingError
    from provrun.executors import DagRunExecutor
    from provrun.image_resolver import ImageResolver, ResolvedImageContext
    from provrun.orchestrator import ExecutionPlan, RuntimeConfig
    from provrun.spec import AgentSpec, RunSettings
    from provrun.sweep import SweepQuestion, SweepSetup, SweepSpec, _find_existing_cell_run

    store_root = tmp_path / "store"
    store_root.mkdir()
    cfg_path = tmp_path / "provcat.yaml"
    cfg_doc = {
        "stores": {"local": {"driver": "file", "root": str(store_root), "versioned": True}},
        "schemes": {
            "image": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "local:///i/{org}/{domain}/{env}/{path}",
                "pass_selector": True,
            },
            "code+pkg": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///c/{org}/{domain}/{env}/{name}/{path}",
                "pass_selector": True,
            },
        },
        "registries": {
            "ghcr.io": {"mirrors": ["mirror.local"]},
            "mirror.local": {"insecure_http": True},
        },
    }
    cfg_path.write_text(yaml.safe_dump(cfg_doc, sort_keys=False), encoding="utf-8")
    cat = Catalog.open(YamlConfig(cfg_path, writable=True))

    # MUST-FIX #1: _validate_plan enforces _verify_resolved_image_matches_runtime and ProfilePolicy when image is None
    own_uri = "image://acme/fin/prod/ok-worker"
    write_image(
        cat,
        own_uri,
        ImageManifest(
            kind="worker",
            name="ok-worker",
            digest=DIGEST_A,
            source=ImageSource(kind="registry", ref=f"ghcr.io/acme/ok@{DIGEST_A}"),
            attestation=ImageAttestation(kind="mounted_source"),
            uri=own_uri,
        ),
    )
    own_m = read_image(cat, own_uri)
    orch = LocalDockerOrchestrator(work_dir=tmp_path / "orch", catalog=cat)
    rs_prod = RunSettings(org="acme", domain="fin", env="prod", actor="alice")
    pol_no_ext = compile_profile_policy({"execution": {"allow_external_images": False}})
    # Missing image:// in catalog -> RunSettingError
    with pytest.raises(RunSettingError, match="cannot resolve image"):
        orch._validate_plan(
            ExecutionPlan(
                kind="single_run",
                run_settings=rs_prod,
                runtime_config=RuntimeConfig(topology="single_container", image=None),
                payload={
                    "mode": "strict",
                    "resolved_image": {
                        "image_resolved_ref": f"ghcr.io/acme/missing@{DIGEST_A}",
                        "image_id": IMG_ID_A,
                        "image_digest": DIGEST_A,
                        "image_uri": "image://acme/fin/prod/missing",
                        "attestation_verified": True,
                    },
                },
            )
        )
    # Root user / bad image_id / untrusted attestation rejected even when runtime_config.image is None and catalog=None
    orch_nocat = LocalDockerOrchestrator(work_dir=tmp_path / "orch_nc", catalog=None)
    with pytest.raises(RunSettingError, match="root|user|image_id|attestation"):
        orch_nocat._validate_plan(
            ExecutionPlan(
                kind="single_run",
                run_settings=rs_prod,
                runtime_config=RuntimeConfig(topology="single_container", image=None),
                profile=pol_no_ext,
                payload={
                    "mode": "strict",
                    "resolved_image": {
                        "image_resolved_ref": "evil.example/x:latest",
                        "image_id": "bad",
                        "image_digest": DIGEST_A,
                        "image_uri": "image://acme/fin/prod/ext/evil.example/x/latest",
                        "user": "0:0",
                        "attestation_kind": "none",
                    },
                },
            )
        )
    # External image rejected by ProfilePolicy when runtime_config.image is None
    ext_prod_uri = "image://acme/fin/prod/ext/docker.io/library/python/3.13"
    write_image(
        cat,
        ext_prod_uri,
        ImageManifest(
            kind="base",
            name="3.13",
            digest=DIGEST_A,
            source=ImageSource(kind="registry", ref=f"docker.io/library/python@{DIGEST_A}"),
            attestation=ImageAttestation(kind="mounted_source"),
            uri=ext_prod_uri,
            origin="ext",
        ),
    )
    ext_m = read_image(cat, ext_prod_uri)
    with pytest.raises(RunSettingError, match="external"):
        orch._validate_plan(
            ExecutionPlan(
                kind="single_run",
                run_settings=rs_prod,
                runtime_config=RuntimeConfig(topology="single_container", image=None),
                profile=pol_no_ext,
                payload={
                    "mode": "strict",
                    "resolved_image": ResolvedImageContext(
                        image_resolved_ref=f"docker.io/library/python@{DIGEST_A}",
                        image_id=IMG_ID_A,
                        image_uri=ext_m.uri,
                        image_pinned_uri=ext_m.pinned_uri,
                        image_yaml_sha256=ext_m.sha256,
                        image_digest=DIGEST_A,
                        image_source_kind="registry",
                        attestation_verified=True,
                    ).to_dict(),
                },
            )
        )
    # Valid own image with runtime_config.image=None succeeds when catalog allows HTTP (dev/lenient)
    rs_dev = RunSettings(org="acme", domain="fin", env="dev", actor="alice")
    orch._validate_plan(
        ExecutionPlan(
            kind="single_run",
            run_settings=rs_dev,
            runtime_config=RuntimeConfig(topology="single_container", image=None),
            profile=pol_no_ext,
            payload={
                "mode": "lenient",
                "resolved_image": ResolvedImageContext(
                    image_resolved_ref=f"ghcr.io/acme/ok@{DIGEST_A}",
                    image_id=IMG_ID_A,
                    image_uri=own_m.uri,
                    image_pinned_uri=own_m.pinned_uri,
                    image_yaml_sha256=own_m.sha256,
                    image_digest=DIGEST_A,
                    image_source_kind="registry",
                    attestation_verified=True,
                ).to_dict(),
            },
        )
    )

    # MUST-FIX #2: _ProfileBoundBroker blocks auto_register BEFORE inner/catalog mutation + passes ambient_ok + mirrors
    scope_dev = RunScope(run_id="r-r1", org="acme", domain="fin", env="dev", actor="alice")
    auto_calls: list[dict[str, Any]] = []

    def _spy_auto(self, catalog_arg, raw_ref, **kw):
        auto_calls.append({"raw_ref": raw_ref, **kw})
        return ext_m

    monkeypatch.setattr(ImageResolver, "auto_register_external_image", _spy_auto)
    pol_no_auto = compile_profile_policy(
        {
            "execution": {
                "allow_external_images": True,
                "image_auto_register": False,
            },
            "access": {"ambient_credentials_allowed": False},
        }
    )
    g_no_auto, _, _ = (
        StubBroker(["image://acme/fin/dev/ext/"], physical_schemes=frozenset())
        .with_profile(pol_no_auto)
        .authorize_container_image(scope_dev, "python:3.13", catalog=cat, env="dev", mode="lenient", auto_register=True)
    )
    assert not g_no_auto.granted and auto_calls == []

    # Broker.authorize_container_image forwards ambient_credentials_allowed=False on raw OCI auto_register
    pol_allow_auto_no_amb = compile_profile_policy(
        {
            "execution": {
                "allow_external_images": True,
                "image_auto_register": True,
            },
            "access": {"ambient_credentials_allowed": False},
        }
    )
    StubBroker(["image://acme/fin/dev/ext/"], physical_schemes=frozenset()).with_profile(
        pol_allow_auto_no_amb
    ).authorize_container_image(scope_dev, "python:3.12", catalog=cat, env="dev", mode="lenient", auto_register=True)
    assert len(auto_calls) == 1 and auto_calls[0]["ambient_credentials_allowed"] is False

    # Custom inner broker overriding authorize_container_image: outer profile pre-checks raw OCI & mirrors
    inner_hits: list[str] = []

    class _CustomInner(StubBroker):
        def authorize_container_image(self, ctx, image_ref, **kw):
            inner_hits.append(image_ref)
            return Grant("g1", image_ref, "pinned_read", "grant", "ok", None, "custom"), None, None

    # Raw OCI ref with forbidden mirror blocked BEFORE custom inner runs
    pol_no_mirror = compile_profile_policy({"execution": {"allowed_image_registries": ["ghcr.io/acme"]}})
    g_c2, _, _ = (
        _CustomInner([], physical_schemes=frozenset())
        .with_profile(pol_no_mirror)
        .authorize_container_image(scope_dev, f"ghcr.io/acme/app@{DIGEST_A}", catalog=cat, env="dev", mode="lenient")
    )
    assert not g_c2.granted and inner_hits == []
    # Raw OCI ref allowed when both registry and mirror are allowed (also exercises manifest is None post-check)
    pol_with_mirror = compile_profile_policy(
        {"execution": {"allowed_image_registries": ["ghcr.io/acme", "mirror.local"]}}
    )
    g_c3, _, _ = (
        _CustomInner([], physical_schemes=frozenset())
        .with_profile(pol_with_mirror)
        .authorize_container_image(
            scope_dev, f"ghcr.io/acme/app@{DIGEST_A}", catalog=cat, env="dev", mode="lenient", auto_register=True
        )
    )
    assert g_c3.granted and inner_hits == [f"ghcr.io/acme/app@{DIGEST_A}"]
    # Nested _ProfileBoundBroker wrapping custom inner covers loop in _inner_overrides_authorize_container_image
    g_c4, _, _ = (
        _CustomInner([], physical_schemes=frozenset())
        .with_profile(pol_with_mirror)
        .with_profile(pol_with_mirror)
        .authorize_container_image(scope_dev, f"ghcr.io/acme/app@{DIGEST_A}", catalog=None, env="dev", mode="lenient")
    )
    assert g_c4.granted

    # MUST-FIX #4 & #5: DagRunExecutor normalizes settings["runtime"]="docker" & sweep resolves local_daemon/image.yaml
    loc_uri = "image://acme/fin/dev/local-w"
    write_image(
        cat,
        loc_uri,
        ImageManifest(
            kind="worker",
            name="local-w",
            image_id=IMG_ID_A,
            source=ImageSource(kind="local_daemon", ref="local/w:v1"),
            uri=loc_uri,
        ),
    )
    loc_m1 = read_image(cat, loc_uri)
    cp_uri = "code+pkg://acme/fin/dev/local-pkg"
    cat.put(
        f"{cp_uri}/code.yaml",
        yaml.safe_dump(
            {
                "api_version": "provrun.code/v1",
                "kind": "workflow",
                "name": "local-pkg",
                "source": {"repo": "code://acme/fin/dev/local-pkg", "commit": "a" * 40},
                "runtime": {"container": {"image": loc_uri, "entrypoint": ["python3", "w.py"]}},
            }
        ).encode("utf-8"),
    )
    cat.commit(cp_uri, "seed code+pkg pointing at local_daemon image")
    ev_store = SqliteStore(tmp_path / "r1_ev.db")
    rdir = tmp_path / "r_loc"
    rdir.mkdir()
    rw = ev_store.open_run("run-20260101T000040Z-00000040", rdir)
    spec_d = {"name": "s1", "backend": "workflow", "model": cp_uri, "prompt": "hi", "settings": {"runtime": "docker"}}
    from provrun.code_pkg import read_code_pkg

    cp_pin = read_code_pkg(cat, cp_uri, mode="lenient").pinned_uri
    ev0 = EvidenceEvent(
        run_id="run-20260101T000040Z-00000040",
        seq=0,
        time="2026-01-01T00:00:00Z",
        type="run_created",
        component="RunContext",
        actor="alice",
        data={
            "org": "acme",
            "domain": "fin",
            "env": "dev",
            "mode": "lenient",
            "agent": "s1",
            "spec": spec_d,
            "runtime": "single_container",
            "code_pin": cp_pin,
            "image_uri": loc_m1.pinned_uri,
            "image_yaml_sha256": loc_m1.sha256,
            "container_image": IMG_ID_A,
        },
    ).line()
    rw.append(ev0)
    rw.append(
        EvidenceEvent(
            run_id="run-20260101T000040Z-00000040",
            seq=1,
            time="2026-01-01T00:00:01Z",
            type="run_completed",
            component="RunContext",
            actor="alice",
            data={"status": "completed"},
            prev=sha256_bytes(ev0.encode()),
        ).line()
    )
    rw.seal({"run_id": "run-20260101T000040Z-00000040", "status": "completed", "complete": True})
    ag_spec = AgentSpec(name="s1", backend="workflow", model=cp_uri, prompt="hi", settings={"runtime": "docker"})
    # Matches current local_daemon image.yaml revision
    hit = _find_existing_cell_run(
        ev_store,
        agent_id="acme/fin/dev/s1",
        spec_hash=spec_sha256(spec_d),
        experiment=None,
        app=None,
        mode="lenient",
        bundle_scheme=None,
        parent_run=None,
        prompt="hi",
        expected_inputs=(),
        catalog=cat,
        agent_spec=ag_spec,
        env="dev",
        expected_runtime="single_container",
    )
    assert hit is not None
    # Updating local_daemon image_id in image.yaml invalidates gap-fill even without pre-resolved image context
    write_image(
        cat,
        loc_uri,
        ImageManifest(
            kind="worker",
            name="local-w",
            image_id="sha256:" + "f" * 64,
            source=ImageSource(kind="local_daemon", ref="local/w:v2"),
            uri=loc_uri,
        ),
    )
    miss = _find_existing_cell_run(
        ev_store,
        agent_id="acme/fin/dev/s1",
        spec_hash=spec_sha256(spec_d),
        experiment=None,
        app=None,
        mode="lenient",
        bundle_scheme=None,
        parent_run=None,
        prompt="hi",
        expected_inputs=(),
        catalog=cat,
        agent_spec=ag_spec,
        env="dev",
        expected_runtime="single_container",
    )
    assert miss is None

    # DagRunExecutor normalizes settings["runtime"]="docker" and avoids leaking eff_image_digest on local_daemon/inproc
    seen_find_calls: list[dict[str, Any]] = []

    def _spy_find(*a, **kw):
        seen_find_calls.append(dict(kw))
        return {"run_id": "run-20260101T000040Z-00000040"}

    monkeypatch.setattr("provrun.sweep._find_existing_cell_run", _spy_find)
    sw_spec = SweepSpec(
        settings=rs_dev,
        setups=(
            SweepSetup(name="s_docker", backend="workflow", model=cp_uri, settings={"runtime": "docker"}),
            SweepSetup(name="s_inproc", backend="workflow", model="workflow:x"),
        ),
        questions=(SweepQuestion(id="q1", prompt="hi"),),
    )
    loc_ctx = ResolvedImageContext(
        image_resolved_ref=IMG_ID_A,
        image_id=IMG_ID_A,
        image_uri=loc_uri,
        image_pinned_uri=loc_m1.pinned_uri,
        image_yaml_sha256=loc_m1.sha256,
        image_source_kind="local_daemon",
    )
    dag_exec = DagRunExecutor(
        sw_spec,
        catalog=cat,
        runs_root=tmp_path / "runs",
        store=ev_store,
        skip_existing=True,
        image_digest=DIGEST_A,
        resolved_image=loc_ctx,
    )
    asyncio.run(dag_exec.execute())
    assert len(seen_find_calls) == 2
    by_rt = {c["expected_runtime"]: c for c in seen_find_calls}
    assert by_rt["single_container"]["expected_image_digest"] is None
    assert by_rt["single_container"]["expected_image_id"] == IMG_ID_A
    assert by_rt[None]["expected_image_digest"] is None

    # runtime_config.image does NOT leak into non-single_container setups opting out to bwrap
    seen_find_calls.clear()
    sw_optout = SweepSpec(
        settings=rs_dev,
        setups=(
            SweepSetup(name="s_cont", backend="workflow", model="workflow:x", runtime="single_container"),
            SweepSetup(name="s_bwrap", backend="workflow", model="workflow:x", runtime="bwrap"),
        ),
        questions=(SweepQuestion(id="q1", prompt="hi"),),
    )
    dag_optout = DagRunExecutor(
        sw_optout,
        catalog=cat,
        runs_root=tmp_path / "runs_optout",
        store=ev_store,
        skip_existing=True,
        runtime_config=RuntimeConfig(topology="single_container", image=f"ghcr.io/acme/w@{DIGEST_A}"),
    )
    asyncio.run(dag_optout.execute())
    by_rt_opt = {c["expected_runtime"]: c for c in seen_find_calls}
    assert by_rt_opt["single_container"]["expected_image_digest"] == DIGEST_A
    assert by_rt_opt["bwrap"]["expected_image_digest"] is None

    # MUST-FIX #6: host-only mirror ("mirror.local") with insecure_http=true is rejected by images register
    rc_mir, _, err_mir = _run_cli(
        [
            "images",
            "register",
            "image://acme/fin/prod/w-mir",
            "--from-registry",
            f"ghcr.io/acme/w:v1@{DIGEST_A}",
            "--mode",
            "strict",
            "--config",
            str(cfg_path),
        ],
        capsys,
    )
    assert rc_mir == 1 and "mirror.local" in err_mir and "insecure_http" in err_mir


def test_pr2_r2_adversarial_must_fix_regressions(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Regression tests for PR 2 Round 2 adversarial MUST-FIX findings (#1-#4)."""
    import asyncio

    from provcat import (
        Catalog,
        ImageAttestation,
        ImageManifest,
        ImageSource,
        YamlConfig,
        read_image,
        write_image,
    )
    from provevi import SqliteStore, compile_profile_policy
    from provrun.access import Grant, RunScope, StubBroker
    from provrun.code_pkg import CodeManifest, CodeSource, ContainerRuntime
    from provrun.docker_orchestrator import LocalDockerOrchestrator
    from provrun.errors import RunSettingError
    from provrun.executors import DagRunExecutor
    from provrun.image_resolver import ImageResolver, ResolvedImageContext
    from provrun.orchestrator import ExecutionPlan, RuntimeConfig
    from provrun.runner import _preflight_container_image
    from provrun.secrets import LocalEnvSecretsManager
    from provrun.spec import RunSettings
    from provrun.sweep import SweepQuestion, SweepSetup, SweepSpec

    store_root = tmp_path / "store"
    store_root.mkdir()
    cfg_path = tmp_path / "provcat.yaml"
    cfg_doc = {
        "stores": {"local": {"driver": "file", "root": str(store_root), "versioned": True}},
        "schemes": {
            "image": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "local:///i/{org}/{domain}/{env}/{path}",
                "pass_selector": True,
            },
        },
        "registries": {
            "ghcr.io": {"mirrors": ["mirror.local"]},
            "mirror.local": {"insecure_http": True},
        },
    }
    cfg_path.write_text(yaml.safe_dump(cfg_doc, sort_keys=False), encoding="utf-8")
    cat = Catalog.open(YamlConfig(cfg_path, writable=True))
    scope_dev = RunScope(run_id="r-r2-d", org="acme", domain="fin", env="dev", actor="alice")
    scope_prod = RunScope(run_id="r-r2-p", org="acme", domain="fin", env="prod", actor="alice")

    # Seed one registered prod image pointing at ghcr.io (whose mirror is insecure_http=true)
    prod_uri = "image://acme/fin/prod/w-mir"
    write_image(
        cat,
        prod_uri,
        ImageManifest(
            kind="worker",
            name="w-mir",
            digest=DIGEST_A,
            source=ImageSource(kind="registry", ref=f"ghcr.io/acme/w@{DIGEST_A}"),
            attestation=ImageAttestation(kind="mounted_source"),
            uri=prod_uri,
        ),
    )
    prod_m = read_image(cat, prod_uri)

    # MUST-FIX #1 & #2: _ProfileBoundBroker with custom inner broker
    sm = LocalEnvSecretsManager(environ={"REG_TOK": "u:p"})
    inner_calls: list[str] = []

    class _CustomAuthBroker(StubBroker):
        def __init__(self, *, return_manifest: Any = None, with_lease: bool = False) -> None:
            super().__init__([], physical_schemes=frozenset())
            self._ret_m = return_manifest
            self._with_lease = with_lease

        def authorize_container_image(self, ctx, image_ref, **kw):
            inner_calls.append(image_ref)
            lease = sm.resolve("env:REG_TOK") if self._with_lease else None
            return (
                Grant(
                    "g-c",
                    image_ref,
                    "pinned_read",
                    "grant",
                    "ok",
                    None,
                    "custom",
                    lease_id=lease.lease_id if lease else None,
                ),
                self._ret_m,
                lease,
            )

    # #2a: raw OCI ref with auto_register=True respects allow_external_images=False BEFORE calling inner
    pol_allow_auto = compile_profile_policy({"execution": {"allow_external_images": True, "image_auto_register": True}})
    pol_no_ext_auto = compile_profile_policy(
        {"execution": {"allow_external_images": False, "image_auto_register": True}}
    )
    g2a, _, _ = (
        _CustomAuthBroker()
        .with_profile(pol_no_ext_auto)
        .authorize_container_image(scope_dev, "python:3.13", catalog=cat, env="dev", mode="lenient", auto_register=True)
    )
    assert not g2a.granted and inner_calls == []

    # #2b: raw OCI ref with auto_register=True matches allowed_images pattern via canonical URI
    pol_allow_img_auto = compile_profile_policy(
        {
            "execution": {
                "allow_external_images": True,
                "image_auto_register": True,
                "allowed_images": ["image://acme/fin/dev/ext/docker.io/**"],
            }
        }
    )
    g2b, _, _ = (
        _CustomAuthBroker(return_manifest=None)
        .with_profile(pol_allow_img_auto)
        .authorize_container_image(scope_dev, "python:3.13", catalog=cat, env="dev", mode="lenient", auto_register=True)
    )
    assert g2b.granted and inner_calls == ["python:3.13"]

    # #2c: image:// returning manifest=None from custom inner fails closed and revokes lease
    g2c, m2c, l2c = (
        _CustomAuthBroker(return_manifest=None, with_lease=True)
        .with_profile(pol_allow_auto)
        .authorize_container_image(scope_dev, prod_uri, catalog=cat, env="dev", mode="lenient", secrets_manager=sm)
    )
    assert not g2c.granted and m2c is None and l2c is None
    assert "no manifest" in g2c.reason

    # MUST-FIX #3: DagRunExecutor raises RunSettingError when explicit self.runtime conflicts with settings["runtime"]
    rs_dev = RunSettings(org="acme", domain="fin", env="dev", actor="alice")
    sw_conflict = SweepSpec(
        settings=rs_dev,
        setups=(SweepSetup(name="s_bad", backend="workflow", model="workflow:x", settings={"runtime": "none"}),),
        questions=(SweepQuestion(id="q1", prompt="hi"),),
    )
    dag_conflict = DagRunExecutor(
        sw_conflict,
        catalog=cat,
        runs_root=tmp_path / "runs_c",
        store=SqliteStore(tmp_path / "c_ev.db"),
        runtime="single_container",
    )
    with pytest.raises(RunSettingError, match="conflicts with settings\\['runtime'\\]"):
        asyncio.run(dag_conflict.execute())

    # MUST-FIX #4: runtime insecure_http=true on mirror host ("mirror.local") rejected outside dev/lenient everywhere
    cm_mir = CodeManifest(
        kind="workflow",
        name="mir-wf",
        source=CodeSource(repo="code://acme/fin/prod/mir-wf", commit="a" * 40),
        container=ContainerRuntime(image=prod_m.pinned_uri, entrypoint=("python3", "w.py")),
    )
    with pytest.raises(RunSettingError, match="mirror\\.local.*insecure_http"):
        _preflight_container_image(cat, cm_mir, mode="strict", org="acme", env="prod", profile=None)

    g4a, _, _ = StubBroker([prod_m.pinned_uri], physical_schemes=frozenset()).authorize_container_image(
        scope_prod, prod_m.pinned_uri, catalog=cat, env="prod", mode="strict"
    )
    assert not g4a.granted and "mirror.local" in g4a.reason and "insecure_http" in g4a.reason

    g4b, _, _ = StubBroker([], physical_schemes=frozenset()).authorize_container_image(
        scope_prod, f"ghcr.io/acme/w@{DIGEST_A}", catalog=cat, env="prod", mode="strict"
    )
    assert not g4b.granted and "mirror.local" in g4b.reason and "insecure_http" in g4b.reason

    # Post-auto-register mirror insecure_http check in Broker.authorize_container_image
    with monkeypatch.context() as mp:
        mp.setattr(ImageResolver, "auto_register_external_image", lambda *a, **kw: prod_m)
        pol_strict_auto = compile_profile_policy(
            {"execution": {"allow_external_images": True, "image_auto_register": True}}
        )
        g4c, _, _ = (
            StubBroker(["image://acme/fin/prod/ext/"], physical_schemes=frozenset())
            .with_profile(pol_strict_auto)
            .authorize_container_image(
                scope_prod,
                f"docker.io/library/python@{DIGEST_A}",
                catalog=cat,
                env="prod",
                mode="strict",
                auto_register=True,
            )
        )
        assert not g4c.granted and "mirror.local" in g4c.reason and "insecure_http" in g4c.reason

    orch = LocalDockerOrchestrator(work_dir=tmp_path / "orch_m", catalog=cat)
    rs_prod = RunSettings(org="acme", domain="fin", env="prod", actor="alice")
    with pytest.raises(RunSettingError, match="mirror\\.local.*insecure_http"):
        orch._validate_plan(
            ExecutionPlan(
                kind="single_run",
                run_settings=rs_prod,
                runtime_config=RuntimeConfig(topology="single_container", image=prod_m.pinned_uri),
                payload={"mode": "strict"},
            )
        )
    with pytest.raises(RunSettingError, match="mirror\\.local.*insecure_http"):
        orch._validate_plan(
            ExecutionPlan(
                kind="single_run",
                run_settings=rs_prod,
                runtime_config=RuntimeConfig(topology="single_container", image=prod_m.pinned_uri),
                payload={
                    "mode": "strict",
                    "resolved_image": ResolvedImageContext(
                        image_resolved_ref=f"ghcr.io/acme/w@{DIGEST_A}",
                        image_id=IMG_ID_A,
                        image_uri=prod_m.uri,
                        image_pinned_uri=prod_m.pinned_uri,
                        image_yaml_sha256=prod_m.sha256,
                        image_digest=DIGEST_A,
                        image_source_kind="registry",
                        attestation_verified=True,
                    ).to_dict(),
                },
            )
        )

    resolver = ImageResolver()
    with pytest.raises(RunSettingError, match="mirror\\.local.*insecure_http"):
        resolver.ensure_image(
            Grant("g-ok", prod_m.pinned_uri, "pinned_read", "grant", "ok", None, "test"),
            prod_m,
            None,
            catalog=cat,
            mode="strict",
            env="prod",
            tenant="acme",
        )
    with pytest.raises(RunSettingError, match="mirror\\.local.*insecure_http"):
        resolver.auto_register_external_image(
            cat, f"ghcr.io/acme/w@{DIGEST_A}", org="acme", domain="fin", env="prod", mode="strict"
        )


def test_pr2_r3_adversarial_must_fix_regressions(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Regression tests for PR 2 Round 3 adversarial MUST-FIX findings (#1-#3)."""
    import asyncio

    from provcat import (
        Catalog,
        ImageAttestation,
        ImageManifest,
        ImageSource,
        YamlConfig,
        read_image,
        write_image,
    )
    from provrun.access import Grant, RunScope, StubBroker, _ProfileBoundBroker
    from provrun.backends.workflow import WorkflowBackend
    from provrun.code_pkg import CodeManifest, CodeSource, ContainerRuntime
    from provrun.docker_orchestrator import LocalDockerOrchestrator, run_container_worker
    from provrun.errors import RunSettingError
    from provrun.image_resolver import ImageResolver, ResolvedImageContext
    from provrun.orchestrator import ExecutionPlan, RuntimeConfig
    from provrun.runner import _preflight_container_image, run_agent
    from provrun.spec import AgentSpec, RunSettings

    store_root = tmp_path / "store"
    store_root.mkdir()
    cfg_path = tmp_path / "provcat.yaml"
    cfg_doc = {
        "stores": {"local": {"driver": "file", "root": str(store_root), "versioned": True}},
        "schemes": {
            "image": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "local:///i/{org}/{domain}/{env}/{path}",
                "pass_selector": True,
            },
            "code+pkg": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///c/{org}/{domain}/{env}/{name}/{path}",
                "pass_selector": True,
            },
            "code": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///src/{org}/{domain}/{env}/{name}/{path}",
                "pass_selector": True,
            },
        },
        "registries": {
            "ghcr.io": {"mirrors": ["mirror.local"]},
            "mirror.local": {"insecure_http": True},
            "insecure.local": {"insecure_http": True},
        },
    }
    cfg_path.write_text(yaml.safe_dump(cfg_doc, sort_keys=False), encoding="utf-8")
    cat = Catalog.open(YamlConfig(cfg_path, writable=True))

    # Seed dev image + code+pkg + source repo for R3 #1 (default StubBroker + selectorless image://)
    dev_img_uri = "image://acme/fin/dev/ok-w"
    write_image(
        cat,
        dev_img_uri,
        ImageManifest(
            kind="worker",
            name="ok-w",
            digest=DIGEST_A,
            source=ImageSource(kind="registry", ref=f"docker.io/acme/ok@{DIGEST_A}"),
            attestation=ImageAttestation(kind="mounted_source"),
            uri=dev_img_uri,
        ),
    )
    cat.put("code://acme/fin/dev/ok-src/w.py", b"print('ok')\n")
    src_commit = cat.commit("code://acme/fin/dev/ok-src", "seed source").selector.value
    cp_dev_uri = "code+pkg://acme/fin/dev/ok-pkg"
    cat.put(
        f"{cp_dev_uri}/code.yaml",
        yaml.safe_dump(
            {
                "api_version": "provrun.code/v1",
                "kind": "workflow",
                "name": "ok-pkg",
                "source": {"repo": "code://acme/fin/dev/ok-src", "commit": src_commit},
                "runtime": {"container": {"image": dev_img_uri, "entrypoint": ["python3", "w.py"]}},
            }
        ).encode("utf-8"),
    )
    cat.commit(cp_dev_uri, "seed ok-pkg")

    # MUST-FIX #1: default StubBroker grants selectorless image:// without failing on ?at=commit:
    auth_grants: list[tuple[str, bool]] = []
    orig_auth = StubBroker.authorize_container_image

    def _spy_stub_auth(self, ctx, image_ref, **kw):
        res = orig_auth(self, ctx, image_ref, **kw)
        auth_grants.append((image_ref, res[0].granted))
        return res

    with monkeypatch.context() as mp:
        mp.setattr(StubBroker, "authorize_container_image", _spy_stub_auth)
        mp.setattr(
            ImageResolver,
            "ensure_image",
            lambda self, grant, manifest, lease, **kw: (
                (_ for _ in ()).throw(RuntimeError("stop-after-auth"))
                if grant.granted
                else (_ for _ in ()).throw(AssertionError(f"unexpected deny: {grant.reason}"))
            ),
        )
        res1 = asyncio.run(
            run_agent(
                AgentSpec(name="w", backend="workflow", model=cp_dev_uri, prompt="hi"),
                catalog=cat,
                runs_root=tmp_path / "runs1",
                org="acme",
                domain="fin",
                env="dev",
                actor="alice",
                mode="lenient",
                runtime="single_container",
                backend=WorkflowBackend(),
            )
        )
    assert res1.status == "failed" and auth_grants == [(dev_img_uri, True)]

    # MUST-FIX #2: raw OCI insecure_http (direct and via mirror) rejected in prod/strict everywhere
    prod_img_uri = "image://acme/fin/prod/mir-w"
    write_image(
        cat,
        prod_img_uri,
        ImageManifest(
            kind="worker",
            name="mir-w",
            digest=DIGEST_A,
            source=ImageSource(kind="registry", ref=f"ghcr.io/acme/w@{DIGEST_A}"),
            attestation=ImageAttestation(kind="mounted_source"),
            uri=prod_img_uri,
        ),
    )
    prod_m = read_image(cat, prod_img_uri)

    cm_raw_insec = CodeManifest(
        kind="workflow",
        name="raw-insec",
        source=CodeSource(repo="code://acme/fin/dev/ok-src", commit=src_commit),
        container=ContainerRuntime(image=f"insecure.local/acme/w@{DIGEST_A}", entrypoint=("python3", "w.py")),
    )
    cm_raw_mir = CodeManifest(
        kind="workflow",
        name="raw-mir",
        source=CodeSource(repo="code://acme/fin/dev/ok-src", commit=src_commit),
        container=ContainerRuntime(image=f"ghcr.io/acme/w@{DIGEST_A}", entrypoint=("python3", "w.py")),
    )
    with pytest.raises(RunSettingError, match="insecure\\.local.*insecure_http"):
        _preflight_container_image(cat, cm_raw_insec, mode="strict", org="acme", env="prod", profile=None)
    with pytest.raises(RunSettingError, match="mirror\\.local.*insecure_http"):
        _preflight_container_image(cat, cm_raw_mir, mode="strict", org="acme", env="prod", profile=None)

    # run_agent with profile=None rejects raw OCI and cataloged image with insecure mirror in prod/strict
    cp_prod_raw = "code+pkg://acme/fin/prod/raw-insec-pkg"
    cat.put(
        f"{cp_prod_raw}/code.yaml",
        yaml.safe_dump(
            {
                "api_version": "provrun.code/v1",
                "kind": "workflow",
                "name": "raw-insec-pkg",
                "source": {"repo": "code://acme/fin/dev/ok-src", "commit": src_commit},
                "runtime": {
                    "container": {"image": f"insecure.local/acme/w@{DIGEST_A}", "entrypoint": ["python3", "w.py"]}
                },
            }
        ).encode("utf-8"),
    )
    cp_prod_raw_pin = f"{cp_prod_raw}?at=commit:{cat.commit(cp_prod_raw, 'seed raw-insec-pkg').selector.value}"
    with pytest.raises(RunSettingError, match="insecure\\.local.*insecure_http"):
        asyncio.run(
            run_agent(
                AgentSpec(name="w", backend="workflow", model=cp_prod_raw_pin, prompt="hi"),
                catalog=cat,
                runs_root=tmp_path / "runs2",
                org="acme",
                domain="fin",
                env="prod",
                actor="alice",
                mode="strict",
                runtime="single_container",
                backend=WorkflowBackend(),
            )
        )
    cp_prod_mir = "code+pkg://acme/fin/prod/mir-img-pkg"
    cat.put(
        f"{cp_prod_mir}/code.yaml",
        yaml.safe_dump(
            {
                "api_version": "provrun.code/v1",
                "kind": "workflow",
                "name": "mir-img-pkg",
                "source": {"repo": "code://acme/fin/dev/ok-src", "commit": src_commit},
                "runtime": {"container": {"image": prod_m.pinned_uri, "entrypoint": ["python3", "w.py"]}},
            }
        ).encode("utf-8"),
    )
    cp_prod_mir_pin = f"{cp_prod_mir}?at=commit:{cat.commit(cp_prod_mir, 'seed mir-img-pkg').selector.value}"
    with pytest.raises(RunSettingError, match="mirror\\.local.*insecure_http"):
        asyncio.run(
            run_agent(
                AgentSpec(name="w", backend="workflow", model=cp_prod_mir_pin, prompt="hi"),
                catalog=cat,
                runs_root=tmp_path / "runs3",
                org="acme",
                domain="fin",
                env="prod",
                actor="alice",
                mode="strict",
                runtime="single_container",
                backend=WorkflowBackend(),
            )
        )

    # LocalDockerOrchestrator._validate_plan rejects raw OCI insecure_http (direct & via resolved_image)
    orch = LocalDockerOrchestrator(work_dir=tmp_path / "orch_r3", catalog=cat)
    rs_prod = RunSettings(org="acme", domain="fin", env="prod", actor="alice")
    with pytest.raises(RunSettingError, match="insecure\\.local.*insecure_http"):
        orch._validate_plan(
            ExecutionPlan(
                kind="single_run",
                run_settings=rs_prod,
                runtime_config=RuntimeConfig(topology="single_container", image=f"insecure.local/acme/w@{DIGEST_A}"),
                payload={"mode": "strict"},
            )
        )
    with pytest.raises(RunSettingError, match="mirror\\.local.*insecure_http"):
        orch._validate_plan(
            ExecutionPlan(
                kind="single_run",
                run_settings=rs_prod,
                runtime_config=RuntimeConfig(topology="single_container", image=f"ghcr.io/acme/w@{DIGEST_A}"),
                payload={
                    "mode": "strict",
                    "resolved_image": ResolvedImageContext(
                        image_resolved_ref=f"ghcr.io/acme/w@{DIGEST_A}",
                        image_id=IMG_ID_A,
                        image_digest=DIGEST_A,
                        image_source_kind="registry",
                        attestation_verified=True,
                    ).to_dict(),
                },
            )
        )

    # ImageResolver.ensure_image legacy raw OCI path rejects insecure mirror
    with pytest.raises(RunSettingError, match="mirror\\.local.*insecure_http"):
        ImageResolver().ensure_image(
            Grant("g-ok", f"ghcr.io/acme/w@{DIGEST_A}", "pinned_read", "grant", "ok", None, "test"),
            None,
            None,
            catalog=cat,
            env="prod",
            mode="strict",
            raw_image_ref=f"ghcr.io/acme/w@{DIGEST_A}",
            tenant="acme",
        )

    # run_container_worker raw OCI ambient_ok=True branch rejects insecure_http in prod/strict
    from types import SimpleNamespace

    scope_prod = RunScope(run_id="r-r3-p", org="acme", domain="fin", env="prod", actor="alice")
    dummy_run = SimpleNamespace(
        input_dir=tmp_path / "in",
        output_dir=tmp_path / "out",
        scratch_dir=tmp_path / "sc",
        skills_dir=None,
    )
    with pytest.raises(RunSettingError, match="insecure\\.local.*insecure_http"):
        asyncio.run(
            run_container_worker(
                scope_prod,  # type: ignore[arg-type]
                dummy_run,  # type: ignore[arg-type]
                SimpleNamespace(),  # type: ignore[arg-type]
                manifest=cm_raw_insec,
                code_dir=tmp_path,
                mode="strict",
                catalog=cat,
                env_name="prod",
                profile=None,
            )
        )

    # _ProfileBoundBroker(profile=None) with custom inner still enforces fail-closed image:// and insecure_http
    class _CustomNoneBroker(StubBroker):
        def __init__(self, ret_m: Any = None) -> None:
            super().__init__([], physical_schemes=frozenset())
            self._ret_m = ret_m

        def authorize_container_image(self, ctx, image_ref, **kw):
            return Grant("g-cn", image_ref, "pinned_read", "grant", "ok", None, "custom"), self._ret_m, None

    g_nil_m, _, _ = _ProfileBoundBroker(inner=_CustomNoneBroker(None), profile=None).authorize_container_image(
        scope_prod, prod_m.pinned_uri, catalog=cat, env="prod", mode="strict"
    )
    assert not g_nil_m.granted and "no manifest" in g_nil_m.reason
    g_mir_m, _, _ = _ProfileBoundBroker(inner=_CustomNoneBroker(prod_m), profile=None).authorize_container_image(
        scope_prod, prod_m.pinned_uri, catalog=cat, env="prod", mode="strict"
    )
    assert not g_mir_m.granted and "mirror.local" in g_mir_m.reason
    g_raw_m, _, _ = _ProfileBoundBroker(inner=_CustomNoneBroker(None), profile=None).authorize_container_image(
        scope_prod, f"insecure.local/acme/w@{DIGEST_A}", catalog=cat, env="prod", mode="strict"
    )
    assert not g_raw_m.granted and "insecure.local" in g_raw_m.reason

    # Cover custom inner deny passthrough, duplicate mirror host skip, and empty registry username config
    class _DenyInner(StubBroker):
        def authorize_container_image(self, ctx, image_ref, **kw):
            return Grant("g-d", image_ref, "pinned_read", "deny", "inner-denied", None, "custom"), None, None

    g_in_d, _, _ = _ProfileBoundBroker(
        inner=_DenyInner([], physical_schemes=frozenset()), profile=None
    ).authorize_container_image(scope_prod, f"docker.io/acme/w@{DIGEST_A}", catalog=cat, env="prod", mode="strict")
    assert not g_in_d.granted and g_in_d.reason == "inner-denied"
    from provrun.image_resolver import _check_registry_and_mirrors_http_policy, _resolve_registry_username

    _check_registry_and_mirrors_http_policy(
        cat, "docker.io", ["docker.io/acme/a", "docker.io/acme/b"], tenant="acme", env="prod", mode="strict"
    )
    assert _resolve_registry_username({}, None) is None


def test_pr3_image_read_errors_and_unified_autoregister(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify PR 3 redesign: no overwrites on strict/hook errors, canonical ext/ URIs, and stacked policies."""
    import re

    from provcat import (
        AccessDenied,
        Catalog,
        ConfigError,
        Hooks,
        ImageAttestation,
        ImageManifest,
        ImageSource,
        YamlConfig,
        read_image,
        write_image,
    )
    from provevi import compile_profile_policy
    from provrun.access import Grant, ResourceBroker, RunScope, StubBroker
    from provrun.errors import ProvrunError
    from provrun.image_resolver import ImageResolver, image_registry_gate
    from provrun.secrets import LocalEnvSecretsManager

    store_root = tmp_path / "store"
    store_root.mkdir()
    cfg_path = tmp_path / "provcat.yaml"
    cfg_doc = {
        "stores": {"local": {"driver": "file", "root": str(store_root), "versioned": True}},
        "schemes": {
            "image": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "local:///i/{org}/{domain}/{env}/{path}",
                "pass_selector": True,
            },
        },
        "registries": {
            "ghcr.io": {"mirrors": ["mirror.local"]},
            "mirror.local": {"insecure_http": True},
        },
    }
    cfg_path.write_text(yaml.safe_dump(cfg_doc, sort_keys=False), encoding="utf-8")
    cat = Catalog.open(YamlConfig(cfg_path, writable=True))
    scope_dev = RunScope(run_id="r-p3-d", org="acme", domain="fin", env="dev", actor="alice")
    scope_prod = RunScope(run_id="r-p3-p", org="acme", domain="fin", env="prod", actor="alice")

    # 1. Existing ext/ manifest failing strict mode (user 0:0) or hook AccessDenied is NEVER overwritten
    root_ext_uri = "image://acme/fin/prod/ext/docker.io/library/python/3.13"
    write_image(
        cat,
        root_ext_uri,
        ImageManifest(
            kind="base",
            name="3.13",
            digest=DIGEST_A,
            user="0:0",
            source=ImageSource(kind="registry", ref=f"docker.io/library/python:3.13@{DIGEST_A}"),
            attestation=ImageAttestation(kind="cosign", issuer="https://iss", subject="sub"),
            uri=root_ext_uri,
            origin="ext",
        ),
    )
    orig_root_bytes = (store_root / "i/acme/fin/prod/ext/docker.io/library/python/3.13/image.yaml").read_bytes()
    pol_strict_auto = compile_profile_policy(
        {"execution": {"allow_external_images": True, "image_auto_register": True}}
    )
    with pytest.raises(ConfigError, match="root container user"):
        ImageResolver().auto_register_external_image(
            cat,
            f"docker.io/library/python:3.13@{DIGEST_A}",
            org="acme",
            domain="fin",
            env="prod",
            mode="strict",
            policies=(pol_strict_auto,),
        )
    assert (store_root / "i/acme/fin/prod/ext/docker.io/library/python/3.13/image.yaml").read_bytes() == orig_root_bytes

    g_strict_ex, _, _ = (
        StubBroker([root_ext_uri], physical_schemes=frozenset())
        .with_profile(pol_strict_auto)
        .authorize_container_image(scope_prod, root_ext_uri, catalog=cat, env="prod", mode="strict", auto_register=True)
    )
    assert not g_strict_ex.granted and "root container user" in g_strict_ex.reason
    assert (store_root / "i/acme/fin/prod/ext/docker.io/library/python/3.13/image.yaml").read_bytes() == orig_root_bytes

    # Read-hook AccessDenied also refuses auto-registration without overwriting
    cat_deny_read = Catalog(
        cat.config,
        hooks=Hooks({"snapshot": [lambda ctx, req, nxt: (_ for _ in ()).throw(AccessDenied("no snap"))]}),
        cache_root=tmp_path / "cd_cache",
    )
    with pytest.raises(AccessDenied, match="no snap"):
        ImageResolver().auto_register_external_image(
            cat_deny_read,
            f"docker.io/library/python:3.13@{DIGEST_A}",
            org="acme",
            domain="fin",
            env="dev",
            mode="lenient",
        )
    g_hook_d, _, _ = (
        StubBroker([root_ext_uri], physical_schemes=frozenset())
        .with_profile(pol_strict_auto)
        .authorize_container_image(
            scope_prod, root_ext_uri, catalog=cat_deny_read, env="prod", mode="lenient", auto_register=True
        )
    )
    assert not g_hook_d.granted and "no snap" in g_hook_d.reason

    # 2. Named tag HEAD protection vs append-only _digest bucket
    tag_dev_uri = "image://acme/fin/dev/ext/docker.io/library/python/3.13"
    write_image(
        cat,
        tag_dev_uri,
        ImageManifest(
            kind="base",
            name="3.13",
            digest=DIGEST_A,
            source=ImageSource(kind="registry", ref=f"docker.io/library/python:3.13@{DIGEST_A}"),
            uri=tag_dev_uri,
            origin="ext",
        ),
    )
    g_tag_mm, _, _ = (
        StubBroker([f"{tag_dev_uri}?at={DIGEST_B}"], physical_schemes=frozenset())
        .with_profile(pol_strict_auto)
        .authorize_container_image(
            scope_dev, f"{tag_dev_uri}?at={DIGEST_B}", catalog=cat, env="dev", mode="lenient", auto_register=True
        )
    )
    assert not g_tag_mm.granted and "cannot read image manifest" in g_tag_mm.reason
    assert read_image(cat, tag_dev_uri).digest == DIGEST_A

    # Append-only _digest bucket appends DIGEST_B while keeping DIGEST_A queryable
    dig_bucket = "image://acme/fin/dev/ext/docker.io/library/python/_digest"
    g_dig_a, m_dig_a, _ = (
        StubBroker([f"{dig_bucket}?at={DIGEST_A}"], physical_schemes=frozenset())
        .with_profile(pol_strict_auto)
        .authorize_container_image(
            scope_dev, f"{dig_bucket}?at={DIGEST_A}", catalog=cat, env="dev", mode="lenient", auto_register=True
        )
    )
    assert g_dig_a.granted and m_dig_a is not None and m_dig_a.digest == DIGEST_A
    g_dig_b, m_dig_b, _ = (
        StubBroker([f"{dig_bucket}?at={DIGEST_B}"], physical_schemes=frozenset())
        .with_profile(pol_strict_auto)
        .authorize_container_image(
            scope_dev, f"{dig_bucket}?at={DIGEST_B}", catalog=cat, env="dev", mode="lenient", auto_register=True
        )
    )
    assert g_dig_b.granted and m_dig_b is not None and m_dig_b.digest == DIGEST_B
    assert read_image(cat, f"{dig_bucket}?at={DIGEST_A}").digest == DIGEST_A
    assert read_image(cat, f"{dig_bucket}?at={DIGEST_B}").digest == DIGEST_B

    # 3. Non-canonical ext/ URIs, non-sha256 selectors, digest-only without ?at=sha256:, and tagged ?at=sha256:
    for bad_uri, msg in (
        ("image://acme/fin/dev/ext/index.docker.io/library/python/3.12", "non-canonical external image URI"),
        ("image://acme/fin/dev/ext/docker.io/python/3.12", "non-canonical external image URI"),
        ("image://acme/fin/dev/ext/docker.io/library/python/3.12?at=stage:prod", "no stage"),
        (f"image://acme/fin/dev/ext/docker.io/library/python/3.12?at=commit:{'a' * 64}", "only '\\?at=sha256:<hex>'"),
        ("image://acme/fin/dev/ext/docker.io/library/busybox/_digest", "without \\?at=sha256"),
    ):
        g_bad, _, _ = (
            StubBroker([bad_uri], physical_schemes=frozenset())
            .with_profile(pol_strict_auto)
            .authorize_container_image(scope_dev, bad_uri, catalog=cat, env="dev", mode="lenient", auto_register=True)
        )
        assert not g_bad.granted and re.search(msg, g_bad.reason), (bad_uri, g_bad.reason)

    # Canonical tagged ext/ URI with ?at=sha256: preserves digest pin and commits cleanly
    tagged_new = f"image://acme/fin/dev/ext/docker.io/library/python/3.12?at={DIGEST_A}"
    g_tag_ok, m_tag_ok, _ = (
        StubBroker([tagged_new], physical_schemes=frozenset())
        .with_profile(pol_strict_auto)
        .authorize_container_image(scope_dev, tagged_new, catalog=cat, env="dev", mode="lenient", auto_register=True)
    )
    assert g_tag_ok.granted and m_tag_ok is not None and m_tag_ok.digest == DIGEST_A

    # Canonical tagged ext/ URI without selector + auto_register error handling
    unreg_no_sel = "image://acme/fin/dev/ext/docker.io/library/python/3.11"
    with monkeypatch.context() as mp:
        mp.setattr(
            ImageResolver,
            "auto_register_external_image",
            lambda *a, **kw: (_ for _ in ()).throw(ProvrunError("boom-ar")),
        )
        g_ar_err, _, _ = (
            StubBroker([unreg_no_sel], physical_schemes=frozenset())
            .with_profile(pol_strict_auto)
            .authorize_container_image(
                scope_dev, unreg_no_sel, catalog=cat, env="dev", mode="lenient", auto_register=True
            )
        )
        assert not g_ar_err.granted and "auto-registration failed" in g_ar_err.reason

    # 4. Unprofiled strict auto_register denied & stacked policies enforced everywhere (including image_registry_gate)
    unreg_prod_py = f"image://acme/fin/prod/ext/docker.io/library/python/3.12?at={DIGEST_A}"
    g_unprof, _, _ = StubBroker([unreg_prod_py], physical_schemes=frozenset()).authorize_container_image(
        scope_prod, unreg_prod_py, catalog=cat, env="prod", mode="strict", auto_register=True
    )
    assert not g_unprof.granted and "forbidden in strict mode" in g_unprof.reason

    pol_outer_open = compile_profile_policy({"execution": {"allow_external_images": True, "image_auto_register": True}})
    pol_inner_ghcr = compile_profile_policy(
        {
            "execution": {
                "allow_external_images": True,
                "image_auto_register": True,
                "allowed_image_registries": ["ghcr.io"],
            }
        }
    )
    pol_inner_cat = compile_profile_policy(
        {"execution": {"allow_external_images": True, "require_cataloged_images": True, "image_auto_register": True}}
    )
    unreg_dev_new = f"image://acme/fin/dev/ext/docker.io/library/alpine/3.20?at={DIGEST_A}"
    g_stack_ext, _, _ = (
        ResourceBroker([unreg_dev_new], physical_schemes=frozenset(), profile=pol_inner_ghcr)
        .with_profile(pol_outer_open)
        .authorize_container_image(scope_dev, unreg_dev_new, catalog=cat, env="dev", mode="lenient", auto_register=True)
    )
    assert not g_stack_ext.granted
    assert not (store_root / "i/acme/fin/dev/ext/docker.io/library/alpine/3.20/image.yaml").exists()

    g_stack_raw, _, _ = (
        ResourceBroker(["image://acme/fin/dev/ext/"], physical_schemes=frozenset(), profile=pol_inner_cat)
        .with_profile(pol_outer_open)
        .authorize_container_image(
            scope_dev,
            f"docker.io/library/alpine:3.20@{DIGEST_A}",
            catalog=cat,
            env="dev",
            mode="lenient",
            auto_register=True,
        )
    )
    assert not g_stack_raw.granted and "requires cataloged image://" in g_stack_raw.reason
    assert not (store_root / "i/acme/fin/dev/ext/docker.io/library/alpine/3.20/image.yaml").exists()

    # image_registry_gate enforces ALL stacked policies passed via write_image(policies=...)
    cat_gated = Catalog(cat.config, hooks=Hooks({"admit": [image_registry_gate]}), cache_root=tmp_path / "cg")
    with pytest.raises(AccessDenied):
        write_image(
            cat_gated,
            "image://acme/fin/dev/ext/docker.io/library/alpine/3.20",
            ImageManifest(
                kind="base",
                name="3.20",
                digest=DIGEST_A,
                source=ImageSource(kind="registry", ref=f"docker.io/library/alpine:3.20@{DIGEST_A}"),
                uri="image://acme/fin/dev/ext/docker.io/library/alpine/3.20",
                origin="ext",
            ),
            policy=pol_outer_open,
            policies=(pol_outer_open, pol_inner_ghcr),
        )
    # Re-validating existing manifest in auto_register_external_image checks HTTP policy on mirrors too
    ghcr_ext_prod = "image://acme/fin/prod/ext/ghcr.io/acme/ex/v1"
    write_image(
        cat,
        ghcr_ext_prod,
        ImageManifest(
            kind="base",
            name="v1",
            digest=DIGEST_A,
            source=ImageSource(kind="registry", ref=f"ghcr.io/acme/ex:v1@{DIGEST_A}"),
            uri=ghcr_ext_prod,
            origin="ext",
        ),
    )
    with pytest.raises(ProvrunError, match="mirror\\.local.*insecure_http"):
        ImageResolver().auto_register_external_image(
            cat, f"ghcr.io/acme/ex:v1@{DIGEST_A}", org="acme", domain="fin", env="prod", mode="strict"
        )
    # Existing valid manifest with stacked policies in auto_register_external_image succeeds
    ex_ok = ImageResolver().auto_register_external_image(
        cat,
        f"docker.io/library/python:3.13@{DIGEST_A}",
        org="acme",
        domain="fin",
        env="dev",
        mode="lenient",
        policies=(pol_outer_open,),
    )
    assert ex_ok.digest == DIGEST_A

    # 5. _ProfileBoundBroker custom inner pre-checks: ext/ miss, insecure mirror, source_kind, org fallback
    inner_hits: list[str] = []
    sm = LocalEnvSecretsManager(environ={"K": "u:p"})

    class _CustomInnerP3(StubBroker):
        def __init__(self, ret_m: Any = None) -> None:
            super().__init__([], physical_schemes=frozenset())
            self._ret_m = ret_m

        def authorize_container_image(self, ctx, image_ref, **kw):
            inner_hits.append(image_ref)
            return Grant("g-p3", image_ref, "pinned_read", "grant", "ok", None, "custom"), self._ret_m, None

    pol_local_only = compile_profile_policy(
        {
            "execution": {
                "allow_external_images": True,
                "image_auto_register": True,
                "allowed_image_sources": ["local_daemon"],
            }
        }
    )
    g_c_src, _, _ = (
        _CustomInnerP3()
        .with_profile(pol_local_only)
        .authorize_container_image(
            scope_dev, unreg_dev_new, catalog=cat, env="dev", mode="lenient", auto_register=True, secrets_manager=sm
        )
    )
    assert not g_c_src.granted and inner_hits == []

    # Existing ext/ manifest with insecure mirror denied BEFORE custom inner runs
    g_c_ex_mir, _, _ = (
        _CustomInnerP3()
        .with_profile(pol_strict_auto)
        .authorize_container_image(
            scope_prod, ghcr_ext_prod, catalog=cat, env="prod", mode="strict", auto_register=True
        )
    )
    assert not g_c_ex_mir.granted and "mirror.local" in g_c_ex_mir.reason and inner_hits == []

    # Existing valid ext/ manifest passes pre-inner check and delegates (also tests empty ctx.org fallback)
    empty_org_scope = RunScope(run_id="r-no-org", org="", domain="fin", env="dev", actor="alice")
    tag_dev_m = read_image(cat, tag_dev_uri)
    g_c_ex_ok, m_c_ex_ok, _ = (
        _CustomInnerP3(tag_dev_m)
        .with_profile(pol_outer_open)
        .authorize_container_image(
            empty_org_scope, tag_dev_uri, catalog=cat, env="dev", mode="lenient", auto_register=True
        )
    )
    assert g_c_ex_ok.granted and m_c_ex_ok is tag_dev_m and inner_hits == [tag_dev_uri]

    # R1 MUST-FIX #3: direct auto_register_external_image enforces strict-mode ban when no policies are supplied
    with pytest.raises(ProvrunError, match="forbidden in strict mode"):
        ImageResolver().auto_register_external_image(
            cat, f"docker.io/library/debian:12@{DIGEST_A}", org="acme", domain="fin", env="prod", mode="strict"
        )

    # R1 MUST-FIX #4a: prod image:// URI with insecure mirror rejected even when caller passes env="dev", mode="lenient"
    g_env_mm, _, _ = (
        StubBroker([ghcr_ext_prod], physical_schemes=frozenset())
        .with_profile(pol_outer_open)
        .authorize_container_image(scope_prod, ghcr_ext_prod, catalog=cat, env="dev", mode="lenient")
    )
    assert not g_env_mm.granted and "mirror.local" in g_env_mm.reason and "insecure_http" in g_env_mm.reason

    # _ProfileBoundBroker post-check enforces prod image env when custom inner returns prod manifest under env="dev"
    ghcr_prod_m = read_image(cat, ghcr_ext_prod)
    g_pb_env, _, _ = (
        _CustomInnerP3(ghcr_prod_m)
        .with_profile(pol_outer_open)
        .authorize_container_image(scope_dev, ghcr_ext_prod, catalog=cat, env="dev", mode="lenient")
    )
    assert not g_pb_env.granted and "mirror.local" in g_pb_env.reason and "insecure_http" in g_pb_env.reason
    g_pb_raw_env, _, _ = (
        _CustomInnerP3(ghcr_prod_m)
        .with_profile(pol_outer_open)
        .authorize_container_image(scope_dev, f"ghcr.io/acme/ex:v1@{DIGEST_A}", catalog=cat, env="dev", mode="lenient")
    )
    assert not g_pb_raw_env.granted and "mirror.local" in g_pb_raw_env.reason and "insecure_http" in g_pb_raw_env.reason

    # R1 MUST-FIX #4b: cross-tenant auto_register rejected for both standard Broker and custom-inner _ProfileBoundBroker
    class _AllowAllDecide(StubBroker):
        def decide(self, ctx, uri, mode, resource_kind="input"):
            return Grant("g-all", uri, mode, "grant", "ok", None, "allow_all")

    other_ext = f"image://other/fin/dev/ext/docker.io/library/debian/12?at={DIGEST_A}"
    g_xtenant1, _, _ = (
        _AllowAllDecide([], physical_schemes=frozenset())
        .with_profile(pol_outer_open)
        .authorize_container_image(scope_dev, other_ext, catalog=cat, env="dev", mode="lenient", auto_register=True)
    )
    assert not g_xtenant1.granted and "cross-tenant" in g_xtenant1.reason
    assert not (store_root / "i/other/fin/dev/ext/docker.io/library/debian/12/image.yaml").exists()

    inner_hits.clear()
    g_xtenant2, _, _ = (
        _CustomInnerP3()
        .with_profile(pol_outer_open)
        .authorize_container_image(scope_dev, other_ext, catalog=cat, env="dev", mode="lenient", auto_register=True)
    )
    assert not g_xtenant2.granted and "cross-tenant" in g_xtenant2.reason and inner_hits == []

    # R2 MUST-FIX #1: uppercase/whitespace mode="STRICT" cannot bypass strict guards or mirror insecure_http
    with pytest.raises(ProvrunError, match="mirror\\.local.*insecure_http"):
        ImageResolver().auto_register_external_image(
            cat,
            f"ghcr.io/acme/ex:v1@{DIGEST_A}",
            org="acme",
            domain="fin",
            env="dev",
            mode="STRICT",
            policies=(pol_strict_auto,),
        )
    g_uc_raw, _, _ = StubBroker([], physical_schemes=frozenset()).authorize_container_image(
        scope_dev, "docker.io/library/alpine:3.20", catalog=cat, env="dev", mode=" STRICT ", auto_register=False
    )
    assert not g_uc_raw.granted and "digest-pinned" in g_uc_raw.reason
    inner_hits.clear()
    g_uc_pb, _, _ = (
        _CustomInnerP3()
        .with_profile(None, secrets_manager=sm)
        .authorize_container_image(scope_dev, unreg_dev_new, catalog=cat, env="dev", mode="STRICT", auto_register=True)
    )
    assert not g_uc_pb.granted and "forbidden in strict mode" in g_uc_pb.reason and inner_hits == []

    # R2 MUST-FIX #2: empty ctx.org cannot auto-register ext/ URIs on Broker or _ProfileBoundBroker
    g_empty_b, _, _ = (
        _AllowAllDecide([], physical_schemes=frozenset())
        .with_profile(pol_outer_open)
        .authorize_container_image(
            empty_org_scope, other_ext, catalog=cat, env="dev", mode="lenient", auto_register=True
        )
    )
    assert not g_empty_b.granted and "cross-tenant" in g_empty_b.reason
    inner_hits.clear()
    g_empty_pb, _, _ = (
        _CustomInnerP3()
        .with_profile(pol_outer_open)
        .authorize_container_image(
            empty_org_scope, other_ext, catalog=cat, env="dev", mode="lenient", auto_register=True
        )
    )
    assert not g_empty_pb.granted and "cross-tenant" in g_empty_pb.reason and inner_hits == []
