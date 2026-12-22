"""Unit and live sandbox isolation tests for code+pkg://, provrun-worker-v1, and uv+bwrap."""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import socket
import stat
import sys
from pathlib import Path
from typing import Any

import pytest
import yaml

from provcat import Catalog, YamlConfig
from provevi import (
    ProfilePolicy,
    ProveviError,
    SqliteStore,
    compile_profile_policy,
    read_profile_chain,
    write_profile,
)
from provrun import (
    AgentSpec,
    CodeManifest,
    CodeSource,
    ContainerRuntime,
    LocalUvRuntime,
    ProvrunError,
    RunContext,
    RunSettingError,
    TraceImporter,
    WorkflowBackend,
    WorkerRequest,
    build_bwrap_command,
    build_sandbox_exec_command,
    collect_worker_output,
    default_venv_cache_root,
    ensure_uv_venv,
    hash_code_tree,
    list_code_pkgs,
    parse_code_manifest,
    probe_bwrap,
    read_code_pkg,
    run_agent,
    run_sandboxed_worker,
    write_code_pkg,
    write_worker_request,
)
from provrun.access import ResourceBroker
from provrun.cli import main as provr_main
from provrun.resolve import ProvcatResolver
from provrun.sandbox_uv import _python_abi_tag, _python_prefix_binds
from provrun.spec import RunFile, RunSettings, RunSpec
from provui.worker import ProvuiError, _assert_run_file_confined


def _make_catalog(tmp_path: Path, *, versioned: bool = True) -> tuple[Catalog, Path]:
    """Create a rooted local provcat catalog with data, profile, experiment, run, and code+pkg schemes."""
    store_root = tmp_path / "store"
    store_root.mkdir(parents=True, exist_ok=True)
    cache_root = tmp_path / "cache"
    cache_root.mkdir(parents=True, exist_ok=True)
    cfg_path = tmp_path / "provcat.yaml"
    cfg = {
        "stores": {"local": {"driver": "file", "root": str(store_root), "versioned": versioned}},
        "schemes": {
            "data": {
                "parts": ["org", "domain", "env"],
                "rest": "path",
                "target": "local:///data/{org}/{domain}/{env}/{path}",
            },
            "profile": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///profiles/{org}/{domain}/{env}/{name}/{path}",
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
            "agent": {
                "parts": ["org", "domain", "env", "name"],
                "rest": "path",
                "target": "local:///agents/{org}/{domain}/{env}/{name}/{path}",
            },
        },
        "cache": {"root": str(cache_root)},
    }
    cfg_path.write_text(yaml.safe_dump(cfg, sort_keys=False), encoding="utf-8")
    return Catalog.open(YamlConfig(cfg_path, writable=True), cache_root=cache_root), cfg_path


def _write_simple_worker_pkg(pkg_dir: Path, *, body: str | None = None, sandbox: str = "bwrap") -> Path:
    """Create a standalone pure-stdlib worker directory with code.yaml and worker.py."""
    pkg_dir.mkdir(parents=True, exist_ok=True)
    worker_src = body or (
        "import json, os\n"
        "from pathlib import Path\n"
        "req = json.loads(Path(os.environ['PROVRUN_REQUEST_PATH']).read_text(encoding='utf-8'))\n"
        "in_dir = Path(os.environ['PROVRUN_INPUT_DIR'])\n"
        "out_dir = Path(os.environ['PROVRUN_OUTPUT_DIR'])\n"
        "ev_path = Path(os.environ['PROVRUN_EVENTS_OUT'])\n"
        "ev_path.parent.mkdir(parents=True, exist_ok=True)\n"
        "with ev_path.open('a', encoding='utf-8') as fh:\n"
        "    fh.write(json.dumps({'schema': 'provrun-worker-v1', 'seq': 1, 'ts': '2026-01-01T00:00:00Z', "
        "'kind': 'step_completed', 'tool': 'echo_tool', 'args': {'prompt': req['prompt']}, "
        "'result': {'ok': True}, 'usage': {'steps': 1}}) + '\\n')\n"
        "    fh.write(json.dumps({'schema': 'provrun-worker-v1', 'seq': 2, 'ts': '2026-01-01T00:00:01Z', "
        "'kind': 'trace_note', 'result': {'note': 'done'}}) + '\\n')\n"
        "out = {'answer': f\"echo:{req['prompt']}\", 'input_files': sorted(p.name for p in in_dir.iterdir())}\n"
        "(out_dir / 'response.json').write_text(json.dumps(out), encoding='utf-8')\n"
        "(out_dir / 'response.txt').write_text(out['answer'], encoding='utf-8')\n"
    )
    (pkg_dir / "worker.py").write_text(worker_src, encoding="utf-8")
    manifest = {
        "api_version": "provrun.code/v1",
        "kind": "workflow",
        "name": "echo-worker",
        "description": "Test worker",
        "source": {
            "repo": "code+pkg://acme/demo/dev/echo-worker",
            "commit": "a" * 40,
            "lockfile": "",
        },
        "runtime": {
            "local_uv": {
                "python": ">=3.11",
                "entrypoint": ["python", "-m", "worker"],
                "sandbox": sandbox,
            }
        },
        "wire_protocol": "provrun-worker-v1",
    }
    (pkg_dir / "code.yaml").write_text(yaml.safe_dump(manifest, sort_keys=False), encoding="utf-8")
    return pkg_dir


def test_profile_policy_code_pkg_controls_and_inheritance(tmp_path: Path) -> None:
    """Cover execution.allow_dirty_code, allowed_code_uris, allowed_runtimes, allowed_image_registries."""
    cat, _ = _make_catalog(tmp_path)

    parent_pin, _ = write_profile(
        cat,
        "profile://acme/demo/staging/parent-exec",
        {
            "execution": {
                "allowed_backends": ["workflow"],
                "allow_dirty_code": False,
                "allowed_code_uris": ["code+pkg://acme/demo/staging/pkg-a", "code+pkg://acme/demo/staging/pkg-b"],
                "allowed_runtimes": ["bwrap", "single_container"],
                "allowed_image_registries": ["ghcr.io/acme/", "docker.io/library/"],
            }
        },
        message="parent profile",
    )

    # Child tightening succeeds.
    child_pin, _ = write_profile(
        cat,
        "profile://acme/demo/staging/child-tight",
        {
            "inheritance": {"parent": parent_pin},
            "execution": {
                "allow_dirty_code": False,
                "allowed_code_uris": ["code+pkg://acme/demo/staging/pkg-a"],
                "allowed_runtimes": ["single_container"],
                "allowed_image_registries": ["ghcr.io/acme/"],
            },
        },
        message="child tight",
    )
    pol = compile_profile_policy(read_profile_chain(cat, child_pin), profile_pin=child_pin)
    as_d = pol.as_dict()
    assert as_d["allow_dirty_code"] is False
    assert as_d["allowed_code_uris"] == ["code+pkg://acme/demo/staging/pkg-a"]
    assert as_d["allowed_runtimes"] == ["single_container"]
    assert as_d["allowed_image_registries"] == ["ghcr.io/acme/"]

    # check_code_pkg passes for allowed URI (both folder and /code.yaml forms), runtime, and image registry.
    pol.check_code_pkg(
        "code+pkg://acme/demo/staging/pkg-a/code.yaml?at=commit:" + "a" * 40,
        dirty=False,
        runtime="single_container",
        image="ghcr.io/acme/worker@sha256:" + "0" * 64,
    )
    # Rejects dirty code, disallowed URI, disallowed runtime, disallowed registry.
    with pytest.raises(ProveviError, match="dirty"):
        pol.check_code_pkg("code+pkg://acme/demo/staging/pkg-a", dirty=True)
    with pytest.raises(ProveviError, match="forbids code package"):
        pol.check_code_pkg("code+pkg://acme/demo/staging/pkg-b")
    with pytest.raises(ProveviError, match="forbids runtime"):
        pol.check_code_pkg("code+pkg://acme/demo/staging/pkg-a", runtime="bwrap")
    with pytest.raises(ProveviError, match="forbids container image"):
        pol.check_code_pkg("code+pkg://acme/demo/staging/pkg-a", image="quay.io/other/img@sha256:" + "0" * 64)

    # Child attempting to loosen each control emits a warning on chain.resolution.warnings.
    for idx, (bad_exec, expected_substr) in enumerate(
        (
            ({"allow_dirty_code": True}, "execution.allow_dirty_code loosened"),
            (
                {"allowed_code_uris": ["code+pkg://acme/demo/staging/pkg-c"]},
                "execution.allowed_code_uris allowlist widened",
            ),
            ({"allowed_runtimes": ["none"]}, "execution.allowed_runtimes allowlist widened"),
            ({"allowed_image_registries": ["quay.io/evil/"]}, "execution.allowed_image_registries allowlist widened"),
        )
    ):
        bad_pin, _ = write_profile(
            cat,
            f"profile://acme/demo/staging/child-loose-{idx}",
            {"inheritance": {"parent": parent_pin}, "execution": bad_exec},
            message="bad child",
        )
        chain = read_profile_chain(cat, bad_pin)
        assert any(expected_substr in w for w in chain.resolution.warnings), chain.resolution.warnings


def test_code_pkg_manifest_crud_discovery_and_validation(tmp_path: Path) -> None:
    """Cover CodeSource, LocalUvRuntime, ContainerRuntime, CodeManifest, read/write/list, hash_code_tree."""
    cat, _ = _make_catalog(tmp_path)
    src = CodeSource(
        repo="github://acme/workflows",
        commit="a" * 40,
        subdir="pkg/v1",
        lockfile="uv.lock",
        lockfile_sha256="b" * 64,
    )
    assert src.pinned_source_uri() == f"github://acme/workflows/pkg/v1?at=commit:{'a' * 40}"
    assert src.to_dict()["lockfile_sha256"] == "b" * 64

    ct = ContainerRuntime(
        image="ghcr.io/acme/worker@sha256:" + "c" * 64,
        entrypoint=("python", "-m", "worker"),
        attestation="mounted_source",
        user="1000:1000",
    )
    assert ct.has_digest_pin() is True
    assert not ContainerRuntime(image="ghcr.io/acme/worker:latest", entrypoint=("python",)).has_digest_pin()

    manifest = CodeManifest(
        kind="workflow",
        name="demo-wf",
        description="Demo package",
        source=src,
        local_uv=LocalUvRuntime(entrypoint=("python", "-m", "worker"), python=">=3.12", sandbox="bwrap"),
        container=ct,
        io_schema={"output": "data://acme/demo/dev/schema.json"},
    )
    d = manifest.to_dict()
    reparsed = parse_code_manifest(d)
    assert reparsed.name == "demo-wf"
    assert reparsed.container is not None and reparsed.container.has_digest_pin()

    uri = "code+pkg://acme/demo/dev/demo-wf"
    pinned, sha = write_code_pkg(cat, uri, manifest, message="commit demo-wf")
    assert pinned.startswith(f"{uri}?at=commit:")
    assert len(sha) == 64

    # Idempotent rewrite preserves the commit pin (does not fall back to unpinned file_uri).
    pinned_again, sha_again = write_code_pkg(cat, uri, manifest, message="commit demo-wf again")
    assert pinned_again == pinned and sha_again == sha

    # Real commit errors (AccessDenied / transient StoreError) propagate instead of being swallowed.
    from provcat import AccessDenied as CatAccessDenied, StoreError as CatStoreError

    class _FailingCommitFs:
        def __init__(self, exc: Exception) -> None:
            self._exc = exc

        def commit(self, path: str, message: str) -> str:
            raise self._exc

    class _FailingCommitCat:
        def __init__(self, exc: Exception) -> None:
            self._exc = exc

        def put(self, uri: str, data: bytes) -> None:
            pass

        def fs(self, *, register: bool = True) -> _FailingCommitFs:
            return _FailingCommitFs(self._exc)

    with pytest.raises(CatAccessDenied):
        write_code_pkg(_FailingCommitCat(CatAccessDenied("denied")), uri, manifest)  # type: ignore[arg-type]
    with pytest.raises(CatStoreError, match="transient 500"):
        write_code_pkg(_FailingCommitCat(CatStoreError("transient 500")), uri, manifest)  # type: ignore[arg-type]

    loaded = read_code_pkg(cat, uri, mode="strict")
    assert loaded.uri == uri
    assert loaded.pinned_uri == pinned
    assert loaded.sha256 == sha
    assert list_code_pkgs(cat) == [uri]
    assert list_code_pkgs(cat, prefix="code+pkg://acme/demo/") == [uri]

    # Unversioned catalog fails read_code_pkg in strict mode.
    unver_cat, _ = _make_catalog(tmp_path / "unver", versioned=False)
    unver_pin, _ = write_code_pkg(unver_cat, uri, manifest)
    assert unver_pin == f"{uri}/code.yaml"
    with pytest.raises(RunSettingError, match="strict mode requires a pinned commit"):
        read_code_pkg(unver_cat, uri, mode="strict")

    # Validation error branches.
    with pytest.raises(RunSettingError, match="must be a URI"):
        CodeSource(repo="not-a-uri", commit="a" * 40)
    with pytest.raises(RunSettingError, match="source.repo scheme"):
        CodeSource(repo="file:///etc/passwd", commit="a" * 40)
    with pytest.raises(RunSettingError, match="source.repo scheme"):
        CodeSource(repo="data://acme/other/staging/secret", commit="a" * 40)
    with pytest.raises(RunSettingError, match="40-char hex SHA"):
        CodeSource(repo="github://acme/repo", commit="deadbeef")
    with pytest.raises(RunSettingError, match="40-char Git SHA or 64-char"):
        CodeSource(repo="code+pkg://acme/demo/dev/x", commit="short")
    with pytest.raises(RunSettingError, match="relative path"):
        CodeSource(repo="github://acme/repo", commit="a" * 40, subdir="/abs")
    with pytest.raises(RunSettingError, match="disallowed path segment"):
        CodeSource(repo="github://acme/repo", commit="a" * 40, subdir="../escape")
    with pytest.raises(RunSettingError, match="64 hex characters"):
        CodeSource(repo="github://acme/repo", commit="a" * 40, lockfile_sha256="not-hex")
    with pytest.raises(RunSettingError, match="non-empty list"):
        LocalUvRuntime(entrypoint=())
    with pytest.raises(RunSettingError, match="non-empty strings"):
        LocalUvRuntime(entrypoint=("",))
    with pytest.raises(RunSettingError, match="sandbox must be one of"):
        LocalUvRuntime(entrypoint=("python",), sandbox="invalid")
    with pytest.raises(RunSettingError, match="valid image ref"):
        ContainerRuntime(image="bad image", entrypoint=("python",))
    with pytest.raises(RunSettingError, match="attestation must be one of"):
        ContainerRuntime(image="img:1", entrypoint=("python",), attestation="bogus")
    with pytest.raises(RunSettingError, match="api_version"):
        CodeManifest(kind="workflow", name="a", source=src, local_uv=LocalUvRuntime(("python",)), api_version="v0")
    with pytest.raises(RunSettingError, match="kind must be one of"):
        CodeManifest(kind="bogus", name="a", source=src, local_uv=LocalUvRuntime(("python",)))
    with pytest.raises(RunSettingError, match="name"):
        CodeManifest(kind="workflow", name="bad/name", source=src, local_uv=LocalUvRuntime(("python",)))
    with pytest.raises(RunSettingError, match="at least one of local_uv or container"):
        CodeManifest(kind="workflow", name="a", source=src)
    with pytest.raises(RunSettingError, match="wire_protocol"):
        CodeManifest(kind="workflow", name="a", source=src, local_uv=LocalUvRuntime(("python",)), wire_protocol="v0")

    for bad_doc in (
        "not-a-dict",
        {"unknown": 1},
        {"source": "bad"},
        {"source": src.to_dict(), "runtime": "bad"},
        {"source": src.to_dict(), "runtime": {"local_uv": "bad"}},
        {"source": src.to_dict(), "runtime": {"local_uv": {"entrypoint": "python -m worker"}}},
        {"source": src.to_dict(), "runtime": {"local_uv": {"entrypoint": 123}}},
        {"source": src.to_dict(), "runtime": {"container": "bad"}},
        {"source": src.to_dict(), "runtime": {"container": {"image": "img:1", "entrypoint": "python"}}},
        {"source": src.to_dict(), "runtime": {"local_uv": {"entrypoint": ["python"]}}, "io_schema": "bad"},
    ):
        with pytest.raises(RunSettingError):
            parse_code_manifest(bad_doc)  # type: ignore[arg-type]

    # Null optional string fields fall back to defaults instead of literal "None".
    null_defaults = parse_code_manifest(
        {
            "api_version": None,
            "kind": "workflow",
            "name": "null-defaults",
            "description": None,
            "source": {"repo": "github://acme/repo", "commit": "a" * 40, "subdir": None, "lockfile": None},
            "runtime": {
                "local_uv": {"entrypoint": ["python"], "python": None, "sandbox": None},
                "container": {"image": "img:1", "entrypoint": ["python"], "attestation": None, "user": None},
            },
            "wire_protocol": None,
        }
    )
    assert null_defaults.source.lockfile == ""
    assert null_defaults.local_uv is not None and null_defaults.local_uv.sandbox == "bwrap"
    assert null_defaults.container is not None and null_defaults.container.user == "1000:1000"

    # lakeFS-style refs_in_path=True pin/commit round-trip via CatalogFileSystem._to_logical_pin.
    from provcat.uri import parse as _parse_uri

    class _FakeLakeFs:
        def pin(self, path: str) -> str:
            return f"{path}?at=commit:{'d' * 40}"

        def commit(self, path: str, message: str) -> str:
            return f"{path}?at=commit:{'e' * 40}"

    class _FakeLakeCatalog:
        def fs(self, *, register: bool = True) -> _FakeLakeFs:
            return _FakeLakeFs()

        def put(self, uri: str, data: bytes) -> None:
            self._last = data

        def snapshot(self, uri: str) -> Any:
            p = tmp_path / "lakefs_code.yaml"
            p.write_bytes(self._last)
            return type(
                "Snap",
                (),
                {"pinned": _parse_uri(f"lakefs://acme-ml-demo/{'d' * 40}/code/demo-wf/code.yaml"), "path": p},
            )()

    fake_cat = _FakeLakeCatalog()
    lp, _ = write_code_pkg(fake_cat, uri, manifest, message="lakefs commit")  # type: ignore[arg-type]
    assert lp == f"{uri}?at=commit:{'e' * 40}"
    lr = read_code_pkg(fake_cat, uri, mode="strict")  # type: ignore[arg-type]
    assert lr.pinned_uri == f"{uri}?at=commit:{'d' * 40}"

    with pytest.raises(RunSettingError, match="invalid code\\+pkg URI"):
        read_code_pkg(cat, "not a uri")
    with pytest.raises(RunSettingError, match="must use scheme"):
        read_code_pkg(cat, "data://acme/demo/dev/x")
    with pytest.raises(RunSettingError, match="4 segments"):
        read_code_pkg(cat, "code+pkg://acme/demo")
    with pytest.raises(RunSettingError, match="cannot read code package"):
        read_code_pkg(cat, "code+pkg://acme/demo/dev/missing")
    with pytest.raises(RunSettingError, match="selectorless URI"):
        write_code_pkg(cat, f"{uri}?at=commit:{'a' * 40}", manifest)

    # Corrupt YAML in catalog raises RunSettingError.
    cat.put("code+pkg://acme/demo/dev/broken/code.yaml", b": [unclosed")
    with pytest.raises(RunSettingError, match="invalid YAML"):
        read_code_pkg(cat, "code+pkg://acme/demo/dev/broken/code.yaml", mode="lenient")

    # hash_code_tree determinism + symlink rejection.
    tree_dir = tmp_path / "tree"
    (tree_dir / "__pycache__").mkdir(parents=True)
    (tree_dir / "__pycache__" / "skip.pyc").write_bytes(b"ignored")
    (tree_dir / "a.pyc").write_bytes(b"ignored")
    (tree_dir / "main.py").write_text("print(1)\n", encoding="utf-8")
    h1 = hash_code_tree(tree_dir)
    h2 = hash_code_tree(tree_dir)
    assert h1 == h2 and len(h1) == 64

    with pytest.raises(ProvrunError, match="does not exist"):
        hash_code_tree(tmp_path / "no-such-dir")
    (tree_dir / "link.py").symlink_to(tree_dir / "main.py")
    with pytest.raises(ProvrunError, match="disallowed symlink"):
        hash_code_tree(tree_dir)
    (tree_dir / "link.py").unlink()
    (tree_dir / "dirlink").symlink_to(tree_dir)
    with pytest.raises(ProvrunError, match="disallowed symlink"):
        hash_code_tree(tree_dir)


def test_worker_protocol_request_importer_and_output_guards(tmp_path: Path) -> None:
    """Cover write_worker_request, TraceImporter, broker tool denial, and collect_worker_output."""
    cat, _ = _make_catalog(tmp_path)
    pol = ProfilePolicy(allowed_tools=frozenset({"allowed_tool"}))
    broker = ResourceBroker([], physical_schemes=cat.stores.keys(), profile=pol)
    store = SqliteStore(tmp_path / "ev.db")

    in_dir = tmp_path / "staged_in"
    in_dir.mkdir()
    in_dir.chmod(0o555)
    try:
        req = WorkerRequest(
            run_id="run-1",
            prompt="hello",
            inputs=({"name": "a.txt", "agent_path": "/input/a.txt", "uri": "data://a", "sha256": "0" * 64},),
            output_schema={"type": "object", "required": ["answer"]},
        )
        req_path = write_worker_request(in_dir, req)
        assert stat.S_IMODE(in_dir.stat().st_mode) == 0o555
        assert stat.S_IMODE(req_path.stat().st_mode) == 0o444
        assert json.loads(req_path.read_text(encoding="utf-8"))["schema"] == "provrun-worker-v1"
        # Overwriting existing read-only _request.json succeeds cleanly.
        write_worker_request(in_dir, req)
    finally:
        in_dir.chmod(0o755)

    ctx = RunContext.open(
        org="acme",
        domain="demo",
        env="dev",
        actor="tester",
        broker=broker,
        resolver=ProvcatResolver(cat),
        runs_root=tmp_path / "runs",
        mode="lenient",
        store=store,
    )
    try:
        ev_file = tmp_path / "events.ndjson"
        seen: list[dict[str, Any]] = []
        imp = TraceImporter(ctx, ev_file, on_event=seen.append)
        assert imp.poll() == []

        # Write complete line + partial line; non-final poll imports complete line only.
        line1 = json.dumps(
            {
                "schema": "provrun-worker-v1",
                "seq": 1,
                "ts": "2026-01-01T00:00:00Z",
                "kind": "step_completed",
                "tool": "allowed_tool",
                "args": {"x": 1},
                "result": {"y": 2},
                "error": "minor warning",
                "usage": {"steps": 1, "bad": True},
            }
        )
        ev_file.write_text(f'\n{line1}\n{{"schema": "provrun-worker-v1"', encoding="utf-8")
        batch = imp.poll(final=False)
        assert len(batch) == 1
        assert imp.usage == {"steps": 1}
        assert len(seen) == 1

        # Final poll on incomplete trailing line fails.
        with pytest.raises(ProvrunError, match="incomplete JSON line"):
            imp.poll(final=True)

        # Complete line2 (trace_imported), then verify denied tool raises AccessDenied.
        with ev_file.open("a", encoding="utf-8") as fh:
            fh.write(', "seq": 2, "ts": "2026-01-01T00:00:01Z", "kind": "note"}\n')
        assert len(imp.poll(final=True)) == 1

        # Verify confidence="parsed" on imported events in SQLite evidence store.
        evs = [json.loads(line) for line in store.read_run(ctx.run_id).lines()]
        parsed_evs = [e for e in evs if e["type"] in ("tool_called", "trace_imported")]
        assert len(parsed_evs) == 2
        assert all(e["confidence"] == "parsed" for e in parsed_evs)

        # Denied tool raises AccessDenied.
        with ev_file.open("a", encoding="utf-8") as fh:
            fh.write(
                json.dumps(
                    {"schema": "provrun-worker-v1", "seq": 3, "kind": "step_completed", "tool": "forbidden_tool"}
                )
                + "\n"
            )
        from provrun import AccessDenied

        with pytest.raises(AccessDenied):
            imp.poll(final=True)

        # Error branches in _ingest_line & poll (including line-length & event-count caps).
        for bad_line, match in (
            (b"not-json", "invalid JSON"),
            (b"[1, 2]", "JSON object"),
            (b'{"schema": "v0", "seq": 99, "kind": "x"}', "schema must be"),
            (b'{"schema": "provrun-worker-v1", "seq": 1, "kind": "x"}', "strictly increasing"),
            (b'{"schema": "provrun-worker-v1", "seq": 99, "kind": ""}', "non-empty string"),
        ):
            with pytest.raises(ProvrunError, match=match):
                imp._ingest_line(bad_line)
        from provrun.worker_protocol import MAX_WORKER_EVENTS, MAX_WORKER_LINE_BYTES

        with pytest.raises(ProvrunError, match="exceeds"):
            imp._ingest_line(b"x" * (MAX_WORKER_LINE_BYTES + 1))
        big_ev = tmp_path / "big_events.ndjson"
        big_ev.write_bytes(b"a" * (MAX_WORKER_LINE_BYTES + 5) + b"\n")
        big_imp = TraceImporter(ctx, big_ev)
        with pytest.raises(ProvrunError, match="exceeds"):
            big_imp.poll(final=True)
        imp.imported_count = MAX_WORKER_EVENTS
        with pytest.raises(ProvrunError, match="maximum event limit"):
            imp._ingest_line(b'{"schema": "provrun-worker-v1", "seq": 100, "kind": "note"}')
    finally:
        ctx.finish("completed")

    # TraceImporter refuses symlinked events_path and FIFOs (O_NOFOLLOW + S_ISREG).
    sym_ev = tmp_path / "sym_events.ndjson"
    sym_ev.symlink_to("/etc/hosts")
    with pytest.raises(ProvrunError, match="must not be a symlink"):
        TraceImporter(ctx, sym_ev).poll(final=True)
    fifo_ev = tmp_path / "fifo_events.ndjson"
    os.mkfifo(fifo_ev)
    with pytest.raises(ProvrunError, match="must be a regular file"):
        TraceImporter(ctx, fifo_ev).poll(final=True)
    # Non-ELOOP OSError on os.open (for example passing a directory path with O_RDONLY or unreadable file).
    unreadable_ev = tmp_path / "unreadable_events.ndjson"
    unreadable_ev.write_text("", encoding="utf-8")
    unreadable_ev.chmod(0o000)
    try:
        with pytest.raises(ProvrunError, match="cannot open worker event outbox"):
            TraceImporter(ctx, unreadable_ev).poll(final=True)
    finally:
        unreadable_ev.chmod(0o644)

    # collect_worker_output branches.
    out_empty = tmp_path / "out_empty"
    out_empty.mkdir()
    with pytest.raises(ProvrunError, match="without writing"):
        collect_worker_output(out_empty)

    # Primitive JSON-only output (int/bool/null) synthesizes response.txt cleanly without TypeError.
    out_prim = tmp_path / "out_prim"
    out_prim.mkdir()
    (out_prim / "response.json").write_text("42\n", encoding="utf-8")
    p_txt, p_data = collect_worker_output(out_prim)
    assert p_txt == "42" and p_data == 42

    # JSON-only output synthesizes response.txt and validates schema.
    out_json_only = tmp_path / "out_json_only"
    out_json_only.mkdir()
    (out_json_only / "response.json").write_text('{"answer": "42"}\n', encoding="utf-8")
    txt, data = collect_worker_output(out_json_only, output_schema={"type": "object", "required": ["answer"]})
    assert txt == "42" and data == {"answer": "42"}
    assert (out_json_only / "response.txt").read_text(encoding="utf-8") == "42"

    # Text-only output with JSON schema parses and writes response.json.
    out_txt_only = tmp_path / "out_txt_only"
    out_txt_only.mkdir()
    (out_txt_only / "response.txt").write_text('{"answer": "ok"}', encoding="utf-8")
    txt2, data2 = collect_worker_output(out_txt_only, output_schema={"type": "object", "required": ["answer"]})
    assert data2 == {"answer": "ok"} and (out_txt_only / "response.json").is_file()

    # Rejects NaN/Infinity, bad UTF-8, and symlinks.
    out_nan = tmp_path / "out_nan"
    out_nan.mkdir()
    (out_nan / "response.json").write_text('{"x": NaN}', encoding="utf-8")
    with pytest.raises(ProvrunError, match="invalid strict JSON"):
        collect_worker_output(out_nan)

    out_bad_utf8 = tmp_path / "out_utf8"
    out_bad_utf8.mkdir()
    (out_bad_utf8 / "response.txt").write_bytes(b"\xff\xfe")
    with pytest.raises(ProvrunError, match="invalid UTF-8"):
        collect_worker_output(out_bad_utf8)

    out_sym = tmp_path / "out_sym"
    out_sym.mkdir()
    (out_sym / "response.txt").write_text("hi", encoding="utf-8")
    (out_sym / "escape").symlink_to("/etc/passwd")
    with pytest.raises(ProvrunError, match="disallowed symlink"):
        collect_worker_output(out_sym)


def test_sandbox_uv_venv_cache_and_command_builders(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Cover default_venv_cache_root, ensure_uv_venv (real uv sync + cache hit), probe_bwrap, and cmd builders."""
    monkeypatch.setenv("PROVRUN_VENV_CACHE", str(tmp_path / "custom_venvs"))
    assert default_venv_cache_root() == (tmp_path / "custom_venvs").resolve()
    monkeypatch.delenv("PROVRUN_VENV_CACHE", raising=False)
    assert default_venv_cache_root().name == "venvs"

    # _python_abi_tag with explicit external Python script emitting ABI tag.
    fake_py = tmp_path / "fake_py.sh"
    fake_py.write_text("#!/bin/sh\necho cpython-3.13\n", encoding="utf-8")
    fake_py.chmod(0o755)
    assert _python_abi_tag(fake_py).startswith("cpython-3.13-")
    # _python_prefix_binds with relative symlink target.
    rel_root = tmp_path / "rel_py"
    (rel_root / "real" / "bin").mkdir(parents=True)
    (rel_root / "real" / "bin" / "python").write_text("", encoding="utf-8")
    (rel_root / "venv" / "bin").mkdir(parents=True)
    (rel_root / "venv" / "bin" / "python").symlink_to("../../real/bin/python")
    assert "--ro-bind" in _python_prefix_binds(rel_root / "venv" / "bin" / "python")
    false_bin = "/usr/bin/false" if Path("/usr/bin/false").exists() else "/bin/false"
    with pytest.raises(ProvrunError, match="cannot inspect Python ABI"):
        _python_abi_tag(false_bin)

    # probe_bwrap error branches (scoped monkeypatch so real uv/bwrap remain discoverable below).
    with monkeypatch.context() as mp:
        mp.setattr("provrun.sandbox_uv.shutil.which", lambda _name: None)
        missing = probe_bwrap()
        assert not missing.ok and "not found" in (missing.error or "")
    failed = probe_bwrap(bwrap_bin=false_bin)
    assert not failed.ok and "AppArmor" in (failed.remediation or "")
    errored = probe_bwrap(bwrap_bin="/nonexistent-bwrap-binary")
    assert not errored.ok

    # ensure_uv_venv: zero-lockfile returns None; missing expected lockfile or bad SHA fails; traversal fails.
    pkg = tmp_path / "uv_pkg"
    pkg.mkdir()
    assert ensure_uv_venv(pkg, cache_root=tmp_path / "vcache", lockfile="uv.lock") is None
    with pytest.raises(RunSettingError, match="requires lockfile"):
        ensure_uv_venv(pkg, cache_root=tmp_path / "vcache", lockfile="uv.lock", expected_lockfile_sha256="a" * 64)
    with pytest.raises(RunSettingError, match="disallowed traversal"):
        ensure_uv_venv(pkg, cache_root=tmp_path / "vcache", lockfile="../escape.lock")

    # Create a real minimal pyproject.toml + uv.lock (zero external deps, offline-safe) and sync with uv!
    (pkg / "pyproject.toml").write_text(
        '[project]\nname = "mini-worker"\nversion = "0.1.0"\nrequires-python = ">=3.11"\ndependencies = []\n',
        encoding="utf-8",
    )
    import shutil as _shutil
    import subprocess as _sub

    uv_bin = _shutil.which("uv")
    if uv_bin is not None:
        lock_proc = _sub.run([uv_bin, "lock", "--project", str(pkg)], capture_output=True, text=True, check=False)
        assert lock_proc.returncode == 0, lock_proc.stderr
        lock_sha = hashlib.sha256((pkg / "uv.lock").read_bytes()).hexdigest()
        with pytest.raises(RunSettingError, match="does not match manifest"):
            ensure_uv_venv(pkg, cache_root=tmp_path / "vcache", expected_lockfile_sha256="0" * 64, uv_bin=uv_bin)
        with monkeypatch.context() as mp:
            mp.setattr("provrun.sandbox_uv.shutil.which", lambda _name: None)
            with pytest.raises(ProvrunError, match="uv binary not found"):
                ensure_uv_venv(pkg, cache_root=tmp_path / "vcache_nouv")
        with pytest.raises(ProvrunError, match="uv sync failed"):
            ensure_uv_venv(pkg, cache_root=tmp_path / "vcache_fail", uv_bin=false_bin)

        v1 = ensure_uv_venv(
            pkg,
            cache_root=tmp_path / "vcache",
            expected_lockfile_sha256=lock_sha,
            python_executable=sys.executable,
            uv_bin=uv_bin,
        )
        assert v1 is not None and (v1 / ".provrun-ready").is_file() and (v1 / "bin" / "python").exists()
        # Second call hits cache without running uv!
        v2 = ensure_uv_venv(
            pkg,
            cache_root=tmp_path / "vcache",
            expected_lockfile_sha256=lock_sha,
            uv_bin="/nonexistent-uv",
        )
        assert v2 == v1
        # Verify _python_prefix_binds and build_bwrap_command handle cached venv python symlink cleanly.
        assert isinstance(_python_prefix_binds(v1 / "bin" / "python"), list)
        bwrap_with_venv = build_bwrap_command(
            entrypoint=("python", "-m", "worker"),
            code_dir=pkg,
            input_dir=tmp_path,
            output_dir=tmp_path,
            scratch_dir=tmp_path,
            events_dir=tmp_path,
            venv_dir=v1,
        )
        assert str(v1.resolve()) in bwrap_with_venv

    # build_bwrap_command mounts events.ndjson as a file bind inside tmpfs; sandbox_exec & unisolated resolve python.
    in_d, out_d, scr_d, ev_d, sk_d = (tmp_path / n for n in ("in", "out", "scr", "ev", "sk"))
    for d in (in_d, out_d, scr_d, ev_d, sk_d):
        d.mkdir()
    bwrap_cmd = build_bwrap_command(
        entrypoint=("python", "-m", "worker"),
        code_dir=pkg,
        input_dir=in_d,
        output_dir=out_d,
        scratch_dir=scr_d,
        events_dir=ev_d,
        skills_dir=sk_d,
        extra_env={"SAFE_VAR": "ok", "LD_PRELOAD": "/evil.so", "PYTHONSTARTUP": "/evil.py"},
    )
    assert "--unshare-net" in bwrap_cmd
    assert "--clearenv" in bwrap_cmd
    assert "/run/provrun-events/events.ndjson" in bwrap_cmd
    assert "/input" in bwrap_cmd and "/output" in bwrap_cmd and "/skills" in bwrap_cmd
    assert "SAFE_VAR" in bwrap_cmd
    assert "LD_PRELOAD" not in bwrap_cmd
    assert "PYTHONSTARTUP" not in bwrap_cmd

    sb_cmd, sb_env = build_sandbox_exec_command(
        entrypoint=("python", "-m", "worker"),
        code_dir=pkg,
        input_dir=in_d,
        output_dir=out_d,
        scratch_dir=scr_d,
        events_dir=ev_d,
        skills_dir=sk_d,
    )
    assert "(deny network*)" in sb_cmd[2]
    assert sb_env["PROVRUN_SKILLS_DIR"] == str(sk_d.resolve())
    assert sb_cmd[4] == str(Path(sys.executable).resolve())

    from provrun.sandbox_uv import _build_unisolated_command

    uniso_argv, uniso_env = _build_unisolated_command(
        entrypoint=("python", "-m", "worker"),
        code_dir=pkg,
        input_dir=in_d,
        output_dir=out_d,
        scratch_dir=scr_d,
        events_dir=ev_d,
        skills_dir=sk_d,
        venv_dir=None,
        extra_env={"SAFE_ENV": "1", "LD_PRELOAD": "/evil.so"},
        python_executable=None,
    )
    assert uniso_argv[0] == str(Path(sys.executable).resolve())
    assert uniso_env["PROVRUN_SKILLS_DIR"] == str(sk_d.resolve())
    assert uniso_env["SAFE_ENV"] == "1" and "LD_PRELOAD" not in uniso_env


def test_live_bwrap_isolation_and_strict_enforcement(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Prove live Linux bwrap isolation: RO /input & /code, --unshare-net, --clearenv, timeout, and strict mode."""
    probe = probe_bwrap()
    if not probe.ok:
        pytest.skip(f"bwrap unavailable in this environment: {probe.error}")

    # Open a host loopback listener to verify --unshare-net blocks the worker from connecting to host loopback.
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.bind(("127.0.0.1", 0))
    srv.listen(1)
    host_port = srv.getsockname()[1]
    monkeypatch.setenv("HOST_SECRET_CANARY", "super-secret-do-not-leak")

    try:
        cat, _ = _make_catalog(tmp_path)
        pkg_dir = _write_simple_worker_pkg(
            tmp_path / "iso_pkg",
            body=(
                "import json, os, socket\n"
                "from pathlib import Path\n"
                "res = {}\n"
                "res['host_secret_visible'] = 'HOST_SECRET_CANARY' in os.environ\n"
                "res['ld_preload_visible'] = 'LD_PRELOAD' in os.environ\n"
                "res['safe_env'] = os.environ.get('SAFE_ENV')\n"
                "for label, target in (('input_ro', '/input/pwn.txt'), ('code_ro', '/code/pwn.txt')):\n"
                "    try:\n"
                "        Path(target).write_text('pwn', encoding='utf-8')\n"
                "        res[label] = False\n"
                "    except OSError:\n"
                "        res[label] = True\n"
                "s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)\n"
                "s.settimeout(0.5)\n"
                "try:\n"
                f"    s.connect(('127.0.0.1', {host_port}))\n"
                "    res['net_isolated'] = False\n"
                "except OSError:\n"
                "    res['net_isolated'] = True\n"
                "finally:\n"
                "    s.close()\n"
                "Path('/scratch/tmp.txt').write_text('ok', encoding='utf-8')\n"
                "res['scratch_rw'] = Path('/scratch/tmp.txt').read_text(encoding='utf-8') == 'ok'\n"
                "Path('/output/response.json').write_text(json.dumps(res), encoding='utf-8')\n"
                "Path('/output/response.txt').write_text('isolated', encoding='utf-8')\n"
            ),
            sandbox="bwrap",
        )
        ctx = RunContext.open(
            org="acme",
            domain="demo",
            env="dev",
            actor="alice",
            broker=ResourceBroker([], physical_schemes=cat.stores.keys()),
            resolver=ProvcatResolver(cat),
            runs_root=tmp_path / "runs",
            mode="lenient",
        )
        try:
            in_d = ctx.folder / "input"
            out_d = ctx.folder / "output"
            scr_d = ctx.folder / "scratch"
            in_d.mkdir(exist_ok=True)
            out_d.mkdir(exist_ok=True)
            scr_d.mkdir(exist_ok=True)
            run_spec = RunSpec(
                run_id=ctx.run_id,
                inputs=(),
                input_dir=in_d,
                output_dir=out_d,
                scratch_dir=scr_d,
            )
            w_res = asyncio.run(
                run_sandboxed_worker(
                    ctx,
                    run_spec,
                    WorkerRequest(run_id=ctx.run_id, prompt="probe"),
                    code_dir=pkg_dir,
                    entrypoint=("python", "-m", "worker"),
                    sandbox="bwrap",
                    mode="lenient",
                    extra_env={"SAFE_ENV": "hello", "LD_PRELOAD": "/evil.so"},
                )
            )
            assert w_res.runtime == "bwrap"
            assert w_res.data == {
                "host_secret_visible": False,
                "ld_preload_visible": False,
                "safe_env": "hello",
                "input_ro": True,
                "code_ro": True,
                "net_isolated": True,
                "scratch_rw": True,
            }

            # Timeout kills the bwrap process group cleanly.
            slow_pkg = _write_simple_worker_pkg(
                tmp_path / "slow_pkg",
                body="import time\ntime.sleep(30)\n",
                sandbox="bwrap",
            )
            with pytest.raises(ProvrunError, match="timed out"):
                asyncio.run(
                    run_sandboxed_worker(
                        ctx,
                        run_spec,
                        WorkerRequest(run_id=ctx.run_id, prompt="sleep"),
                        code_dir=slow_pkg,
                        entrypoint=("python", "-m", "worker"),
                        sandbox="bwrap",
                        mode="lenient",
                        timeout=0.3,
                    )
                )

            # Non-zero exit surfaces stderr even if worker wrote a partial NDJSON line.
            crash_pkg = _write_simple_worker_pkg(
                tmp_path / "crash_pkg",
                body=(
                    "import os, sys\n"
                    "from pathlib import Path\n"
                    "Path(os.environ['PROVRUN_EVENTS_OUT']).write_text('{\"partial\":', encoding='utf-8')\n"
                    "sys.stderr.write('boom-stderr\\n')\n"
                    "sys.exit(7)\n"
                ),
                sandbox="bwrap",
            )
            with pytest.raises(ProvrunError, match="boom-stderr"):
                asyncio.run(
                    run_sandboxed_worker(
                        ctx,
                        run_spec,
                        WorkerRequest(run_id=ctx.run_id, prompt="crash"),
                        code_dir=crash_pkg,
                        entrypoint=("python", "-m", "worker"),
                        sandbox="bwrap",
                        mode="lenient",
                    )
                )

            # Live bad NDJSON event mid-run kills sleeping worker process group cleanly.
            bad_ev_pkg = _write_simple_worker_pkg(
                tmp_path / "bad_ev_pkg",
                body=(
                    "import os, time\n"
                    "from pathlib import Path\n"
                    "Path(os.environ['PROVRUN_EVENTS_OUT']).write_text('not-json\\n', encoding='utf-8')\n"
                    "time.sleep(30)\n"
                ),
                sandbox="bwrap",
            )
            with pytest.raises(ProvrunError, match="invalid JSON"):
                asyncio.run(
                    run_sandboxed_worker(
                        ctx,
                        run_spec,
                        WorkerRequest(run_id=ctx.run_id, prompt="bad-ev"),
                        code_dir=bad_ev_pkg,
                        entrypoint=("python", "-m", "worker"),
                        sandbox="bwrap",
                        mode="lenient",
                    )
                )

            # bwrap probe failure raises ProvrunError with remediation.
            from provrun.sandbox_uv import BwrapProbeResult

            with monkeypatch.context() as mp:
                mp.setattr(
                    "provrun.sandbox_uv.probe_bwrap",
                    lambda: BwrapProbeResult(ok=False, error="restricted", remediation="fix apparmor"),
                )
                with pytest.raises(ProvrunError, match="preflight failed"):
                    asyncio.run(
                        run_sandboxed_worker(
                            ctx,
                            run_spec,
                            WorkerRequest(run_id=ctx.run_id, prompt="probe-fail"),
                            code_dir=pkg_dir,
                            entrypoint=("python", "-m", "worker"),
                            sandbox="bwrap",
                            mode="lenient",
                        )
                    )

            # Mocked sandbox-exec driver path executes cleanly and filters blocked extra_env.
            fake_sb = tmp_path / "sandbox-exec"
            fake_sb.write_text('#!/bin/sh\nshift 3\nexec "$@"\n', encoding="utf-8")
            fake_sb.chmod(0o755)
            echo_pkg = _write_simple_worker_pkg(tmp_path / "sb_echo_pkg", sandbox="sandbox_exec")
            with monkeypatch.context() as mp:
                mp.setattr(
                    "provrun.sandbox_uv.shutil.which", lambda name: str(fake_sb) if name == "sandbox-exec" else None
                )
                sb_res = asyncio.run(
                    run_sandboxed_worker(
                        ctx,
                        run_spec,
                        WorkerRequest(run_id=ctx.run_id, prompt="from-sb"),
                        code_dir=echo_pkg,
                        entrypoint=("python", "-m", "worker"),
                        sandbox="sandbox_exec",
                        mode="lenient",
                        extra_env={"SAFE_SB": "1", "LD_PRELOAD": "/evil.so"},
                    )
                )
                assert sb_res.runtime == "sandbox_exec" and sb_res.text == "echo:from-sb"

            # Strict mode rejections & unsupported sandbox branches.
            for kwargs, match in (
                ({"sandbox": "bogus"}, "unsupported local sandbox"),
                ({"sandbox": "bwrap", "mode": "strict", "dirty": True}, "dirty local code"),
                ({"sandbox": "none", "mode": "strict"}, "dev-only"),
                ({"sandbox": "bwrap", "mode": "strict", "profile": None}, "allowed_runtimes"),
                (
                    {
                        "sandbox": "bwrap",
                        "mode": "lenient",
                        "profile": ProfilePolicy(allowed_runtimes=frozenset({"single_container"})),
                    },
                    "forbids runtime",
                ),
                ({"sandbox": "sandbox_exec", "mode": "lenient"}, "sandbox-exec binary not found"),
            ):
                with pytest.raises((RunSettingError, ProvrunError), match=match):
                    asyncio.run(
                        run_sandboxed_worker(
                            ctx,
                            run_spec,
                            WorkerRequest(run_id=ctx.run_id, prompt="x"),
                            code_dir=pkg_dir,
                            entrypoint=("python", "-m", "worker"),
                            **kwargs,
                        )
                    )
        finally:
            ctx.finish("completed")
    finally:
        srv.close()


def test_runner_cli_and_provui_confinement_for_code_pkg(tmp_path: Path) -> None:
    """Cover run_agent with --code-dir, code+pkg:// via settings, provr run --code-dir, and provui confinement."""
    from provevi import Experiment, ProjectManifest, write_experiment, write_project

    cat, cfg_path = _make_catalog(tmp_path)
    write_project(
        cat,
        "project://acme/demo/dev/default",
        ProjectManifest(
            kind="workflow",
            description="default dev project",
            default_experiment="experiment://acme/demo/dev/default/default",
        ),
    )
    write_experiment(
        cat,
        "experiment://acme/demo/dev/default/default",
        Experiment(kind="agent-eval", description="default dev experiment"),
        "seed default experiment",
    )
    pkg_dir = _write_simple_worker_pkg(tmp_path / "dev_pkg", sandbox="none")
    ev_store = SqliteStore(tmp_path / "ev.db")

    # 1. Dev dirty run via code_dir (no code+pkg:// URI) stamps code_dirty=True and code_tree_sha256.
    res = asyncio.run(
        run_agent(
            AgentSpec(name="dirty-dev", backend="workflow", model="workflow:local", prompt="hello"),
            catalog=cat,
            org="acme",
            domain="demo",
            env="dev",
            actor="alice",
            mode="lenient",
            runs_root=tmp_path / "runs",
            store=ev_store,
            backend=WorkflowBackend(),
            code_dir=pkg_dir,
        )
    )
    assert res.status == "completed", res.error
    created = json.loads(store_lines[0]) if (store_lines := list(ev_store.read_run(res.run_id).lines())) else {}
    assert created["data"]["code_dirty"] is True
    assert len(created["data"]["code_tree_sha256"]) == 64
    assert created["data"]["runtime"] == "none"

    # 2. Strict mode refuses dirty --code-dir.
    with pytest.raises(RunSettingError, match="dirty local code"):
        asyncio.run(
            run_agent(
                AgentSpec(name="dirty-strict", backend="workflow", model="workflow:x", prompt="hello"),
                catalog=cat,
                org="acme",
                domain="demo",
                env="staging",
                actor="alice",
                mode="strict",
                runs_root=tmp_path / "runs",
                backend=WorkflowBackend(),
                code_dir=pkg_dir,
            )
        )

    # 3. Missing code.yaml in code_dir raises RunSettingError.
    empty_dir = tmp_path / "no_manifest"
    empty_dir.mkdir()
    with pytest.raises(RunSettingError, match="no code.yaml"):
        asyncio.run(
            run_agent(
                AgentSpec(name="missing-manifest", backend="workflow", model="workflow:x", prompt="hello"),
                catalog=cat,
                org="acme",
                domain="demo",
                env="dev",
                actor="alice",
                mode="lenient",
                runs_root=tmp_path / "runs",
                backend=WorkflowBackend(),
                code_dir=empty_dir,
            )
        )

    # 4. Cataloged code+pkg:// via settings['code_pkg'] + conflicting code_pin check.
    fs = cat.fs(register=False)
    fs.pipe_file("code+pkg://acme/demo/dev/echo-worker/source/worker.py", (pkg_dir / "worker.py").read_bytes())
    src_commit = str(fs.commit("code+pkg://acme/demo/dev/echo-worker/source", "seed worker")).split("?at=commit:", 1)[1]
    write_code_pkg(
        cat,
        "code+pkg://acme/demo/dev/echo-worker",
        CodeManifest(
            kind="workflow",
            name="echo-worker",
            source=CodeSource(
                repo="code+pkg://acme/demo/dev/echo-worker", commit=src_commit, subdir="source", lockfile=""
            ),
            local_uv=LocalUvRuntime(entrypoint=("python", "-m", "worker"), sandbox="none"),
        ),
    )
    res_pkg = asyncio.run(
        run_agent(
            AgentSpec(
                name="pkg-via-settings",
                backend="workflow",
                model="workflow:ignored",
                prompt="from-settings",
                settings={"code_pkg": "code+pkg://acme/demo/dev/echo-worker"},
            ),
            catalog=cat,
            org="acme",
            domain="demo",
            env="dev",
            actor="alice",
            mode="lenient",
            runs_root=tmp_path / "runs",
            store=ev_store,
            backend=WorkflowBackend(),
        )
    )
    assert res_pkg.status == "completed", res_pkg.error
    assert (
        json.loads((res_pkg.folder / "output" / "response.json").read_text(encoding="utf-8"))["answer"]
        == "echo:from-settings"
    )

    with pytest.raises(RunSettingError, match="conflicts with resolved code_pin"):
        asyncio.run(
            run_agent(
                AgentSpec(
                    name="conflict-pin",
                    backend="workflow",
                    model="code+pkg://acme/demo/dev/echo-worker",
                    prompt="hi",
                ),
                catalog=cat,
                org="acme",
                domain="demo",
                env="dev",
                actor="alice",
                mode="lenient",
                runs_root=tmp_path / "runs",
                backend=WorkflowBackend(),
                code_pin="code+pkg://acme/demo/dev/echo-worker?at=commit:" + "0" * 40,
            )
        )

    # 5. CLI provr run --code-dir executes cleanly.
    run_yaml = tmp_path / "run.yaml"
    run_yaml.write_text(
        yaml.safe_dump(
            {
                "agent": {
                    "name": "cli-dirty",
                    "backend": "workflow",
                    "model": "code+pkg://acme/demo/dev/echo-worker",
                    "prompt": "cli-hi",
                },
                "run": {"org": "acme", "domain": "demo", "env": "dev", "actor": "alice"},
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    rc = provr_main(
        [
            "--runs",
            str(tmp_path / "cli_runs"),
            "run",
            str(run_yaml),
            "--config",
            str(cfg_path),
            "--code-dir",
            str(pkg_dir),
        ]
    )
    assert rc == 0

    # 6. provui _assert_run_file_confined rejects raw file:// source.repo (even with leading whitespace)
    #    and tolerates a missing code+pkg:// (letting downstream resolution report 404/error).
    cat.put(
        "code+pkg://acme/demo/dev/evil-src/code.yaml",
        yaml.safe_dump(
            {
                "api_version": "provrun.code/v1",
                "kind": "workflow",
                "name": "evil-src",
                "source": {"repo": "file:///etc/passwd", "commit": "a" * 40, "lockfile": ""},
                "runtime": {"local_uv": {"entrypoint": ["python", "-m", "worker"], "sandbox": "none"}},
            }
        ).encode("utf-8"),
    )
    rf_evil = RunFile(
        agent=AgentSpec(
            name="evil",
            backend="workflow",
            model="workflow:ignored",
            prompt="hi",
            settings={"code_pkg": " code+pkg://acme/demo/dev/evil-src"},
        ),
        settings=RunSettings(org="acme", domain="demo", env="dev", actor="alice"),
    )
    with pytest.raises(ProvuiError, match="source.repo scheme"):
        _assert_run_file_confined(cat, rf_evil)
    rf_missing = RunFile(
        agent=AgentSpec(name="missing", backend="workflow", model="code+pkg://acme/demo/dev/not-yet", prompt="hi"),
        settings=RunSettings(org="acme", domain="demo", env="dev", actor="alice"),
    )
    _assert_run_file_confined(cat, rf_missing)

    # 7. Runner validation (including non-workflow bypass & model:// credential leak prevention),
    #    policy rejection, broker denial, snapshot failure, timeout, dry-run, and WorkflowBackend guards.
    for bad_spec, extra_kw, match in (
        (
            AgentSpec(
                name="bad1",
                backend="workflow",
                model="code+pkg://acme/demo/dev/echo-worker",
                prompt="hi",
                settings={"code_pkg": "code+pkg://acme/demo/dev/other"},
            ),
            {},
            "conflicts with agent.model",
        ),
        (
            AgentSpec(
                name="bad2",
                backend="workflow",
                model="code+pkg://acme/demo/dev/echo-worker",
                prompt="hi",
                settings={"workflow": "legacy"},
            ),
            {},
            "cannot override a code\\+pkg:// URI",
        ),
        (
            AgentSpec(
                name="bad3",
                backend="workflow",
                model="workflow:ok",
                prompt="hi",
                settings={"code_pkg": "data://not-code-pkg"},
            ),
            {},
            "must start with code\\+pkg://",
        ),
        (
            AgentSpec(
                name="bad-non-wf-backend",
                backend="litellm",
                model="openai/gpt-4o",
                prompt="hi",
                settings={"code_pkg": "code+pkg://acme/demo/dev/echo-worker"},
            ),
            {},
            "code-package-capable backend",
        ),
        (
            AgentSpec(
                name="bad-model-uri",
                backend="workflow",
                model="model://acme/demo/dev/openai/secret",
                prompt="hi",
                settings={"code_pkg": "code+pkg://acme/demo/dev/echo-worker"},
            ),
            {},
            "cannot be combined with a cataloged model:// URI",
        ),
        (
            AgentSpec(
                name="bad-empty-code-pkg",
                backend="workflow",
                model="workflow:ok",
                prompt="hi",
                settings={"code_pkg": "  "},
            ),
            {},
            "non-empty code\\+pkg:// URI",
        ),
        (
            AgentSpec(
                name="bad-sandbox-val",
                backend="workflow",
                model="code+pkg://acme/demo/dev/echo-worker",
                prompt="hi",
                settings={"sandbox": "single_container"},
            ),
            {},
            "unsupported sandbox",
        ),
        (
            AgentSpec(
                name="bad-sandbox-type",
                backend="workflow",
                model="code+pkg://acme/demo/dev/echo-worker",
                prompt="hi",
                settings={"sandbox": 123},
            ),
            {},
            "settings\\['sandbox'\\] must be a string",
        ),
        (
            AgentSpec(
                name="bad-runtime-conflict",
                backend="workflow",
                model="code+pkg://acme/demo/dev/echo-worker",
                prompt="hi",
            ),
            {"runtime": "bwrap"},
            "conflicts with resolved code runtime",
        ),
        (
            AgentSpec(
                name="bad-runtime-policy",
                backend="workflow",
                model="workflow:ok",
                prompt="hi",
            ),
            {"runtime": "none", "profile": ProfilePolicy(allowed_runtimes=frozenset({"bwrap"}))},
            "forbids runtime",
        ),
    ):
        with pytest.raises(RunSettingError, match=match):
            asyncio.run(
                run_agent(
                    bad_spec,
                    catalog=cat,
                    org="acme",
                    domain="demo",
                    env="dev",
                    actor="alice",
                    mode="lenient",
                    runs_root=tmp_path / "runs",
                    backend=WorkflowBackend(),
                    **extra_kw,
                )
            )

    # Corrupt YAML in --code-dir/code.yaml raises RunSettingError cleanly.
    bad_yaml_dir = tmp_path / "bad_yaml_dir"
    bad_yaml_dir.mkdir()
    (bad_yaml_dir / "code.yaml").write_text(": [unclosed", encoding="utf-8")
    with pytest.raises(RunSettingError, match="invalid code.yaml"):
        asyncio.run(
            run_agent(
                AgentSpec(name="bad-yaml", backend="workflow", model="workflow:x", prompt="hi"),
                catalog=cat,
                org="acme",
                domain="demo",
                env="dev",
                actor="alice",
                mode="lenient",
                runs_root=tmp_path / "runs",
                backend=WorkflowBackend(),
                code_dir=bad_yaml_dir,
            )
        )

    # Single-file code source (not a folder) is rejected cleanly.
    fs.pipe_file("code+pkg://acme/demo/dev/file-src/single.py", b"print(1)\n")
    file_commit = str(fs.commit("code+pkg://acme/demo/dev/file-src", "single file")).split("?at=commit:", 1)[1]
    write_code_pkg(
        cat,
        "code+pkg://acme/demo/dev/file-src",
        CodeManifest(
            kind="workflow",
            name="file-src",
            source=CodeSource(
                repo="code+pkg://acme/demo/dev/file-src", commit=file_commit, subdir="single.py", lockfile=""
            ),
            local_uv=LocalUvRuntime(entrypoint=("python",), sandbox="none"),
        ),
    )
    with pytest.raises(RunSettingError, match="must be a folder"):
        asyncio.run(
            run_agent(
                AgentSpec(name="file-src", backend="workflow", model="code+pkg://acme/demo/dev/file-src", prompt="hi"),
                catalog=cat,
                org="acme",
                domain="demo",
                env="dev",
                actor="alice",
                mode="lenient",
                runs_root=tmp_path / "runs",
                backend=WorkflowBackend(),
            )
        )

    # Strict mode forbids overriding sandbox; bool/non-positive timeout rejected; timeout -> status='failed'.
    from provrun.code_pkg import resolve_local_sandbox

    assert (
        resolve_local_sandbox(
            CodeManifest(
                kind="workflow",
                name="ct-only-sb",
                source=CodeSource(repo="code+pkg://acme/demo/dev/x", commit="a" * 40, lockfile=""),
                container=ContainerRuntime(image="ghcr.io/acme/img@sha256:" + "0" * 64, entrypoint=("python",)),
            ),
            {},
            mode="strict",
        )
        is None
    )

    with pytest.raises(RunSettingError, match="strict mode forbids overriding"):
        resolve_local_sandbox(
            CodeManifest(
                kind="workflow",
                name="sb-strict",
                source=CodeSource(repo="code+pkg://acme/demo/dev/x", commit="a" * 40, lockfile=""),
                local_uv=LocalUvRuntime(entrypoint=("python",), sandbox="bwrap"),
            ),
            {"sandbox": "none"},
            mode="strict",
        )
    slow_uniso = _write_simple_worker_pkg(tmp_path / "slow_uniso", body="import time\ntime.sleep(30)\n", sandbox="none")
    for bad_timeout in (True, 0, -1, float("inf")):
        res_bt = asyncio.run(
            run_agent(
                AgentSpec(
                    name="bad-timeout",
                    backend="workflow",
                    model="workflow:x",
                    prompt="hi",
                    limits={"timeout": bad_timeout},
                ),
                catalog=cat,
                org="acme",
                domain="demo",
                env="dev",
                actor="alice",
                mode="lenient",
                runs_root=tmp_path / "runs",
                backend=WorkflowBackend(),
                code_dir=slow_uniso,
            )
        )
        assert res_bt.status == "failed"

    res_to = asyncio.run(
        run_agent(
            AgentSpec(name="to-run", backend="workflow", model="workflow:x", prompt="hi", limits={"timeout": 0.25}),
            catalog=cat,
            org="acme",
            domain="demo",
            env="dev",
            actor="alice",
            mode="lenient",
            runs_root=tmp_path / "runs",
            backend=WorkflowBackend(),
            code_dir=slow_uniso,
        )
    )
    assert res_to.status == "failed" and "timed out" in str(res_to.error)

    # provr run --dry-run enforces strict-mode sandbox rules on code+pkg:// and succeeds
    # for strict-compliant packages even with model scheme configured.
    cfg_with_model = yaml.safe_load(cfg_path.read_text(encoding="utf-8"))
    cfg_with_model["schemes"]["model"] = {
        "parts": ["org", "domain", "env", "provider", "name"],
        "rest": "path",
        "target": "local:///models/{org}/{domain}/{env}/{provider}/{name}/{path}",
    }
    cfg_model_path = tmp_path / "provcat_model.yaml"
    cfg_model_path.write_text(yaml.safe_dump(cfg_with_model, sort_keys=False), encoding="utf-8")
    strict_none_yaml = tmp_path / "strict_dry_none.yaml"
    strict_none_yaml.write_text(
        yaml.safe_dump(
            {
                "experiment": "experiment://acme/demo/dev/default/default",
                "agent": {
                    "name": "strict-dry-none",
                    "backend": "workflow",
                    "model": "code+pkg://acme/demo/dev/echo-worker",
                    "prompt": "hi",
                },
                "run": {"org": "acme", "domain": "demo", "env": "staging", "actor": "alice"},
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    # echo-worker declares sandbox="none", which strict mode rejects during --dry-run.
    assert (
        provr_main(
            [
                "run",
                str(strict_none_yaml),
                "--config",
                str(cfg_model_path),
                "--dry-run",
            ]
        )
        == 1
    )
    write_code_pkg(
        cat,
        "code+pkg://acme/demo/dev/strict-worker",
        CodeManifest(
            kind="workflow",
            name="strict-worker",
            source=CodeSource(repo="code+pkg://acme/demo/dev/echo-worker", commit="a" * 40, lockfile=""),
            container=ContainerRuntime(image="ghcr.io/acme/strict@sha256:" + "a" * 64, entrypoint=("python",)),
        ),
    )
    strict_run_yaml = tmp_path / "strict_dry.yaml"
    strict_run_yaml.write_text(
        yaml.safe_dump(
            {
                "experiment": "experiment://acme/demo/dev/default/default",
                "agent": {
                    "name": "strict-dry",
                    "backend": "workflow",
                    "model": "code+pkg://acme/demo/dev/strict-worker",
                    "prompt": "hi",
                },
                "run": {"org": "acme", "domain": "demo", "env": "staging", "actor": "alice"},
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    assert (
        provr_main(
            [
                "run",
                str(strict_run_yaml),
                "--config",
                str(cfg_model_path),
                "--dry-run",
            ]
        )
        == 0
    )
    # --dry-run + --code-dir in strict mode fails cleanly.
    assert (
        provr_main(
            [
                "run",
                str(strict_run_yaml),
                "--config",
                str(cfg_model_path),
                "--dry-run",
                "--code-dir",
                str(pkg_dir),
            ]
        )
        == 1
    )

    # ProfilePolicy rejecting dirty code, disallowed runtime on code+pkg://, and disallowed runtime on code_dir.
    with pytest.raises(RunSettingError, match="dirty local code"):
        asyncio.run(
            run_agent(
                AgentSpec(name="p-dirty", backend="workflow", model="workflow:x", prompt="hi"),
                catalog=cat,
                org="acme",
                domain="demo",
                env="dev",
                actor="alice",
                mode="lenient",
                runs_root=tmp_path / "runs",
                backend=WorkflowBackend(),
                profile=ProfilePolicy(allow_dirty_code=False),
                code_dir=pkg_dir,
            )
        )
    with pytest.raises(RunSettingError, match="forbids runtime"):
        asyncio.run(
            run_agent(
                AgentSpec(
                    name="p-rt-pkg", backend="workflow", model="code+pkg://acme/demo/dev/echo-worker", prompt="hi"
                ),
                catalog=cat,
                org="acme",
                domain="demo",
                env="dev",
                actor="alice",
                mode="lenient",
                runs_root=tmp_path / "runs",
                backend=WorkflowBackend(),
                profile=ProfilePolicy(allowed_runtimes=frozenset({"single_container"})),
            )
        )
    with pytest.raises(RunSettingError, match="forbids runtime"):
        asyncio.run(
            run_agent(
                AgentSpec(name="p-rt-dir", backend="workflow", model="workflow:x", prompt="hi"),
                catalog=cat,
                org="acme",
                domain="demo",
                env="dev",
                actor="alice",
                mode="lenient",
                runs_root=tmp_path / "runs",
                backend=WorkflowBackend(),
                profile=ProfilePolicy(allow_dirty_code=True, allowed_runtimes=frozenset({"single_container"})),
                code_dir=pkg_dir,
            )
        )

    # Broker denying code_pkg and broker denying code_source.
    deny_pkg = asyncio.run(
        run_agent(
            AgentSpec(name="deny-pkg", backend="workflow", model="code+pkg://acme/demo/dev/echo-worker", prompt="hi"),
            catalog=cat,
            org="acme",
            domain="demo",
            env="dev",
            actor="alice",
            mode="lenient",
            runs_root=tmp_path / "runs",
            broker=ResourceBroker(["experiment://acme/demo/dev/default/default"], physical_schemes=cat.stores.keys()),
            backend=WorkflowBackend(),
        )
    )
    assert deny_pkg.status == "failed"

    deny_src = asyncio.run(
        run_agent(
            AgentSpec(name="deny-src", backend="workflow", model="code+pkg://acme/demo/dev/echo-worker", prompt="hi"),
            catalog=cat,
            org="acme",
            domain="demo",
            env="dev",
            actor="alice",
            mode="lenient",
            runs_root=tmp_path / "runs",
            broker=ResourceBroker(
                [
                    "experiment://acme/demo/dev/default/default",
                    "code+pkg://acme/demo/dev/echo-worker",
                ],
                physical_schemes=cat.stores.keys(),
            ),
            backend=WorkflowBackend(),
        )
    )
    assert deny_src.status == "failed"

    # Unresolvable source commit inside code.yaml raises RunSettingError during snapshot.
    write_code_pkg(
        cat,
        "code+pkg://acme/demo/dev/bad-snap",
        CodeManifest(
            kind="workflow",
            name="bad-snap",
            source=CodeSource(repo="code+pkg://acme/demo/dev/bad-snap", commit="0" * 64, subdir="missing", lockfile=""),
            local_uv=LocalUvRuntime(entrypoint=("python", "-m", "worker"), sandbox="none"),
        ),
    )
    with pytest.raises(RunSettingError, match="cannot snapshot code source"):
        asyncio.run(
            run_agent(
                AgentSpec(name="bad-snap", backend="workflow", model="code+pkg://acme/demo/dev/bad-snap", prompt="hi"),
                catalog=cat,
                org="acme",
                domain="demo",
                env="dev",
                actor="alice",
                mode="lenient",
                runs_root=tmp_path / "runs",
                backend=WorkflowBackend(),
            )
        )

    # WorkflowBackend direct guards: container-only manifest (no local_uv) and missing code_dir.
    container_only = CodeManifest(
        kind="workflow",
        name="ct-only",
        source=CodeSource(repo="code+pkg://acme/demo/dev/ct-only", commit="a" * 40, lockfile=""),
        container=ContainerRuntime(image="ghcr.io/acme/img@sha256:" + "0" * 64, entrypoint=("python",)),
    )
    with_local = CodeManifest(
        kind="workflow",
        name="no-dir",
        source=CodeSource(repo="code+pkg://acme/demo/dev/no-dir", commit="a" * 40, lockfile=""),
        local_uv=LocalUvRuntime(entrypoint=("python", "-m", "worker"), sandbox="none"),
    )
    wf_ctx = RunContext.open(
        org="acme",
        domain="demo",
        env="dev",
        actor="alice",
        broker=ResourceBroker([], physical_schemes=cat.stores.keys()),
        resolver=ProvcatResolver(cat),
        runs_root=tmp_path / "runs",
        mode="lenient",
    )
    try:
        wb = WorkflowBackend()
        with pytest.raises(RunSettingError, match="no runtime.local_uv"):
            asyncio.run(
                wb.execute(
                    wf_ctx,
                    AgentSpec(name="a", backend="workflow", model="code+pkg://acme/demo/dev/ct-only", prompt="hi"),
                    RunSpec(
                        run_id=wf_ctx.run_id,
                        inputs=(),
                        input_dir=wf_ctx.folder / "input",
                        output_dir=wf_ctx.folder / "output",
                        scratch_dir=wf_ctx.folder / "scratch",
                        code_manifest=container_only,
                        code_dir=pkg_dir,
                        runtime="bwrap",
                    ),
                )
            )
        with pytest.raises(RunSettingError, match="no resolved code directory"):
            asyncio.run(
                wb.execute(
                    wf_ctx,
                    AgentSpec(name="a", backend="workflow", model="code+pkg://acme/demo/dev/no-dir", prompt="hi"),
                    RunSpec(
                        run_id=wf_ctx.run_id,
                        inputs=(),
                        input_dir=wf_ctx.folder / "input",
                        output_dir=wf_ctx.folder / "output",
                        scratch_dir=wf_ctx.folder / "scratch",
                        code_manifest=with_local,
                        code_dir=None,
                    ),
                )
            )
        for bad_t in (True, 0.0):
            with pytest.raises(RunSettingError, match="timeout"):
                asyncio.run(
                    wb.execute(
                        wf_ctx,
                        AgentSpec(
                            name="a",
                            backend="workflow",
                            model="code+pkg://acme/demo/dev/no-dir",
                            prompt="hi",
                            limits={"timeout": bad_t},
                        ),
                        RunSpec(
                            run_id=wf_ctx.run_id,
                            inputs=(),
                            input_dir=wf_ctx.folder / "input",
                            output_dir=wf_ctx.folder / "output",
                            scratch_dir=wf_ctx.folder / "scratch",
                            code_manifest=with_local,
                            code_dir=pkg_dir,
                        ),
                    )
                )
    finally:
        wf_ctx.finish("completed")

    # 8. provui jobs_api dry-run preflight with settings['code_pkg'] and settings['sandbox'].
    from fastapi.testclient import TestClient
    from provui.app import AppConfig, _build_app_from_config
    from provui.auth import hash_password

    users_file = tmp_path / "users.yaml"
    users_file.write_text(
        yaml.safe_dump(
            {
                "users": [
                    {
                        "id": "alice",
                        "actor": "alice@acme.example",
                        "org": "acme",
                        "display_name": "Alice",
                        "roles": ["systems"],
                        "password_hash": hash_password("test-pass-123"),
                    },
                    {
                        "id": "bob",
                        "actor": "bob@acme.example",
                        "org": "acme",
                        "display_name": "Bob",
                        "roles": ["researcher"],
                        "password_hash": hash_password("bob-pass-123"),
                    },
                ]
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    users_file.chmod(0o600)
    prof_pin, _ = write_profile(
        cat,
        "profile://acme/demo/dev/wf-prof",
        {
            "execution": {
                "allowed_backends": ["workflow"],
                "allowed_code_uris": ["code+pkg://acme/demo/dev/echo-worker"],
                "allowed_runtimes": ["none", "bwrap"],
            }
        },
        message="dev wf profile",
    )
    ui_app = _build_app_from_config(
        AppConfig(
            catalog_config=str(cfg_path),
            catalog_writable=True,
            catalog_cache=tmp_path / "cache",
            evidence_db=tmp_path / "ev.db",
            executions_db=tmp_path / "ui_exec.db",
            runs_root=tmp_path / "ui_runs",
            users_file=users_file,
            session_secret="test-secret-0123456789abcdef",
        )
    )
    with TestClient(ui_app) as client:
        tok_resp = client.post("/auth/token", json={"username": "alice", "password": "test-pass-123"})
        assert tok_resp.status_code == 200, tok_resp.text
        auth_headers = {"Authorization": f"Bearer {tok_resp.json()['access_token']}"}
        dry_resp = client.post(
            "/api/v1/runs",
            headers=auth_headers,
            json={
                "dry_run": True,
                "profile_pin": prof_pin,
                "agent": {
                    "name": "ui-code-pkg",
                    "backend": "workflow",
                    "model": "workflow:ignored",
                    "prompt": "hi",
                    "settings": {
                        "code_pkg": "code+pkg://acme/demo/dev/echo-worker",
                        "sandbox": "bwrap",
                    },
                },
                "experiment": "experiment://acme/demo/dev/default/default",
                "run": {
                    "org": "acme",
                    "domain": "demo",
                    "env": "dev",
                    "actor": "alice",
                },
            },
        )
        assert dry_resp.status_code == 200, dry_resp.text
        assert dry_resp.json()["dry_run"] is True

        # Strict staging run without profile_pin, with sandbox='none', or with empty allowed_runtimes fails preflight.
        for bad_payload, exp_status in (
            (
                {
                    "dry_run": True,
                    "agent": {
                        "name": "s1",
                        "backend": "workflow",
                        "model": "code+pkg://acme/demo/dev/echo-worker",
                        "prompt": "hi",
                    },
                    "run": {"org": "acme", "domain": "demo", "env": "staging", "actor": "alice"},
                    "experiment": "experiment://acme/demo/dev/default/default",
                },
                400,
            ),
            (
                {
                    "dry_run": True,
                    "agent": {
                        "name": "s2",
                        "backend": "workflow",
                        "model": "code+pkg://acme/demo/dev/echo-worker",
                        "prompt": "hi",
                        "settings": {"sandbox": "bwrap"},
                    },
                    "run": {"org": "acme", "domain": "demo", "env": "staging", "actor": "alice"},
                    "experiment": "experiment://acme/demo/dev/default/default",
                },
                400,
            ),
        ):
            bad_r = client.post("/api/v1/runs", headers=auth_headers, json=bad_payload)
            assert bad_r.status_code == exp_status, bad_r.text

        # Strict staging run with bwrap code.yaml and no profile_pin / profile lacking bwrap fails preflight 400.
        write_code_pkg(
            cat,
            "code+pkg://acme/demo/dev/bwrap-worker",
            CodeManifest(
                kind="workflow",
                name="bwrap-worker",
                source=CodeSource(
                    repo="code+pkg://acme/demo/dev/echo-worker", commit=src_commit, subdir="source", lockfile=""
                ),
                local_uv=LocalUvRuntime(entrypoint=("python", "-m", "worker"), sandbox="bwrap"),
            ),
        )
        empty_rt_prof, _ = write_profile(
            cat,
            "profile://acme/demo/dev/empty-rt",
            {"execution": {"allowed_backends": ["workflow"]}},
            message="empty rt",
        )
        for p_pin in (None, empty_rt_prof):
            req_body: dict[str, Any] = {
                "dry_run": True,
                "agent": {
                    "name": "s-bw",
                    "backend": "workflow",
                    "model": "code+pkg://acme/demo/dev/bwrap-worker",
                    "prompt": "hi",
                },
                "run": {"org": "acme", "domain": "demo", "env": "staging", "actor": "alice"},
                "experiment": "experiment://acme/demo/dev/default/default",
            }
            if p_pin is not None:
                req_body["profile_pin"] = p_pin
            r_bw = client.post("/api/v1/runs", headers=auth_headers, json=req_body)
            assert r_bw.status_code == 400, r_bw.text

        # Cross-org source.repo inside code.yaml is denied by PermissionBroker in jobs_api preflight (403).
        from provrun.access import Grant
        from provui.broker import AllowAllBroker

        class _DenyOtherOrgBroker(AllowAllBroker):
            def decide_action(self, request: Any) -> Grant:
                if "otherorg" in str(request.resource):
                    return Grant(
                        id="g-deny",
                        uri=str(request.resource),
                        mode=request.action,
                        decision="deny",
                        reason="cross-org denied",
                        expires_at=None,
                        policy="org_isolation",
                    )
                return super().decide_action(request)

        orig_broker = ui_app.state.broker
        ui_app.state.broker = _DenyOtherOrgBroker()
        try:
            write_code_pkg(
                cat,
                "code+pkg://acme/demo/dev/cross-org-src",
                CodeManifest(
                    kind="workflow",
                    name="cross-org-src",
                    source=CodeSource(repo="code+pkg://otherorg/secret/prod/pkg", commit="a" * 40, lockfile=""),
                    local_uv=LocalUvRuntime(entrypoint=("python", "-m", "worker"), sandbox="none"),
                ),
            )
            r_cross = client.post(
                "/api/v1/runs",
                headers=auth_headers,
                json={
                    "dry_run": True,
                    "agent": {
                        "name": "cross",
                        "backend": "workflow",
                        "model": "code+pkg://acme/demo/dev/cross-org-src",
                        "prompt": "hi",
                    },
                    "run": {"org": "acme", "domain": "demo", "env": "dev", "actor": "alice"},
                    "experiment": "experiment://acme/demo/dev/default/default",
                },
            )
            assert r_cross.status_code == 403, r_cross.text
        finally:
            ui_app.state.broker = orig_broker

        # Sweeps & sweep lint now accept authorized, confined code+pkg:// via settings['code_pkg'],
        # model, or transitive agent://, while enforcing PermissionBroker (403) on code+pkg:// and source URIs.
        from provrun.models import write_agent

        write_agent(
            cat,
            "agent://acme/demo/dev/code-ag",
            {
                "name": "code-ag",
                "backend": "workflow",
                "model": "code+pkg://acme/demo/dev/echo-worker",
            },
            message="seed agent pointing to code+pkg",
        )
        for ok_sweep_setup in (
            {
                "name": "s1",
                "backend": "workflow",
                "model": "workflow:ignored",
                "settings": {"code_pkg": "code+pkg://acme/demo/dev/echo-worker"},
            },
            {"name": "s2", "backend": "workflow", "model": "code+pkg://acme/demo/dev/echo-worker"},
            {"name": "s3", "backend": "workflow", "agent": "agent://acme/demo/dev/code-ag"},
        ):
            sweep_body = {
                "experiment": "experiment://acme/demo/dev/default/default",
                "run": {"org": "acme", "domain": "demo", "env": "dev", "actor": "alice"},
                "setups": [ok_sweep_setup],
                "questions": [{"id": "q1", "prompt": "hi"}],
            }
            r_lint = client.post(
                "/api/v1/evals/lint",
                headers=auth_headers,
                json={"sweep_yaml": yaml.safe_dump(sweep_body, sort_keys=False)},
            )
            assert r_lint.status_code == 200 and r_lint.json()["ok"] is True, r_lint.text
            r_sw = client.post("/api/v1/evals/sweeps", headers=auth_headers, json={"sweep": sweep_body})
            assert r_sw.status_code == 202, r_sw.text

        # Cross-org code+pkg:// source is still rejected with 403 on sweeps and sweep lint.
        cross_sweep = {
            "experiment": "experiment://acme/demo/dev/default/default",
            "run": {"org": "acme", "domain": "demo", "env": "dev", "actor": "alice"},
            "setups": [{"name": "cross", "backend": "workflow", "model": "code+pkg://acme/demo/dev/cross-org-src"}],
            "questions": [{"id": "q1", "prompt": "hi"}],
        }
        ui_app.state.broker = _DenyOtherOrgBroker()
        try:
            r_sw_denied = client.post("/api/v1/evals/sweeps", headers=auth_headers, json={"sweep": cross_sweep})
            assert r_sw_denied.status_code == 403, r_sw_denied.text
            r_lint_denied = client.post(
                "/api/v1/evals/lint",
                headers=auth_headers,
                json={"sweep_yaml": yaml.safe_dump(cross_sweep, sort_keys=False)},
            )
            assert r_lint_denied.status_code == 403, r_lint_denied.text
        finally:
            ui_app.state.broker = orig_broker

        # Defense-in-depth source confinement in jobs_api returns 403 if source URI fails _assert_uri_confined.
        import provui.jobs_api as _jobs_api

        orig_conf = _jobs_api._assert_uri_confined

        def _fail_src_conf(c: Any, u: str) -> None:
            if "/source" in u:
                raise ProvuiError("unrooted file:// source")
            orig_conf(c, u)

        _jobs_api._assert_uri_confined = _fail_src_conf
        try:
            r_unconf = client.post(
                "/api/v1/runs",
                headers=auth_headers,
                json={
                    "dry_run": True,
                    "agent": {
                        "name": "unconf-src",
                        "backend": "workflow",
                        "model": "code+pkg://acme/demo/dev/echo-worker",
                        "prompt": "hi",
                    },
                    "run": {"org": "acme", "domain": "demo", "env": "dev", "actor": "alice"},
                    "experiment": "experiment://acme/demo/dev/default/default",
                },
            )
            assert r_unconf.status_code == 403, r_unconf.text
        finally:
            _jobs_api._assert_uri_confined = orig_conf
