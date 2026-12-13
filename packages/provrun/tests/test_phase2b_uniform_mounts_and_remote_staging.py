"""Tests for Phase 2B: uniform sandbox mounts and credential-free remote staging."""

from __future__ import annotations

import asyncio
import hashlib
import http.client
import http.server
import json
import threading
from pathlib import Path

import pytest

from provcat import Catalog, NodeBlobCache, assert_distinct_inodes
from provcat.cache import tree_digest
from provrun import (
    InputCheckError,
    LocalBindStager,
    Outputter,
    ProvcatResolver,
    RemoteStagingTransport,
    RunContext,
    RunSettingError,
    Stager,
    StagingEntry,
    StagingFileRef,
    StagingManifest,
    StubBroker,
    WorkflowContext,
    build_bwrap_command,
    build_docker_run_command,
    build_sandbox_exec_command,
    build_staging_manifest,
    probe_bwrap,
    redact_presigned_url,
    run_sandboxed_worker,
)
from provrun.sandbox_uv import _build_unisolated_command
from provrun.spec import AgentSpec
from provrun.worker_protocol import WorkerRequest


def _make_ctx_and_snaps(tmp_path: Path):
    """Create a local catalog, snapshots for input/skill/pack, and an open RunContext."""
    data_root = tmp_path / "data"
    (data_root / "skill_pkg").mkdir(parents=True)
    (data_root / "pack_dir" / "notes").mkdir(parents=True)
    (data_root / "pack_dir" / "empty_sub").mkdir(parents=True)
    (data_root / "ws_src").mkdir(parents=True)

    (data_root / "doc.txt").write_text("annual report 2026", encoding="utf-8")
    (data_root / "skill_pkg" / "SKILL.md").write_text("# Skill\n", encoding="utf-8")
    (data_root / "pack_dir" / "notes" / "summary.md").write_text("packed context", encoding="utf-8")
    (data_root / "ws_src" / "README.md").write_text("workspace seed", encoding="utf-8")

    cache = NodeBlobCache(tmp_path / "node-cache")
    cat = Catalog(cache=cache)
    broker = StubBroker(["file://"], physical_schemes={"file"})
    resolver = ProvcatResolver(cat)
    ctx = RunContext.open(
        runs_root=tmp_path / "runs",
        org="acme",
        domain="finance",
        env="dev",
        actor="tester",
        broker=broker,
        resolver=resolver,
    )

    in_snap = resolver.snapshot(ctx, broker.request(ctx, f"file://{data_root / 'doc.txt'}", "mounted_snapshot"))
    sk_snap = resolver.snapshot(ctx, broker.request(ctx, f"file://{data_root / 'skill_pkg'}", "mounted_snapshot"))
    pk_snap = resolver.snapshot(ctx, broker.request(ctx, f"file://{data_root / 'pack_dir'}", "mounted_snapshot"))
    return data_root, cache, cat, broker, resolver, ctx, in_snap, sk_snap, pk_snap


def test_uniform_mounts_stager_and_workspace_symlink_isolation(tmp_path: Path) -> None:
    data_root, _, _, broker, resolver, ctx, in_snap, sk_snap, pk_snap = _make_ctx_and_snaps(tmp_path)
    stager = LocalBindStager()
    run = stager.stage(
        ctx,
        [("doc.txt", in_snap)],
        skills=[("analysis", sk_snap)],
        context_packs=[("finance_pack", pk_snap)],
        paged=True,
        workspace_source=data_root / "ws_src",
    )

    assert run.paged_dir == ctx.folder / "paged"
    assert run.paged_dir.is_dir()
    assert run.paged_dir.parent != run.input_dir  # sibling outside /input
    assert run.context_packs_dir == ctx.folder / "context_packs"
    assert len(run.context_packs) == 1
    assert run.context_packs[0].agent_path == "/context/packs/finance_pack"
    assert run.workspace_dir == ctx.folder / "workspace"
    assert (run.workspace_dir / "README.md").read_text(encoding="utf-8") == "workspace seed"

    # Distinct inodes enforced across staged inputs, skills, context packs, and workspace
    assert_distinct_inodes(in_snap.path, run.inputs[0].host_path)
    assert_distinct_inodes(sk_snap.path, run.skills[0].host_path)
    assert_distinct_inodes(pk_snap.path, run.context_packs[0].host_path)
    assert_distinct_inodes(data_root / "ws_src", run.workspace_dir)

    # Mount specs include all 7 uniform mountpoints with exact read-only / read-write flags
    mounts = stager.mount_specs(run)
    assert mounts == (
        (run.input_dir, "/input", True),
        (run.paged_dir, "/paged", True),
        (run.skills_dir, "/skills", True),
        (run.context_packs_dir, "/context/packs", True),
        (run.workspace_dir, "/workspace", False),
        (run.output_dir, "/output", False),
        (run.scratch_dir, "/scratch", False),
    )

    # Adding a file to sibling /paged does NOT change /input tree_digest
    before_input_digest = tree_digest(run.input_dir)
    (run.paged_dir / "chunk-001.txt").write_text("paged content", encoding="utf-8")
    assert tree_digest(run.input_dir) == before_input_digest

    # Symlinks are allowed inside /workspace while /output remains symlink-free via Outputter
    (run.workspace_dir / "bin_link").symlink_to(run.workspace_dir / "README.md")
    (run.output_dir / "answer.txt").write_text("clean answer", encoding="utf-8")
    artifacts = Outputter().collect(ctx, run)
    assert [a.path.name for a in artifacts] == ["answer.txt"]

    # verify_inputs passes before tampering, and fails if a context pack is tampered
    stager.verify_inputs(ctx, run)
    pack_file = run.context_packs[0].host_path / "notes" / "summary.md"
    run.context_packs_dir.chmod(0o755)
    run.context_packs[0].host_path.chmod(0o755)
    (run.context_packs[0].host_path / "notes").chmod(0o755)
    pack_file.chmod(0o644)
    pack_file.write_text("TAMPERED", encoding="utf-8")
    with pytest.raises(InputCheckError, match="context_pack:finance_pack"):
        stager.verify_inputs(ctx, run)

    # Guard rails: double-staging and bad workspace source raise ValueError
    with pytest.raises(ValueError, match="context packs have already been staged"):
        stager.stage_context_packs(ctx, run, [("other", pk_snap)])
    with pytest.raises(ValueError, match="workspace has already been staged"):
        stager.stage_workspace(ctx, run)
    assert stager.stage_context_packs(ctx, run, []) == []

    ctx2 = RunContext.open(
        runs_root=tmp_path / "runs",
        org="acme",
        domain="finance",
        env="dev",
        actor="tester",
        broker=broker,
        resolver=resolver,
    )
    run2 = stager.stage(ctx2, [("doc.txt", in_snap)])
    with pytest.raises(ValueError, match="plain directory"):
        stager.stage_workspace(ctx2, run2, source=data_root / "doc.txt")

    # Default Stager base methods delegate cleanly to LocalBindStager
    class _MinimalStager(Stager):
        def stage(self, c, items):
            return LocalBindStager().stage(c, items)

    minimal = _MinimalStager()
    minimal.stage_context_packs(ctx2, run2, [("pack", pk_snap)])
    minimal.prepare_paged_dir(ctx2, run2)
    ws_empty = minimal.stage_workspace(ctx2, run2, source=None)
    assert ws_empty.is_dir()

    # WorkflowContext exposes the new mount directories
    wf_ctx = WorkflowContext(ctx2, AgentSpec(name="wf", backend="workflow", model="none", prompt="hi"), run2)
    assert wf_ctx.paged_dir == run2.paged_dir
    assert wf_ctx.context_packs_dir == run2.context_packs_dir
    assert wf_ctx.workspace_dir == run2.workspace_dir


def test_command_builders_wire_uniform_mounts_and_guards(tmp_path: Path) -> None:
    code_dir = tmp_path / "code"
    input_dir = tmp_path / "input"
    output_dir = tmp_path / "output"
    scratch_dir = tmp_path / "scratch"
    events_dir = tmp_path / "events"
    skills_dir = tmp_path / "skills"
    paged_dir = tmp_path / "paged"
    packs_dir = tmp_path / "context_packs"
    workspace_dir = tmp_path / "workspace"
    for d in (
        code_dir,
        input_dir,
        output_dir,
        scratch_dir,
        events_dir,
        skills_dir,
        paged_dir,
        packs_dir,
        workspace_dir,
    ):
        d.mkdir()
    events_file = events_dir / "events.ndjson"
    events_file.write_text("", encoding="utf-8")

    # 1. bwrap command
    bwrap_cmd = build_bwrap_command(
        entrypoint=["python", "-m", "worker"],
        code_dir=code_dir,
        input_dir=input_dir,
        output_dir=output_dir,
        scratch_dir=scratch_dir,
        events_dir=events_dir,
        skills_dir=skills_dir,
        paged_dir=paged_dir,
        context_packs_dir=packs_dir,
        workspace_dir=workspace_dir,
    )
    joined = " ".join(bwrap_cmd)
    assert f"--ro-bind {paged_dir.resolve()} /paged" in joined
    assert f"--ro-bind {packs_dir.resolve()} /context/packs" in joined
    assert f"--bind {workspace_dir.resolve()} /workspace" in joined
    assert "--setenv PROVRUN_PAGED_DIR /paged" in joined
    assert "--setenv PROVRUN_CONTEXT_PACKS_DIR /context/packs" in joined
    assert "--setenv PROVRUN_WORKSPACE_DIR /workspace" in joined

    # 2. macOS sandbox-exec command
    sb_cmd, sb_env = build_sandbox_exec_command(
        entrypoint=["python", "-m", "worker"],
        code_dir=code_dir,
        input_dir=input_dir,
        output_dir=output_dir,
        scratch_dir=scratch_dir,
        events_dir=events_dir,
        skills_dir=skills_dir,
        paged_dir=paged_dir,
        context_packs_dir=packs_dir,
        workspace_dir=workspace_dir,
    )
    profile = sb_cmd[2]
    assert f'(subpath "{paged_dir.resolve()}")' in profile
    assert f'(subpath "{packs_dir.resolve()}")' in profile
    assert f'(subpath "{workspace_dir.resolve()}")' in profile
    # Only output, scratch, workspace appear in file-write* rules (not paged/context_packs)
    write_section = profile.split("(allow file-write*")[1]
    assert str(workspace_dir.resolve()) in write_section
    assert str(paged_dir.resolve()) not in write_section
    assert str(packs_dir.resolve()) not in write_section
    assert sb_env["PROVRUN_PAGED_DIR"] == str(paged_dir.resolve())
    assert sb_env["PROVRUN_CONTEXT_PACKS_DIR"] == str(packs_dir.resolve())
    assert sb_env["PROVRUN_WORKSPACE_DIR"] == str(workspace_dir.resolve())

    # Broad root guard rejects / as paged_dir
    with pytest.raises(RunSettingError, match="overly broad worker root"):
        build_sandbox_exec_command(
            entrypoint=["python", "-m", "worker"],
            code_dir=code_dir,
            input_dir=input_dir,
            output_dir=output_dir,
            scratch_dir=scratch_dir,
            events_dir=events_dir,
            paged_dir=Path("/"),
        )

    # 3. unisolated dev command
    _, uniso_env = _build_unisolated_command(
        entrypoint=["python", "-m", "worker"],
        code_dir=code_dir,
        input_dir=input_dir,
        output_dir=output_dir,
        scratch_dir=scratch_dir,
        events_dir=events_dir,
        skills_dir=skills_dir,
        paged_dir=paged_dir,
        context_packs_dir=packs_dir,
        workspace_dir=workspace_dir,
        venv_dir=None,
        extra_env=None,
        python_executable=None,
    )
    assert uniso_env["PROVRUN_PAGED_DIR"] == str(paged_dir.resolve())
    assert uniso_env["PROVRUN_CONTEXT_PACKS_DIR"] == str(packs_dir.resolve())
    assert uniso_env["PROVRUN_WORKSPACE_DIR"] == str(workspace_dir.resolve())

    # 4. Docker command
    digest_ref = "ghcr.io/example/worker@sha256:" + "a" * 64
    docker_cmd = build_docker_run_command(
        image=digest_ref,
        entrypoint=("python", "-m", "worker"),
        container_name="provrun-test-uniform",
        execution_id="exec-1",
        run_id="run-1",
        input_dir=input_dir,
        output_dir=output_dir,
        scratch_dir=scratch_dir,
        events_file=events_file,
        code_dir=code_dir,
        skills_dir=skills_dir,
        paged_dir=paged_dir,
        context_packs_dir=packs_dir,
        workspace_dir=workspace_dir,
    )
    assert f"{paged_dir.resolve()}:/paged:ro" in docker_cmd
    assert f"{packs_dir.resolve()}:/context/packs:ro" in docker_cmd
    assert f"{workspace_dir.resolve()}:/workspace:rw" in docker_cmd
    assert "PROVRUN_PAGED_DIR=/paged" in docker_cmd
    assert "PROVRUN_CONTEXT_PACKS_DIR=/context/packs" in docker_cmd
    assert "PROVRUN_WORKSPACE_DIR=/workspace" in docker_cmd


def test_live_bwrap_uniform_mounts_enforced(tmp_path: Path) -> None:
    if not probe_bwrap().ok:
        pytest.skip("bwrap not available on this host")

    data_root, _, _, _, _, ctx, in_snap, sk_snap, pk_snap = _make_ctx_and_snaps(tmp_path)
    stager = LocalBindStager()
    run = stager.stage(
        ctx,
        [("doc.txt", in_snap)],
        skills=[("analysis", sk_snap)],
        context_packs=[("finance_pack", pk_snap)],
        paged=True,
        workspace_source=data_root / "ws_src",
    )
    (run.paged_dir / "extra.txt").write_text("paged-value", encoding="utf-8")

    code_dir = tmp_path / "worker_code"
    code_dir.mkdir()
    (code_dir / "worker.py").write_text(
        "import json, os\n"
        "from pathlib import Path\n"
        "results = {}\n"
        "results['paged'] = Path('/paged/extra.txt').read_text(encoding='utf-8')\n"
        "results['pack'] = Path('/context/packs/finance_pack/notes/summary.md').read_text(encoding='utf-8')\n"
        "results['ws_seed'] = Path('/workspace/README.md').read_text(encoding='utf-8')\n"
        "Path('/workspace/sym').symlink_to('/workspace/README.md')\n"
        "results['ws_sym'] = Path('/workspace/sym').read_text(encoding='utf-8')\n"
        "for ro_path in ('/paged/x', '/context/packs/x', '/input/x'):\n"
        "    try:\n"
        "        Path(ro_path).write_text('no', encoding='utf-8')\n"
        "        results[ro_path] = 'writable'\n"
        "    except OSError:\n"
        "        results[ro_path] = 'readonly'\n"
        "Path('/output/response.json').write_text(json.dumps(results), encoding='utf-8')\n"
        "Path('/output/response.txt').write_text('ok', encoding='utf-8')\n",
        encoding="utf-8",
    )

    req = WorkerRequest(
        run_id=ctx.run_id,
        execution_id="exec-bwrap-uniform",
        prompt="check mounts",
    )
    res = asyncio.run(
        run_sandboxed_worker(
            ctx=ctx,
            run=run,
            code_dir=code_dir,
            entrypoint=("python", "/code/worker.py"),
            request=req,
            sandbox="bwrap",
        )
    )
    assert res.exit_code == 0
    assert res.runtime == "bwrap"
    payload = json.loads((run.output_dir / "response.json").read_text(encoding="utf-8"))
    assert payload == {
        "paged": "paged-value",
        "pack": "packed context",
        "ws_seed": "workspace seed",
        "ws_sym": "workspace seed",
        "/paged/x": "readonly",
        "/context/packs/x": "readonly",
        "/input/x": "readonly",
    }
    stager.verify_inputs(ctx, run)


def test_staging_manifest_serialization_redaction_and_validation() -> None:
    sha = hashlib.sha256(b"hello").hexdigest()
    ref = StagingFileRef(
        rel_path="",
        sha256=sha.upper(),
        size=5,
        presigned_url="https://user:secret@s3.example.com:443/bucket/obj?X-Amz-Signature=topsecret&Expires=123#frag",
    )
    assert ref.sha256 == sha
    assert redact_presigned_url(ref.presigned_url) == "https://s3.example.com:443/bucket/obj?redacted"
    assert redact_presigned_url("https://[::1]:8443/obj") == "https://[::1]:8443/obj"
    assert redact_presigned_url("https://user:secret@host:badport/obj?sig=secret") == "https://host/obj?redacted"
    assert redact_presigned_url("https://[invalid-ipv6/obj?sig=secret") == "<invalid-url>"

    entry = StagingEntry(
        name="doc.txt",
        role="input",
        uri="data://acme/finance/doc.txt",
        pinned_uri="s3://bucket/doc.txt?at=version:v1",
        kind="file",
        digest=sha,
        files=(ref,),
    )
    manifest = StagingManifest(run_id="run-123", entries=(entry,))

    wire = manifest.to_dict()
    assert "topsecret" in wire["entries"][0]["files"][0]["presigned_url"]
    redacted = manifest.redacted_dict()
    assert "topsecret" not in json.dumps(redacted)
    assert "secret" not in json.dumps(redacted)

    parsed = StagingManifest.from_dict(wire)
    assert parsed == manifest

    # Validation failures
    with pytest.raises(ValueError, match="SHA-256"):
        StagingFileRef(rel_path="", sha256=123, size=1, presigned_url="https://x/y")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="64-character"):
        StagingFileRef(rel_path="", sha256="abc", size=1, presigned_url="https://x/y")
    with pytest.raises(ValueError, match="rel_path must be a string"):
        StagingFileRef(rel_path=123, sha256=sha, size=1, presigned_url="https://x/y")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="relative POSIX path"):
        StagingFileRef(rel_path="/abs.txt", sha256=sha, size=1, presigned_url="https://x/y")
    with pytest.raises(ValueError, match="unsafe segment"):
        StagingFileRef(rel_path="a/../b", sha256=sha, size=1, presigned_url="https://x/y")
    with pytest.raises(ValueError, match="non-negative integer"):
        StagingFileRef(rel_path="", sha256=sha, size=True, presigned_url="https://x/y")
    with pytest.raises(ValueError, match="presigned_url"):
        StagingFileRef(rel_path="", sha256=sha, size=1, presigned_url="   ")
    with pytest.raises(ValueError, match="invalid presigned_url"):
        StagingFileRef(rel_path="", sha256=sha, size=1, presigned_url="https://host:badport/obj?sig=secret")
    with pytest.raises(ValueError, match="missing scheme"):
        StagingFileRef(rel_path="", sha256=sha, size=1, presigned_url="/relative/only")
    with pytest.raises(ValueError, match="whitespace or control characters"):
        StagingFileRef(rel_path="", sha256=sha, size=1, presigned_url="https://host/obj?sig=secret bad")
    with pytest.raises(ValueError, match="mapping"):
        StagingFileRef.from_dict("bad")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="mapping"):
        StagingEntry.from_dict("bad")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="files must be a list"):
        StagingEntry.from_dict({"files": "nope"})
    with pytest.raises(ValueError, match="empty_dirs must be a list"):
        StagingEntry.from_dict({"files": [], "empty_dirs": "nope"})
    with pytest.raises(ValueError, match="role must be"):
        StagingEntry(name="a", role="bad", uri="u", pinned_uri="p", kind="file", digest=sha, files=(ref,))
    with pytest.raises(ValueError, match="reserved"):
        StagingEntry(name="_request.json", role="input", uri="u", pinned_uri="p", kind="file", digest=sha, files=(ref,))
    with pytest.raises(ValueError, match="safe single path segment"):
        StagingEntry(name="a/b", role="input", uri="u", pinned_uri="p", kind="file", digest=sha, files=(ref,))
    with pytest.raises(ValueError, match="uri must be"):
        StagingEntry(name="a", role="input", uri="", pinned_uri="p", kind="file", digest=sha, files=(ref,))
    with pytest.raises(ValueError, match="pinned_uri must be"):
        StagingEntry(name="a", role="input", uri="u", pinned_uri="", kind="file", digest=sha, files=(ref,))
    with pytest.raises(ValueError, match="kind must be"):
        StagingEntry(name="a", role="input", uri="u", pinned_uri="p", kind="link", digest=sha, files=(ref,))
    with pytest.raises(ValueError, match="exactly one file"):
        StagingEntry(name="a", role="input", uri="u", pinned_uri="p", kind="file", digest=sha, files=())
    with pytest.raises(ValueError, match="empty_dirs"):
        StagingEntry(
            name="a", role="input", uri="u", pinned_uri="p", kind="file", digest=sha, files=(ref,), empty_dirs=("d",)
        )
    with pytest.raises(ValueError, match="non-empty rel_path"):
        StagingEntry(name="a", role="input", uri="u", pinned_uri="p", kind="folder", digest=sha, files=(ref,))
    f1 = StagingFileRef(rel_path="a.txt", sha256=sha, size=5, presigned_url="https://x/a")
    f1_case = StagingFileRef(rel_path="A.txt", sha256=sha, size=5, presigned_url="https://x/A")
    with pytest.raises(ValueError, match="duplicate rel_path"):
        StagingEntry(name="a", role="input", uri="u", pinned_uri="p", kind="folder", digest=sha, files=(f1, f1))
    with pytest.raises(ValueError, match="colliding paths"):
        StagingEntry(name="a", role="input", uri="u", pinned_uri="p", kind="folder", digest=sha, files=(f1, f1_case))

    with pytest.raises(ValueError, match="mapping"):
        StagingManifest.from_dict("bad")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="entries must be a list"):
        StagingManifest.from_dict({"entries": "nope"})
    with pytest.raises(ValueError, match="unsupported staging manifest version"):
        StagingManifest(run_id="r", entries=(), version=99)
    with pytest.raises(ValueError, match="run_id"):
        StagingManifest(run_id="", entries=())
    with pytest.raises(ValueError, match="duplicate input name"):
        StagingManifest(run_id="r", entries=(entry, entry))
    entry_upper = StagingEntry(
        name="DOC.TXT", role="input", uri="u", pinned_uri="p", kind="file", digest=sha, files=(ref,)
    )
    with pytest.raises(ValueError, match="collide under case"):
        StagingManifest(run_id="r", entries=(entry, entry_upper))


def test_build_manifest_and_remote_staging_end_to_end_http_and_s3(tmp_path: Path) -> None:
    # Build local files & folders on the "control plane"
    cp_root = tmp_path / "control_plane"
    (cp_root / "skill" / "sub").mkdir(parents=True)
    (cp_root / "skill" / "empty").mkdir()
    (cp_root / "doc.txt").write_bytes(b"quarterly earnings report")
    (cp_root / "skill" / "SKILL.md").write_bytes(b"# Verify numbers\n")
    (cp_root / "skill" / "sub" / "rule.txt").write_bytes(b"round to 2 decimals")
    (cp_root / "pack.json").write_bytes(b'{"facts": [1, 2, 3]}')

    cp_cat = Catalog(cache=NodeBlobCache(tmp_path / "cp-cache"))
    blobs_by_sha: dict[str, bytes] = {
        hashlib.sha256(b).hexdigest(): b
        for b in (
            b"quarterly earnings report",
            b"# Verify numbers\n",
            b"round to 2 decimals",
            b'{"facts": [1, 2, 3]}',
        )
    }

    # Start a real loopback HTTP server simulating presigned read URLs
    hits: list[str] = []

    class _Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            path = self.path.split("?", 1)[0]
            if path == "/redirect-evil":
                self.send_response(302)
                self.send_header("Location", "http://example.invalid/steal")
                self.end_headers()
                return
            if path.startswith("/redirect-ok/"):
                target_sha = path.removeprefix("/redirect-ok/")
                self.send_response(302)
                self.send_header("Location", f"http://127.0.0.1:{self.server.server_address[1]}/{target_sha}")
                self.end_headers()
                return
            if path == "/too-big":
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b"x" * 2048)
                return
            sha = path.lstrip("/")
            if sha in blobs_by_sha:
                hits.append(sha)
                body = blobs_by_sha[sha]
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return
            self.send_response(404)
            self.end_headers()

        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            pass

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        manifest = build_staging_manifest(
            cp_cat,
            "run-remote-1",
            inputs=[("doc.txt", f"file://{cp_root / 'doc.txt'}")],
            skills=[("verify", f"file://{cp_root / 'skill'}")],
            context_packs=[("facts.json", f"file://{cp_root / 'pack.json'}")],
            url_issuer=lambda _u, _rel, sha: f"http://127.0.0.1:{port}/{sha}?sig=shortlived",
        )

        # Worker node has NO catalog credentials—only its NodeBlobCache + RemoteStagingTransport
        worker_cache = NodeBlobCache(tmp_path / "worker-cache")
        transport = RemoteStagingTransport(worker_cache, allow_http_loopback=True, max_blob_bytes=1024)
        grouped = transport.materialize_manifest(manifest)
        assert len(hits) == 4  # 4 distinct blobs downloaded once
        assert set(grouped) == {"input", "skill", "context_pack"}

        # Materialized snapshots stage cleanly into LocalBindStager and verify
        run_ctx = RunContext.open(
            runs_root=tmp_path / "worker-runs",
            org="acme",
            domain="finance",
            env="dev",
            actor="worker",
            broker=StubBroker(["file://"], physical_schemes={"file"}),
            resolver=ProvcatResolver(Catalog(cache=worker_cache)),
        )
        stager = LocalBindStager()
        run = stager.stage(
            run_ctx,
            grouped["input"],
            skills=grouped["skill"],
            context_packs=grouped["context_pack"],
            paged=True,
        )
        assert (run.input_dir / "doc.txt").read_bytes() == b"quarterly earnings report"
        assert (run.skills_dir / "verify" / "empty").is_dir()
        assert (run.context_packs_dir / "facts.json").read_bytes() == b'{"facts": [1, 2, 3]}'
        stager.verify_inputs(run_ctx, run)

        # Second materialization hits NodeBlobCache with ZERO HTTP downloads!
        hits.clear()
        grouped_2 = transport.materialize_manifest(manifest)
        assert hits == []
        assert grouped_2["input"][0][1].digest == grouped["input"][0][1].digest

        # Security checks:
        # (a) Non-loopback HTTP rejected; loopback HTTP rejected when allow_http_loopback=False
        strict_transport = RemoteStagingTransport(worker_cache, allow_http_loopback=False)
        with pytest.raises(InputCheckError, match="HTTPS required"):
            strict_transport._validate_download_url(f"http://127.0.0.1:{port}/abc?sig=secret")
        with pytest.raises(InputCheckError, match="missing hostname"):
            strict_transport._validate_download_url("file:///etc/passwd")
        with pytest.raises(InputCheckError, match="whitespace or control characters") as exc_ws:
            strict_transport._validate_download_url("https://s3.example.com/obj?sig=secret bad")
        assert "secret" not in str(exc_ws.value)
        assert strict_transport._validate_download_url("https://s3.example.com/obj?sig=1").startswith("https://")

        # HTTPException (such as RemoteDisconnected) is caught and sanitized with __cause__ is None
        import urllib.request

        orig_build_opener = urllib.request.build_opener

        class _BrokenOpener:
            def open(self, *_a, **_kw):
                raise http.client.RemoteDisconnected("closed")

        urllib.request.build_opener = lambda *_a, **_kw: _BrokenOpener()
        try:
            with pytest.raises(InputCheckError, match="RemoteDisconnected") as exc_http:
                transport._default_fetch(f"http://127.0.0.1:{port}/any?sig=topsecret")
            assert exc_http.value.__cause__ is None
            assert "topsecret" not in str(exc_http.value)
        finally:
            urllib.request.build_opener = orig_build_opener

        # (b) Valid loopback redirect succeeds; redirect to disallowed http:// host is blocked
        ok_bytes = b"redirected-ok"
        ok_sha = hashlib.sha256(ok_bytes).hexdigest()
        blobs_by_sha[ok_sha] = ok_bytes
        ok_path = transport.fetch_blob(
            StagingFileRef(
                rel_path="",
                sha256=ok_sha,
                size=len(ok_bytes),
                presigned_url=f"http://127.0.0.1:{port}/redirect-ok/{ok_sha}?sig=ok",
            )
        )
        assert ok_path.read_bytes() == ok_bytes

        bad_sha = hashlib.sha256(b"redirect-test").hexdigest()
        with pytest.raises(InputCheckError, match="HTTPS required"):
            transport.fetch_blob(
                StagingFileRef(
                    rel_path="",
                    sha256=bad_sha,
                    size=13,
                    presigned_url=f"http://127.0.0.1:{port}/redirect-evil?sig=secret",
                )
            )
        assert worker_cache.get_blob(bad_sha) is None

        # (c) Exceeding max_blob_bytes during download or by declared size fails before caching
        with pytest.raises(InputCheckError, match="declared size"):
            transport.fetch_blob(
                StagingFileRef(
                    rel_path="",
                    sha256=bad_sha,
                    size=4096,
                    presigned_url=f"http://127.0.0.1:{port}/too-big",
                )
            )
        with pytest.raises(InputCheckError, match="exceeds max_blob_bytes"):
            transport.fetch_blob(
                StagingFileRef(
                    rel_path="",
                    sha256=bad_sha,
                    size=500,
                    presigned_url=f"http://127.0.0.1:{port}/too-big",
                )
            )
        # (d) 404 and connection errors raise InputCheckError with redacted URL and NO raw __cause__
        with pytest.raises(InputCheckError, match="HTTP 404") as exc_404:
            transport.fetch_blob(
                StagingFileRef(
                    rel_path="",
                    sha256=bad_sha,
                    size=5,
                    presigned_url=f"http://127.0.0.1:{port}/missing-blob?sig=topsecret",
                )
            )
        assert exc_404.value.__cause__ is None
        assert "topsecret" not in str(exc_404.value)

        with pytest.raises(InputCheckError, match="failed to fetch") as exc_conn:
            transport.fetch_blob(
                StagingFileRef(
                    rel_path="",
                    sha256=bad_sha,
                    size=5,
                    presigned_url="http://127.0.0.1:1/unreachable?sig=topsecret",
                )
            )
        assert exc_conn.value.__cause__ is None
        assert "topsecret" not in str(exc_conn.value)

        # (e) Ambient HTTP_PROXY env var is ignored by _default_fetch (ProxyHandler({}))
        import os

        old_proxy = os.environ.get("HTTP_PROXY")
        os.environ["HTTP_PROXY"] = "http://127.0.0.1:1"
        try:
            proxy_bytes = b"bypass-proxy-ok"
            proxy_sha = hashlib.sha256(proxy_bytes).hexdigest()
            blobs_by_sha[proxy_sha] = proxy_bytes
            fetched_no_proxy = transport.fetch_blob(
                StagingFileRef(
                    rel_path="",
                    sha256=proxy_sha,
                    size=len(proxy_bytes),
                    presigned_url=f"http://127.0.0.1:{port}/{proxy_sha}?sig=ok",
                )
            )
            assert fetched_no_proxy.read_bytes() == proxy_bytes
        finally:
            if old_proxy is None:
                os.environ.pop("HTTP_PROXY", None)
            else:
                os.environ["HTTP_PROXY"] = old_proxy
    finally:
        server.shutdown()
        server.server_close()

    # Tampered bytes & wrong size with custom fetcher never pollute NodeBlobCache
    fresh_cache = NodeBlobCache(tmp_path / "tamper-cache")
    tamper_sha = hashlib.sha256(b"expected").hexdigest()
    tamper_ref = StagingFileRef(
        rel_path="",
        sha256=tamper_sha,
        size=8,
        presigned_url="https://s3.example.com/obj?sig=secret",
    )
    wrong_size_transport = RemoteStagingTransport(fresh_cache, fetcher=lambda _u: b"short")
    with pytest.raises(InputCheckError, match="downloaded 5 bytes != expected 8"):
        wrong_size_transport.fetch_blob(tamper_ref)
    assert fresh_cache.get_blob(tamper_sha) is None

    wrong_hash_transport = RemoteStagingTransport(fresh_cache, fetcher=lambda _u: b"tampered")
    with pytest.raises(InputCheckError, match="SHA-256 mismatch") as exc_info:
        wrong_hash_transport.fetch_blob(tamper_ref)
    assert "secret" not in str(exc_info.value)
    assert fresh_cache.get_blob(tamper_sha) is None

    # Bad entry tree_digest raises InputCheckError
    good_transport = RemoteStagingTransport(fresh_cache, fetcher=lambda _u: b"expected")
    bad_entry = StagingEntry(
        name="bad.txt",
        role="input",
        uri="data://a/b",
        pinned_uri="s3://b/k?at=version:1",
        kind="file",
        digest=hashlib.sha256(b"other").hexdigest(),
        files=(tamper_ref,),
    )
    with pytest.raises(InputCheckError, match="failed to materialize"):
        good_transport.materialize_entry(bad_entry)

    # Post-materialization tree_digest mismatch raises InputCheckError
    good_entry = StagingEntry(
        name="good.txt",
        role="input",
        uri="data://a/b",
        pinned_uri="s3://b/k?at=version:1",
        kind="file",
        digest=tamper_sha,
        files=(tamper_ref,),
    )
    import provrun.staging_transport as st_mod

    orig_td = st_mod.tree_digest
    st_mod.tree_digest = lambda _p: "0" * 64
    try:
        with pytest.raises(InputCheckError, match="!= manifest digest"):
            good_transport.materialize_entry(good_entry)
    finally:
        st_mod.tree_digest = orig_td

    # Transport constructor validation
    with pytest.raises(ValueError, match="timeout_seconds"):
        RemoteStagingTransport(fresh_cache, timeout_seconds=0)
    with pytest.raises(ValueError, match="max_blob_bytes"):
        RemoteStagingTransport(fresh_cache, max_blob_bytes=False)  # type: ignore[arg-type]


def test_build_staging_manifest_with_moto_s3_presigned_urls(tmp_path: Path) -> None:
    """Verify build_staging_manifest uses Catalog.issue_presigned_read for real versioned S3 files & commits."""
    boto3 = pytest.importorskip("boto3")
    moto = pytest.importorskip("moto")

    with moto.mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket="acme-bucket")
        client.put_bucket_versioning(Bucket="acme-bucket", VersioningConfiguration={"Status": "Enabled"})

        src = tmp_path / "memo.txt"
        src.write_bytes(b"s3 versioned memo")
        cat = Catalog(
            {"stores": {"s3": {"driver": "s3", "region": "us-east-1"}}},
            cache=NodeBlobCache(tmp_path / "s3-cache"),
        )
        cat.put("s3://acme-bucket/docs/memo.txt", src)
        manifest = build_staging_manifest(
            cat,
            "run-s3-presign",
            inputs=[("memo.txt", "s3://acme-bucket/docs/memo.txt")],
            expires_seconds=120,
        )
        assert len(manifest.entries) == 1
        entry = manifest.entries[0]
        assert entry.kind == "file"
        assert "?at=version:" in entry.pinned_uri
        assert "Signature=" in entry.files[0].presigned_url
        assert "Signature=" not in manifest.redacted_dict()["entries"][0]["files"][0]["presigned_url"]
        assert "AWSAccessKeyId=" not in manifest.redacted_dict()["entries"][0]["files"][0]["presigned_url"]

        # Works under provcat.logical_only hook for logical URIs (file & folder)
        from provcat import hooks

        logical_cfg = {
            "stores": {"s3": {"driver": "s3", "region": "us-east-1"}},
            "schemes": {
                "data": {
                    "parts": ["org", "domain"],
                    "rest": "path",
                    "target": "s3://acme-bucket/{org}/{domain}/{path}",
                    "pass_selector": True,
                }
            },
        }
        plain_cat = Catalog(logical_cfg, cache=NodeBlobCache(tmp_path / "s3-logical-cache"))
        plain_cat.put("s3://acme-bucket/acme/finance/docs/memo.txt", src)
        plain_cat.commit("s3://acme-bucket/acme/finance/docs", "commit docs")
        gated_cat = Catalog(
            logical_cfg,
            cache=NodeBlobCache(tmp_path / "s3-logical-cache-2"),
            hooks={"fetch": [hooks.logical_only]},
        )
        logical_manifest = build_staging_manifest(
            gated_cat,
            "run-s3-logical",
            inputs=[("memo.txt", "data://acme/finance/docs/memo.txt")],
            context_packs=[("docs", "data://acme/finance/docs")],
            expires_seconds=120,
        )
        assert len(logical_manifest.entries) == 2
        assert all("Signature=" in ref.presigned_url for e in logical_manifest.entries for ref in e.files)


def test_rerun_spec_sweep_and_cli_ignore_context_packs_and_paged(tmp_path: Path) -> None:
    """Verify context_pack and paged input_staged events are never promoted into /input."""
    from provevi import SqliteStore
    from provrun.cli import _extract_run_question_and_inputs
    from provrun.spec import build_rerun_spec
    from provrun.sweep import _find_existing_cell_run

    data_root = tmp_path / "data"
    (data_root / "pack").mkdir(parents=True)
    (data_root / "doc.txt").write_text("main input", encoding="utf-8")
    (data_root / "pack" / "notes.md").write_text("context pack", encoding="utf-8")

    cache = NodeBlobCache(tmp_path / "cache")
    cat = Catalog(cache=cache)
    broker = StubBroker(["file://"], physical_schemes={"file"})
    resolver = ProvcatResolver(cat)
    store = SqliteStore(tmp_path / "evidence.db")
    spec = AgentSpec(name="a1", backend="workflow", model="mock", prompt="hello")
    ctx = RunContext.open(
        runs_root=tmp_path / "runs",
        org="acme",
        domain="finance",
        env="dev",
        actor="tester",
        broker=broker,
        resolver=resolver,
        store=store,
        data={"agent_id": "a1", "spec_sha256": "a" * 64, "spec": spec.to_dict()},
    )
    in_snap = resolver.snapshot(ctx, broker.request(ctx, f"file://{data_root / 'doc.txt'}", "mounted_snapshot"))
    pk_snap = resolver.snapshot(ctx, broker.request(ctx, f"file://{data_root / 'pack'}", "mounted_snapshot"))
    stager = LocalBindStager()
    stager.stage(ctx, [("doc.txt", in_snap)], context_packs=[("ctx", pk_snap)], paged=True)
    # Also emit a paged input_staged event directly
    with ctx.recorder.step("input_staged", "provcat-mcp", refs=[pk_snap.uri, pk_snap.pinned]) as step:
        step.data.update(name="lazy", sha256=pk_snap.digest, kind="folder", agent_path="/paged/lazy", role="paged")
    ctx.finish()

    # 1. build_rerun_spec keeps doc.txt and excludes context_pack & paged
    rerun_dict = build_rerun_spec(store, ctx.run_id)
    assert [i["name"] for i in rerun_dict["agent"]["inputs"]] == ["doc.txt"]

    # 2. _extract_run_question_and_inputs excludes context_pack & paged
    _, input_names, _, _ = _extract_run_question_and_inputs(store, ctx.run_id)
    assert input_names == ["doc.txt"]

    # 3. _find_existing_cell_run matches expected_inputs without failing on context_pack/paged
    row = store.run(ctx.run_id)
    assert row is not None
    matched = _find_existing_cell_run(
        store,
        agent_id=row["agent_id"],
        spec_hash=row["spec_sha256"],
        experiment=None,
        app=None,
        mode=row["mode"],
        bundle_scheme=None,
        parent_run=None,
        prompt="hello",
        expected_inputs=((in_snap.uri, "/input/doc.txt"),),
        catalog=cat,
    )
    assert matched is not None
    assert matched["run_id"] == ctx.run_id


def test_pydantic_ai_and_container_worker_wire_uniform_mounts(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify PydanticAiBackend mounts /paged, /context/packs, /workspace and container worker chmods workspace."""
    from pydantic_ai.models.test import TestModel

    from provrun.backends.pydantic_ai import PydanticAIBackend
    from provrun.code_pkg import CodeManifest, CodeSource, ContainerRuntime
    from provrun.docker_orchestrator import DockerProbeResult, run_container_worker

    data_root, _, _, _, _, ctx, in_snap, sk_snap, pk_snap = _make_ctx_and_snaps(tmp_path)
    (data_root / "ws_src" / "sub").mkdir(parents=True)
    (data_root / "ws_src" / "sub" / "nested.txt").write_text("nested-seed", encoding="utf-8")
    stager = LocalBindStager()
    run = stager.stage(
        ctx,
        [("doc.txt", in_snap)],
        skills=[("analysis", sk_snap)],
        context_packs=[("finance_pack", pk_snap)],
        paged=True,
        workspace_source=data_root / "ws_src",
    )
    (run.paged_dir / "item.txt").write_text("paged-item", encoding="utf-8")
    # Place an executable script and a symlink pointing outside workspace to verify chmod behavior
    exec_script = run.workspace_dir / "sub" / "run.sh"
    exec_script.write_text("#!/bin/sh\necho hi\n", encoding="utf-8")
    exec_script.chmod(0o755)
    ext_file = tmp_path / "ext_untouched.txt"
    ext_file.write_text("secret", encoding="utf-8")
    ext_file.chmod(0o400)
    (run.workspace_dir / "ext_link").symlink_to(ext_file)

    backend = PydanticAIBackend(model=TestModel(call_tools=[], custom_output_text="done"))
    result = asyncio.run(
        backend.run(ctx, AgentSpec(name="pa-uniform", backend="pydantic_ai", model="test", prompt="inspect"), run)
    )
    assert result.output == "done"

    # Exercise run_container_worker uid_differs recursive chmod/restore on workspace_dir
    import stat

    captured_cmds: list[list[str]] = []
    observed_modes: dict[str, int] = {}

    class _FakeProc:
        returncode = 0

        async def communicate(self):
            observed_modes["ws_sub"] = stat.S_IMODE((run.workspace_dir / "sub").stat().st_mode)
            observed_modes["ws_file"] = stat.S_IMODE((run.workspace_dir / "sub" / "nested.txt").stat().st_mode)
            observed_modes["ws_exec"] = stat.S_IMODE(exec_script.stat().st_mode)
            observed_modes["ext_file"] = stat.S_IMODE(ext_file.stat().st_mode)
            (run.output_dir / "response.txt").write_text("ok", encoding="utf-8")
            return b"", b""

    async def _fake_exec(*argv, **kwargs):
        captured_cmds.append(list(argv))
        return _FakeProc()

    monkeypatch.setattr(
        "provrun.docker_orchestrator.probe_docker",
        lambda **kw: DockerProbeResult(ok=True, binary="docker", version="27.0"),
    )
    monkeypatch.setattr("provrun.docker_orchestrator.asyncio.create_subprocess_exec", _fake_exec)

    code_dir = tmp_path / "c_code"
    code_dir.mkdir()
    (code_dir / "main.py").write_text("print('hi')\n", encoding="utf-8")
    manifest = CodeManifest(
        name="demo",
        kind="workflow",
        source=CodeSource(repo="github://acme/demo", commit="a" * 40),
        container=ContainerRuntime(
            image="ghcr.io/example/demo@sha256:" + "b" * 64,
            entrypoint=("python", "/code/main.py"),
            user="65532:65532",
        ),
    )
    req = WorkerRequest(run_id=ctx.run_id, execution_id="exec-c1", prompt="hi")
    wres = asyncio.run(
        run_container_worker(
            ctx=ctx,
            run=run,
            manifest=manifest,
            request=req,
            code_dir=code_dir,
        )
    )
    assert wres.exit_code == 0
    assert observed_modes == {"ws_sub": 0o777, "ws_file": 0o666, "ws_exec": 0o777, "ext_file": 0o400}
    assert stat.S_IMODE((run.workspace_dir / "sub").stat().st_mode) == 0o755
    assert stat.S_IMODE((run.workspace_dir / "sub" / "nested.txt").stat().st_mode) == 0o644
    assert stat.S_IMODE(exec_script.stat().st_mode) == 0o755
    assert stat.S_IMODE(ext_file.stat().st_mode) == 0o400
    from provrun.docker_orchestrator import _chmod_tree_no_symlinks

    _chmod_tree_no_symlinks(run.workspace_dir / "ext_link", dir_mode=0o777, file_mode=0o777)
    assert stat.S_IMODE(ext_file.stat().st_mode) == 0o400
    assert any(f"{run.paged_dir.resolve()}:/paged:ro" in cmd for cmd in captured_cmds)
    assert any(f"{run.context_packs_dir.resolve()}:/context/packs:ro" in cmd for cmd in captured_cmds)
    assert any(f"{run.workspace_dir.resolve()}:/workspace:rw" in cmd for cmd in captured_cmds)
