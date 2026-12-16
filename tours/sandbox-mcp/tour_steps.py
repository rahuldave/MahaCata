"""Executable steps for the sandbox, Broker Gateway MCP, and provcat-ro demand-paging tour."""

from __future__ import annotations

import asyncio
import http.server
import json
import shutil
import stat
import sys
import tempfile
import threading
from pathlib import Path
from typing import Any

# Ensure examples/benefits_navigator/src is importable when invoked from the repo root.
_REPO_ROOT = Path(__file__).resolve().parents[2]
_BN_SRC = _REPO_ROOT / "examples" / "benefits_navigator" / "src"
if str(_BN_SRC) not in sys.path:
    sys.path.insert(0, str(_BN_SRC))

from benefits_navigator.bootstrap import bootstrap_workspace  # noqa: E402
from benefits_navigator.schema import (  # noqa: E402
    DATA_INPUT_URIS,
    PROJECT_URI,
)
from provcat import (  # noqa: E402
    Catalog,
    McpAuthConfig,
    McpManifest,
    McpPolicyConfig,
    NodeBlobCache,
    YamlConfig,
    assert_distinct_inodes,
    list_mcps,
    read_mcp,
    write_mcp,
)
from provevi import (  # noqa: E402
    ProfilePolicy,
    SqliteStore,
    compile_profile_policy,
    read_events,
    read_profile_chain,
    verify_run,
)
from provrun import (  # noqa: E402
    PROVCAT_RO_BUILTIN_NAME,
    AgentSpec,
    BrokerGateway,
    BrokerGatewayServer,
    InputSpec,
    LocalBindStager,
    LocalEnvSecretsManager,
    ProvcatReadOnlyMcp,
    ProvcatResolver,
    ProvenanceContext,
    ResourceBroker,
    RunContext,
    WorkflowBackend,
    build_rerun_spec,
    default_provcat_ro_manifest,
    list_workflows,
    probe_bwrap,
    probe_docker,
    read_code_pkg,
    run_agent,
    run_sandboxed_worker,
)
from provrun.sweep import _find_existing_cell_run  # noqa: E402
from provrun.worker_protocol import WorkerRequest  # noqa: E402

_QUERY_PROMPT = json.dumps(
    {
        "question": "Is Physical Therapy with P001 covered for member M001 on 2026-11-04?",
        "inputs": {
            "member_id": "M001",
            "provider_id": "P001",
            "as_of_date": "2026-11-04",
            "service_category": "Physical Therapy",
        },
    }
)


def _open_tour_catalog(tour_dir: Path) -> tuple[Catalog, NodeBlobCache, Path]:
    """Open the bootstrapped Benefits Navigator catalog with a lock-free NodeBlobCache."""
    ws_dir = tour_dir / "ws"
    node_cache = NodeBlobCache(ws_dir / "node-cache")
    cat = Catalog.open(YamlConfig(ws_dir / "provcat.yaml", writable=True), cache=node_cache)
    return cat, node_cache, ws_dir


def _state_path(tour_dir: Path) -> Path:
    """Return path to the tour's shared JSON state file inside tour_dir."""
    return tour_dir / "tour_state.json"


def _load_state(tour_dir: Path) -> dict[str, Any]:
    """Load tour state JSON if present."""
    p = _state_path(tour_dir)
    return json.loads(p.read_text(encoding="utf-8")) if p.is_file() else {}


def _save_state(tour_dir: Path, updates: dict[str, Any]) -> None:
    """Merge updates into tour_state.json."""
    st = _load_state(tour_dir)
    st.update(updates)
    _state_path(tour_dir).write_text(json.dumps(st, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def cmd_bootstrap(tour_dir: Path) -> int:
    """Step 1: Bootstrap Benefits Navigator, inspect code.yaml, and verify zero plugin coupling."""
    ws = bootstrap_workspace(
        tour_dir / "ws",
        container_image="mahacata/benefits-navigator-worker:local",
        allow_unpinned_container=True,
    )
    cat, node_cache, _ = _open_tour_catalog(tour_dir)
    pkg = read_code_pkg(cat, ws.code_pkg_pin)
    snap_members = cat.snapshot("data://acme/benefits/staging/tables/members.csv")
    cache_snapshots = sum(
        1
        for kind in ("file", "dir")
        if (node_cache.root / "trees" / kind).is_dir()
        for _ in (node_cache.root / "trees" / kind).iterdir()
    )

    summary = {
        "code_pkg_pin": ws.code_pkg_pin,
        "local_uv_sandbox": pkg.local_uv.sandbox if pkg.local_uv else None,
        "container_image": pkg.container.image if pkg.container else None,
        "container_attestation": pkg.container.attestation if pkg.container else None,
        "wire_protocol": pkg.wire_protocol,
        "benefits_v1_in_host_entry_points": "benefits_v1" in list_workflows(),
        "node_blob_cache_snapshots": cache_snapshots,
        "members_snapshot_sha256": snap_members.digest[:16] + "...",
    }
    _save_state(
        tour_dir,
        {
            "code_pkg_pin": ws.code_pkg_pin,
            "profile_pin": ws.profile_pin,
            "experiment_pin": ws.experiment_pin,
            "data_commit": ws.data_commit,
        },
    )
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


def cmd_run_bwrap(tour_dir: Path) -> int:
    """Step 2: Run Benefits Navigator worker inside Linux bwrap (--unshare-net) and verify bundle."""
    probe = probe_bwrap()
    if not probe.ok:
        raise RuntimeError(f"bwrap unavailable on this host: {probe.error}")
    cat, _, ws_dir = _open_tour_catalog(tour_dir)
    state = _load_state(tour_dir)
    db_store = SqliteStore(ws_dir / "evidence.db")
    broker = ResourceBroker(
        allow=[
            "data://acme/benefits/staging/",
            "code+pkg://acme/benefits/staging/",
            "profile://acme/benefits/staging/",
            "project://acme/benefits/staging/",
            "experiment://acme/benefits/staging/",
            "run://acme/benefits/staging/",
        ],
    )
    spec = AgentSpec(
        name="benefits-navigator",
        backend="workflow",
        model=state["code_pkg_pin"],
        prompt=_QUERY_PROMPT,
        inputs=tuple(InputSpec(uri=u, name=u.rsplit("/", 1)[-1]) for u in DATA_INPUT_URIS),
        settings={"sandbox": "bwrap"},
    )
    prof_res = read_profile_chain(cat, state["profile_pin"])
    policy = compile_profile_policy(prof_res, profile_pin=state["profile_pin"])
    outcome = asyncio.run(
        run_agent(
            spec,
            org="acme",
            domain="benefits",
            env="staging",
            actor="tour-operator",
            catalog=cat,
            broker=broker,
            runs_root=ws_dir / "runs",
            store=db_store,
            bundle_scheme="run",
            project=PROJECT_URI,
            experiment=state["experiment_pin"],
            profile=policy,
            profile_pin=state["profile_pin"],
            surface="api",
            runtime="bwrap",
            backend=WorkflowBackend(),
        )
    )
    if outcome.status != "completed":
        raise RuntimeError(f"bwrap run failed ({outcome.status}): {outcome.error}")
    run_folder = Path(outcome.folder)
    staged_members = run_folder / "input" / "members.csv"
    cached_snap = cat.snapshot("data://acme/benefits/staging/tables/members.csv")
    assert_distinct_inodes(cached_snap.path, staged_members)
    resp_raw = (run_folder / "output" / "response.json").read_text(encoding="utf-8")
    resp_doc = json.loads(resp_raw)
    check = verify_run(run_folder, catalog=cat, require_bundle=True)
    events = read_events(run_folder / "evidence")
    parsed_steps = [e.data.get("tool") for e in events if e.type == "tool_called" and e.confidence == "parsed"]

    _save_state(tour_dir, {"bwrap_run_id": outcome.run_id, "bwrap_response_json": resp_raw})
    print(
        json.dumps(
            {
                "runtime": "bwrap (--unshare-net)",
                "run_id": outcome.run_id,
                "status": outcome.status,
                "distinct_inodes_verified": True,
                "input_mode_octal": oct(stat.S_IMODE(staged_members.stat().st_mode)),
                "parsed_worker_steps": parsed_steps,
                "coverage": resp_doc["coverage"],
                "estimate": resp_doc["estimate"],
                "escalation_recommended": resp_doc["escalation_recommended"],
                "bundle_verified": check.ok,
            },
            indent=2,
            sort_keys=True,
        )
    )
    return 0


def cmd_run_docker(tour_dir: Path) -> int:
    """Step 3: Run the identical Benefits Navigator worker inside a hardened Docker container."""
    probe = probe_docker()
    if not probe.ok:
        raise RuntimeError(f"docker unavailable: {probe.error}")
    cat, _, ws_dir = _open_tour_catalog(tour_dir)
    state = _load_state(tour_dir)
    db_store = SqliteStore(ws_dir / "evidence.db")
    broker = ResourceBroker(
        allow=[
            "data://acme/benefits/staging/",
            "code+pkg://acme/benefits/staging/",
            "profile://acme/benefits/staging/",
            "project://acme/benefits/staging/",
            "experiment://acme/benefits/staging/",
            "run://acme/benefits/staging/",
        ],
    )
    spec = AgentSpec(
        name="benefits-navigator",
        backend="workflow",
        model=state["code_pkg_pin"],
        prompt=_QUERY_PROMPT,
        inputs=tuple(InputSpec(uri=u, name=u.rsplit("/", 1)[-1]) for u in DATA_INPUT_URIS),
    )
    prof_res = read_profile_chain(cat, state["profile_pin"])
    policy = compile_profile_policy(prof_res, profile_pin=state["profile_pin"])
    outcome = asyncio.run(
        run_agent(
            spec,
            org="acme",
            domain="benefits",
            env="staging",
            actor="tour-operator",
            catalog=cat,
            broker=broker,
            runs_root=ws_dir / "runs",
            store=db_store,
            bundle_scheme="run",
            project=PROJECT_URI,
            experiment=state["experiment_pin"],
            profile=policy,
            profile_pin=state["profile_pin"],
            surface="api",
            runtime="docker",
            mode="lenient",
            backend=WorkflowBackend(),
        )
    )
    if outcome.status != "completed":
        raise RuntimeError(f"docker run failed ({outcome.status}): {outcome.error}")
    run_folder = Path(outcome.folder)
    resp_raw = (run_folder / "output" / "response.json").read_text(encoding="utf-8")
    resp_doc = json.loads(resp_raw)
    check = verify_run(run_folder, catalog=cat, require_bundle=True)
    pkg = read_code_pkg(cat, state["code_pkg_pin"])
    bwrap_raw = state.get("bwrap_response_json")
    print(
        json.dumps(
            {
                "runtime": "docker (--read-only --cap-drop=ALL --network=none)",
                "image": pkg.container.image if pkg.container else None,
                "run_id": outcome.run_id,
                "status": outcome.status,
                "coverage": resp_doc["coverage"],
                "matches_bwrap_output": (resp_raw == bwrap_raw) if bwrap_raw is not None else False,
                "bundle_verified": check.ok,
            },
            indent=2,
            sort_keys=True,
        )
    )
    return 0


def cmd_broker_mcp(tour_dir: Path) -> int:
    """Step 4: Register an mcp.yaml service and call it from a --unshare-net bwrap worker via mcp-call."""
    probe = probe_bwrap()
    if not probe.ok:
        raise RuntimeError(f"bwrap unavailable on this host: {probe.error}")
    cat, _, ws_dir = _open_tour_catalog(tour_dir)
    db_store = SqliteStore(ws_dir / "evidence.db")

    # Local stub upstream MCP HTTP server (represents an external corporate clinic API).
    received_auth: list[str] = []

    class _ClinicMcpHandler(http.server.BaseHTTPRequestHandler):
        """Stub HTTP JSON-RPC handler simulating a clinic directory MCP upstream."""

        def do_POST(self) -> None:  # noqa: N802
            """Serve stub tools/list and lookup_clinic responses."""
            received_auth.append(self.headers.get("Authorization") or "")
            length = int(self.headers.get("Content-Length") or "0")
            body = json.loads(self.rfile.read(length).decode("utf-8"))
            method = body.get("method")
            if method == "tools/list":
                result: dict[str, Any] = {
                    "tools": [
                        {"name": "lookup_clinic", "description": "Find in-network physical therapy clinics"},
                        {"name": "admin_delete", "description": "Forbidden destructive admin tool"},
                    ]
                }
            else:
                result = {
                    "rows": [
                        {"clinic": "Acme Metro PT", "region": "northeast", "in_network": True},
                        {"clinic": "Harbor Rehab", "region": "northeast", "in_network": True},
                        {"clinic": "Beacon Ortho PT", "region": "northeast", "in_network": True},
                    ]
                }
            raw = json.dumps({"jsonrpc": "2.0", "id": body.get("id", 1), "result": result}).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            """Suppress default BaseHTTPRequestHandler stderr logging."""
            pass

    upstream = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _ClinicMcpHandler)
    up_port = upstream.server_address[1]
    up_thread = threading.Thread(target=upstream.serve_forever, daemon=True)
    up_thread.start()

    short_sock_dir: Path | None = None
    ctx: RunContext | None = None
    ctx_finished = False
    gw: BrokerGateway | None = None
    try:
        short_sock_dir = Path(tempfile.mkdtemp(prefix="mc-tour-", dir="/tmp"))
        mcp_uri = "mcp://acme/benefits/staging/provider-lookup"
        manifest = McpManifest(
            name="provider-lookup",
            kind="external_mcp",
            description="Read-only physical therapy provider directory MCP",
            url=f"http://127.0.0.1:{up_port}/mcp",
            auth=McpAuthConfig(credential_ref="env:TOUR_CLINIC_API_KEY", header="Authorization", prefix="Bearer "),
            policy=McpPolicyConfig(
                read_only=True,
                allowed_tools=("lookup_clinic",),
                allowed_callers=("project://acme/benefits/*",),
                max_rows=2,
            ),
        )
        pinned_mcp, _ = write_mcp(cat, mcp_uri, manifest, message="register provider-lookup mcp")
        loaded = read_mcp(cat, pinned_mcp, strict=True)
        discovered = list_mcps(cat, prefix="mcp://acme/benefits/staging")

        secrets_mgr = LocalEnvSecretsManager(environ={"TOUR_CLINIC_API_KEY": "host-only-secret-token-99"})
        broker = ResourceBroker(
            allow=["data://acme/benefits/staging/", "mcp://acme/benefits/staging/"],
            secrets_manager=secrets_mgr,
            profile=ProfilePolicy(
                allowed_schemes=("data", "mcp"),
                allowed_mcp_servers=(mcp_uri,),
                max_rows=2,
            ),
        )
        resolver = ProvcatResolver(cat)
        ctx = RunContext.open(
            runs_root=ws_dir / "runs",
            org="acme",
            domain="benefits",
            env="staging",
            actor="tour-operator",
            broker=broker,
            resolver=resolver,
            store=db_store,
        )
        snap_seed = resolver.snapshot(
            ctx, broker.request(ctx, "data://acme/benefits/staging/tables/members.csv", "mounted_snapshot")
        )
        stager = LocalBindStager()
        run = stager.stage(ctx, [("members.csv", snap_seed)])
        stager.stage_tools_bin(ctx, run)

        gw = BrokerGateway(allow_http_loopback=True)
        session = gw.register_session(
            "exec-tour-mcp",
            ctx,
            broker,
            {mcp_uri: loaded},
            secrets_manager=secrets_mgr,
            provenance=ProvenanceContext(parent_run=ctx.run_id, project_uri=PROJECT_URI),
        )
        sock_path = short_sock_dir / "broker.sock"
        run.broker_socket_path = sock_path
        run.broker_token = session.bearer_token
        run.execution_id = "exec-tour-mcp"

        code_dir = tour_dir / "mcp_worker"
        code_dir.mkdir(exist_ok=True)
        (code_dir / "worker.py").write_text(
            "import json, os, subprocess\n"
            "from pathlib import Path\n"
            "ok = subprocess.run(\n"
            "    ['/tools/bin/mcp-call', 'provider-lookup', 'lookup_clinic', '--arg', 'region=northeast'],\n"
            "    capture_output=True, text=True, check=True,\n"
            ")\n"
            "denied = subprocess.run(\n"
            "    ['/tools/bin/mcp-call', 'provider-lookup', 'admin_delete'],\n"
            "    capture_output=True, text=True, check=False,\n"
            ")\n"
            "out = {\n"
            "    'clinic_result': json.loads(ok.stdout),\n"
            "    'forbidden_tool_exit': denied.returncode,\n"
            "    'forbidden_tool_error': denied.stderr.strip(),\n"
            "    'upstream_secret_in_sandbox_env': 'TOUR_CLINIC_API_KEY' in os.environ,\n"
            "}\n"
            "Path('/output/response.json').write_text(json.dumps(out, sort_keys=True), encoding='utf-8')\n"
            "Path('/output/response.txt').write_text('ok', encoding='utf-8')\n",
            encoding="utf-8",
        )
        with BrokerGatewayServer(gw, unix_socket=sock_path):
            wres = asyncio.run(
                run_sandboxed_worker(
                    ctx=ctx,
                    run=run,
                    code_dir=code_dir,
                    entrypoint=("python", "/code/worker.py"),
                    request=WorkerRequest(run_id=ctx.run_id, execution_id="exec-tour-mcp", prompt="lookup"),
                    sandbox="bwrap",
                )
            )
        if wres.exit_code != 0:
            raise RuntimeError(f"mcp worker failed: {wres.stderr}")
        out_doc = json.loads((run.output_dir / "response.json").read_text(encoding="utf-8"))
        ctx.finish()
        ctx_finished = True
        evts = read_events(ctx.folder / "evidence")
        observed_tools = [e.data.get("tool") for e in evts if e.type == "tool_called" and e.confidence == "observed"]
        print(
            json.dumps(
                {
                    "discovered_mcps": discovered,
                    "rows_returned": len(out_doc["clinic_result"]["rows"]),
                    "total_rows_before_cap": out_doc["clinic_result"]["total_rows"],
                    "truncated_by_max_rows": out_doc["clinic_result"]["truncated"],
                    "forbidden_tool_exit": out_doc["forbidden_tool_exit"],
                    "upstream_secret_in_sandbox_env": out_doc["upstream_secret_in_sandbox_env"],
                    "host_injected_auth_header": received_auth == ["Bearer host-only-secret-token-99"],
                    "observed_tool_events": observed_tools,
                },
                indent=2,
                sort_keys=True,
            )
        )
    except Exception as exc:
        if ctx is not None and not ctx_finished:
            ctx.finish(error=exc)
        raise
    finally:
        if gw is not None:
            gw.unregister_session("exec-tour-mcp")
        upstream.shutdown()
        upstream.server_close()
        if short_sock_dir is not None:
            shutil.rmtree(short_sock_dir, ignore_errors=True)
    return 0


def cmd_provcat_ro(tour_dir: Path) -> int:
    """Step 5: Demand-page plan documents inside --unshare-net bwrap through built-in provcat-ro."""
    probe = probe_bwrap()
    if not probe.ok:
        raise RuntimeError(f"bwrap unavailable on this host: {probe.error}")
    cat, _, ws_dir = _open_tour_catalog(tour_dir)
    db_store = SqliteStore(ws_dir / "evidence.db")

    # Seed a restricted payroll file outside the plans/ allow-list to demonstrate 403 enforcement.
    fs = cat.fs(register=False)
    fs.pipe_file(
        "data://acme/benefits/staging/restricted/salaries.txt",
        b"Executive compensation confidential\n",
    )
    try:
        cat.commit("data://acme/benefits/staging/restricted", "commit restricted folder")
    except Exception as exc:
        if "nothing to commit" not in str(exc).lower():
            raise

    plans_prefix = "data://acme/benefits/staging/plans"
    bronze_uri = "data://acme/benefits/staging/plans/acme_bronze_hdhp_2026.txt"
    members_uri = "data://acme/benefits/staging/tables/members.csv"
    restricted_uri = "data://acme/benefits/staging/restricted/salaries.txt"

    broker = ResourceBroker(
        allow=[
            members_uri,
            plans_prefix,
            plans_prefix + "/",
            "mcp://acme/benefits/staging/",
        ],
        profile=ProfilePolicy(allowed_schemes=("data", "mcp")),
    )
    resolver = ProvcatResolver(cat)
    ctx: RunContext | None = None
    gw: BrokerGateway | None = None
    handler: ProvcatReadOnlyMcp | None = None
    short_sock_dir: Path | None = None
    ctx_finished = False
    try:
        ctx = RunContext.open(
            runs_root=ws_dir / "runs",
            org="acme",
            domain="benefits",
            env="staging",
            actor="tour-operator",
            broker=broker,
            resolver=resolver,
            store=db_store,
            data={
                "agent": "benefits-pager",
                "backend": "workflow",
                "spec": {
                    "name": "benefits-pager",
                    "backend": "workflow",
                    "model": "code+pkg://acme/benefits/staging/benefits-v1",
                    "prompt": "inspect bronze plan drift via provcat-ro",
                    "inputs": [{"uri": members_uri, "name": "members.csv"}],
                },
            },
        )
        snap_members = resolver.snapshot(ctx, broker.request(ctx, members_uri, "mounted_snapshot"))
        stager = LocalBindStager()
        run = stager.stage(ctx, [("members.csv", snap_members)], paged=True)
        stager.stage_tools_bin(ctx, run)
        assert run.paged_dir is not None

        handler = ProvcatReadOnlyMcp(
            cat,
            paged_dirs={"exec-tour-ro": run.paged_dir},
            allowed_uri_prefixes=(plans_prefix,),
        )
        gw = BrokerGateway(builtin_handlers={PROVCAT_RO_BUILTIN_NAME: handler})
        session = gw.register_session(
            "exec-tour-ro",
            ctx,
            broker,
            {"mcp://acme/benefits/staging/provcat-ro": default_provcat_ro_manifest()},
        )
        short_sock_dir = Path(tempfile.mkdtemp(prefix="mc-ro-", dir="/tmp"))
        sock_path = short_sock_dir / "broker.sock"
        run.broker_socket_path = sock_path
        run.broker_token = session.bearer_token
        run.execution_id = "exec-tour-ro"

        code_dir = tour_dir / "ro_worker"
        code_dir.mkdir(exist_ok=True)
        (code_dir / "worker.py").write_text(
            "import json, subprocess\n"
            "from pathlib import Path\n"
            f"plans_prefix = {plans_prefix!r}\n"
            f"bronze_uri = {bronze_uri!r}\n"
            f"restricted_uri = {restricted_uri!r}\n"
            "def call(tool, *extra):\n"
            "    return json.loads(subprocess.run(\n"
            "        ['/tools/bin/mcp-call', 'provcat-ro', tool, *extra],\n"
            "        capture_output=True, text=True, check=True,\n"
            "    ).stdout)\n"
            "listed = call('provcat.list', '--arg', f'uri_prefix={plans_prefix}')\n"
            "grepped = call(\n"
            "    'provcat.grep', '--arg', f'uri_prefix={plans_prefix}',\n"
            "    '--arg', 'pattern=$60', '--arg', 'fixed_string=true',\n"
            ")\n"
            "sliced = call(\n"
            "    'provcat.read_range', '--arg', f'uri={bronze_uri}',\n"
            "    '--arg', 'offset_line=1', '--arg', 'limit_lines=4',\n"
            ")\n"
            "staged = call('provcat.stage', '--arg', f'uri={bronze_uri}')\n"
            "paged_path = Path(staged['agent_path'])\n"
            "paged_lines = paged_path.read_text(encoding='utf-8').splitlines()\n"
            "writable = True\n"
            "try:\n"
            "    paged_path.write_text('mutate', encoding='utf-8')\n"
            "except OSError:\n"
            "    writable = False\n"
            "denied = subprocess.run(\n"
            "    ['/tools/bin/mcp-call', 'provcat-ro', 'provcat.stage', '--arg', f'uri={restricted_uri}'],\n"
            "    capture_output=True, text=True, check=False,\n"
            ")\n"
            "out = {\n"
            "    'plans_listed': listed['count'],\n"
            "    'grep_matches': grepped['match_count'],\n"
            "    'read_range_lines': sliced['lines_returned'],\n"
            "    'staged_agent_path': staged['agent_path'],\n"
            "    'staged_line_count': len(paged_lines),\n"
            "    'paged_writable': writable,\n"
            "    'restricted_denied_exit': denied.returncode,\n"
            "    'input_files': sorted(p.name for p in Path('/input').iterdir()),\n"
            "}\n"
            "Path('/output/response.json').write_text(json.dumps(out, sort_keys=True), encoding='utf-8')\n"
            "Path('/output/response.txt').write_text('ok', encoding='utf-8')\n",
            encoding="utf-8",
        )
        with BrokerGatewayServer(gw, unix_socket=sock_path):
            wres = asyncio.run(
                run_sandboxed_worker(
                    ctx=ctx,
                    run=run,
                    code_dir=code_dir,
                    entrypoint=("python", "/code/worker.py"),
                    request=WorkerRequest(run_id=ctx.run_id, execution_id="exec-tour-ro", prompt="page"),
                    sandbox="bwrap",
                )
            )
        if wres.exit_code != 0:
            raise RuntimeError(f"provcat-ro worker failed: {wres.stderr}")
        out_doc = json.loads((run.output_dir / "response.json").read_text(encoding="utf-8"))
        ctx.finish()
        ctx_finished = True
        _save_state(tour_dir, {"paged_run_id": ctx.run_id, "bronze_uri": bronze_uri, "members_uri": members_uri})
        print(
            json.dumps(
                {
                    "run_id": ctx.run_id,
                    **out_doc,
                },
                indent=2,
                sort_keys=True,
            )
        )
    except Exception as exc:
        if ctx is not None and not ctx_finished:
            ctx.finish(error=exc)
        raise
    finally:
        if gw is not None:
            gw.unregister_session("exec-tour-ro")
        if handler is not None:
            handler.unbind_paged_dir("exec-tour-ro")
        if short_sock_dir is not None:
            shutil.rmtree(short_sock_dir, ignore_errors=True)
    return 0


def cmd_lineage(tour_dir: Path) -> int:
    """Step 6: Verify reverse lineage includes role='paged' while rerun and sweep skip paged entries."""
    cat, _, ws_dir = _open_tour_catalog(tour_dir)
    state = _load_state(tour_dir)
    db_store = SqliteStore(ws_dir / "evidence.db")
    paged_run_id = state["paged_run_id"]
    bronze_uri = state["bronze_uri"]
    members_uri = state["members_uri"]

    runs_reading_bronze = db_store.runs_reading(bronze_uri)
    runs_reading_members = db_store.runs_reading(members_uri)
    staged_rows = db_store.inputs(paged_run_id)
    rerun_spec = build_rerun_spec(db_store, paged_run_id)

    row = db_store.run(paged_run_id)
    assert row is not None
    gap_fill_match = _find_existing_cell_run(
        db_store,
        agent_id=row["agent_id"],
        spec_hash=row["spec_sha256"],
        experiment=None,
        app=None,
        mode=row["mode"],
        bundle_scheme=None,
        parent_run=None,
        prompt="inspect bronze plan drift via provcat-ro",
        expected_inputs=((members_uri, "/input/members.csv"),),
        catalog=cat,
    )

    print(
        json.dumps(
            {
                "paged_run_id": paged_run_id,
                "runs_reading_bronze_includes_paged_run": paged_run_id in runs_reading_bronze,
                "runs_reading_members_includes_paged_run": paged_run_id in runs_reading_members,
                "recorded_input_roles": [{"agent_path": r["agent_path"], "role": r["role"]} for r in staged_rows],
                "rerun_spec_inputs": [i["name"] for i in rerun_spec["agent"]["inputs"]],
                "sweep_gap_fill_matched_run": gap_fill_match["run_id"] if gap_fill_match else None,
            },
            indent=2,
            sort_keys=True,
        )
    )
    return 0


def main(argv: list[str]) -> int:
    """Dispatch one tour step."""
    if len(argv) != 2:
        sys.stderr.write(
            "usage: tour_steps.py <bootstrap|run-bwrap|run-docker|broker-mcp|provcat-ro|lineage> <tour_dir>\n"
        )
        return 2
    cmd, tour_dir = argv[0], Path(argv[1])
    handlers = {
        "bootstrap": cmd_bootstrap,
        "run-bwrap": cmd_run_bwrap,
        "run-docker": cmd_run_docker,
        "broker-mcp": cmd_broker_mcp,
        "provcat-ro": cmd_provcat_ro,
        "lineage": cmd_lineage,
    }
    fn = handlers.get(cmd)
    if fn is None:
        sys.stderr.write(f"unknown step: {cmd}\n")
        return 2
    return fn(tour_dir)


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
