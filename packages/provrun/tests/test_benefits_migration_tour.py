"""Regression tests for the runnable Benefits Navigator v1 -> v2 migration tour."""

from __future__ import annotations

import importlib.util
import json
import os
import subprocess
from pathlib import Path
from typing import Any

import httpx
import pytest

from benefits_navigator.bootstrap import bootstrap_workspace
from benefits_navigator.clinic_mcp import DEFAULT_CLINIC_TOKEN, start_clinic_mcp_server
from benefits_navigator.web.app import create_app
from provrun import probe_bwrap
from provui.app import AppConfig, _build_app_from_config

REPO_ROOT = Path(__file__).resolve().parents[3]
TOUR_DIR = REPO_ROOT / "tours" / "benefits-migration"


def _load_tour_steps() -> Any:
    spec = importlib.util.spec_from_file_location("benefits_migration_tour_steps", TOUR_DIR / "tour_steps.py")
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_migration_tour_scripts_docs_and_screenshots_present(tmp_path: Path) -> None:
    """Verify tour scripts are executable + bash-valid, reject port conflicts, and docs + screenshots are wired."""
    import shutil
    import socket

    for name in ("start.sh", "stop.sh", "run.sh"):
        script = TOUR_DIR / name
        assert script.is_file(), f"missing {script}"
        assert os.access(script, os.X_OK), f"{script} is not executable"
        res = subprocess.run(["bash", "-n", str(script)], capture_output=True, text=True, check=False)
        assert res.returncode == 0, res.stderr

    stop_sh = (TOUR_DIR / "stop.sh").read_text(encoding="utf-8")
    assert "pkill -P" in stop_sh
    start_sh = (TOUR_DIR / "start.sh").read_text(encoding="utf-8")
    assert "check_port_free" in start_sh
    assert "trap cleanup_on_error EXIT" in start_sh

    if shutil.which("uv") and shutil.which("curl"):
        with socket.socket() as busy:
            busy.bind(("127.0.0.1", 0))
            busy.listen(1)
            busy_port = busy.getsockname()[1]
            env = dict(os.environ)
            env["CLINIC_PORT"] = str(busy_port)
            conflict = subprocess.run(
                ["bash", str(TOUR_DIR / "start.sh"), str(tmp_path / "port_conflict")],
                capture_output=True,
                text=True,
                env=env,
                check=False,
            )
            assert conflict.returncode != 0
            assert "already in use" in conflict.stderr

    doc = (REPO_ROOT / "docs" / "benefits-migration-tour.md").read_text(encoding="utf-8")
    sidebar = (REPO_ROOT / "docs" / "_smalldocs.yml").read_text(encoding="utf-8")
    assert "benefits-migration-tour.md" in sidebar
    shots_dir = REPO_ROOT / "docs" / "assets" / "benefits-migration-tour"
    for png in (
        "01-ux-v1-baseline.png",
        "02-ux-v2-migrated.png",
        "03-provui-v2-inputs-paged.png",
        "04-provui-v2-timeline-observed.png",
        "05-provui-v2-app-profile.png",
    ):
        assert (shots_dir / png).is_file(), f"missing screenshot {png}"
        assert f"assets/benefits-migration-tour/{png}" in doc


def test_migration_tour_steps_end_to_end(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Run ux-v1, ux-v2, and compare from tours/benefits-migration/tour_steps.py against live bwrap."""
    probe = probe_bwrap()
    if not probe.ok:
        pytest.skip(f"bwrap unavailable: {probe.error}")

    import threading
    import time

    import uvicorn

    tour_steps = _load_tour_steps()
    srv, clinic_port, _ = start_clinic_mcp_server()
    monkeypatch.setenv("BENEFITS_CLINIC_TOKEN", DEFAULT_CLINIC_TOKEN)
    try:
        ws = bootstrap_workspace(tmp_path / "tour_ws", clinic_mcp_url=f"http://127.0.0.1:{clinic_port}/mcp")
        provui_app = _build_app_from_config(
            AppConfig(
                catalog_config=str(ws.catalog_config),
                catalog_writable=True,
                node_cache=ws.node_cache,
                evidence_db=ws.evidence_db,
                executions_db=ws.executions_db,
                runs_root=ws.runs_root,
                users_file=ws.users_file,
                session_secret="migration-tour-test-secret-0123456789abcdef",
                allow_loopback_mcp=True,
            )
        )

        # Bind ephemeral loopback ports for provui and stateless Benefits UX.
        import socket

        def _free_port() -> int:
            with socket.socket() as s:
                s.bind(("127.0.0.1", 0))
                return int(s.getsockname()[1])

        provui_port = _free_port()
        web_port = _free_port()
        nav_app = create_app(provui_url=f"http://127.0.0.1:{provui_port}")

        p_cfg = uvicorn.Config(provui_app, host="127.0.0.1", port=provui_port, log_level="error")
        w_cfg = uvicorn.Config(nav_app, host="127.0.0.1", port=web_port, log_level="error")
        p_srv = uvicorn.Server(p_cfg)
        w_srv = uvicorn.Server(w_cfg)
        p_t = threading.Thread(target=p_srv.run, daemon=True)
        w_t = threading.Thread(target=w_srv.run, daemon=True)
        p_t.start()
        w_t.start()
        try:
            deadline = time.monotonic() + 15.0
            while time.monotonic() < deadline:
                try:
                    if (
                        httpx.get(f"http://127.0.0.1:{provui_port}/healthz", timeout=1.0).status_code == 200
                        and httpx.get(f"http://127.0.0.1:{web_port}/health", timeout=1.0).status_code == 200
                    ):
                        break
                except httpx.HTTPError:
                    time.sleep(0.1)

            assert tour_steps.main(["ux-v1", str(ws.root), "--web-url", f"http://127.0.0.1:{web_port}"]) == 0
            v1_out = json.loads(capsys.readouterr().out)
            assert v1_out["arch_mode"] == "v1" and v1_out["verified"] is True

            assert tour_steps.main(["ux-v2", str(ws.root), "--web-url", f"http://127.0.0.1:{web_port}"]) == 0
            v2_out = json.loads(capsys.readouterr().out)
            assert v2_out["arch_mode"] == "v2"
            assert v2_out["verified"] is True
            assert v2_out["staged_input_count"] == 5
            assert v2_out["paged_plan_path"].startswith("/paged/")
            assert v2_out["clinics_truncated"] is True
            assert set(v2_out["observed_mcp_tools"]) == {"provcat.stage", "lookup_clinic"}

            assert tour_steps.main(["compare", str(ws.root)]) == 0
            cmp_out = json.loads(capsys.readouterr().out)
            assert cmp_out["v1_upfront_input_count"] == 9
            assert cmp_out["v2_upfront_input_count"] == 5
            assert len(cmp_out["v2_paged_inputs"]) == 1
            assert cmp_out["v2_paged_inputs"][0]["role"] == "paged"
            assert cmp_out["runs_reading_bronze_includes_v2"] is True
            assert len(cmp_out["rerun_v2_inputs"]) == 5
            assert cmp_out["rerun_v2_mcp_servers"] == ["mcp://acme/benefits/staging/provider-lookup"]
            assert cmp_out["rerun_v2_provcat_ro_prefixes"] == ["data://acme/benefits/staging/plans"]
        finally:
            w_srv.should_exit = True
            p_srv.should_exit = True
            w_t.join(timeout=5.0)
            p_t.join(timeout=5.0)
    finally:
        srv.shutdown()
        srv.server_close()
