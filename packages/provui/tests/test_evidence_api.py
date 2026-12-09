"""Tests for Phase 4 seven-tab Run Evidence workspace, verification, payloads, outputs, MLflow and replay."""

from __future__ import annotations

import asyncio
import sqlite3
import sys
import types
from pathlib import Path

import httpx
import pytest
from moto.server import ThreadedMotoServer

from provcat import EmptyConfig, YamlConfig
from provevi import EvidenceEvent, ProveviError, SqliteStore, build_span_waterfall
from provevi.events import sha256_bytes
from provrun import ExecutionStore
from provrun.access import Grant
from provui import (
    AppConfig,
    ConfigError,
    JobSupervisor,
    PasswordFileAuthProvider,
    add_user,
    create_app,
    seed_demo,
)
from provui.broker import ActionRequest, AllowAllBroker
from provui.cli import main as provu_main
from provui.evidence_api import (
    _build_mlflow_policy,
    _content_disposition_attachment,
    _decode_utf8_preview,
    _event_output_rel_path,
    _extract_telemetry_governance,
    _parse_iso_ms,
    _redact_mlflow_tracking_uri,
    _redact_policy_source,
    _request_output_rel_path,
    _safe_output_file,
    _safe_payload_bytes,
    _safe_run_folder,
    _sanitize_mlflow_error,
    _validate_rel_path,
)
from provui.noun_api import _sanitize_problems


def _make_auth(tmp_path: Path) -> tuple[PasswordFileAuthProvider, dict[str, str], Path]:
    users_file = tmp_path / "users.yaml"
    rec = add_user(
        users_file,
        user_id="alice",
        actor="alice@example.com",
        display_name="Alice Researcher",
        org="acme",
        roles=["researcher", "systems", "compliance"],
        password="correct-horse-battery-staple",
    )
    provider = PasswordFileAuthProvider(users_file=users_file, session_secret="s" * 32)
    token = provider.issue_bearer_token(rec.principal)
    return provider, {"Authorization": f"Bearer {token}"}, users_file


def test_evidence_helpers_and_mlflow_config(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # Timestamp parsing helpers
    assert _parse_iso_ms(None) is None
    assert _parse_iso_ms("") is None
    assert _parse_iso_ms("not-a-timestamp") is None
    assert _parse_iso_ms("2026-12-06T00:00:00Z") is not None

    # Output path normalization & symlink confinement helpers (preserves genuine output/ subfolder!)
    assert _request_output_rel_path(None) is None
    assert _request_output_rel_path("/output/response.txt") == "response.txt"
    assert _request_output_rel_path("output/sub/file.txt") == "output/sub/file.txt"
    assert _request_output_rel_path("../escape.txt") is None
    assert _request_output_rel_path("bad\x00file.txt") is None
    assert _validate_rel_path("a\\b.txt") is None

    ev_ref = EvidenceEvent(
        run_id="r1",
        seq=5,
        time="2026-12-06T00:00:00Z",
        type="output_artifact_created",
        component="RunContext",
        actor="a@e",
        refs=("run://acme/risk/dev/r1/output/nested/report.txt?at=v1",),
        data={"path": "/custom-mount/nested/report.txt"},
    )
    assert _event_output_rel_path(ev_ref, "r1") == "nested/report.txt"
    ev_fallback = EvidenceEvent(
        run_id="r1",
        seq=6,
        time="2026-12-06T00:00:00Z",
        type="output_artifact_created",
        component="RunContext",
        actor="a@e",
        refs=(),
        data={"path": "/output/fallback.txt"},
    )
    assert _event_output_rel_path(ev_fallback, "r1") == "fallback.txt"

    # UTF-8 preview decoding handles mid-codepoint truncation and binary content cleanly
    euro_chunk = ("a" * 63 + "€€").encode("utf-8")
    assert _decode_utf8_preview(euro_chunk, max_bytes=64, truncated=True) == (True, "a" * 63)
    assert _decode_utf8_preview(b"hello world", max_bytes=64, truncated=False) == (True, "hello world")
    assert _decode_utf8_preview(b"\xff\xfe\x00", max_bytes=64, truncated=False) == (False, None)
    assert _decode_utf8_preview(b"a" * 64 + b"extra", max_bytes=64, truncated=True) == (True, "a" * 64)
    assert _decode_utf8_preview(b"\xff" * 65, max_bytes=64, truncated=True) == (False, None)
    # Invalid byte earlier in snippet + trailing partial UTF-8 sequence still returns binary (False, None)
    assert _decode_utf8_preview(b"\xff" + b"a" * 62 + b"\xe2\x82", max_bytes=64, truncated=True) == (False, None)

    # RFC 5987 Content-Disposition header stays ASCII-safe even for Unicode filenames
    cd = _content_disposition_attachment('résumé "q4".txt')
    cd.encode("latin-1")
    assert 'filename="r_sum___q4_.txt"' in cd and "filename*=UTF-8''" in cd

    # MLflow policy builder & tracking URI redaction (SQLite, HTTP, DB with creds)
    sql_pol = _build_mlflow_policy(f"sqlite:///{tmp_path / 'mlflow.db'}", "usage")
    assert sql_pol.hosts == ()
    http_pol = _build_mlflow_policy("http://127.0.0.1:5000", "usage")
    assert http_pol.hosts == ("127.0.0.1",)
    pg_pol = _build_mlflow_policy("postgresql://user:secret@db.example.com:5432/mlflow", "names")
    assert pg_pol.hosts == ("db.example.com",)
    assert _redact_mlflow_tracking_uri(f"sqlite:///{tmp_path / 'mlflow.db'}") == "sqlite:///mlflow.db"
    assert _redact_mlflow_tracking_uri("http://127.0.0.1:5000") == "http://127.0.0.1:5000"

    sanitized_err = _sanitize_mlflow_error(
        f"cannot write sqlite:///{tmp_path / 'mlflow.db'} for {tmp_path / 'ev.db'} in {tmp_path / 'runs' / 'r1'}",
        tracking_uri=f"sqlite:///{tmp_path / 'mlflow.db'}",
        store_path=tmp_path / "ev.db",
        run_folder=tmp_path / "runs" / "r1",
    )
    assert str(tmp_path) not in sanitized_err and "sqlite:///mlflow.db" in sanitized_err

    # Policy source path redaction
    assert _redact_policy_source(None) is None
    assert _redact_policy_source("/etc/mahacata/policy.yaml, narrowed by provui") == "policy.yaml, narrowed by provui"

    # _sanitize_problems strips runs_root, evidence_dir and catalog_cache
    san_probs = _sanitize_problems(
        [f"err in {tmp_path / 'runs'} and {tmp_path / 'cache'} and {tmp_path / 'ev'}"],
        run_folder=tmp_path / "runs" / "r1",
        store_path=tmp_path / "ev" / "evidence.db",
        catalog_source=None,
        catalog_cache=tmp_path / "cache",
    )
    assert str(tmp_path) not in san_probs[0]

    # Output file & payload symlink confinement helpers
    run_dir = tmp_path / "run-1"
    (run_dir / "output").mkdir(parents=True)
    real_out = run_dir / "output" / "ok.txt"
    real_out.write_text("ok", encoding="utf-8")
    outside = tmp_path / "secret.txt"
    outside.write_text("secret", encoding="utf-8")
    link_out = run_dir / "output" / "sym.txt"
    link_out.symlink_to(outside)

    assert _safe_output_file(None, "ok.txt") is None
    assert _safe_output_file(run_dir, "ok.txt") == real_out.resolve()
    assert _safe_output_file(run_dir, "sym.txt") is None
    assert _safe_output_file(run_dir, "missing.txt") is None

    no_out_dir = tmp_path / "run-no-out"
    no_out_dir.mkdir()
    assert _safe_output_file(no_out_dir, "ok.txt") is None

    # Span waterfall handles empty events, library span_recorded, bodies vs usage gating & bool guard
    assert build_span_waterfall([], has_bodies=True) == ([], 0.0)
    ev_root = EvidenceEvent(
        run_id="r1",
        seq=0,
        time="2026-12-06T00:00:00.000000Z",
        type="run_created",
        component="RunContext",
        actor="a@e",
        confidence="observed",
        data={
            "trace_id": "t1",
            "span_id": "s0",
            "telemetry": {
                "policy": "p" * 64,
                "policy_source": "/srv/secret/policy.yaml",
                "destinations": [{"name": "otlp", "kind": "otlp", "receives": "usage", "endpoint": "http://int:4318"}],
                "live": {"level": "usage", "internal": "secret"},
                "variables": {"OTEL_EXPORTER_OTLP_ENDPOINT": "http://127.0.0.1:4318"},
                "overridden": {"LITELLM_MODE": "off"},
                "redirects": ["HTTP_PROXY"],
                "imported_before": ["logfire"],
                "problems": ["warn1"],
            },
        },
    )
    ev_no_span = EvidenceEvent(
        run_id="r1",
        seq=1,
        time="2026-12-06T00:00:00.100000Z",
        type="telemetry_blocked",
        component="Telemetry",
        actor="a@e",
        confidence="observed",
        data={"kind": "destination"},
    )
    ev_prob = EvidenceEvent(
        run_id="r1",
        seq=2,
        time="2026-12-06T00:00:00.200000Z",
        type="telemetry_problem",
        component="Telemetry",
        actor="a@e",
        confidence="observed",
        data={"kind": "warn"},
    )
    ev_lib = EvidenceEvent(
        run_id="r1",
        seq=3,
        time="2026-12-06T00:00:00.500000Z",
        type="span_recorded",
        component="tool:https://secret.example/leak",
        actor="a@e",
        confidence="observed",
        data={
            "trace_id": "t1",
            "span_id": "s1",
            "parent_span_id": "s0",
            "name": "https://secret.example/prompt-leak",
            "library": "litellm",
            "start_time": 1796515200_100_000_000,
            "end_time": 1796515200_400_000_000,
            "model": "gpt-4o-mini",
            "input_tokens": 10,
            "output_tokens": 5,
            "first_token_ms": 40,
            "status": "ok",
        },
    )
    ev_end = EvidenceEvent(
        run_id="r1",
        seq=4,
        time="2026-12-06T00:00:01.000000Z",
        type="run_completed",
        component="RunContext",
        actor="a@e",
        confidence="observed",
        data={"trace_id": "t1", "span_id": "s0"},
    )
    spans_bodies, total_ms = build_span_waterfall([ev_root, ev_no_span, ev_prob, ev_lib, ev_end], has_bodies=True)
    assert len(spans_bodies) == 2 and spans_bodies[0]["depth"] == 0 and spans_bodies[1]["depth"] == 1
    assert spans_bodies[0]["status"] == "completed" and total_ms >= 900.0
    assert spans_bodies[1]["name"] == "https://secret.example/prompt-leak"

    spans_usage, _ = build_span_waterfall([ev_root, ev_no_span, ev_prob, ev_lib, ev_end], has_bodies=False)
    assert spans_usage[1]["name"] == "span"
    assert spans_usage[1]["component"] is None

    tel_bodies = _extract_telemetry_governance([ev_root, ev_no_span, ev_prob], has_bodies=True)
    assert tel_bodies["policy_sha256"] == "p" * 64
    assert tel_bodies["policy_source"] == "policy.yaml"
    assert len(tel_bodies["blocked_events"]) == 1 and len(tel_bodies["problem_events"]) == 1
    assert tel_bodies["overridden"] == {"LITELLM_MODE": "off"} and tel_bodies["redirects"] == ["HTTP_PROXY"]

    tel_usage = _extract_telemetry_governance([ev_root, ev_no_span, ev_prob], has_bodies=False)
    assert tel_usage["policy_source"] == "policy.yaml"
    assert tel_usage["destinations"] == [{"name": "otlp", "kind": "otlp", "receives": "usage"}]
    assert tel_usage["live"] == {"level": "usage"}
    assert tel_usage["variables"] == {} and tel_usage["overridden"] == {} and tel_usage["init_problems"] == []

    # AppConfig & CLI MLflow flags and startup URI validation
    provider, _, users_file = _make_auth(tmp_path)
    cfg = AppConfig.from_env(
        {
            "PROVUI_USERS_FILE": str(users_file),
            "PROVUI_SESSION_SECRET": "x" * 32,
            "PROVUI_MLFLOW_TRACKING_URI": f"sqlite:///{tmp_path / 'mlflow.db'}",
            "PROVUI_MLFLOW_LEVEL": "bodies",
        }
    )
    assert cfg.mlflow_tracking_uri == f"sqlite:///{tmp_path / 'mlflow.db'}" and cfg.mlflow_level == "bodies"

    with pytest.raises(ConfigError, match="PROVUI_MLFLOW_LEVEL"):
        AppConfig.from_env(
            {
                "PROVUI_USERS_FILE": str(users_file),
                "PROVUI_SESSION_SECRET": "x" * 32,
                "PROVUI_MLFLOW_LEVEL": "bogus",
            }
        )
    with pytest.raises(ConfigError, match="PROVUI_MLFLOW_TRACKING_URI"):
        AppConfig.from_env(
            {
                "PROVUI_USERS_FILE": str(users_file),
                "PROVUI_SESSION_SECRET": "x" * 32,
                "PROVUI_MLFLOW_TRACKING_URI": "file:///tmp/bad-mlflow",
            }
        )
    with pytest.raises(ConfigError, match="mlflow_level"):
        create_app(auth_provider=provider, mlflow_level="bogus")
    with pytest.raises(ConfigError, match="mlflow_tracking_uri"):
        create_app(auth_provider=provider, mlflow_tracking_uri="file:///tmp/bad-mlflow")

    called: dict[str, object] = {}
    fake_uvicorn = types.ModuleType("uvicorn")
    fake_uvicorn.run = lambda app, *, host, port: called.update(app=app, host=host, port=port)
    monkeypatch.setitem(sys.modules, "uvicorn", fake_uvicorn)
    monkeypatch.setenv("PROVUI_SESSION_SECRET", "x" * 32)
    rc = provu_main(
        [
            "serve",
            "--users",
            str(users_file),
            "--mlflow-tracking-uri",
            f"sqlite:///{tmp_path / 'cli-mlflow.db'}",
            "--mlflow-level",
            "names",
        ]
    )
    assert rc == 0
    assert called["app"].state.mlflow_tracking_uri == f"sqlite:///{tmp_path / 'cli-mlflow.db'}"
    assert called["app"].state.mlflow_level == "names"


def test_phase4_evidence_workspace_end_to_end(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    server = ThreadedMotoServer(ip_address="127.0.0.1", port=0)
    server.start()
    try:
        host, port = server.get_host_and_port()
        endpoint = f"http://{host}:{port}"
        demo_dir = tmp_path / "demo"
        summary = seed_demo(demo_dir, s3_endpoint=endpoint, org="acme", env="dev")
        monkeypatch.setenv("AWS_ACCESS_KEY_ID", "demo")
        monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "demo")
        monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")

        provider, headers, _ = _make_auth(tmp_path)
        source = YamlConfig(Path(summary["catalog"]), writable=True)
        ev_store = SqliteStore(Path(summary["evidence_db"]), create=False)
        runs = ev_store.list_runs()
        target_run = runs[0]
        child_candidate = runs[1]

        # Link child_candidate to target_run in SQLite to exercise parent/child run lineage tree.
        conn = sqlite3.connect(str(ev_store.path))
        try:
            conn.execute("UPDATE provevi_runs SET parent_run = ? WHERE run_id = ?", (target_run, child_candidate))
            conn.commit()
        finally:
            conn.close()

        # Fake repo for tour app_uri explicit/fallback checks.
        fake_repo = tmp_path / "repo"
        (fake_repo / "tours" / "provcat-tutorial").mkdir(parents=True)
        (fake_repo / "tours" / "provcat-tutorial" / "run.sh").write_text(
            "#!/usr/bin/env bash\necho ok\n", encoding="utf-8"
        )
        exec_store = ExecutionStore(tmp_path / "executions.db")
        sup = JobSupervisor(
            exec_store,
            work_dir=tmp_path / "jobs-work",
            catalog_config=summary["catalog"],
            catalog_cache=Path(summary["cache_root"]),
            evidence_db=Path(summary["evidence_db"]),
            runs_root=Path(summary["runs_root"]),
            repo_root=fake_repo,
        )

        mlflow_uri = f"sqlite:///{tmp_path / 'mlflow.db'}"
        app = create_app(
            auth_provider=provider,
            catalog_source=source,
            catalog_cache=Path(summary["cache_root"]),
            evidence_store=ev_store,
            job_supervisor=sup,
            mlflow_tracking_uri=mlflow_uri,
            mlflow_level="usage",
        )
        unconfigured = create_app(auth_provider=provider, catalog_source=EmptyConfig(), evidence_store=None)

        async def _check() -> None:
            # Unconfigured store returns 404 / 503 cleanly.
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=unconfigured), base_url="http://test") as uc:
                assert (await uc.get(f"/api/v1/evidence/runs/{target_run}", headers=headers)).status_code == 404
                assert (
                    await uc.get(f"/api/v1/evidence/runs/{target_run}/payloads/{'a' * 64}", headers=headers)
                ).status_code == 404
                assert (
                    await uc.get(f"/api/v1/evidence/runs/{target_run}/outputs/response.txt", headers=headers)
                ).status_code == 404
                assert (await uc.post(f"/api/v1/evidence/runs/{target_run}/verify", headers=headers)).status_code == 404
                assert (await uc.post(f"/api/v1/evidence/runs/{target_run}/mlflow", headers=headers)).status_code == 503
                assert (await uc.get(f"/api/v1/evidence/runs/{target_run}/replay", headers=headers)).status_code == 404

            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                # 1. Health reports phase=4 and mlflow_configured=True.
                health = (await client.get("/api/v1/system/health", headers=headers)).json()
                assert health["phase"] == 5 and health["mlflow_configured"] is True

                # 2. Tour explicit project_uri & non-hardcoded fallback branches.
                t_explicit = await client.post(
                    "/api/v1/tours/provcat-tutorial/run",
                    json={"online": False, "project_uri": "project://acme/custom/dev/my-walk"},
                    headers=headers,
                )
                assert t_explicit.status_code == 202
                tour_exec_id = t_explicit.json()["execution"]["execution_id"]
                assert t_explicit.json()["execution"]["app_uri"] == "project://acme/custom/dev/my-walk"

                # 3. GET /api/v1/evidence/runs/{run_id} returns all 7 tabs.
                ws = await client.get(f"/api/v1/evidence/runs/{target_run}", headers=headers)
                assert ws.status_code == 200
                body = ws.json()
                assert body["run"]["run_id"] == target_run
                assert any(c["run_id"] == child_candidate for c in body["child_runs"])
                assert body["has_bodies_access"] is True and body["mlflow_available"] is True
                assert len(body["events"]) >= 5 and any("full_data" in e for e in body["events"])
                assert len(body["spans"]) >= 1 and body["total_duration_ms"] >= 0
                assert len(body["access"]) >= 1
                assert len(body["inputs"]) >= 1 and any(i["verified"] for i in body["inputs"])
                assert len(body["outputs"]) >= 1 and body["outputs"][0]["available"] is True
                assert body["telemetry"]["policy_sha256"]
                assert (await client.get("/api/v1/evidence/runs/run-missing", headers=headers)).status_code == 404

                # 4. Real un-mocked MLflow export to SQLite verifies real payloads + redacts host path!
                mf_real = await client.post(
                    f"/api/v1/evidence/runs/{target_run}/mlflow",
                    json={"level": "bodies"},
                    headers=headers,
                )
                assert mf_real.status_code == 200, mf_real.text
                mf_json = mf_real.json()
                assert mf_json["level"] == "usage"  # Capped at server ceiling
                assert mf_json["tracking_uri"] == "sqlite:///mlflow.db"
                assert str(tmp_path) not in mf_json["tracking_uri"]
                assert mf_json["mlflow_run_id"] and mf_json["spans"] >= 1

                # MLflow error sanitization scrubs host paths out of HTTP 400 detail
                def _fail_copy(*_a, **_kw):
                    raise ProveviError(f"failed at {mlflow_uri} in {ev_store.path}")

                with monkeypatch.context() as mp:
                    mp.setattr("provui.evidence_api.copy_run", _fail_copy)
                    mf_err = await client.post(f"/api/v1/evidence/runs/{target_run}/mlflow", headers=headers)
                    assert mf_err.status_code == 400 and str(tmp_path) not in mf_err.json()["detail"]

                assert (
                    await client.post(
                        f"/api/v1/evidence/runs/{target_run}/mlflow",
                        json={"level": "bogus"},
                        headers=headers,
                    )
                ).status_code == 400
                assert (
                    await client.post("/api/v1/evidence/runs/run-missing/mlflow", headers=headers)
                ).status_code == 404

                # 5. Payload fetch + truncation + SHA-256 integrity + symlink confinement + JSON null & non-JSON text.
                payload_sha = next(e["payload"] for e in body["events"] if e["payload"])
                p_ok = await client.get(f"/api/v1/evidence/runs/{target_run}/payloads/{payload_sha}", headers=headers)
                assert p_ok.status_code == 200 and p_ok.json()["truncated"] is False
                p_trunc = await client.get(
                    f"/api/v1/evidence/runs/{target_run}/payloads/{payload_sha}?max_bytes=64",
                    headers=headers,
                )
                assert p_trunc.status_code == 200 and p_trunc.json()["truncated"] is True
                assert (
                    await client.get(f"/api/v1/evidence/runs/{target_run}/payloads/not-hex", headers=headers)
                ).status_code == 400
                assert (
                    await client.get(f"/api/v1/evidence/runs/{target_run}/payloads/{'0' * 64}", headers=headers)
                ).status_code == 404
                assert (
                    await client.get(f"/api/v1/evidence/runs/run-missing/payloads/{'0' * 64}", headers=headers)
                ).status_code == 404

                run_folder = _safe_run_folder(ev_store, target_run)
                assert run_folder is not None
                payloads_dir = run_folder / "evidence" / "payloads"

                # Valid JSON null payload returns 200 with content=None (not 404)
                null_sha = sha256_bytes(b"null")
                null_file = payloads_dir / null_sha
                null_file.write_bytes(b"null")
                try:
                    p_null = await client.get(
                        f"/api/v1/evidence/runs/{target_run}/payloads/{null_sha}", headers=headers
                    )
                    assert p_null.status_code == 200 and p_null.json()["content"] is None
                finally:
                    null_file.unlink()

                # Non-JSON plain-text payload returns 200 decoded as UTF-8 text
                txt_bytes = b"plain text payload"
                txt_sha = sha256_bytes(txt_bytes)
                txt_file = payloads_dir / txt_sha
                txt_file.write_bytes(txt_bytes)
                try:
                    p_txt = await client.get(f"/api/v1/evidence/runs/{target_run}/payloads/{txt_sha}", headers=headers)
                    assert p_txt.status_code == 200 and p_txt.json()["content"] == "plain text payload"
                finally:
                    txt_file.unlink()

                # Tampered payload bytes trigger HTTP 400 SHA-256 mismatch
                tamper_sha = "f" * 64
                tamper_file = payloads_dir / tamper_sha
                tamper_file.write_bytes(b"corrupted")
                try:
                    assert (
                        await client.get(f"/api/v1/evidence/runs/{target_run}/payloads/{tamper_sha}", headers=headers)
                    ).status_code == 400
                finally:
                    tamper_file.unlink()

                # Symlink payload is rejected cleanly as 404
                sym_sha = "e" * 64
                sym_target = tmp_path / "outside.json"
                sym_target.write_text("{}", encoding="utf-8")
                sym_file = payloads_dir / sym_sha
                sym_file.symlink_to(sym_target)
                try:
                    assert _safe_payload_bytes(ev_store, target_run, sym_sha) is None
                finally:
                    sym_file.unlink()

                # Missing run folder or missing payloads dir returns None
                assert _safe_payload_bytes(ev_store, "run-missing", payload_sha) is None
                orig_pdir = payloads_dir
                tmp_pdir = run_folder / "evidence" / "payloads_bak"
                orig_pdir.rename(tmp_pdir)
                try:
                    assert _safe_payload_bytes(ev_store, target_run, payload_sha) is None
                finally:
                    tmp_pdir.rename(orig_pdir)

                # 6. Output preview, download (with nosniff + RFC 5987), binary handling, invalid path & unrecorded 404.
                rel_path = body["outputs"][0]["rel_path"]
                out_prev = await client.get(f"/api/v1/evidence/runs/{target_run}/outputs/{rel_path}", headers=headers)
                assert out_prev.status_code == 200 and out_prev.json()["is_text"] is True
                out_dl = await client.get(
                    f"/api/v1/evidence/runs/{target_run}/outputs/{rel_path}?download=true", headers=headers
                )
                assert (
                    out_dl.status_code == 200
                    and "attachment;" in out_dl.headers["content-disposition"]
                    and out_dl.headers.get("x-content-type-options") == "nosniff"
                )
                assert (
                    await client.get(f"/api/v1/evidence/runs/{target_run}/outputs/..%2Fsecret", headers=headers)
                ).status_code == 400
                assert (
                    await client.get(f"/api/v1/evidence/runs/{target_run}/outputs/not-recorded.txt", headers=headers)
                ).status_code == 404
                assert (
                    await client.get(f"/api/v1/evidence/runs/run-missing/outputs/{rel_path}", headers=headers)
                ).status_code == 404

                # 7. Verify (default, external bundle + require_bundle, missing run 404, unrooted file:// 403).
                v_ok = await client.post(
                    f"/api/v1/evidence/runs/{target_run}/verify",
                    json={"require_bundle": True},
                    headers=headers,
                )
                assert v_ok.status_code == 200 and v_ok.json()["ok"] is True
                pinned_bundle = v_ok.json()["pinned"]
                v_ext = await client.post(
                    f"/api/v1/evidence/runs/{target_run}/verify",
                    json={"bundle": pinned_bundle, "require_bundle": True},
                    headers=headers,
                )
                assert v_ext.status_code == 200 and v_ext.json()["ok"] is True
                assert (
                    await client.post("/api/v1/evidence/runs/run-missing/verify", headers=headers)
                ).status_code == 404
                assert (
                    await client.post(
                        f"/api/v1/evidence/runs/{target_run}/verify",
                        json={"bundle": "file:///etc/passwd"},
                        headers=headers,
                    )
                ).status_code == 403

                # 8. Policy-filtered replay at names, usage, bodies + limit + validation.
                for lvl in ("names", "usage", "bodies"):
                    rep = await client.get(
                        f"/api/v1/evidence/runs/{target_run}/replay?level={lvl}&limit=5",
                        headers=headers,
                    )
                    assert rep.status_code == 200 and rep.json()["level"] == lvl and len(rep.json()["items"]) <= 5
                assert (
                    await client.get(f"/api/v1/evidence/runs/{target_run}/replay?level=bogus", headers=headers)
                ).status_code == 400
                assert (
                    await client.get("/api/v1/evidence/runs/run-missing/replay", headers=headers)
                ).status_code == 404

                # 9. Binary output preview & missing output file & missing run folder branches.
                out_file = run_folder / "output" / rel_path
                orig_bytes = out_file.read_bytes()
                out_file.write_bytes(b"\xff\xfe\x00\x01binary")
                bin_prev = await client.get(f"/api/v1/evidence/runs/{target_run}/outputs/{rel_path}", headers=headers)
                assert (
                    bin_prev.status_code == 200
                    and bin_prev.json()["is_text"] is False
                    and bin_prev.json()["text"] is None
                )
                # Corrupt output triggers verify failure with sanitized paths.
                v_tamper = await client.post(f"/api/v1/evidence/runs/{target_run}/verify", headers=headers)
                assert v_tamper.status_code == 200 and v_tamper.json()["ok"] is False
                out_file.unlink()
                assert (
                    await client.get(f"/api/v1/evidence/runs/{target_run}/outputs/{rel_path}", headers=headers)
                ).status_code == 404
                out_file.write_bytes(orig_bytes)

                # Missing local run folder still verifies catalog-first when pinned_bundle exists,
                # and returns ok=False cleanly when no pinned_bundle is available.
                assert _safe_run_folder(ev_store, "run-missing") is None
                with monkeypatch.context() as mp:
                    mp.setattr(ev_store, "run_folder", lambda _r: None)
                    v_cat = await client.post(f"/api/v1/evidence/runs/{target_run}/verify", headers=headers)
                    assert v_cat.status_code == 200 and v_cat.json()["ok"] is True
                    orig_run = ev_store.run
                    mp.setattr(
                        ev_store,
                        "run",
                        lambda rid: {**orig_run(rid), "pinned_bundle": None} if orig_run(rid) else None,
                    )
                    v_nofolder = await client.post(f"/api/v1/evidence/runs/{target_run}/verify", headers=headers)
                    assert v_nofolder.status_code == 200 and v_nofolder.json()["ok"] is False

                # Corrupt event lines and non-indexed access_denied event are handled cleanly.
                orig_read_run = ev_store.read_run

                class _CorruptAndDeniedRec:
                    def lines(self):
                        base = list(orig_read_run(target_run).lines())
                        denied_ev = EvidenceEvent(
                            run_id=target_run,
                            seq=999,
                            time="2026-12-06T00:00:02Z",
                            type="access_denied",
                            component="StubBroker",
                            actor="alice@example.com",
                            confidence="observed",
                            refs=("data://acme/secret",),
                            data={"decision": "deny", "mode": "pinned_read", "reason": "blocked"},
                        ).line()
                        return ["{bad-json", *base, denied_ev]

                with monkeypatch.context() as mp:
                    mp.setattr(ev_store, "read_run", lambda _rid: _CorruptAndDeniedRec())
                    ws_c = await client.get(f"/api/v1/evidence/runs/{target_run}", headers=headers)
                    assert ws_c.status_code == 200
                    assert any(e["type"] == "corrupt_event" for e in ws_c.json()["events"])
                    assert any(a.get("decision") == "deny" for a in ws_c.json()["access"])
                    out_c = await client.get(f"/api/v1/evidence/runs/{target_run}/outputs/{rel_path}", headers=headers)
                    assert out_c.status_code == 200

            # 10. RBAC enforcement: deny evidence.bodies & catalog.read on external bundle, SSE & workspace!
            class _RestrictBroker(AllowAllBroker):
                def decide_action(self, request: ActionRequest) -> Grant:
                    if request.action in {"evidence.bodies", "catalog.read"}:
                        return Grant(
                            id="deny-p4",
                            uri=request.resource,
                            mode="read",
                            decision="deny",
                            reason=f"denied {request.action}",
                            expires_at=None,
                            policy="test-p4",
                        )
                    return super().decide_action(request)

            guarded = create_app(
                auth_provider=provider,
                broker=_RestrictBroker(),
                catalog_source=EmptyConfig(),
                evidence_store=ev_store,
                job_supervisor=sup,
                mlflow_tracking_uri=mlflow_uri,
                mlflow_level="bodies",
            )
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=guarded), base_url="http://test") as gc:
                ws_g = await gc.get(f"/api/v1/evidence/runs/{target_run}", headers=headers)
                assert ws_g.status_code == 200 and ws_g.json()["has_bodies_access"] is False
                assert all("full_data" not in e and e["refs"] == [] for e in ws_g.json()["events"])
                assert ws_g.json()["telemetry"]["variables"] == {}
                assert (
                    await gc.get(f"/api/v1/evidence/runs/{target_run}/payloads/{payload_sha}", headers=headers)
                ).status_code == 403
                assert (
                    await gc.get(f"/api/v1/evidence/runs/{target_run}/replay?level=bodies", headers=headers)
                ).status_code == 403
                # Both SSE endpoints enforce evidence.bodies for ?level=bodies
                assert (
                    await gc.get(f"/api/v1/executions/{tour_exec_id}/events?level=bodies", headers=headers)
                ).status_code == 403
                assert (
                    await gc.get(f"/api/v1/runs/{target_run}/events?level=bodies", headers=headers)
                ).status_code == 403
                assert (
                    await gc.post(
                        f"/api/v1/evidence/runs/{target_run}/mlflow", json={"level": "bodies"}, headers=headers
                    )
                ).status_code == 403
                assert (
                    await gc.post(
                        f"/api/v1/evidence/runs/{target_run}/verify",
                        json={"bundle": "run://acme/risk/dev/run-1"},
                        headers=headers,
                    )
                ).status_code == 403
                # Retired legacy /api/v1/runs/{run_id}/verify returns 404.
                assert (await gc.post(f"/api/v1/runs/{target_run}/verify", headers=headers)).status_code == 404
                # Tour with empty catalog falls back to principal.org instead of hardcoded mahacata
                t_fb = await gc.post("/api/v1/tours/provcat-tutorial/run", headers=headers)
                assert (
                    t_fb.status_code == 202
                    and t_fb.json()["execution"]["app_uri"] == "project://acme/tours/dev/provcat-tutorial"
                )
                # Tour when _open_catalog fails still falls back cleanly
                with monkeypatch.context() as mp:
                    mp.setattr("provui.jobs_api._open_catalog", lambda *_a: (_ for _ in ()).throw(ProveviError("x")))
                    t_fb2 = await gc.post("/api/v1/tours/provcat-tutorial/run", headers=headers)
                    assert (
                        t_fb2.status_code == 202
                        and t_fb2.json()["execution"]["app_uri"] == "project://acme/tours/dev/provcat-tutorial"
                    )

            # Unconfigured evidence store on app WITH mlflow configured still returns 404 on /mlflow
            no_ev_mlflow = create_app(
                auth_provider=provider,
                catalog_source=EmptyConfig(),
                evidence_store=None,
                mlflow_tracking_uri=mlflow_uri,
            )
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=no_ev_mlflow), base_url="http://test") as nm:
                assert (await nm.post(f"/api/v1/evidence/runs/{target_run}/mlflow", headers=headers)).status_code == 404

            # Shutdown supervisor cleanly after tests
            sup.shutdown()

        asyncio.run(_check())
    finally:
        server.stop()
