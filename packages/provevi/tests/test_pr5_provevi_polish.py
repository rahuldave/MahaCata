"""Regression tests for PR 5 provevi polish: payload basename guard and CLI --store overrides."""

from __future__ import annotations

from pathlib import Path

import pytest
from provevi import SqliteStore, sha256_bytes
from provevi.cli import main as prove_main
from provevi.sqlite import connect as sqlite_connect
from provrun import AgentSpec
from provrun.evidence import EvidenceRecorder


def test_sqlite_payload_location_basename_guard_and_cli_store_overrides(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Reject tampered provevi_payloads.location basename mismatches and accept --store on telemetry/ui."""
    db_path = tmp_path / "evidence.db"
    store = SqliteStore(db_path)

    ev_dir = tmp_path / "runs" / "r_pay" / "evidence"
    ev_dir.mkdir(parents=True)
    rec = EvidenceRecorder("r_pay", "alice", ev_dir, store=store)
    spec = AgentSpec(name="a1", backend="mock", model="mock", prompt="hi")
    rec.emit("run_created", "runner", data={"org": "acme", "domain": "fin", "env": "dev", "spec": spec.to_dict()})
    rec.emit("run_completed", "runner", data={"status": "completed"})
    rec.close()

    # Tamper provevi_payloads with a location whose basename != sha256 and remove run folder so fallback runs
    secret_file = tmp_path / "secret_notes.txt"
    secret_file.write_text("do-not-read", encoding="utf-8")
    fake_sha = sha256_bytes(b"other-bytes")
    conn = sqlite_connect(db_path)
    try:
        conn.execute(
            "INSERT INTO provevi_payloads (run_id, sha256, size, location) VALUES (?, ?, ?, ?)",
            ("r_pay", fake_sha, 11, str(secret_file)),
        )
        conn.commit()
    finally:
        conn.close()

    run_rec = store.read_run("r_pay")
    run_rec.folder = None  # exercise location-column fallback path
    assert run_rec.payload_digest(fake_sha) is None
    assert run_rec.payload_bytes(fake_sha) is None

    # CLI --store override works on both `prove telemetry` and `prove ui`
    rc_tel = prove_main(["telemetry", "r_pay", "--store", f"sqlite:///{db_path}"])
    assert rc_tel == 0
    assert "no blocked attempts" in capsys.readouterr().out

    seen_ui_cmd: list[list[str]] = []
    monkeypatch.setattr("shutil.which", lambda _cmd: "/usr/bin/mlflow")
    monkeypatch.setattr(
        "subprocess.call",
        lambda cmd, env=None: (seen_ui_cmd.append(list(cmd)), 0)[1],
    )
    rc_ui = prove_main(["ui", "--store", f"sqlite:///{db_path}", "--port", "5123"])
    assert rc_ui == 0
    assert seen_ui_cmd and "5123" in seen_ui_cmd[0]
