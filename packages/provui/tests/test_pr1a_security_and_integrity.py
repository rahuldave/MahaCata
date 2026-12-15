"""Regression tests for PR 1A: provui ACL hardening and provcat/provevi data integrity."""

from __future__ import annotations

import contextlib
import hashlib
import json
import os
from pathlib import Path
from typing import Any

import httpx
import pytest

from provcat import Catalog, ConfigError, StoreError, YamlConfig
from provevi import SqliteStore
from provevi.experiments import _commit_if_supported
from provevi.live import _FallbackRecord
from provevi.profiles import resolve_profile
from provevi.sqlite import SqliteRecord
from provevi.store import RunRecord
from provrun.access import Grant
from provrun.evidence import EvidenceRecorder
from provui.app import AppConfig, _build_app_from_config
from provui.broker import ActionRequest, AllowAllBroker
from provui.evidence_api import _has_symlinked_local_payload, _safe_payload_bytes
from provui.jobs_api import _sanitize_body_value


class _SelectiveBroker(AllowAllBroker):
    """Test PermissionBroker denying configured (action, resource_matcher) pairs."""

    def __init__(
        self,
        deny_rules: list[tuple[str, str]],
        exact_deny_rules: list[tuple[str, str]] | None = None,
    ) -> None:
        super().__init__()
        self._deny = deny_rules
        self._exact_deny = set(exact_deny_rules or ())

    def decide_action(self, request: ActionRequest) -> Grant:
        if (request.action, request.resource) in self._exact_deny:
            return Grant(
                id="deny-exact-test",
                uri=request.resource,
                mode=request.action,
                decision="deny",
                policy="test-deny-exact",
                expires_at=None,
                reason=f"denied exact {request.action} on {request.resource}",
            )
        for act, needle in self._deny:
            if request.action == act and needle in request.resource:
                return Grant(
                    id="deny-test",
                    uri=request.resource,
                    mode=request.action,
                    decision="deny",
                    policy="test-deny",
                    expires_at=None,
                    reason=f"denied {act} on {request.resource}",
                )
        return super().decide_action(request)


def _write_basic_provcat(tmp_path: Path) -> Path:
    store_root = tmp_path / "store"
    store_root.mkdir(parents=True, exist_ok=True)
    cfg = tmp_path / "provcat.yaml"
    cfg.write_text(
        f"stores:\n"
        f"  local:\n"
        f"    driver: file\n"
        f"    root: {store_root}\n"
        f"schemes:\n"
        f"  data:\n"
        f"    parts: [org, domain, env]\n"
        f"    rest: path\n"
        f"    target: local:///{{org}}/{{domain}}/{{env}}/data/{{path}}\n"
        f"  experiment:\n"
        f"    parts: [org, domain, env, project, name]\n"
        f"    rest: path\n"
        f"    target: local:///{{org}}/{{domain}}/{{env}}/experiments/{{project}}/{{name}}/{{path}}\n"
        f"  model:\n"
        f"    parts: [org, domain, env, provider, name]\n"
        f"    rest: path\n"
        f"    target: local:///{{org}}/{{domain}}/{{env}}/models/{{provider}}/{{name}}/{{path}}\n"
        f"  prompt:\n"
        f"    parts: [org, domain, env, name]\n"
        f"    rest: path\n"
        f"    target: local:///{{org}}/{{domain}}/{{env}}/prompts/{{name}}/{{path}}\n",
        encoding="utf-8",
    )
    return cfg


def _write_users(tmp_path: Path) -> Path:
    from provui.auth import hash_password

    users = tmp_path / "users.yaml"
    pw_hash = hash_password("alice-pass-123")
    users.write_text(
        f"users:\n"
        f"  - id: alice\n"
        f"    actor: alice@acme.example\n"
        f"    display_name: Alice\n"
        f"    password_hash: {pw_hash}\n"
        f"    org: acme\n"
        f"    roles: [researcher]\n",
        encoding="utf-8",
    )
    return users


def _seed_run(
    store: SqliteStore,
    runs_root: Path,
    run_id: str,
    *,
    org: str = "acme",
    input_uri: str = "data://acme/finance/dev/shared.csv",
    role: str | None = None,
    model_pinned: str | None = None,
    prompt_pinned: str | None = None,
    experiment_uri: str | None = None,
) -> str:
    ev_dir = runs_root / run_id / "evidence"
    ev_dir.mkdir(parents=True, exist_ok=True)
    rec = EvidenceRecorder(run_id, "alice", ev_dir, store=store)
    rc_data: dict[str, Any] = {
        "org": org,
        "domain": "finance",
        "env": "dev",
        "agent": "agent-a",
        "model": "gpt-4o-mini",
    }
    if model_pinned:
        rc_data["model_pinned"] = model_pinned
    if prompt_pinned:
        rc_data["prompt_pinned"] = prompt_pinned
    if experiment_uri:
        rc_data["experiment"] = experiment_uri
    rec.emit("run_created", "provrun", data=rc_data)
    inp_data: dict[str, Any] = {
        "uri": input_uri,
        "pinned": f"{input_uri}?at=commit:aaaa1111",
        "sha256": "a" * 64,
        "agent_path": "/paged/aaaa" if role == "paged" else "/input/shared.csv",
    }
    if role is not None:
        inp_data["role"] = role
    rec.emit("input_staged", "provrun", data=inp_data, refs=[input_uri])
    ev = rec.emit(
        "model_called",
        "provrun",
        data={"model": "gpt-4o-mini"},
        payload=json.dumps({"text": f"answer for {run_id}"}),
    )
    rec.emit("run_completed", "provrun", data={"status": "completed"})
    rec.close()
    assert ev is not None and isinstance(ev.payload, str)
    return ev.payload


def test_yaml_config_save_atomic_backup_mode_and_symlink_guard(tmp_path: Path) -> None:
    """YamlConfig.save rejects symlinked .bak targets and preserves file mode atomically."""
    cfg_path = tmp_path / "provcat.yaml"
    cfg_path.write_text("stores: {}\n", encoding="utf-8")
    os.chmod(cfg_path, 0o640)
    src = YamlConfig(cfg_path, writable=True)

    # Normal save creates .bak atomically with preserved 0o640 mode.
    src.save({"stores": {"s1": {"driver": "file", "root": str(tmp_path / "r1")}}})
    bak_path = tmp_path / "provcat.yaml.bak"
    assert bak_path.is_file() and not bak_path.is_symlink()
    assert (os.stat(bak_path).st_mode & 0o777) == 0o640
    assert (os.stat(cfg_path).st_mode & 0o777) == 0o640

    # Replace .bak with a symlink -> save MUST refuse instead of clobbering target.
    victim = tmp_path / "victim.txt"
    victim.write_text("precious", encoding="utf-8")
    bak_path.unlink()
    bak_path.symlink_to(victim)
    with pytest.raises(ConfigError, match="symbolic link backup"):
        src.save({"stores": {"s2": {"driver": "file", "root": str(tmp_path / "r2")}}})
    assert victim.read_text(encoding="utf-8") == "precious"


def test_experiments_commit_if_supported_propagates_real_store_errors() -> None:
    """_commit_if_supported falls back on unversioned stores but re-raises real StoreErrors."""

    class _FakeCat:
        def __init__(self, exc: Exception, pin_val: str | Exception | None = None) -> None:
            self._exc = exc
            self._pin_val = pin_val

        def commit(self, uri: str, message: str) -> str:
            raise self._exc

        def pin(self, uri: str) -> str:
            if isinstance(self._pin_val, Exception):
                raise self._pin_val
            return str(self._pin_val)

    assert (
        _commit_if_supported(
            _FakeCat(NotImplementedError("no commits")),  # type: ignore[arg-type]
            "experiment://acme/d/dev/p/e",
            "msg",
            fallback_uri="experiment://acme/d/dev/p/e/experiment.yaml",
        )
        == "experiment://acme/d/dev/p/e/experiment.yaml"
    )
    assert (
        _commit_if_supported(
            _FakeCat(StoreError("store local (file) has no commits")),  # type: ignore[arg-type]
            "experiment://acme/d/dev/p/e",
            "msg",
            fallback_uri="experiment://acme/d/dev/p/e/experiment.yaml",
        )
        == "experiment://acme/d/dev/p/e/experiment.yaml"
    )
    assert (
        _commit_if_supported(
            _FakeCat(StoreError("nothing to commit"), pin_val="local:///x?at=commit:abc123"),  # type: ignore[arg-type]
            "experiment://acme/d/dev/p/e",
            "msg",
            fallback_uri="experiment://acme/d/dev/p/e/experiment.yaml",
        )
        == "experiment://acme/d/dev/p/e?at=commit:abc123"
    )
    assert (
        _commit_if_supported(
            _FakeCat(StoreError("no changes"), pin_val="experiment://acme/d/dev/p/e"),  # type: ignore[arg-type]
            "experiment://acme/d/dev/p/e",
            "msg",
            fallback_uri="experiment://acme/d/dev/p/e/experiment.yaml",
        )
        == "experiment://acme/d/dev/p/e"
    )
    assert (
        _commit_if_supported(
            _FakeCat(StoreError("nothing to commit"), pin_val=StoreError("unpinned")),  # type: ignore[arg-type]
            "experiment://acme/d/dev/p/e",
            "msg",
            fallback_uri="experiment://acme/d/dev/p/e/experiment.yaml",
        )
        == "experiment://acme/d/dev/p/e/experiment.yaml"
    )
    assert (
        _commit_if_supported(
            _FakeCat(StoreError("no files to commit")),  # type: ignore[arg-type]
            "experiment://acme/d/dev/p/e",
            "msg",
            fallback_uri="experiment://acme/d/dev/p/e/experiment.yaml",
        )
        == "experiment://acme/d/dev/p/e/experiment.yaml"
    )
    with pytest.raises(StoreError, match="S3 503"):
        _commit_if_supported(
            _FakeCat(StoreError("S3 503 slow down")),  # type: ignore[arg-type]
            "experiment://acme/d/dev/p/e",
            "msg",
            fallback_uri="experiment://acme/d/dev/p/e/experiment.yaml",
        )


def test_profile_delegation_section_and_control_loosening() -> None:
    """provevi.profiles accepts delegation section and warns when delegation controls loosen."""
    parent = {
        "api_version": "mahacata/v1",
        "kind": "Profile",
        "delegation": {
            "enabled": False,
            "max_depth": 1,
            "max_fanout": 2,
            "max_budget_usd": 0.5,
        },
    }
    child = {
        "api_version": "mahacata/v1",
        "kind": "Profile",
        "delegation": {
            "enabled": True,
            "max_depth": 4,
            "max_fanout": 10,
            "max_budget_usd": 5.0,
        },
    }
    res = resolve_profile(child, parent)
    assert res.resolved["delegation"]["enabled"] is True
    joined = "\n".join(res.warnings)
    assert "delegation.enabled loosened" in joined
    assert "delegation.max_depth raised" in joined
    assert "delegation.max_fanout raised" in joined
    assert "delegation.max_budget_usd raised" in joined


def test_fallback_record_and_sqlite_record_payload_guards(tmp_path: Path) -> None:
    """_FallbackRecord validates run_id and SHA-256; SqliteRecord.payload_digest rejects symlinks."""
    runs_root = tmp_path / "runs"
    store = SqliteStore(tmp_path / "ev.db", create=True)
    sha = _seed_run(store, runs_root, "run-ok")

    class _EmptyRecord(RunRecord):
        def lines(self) -> list[str]:
            return []

        def manifest_bytes(self) -> bytes | None:
            return None

        def payload_digest(self, name: str) -> str | None:
            return None

        def payload_files(self) -> tuple[set[str], list[str]]:
            return set(), []

        def payload_bytes(self, name: str) -> bytes | None:
            return None

    # Path traversal run_id rejected.
    bad_rec = _FallbackRecord(_EmptyRecord(), "../escape", runs_root=runs_root)
    assert bad_rec.payload_bytes(sha) is None

    # Valid fallback returns verified payload bytes; tampered bytes return None on payload_bytes
    # while payload_digest still reports the actual tampered digest.
    ok_rec = _FallbackRecord(_EmptyRecord(), "run-ok", runs_root=runs_root)
    assert ok_rec.payload_bytes(sha) is not None
    payload_file = runs_root / "run-ok" / "evidence" / "payloads" / sha
    payload_file.write_bytes(b"tampered-bytes")
    tampered_rec = _FallbackRecord(_EmptyRecord(), "run-ok", runs_root=runs_root)
    assert tampered_rec.payload_bytes(sha) is None
    assert tampered_rec.payload_digest(sha) == hashlib.sha256(b"tampered-bytes").hexdigest()

    # SqliteRecord.payload_digest rejects symlinked payload files and bad names.
    rec_sql = SqliteRecord(store, "run-ok", folder=runs_root / "run-ok" / "evidence")
    assert rec_sql.payload_digest("../bad") is None
    victim = tmp_path / "secret.txt"
    victim.write_text("host-secret", encoding="utf-8")
    payload_file.unlink()
    payload_file.symlink_to(victim)
    assert rec_sql.payload_digest(sha) is None
    rec_sql_nofolder = SqliteRecord(store, "run-ok")
    assert rec_sql_nofolder.payload_digest(sha) is None


def test_sanitize_body_value_redacts_headers_extra_body_and_url_userinfo() -> None:
    """_sanitize_body_value scrubs headers, extra_body, and embedded URL credentials."""
    raw = {
        "headers": {"X-Custom": "val"},
        "extra_headers": {"Authorization": "Bearer abc"},
        "extra_body": {"private": "x"},
        "endpoint": "https://user:supersecret@api.example.com/v1",
        "nested": ["postgres://admin:pw123@db.internal:5432/app"],
    }
    clean = _sanitize_body_value(raw)
    assert clean["headers"] == "***"
    assert clean["extra_headers"] == "***"
    assert clean["extra_body"] == "***"
    assert clean["endpoint"] == "https://***@api.example.com/v1"
    assert clean["nested"] == ["postgres://***@db.internal:5432/app"]


def test_provui_lineage_eval_evidence_noun_and_locked_config_acl(tmp_path: Path) -> None:
    """Exercise lineage ACL + role, eval_api redaction, evidence_api symlink error, noun_api tenant, & locked saves."""
    cfg_path = _write_basic_provcat(tmp_path)
    users_path = _write_users(tmp_path)
    ev_db = tmp_path / "evidence.db"
    exec_db = tmp_path / "executions.db"
    runs_root = tmp_path / "runs"

    store = SqliteStore(ev_db, create=True)
    shared_uri = "data://acme/finance/dev/shared.csv"
    exp_uri = "experiment://acme/finance/dev/proj/exp1"
    model_uri = "model://acme/finance/dev/openai/secret-model?at=commit:1111"
    prompt_uri = "prompt://acme/finance/dev/secret-prompt?at=commit:2222"

    sha_ok = _seed_run(
        store,
        runs_root,
        "run-allowed",
        input_uri=shared_uri,
        role="paged",
        model_pinned=model_uri,
        prompt_pinned=prompt_uri,
        experiment_uri=exp_uri,
    )
    _seed_run(store, runs_root, "run-denied", org="other", input_uri=shared_uri)
    _seed_run(store, runs_root, "run-judge-denied", org="other", input_uri="data://acme/finance/dev/judge.csv")
    _seed_run(store, runs_root, "run-judge-ok", org="acme", input_uri="data://acme/finance/dev/judge.csv")

    store.record_assessment(
        target_kind="run",
        target_id="run-allowed",
        name="quality",
        value=1.0,
        source="judge",
        created_by="j1",
        metadata={"judge_run_id": "run-judge-denied"},
    )
    store.record_assessment(
        target_kind="run",
        target_id="run-allowed",
        name="quality2",
        value=1.0,
        source="judge",
        created_by="j2",
        metadata={"judge_run_id": "run-judge-ok"},
    )

    # Seed an experiment YAML in the catalog so noun_api list/show_experiment exercises tenant catalog opening.
    cat = Catalog.open(YamlConfig(cfg_path, writable=True))
    cat.put(f"{exp_uri}/experiment.yaml", b"name: exp1\nproject: project://acme/finance/dev/proj\n")

    broker = _SelectiveBroker(
        [
            ("evidence.read", "run-denied"),
            ("run.read", "run-denied"),
            ("evidence.read", "run-judge-denied"),
            ("catalog.read", "secret-prompt"),
        ],
        # Exact file-URI denial proves list_eval_runs expands folder-pinned model_pinned to model.yaml.
        exact_deny_rules=[("catalog.read", "model://acme/finance/dev/openai/secret-model/model.yaml")],
    )
    app = _build_app_from_config(
        AppConfig(
            catalog_config=str(cfg_path),
            catalog_writable=True,
            evidence_db=ev_db,
            executions_db=exec_db,
            runs_root=runs_root,
            users_file=users_path,
            session_secret="pr1a-test-secret-0123456789abcdef",
        )
    )
    app.state.broker = broker

    # Wrap catalog_source.locked() to prove catalog_api web writes acquire the cross-process lock.
    lock_calls = 0
    orig_locked = app.state.catalog_source.locked

    @contextlib.contextmanager
    def _counting_locked():
        nonlocal lock_calls
        lock_calls += 1
        with orig_locked():
            yield

    app.state.catalog_source.locked = _counting_locked

    import asyncio

    async def _run() -> None:
        async with app.router.lifespan_context(app):
            tr = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(base_url="http://provui.test", transport=tr) as client:
                tok = (
                    await client.post("/auth/token", json={"username": "alice", "password": "alice-pass-123"})
                ).json()["access_token"]
                hdrs = {"Authorization": f"Bearer {tok}"}

                # 1. GET /api/v1/evidence/lineage filters out run-denied and preserves role="paged".
                lin = await client.get("/api/v1/evidence/lineage", params={"uri": shared_uri}, headers=hdrs)
                assert lin.status_code == 200
                lin_body = lin.json()
                assert [r["run_id"] for r in lin_body["runs"]] == ["run-allowed"]
                assert lin_body["runs"][0]["inputs"][0]["role"] == "paged"

                # 2. GET /api/v1/evals/runs redacts model_pinned & prompt_pinned when catalog.read is denied.
                eruns = await client.get("/api/v1/evals/runs", params={"experiment": exp_uri}, headers=hdrs)
                assert eruns.status_code == 200
                row_allowed = next(r for r in eruns.json()["runs"] if r["run_id"] == "run-allowed")
                assert row_allowed["model_pinned"] is None
                assert row_allowed["prompt_pinned"] is None

                # 3. GET /api/v1/evals/traces filters out run-judge-denied from judge_run_ids.
                etraces = await client.get("/api/v1/evals/traces", params={"experiment": exp_uri}, headers=hdrs)
                assert etraces.status_code == 200
                tr_allowed = next(t for t in etraces.json()["traces"] if t["run_id"] == "run-allowed")
                assert tr_allowed["judge_run_ids"] == ["run-judge-ok"]

                # 4. noun_api list/show experiments succeeds with tenant-resolved catalog.
                exps = await client.get("/api/v1/experiments", headers=hdrs)
                assert exps.status_code == 200
                exp_show = await client.get("/api/v1/experiments/show", params={"uri": exp_uri}, headers=hdrs)
                assert exp_show.status_code == 200

                # 5. catalog_api config mutation acquires source.locked().
                add_el = await client.post(
                    "/api/v1/catalog/elements",
                    json={"kind": "entry", "prefix": "data://acme/x", "target": "local:///acme/x"},
                    headers=hdrs,
                )
                assert add_el.status_code == 200
                del_el = await client.delete(
                    "/api/v1/catalog/elements",
                    params={"kind": "entry", "uri": "data://acme/x"},
                    headers=hdrs,
                )
                assert del_el.status_code == 200
                assert lock_calls >= 2

                # 6. evidence_api _safe_payload_bytes rejects symlinked local payload (HTTP 400) instead of fallback.
                victim = tmp_path / "host_secret.txt"
                victim.write_text("leaked", encoding="utf-8")
                p_file = runs_root / "run-allowed" / "evidence" / "payloads" / sha_ok
                p_file.unlink()
                p_file.symlink_to(victim)
                pay_resp = await client.get(f"/api/v1/evidence/runs/run-allowed/payloads/{sha_ok}", headers=hdrs)
                assert pay_resp.status_code == 400
                assert "symlink" in pay_resp.json()["detail"].lower()

    asyncio.run(_run())


def test_evidence_api_symlink_ancestors_and_custom_non_folder_store(tmp_path: Path) -> None:
    """Catch run/evidence/payloads symlinks and support non-folder QueryableEvidenceStores."""
    sha = hashlib.sha256(b"hello").hexdigest()

    class _InlineStore:
        def run_folder(self, run_id: str) -> Path | None:
            return None

        def uses_external_payloads(self) -> bool:
            return False

        def read_run(self, run_id: str, folder: Path | None = None) -> Any:
            class _Rec:
                def payload_bytes(self, name: str) -> bytes | None:
                    return b"hello" if name == sha else None

            return _Rec()

        def run(self, run_id: str) -> dict[str, Any] | None:
            return {"run_id": run_id}

    assert _safe_payload_bytes(_InlineStore(), "r1", sha) == b"hello"  # type: ignore[arg-type]

    # Exercise symlink checks on run_dir, evidence dir, and payloads dir.
    runs_root = tmp_path / "runs"
    runs_root.mkdir()
    real_dir = tmp_path / "real"
    real_dir.mkdir()
    (runs_root / "r_sym").symlink_to(real_dir)
    assert _has_symlinked_local_payload(_InlineStore(), "r_sym", sha, runs_root=runs_root) is True  # type: ignore[arg-type]

    (runs_root / "r_ev").mkdir()
    (runs_root / "r_ev" / "evidence").symlink_to(real_dir)
    assert _has_symlinked_local_payload(_InlineStore(), "r_ev", sha, runs_root=runs_root) is True  # type: ignore[arg-type]

    (runs_root / "r_pay" / "evidence").mkdir(parents=True)
    (runs_root / "r_pay" / "evidence" / "payloads").symlink_to(real_dir)
    assert _has_symlinked_local_payload(_InlineStore(), "r_pay", sha, runs_root=runs_root) is True  # type: ignore[arg-type]


def test_delete_catalog_element_dry_run_on_readonly_config_dir(tmp_path: Path) -> None:
    """delete_catalog_element(dry_run=True) works on a read-only config directory without creating .lock."""
    ro_dir = tmp_path / "ro_cfg"
    ro_dir.mkdir()
    cfg_path = ro_dir / "provcat.yaml"
    cfg_path.write_text(
        f"stores:\n"
        f"  local:\n"
        f"    driver: file\n"
        f"    root: {tmp_path / 'store'}\n"
        f"entries:\n"
        f"  data://acme/ro:\n"
        f"    target: local:///acme/ro\n",
        encoding="utf-8",
    )
    users_path = _write_users(tmp_path)
    app = _build_app_from_config(
        AppConfig(
            catalog_config=str(cfg_path),
            catalog_writable=False,
            users_file=users_path,
            session_secret="pr1a-ro-secret-0123456789abcdef",
        )
    )
    os.chmod(ro_dir, 0o555)
    try:
        import asyncio

        async def _check_ro() -> None:
            async with app.router.lifespan_context(app):
                tr = httpx.ASGITransport(app=app)
                async with httpx.AsyncClient(base_url="http://provui.test", transport=tr) as client:
                    tok = (
                        await client.post("/auth/token", json={"username": "alice", "password": "alice-pass-123"})
                    ).json()["access_token"]
                    resp = await client.delete(
                        "/api/v1/catalog/elements",
                        params={"kind": "entry", "uri": "data://acme/ro", "dry_run": "true"},
                        headers={"Authorization": f"Bearer {tok}"},
                    )
                    assert resp.status_code == 200
                    assert resp.json()["dry_run"] is True
                    assert not (ro_dir / "provcat.yaml.lock").exists()

        asyncio.run(_check_ro())
    finally:
        os.chmod(ro_dir, 0o755)
