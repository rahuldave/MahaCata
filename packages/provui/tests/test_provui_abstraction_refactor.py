"""Unit tests for provui Store-driven worker env allowlists and Backend judge capabilities."""

from __future__ import annotations

from pathlib import Path

from provcat.stores import DRIVERS
from provcat.stores.local import LocalStore
from provrun.backends import judge_backends
from provui.catalog_api import _is_unrooted_file_store, _store_boundary, _store_capabilities
from provui.jobs import JobSupervisor
from provui.worker import _ALLOWED_JUDGE_BACKENDS, _BlockedFileStore, _is_unrooted_file


def test_storage_env_allowlist_reads_store_worker_env_keys(tmp_path: Path) -> None:
    """JobSupervisor._storage_env_allowlist derives env keys dynamically from provcat.stores.DRIVERS."""
    cfg = tmp_path / "catalog.yaml"
    cfg.write_text(
        """
stores:
  s3_store:
    driver: s3
    bucket: demo
  gcs_store:
    driver: gcs
    bucket: demo-gcs
  az_store:
    driver: azure
    container: demo-az
  gh_store:
    driver: github
    owner: acme
    repo: assets
  hf_store:
    driver: hf
    repo_id: acme/data
  lake_store:
    driver: lakefs
    bucket: demo-lake
""",
        encoding="utf-8",
    )
    sup = JobSupervisor(
        work_dir=tmp_path / "work",
        catalog_config=str(cfg),
    )
    keys = set(sup._storage_env_allowlist())
    for drv_name in ("s3", "gcs", "azure", "github", "hf", "lakefs"):
        for expected_key in DRIVERS[drv_name].worker_env_keys:
            assert expected_key in keys


def test_judge_backends_and_local_file_store_capabilities(tmp_path: Path) -> None:
    """provui judge backend allowlist and local store guards delegate to provrun/provcat capabilities."""
    assert _ALLOWED_JUDGE_BACKENDS == judge_backends()

    blocked = _BlockedFileStore("unrooted", {})
    assert blocked.is_local_file is True
    assert _is_unrooted_file(blocked) is True
    assert _is_unrooted_file_store(blocked) is True
    assert "unrooted" in _store_boundary(blocked)

    plain_rooted = LocalStore("rooted", {"root": str(tmp_path), "versioned": False})
    assert _is_unrooted_file(plain_rooted) is False
    assert _is_unrooted_file_store(plain_rooted) is False
    assert _store_capabilities(plain_rooted)["supports_commits"] is False
    assert _store_boundary(plain_rooted) == "rooted local folder"

    ver_rooted = LocalStore("ver_rooted", {"root": str(tmp_path / "ver")})
    assert _store_capabilities(ver_rooted)["supports_commits"] is True

    from provui.catalog_api import _local_store_roots

    class _MixedRawSource:
        def raw(self) -> dict[str, object]:
            return {"stores": {"bad": "not-a-mapping", "good": {"driver": "file", "root": str(tmp_path)}}}

    roots = _local_store_roots(source=_MixedRawSource())  # type: ignore[arg-type]
    assert str(tmp_path) in roots


def test_dynamic_store_worker_env_keys_credential_ref_and_dotted_profile_paths(tmp_path: Path) -> None:
    """Verify dynamic store env keys, CREDENTIAL_REF_RE schemes, and dotted strict profile paths."""
    import pytest

    from provcat.shared import CREDENTIAL_REF_RE, VALID_CREDENTIAL_SCHEMES
    from provcat.stores import DRIVERS
    from provevi import ProveviError, resolve_profile

    # 1. Dynamic options for Azure, GitHub, HF, and LakeFS AWS+LAKEFS keys
    assert "CUSTOM_AZ_CONN" in DRIVERS["azure"].worker_env_keys_for_options({"connection_string_env": "CUSTOM_AZ_CONN"})
    assert "BAD KEY" not in DRIVERS["azure"].worker_env_keys_for_options({"connection_string_env": "BAD KEY"})
    assert "CORP_GH_TOK" in DRIVERS["github"].worker_env_keys_for_options({"token_env": ["CORP_GH_TOK", "1BAD"]})
    assert "1BAD" not in DRIVERS["github"].worker_env_keys_for_options({"token_env": ["CORP_GH_TOK", "1BAD"]})
    assert "CORP_HF_TOK" in DRIVERS["hf"].worker_env_keys_for_options({"token_env": ["CORP_HF_TOK"]})
    for k in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "LAKEFS_ACCESS_KEY_ID"):
        assert k in DRIVERS["lakefs"].worker_env_keys_for_options({})

    cfg = tmp_path / "dynamic_cat.yaml"
    cfg.write_text(
        """
stores:
  az_dyn:
    driver: azure
    connection_string_env: MY_AZURE_CONN
  gh_dyn:
    driver: github
    token_env: [MY_GH_TOK]
  hf_dyn:
    driver: hf
    token_env: [MY_HF_TOK]
  lake_dyn:
    driver: lakefs
  ignored_non_mapping: "not-a-dict"
""",
        encoding="utf-8",
    )
    sup = JobSupervisor(work_dir=tmp_path / "work_dyn", catalog_config=str(cfg))
    keys = set(sup._storage_env_allowlist())
    assert {"MY_AZURE_CONN", "MY_GH_TOK", "MY_HF_TOK", "AWS_ACCESS_KEY_ID", "LAKEFS_ACCESS_KEY_ID"} <= keys

    # Dynamic store options must never leak LLM/app/control secrets or cross-tenant custom storage keys
    cfg_sec = tmp_path / "sec_cat.yaml"
    cfg_sec.write_text(
        """
stores:
  az_bad:
    driver: azure
    connection_string_env: ANTHROPIC_API_KEY
  gh_bad:
    driver: github
    token_env:
      - OPENAI_API_KEY
      - PROVRUN_BROKER_TOKEN
      - GOOGLE_API_KEY
      - CUSTOM_SECRET
      - AWS_SECRET_ACCESS_KEY
      - LITELLM_MASTER_KEY
      - PROVEVI_SECRET_URL
      - MLFLOW_TRACKING_TOKEN
      - GOOD_GH_TOK
  bad_root: "not-a-dict"
admin:
  stores:
    azure:
      connection_string_env: ADMIN_AZ_CONN
tenants:
  acme:
    stores:
      az_acme:
        driver: azure
        connection_string_env: ACME_AZ_CONN
      bad_acme: "not-a-dict"
  other:
    stores:
      az_steal:
        driver: azure
        connection_string_env: ACME_AZ_CONN
      az_steal_admin:
        driver: azure
        connection_string_env: ADMIN_AZ_CONN
      gh_other:
        driver: github
        token_env: [OTHER_GH_TOK]
""",
        encoding="utf-8",
    )
    sup_sec = JobSupervisor(work_dir=tmp_path / "work_sec", catalog_config=str(cfg_sec))
    root_keys = set(sup_sec._storage_env_allowlist())
    assert "GOOD_GH_TOK" in root_keys and "ADMIN_AZ_CONN" in root_keys
    for forbidden in (
        "OPENAI_API_KEY",
        "ANTHROPIC_API_KEY",
        "PROVRUN_BROKER_TOKEN",
        "GOOGLE_API_KEY",
        "CUSTOM_SECRET",
        "AWS_SECRET_ACCESS_KEY",
        "LITELLM_MASTER_KEY",
        "PROVEVI_SECRET_URL",
        "MLFLOW_TRACKING_TOKEN",
    ):
        assert forbidden not in root_keys
    # Tenant-less lookup never forwards tenant-exclusive dynamic keys
    assert "ACME_AZ_CONN" not in root_keys and "OTHER_GH_TOK" not in root_keys
    # Tenant 'other' cannot steal tenant 'acme' or admin exclusive dynamic keys, while keeping its own OTHER_GH_TOK
    other_keys = set(sup_sec._storage_env_allowlist(org="other"))
    assert "OTHER_GH_TOK" in other_keys
    assert "ACME_AZ_CONN" not in other_keys and "ADMIN_AZ_CONN" not in other_keys
    # Static driver keys (e.g. AZURE_STORAGE_CONNECTION_STRING) remain unaffected
    assert "AZURE_STORAGE_CONNECTION_STRING" in other_keys

    # 2. CREDENTIAL_REF_RE built dynamically from VALID_CREDENTIAL_SCHEMES
    for scheme in VALID_CREDENTIAL_SCHEMES:
        assert CREDENTIAL_REF_RE.fullmatch(f"{scheme}:my-secret-target") is not None
    assert CREDENTIAL_REF_RE.fullmatch("unknown:secret") is None

    # 3. provevi.profiles _deep_merge_section uses path tuples cleanly under strict parent
    parent = {
        "api_version": "provevi.profile/v1",
        "inheritance": {"override_policy": "strict"},
        "metadata": {"owner": "sec"},
        "execution": {"allow_code_mode": False},
    }
    child_ok = {
        "api_version": "provevi.profile/v1",
        "metadata": {"team.sub": "alpha"},
    }
    res = resolve_profile(child_ok, parent)
    assert res.resolved["metadata"]["team.sub"] == "alpha"
    child_bad = {
        "api_version": "provevi.profile/v1",
        "execution": {"allow_code_mode": True},
    }
    with pytest.raises(ProveviError, match="forbids overriding"):
        resolve_profile(child_bad, parent)

    # 4. provevi.store JsonlSink raises OSError on 0-byte os.write instead of spinning forever
    import provevi.store as pv_store
    from provevi.store import JsonlSink

    sink = JsonlSink(tmp_path / "events.jsonl")
    orig_write = pv_store.os.write
    try:
        pv_store.os.write = lambda _fd, _buf: 0  # type: ignore[assignment]
        with pytest.raises(OSError, match="short write"):
            sink.append('{"seq":1}')
    finally:
        pv_store.os.write = orig_write  # type: ignore[assignment]
        sink.close()
