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
