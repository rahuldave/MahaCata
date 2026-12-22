"""Unit tests for provcat shared constants, Store capability flags, and typed commit errors."""

from __future__ import annotations

from pathlib import Path

import pytest

from provcat import (
    DOCKER_HUB_ALIASES,
    FORBIDDEN_AUTH_HEADERS,
    VALID_CREDENTIAL_SCHEMES,
    Catalog,
    CommitsNotSupported,
    NothingToCommit,
    Store,
    StoreError,
    is_valid_credential_ref,
    normalize_registry_host,
)
from provcat.stores import DRIVERS
from provcat.stores.local import LocalStore


def test_shared_credential_and_registry_helpers() -> None:
    """Validate shared credential-ref validation and Docker Hub registry host normalization."""
    assert VALID_CREDENTIAL_SCHEMES == frozenset({"env", "local-vault", "azure-kv", "vault", "role", "auth-file"})
    assert "host" in FORBIDDEN_AUTH_HEADERS
    assert "content-length" in FORBIDDEN_AUTH_HEADERS
    assert "index.docker.io" in DOCKER_HUB_ALIASES
    assert "registry-1.docker.io" in DOCKER_HUB_ALIASES

    assert is_valid_credential_ref("env:OPENAI_API_KEY") is True
    assert is_valid_credential_ref("azure-kv:my-vault/my-secret") is True
    assert is_valid_credential_ref("vault:secret/data/app") is True
    assert is_valid_credential_ref("http:bad.example/token") is False
    assert is_valid_credential_ref("env:bad key with spaces") is False
    assert is_valid_credential_ref("") is False
    assert is_valid_credential_ref(None) is False  # type: ignore[arg-type]

    assert normalize_registry_host("index.docker.io") == "docker.io"
    assert normalize_registry_host("  REGISTRY-1.DOCKER.IO ") == "docker.io"
    assert normalize_registry_host("GHCR.IO") == "ghcr.io"
    assert normalize_registry_host("  ") == ""


def test_store_capability_flags_and_worker_env_keys(tmp_path: Path) -> None:
    """Every built-in store declares explicit capability flags and worker_env_keys."""
    assert Store.supports_commits is False
    assert Store.ts_names_branch is False
    assert Store.is_local_file is False
    assert Store.worker_env_keys == ()

    unversioned_local = LocalStore("plain", {"root": str(tmp_path / "plain"), "versioned": False})
    assert unversioned_local.is_local_file is True
    assert unversioned_local.supports_commits is False
    assert unversioned_local.worker_env_keys == ()

    versioned_local = LocalStore("ver", {"root": str(tmp_path / "ver")})
    assert versioned_local.is_local_file is True
    assert versioned_local.supports_commits is True

    assert DRIVERS["s3"].supports_commits is True
    assert "AWS_ACCESS_KEY_ID" in DRIVERS["s3"].worker_env_keys
    assert DRIVERS["lakefs"].supports_commits is True
    assert DRIVERS["lakefs"].worker_env_keys == (
        *DRIVERS["s3"].worker_env_keys,
        "LAKEFS_ACCESS_KEY_ID",
        "LAKEFS_SECRET_ACCESS_KEY",
        "LAKEFS_ENDPOINT",
    )
    assert DRIVERS["gcs"].worker_env_keys == ("GOOGLE_APPLICATION_CREDENTIALS",)
    assert "AZURE_STORAGE_CONNECTION_STRING" in DRIVERS["azure"].worker_env_keys
    assert DRIVERS["github"].ts_names_branch is True
    assert DRIVERS["github"].supports_commits is False
    assert "GITHUB_TOKEN" in DRIVERS["github"].worker_env_keys
    assert DRIVERS["hf"].ts_names_branch is True
    assert DRIVERS["hf"].supports_commits is False
    assert "HF_TOKEN" in DRIVERS["hf"].worker_env_keys


def test_typed_commit_errors_and_catalog_commit(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """LocalStore raises CommitsNotSupported or NothingToCommit (both StoreError subclasses)."""
    assert issubclass(CommitsNotSupported, StoreError)
    assert issubclass(NothingToCommit, StoreError)

    from provcat import parse, write_image

    plain = LocalStore("plain", {"root": str(tmp_path / "plain"), "versioned": False})
    with pytest.raises(CommitsNotSupported):
        plain.commit(parse("plain:///acme/ops/dev"), "no versioning")

    ver_root = tmp_path / "ver"
    folder = ver_root / "acme" / "ops" / "dev"
    folder.mkdir(parents=True)
    (folder / "a.txt").write_text("hello", encoding="utf-8")
    ver_store = LocalStore("ver", {"root": str(ver_root)})

    ver_store.commit(parse("ver:///acme/ops/dev"), "initial")
    with pytest.raises(NothingToCommit):
        ver_store.commit(parse("ver:///acme/ops/dev"), "unchanged")

    cat = Catalog(
        {
            "stores": {
                "plain": {"driver": "file", "root": str(tmp_path / "plain"), "versioned": False},
                "ver": {"driver": "file", "root": str(ver_root)},
            },
            "schemes": {
                "data": {
                    "parts": ["org", "domain", "env"],
                    "rest": "path",
                    "target": "plain:///{org}/{domain}/{env}/{path}",
                },
                "vdata": {
                    "parts": ["org", "domain", "env"],
                    "rest": "path",
                    "target": "ver:///{org}/{domain}/{env}/{path}",
                },
                "image": {
                    "parts": ["org", "domain", "env"],
                    "rest": "path",
                    "target": "ver:///images/{org}/{domain}/{env}/{path}",
                },
            },
        }
    )
    with pytest.raises(CommitsNotSupported):
        cat.commit("data://acme/ops/dev", "msg")
    with pytest.raises(NothingToCommit):
        cat.commit("vdata://acme/ops/dev", "msg")

    # Strict write_image re-raises CommitsNotSupported if commit() unexpectedly fails with it
    def _raise_no_commits(*_a: object, **_kw: object) -> object:
        raise CommitsNotSupported("backend refused commit")

    monkeypatch.setattr(cat, "commit", _raise_no_commits)
    with pytest.raises(CommitsNotSupported):
        write_image(
            cat,
            "image://acme/ops/dev/worker",
            {
                "api_version": "provcat.image/v1",
                "name": "worker",
                "kind": "worker",
                "digest": "sha256:" + "a" * 64,
                "source": {"kind": "registry", "ref": "ghcr.io/acme/worker@sha256:" + "a" * 64},
            },
            message="strict write when commit raises CommitsNotSupported",
            mode="strict",
        )


def test_github_and_hf_worker_env_keys_accept_tuple_token_env() -> None:
    """GithubStore and HfStore worker_env_keys_for_options accept tuple token_env values."""
    from provcat.stores.github import GithubStore
    from provcat.stores.hf import HfStore

    gh_keys = GithubStore.worker_env_keys_for_options({"token_env": ("CUSTOM_GH_TOK", "ALT_GH_TOK")})
    assert "CUSTOM_GH_TOK" in gh_keys and "ALT_GH_TOK" in gh_keys
    hf_keys = HfStore.worker_env_keys_for_options({"token_env": ("CUSTOM_HF_TOK",)})
    assert "CUSTOM_HF_TOK" in hf_keys
