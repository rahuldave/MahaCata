"""Tests for Store.issue_presigned_read() and credential_provider injection across provcat drivers."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import boto3
import pytest
from moto import mock_aws

from provcat import AccessDenied, Catalog, ConfigError, NotFound, StoreError, UriError
from provcat.stores import make_store
from provcat.stores.azure import AzureStore
from provcat.stores.gcs import GcsStore
from provcat.stores.github import GithubStore
from provcat.stores.hf import HfStore
from provcat.stores.lakefs import LakefsStore
from provcat.stores.s3 import S3Store


def test_store_base_presigned_and_provider_validation(tmp_path: Path) -> None:
    """Base Store rejects presigned reads, bad expires_seconds, and non-mapping credential_provider returns."""
    cat = Catalog({}, cache_root=tmp_path)
    sample = tmp_path / "a.txt"
    sample.write_text("hi", encoding="utf-8")

    with pytest.raises(StoreError, match="does not support presigned read URLs"):
        cat.issue_presigned_read(sample.as_uri())

    with pytest.raises(StoreError, match="expires_seconds must be an integer between 1 and 86400"):
        cat.issue_presigned_read(sample.as_uri(), expires_seconds=0)

    with pytest.raises(StoreError, match="expires_seconds must be an integer between 1 and 86400"):
        cat.issue_presigned_read(sample.as_uri(), expires_seconds=True)

    bad_store = make_store("s3", {"driver": "s3"}, credential_provider=lambda _name: "not-a-mapping")  # type: ignore[arg-type,return-value]
    with pytest.raises(StoreError, match="credential_provider must return a mapping or None"):
        bad_store._provided_credentials()

    none_store = make_store("s3", {"driver": "s3"}, credential_provider=lambda _name: None)
    assert none_store._provided_credentials() == {}

    unset_store = make_store("s3", {"driver": "s3"})
    assert unset_store._provided_credentials() == {}


def test_s3_issue_presigned_read_region_and_credential_provider(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """S3Store issues presigned GET URLs for pinned version/commit, honors region and hooks, rejects unpinned."""
    monkeypatch.delenv("AWS_ACCESS_KEY_ID", raising=False)
    monkeypatch.delenv("AWS_SECRET_ACCESS_KEY", raising=False)
    monkeypatch.delenv("AWS_SESSION_TOKEN", raising=False)

    with mock_aws():
        raw_client = boto3.client(
            "s3",
            region_name="eu-west-1",
            aws_access_key_id="testing",
            aws_secret_access_key="testing",
        )
        raw_client.create_bucket(
            Bucket="acme-bucket",
            CreateBucketConfiguration={"LocationConstraint": "eu-west-1"},
        )
        raw_client.put_bucket_versioning(Bucket="acme-bucket", VersioningConfiguration={"Status": "Enabled"})

        seen_stores: list[str] = []

        def provider(store_name: str) -> dict[str, str]:
            seen_stores.append(store_name)
            return {
                "AWS_ACCESS_KEY_ID": "testing",
                "AWS_SECRET_ACCESS_KEY": "testing",
                "AWS_SESSION_TOKEN": "tok-123",
                "AWS_DEFAULT_REGION": "eu-west-1",
            }

        cfg = {
            "stores": {"s3": {"driver": "s3"}},
            "schemes": {
                "data": {
                    "parts": ["org", "domain"],
                    "rest": "path",
                    "target": "s3://acme-bucket/{org}/{domain}/{path}",
                }
            },
        }
        cat = Catalog(cfg, cache_root=tmp_path / "cache", credential_provider=provider)
        cat.put("data://acme/fin/report.txt", b"v1-body")
        pinned_v1 = str(cat.pin("data://acme/fin/report.txt"))
        commit_uri = str(cat.commit("s3://acme-bucket/acme/fin", "initial commit"))

        # Verify injected region was NOT overwritten by hardcoded us-east-1 (R1 MF-2)
        s3_store = cat.stores["s3"]
        assert isinstance(s3_store, S3Store)
        assert s3_store._client is not None
        assert s3_store._client.meta.region_name == "eu-west-1"

        # AWS_REGION fallback also honored
        s3_alt = S3Store(
            "s3",
            {},
            credential_provider=lambda _n: {
                "AWS_ACCESS_KEY_ID": "testing",
                "AWS_SECRET_ACCESS_KEY": "testing",
                "AWS_REGION": "ap-south-1",
            },
        )
        assert s3_alt._make_client().meta.region_name == "ap-south-1"

        # Overwrite to create v2 so v1 and commit pins must keep their pinned version IDs.
        cat.put("data://acme/fin/report.txt", b"v2-body")

        # Selectorless unpinned URI is refused (R1 MF-3)
        with pytest.raises(UriError, match="require a pinned"):
            cat.issue_presigned_read("data://acme/fin/report.txt", expires_seconds=120)

        url_ver = cat.issue_presigned_read(pinned_v1, expires_seconds=60)
        assert "acme-bucket" in url_ver
        assert "report.txt" in url_ver
        assert "versionId=" in url_ver
        assert "s3" in seen_stores

        commit_id = commit_uri.split("?at=commit:", 1)[1]
        url_commit = cat.issue_presigned_read(f"s3://acme-bucket/acme/fin/report.txt?at=commit:{commit_id}")
        assert "versionId=" in url_commit

        # Missing file in commit raises NotFound
        with pytest.raises(NotFound, match="file not found in commit"):
            cat.issue_presigned_read(f"s3://acme-bucket/acme/fin/missing.txt?at=commit:{commit_id}")

        # Bucket root raises UriError
        with pytest.raises(UriError, match="require a file key"):
            cat.issue_presigned_read("s3://acme-bucket")

        # Invalid expires_seconds rejected on S3Store directly
        with pytest.raises(StoreError, match="expires_seconds must be an integer between 1 and 86400"):
            cat.issue_presigned_read(pinned_v1, expires_seconds=90000)

        # Fetch hooks are enforced on Catalog.issue_presigned_read
        def deny_fetch(_ctx, _req, _nxt):
            raise AccessDenied("blocked by hook")

        cat_guarded = Catalog(
            cfg, cache_root=tmp_path / "cache2", hooks={"fetch": [deny_fetch]}, credential_provider=provider
        )
        with pytest.raises(AccessDenied, match="blocked by hook"):
            cat_guarded.issue_presigned_read(pinned_v1)


def test_lakefs_issue_presigned_read_pins_before_signing(tmp_path: Path) -> None:
    """LakefsStore.issue_presigned_read pins branches and ?at=ts: selectors before signing an immutable commit URL."""
    with mock_aws():
        raw_client = boto3.client(
            "s3",
            region_name="us-east-1",
            aws_access_key_id="testing",
            aws_secret_access_key="testing",
        )
        raw_client.create_bucket(Bucket="acme-repo")
        commit_hex = "a" * 64
        raw_client.put_object(Bucket="acme-repo", Key=f"{commit_hex}/data/report.txt", Body=b"pinned-body")

        def provider(_name: str) -> dict[str, str]:
            return {
                "AWS_ACCESS_KEY_ID": "testing",
                "AWS_SECRET_ACCESS_KEY": "testing",
                "AWS_DEFAULT_REGION": "us-east-1",
            }

        cat = Catalog(
            {
                "stores": {
                    "lakefs": {
                        "driver": "lakefs",
                        "api_url": "http://lakefs.local/api/v1",
                    }
                }
            },
            cache_root=tmp_path / "cache",
            credential_provider=provider,
        )
        lfs = cat.stores["lakefs"]
        assert isinstance(lfs, LakefsStore)
        with (
            patch.object(lfs, "_commit_of", return_value=commit_hex),
            patch.object(lfs, "_commit_at", return_value=commit_hex),
        ):
            url_branch = cat.issue_presigned_read("lakefs://acme-repo/main/data/report.txt", expires_seconds=90)
            assert commit_hex in url_branch
            assert "/main/" not in url_branch

            url_ts = cat.issue_presigned_read(
                "lakefs://acme-repo/main/data/report.txt?at=ts:2025-01-01T00:00:00Z", expires_seconds=90
            )
            assert commit_hex in url_ts

            with pytest.raises(UriError, match="require a file path under repository/ref/"):
                cat.issue_presigned_read("lakefs://acme-repo/main")

            with pytest.raises(StoreError, match="expires_seconds must be an integer between 1 and 86400"):
                cat.issue_presigned_read("lakefs://acme-repo/main/data/report.txt", expires_seconds=0)


def test_credential_provider_fail_closed_and_injection_across_all_drivers(monkeypatch: pytest.MonkeyPatch) -> None:
    """When credential_provider is configured, stores inject credentials and NEVER fall back to ambient host env/CLI."""
    # Set ambient host secrets to verify fail-closed isolation when credential_provider returns None / {}
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "ambient-ak")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "ambient-sk")
    monkeypatch.setenv("GITHUB_TOKEN", "ghp_ambient")
    monkeypatch.setenv("HF_TOKEN", "hf_ambient")
    monkeypatch.setenv("MY_AZ_CONN", "UseDevelopmentStorage=true")

    # 1. S3Store fail-closed on None or partial creds, and isolated from ambient AWS_PROFILE / AWS_DEFAULT_REGION
    monkeypatch.setenv("AWS_PROFILE", "nonexistent-ambient-profile")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "ap-northeast-1")
    s3_empty = S3Store("s3", {}, credential_provider=lambda _n: None)
    with pytest.raises(StoreError, match="credential_provider returned no S3 credentials"):
        s3_empty._session()
    s3_partial = S3Store("s3", {}, credential_provider=lambda _n: {"AWS_ACCESS_KEY_ID": "only-ak"})
    with pytest.raises(StoreError, match="credential_provider returned no S3 credentials"):
        s3_partial._session()
    s3_isolated = S3Store(
        "s3",
        {},
        credential_provider=lambda _n: {"AWS_ACCESS_KEY_ID": "inj-ak", "AWS_SECRET_ACCESS_KEY": "inj-sk"},
    )
    iso_client = s3_isolated._make_client()
    assert iso_client.meta.region_name == "us-east-1"

    # 2. GithubStore injection + fail-closed (never reads GITHUB_TOKEN or gh CLI)
    gh = GithubStore("github", {"use_gh_cli": True}, credential_provider=lambda _n: {"token": "  ghp_injected  "})
    assert gh.token == "ghp_injected"
    gh_env_key = GithubStore(
        "github",
        {"token_env": ["CUSTOM_GH_TOK"], "use_gh_cli": True},
        credential_provider=lambda _n: {"CUSTOM_GH_TOK": "ghp_custom"},
    )
    assert gh_env_key.token == "ghp_custom"
    gh_none = GithubStore("github", {"use_gh_cli": True}, credential_provider=lambda _n: None)
    assert gh_none.token is None
    monkeypatch.delenv("GITHUB_TOKEN", raising=False)
    monkeypatch.delenv("GH_TOKEN", raising=False)
    gh_cli_err = GithubStore("github", {"use_gh_cli": True})
    with (
        patch("provcat.stores.github.shutil.which", return_value="/usr/bin/gh"),
        patch("provcat.stores.github.subprocess.run", side_effect=OSError("gh failed")),
    ):
        assert gh_cli_err.token is None

    # 3. HfStore injection + fail-closed (passes token=False, never token=None which reads ambient HF_TOKEN)
    hf = HfStore("hf", {}, credential_provider=lambda _n: {"HF_TOKEN": "hf_injected"})
    with patch("provcat.stores.hf.Hub") as mock_hub:
        mock_hub.return_value = SimpleNamespace(ok=True)
        _ = hf.hub
        mock_hub.assert_called_once_with(None, "hf_injected", 60.0)
    hf_none = HfStore("hf", {"token_env": ["HF_TOKEN"]}, credential_provider=lambda _n: None)
    with patch("provcat.stores.hf.Hub") as mock_hub_none:
        mock_hub_none.return_value = SimpleNamespace(ok=True)
        _ = hf_none.hub
        mock_hub_none.assert_called_once_with(None, False, 60.0)

    # 4. AzureStore injection (connection_string, credential, invalid/wrong-account errors) + fail-closed
    fake_bsc = MagicMock()
    fake_bsc.from_connection_string.return_value = SimpleNamespace(connected=True, account_name="myacct")
    fake_bsc.return_value = SimpleNamespace(connected_cred=True)
    az_mods = {
        "azure": SimpleNamespace(),
        "azure.core": SimpleNamespace(exceptions=SimpleNamespace()),
        "azure.core.exceptions": SimpleNamespace(),
        "azure.storage": SimpleNamespace(),
        "azure.storage.blob": SimpleNamespace(BlobServiceClient=fake_bsc),
        "azure.identity": SimpleNamespace(DefaultAzureCredential=MagicMock()),
    }
    with patch.dict("sys.modules", az_mods):
        az = AzureStore(
            "az",
            {"connection_string_env": "MY_AZ_CONN"},
            credential_provider=lambda _n: {"MY_AZ_CONN": "AccountName=myacct;AccountKey=k"},
        )
        assert az._service("myacct").connected is True
        fake_bsc.from_connection_string.assert_called_once_with("AccountName=myacct;AccountKey=k")

        az_cred_obj = object()
        az_cred = AzureStore("az", {}, credential_provider=lambda _n: {"credential": az_cred_obj})
        assert az_cred._service("myacct").connected_cred is True
        fake_bsc.assert_called_once_with("https://myacct.blob.core.windows.net", credential=az_cred_obj)

        az_none = AzureStore("az", {"connection_string_env": "MY_AZ_CONN"}, credential_provider=lambda _n: None)
        with pytest.raises(StoreError, match="credential_provider returned no Azure credentials"):
            az_none._service("myacct")

        az_wrong = AzureStore("az", {}, credential_provider=lambda _n: {"connection_string": "bad"})
        with pytest.raises(ConfigError, match="is for account 'myacct', not 'otheracct'"):
            az_wrong._service("otheracct")

        fake_bsc.from_connection_string.side_effect = ValueError("bad conn")
        az_bad = AzureStore("az", {}, credential_provider=lambda _n: {"connection_string": "bad"})
        with pytest.raises(ConfigError, match="injected Azure connection string is not valid"):
            az_bad._service("myacct")

    # 5. GcsStore injection + anonymous + fail-closed (never falls back to ADC)
    fake_creds = object()
    fake_storage = MagicMock()
    fake_storage.Client.return_value = SimpleNamespace(client=True)
    fake_anon = MagicMock(return_value="anon-creds")
    gcs_mods = {
        "google": SimpleNamespace(),
        "google.api_core": SimpleNamespace(exceptions=SimpleNamespace()),
        "google.api_core.exceptions": SimpleNamespace(),
        "google.cloud": SimpleNamespace(storage=fake_storage),
        "google.auth": SimpleNamespace(
            credentials=SimpleNamespace(AnonymousCredentials=fake_anon),
            exceptions=SimpleNamespace(DefaultCredentialsError=RuntimeError),
        ),
        "google.auth.credentials": SimpleNamespace(AnonymousCredentials=fake_anon),
        "google.auth.exceptions": SimpleNamespace(DefaultCredentialsError=RuntimeError),
    }
    with patch.dict("sys.modules", gcs_mods):
        gcs = GcsStore("gs", {"project": "p1"}, credential_provider=lambda _n: {"credentials": fake_creds})
        assert gcs._make_client().client is True
        fake_storage.Client.assert_called_once_with(project="p1", credentials=fake_creds)

        gcs_anon = GcsStore("gs", {"anonymous": True}, credential_provider=lambda _n: None)
        assert gcs_anon._make_client().client is True

        gcs_none = GcsStore("gs", {"project": "p1"}, credential_provider=lambda _n: None)
        with pytest.raises(StoreError, match="credential_provider returned no GCS credentials"):
            gcs_none._make_client()
