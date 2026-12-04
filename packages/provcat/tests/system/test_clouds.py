"""The object store suite against the real clouds and a real lakeFS.

Each backend runs only when its environment variable is set. Each test makes
its own bucket, or container, and the fixture deletes it afterwards, even when
the test fails. Everything is made and deleted with the Python SDKs.

- PROVCAT_SYSTEM_AWS=1: AWS S3 with the default credentials. PROVCAT_SYSTEM_AWS_PROFILE
  picks a profile.
- PROVCAT_SYSTEM_GCS=<project>: Google Cloud Storage in that project, with
  Application Default Credentials (gcloud auth application-default login).
- PROVCAT_SYSTEM_AZURE=<subscription id>: makes a resource group for the
  session with two storage accounts, and deletes the group at the end. One is
  ADLS Gen2, with a hierarchical namespace, which keeps no blob versions. The
  other is plain Blob storage with blob versioning on, for pins and commits.
  PROVCAT_SYSTEM_AZURE_LOCATION picks the region (default eastus). It uses
  DefaultAzureCredential, for example az login.
- PROVCAT_SYSTEM_LAKEFS=<url>: lakeFS, for example http://localhost:8000, with
  the keys of the AWS profile PROVCAT_SYSTEM_LAKEFS_PROFILE (default lakefs).
  PROVCAT_SYSTEM_LAKEFS_DATA names the local blockstore path of lakeFS. With
  it, cleanup also deletes the storage folder of each repository it made,
  because lakeFS keeps that folder when a repository is deleted.
"""

import os
import uuid

import pytest

from object_store_suite import *  # noqa: F401,F403  (the tests and backends)
from provcat import NotFound
from provcat.errors import StoreError

from object_store_suite import AzureBackend, GcsBackend, LakefsBackend, S3Backend, cat


def _need(var):
    value = os.environ.get(var)
    if not value:
        pytest.skip(f"set {var} to run this against the real service")
    return value


def _wait_for_versions(connection, seconds=180):
    """Versioning takes a while to apply after it is turned on. Wait until a
    probe blob gets a version ID."""
    import time

    from azure.storage.blob import BlobServiceClient

    service = BlobServiceClient.from_connection_string(connection)
    probe = service.get_container_client("provcat-probe")
    probe.create_container()
    try:
        deadline = time.monotonic() + seconds
        while not probe.get_blob_client("probe").upload_blob(b"x", overwrite=True).get("version_id"):
            if time.monotonic() > deadline:
                raise RuntimeError(f"blob versioning did not apply within {seconds} s")
            time.sleep(5)
    finally:
        probe.delete_container()


@pytest.fixture(scope="session")
def azure_accounts():
    """Connection strings for {"adls": ..., "blob": ...}, made on first use."""
    subscription = _need("PROVCAT_SYSTEM_AZURE")
    from azure.identity import DefaultAzureCredential
    from azure.mgmt.resource.resources import ResourceManagementClient
    from azure.mgmt.storage import StorageManagementClient, models

    credential = DefaultAzureCredential()
    location = os.environ.get("PROVCAT_SYSTEM_AZURE_LOCATION", "eastus")
    suffix = uuid.uuid4().hex[:11]
    group = f"provcat-test-{suffix}"
    groups = ResourceManagementClient(credential, subscription).resource_groups
    storage = StorageManagementClient(credential, subscription)
    made = {}

    def connection(kind):
        if kind in made:
            return made[kind]
        if not made:
            groups.create_or_update(group, {"location": location, "tags": {"purpose": "provcat system test"}})
        account = f"provcat{kind[0]}{suffix}"  # 3 to 24 lowercase letters and digits
        storage.storage_accounts.begin_create(
            group,
            account,
            models.StorageAccountCreateParameters(
                location=location,
                kind="StorageV2",
                sku=models.Sku(name="Standard_LRS"),
                properties=models.StorageAccountPropertiesCreateParameters(
                    is_hns_enabled=kind == "adls", minimum_tls_version="TLS1_2", allow_blob_public_access=False
                ),
            ),
        ).result()
        if kind == "blob":
            storage.blob_services.set_service_properties(
                group, account, models.BlobServiceProperties(is_versioning_enabled=True)
            )
        key = storage.storage_accounts.list_keys(group, account).keys_property[0].value
        made[kind] = (
            f"DefaultEndpointsProtocol=https;AccountName={account};AccountKey={key};EndpointSuffix=core.windows.net"
        )
        if kind == "blob":
            _wait_for_versions(made[kind])
        return made[kind]

    try:
        yield connection
    finally:
        # Delete the group only if it exists, so a failed setup shows its own error.
        if groups.check_existence(group):
            groups.begin_delete(group).result()


@pytest.fixture(scope="session")
def azure_connection(azure_accounts):
    return azure_accounts("adls")


@pytest.fixture(params=["aws", "gcs", "azure", "azure-blob", "lakefs"])
def backend(request, monkeypatch):
    if request.param == "aws":
        _need("PROVCAT_SYSTEM_AWS")
        b = S3Backend(profile=os.environ.get("PROVCAT_SYSTEM_AWS_PROFILE"))
    elif request.param == "gcs":
        b = GcsBackend(project=_need("PROVCAT_SYSTEM_GCS"))
    elif request.param == "azure":
        b = AzureBackend(request.getfixturevalue("azure_connection"), monkeypatch)
        b.hns = True
    elif request.param == "azure-blob":
        b = AzureBackend(request.getfixturevalue("azure_accounts")("blob"), monkeypatch)
        b.versions = True
    else:
        b = LakefsBackend(
            _need("PROVCAT_SYSTEM_LAKEFS"),
            os.environ.get("PROVCAT_SYSTEM_LAKEFS_PROFILE", "lakefs"),
            os.environ.get("PROVCAT_SYSTEM_LAKEFS_DATA"),
        )
    yield b
    b.cleanup()


@pytest.fixture
def lakefs(monkeypatch):
    b = LakefsBackend(
        _need("PROVCAT_SYSTEM_LAKEFS"),
        os.environ.get("PROVCAT_SYSTEM_LAKEFS_PROFILE", "lakefs"),
        os.environ.get("PROVCAT_SYSTEM_LAKEFS_DATA"),
    )
    yield b
    b.cleanup()


def test_lakefs_pins_and_times(lakefs, tmp_path):
    """Two real commits: ts: between them reads the first, pin reads the
    second, and the branch also shows what is not committed."""
    import time
    from datetime import UTC, datetime

    repo = "provcat-test-" + uuid.uuid4().hex[:12]
    lakefs.make_bucket(repo)
    first_commit_of_repo = lakefs.log(repo, "main")[-1]["id"]
    lakefs.put(repo, "main/t/a.csv", b"v1")
    c1 = lakefs.commit(repo, "main", "v1")
    time.sleep(2.1)
    between = datetime.now(UTC).isoformat(timespec="seconds")
    time.sleep(2.1)
    lakefs.put(repo, "main/t/a.csv", b"v2")
    c2 = lakefs.commit(repo, "main", "v2")
    lakefs.put(repo, "main/t/a.csv", b"v3, not committed")
    lakefs.branch(repo, "fresh", first_commit_of_repo)

    c = cat(lakefs, tmp_path)
    uri = lakefs.uri(repo, "main/t/a.csv")
    assert c.read(uri) == b"v3, not committed"
    assert str(c.pin(uri)) == lakefs.uri(repo, f"{c2}/t/a.csv")
    assert c.read(str(c.pin(uri))) == b"v2"
    assert c.read(f"{uri}?at=ts:{between.replace('+', '%2B')}") == b"v1"
    assert str(c.pin(f"{uri}?at=ts:{between.replace('+', '%2B')}")) == lakefs.uri(repo, f"{c1}/t/a.csv")
    assert c.list(lakefs.uri(repo, "fresh")) == []
    with pytest.raises(NotFound, match="no branch, tag or commit 'nosuch'"):
        c.list(lakefs.uri(repo, "nosuch"))


def test_lakefs_ts_ignores_merged_commits(lakefs, tmp_path):
    """A feature commit made before a merge is not on main until the merge."""
    import time
    from datetime import UTC, datetime

    repo = "provcat-test-" + uuid.uuid4().hex[:12]
    lakefs.make_bucket(repo)
    lakefs.put(repo, "main/a.csv", b"main v1")
    m = lakefs.commit(repo, "main", "main v1")
    lakefs.branch(repo, "feature", "main")
    time.sleep(2.1)
    lakefs.put(repo, "feature/a.csv", b"feature v1")
    lakefs.commit(repo, "feature", "feature v1")
    time.sleep(2.1)
    between = datetime.now(UTC).isoformat(timespec="seconds").replace("+", "%2B")
    time.sleep(2.1)
    lakefs.merge(repo, "feature", "main")

    c = cat(lakefs, tmp_path)
    uri = lakefs.uri(repo, "main/a.csv")
    assert c.read(uri) == b"feature v1"  # after the merge
    assert str(c.pin(f"{uri}?at=ts:{between}")) == lakefs.uri(repo, f"{m}/a.csv")
    assert c.read(f"{uri}?at=ts:{between}") == b"main v1"
    assert sorted(str(e.uri) for e in c.list(lakefs.uri(repo))) == [
        lakefs.uri(repo, "feature"),
        lakefs.uri(repo, "main"),
    ]


def test_lakefs_merge(lakefs, tmp_path):
    """A real merge, a conflict, each strategy, a dirty branch and an empty
    merge, so the error texts that the driver reads are those lakeFS sends."""
    repo = "provcat-test-" + uuid.uuid4().hex[:12]
    lakefs.make_bucket(repo)
    c = cat(lakefs, tmp_path)
    at = lambda path: lakefs.uri(repo, path)  # noqa: E731
    c.put(at("main/a.csv"), b"base")
    c.commit(at("main"), "base")
    c.branch(at("feature"), "main")
    c.put(at("feature/b.csv"), b"new on feature")
    c.commit(at("feature/b.csv"), "add b")
    c.put(at("feature/staged.csv"), b"not committed")

    pinned = c.merge(at("main/b.csv"), "feature", "bring b", {"run": "9"})
    assert pinned.segments[0] != "main" and c.read(str(pinned)) == b"new on feature"
    assert lakefs.log(repo, "main")[0]["metadata"]["run"] == "9"  # lakeFS adds its own keys too
    with pytest.raises(NotFound):
        c.stat(at("main/staged.csv"))  # uncommitted writes on feature stay behind
    with pytest.raises(StoreError, match="nothing to merge"):
        c.merge(at("main"), "feature")

    # Both sides change a.csv: a conflict, then each strategy picks a side.
    c.delete(at("feature/staged.csv"))
    for side in ("main", "feature"):
        c.put(at(f"{side}/a.csv"), f"from {side}".encode())
        c.commit(at(side), f"{side} changes a")
    with pytest.raises(StoreError, match="both changed the same files"):
        c.merge(at("main"), "feature")
    c.merge(at("main"), "feature", strategy="dest-wins")
    assert c.read(at("main/a.csv")) == b"from main"
    c.put(at("feature/a.csv"), b"feature again")
    c.commit(at("feature"), "feature changes a again")
    c.put(at("main/a.csv"), b"main again")
    c.commit(at("main"), "main changes a again")
    c.merge(at("main"), "feature", strategy="source-wins")
    assert c.read(at("main/a.csv")) == b"feature again"

    c.put(at("main/dirty.csv"), b"x")
    c.put(at("feature/c.csv"), b"c")
    c.commit(at("feature"), "add c")
    with pytest.raises(StoreError, match="main has uncommitted changes"):
        c.merge(at("main"), "feature")


def test_adls_gen2_says_it_cannot_pin(azure_connection, monkeypatch, tmp_path):
    b = AzureBackend(azure_connection, monkeypatch)
    b.hns = True
    name = "provcat-test-" + uuid.uuid4().hex[:12]
    b.make_bucket(name)
    try:
        b.put(name, "main/a.txt", b"A")
        c = cat(b, tmp_path)
        from provcat.errors import StoreError

        with pytest.raises(StoreError, match="ADLS Gen2"):
            c.pin(b.uri(name, "main/a.txt"))
        with pytest.raises(StoreError, match="ADLS Gen2"):
            c.commit(b.uri(name, "main"), "m")
    finally:
        b.cleanup()
