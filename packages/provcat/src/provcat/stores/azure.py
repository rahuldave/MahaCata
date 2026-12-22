"""Azure Blob Storage and ADLS Gen2 for ``az://account/container/key``.

It needs the ``azure`` extra, installed with ``pip install provcat[azure]``. An ADLS Gen2
account, one with a hierarchical namespace, is read through the same Blob API.

Options, all optional:

- ``account_url``: the Blob endpoint. ``{account}`` is replaced by the account
  in the URI. The default is ``https://{account}.blob.core.windows.net``.
- ``connection_string_env``: the name of an environment variable that holds a
  connection string, for example for a local emulator. The connection string
  then gives the endpoint and the key.

Without a connection string, credentials come from DefaultAzureCredential, using the
environment, a managed identity, or ``az login``. The identity needs the role
Storage Blob Data Reader to read, and Storage Blob Data Contributor to write,
commit or branch. Do not put keys in the provcat configuration.

The version of a file is its ETag. A download returns the ETag of the bytes it
sent, so the cached bytes always match the version recorded. On an ADLS Gen2
account, the folders are also blobs, marked with the metadata hdi_isfolder.
The listings leave them out. ObjectStore in objects.py holds the rest.
"""

from __future__ import annotations

import os
import threading

from typing import Any

from ..errors import ConfigError, NotFound, StoreError, UriError
from ..uri import Uri
from . import register_driver
from .objects import ObjectStore

__all__ = []

_DEFAULT_URL = "https://{account}.blob.core.windows.net"


def _sdk():
    """Import and return Azure Blob SDK classes, raising StoreError if absent."""
    try:
        from azure.core import exceptions
        from azure.storage.blob import BlobServiceClient
    except ImportError:
        raise StoreError("the azure driver needs the azure extra: pip install 'provcat[azure]'") from None
    return BlobServiceClient, exceptions


def _is_folder(props) -> bool:
    """Return True if Azure blob properties mark an ADLS Gen2 folder."""
    return (props.metadata or {}).get("hdi_isfolder") == "true"


@register_driver
class AzureStore(ObjectStore):
    """Store driver for Azure Blob Storage and ADLS Gen2."""

    driver = "azure"
    worker_env_keys = ("AZURE_STORAGE_CONNECTION_STRING", "AZURE_STORAGE_KEY", "AZURE_STORAGE_SAS_TOKEN")

    @classmethod
    def worker_env_keys_for_options(cls, options: Any = None) -> tuple[str, ...]:
        """Include custom connection_string_env alongside default Azure storage env keys."""
        keys: list[Any] = list(cls.worker_env_keys)
        if isinstance(options, dict) or hasattr(options, "get"):
            keys.append(options.get("connection_string_env"))
        return cls._clean_env_keys(keys)

    def option_types(self):
        """Return the configuration options accepted by AzureStore."""
        return {"account_url": str, "connection_string_env": str}

    def __init__(self, *args, **kw):
        super().__init__(*args, **kw)
        self._clients = {}
        self._lock = threading.Lock()
        if "{account}" not in self.options.get("account_url", _DEFAULT_URL):
            # Without it, every account in a URI would read the one endpoint.
            raise ConfigError(f"stores.{self.name}.account_url must contain {{account}}")

    def _service(self, account: str):
        """Return a cached BlobServiceClient for the given storage account."""
        with self._lock:
            return self._service_unlocked(account)

    def _service_unlocked(self, account: str):
        """Return or initialize a cached BlobServiceClient while holding self._lock."""
        if account not in self._clients:
            BlobServiceClient, _ = _sdk()
            env = self.options.get("connection_string_env")
            if self.credential_provider is not None:
                creds = self._provided_credentials()
                injected_conn = creds.get("connection_string") or (creds.get(env) if env else None)
                injected_cred = creds.get("credential")
                if injected_conn:
                    try:
                        client = BlobServiceClient.from_connection_string(str(injected_conn))
                    except ValueError:
                        raise ConfigError(
                            f"stores.{self.name}: injected Azure connection string is not valid"
                        ) from None
                    if client.account_name != account:
                        raise ConfigError(
                            f"stores.{self.name}: injected Azure connection string is for account "
                            f"{client.account_name!r}, not {account!r}"
                        )
                    self._clients[account] = client
                elif injected_cred is not None:
                    url = self.options.get("account_url", _DEFAULT_URL).replace("{account}", account)
                    self._clients[account] = BlobServiceClient(url, credential=injected_cred)
                else:
                    raise StoreError(f"store {self.name}: credential_provider returned no Azure credentials")
            elif env:
                conn = os.environ.get(env)
                if not conn:
                    raise ConfigError(f"stores.{self.name}: the environment variable {env} is not set")
                try:
                    client = BlobServiceClient.from_connection_string(conn)
                except ValueError:
                    raise ConfigError(f"stores.{self.name}: the connection string in {env} is not valid") from None
                if client.account_name != account:
                    # The connection string names one account; never serve another one's data.
                    raise ConfigError(
                        f"stores.{self.name}: the connection string in {env} is for account "
                        f"{client.account_name!r}, not {account!r}"
                    )
                self._clients[account] = client
            else:
                try:
                    from azure.identity import DefaultAzureCredential
                except ImportError:
                    raise StoreError("the azure driver needs the azure extra: pip install 'provcat[azure]'") from None
                url = self.options.get("account_url", _DEFAULT_URL).replace("{account}", account)
                self._clients[account] = BlobServiceClient(url, credential=DefaultAzureCredential())
        return self._clients[account]

    def locate(self, uri: Uri) -> tuple[str, str]:
        """Parse an Azure URI into its container name and blob key."""
        if uri.selector is not None:
            self._selector(uri)
        if not uri.authority or not uri.segments:
            raise UriError(f"{uri}: write {uri.scheme}://account/container/key")
        return uri.segments[0], "/".join(uri.segments[1:])

    def _call(self, uri: Uri, fn):
        """Run fn(container client), and turn every Azure error into a StoreError."""
        _, exceptions = _sdk()
        container = uri.segments[0]
        try:
            return fn(self._service(uri.authority).get_container_client(container))
        except exceptions.ResourceExistsError as e:
            from .objects import Exists  # only a write with overwrite=False finds the blob there

            raise Exists(f"{uri}: already there") from e
        except exceptions.ResourceNotFoundError as e:
            raise NotFound(f"{uri}: not found ({getattr(e, 'error_code', None) or e.reason})") from e
        except exceptions.ClientAuthenticationError as e:
            from azure.identity import CredentialUnavailableError

            if isinstance(e, CredentialUnavailableError):
                raise StoreError(f"{uri}: no Azure credentials; run az login") from e
            first = str(e.message).splitlines()[0] if e.message else type(e).__name__
            raise StoreError(f"{uri}: Azure could not sign in ({first}); run az login again") from e
        except exceptions.HttpResponseError as e:
            raise StoreError(f"{uri}: Azure error {e.status_code} {getattr(e, 'error_code', None)}: {e.message}") from e
        except exceptions.AzureError as e:
            raise StoreError(f"{uri}: {e}") from e

    def _put(self, uri, bucket, key, src):
        """Upload a local file to Azure Blob Storage and return its ETag."""
        with open(src, "rb") as f:
            out = self._call(uri, lambda c: c.get_blob_client(key).upload_blob(f, overwrite=True))
        return str(out["etag"]).strip('"')

    def _delete(self, uri, bucket, key):
        """Delete a blob, refusing ADLS Gen2 folder markers."""
        if self._is_marker(uri, bucket, key):
            raise StoreError(f"{uri}: a folder, not a file")
        self._call(uri, lambda c: c.get_blob_client(key).delete_blob())

    def _head(self, uri, bucket, key):
        """Return the size and ETag of a blob."""
        props = self._call(uri, lambda c: c.get_blob_client(key).get_blob_properties())
        if _is_folder(props):
            raise NotFound(f"{uri}: a folder, not a file")
        return props.size, props.etag.strip('"')

    def _root(self, uri):
        """Return the container root URI for an Azure URI."""
        return Uri(uri.scheme, uri.authority, uri.segments[:1])

    def _no_versions(self, uri):
        """Build a StoreError explaining why blob versioning is unavailable."""
        hns = False
        try:
            hns = bool(self._call(uri, lambda c: c.get_account_information()).get("is_hns_enabled"))
        except StoreError:
            pass
        if hns:
            return StoreError(
                f"{uri}: account {uri.authority} is ADLS Gen2, which keeps no blob versions, "
                "so provcat cannot pin or commit there; use an account without a hierarchical namespace"
            )
        return StoreError(f"{uri}: Azure gave no version ID; turn on blob versioning for account {uri.authority}")

    def _version_of(self, uri, bucket, key):
        """Return the current version ID of a blob."""
        version = self._call(uri, lambda c: c.get_blob_client(key).get_blob_properties()).version_id
        if not version:
            raise self._no_versions(uri)
        return version

    def _history(self, uri, bucket, prefix):
        """List all blob versions under a prefix."""

        def history(c):
            """Fetch blob items including metadata and versions from the container."""
            return list(c.list_blobs(name_starts_with=prefix or None, include=["metadata", "versions"]))

        out = []
        for item in self._call(uri, history):
            if _is_folder(item):
                continue
            if not item.version_id:
                raise self._no_versions(uri)
            out.append((item.name, item.version_id, item.size, bool(item.is_current_version)))
        return out

    def _create(self, uri, bucket, key, src):
        """Create a new blob without overwriting an existing one."""
        with open(src, "rb") as f:
            self._call(uri, lambda c: c.get_blob_client(key).upload_blob(f, overwrite=False))

    def _head_version(self, uri, bucket, key, version):
        """Return the byte size of a specific blob version."""
        return self._call(uri, lambda c: c.get_blob_client(key, version_id=version).get_blob_properties()).size

    def _get_version(self, uri, bucket, key, version, out):
        """Download a specific blob version into an open file."""
        stream = self._call(uri, lambda c: c.get_blob_client(key, version_id=version).download_blob())
        self._call(uri, lambda c: stream.readinto(out))

    def _is_marker(self, uri, bucket, key):
        """Return True if the blob key is an ADLS Gen2 folder marker."""
        try:
            return _is_folder(self._call(uri, lambda c: c.get_blob_client(key).get_blob_properties()))
        except StoreError:
            return False

    def stat(self, uri, cache):
        """Describe an Azure blob or ADLS Gen2 folder."""
        # On ADLS Gen2 an empty folder is a marker blob with nothing below it.
        if uri.selector is not None:
            return super().stat(uri, cache)
        self._online(uri)
        bucket, key = self.locate(uri)
        if key:
            try:
                props = self._call(uri, lambda c: c.get_blob_client(key).get_blob_properties())
                if _is_folder(props):
                    from . import Entry

                    return Entry(uri, "folder")
            except NotFound:
                pass
        return super().stat(uri, cache)

    def _pages(self, uri, bucket, prefix, delimiter, limit=None):
        """Yield pages of folder prefixes and blob entries under a prefix."""

        def pages(c):
            """Create a paged Azure blob iterator for the requested prefix."""
            if delimiter:
                it = c.walk_blobs(
                    name_starts_with=prefix or None,
                    delimiter="/",
                    include=["metadata"],
                    results_per_page=limit or self.page_size,
                )
            else:
                it = c.list_blobs(
                    name_starts_with=prefix or None, include=["metadata"], results_per_page=limit or self.page_size
                )
            return it.by_page()

        pages_it = self._call(uri, pages)
        while True:
            page = self._call(uri, lambda c: next(pages_it, None))
            if page is None:
                return
            folders, objects = [], []
            for item in self._call(uri, lambda c: list(page)):
                if not hasattr(item, "size"):  # a BlobPrefix, the folder of a delimited listing
                    folders.append(item.name)
                elif _is_folder(item):
                    # A marker is a folder. In a flat listing it still shows that
                    # something is below the prefix, so stat finds the folder.
                    folders.append(item.name.rstrip("/") + "/")
                else:
                    objects.append((item.name, item.size, item.etag.strip('"')))
            yield sorted(set(folders)), objects
            if limit:
                return

    def _get(self, uri, bucket, key, out):
        """Download the current blob into an open file and return its ETag."""
        stream = self._call(uri, lambda c: c.get_blob_client(key).download_blob())
        self._call(uri, lambda c: stream.readinto(out))
        return stream.properties.etag.strip('"')
