"""Google Cloud Storage: ``gs://bucket/key``.

It needs the ``gcs`` extra, installed with ``pip install provcat[gcs]``.

Options, all optional:

- ``project``: the Google Cloud project. The default comes from the credentials.
- ``endpoint_url``: another API endpoint, for example a local emulator.
- ``anonymous``: true to send no credentials, for public buckets and emulators.

Credentials come from Application Default Credentials, using the environment variable
GOOGLE_APPLICATION_CREDENTIALS, ``gcloud auth application-default login``, or
the service account of the machine. Do not put keys in the provcat configuration.

The version of a file is its generation, a number that GCS changes on every
write. The download reads the generation of the bytes it got from the reply,
so the cached bytes always match the version recorded. ObjectStore in objects.py holds the rest.
"""

from __future__ import annotations

import threading

from ..errors import NotFound, StoreError, UriError
from ..uri import Uri
from . import register_driver
from .objects import ObjectStore

__all__ = []


def _sdk():
    """Import and return Google Cloud Storage SDK modules, raising StoreError if absent."""
    try:
        from google.api_core import exceptions
        from google.cloud import storage
    except ImportError:
        raise StoreError("the gcs driver needs the gcs extra: pip install 'provcat[gcs]'") from None
    return storage, exceptions


@register_driver
class GcsStore(ObjectStore):
    """Store driver for Google Cloud Storage buckets."""

    driver = "gcs"
    worker_env_keys = ("GOOGLE_APPLICATION_CREDENTIALS",)

    def option_types(self):
        """Return the configuration options accepted by GcsStore."""
        return {"project": str, "endpoint_url": str, "anonymous": bool}

    def __init__(self, *args, **kw):
        super().__init__(*args, **kw)
        self._client = None
        self._lock = threading.Lock()

    def _make_client(self):
        """Create a Google Cloud Storage client from store options."""
        storage, _ = _sdk()
        o = self.options
        kw = {"project": o.get("project")}
        if o.get("endpoint_url"):
            kw["client_options"] = {"api_endpoint": o["endpoint_url"]}
        if o.get("anonymous"):
            from google.auth.credentials import AnonymousCredentials

            kw["credentials"] = AnonymousCredentials()
            kw["project"] = kw["project"] or "anonymous"
        elif self.credential_provider is not None:
            creds = self._provided_credentials()
            if creds.get("credentials") is None:
                raise StoreError(f"store {self.name}: credential_provider returned no GCS credentials")
            kw["credentials"] = creds["credentials"]
        return storage.Client(**kw)

    def locate(self, uri: Uri) -> tuple[str, str]:
        """Parse a GCS URI into its bucket name and object key."""
        if uri.selector is not None:
            self._selector(uri)
        if not uri.authority:
            raise UriError(f"{uri}: write {uri.scheme}://bucket/key")
        return uri.authority, uri.path

    def _call(self, uri: Uri, fn):
        """Run fn(client), and turn every Google error into a StoreError."""
        _, exceptions = _sdk()
        from google.auth.exceptions import GoogleAuthError

        try:
            with self._lock:
                if self._client is None:
                    self._client = self._make_client()
                client = self._client
            return fn(client)
        except exceptions.NotFound as e:
            raise NotFound(f"{uri}: not found ({e.message})") from e
        except exceptions.PreconditionFailed as e:
            from .objects import Exists  # only a conditional write sends a precondition

            raise Exists(f"{uri}: already there") from e
        except exceptions.GoogleAPICallError as e:
            raise StoreError(f"{uri}: GCS error {e.code}: {e.message}") from e
        except GoogleAuthError as e:
            raise StoreError(f"{uri}: no Google credentials ({e}); run gcloud auth application-default login") from e
        except (exceptions.GoogleAPIError, OSError) as e:
            raise StoreError(f"{uri}: {e}") from e
        except Exception as e:  # DataCorruption, a failed checksum, derives only from Exception
            from google.cloud.storage.exceptions import DataCorruption

            if isinstance(e, DataCorruption):
                raise StoreError(f"{uri}: the download failed its checksum: {e}") from e
            raise

    def _put(self, uri, bucket, key, src):
        """Upload a local file to GCS and return its object generation."""
        blob = self._call(uri, lambda c: c.bucket(bucket).blob(key))
        self._call(uri, lambda c: blob.upload_from_filename(str(src)))
        if blob.generation is None:
            raise StoreError(f"{uri}: GCS sent no generation with the upload")
        return str(blob.generation)

    def _delete(self, uri, bucket, key):
        """Delete an object from a GCS bucket."""
        self._call(uri, lambda c: c.bucket(bucket).blob(key).delete())

    def _versioned(self, uri, bucket):
        """Verify that object versioning is enabled on the bucket."""
        # Without versioning a generation is gone once the object is written again.
        if not self._call(uri, lambda c: c.get_bucket(bucket)).versioning_enabled:
            raise StoreError(
                f"{uri}: versioning is off on bucket {bucket}, so GCS does not keep old generations to pin; turn it on"
            )

    def _version_of(self, uri, bucket, key):
        """Return the current generation of an object in a versioned bucket."""
        self._versioned(uri, bucket)
        return self._head(uri, bucket, key)[1]

    def _history(self, uri, bucket, prefix):
        """List all object generations under a prefix."""
        # GCS has no delete markers: a delete makes the live generation old,
        # which sets its time_deleted, so a listing still shows the change.
        self._versioned(uri, bucket)

        def history(c):
            """Fetch blob generation tuples from GCS."""
            return [
                (b.name, str(b.generation), b.size, b.time_deleted is None)
                for b in c.list_blobs(bucket, prefix=prefix, versions=True)
            ]

        return self._call(uri, history)

    def _create(self, uri, bucket, key, src):
        """Create a new object only if it does not already exist."""
        blob = self._call(uri, lambda c: c.bucket(bucket).blob(key))
        self._call(uri, lambda c: blob.upload_from_filename(str(src), if_generation_match=0))

    @staticmethod
    def _generation(uri, version):
        """Parse and validate a numeric GCS generation string."""
        if not version.isdigit():
            raise UriError(f"{uri}: a GCS version is a generation, a number")
        return int(version)

    def _head_version(self, uri, bucket, key, version):
        """Return the byte size of a specific object generation."""
        g = self._generation(uri, version)
        blob = self._call(uri, lambda c: c.bucket(bucket).get_blob(key, generation=g))
        if blob is None:
            raise NotFound(f"{uri}: no generation {version}")
        return blob.size

    def _get_version(self, uri, bucket, key, version, out):
        """Download a specific object generation into an open file."""
        g = self._generation(uri, version)
        blob = self._call(uri, lambda c: c.bucket(bucket).blob(key, generation=g))
        self._call(uri, lambda c: blob.download_to_file(out))

    def _copy(self, uri, bucket, key, version, to):
        """Copy an object or a specific generation to a new key in the same bucket."""
        g = self._generation(uri, version) if version else None

        def copy(c):
            """Perform the server-side GCS blob copy."""
            b = c.bucket(bucket)
            b.copy_blob(b.blob(key), b, to, source_generation=g)

        self._call(uri, copy)

    def _head(self, uri, bucket, key):
        """Return the size and generation of an object."""
        blob = self._call(uri, lambda c: c.bucket(bucket).get_blob(key))
        if blob is None:
            raise NotFound(f"{uri}: not found")
        return blob.size, str(blob.generation)

    def _pages(self, uri, bucket, prefix, delimiter, limit=None):
        """Yield pages of folder prefixes and object entries under a prefix."""

        def pages(c):
            """Create a paged GCS blob iterator."""
            it = c.list_blobs(
                bucket,
                prefix=prefix,
                delimiter="/" if delimiter else None,
                max_results=limit,
                page_size=limit or self.page_size,
            )
            return it.pages

        it = self._call(uri, pages)
        while True:
            page = self._call(uri, lambda c: next(it, None))
            if page is None:
                return
            objects = [(b.name, b.size, str(b.generation)) for b in page]
            yield sorted(page.prefixes), objects
            if limit:
                return

    def _get(self, uri, bucket, key, out):
        """Download the current object into an open file and return its generation."""
        # One request. The SDK reads the generation of the bytes it sent from
        # the x-goog-generation header, so the version always matches the file.
        blob = self._call(uri, lambda c: c.bucket(bucket).blob(key))
        self._call(uri, lambda c: blob.download_to_file(out))
        if blob.generation is None:
            raise StoreError(f"{uri}: GCS sent no generation with the download")
        return str(blob.generation)
