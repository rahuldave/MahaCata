"""lakeFS: ``lakefs://repository/ref/path``.

The lakefs driver is the S3 driver plus the lakeFS REST API. It reads data
through the S3 gateway of lakeFS, where the bucket is the repository and the
first key segment is a ref (a branch, a tag or a commit). It asks the API
three things that the gateway cannot answer:

- **pin:** the commit that a ref points at. ``pin`` turns
  ``lakefs://repo/main/path`` into ``lakefs://repo/<commit>/path``, which never
  changes. A branch also holds uncommitted changes, which the S3 gateway shows
  and a pinned URI does not.
- **ts:** ``lakefs://repo/main/path?at=ts:2026-10-01`` names the last commit of
  ``main`` made at or before that time. stat, ls and fetch pin it first, then
  read that commit.
- **refs:** whether a ref exists, so ``ls`` of an empty branch gives ``[]``, and
  a missing branch says so.

Options are those of the S3 driver, plus ``api_url``. The default for
``api_url`` is ``endpoint_url`` followed by ``/api/v1``. The API takes the same
keys as the gateway, from the same AWS profile or environment.

Pins are kept in the cache, so ``--offline`` pins a branch or a time to the
commit that the last online pin found.

Writes go to a branch, through the S3 gateway:

- **put and delete** change objects on a branch. The change is not committed,
  so a pinned URI does not show it.
- **commit** commits a branch, with a message and metadata, and returns the
  pinned URI of the new commit.
- **branch** makes a branch from a branch, a tag or a commit.
- **merge** merges a branch, a tag or a commit into a branch, and returns the
  pinned URI of the merge commit. It merges the source's last commit, so
  uncommitted changes on a source branch stay behind.

A write to a commit or a tag is refused, because lakeFS cannot change one.
"""

from __future__ import annotations

import base64
import json
import urllib.error
import urllib.request
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import quote, urlencode

from ..cache import Cache
from ..errors import NotFound, NothingToCommit, OfflineMiss, StoreError, UriError
from ..timestamps import parse_ts
from ..uri import Uri
from . import CommitInfo, Entry, register_driver
from .s3 import S3Store

__all__ = []

_PAGE = 1000
_MAX_COMMITS = 100_000  # a ts: search reads at most this many commits
_SETTLE = 600  # seconds; a ts: pin closer to now than this is not cached


@register_driver
class LakefsStore(S3Store):
    """Store driver for lakeFS repositories via its S3 gateway and REST API."""

    driver = "lakefs"
    refs_in_path = True  # lakefs://repo/REF/path takes a branch, a tag or a commit
    worker_env_keys = (
        *S3Store.worker_env_keys,
        "LAKEFS_ACCESS_KEY_ID",
        "LAKEFS_SECRET_ACCESS_KEY",
        "LAKEFS_ENDPOINT",
    )

    def option_types(self):
        """Return the configuration options accepted by LakefsStore."""
        return {**super().option_types(), "api_url": str}

    def __init__(self, *args, **kw):
        super().__init__(*args, **kw)
        if not self.options.get("endpoint_url") and not self.options.get("api_url"):
            from ..errors import ConfigError

            raise ConfigError(f"stores.{self.name}: the lakefs driver needs endpoint_url")

    # URIs

    def locate(self, uri: Uri) -> tuple[str, str]:
        """Parse a lakeFS URI into its repository name and ref-prefixed path."""
        if uri.selector is not None:
            raise UriError(f"{uri}: pin a ?at= selector before reading")
        if not uri.authority or not uri.segments:
            raise UriError(f"{uri}: write {uri.scheme}://repository/ref/path")
        return uri.authority, uri.path

    def _check_selector(self, uri: Uri) -> None:
        """Verify that a lakeFS URI names a repository and ref with at most a ts selector."""
        if uri.selector is not None and uri.selector.kind != "ts":
            raise UriError(
                f"{uri}: lakeFS URIs put the branch, tag or commit in the path; the only selector is ?at=ts:TIME"
            )
        if not uri.authority or not uri.segments:
            raise UriError(f"{uri}: write {uri.scheme}://repository/ref/path")

    def _call(self, uri: Uri, method: str, **kw):
        """The S3 call. With access control, the gateway answers a repository
        that does not exist with 403, as it answers one the keys may not read,
        so on a 403 the API says which."""
        try:
            return super()._call(uri, method, **kw)
        except StoreError as e:
            response = getattr(e.__cause__, "response", None) or {}
            code = str(response.get("Error", {}).get("Code", ""))
            if self.offline or code not in ("403", "AccessDenied") or not uri.authority:
                raise
            try:
                self._api(uri, f"/repositories/{quote(uri.authority, safe='')}")
            except NotFound:
                raise NotFound(f"{uri}: lakeFS at {self._api_url()} has no repository {uri.authority!r}") from None
            except StoreError:
                pass  # the API refuses too, so the 403 stands
            raise e

    # The REST API

    def _api_url(self) -> str:
        """Return the base URL for the lakeFS v1 REST API."""
        return self.options.get("api_url") or self.options["endpoint_url"].rstrip("/") + "/api/v1"

    def _authorization(self, uri: Uri) -> str:
        """Basic auth with the keys of the profile or the environment, read
        each time, so keys that refresh stay current."""
        creds = self._session().get_credentials()
        if creds is None:
            raise StoreError(f"{uri}: no keys for lakeFS; set a profile or AWS_ACCESS_KEY_ID")
        frozen = creds.get_frozen_credentials()
        return "Basic " + base64.b64encode(f"{frozen.access_key}:{frozen.secret_key}".encode()).decode()

    def _api(
        self, uri: Uri, path: str, query: dict | None = None, method: str = "GET", body: dict | None = None
    ) -> dict:
        """Send an authenticated request to the lakeFS REST API and parse JSON."""
        url = self._api_url() + path + ("?" + urlencode(query) if query else "")
        headers = {"Authorization": self._authorization(uri), "Accept": "application/json"}
        data = None
        if body is not None:
            headers["Content-Type"] = "application/json"
            data = json.dumps(body).encode()
        req = urllib.request.Request(url, headers=headers, method=method, data=data)
        try:
            with _NO_REDIRECTS.open(req, timeout=30) as resp:
                text = resp.read()
                if method != "GET" and resp.headers.get_content_type() != "application/json":
                    return {"text": text.decode(errors="replace").strip()}  # creating a branch answers text
                return json.loads(text or b"{}")
        except urllib.error.HTTPError as e:
            reply = e.read()[:300].decode(errors="replace").strip()
            if e.code in (301, 302, 303, 307, 308):
                # Following it would send the keys to whatever host it names.
                raise StoreError(
                    f"{uri}: the lakeFS API at {self._api_url()} answered with a redirect; "
                    "set api_url to the real API address"
                ) from None
            if e.code == 404:
                raise NotFound(f"{uri}: lakeFS found nothing at {path} ({reply})") from None
            if e.code == 409:
                raise StoreError(f"{uri}: lakeFS refused, as it conflicts with what is there: {reply}") from None
            if e.code in (401, 403):
                # With access control, lakeFS knows the keys but their policies
                # do not allow the action; its message names the action.
                try:
                    message = str(json.loads(reply).get("message", ""))
                except (ValueError, AttributeError):
                    message = ""
                if message.startswith("insufficient permissions"):
                    raise StoreError(
                        f"{uri}: lakeFS does not allow these keys to do this ({e.code}): {message[:200]}"
                    ) from None
                raise StoreError(f"{uri}: lakeFS refused the keys ({e.code})") from None
            raise StoreError(f"{uri}: lakeFS API error {e.code}: {reply}") from None
        except (urllib.error.URLError, OSError) as e:
            raise StoreError(f"{uri}: cannot reach the lakeFS API at {self._api_url()}: {e}") from None
        except ValueError:
            raise StoreError(f"{uri}: the lakeFS API at {self._api_url()} sent a reply that is not JSON") from None

    def _missing(self, uri: Uri, repo: str, ref: str) -> NotFound:
        """The right NotFound: no repository, or no ref in it."""
        try:
            self._api(uri, f"/repositories/{quote(repo, safe='')}")
        except NotFound:
            return NotFound(f"{uri}: lakeFS at {self._api_url()} has no repository {repo!r}")
        return NotFound(f"{uri}: repository {repo} has no branch, tag or commit {ref!r}")

    def _commits(self, uri: Uri, repo: str, ref: str):
        """The first-parent commit log of a ref, newest first, page by page.

        First parent means the commits of the ref itself. A commit of a branch
        that was merged in is left out, because the ref did not point at it."""
        after = ""
        path = f"/repositories/{quote(repo, safe='')}/refs/{quote(ref, safe='')}/commits"
        while True:
            query = {"amount": _PAGE, "first_parent": "true"}
            if after:
                query["after"] = after
            out = self._api(uri, path, query)
            yield from out.get("results") or []
            pagination = out.get("pagination") or {}
            if not pagination.get("has_more"):
                return
            after = pagination.get("next_offset") or ""
            if not after:
                return

    def _commit_of(self, uri: Uri, repo: str, ref: str) -> str:
        """Return the head commit ID of a repository ref."""
        try:
            for commit in self._commits(uri, repo, ref):
                return commit["id"]
        except NotFound:
            raise self._missing(uri, repo, ref) from None
        raise NotFound(f"{uri}: {ref} has no commits")

    def _commit_at(self, uri: Uri, repo: str, ref: str, moment: datetime) -> str:
        """The newest first-parent commit of ref made at or before moment."""
        limit = moment.timestamp()
        try:
            for n, commit in enumerate(self._commits(uri, repo, ref)):
                made = commit.get("creation_date")
                if not isinstance(made, (int, float)):
                    raise StoreError(f"{uri}: lakeFS gave commit {commit.get('id')} no creation date")
                if made <= limit:
                    return commit["id"]
                if n + 1 >= _MAX_COMMITS:
                    raise StoreError(
                        f"{uri}: searched {_MAX_COMMITS} commits of {ref} without reaching "
                        f"{moment.isoformat()}; use commit: or a stage"
                    )
        except NotFound:
            raise self._missing(uri, repo, ref) from None
        raise NotFound(f"{uri}: {ref} has no commit at or before {moment.isoformat()}")

    def ref_exists(self, uri: Uri, repo: str, ref: str) -> bool:
        """Return True if the given ref exists in the lakeFS repository."""
        try:
            self._commit_of(uri, repo, ref)
            return True
        except NotFound:
            return False

    # Pinning

    def pin(self, uri: Uri, cache: Cache) -> Uri:
        """Pin a lakeFS branch, tag, or timestamp URI to its commit ID."""
        self._check_selector(uri)
        repo, ref = uri.authority, uri.segments[0]
        sel = uri.selector
        name = [repo, ref, str(sel) if sel else "head"]
        if self.offline:
            commit = cache.get_ref(self.name, name)
            if commit is None:
                raise OfflineMiss(f"{uri}: offline, and {ref}{' at ' + sel.value if sel else ''} was never pinned")
            return Uri(uri.scheme, repo, (commit, *uri.segments[1:]))
        remember = True
        if sel is None:
            commit = self._commit_of(uri, repo, ref)
        else:
            moment = parse_ts(sel.value)
            now = datetime.now(UTC)
            if moment > now:
                raise UriError(f"{uri}: {sel} is in the future, so its commit could still change")
            # A commit that is under way, or a server clock that runs behind,
            # can still add a commit at or before a recent time. So a recent
            # time is answered but not remembered for --offline.
            remember = (now - moment).total_seconds() > _SETTLE
            commit = self._commit_at(uri, repo, ref, moment)
        if not isinstance(commit, str) or not commit:
            raise StoreError(f"{uri}: lakeFS gave no commit id")
        if remember:
            cache.set_ref(self.name, name, commit)
        return Uri(uri.scheme, repo, (commit, *uri.segments[1:]))

    def _plain(self, uri: Uri, cache: Cache) -> Uri:
        """The URI to read: pinned when it has a ts: selector."""
        self._check_selector(uri)
        return self.pin(uri, cache) if uri.selector is not None else uri

    def issue_presigned_read(
        self,
        uri: Uri,  # Physical lakeFS URI of a file (branch, commit, or ?at=ts:TIME)
        cache: Cache,  # Cache used when pinning the ref or timestamp
        *,
        expires_seconds: int = 300,  # Lifetime of the presigned URL in seconds (1 to 86400)
    ) -> str:  # Short-lived presigned GET URL against the pinned lakeFS commit
        """Pin uri to its immutable lakeFS commit and return a short-lived presigned S3 GET URL."""
        if (
            isinstance(expires_seconds, bool)
            or not isinstance(expires_seconds, int)
            or not (1 <= expires_seconds <= 86400)
        ):
            raise StoreError(f"{uri}: expires_seconds must be an integer between 1 and 86400")
        self._online(uri)
        self._check_selector(uri)
        if len(uri.segments) < 2:
            raise UriError(f"{uri}: presigned read URLs require a file path under repository/ref/")
        ref_seg = uri.segments[0]
        if uri.selector is None and len(ref_seg) == 64 and all(ch in "0123456789abcdef" for ch in ref_seg):
            pinned = uri
        else:
            pinned = self.pin(uri, cache)
        bucket, key = self.locate(pinned)
        self._head(pinned, bucket, key)
        return str(
            self._call(
                pinned,
                "generate_presigned_url",
                ClientMethod="get_object",
                Params={"Bucket": bucket, "Key": key},
                ExpiresIn=expires_seconds,
            )
        )

    # The Store interface

    def _branches(self, uri: Uri) -> list[Entry]:
        """The branches of a repository, for ls of lakefs://repo."""
        if uri.selector is not None:
            raise UriError(f"{uri}: a repository has no time; put ?at=ts: on a branch")
        out, after, path = [], "", f"/repositories/{quote(uri.authority, safe='')}/branches"
        while True:
            query = {"amount": _PAGE}
            if after:
                query["after"] = after
            try:
                page = self._api(uri, path, query)
            except NotFound:
                raise NotFound(f"{uri}: lakeFS at {self._api_url()} has no repository {uri.authority!r}") from None
            out += [Entry(uri.child(b["id"]), "folder") for b in page.get("results") or []]
            pagination = page.get("pagination") or {}
            after = pagination.get("next_offset") or ""
            if not pagination.get("has_more") or not after:
                return out

    def stat(self, uri: Uri, cache: Cache) -> Entry:
        """Describe a repository, ref root, folder, or object in lakeFS."""
        if uri.authority and not uri.segments and not self.offline:
            self._branches(uri)
            return Entry(uri, "folder")
        plain = self._plain(uri, cache)
        if len(plain.segments) == 1 and not self.offline:
            # The root of a ref is a folder, even when the branch is empty.
            if self.ref_exists(plain, plain.authority, plain.segments[0]):
                return Entry(plain, "folder")
            raise self._missing(plain, plain.authority, plain.segments[0])
        return super().stat(plain, cache)

    def list(self, uri: Uri, cache: Cache) -> list[Entry]:
        """List branches of a repository or direct entries inside a lakeFS folder."""
        if uri.authority and not uri.segments:
            self._online(uri)
            return self._branches(uri)
        plain = self._plain(uri, cache)
        try:
            return super().list(plain, cache)
        except OfflineMiss:
            raise
        except StoreError as e:
            if self.offline:
                raise
            ref = plain.segments[0]
            if not self.ref_exists(plain, plain.authority, ref):
                raise self._missing(plain, plain.authority, ref) from None
            if isinstance(e, NotFound) and len(plain.segments) == 1:
                return []  # an empty branch
            raise

    def fetch(self, uri: Uri, cache: Cache):
        """Fetch a lakeFS file or folder into the cache, pinning ts selectors first."""
        return super().fetch(self._plain(uri, cache), cache)

    # Writes

    def _branch_of(self, uri: Uri) -> tuple[str, str]:
        """The repository and branch a write goes to. A commit or a tag is refused."""
        self._online(uri)
        if uri.selector is not None:
            raise UriError(
                f"{uri}: a lakeFS URI names its branch in the path, as repository/branch/path, "
                "so a write takes no ?at= (a scheme with pass_selector cannot write to lakeFS)"
            )
        if not uri.authority or not uri.segments:
            raise UriError(f"{uri}: write {uri.scheme}://repository/branch/path")
        repo, ref = uri.authority, uri.segments[0]
        try:
            self._api(uri, f"/repositories/{quote(repo, safe='')}/branches/{quote(ref, safe='')}")
        except StoreError as e:
            # lakeFS answers a name that cannot be a branch, such as main~0, with 400.
            if not isinstance(e, NotFound) and "API error 400:" not in str(e):
                raise
            missing = self._missing(uri, repo, ref)
            if "has no repository" in str(missing):
                raise missing from None
            raise StoreError(f"{uri}: {ref!r} is not a branch of {repo}; lakeFS writes only to a branch") from None
        return repo, ref

    def put(self, uri: Uri, src: Path, cache: Cache) -> Entry:
        """Upload a local file to a lakeFS branch."""
        self._branch_of(uri)
        if len(uri.segments) < 2:
            raise UriError(f"{uri}: name an object on the branch to write")
        return super().put(uri, src, cache)

    def delete(self, uri: Uri, cache: Cache) -> None:
        """Delete an object from a lakeFS branch."""
        self._branch_of(uri)
        if len(uri.segments) < 2:
            raise UriError(f"{uri}: name an object on the branch to delete")
        super().delete(uri, cache)

    def commit(self, uri: Uri, message: str, metadata: dict[str, str] | None = None, allow_empty: bool = False) -> Uri:
        """Commit the branch that uri is on, and return uri pinned to the new commit."""
        if not message:
            raise UriError(f"{uri}: a commit needs a message")
        repo, branch = self._branch_of(uri)
        body = {"message": message, "metadata": _metadata(uri, metadata), "allow_empty": allow_empty}
        try:
            made = self._api(
                uri,
                f"/repositories/{quote(repo, safe='')}/branches/{quote(branch, safe='')}/commits",
                method="POST",
                body=body,
            )
        except StoreError as e:
            # lakeFS answers an empty commit with 400 and "commit: no changes".
            if "API error 400:" in str(e) and "no changes" in str(e).split("API error 400:", 1)[1].lower():
                raise NothingToCommit(f"{uri}: nothing to commit on {branch}") from None
            raise
        commit = made.get("id")
        if not isinstance(commit, str) or not commit:
            raise StoreError(f"{uri}: lakeFS gave no commit id")
        return Uri(uri.scheme, repo, (commit, *uri.segments[1:]))

    def branch(self, uri: Uri, source: str) -> Uri:
        """Make the branch that uri names, from source: a branch, a tag or a commit."""
        self._online(uri)
        if uri.selector is not None or not uri.authority or len(uri.segments) != 1:
            raise UriError(f"{uri}: write {uri.scheme}://repository/new-branch")
        if not source:
            raise UriError(f"{uri}: a branch needs a source: a branch, a tag or a commit")
        repo, name = uri.authority, uri.segments[0]
        try:
            self._api(
                uri,
                f"/repositories/{quote(repo, safe='')}/branches",
                method="POST",
                body={"name": name, "source": source},
            )
        except NotFound:
            raise self._missing(uri, repo, source) from None
        return uri

    def merge(
        self,
        uri: Uri,
        source: str,
        message: str = "",
        metadata: dict[str, str] | None = None,
        strategy: str | None = None,
    ) -> Uri:
        """Merge source, a branch, a tag or a commit, into the branch that uri
        is on, and return uri pinned to the merge commit.

        A file changed on both sides is a conflict, and lakeFS refuses the
        merge, unless strategy is "source-wins" or "dest-wins"."""
        if strategy not in MERGE_STRATEGIES:
            raise UriError(f"{uri}: the merge strategy is source-wins or dest-wins, not {strategy!r}")
        if not source:
            raise UriError(f"{uri}: a merge needs a source: a branch, a tag or a commit")
        if "%" in source:
            # lakeFS decodes the ref once more, so f%7E1 would merge f~1.
            raise UriError(f"{uri}: {source!r} is not a branch, a tag or a commit; a ref has no '%'")
        repo, branch = self._branch_of(uri)
        if source == branch:
            raise UriError(f"{uri}: a branch cannot merge into itself")
        body = {"message": message, "metadata": _metadata(uri, metadata)}
        if strategy:
            body["strategy"] = strategy
        path = f"/repositories/{quote(repo, safe='')}/refs/{quote(source, safe='')}/merge/{quote(branch, safe='')}"
        try:
            made = self._api(uri, path, method="POST", body=body)
        except NotFound:
            made = None
        except StoreError as e:
            text = str(e)
            if "conflicts with what is there" in text:
                raise StoreError(
                    f"{uri}: {source} and {branch} both changed the same files; "
                    "pass a strategy, source-wins or dest-wins, to choose a side"
                ) from None
            reply = text.split("API error 400:", 1)[1].lower() if "API error 400:" in text else ""
            if "no changes" in reply:
                raise StoreError(f"{uri}: nothing to merge; {branch} already has everything in {source}") from None
            if "dirty branch" in reply:
                raise StoreError(f"{uri}: {branch} has uncommitted changes; commit them before a merge") from None
            raise
        if made is None:
            # The branch was checked above, but it can be deleted since. Then
            # this says it is gone; otherwise the source is what is missing.
            self._branch_of(uri)
            raise self._missing(uri, repo, source)
        commit = made.get("reference")
        if not isinstance(commit, str) or not commit:
            raise StoreError(f"{uri}: lakeFS gave no merge commit id")
        return Uri(uri.scheme, repo, (commit, *uri.segments[1:]))

    def log(
        self,
        uri: Uri,  # Physical lakeFS URI naming a repository and branch, tag or commit
        limit: int = 20,  # Maximum number of commits to return, newest first
    ) -> list[CommitInfo]:  # Commit records, newest first
        """List first-parent commits for a lakeFS ref, newest first."""
        if limit < 1:
            raise UriError(f"{uri}: log limit must be at least 1")
        self._check_selector(uri)
        self._online(uri)
        repo, ref = uri.authority, uri.segments[0]
        if uri.selector is not None:
            moment = parse_ts(uri.selector.value)
            if moment > datetime.now(UTC):
                raise UriError(f"{uri}: {uri.selector} is in the future, so its commit could still change")
            ref = self._commit_at(uri, repo, ref, moment)
        out: list[CommitInfo] = []
        try:
            for commit in self._commits(uri, repo, ref):
                made = commit.get("creation_date")
                ts = (
                    datetime.fromtimestamp(made, tz=UTC).isoformat().replace("+00:00", "Z")
                    if isinstance(made, (int, float))
                    else ""
                )
                parents = commit.get("parents") or []
                parent = str(parents[0]) if parents else None
                out.append(
                    CommitInfo(
                        id=str(commit.get("id") or ""),
                        message=str(commit.get("message") or ""),
                        time=ts,
                        parent=parent,
                        metadata={str(k): str(v) for k, v in (commit.get("metadata") or {}).items()},
                    )
                )
                if len(out) >= limit:
                    break
        except NotFound:
            raise self._missing(uri, repo, ref) from None
        return out


MERGE_STRATEGIES = (None, "source-wins", "dest-wins")


def _metadata(uri: Uri, metadata: dict[str, str] | None) -> dict[str, str]:
    """Normalize commit or merge metadata to string pairs and reject empty keys."""
    out = {str(k): str(v) for k, v in (metadata or {}).items()}
    if "" in out:
        raise UriError(f"{uri}: a metadata key cannot be empty")
    return out


class _Refuse(urllib.request.HTTPRedirectHandler):
    """Redirect handler that blocks all HTTP redirects so credentials never leak."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        """Return None so urllib raises redirects as HTTPError."""
        return None  # urllib then raises the redirect as an HTTPError


_NO_REDIRECTS = urllib.request.build_opener(_Refuse)
