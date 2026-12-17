"""Catalog URIs.

A URI has the form ``scheme://authority/seg/seg?at=kind:value``.

- The scheme picks a resolver (logical URIs) or a store driver (physical URIs).
- The authority is the first name after ``//``. It may be empty, as in
  ``file:///tmp``. Each store driver and the resolver say whether they need one.
  It is percent-decoded like a segment.
- Segments are percent-decoded. Empty, ``.`` and ``..`` segments are refused, so a
  URI can never climb out of a cache folder. One trailing slash is allowed and
  dropped, so ``s3://b/dir/`` is ``s3://b/dir``.
- The only query parameter is ``at``, the selector. A fragment is refused.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, replace
from urllib.parse import quote, unquote

from .errors import UriError

__all__ = ["Selector", "Uri", "parse"]

_SCHEME = re.compile(r"[a-z][a-z0-9+.-]*")
_KIND = re.compile(r"[a-z][a-z0-9]*")
_SHA256_HEX_RE = re.compile(r"^[0-9a-f]{64}\Z")
_SAFE = "-._~!$&'()*+,;=:@"
_SAFE_QUERY = _SAFE.replace("&", "") + "/"


@dataclass(frozen=True)
class Selector:
    """The ``?at=kind:value`` part of a URI, for example ``branch:main``."""

    kind: str  # The kind of version, such as branch, tag, commit, version, stage, ts or sha256
    value: str  # The name or the value, such as main

    def __str__(self) -> str:
        return f"{self.kind}:{self.value}"


def parse_selector(text: str) -> Selector:
    """Parse a kind:value selector string into a Selector."""
    kind, sep, value = text.partition(":")
    if not sep or not _KIND.fullmatch(kind) or not value:
        raise UriError(f"selector must look like kind:value, got {text!r}")
    if kind == "sha256" and not _SHA256_HEX_RE.fullmatch(value):
        raise UriError(f"sha256 selector must carry 64 lowercase hex characters, got {text!r}")
    return Selector(kind, value)


@dataclass(frozen=True)
class Uri:
    """A parsed catalog URI, ``scheme://authority/seg/seg?at=kind:value``. ``str()`` writes it back."""

    scheme: str  # A store's name for a physical URI, or a logical scheme
    authority: str  # The first name after //, percent-decoded; it may be empty
    segments: tuple[str, ...] = ()  # The path, one percent-decoded name each
    selector: Selector | None = None  # The ?at= part, or None

    @property
    def path(self) -> str:
        """The segments joined with ``/``, without a leading slash."""
        return "/".join(self.segments)

    def without_selector(self) -> Uri:  # This URI with no ?at=
        """Drop the selector."""
        return replace(self, selector=None)

    def with_selector(
        self,
        selector: Selector | None,  # The new ?at= part; None drops it
    ) -> Uri:  # This URI with the selector replaced
        """Replace the selector."""
        return replace(self, selector=selector)

    def child(
        self,
        name: str,  # One path segment; empty, ., .., a slash, a backslash or a NUL raises UriError
    ) -> Uri:  # This URI with name added to the path
        """The URI of a file or folder inside this one; the selector is kept."""
        return replace(self, segments=self.segments + (_check_segment(name),))

    def __str__(self) -> str:
        text = f"{self.scheme}://{quote(self.authority, safe=_SAFE)}"
        if self.segments:
            text += "/" + "/".join(quote(s, safe=_SAFE) for s in self.segments)
        if self.selector:
            text += "?at=" + quote(str(self.selector), safe=_SAFE_QUERY)
        return text


def _check_segment(seg: str) -> str:
    """Validate that a URI path segment is safe and return it unchanged."""
    if seg in ("", ".", "..") or "/" in seg or "\\" in seg or "\0" in seg:
        raise UriError(f"bad path segment {seg!r}")
    return seg


def parse(
    text: str | Uri,  # The URI as text, or a Uri
) -> Uri:  # The parsed URI; UriError when the text is not a valid catalog URI
    """Parse a URI string. A Uri passes through unchanged."""
    if isinstance(text, Uri):
        return text
    scheme, sep, rest = text.partition("://")
    if not sep:
        raise UriError(f"no scheme in {text!r}; write scheme://...")
    if not _SCHEME.fullmatch(scheme):
        raise UriError(f"bad scheme {scheme!r}; use lower case letters, digits, + . -")
    if "#" in rest:
        raise UriError(f"fragments are not allowed: {text!r}")
    rest, qsep, query = rest.partition("?")
    selector = None
    if qsep:
        name, eq, value = query.partition("=")
        if name != "at" or not eq or "&" in value:
            raise UriError(f"the only query allowed is ?at=kind:value, got ?{query}")
        selector = parse_selector(unquote(value))
    authority, _, path = rest.partition("/")
    authority = unquote(authority)
    if authority:
        _check_segment(authority)
    if path.endswith("/"):
        path = path[:-1]
    if (path == "" and rest.endswith("//")) or (path and "" in path.split("/")):
        raise UriError(f"empty path segment in {text!r}")
    segments = tuple(_check_segment(unquote(s)) for s in path.split("/")) if path else ()
    return Uri(scheme, authority, segments, selector)
