# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
"""Read and edit canonical trusted redirect lists."""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass
from typing import TYPE_CHECKING
from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


if TYPE_CHECKING:
    from pathlib import Path


_MAX_URI_LENGTH = 2048
_MAX_HOST_LENGTH = 253
_MIN_DNS_LABELS = 2
_DNS_LABEL = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?")
_NUMERIC_HOST_LABEL = re.compile(r"(?:[0-9]+|0x[0-9a-f]*)")
_PATH = re.compile(r"/[a-zA-Z0-9/._~-]+")
_CONTROL = re.compile(r"[\x00-\x1f\x7f-\x9f]")


def _is_hostname(value: str) -> bool:
    labels = value.split(".")
    return (
        len(value) <= _MAX_HOST_LENGTH
        and len(labels) >= _MIN_DNS_LABELS
        and all(_DNS_LABEL.fullmatch(label) for label in labels)
        and not _NUMERIC_HOST_LABEL.fullmatch(labels[-1])
    )


def _validate_uri(uri: str) -> str:
    if not uri or any(char.isspace() for char in uri) or "#" in uri:
        raise ValueError("Redirect URI must be non-empty and contain no whitespace or fragment.")
    parsed = urlsplit(uri)
    if parsed.scheme in {"http", "https"} and "@" in parsed.netloc:
        raise ValueError("HTTP(S) redirect URIs must not contain user info.")
    return uri


class VerifiedEntry(BaseModel):
    """A redirect URI with verification metadata."""

    model_config = ConfigDict(extra="forbid", strict=True)

    uri: str
    verified_domain: str
    issue_number: int = Field(gt=0, lt=10_000_000)

    @field_validator("uri")
    @classmethod
    def _validate_entry_uri(cls, uri: str) -> str:
        return _validate_uri(uri)

    @model_validator(mode="after")
    def _validate_callback(self) -> VerifiedEntry:
        parsed = urlsplit(self.uri)
        if (
            not self.uri.startswith("https://")
            or len(self.uri) > _MAX_URI_LENGTH
            or _CONTROL.search(self.uri)
            or "?" in self.uri
        ):
            raise ValueError("Verified redirect URI must be a canonical HTTPS callback URL.")
        if not _is_hostname(parsed.netloc):
            raise ValueError("Verified redirect URI must use a lowercase DNS hostname.")
        if not _PATH.fullmatch(parsed.path):
            raise ValueError("Verified redirect URI must have a non-root, literal callback path.")
        if any(not segment or set(segment) == {"."} for segment in parsed.path[1:].split("/")):
            raise ValueError("Verified redirect URI path must not have empty or dot-only segments.")
        if not _is_hostname(self.verified_domain) or not (
            parsed.netloc == self.verified_domain
            or parsed.netloc.endswith("." + self.verified_domain)
        ):
            raise ValueError("Verified domain must match the URL host or a parent domain.")
        return self


class _ListDocument(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    legacy: list[str]
    verified: list[VerifiedEntry]

    @field_validator("legacy")
    @classmethod
    def _validate_legacy_uris(cls, uris: list[str]) -> list[str]:
        return [_validate_uri(uri) for uri in uris]

    @model_validator(mode="after")
    def _unique_uris(self) -> _ListDocument:
        uris = [*self.legacy, *(entry.uri for entry in self.verified)]
        if not uris:
            raise ValueError("The trusted redirect list must contain at least one URI.")
        if len(set(uris)) != len(uris):
            raise ValueError("Duplicate redirect URI.")
        return self


def _dump(document: _ListDocument) -> bytes:
    return (json.dumps(document.model_dump(), indent=2) + "\n").encode()


def _unique_json_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"Duplicate JSON object key: {key[:80]!r}.")
        result[key] = value
    return result


@dataclass(frozen=True)
class TrustedList:
    """A validated document paired with its original bytes."""

    snapshot: bytes
    document: _ListDocument

    @classmethod
    def read(cls, path: Path) -> TrustedList:
        """Load and validate the JSON document."""
        snapshot = path.read_bytes()
        document = _ListDocument.model_validate(
            json.loads(snapshot.decode("utf-8"), object_pairs_hook=_unique_json_object)
        )
        return cls(snapshot, document)

    @property
    def digest(self) -> str:
        """Hash the original document."""
        return hashlib.sha256(self.snapshot).hexdigest()

    def groups(self) -> dict[int, list[VerifiedEntry]]:
        """Group verified entries by issue, preserving file order."""
        groups: dict[int, list[VerifiedEntry]] = {}
        for entry in self.document.verified:
            groups.setdefault(entry.issue_number, []).append(entry)
        return groups

    def without_issue(self, issue: int) -> bytes:
        """Return canonical bytes with only the selected issue removed."""
        remaining = [entry for entry in self.document.verified if entry.issue_number != issue]
        return _dump(_ListDocument(legacy=self.document.legacy, verified=remaining))

    def with_entries(self, issue: int, entries: list[VerifiedEntry]) -> bytes:
        """Return canonical bytes after adding one new issue."""
        if (
            issue in self.groups()
            or not entries
            or any(entry.issue_number != issue for entry in entries)
        ):
            raise ValueError("The request must add entries for one issue not already listed.")
        return _dump(
            _ListDocument(legacy=self.document.legacy, verified=[*self.document.verified, *entries])
        )


def fingerprint(entries: list[VerifiedEntry]) -> str:
    """Bind recheck history to the ordered entries for one issue."""
    payload = json.dumps({"entries": [entry.model_dump() for entry in entries]}, indent=2)
    return hashlib.sha256((payload + "\n").encode()).hexdigest()
