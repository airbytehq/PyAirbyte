# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
"""Read and edit canonical trusted redirect lists."""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass
from ipaddress import ip_address
from typing import TYPE_CHECKING, Literal
from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


if TYPE_CHECKING:
    from pathlib import Path


_MAX_URI_LENGTH = 2048
_MAX_HOST_LENGTH = 253
_MIN_DNS_LABELS = 2
_DNS_LABEL = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?")
_PATH = re.compile(r"/[a-zA-Z0-9/._~-]+")
_CONTROL = re.compile(r"[\x00-\x1f\x7f-\x9f]")


def _is_hostname(value: str) -> bool:
    labels = value.split(".")
    if (
        len(value) > _MAX_HOST_LENGTH
        or len(labels) < _MIN_DNS_LABELS
        or not all(_DNS_LABEL.fullmatch(label) for label in labels)
    ):
        return False
    try:
        ip_address(value)
    except ValueError:
        return True
    return False


class _Entry(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    uri: str

    @field_validator("uri")
    @classmethod
    def _validate_uri(cls, uri: str) -> str:
        if not uri or any(char.isspace() for char in uri) or "#" in uri:
            raise ValueError(
                "Redirect URI must be non-empty and contain no whitespace or fragment."
            )
        parsed = urlsplit(uri)
        if parsed.scheme in {"http", "https"} and "@" in parsed.netloc:
            raise ValueError("HTTP(S) redirect URIs must not contain user info.")
        return uri


class LegacyEntry(_Entry):
    """An explicitly grandfathered redirect URI."""

    legacy: Literal[True]

    @field_validator("legacy", mode="before")
    @classmethod
    def _exact_bool(cls, value: object) -> Literal[True]:
        if value is not True:
            raise ValueError("Legacy entries must set legacy to true.")
        return value


class VerifiedEntry(_Entry):
    """A redirect URI with verification metadata."""

    verified_domain: str
    issue_number: int = Field(gt=0)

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
        if not _PATH.fullmatch(parsed.path) or {".", ".."}.intersection(parsed.path.split("/")):
            raise ValueError("Verified redirect URI must have a non-root, literal callback path.")
        if not _is_hostname(self.verified_domain) or not (
            parsed.netloc == self.verified_domain
            or parsed.netloc.endswith("." + self.verified_domain)
        ):
            raise ValueError("Verified domain must match the URL host or a parent domain.")
        return self


class _ListDocument(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    entries: list[LegacyEntry | VerifiedEntry] = Field(min_length=1)

    @field_validator("entries")
    @classmethod
    def _unique_uris(
        cls, entries: list[LegacyEntry | VerifiedEntry]
    ) -> list[LegacyEntry | VerifiedEntry]:
        if len({entry.uri for entry in entries}) != len(entries):
            raise ValueError("Duplicate redirect URI.")
        return entries


def _dump(entries: list[LegacyEntry | VerifiedEntry]) -> bytes:
    return (
        json.dumps({"entries": [entry.model_dump() for entry in entries]}, indent=2) + "\n"
    ).encode()


@dataclass(frozen=True)
class TrustedList:
    """A validated document paired with its original bytes."""

    snapshot: bytes
    document: _ListDocument

    @classmethod
    def read(cls, path: Path) -> TrustedList:
        """Load a canonical JSON document."""
        snapshot = path.read_bytes()
        document = _ListDocument.model_validate_json(snapshot)
        if snapshot != _dump(document.entries):
            raise ValueError("Trusted list is not in canonical JSON format.")
        return cls(snapshot, document)

    @property
    def digest(self) -> str:
        """Hash the original document."""
        return hashlib.sha256(self.snapshot).hexdigest()

    def groups(self) -> dict[int, list[VerifiedEntry]]:
        """Group verified entries by issue, preserving file order."""
        groups: dict[int, list[VerifiedEntry]] = {}
        for entry in self.document.entries:
            if isinstance(entry, VerifiedEntry):
                groups.setdefault(entry.issue_number, []).append(entry)
        return groups

    def without_issue(self, issue: int) -> bytes:
        """Return canonical bytes with only the selected issue removed."""
        remaining = [
            entry
            for entry in self.document.entries
            if not isinstance(entry, VerifiedEntry) or entry.issue_number != issue
        ]
        _ListDocument(entries=remaining)
        return _dump(remaining)


def fingerprint(entries: list[VerifiedEntry]) -> str:
    """Bind recheck history to the ordered entries for one issue."""
    return hashlib.sha256(_dump(list(entries))).hexdigest()
