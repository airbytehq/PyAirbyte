# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
"""Read and edit canonical trusted redirect lists."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator


if TYPE_CHECKING:
    from pathlib import Path


class LegacyEntry(BaseModel):
    """An explicitly grandfathered redirect URI."""

    model_config = ConfigDict(extra="forbid", strict=True)

    uri: str = Field(min_length=1)
    legacy: Literal[True]

    @field_validator("legacy", mode="before")
    @classmethod
    def _exact_bool(cls, value: object) -> Literal[True]:
        if value is not True:
            raise ValueError("Legacy entries must set legacy to true.")
        return value


class VerifiedEntry(BaseModel):
    """A redirect URI with verification metadata."""

    model_config = ConfigDict(extra="forbid", strict=True)

    uri: str = Field(min_length=1)
    verified_domain: str
    issue_number: int = Field(gt=0)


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
