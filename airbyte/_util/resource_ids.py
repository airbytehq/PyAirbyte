# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
"""Validation for Cloud resource IDs."""

from __future__ import annotations

import re
from typing import TypeGuard

from airbyte.exceptions import AirbyteLibInputError


_UUID_RE = re.compile(
    r"\A[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\Z", re.IGNORECASE
)


def is_uuid_string(value: object) -> TypeGuard[str]:
    """Return whether `value` is a string in hyphenated UUID form."""
    return isinstance(value, str) and _UUID_RE.fullmatch(value) is not None


def validate_resource_id(value: str, *, parameter: str) -> None:
    """Raise `AirbyteLibInputError` unless `value` is a hyphenated UUID."""
    if not is_uuid_string(value):
        raise AirbyteLibInputError(
            message=f"`{parameter}` must be a UUID.",
            guidance="Pass the UUID in hyphenated form.",
        )
