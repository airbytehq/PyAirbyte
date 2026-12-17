# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
"""Compute a stable, keyed digest of a verified OAuth principal."""

from __future__ import annotations

import base64
import hmac
import re
from typing import TYPE_CHECKING


if TYPE_CHECKING:
    from uuid import UUID


USER_ID_HASH_KEY_ENV = "AIRBYTE_MCP_TELEMETRY_HMAC_KEY"
_KEY_PATTERN = re.compile(r"[A-Za-z0-9_-]+")
_KEY_LENGTH = 32
_HASH_PATTERN = re.compile(r"v1:[0-9a-f]{64}")


def decode_user_id_hash_key(encoded: str) -> bytes:
    """Decode an unpadded base64url representation of a 32-byte key."""
    msg = f"{USER_ID_HASH_KEY_ENV} must be a 32-byte key encoded as unpadded base64url."
    if not _KEY_PATTERN.fullmatch(encoded):
        raise ValueError(msg)
    try:
        key = base64.urlsafe_b64decode(encoded + "=" * (-len(encoded) % 4))
    except ValueError:
        raise ValueError(msg) from None
    if len(key) != _KEY_LENGTH:
        raise ValueError(msg)
    return key


def is_user_id_hash(value: object) -> bool:
    """Check the wire format of a canonical owner hash."""
    return isinstance(value, str) and _HASH_PATTERN.fullmatch(value) is not None


def hash_user_id(user_id: UUID, *, key: bytes) -> str:
    """Hash the canonical Airbyte user UUID returned by the platform."""
    if len(key) != _KEY_LENGTH:
        msg = "The decoded user hash key must be 32 bytes."
        raise ValueError(msg)
    return "v1:" + hmac.digest(key, str(user_id).encode("utf-8"), "sha256").hex()
