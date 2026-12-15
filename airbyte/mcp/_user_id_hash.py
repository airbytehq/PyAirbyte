# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
"""Compute a stable, keyed digest of a verified OAuth principal."""

from __future__ import annotations

import base64
import hmac
import json
import re
from typing import TYPE_CHECKING, Any


if TYPE_CHECKING:
    from fastmcp.server.auth import AccessToken


USER_ID_HASH_KEY_ENV = "AIRBYTE_MCP_TELEMETRY_HMAC_KEY"
_KEY_PATTERN = re.compile(r"[A-Za-z0-9_-]+")
_KEY_LENGTH = 32
_APPLICATION_REALM_SUFFIX = "/realms/_airbyte-application-clients"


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


def _claim(claims: dict[str, Any], name: str) -> str | None:
    value = claims.get(name)
    return value if isinstance(value, str) and value.strip() else None


def hash_user_id(token: AccessToken | None, *, key: bytes) -> str | None:
    """Hash the issuer-scoped principal of an already verified token."""
    return hash_verified_user_claims((token.claims or {}) if token else {}, key=key)


def hash_verified_user_claims(claims: dict[str, Any], *, key: bytes) -> str | None:
    """Hash the principal from trusted claims."""
    if len(key) != _KEY_LENGTH:
        msg = "The decoded user hash key must be 32 bytes."
        raise ValueError(msg)
    if (issuer := _claim(claims, "iss")) is None:
        return None
    subject = _claim(claims, "sub")
    if issuer.rstrip("/").endswith(_APPLICATION_REALM_SUFFIX):
        owner = _claim(claims, "user_id")
        kind, principal_id = ("user", owner) if owner is not None else ("application", subject)
    else:
        kind, principal_id = "user", subject
    if principal_id is None:
        return None
    message = json.dumps((issuer, kind, principal_id), separators=(",", ":"), ensure_ascii=True)
    return hmac.digest(key, message.encode("utf-8"), "sha256").hex()
