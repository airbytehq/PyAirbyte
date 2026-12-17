# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
"""Synthetic signing material for MCP OAuth tests."""

from __future__ import annotations

import base64
import functools

from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.hazmat.primitives.serialization import (
    Encoding,
    NoEncryption,
    PrivateFormat,
)

from airbyte.mcp._oidc_token_signing import OidcAccessTokenSigningConfig
from airbyte.mcp.server import OIDC_RSA_PRIVATE_KEY_ENV


HASH_KEY = bytes(range(32))
CODE_VERIFIER = "v" * 43
ENCODED_HASH_KEY = base64.urlsafe_b64encode(HASH_KEY).decode().rstrip("=")


@functools.cache
def signing_pem() -> str:
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    return key.private_bytes(Encoding.PEM, PrivateFormat.PKCS8, NoEncryption()).decode()


@functools.cache
def make_signing_config() -> OidcAccessTokenSigningConfig:
    return OidcAccessTokenSigningConfig.from_pem(
        signing_pem(),
        user_hash_key=HASH_KEY,
        env_name=OIDC_RSA_PRIVATE_KEY_ENV,
    )
