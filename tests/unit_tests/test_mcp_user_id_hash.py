# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
"""Contract tests for the shared OAuth principal hash."""

import pytest
from fastmcp.server.auth import AccessToken

from airbyte.mcp._user_id_hash import decode_user_id_hash_key, hash_user_id


KEY = bytes(range(32))
KEY_ENCODED = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8"
ISSUER = "https://idp.example/realms"
APPLICATION = f"{ISSUER}/_airbyte-application-clients"


def _token(**claims: object) -> AccessToken:
    return AccessToken(token="synthetic", client_id="client", scopes=[], claims=claims)


@pytest.mark.parametrize(
    ("claims", "digest"),
    [
        (
            {"iss": f"{ISSUER}/main", "sub": "alice", "user_id": "other"},
            "8a12f1699ab762959b7081f3f88c75da0915dacb24207d8a7493bc16a0592e15",
        ),
        (
            {"iss": f"{ISSUER}/acme", "sub": "alice"},
            "5f4fc521eadcef055cf467f2879bf895e039e08b2f3bffee898c05888a69d644",
        ),
        (
            {"iss": f"{APPLICATION}/", "user_id": "alice"},
            "9aa80a844bc7f4e7111d30c7c28e024ff06029bac8cabdb5395be10a0d12b678",
        ),
        (
            {"iss": APPLICATION, "sub": "alice", "user_id": " "},
            "7ded3a04c7e28d9f5e22a0bcdf754f32eb8ddf4fa288a2b4140b2450bd4e6f13",
        ),
        (
            {"iss": f"{ISSUER}/main", "sub": 'é, "x"'},
            "cba1e59fdbbc0e61120bcc066a704cd4fa9698ad06ce23a97ad2e137b27b1dc0",
        ),
    ],
)
def test_fixed_principal_vectors(claims: dict[str, str], digest: str) -> None:
    assert hash_user_id(_token(**claims), key=KEY) == digest


@pytest.mark.parametrize(
    "claims",
    [
        {},
        {"iss": " ", "sub": "user"},
        {"iss": ISSUER},
        {"iss": ISSUER, "sub": 7},
        {"iss": ISSUER, "sub": " "},
    ],
)
def test_missing_principal(claims: dict[str, object]) -> None:
    assert hash_user_id(_token(**claims), key=KEY) is None


def test_hash_preserves_identity_and_ignores_token_details() -> None:
    token = _token(iss=ISSUER, sub="alice")
    digest = hash_user_id(token, key=KEY)
    assert digest == hash_user_id(
        _token(iss=ISSUER, sub="alice", jti="different", exp=100), key=KEY
    )
    assert digest != hash_user_id(_token(iss=ISSUER, sub=" alice"), key=KEY)
    assert digest != hash_user_id(token, key=bytes(32))
    assert hash_user_id(None, key=KEY) is None
    with pytest.raises(ValueError, match="32 bytes"):
        hash_user_id(token, key=b"short")


@pytest.mark.parametrize(
    "value", ["", "abc!", "A", "short", KEY_ENCODED + "=", " " + KEY_ENCODED]
)
def test_invalid_hash_key(value: str) -> None:
    with pytest.raises(ValueError, match="AIRBYTE_MCP_TELEMETRY_HMAC_KEY"):
        decode_user_id_hash_key(value)


def test_decode_hash_key() -> None:
    assert decode_user_id_hash_key(KEY_ENCODED) == KEY
