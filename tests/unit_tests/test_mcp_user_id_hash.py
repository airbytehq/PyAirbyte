# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
"""Contract tests for the shared OAuth principal hash."""

from uuid import UUID

import pytest

from airbyte.mcp._user_id_hash import (
    decode_user_id_hash_key,
    hash_user_id,
    is_user_id_hash,
)


KEY = bytes(range(32))
KEY_ENCODED = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8"
OWNER_ID = "00000000-0000-4000-8000-000000000001"
OWNER_HASH = "v1:58e7008dc86da549f214a5051a7632898205e0a3f3a45c233350710d0851d88d"


@pytest.mark.parametrize(
    "owner_id", [OWNER_ID, OWNER_ID.replace("-", ""), "{" + OWNER_ID + "}"]
)
def test_owner_hash_vector(owner_id: str) -> None:
    assert hash_user_id(UUID(owner_id), key=KEY) == OWNER_HASH


def test_owner_hash_changes_with_identity_or_key() -> None:
    owner = UUID(OWNER_ID)
    assert hash_user_id(UUID(int=owner.int + 1), key=KEY) != OWNER_HASH
    assert hash_user_id(owner, key=bytes(32)) != OWNER_HASH
    with pytest.raises(ValueError, match="32 bytes"):
        hash_user_id(owner, key=b"short")


@pytest.mark.parametrize(
    "value", [None, OWNER_HASH[3:], OWNER_HASH.upper(), OWNER_HASH + "\n"]
)
def test_reject_noncanonical_claim(value: object) -> None:
    assert is_user_id_hash(OWNER_HASH)
    assert not is_user_id_hash(value)


@pytest.mark.parametrize(
    "value", ["", "abc!", "A", "short", KEY_ENCODED + "=", " " + KEY_ENCODED]
)
def test_invalid_hash_key(value: str) -> None:
    with pytest.raises(ValueError, match="AIRBYTE_MCP_TELEMETRY_HMAC_KEY"):
        decode_user_id_hash_key(value)


def test_decode_hash_key() -> None:
    assert decode_user_id_hash_key(KEY_ENCODED) == KEY
