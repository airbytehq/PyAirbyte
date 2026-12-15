# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
"""Unit tests for Cloud resource ID validation."""

from __future__ import annotations

import pytest

from airbyte._util.resource_ids import validate_resource_id
from airbyte.exceptions import AirbyteLibInputError


@pytest.mark.parametrize(
    ("value", "is_valid"),
    [
        pytest.param("12345678-90ab-cdef-1234-567890abcdef", True, id="lowercase"),
        pytest.param("12345678-90AB-CDEF-1234-567890ABCDEF", True, id="uppercase"),
        pytest.param("12345678-90Ab-cDeF-1234-567890aBcDeF", True, id="mixed_case"),
        pytest.param("00000000-0000-0000-0000-000000000000", True, id="nil"),
        pytest.param("not-a-uuid", False, id="not_a_uuid"),
        pytest.param("", False, id="empty"),
        pytest.param("1234567890abcdef1234567890abcdef", False, id="undashed"),
        pytest.param("{12345678-90ab-cdef-1234-567890abcdef}", False, id="braced"),
        pytest.param(None, False, id="non_string"),
    ],
)
def test_validate_resource_id(value: object, is_valid: bool) -> None:
    if is_valid:
        validate_resource_id(value, parameter="source_id")  # type: ignore[arg-type]
        return
    with pytest.raises(AirbyteLibInputError, match="`source_id` must be a UUID."):
        validate_resource_id(value, parameter="source_id")  # type: ignore[arg-type]
