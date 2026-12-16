# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
"""Tests for deletion guard errors."""

from __future__ import annotations

from unittest.mock import Mock

import pytest

from airbyte._util import api_util
from airbyte.constants import CLOUD_API_ROOT
from airbyte.exceptions import AirbyteDeletionGuardError, AirbyteLibInputError
from airbyte.secrets.base import SecretString


WORKSPACE_ID = "11111111-1111-4111-8111-111111111111"
CONNECTION_ID = "22222222-2222-4222-8222-222222222222"
SOURCE_ID = "33333333-3333-4333-8333-333333333333"


@pytest.fixture
def no_api_calls(monkeypatch: pytest.MonkeyPatch) -> Mock:
    """Fail if a deletion guard test attempts an API call."""
    api_call = Mock(side_effect=AssertionError("Unexpected API call"))
    monkeypatch.setattr(api_util, "get_airbyte_server_instance", api_call)
    return api_call


def test_deletion_guard_error_renders_resource_details() -> None:
    resource_url = "https://cloud.airbyte.com/workspaces/w1/source/s1"
    error = AirbyteDeletionGuardError(
        resource_type="source",
        resource_name="prod source",
        resource_url=resource_url,
    )

    assert isinstance(error, AirbyteLibInputError)
    assert isinstance(error, ValueError)
    rendered = str(error)
    assert "delete-me" in rendered
    assert "source" in rendered
    assert "prod source" in rendered
    assert resource_url in rendered
    assert "explicitly consented" in rendered


def test_delete_source_raises_deletion_guard_error_before_api_call(
    no_api_calls: Mock,
) -> None:
    with pytest.raises(AirbyteDeletionGuardError) as error:
        api_util.delete_source(
            source_id=SOURCE_ID,
            source_name="prod source",
            workspace_id=WORKSPACE_ID,
            api_root=CLOUD_API_ROOT,
            client_id=None,
            client_secret=None,
            bearer_token=SecretString("x"),
            delete_guard=True,
        )

    assert (
        error.value.resource_url
        == f"https://cloud.airbyte.com/workspaces/{WORKSPACE_ID}/source/{SOURCE_ID}"
    )
    assert not no_api_calls.called


def test_delete_connection_raises_deletion_guard_error_before_api_call(
    no_api_calls: Mock,
) -> None:
    with pytest.raises(AirbyteDeletionGuardError) as error:
        api_util.delete_connection(
            connection_id=CONNECTION_ID,
            connection_name="prod connection",
            api_root=CLOUD_API_ROOT,
            workspace_id=WORKSPACE_ID,
            client_id=None,
            client_secret=None,
            bearer_token=SecretString("x"),
            delete_guard=True,
        )

    assert error.value.resource_url == (
        f"https://cloud.airbyte.com/workspaces/{WORKSPACE_ID}/connections/{CONNECTION_ID}"
    )
    assert not no_api_calls.called


def test_permanently_delete_workspace_raises_before_api_call(
    no_api_calls: Mock,
) -> None:
    with pytest.raises(AirbyteDeletionGuardError) as error:
        api_util.permanently_delete_workspace(
            workspace_id=WORKSPACE_ID,
            workspace_name="prod",
            api_root=CLOUD_API_ROOT,
            client_id=None,
            client_secret=None,
            bearer_token=SecretString("x"),
            delete_guard=True,
        )

    assert (
        error.value.resource_url
        == f"https://cloud.airbyte.com/workspaces/{WORKSPACE_ID}"
    )
    assert not no_api_calls.called
