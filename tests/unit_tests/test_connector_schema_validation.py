# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
"""Unit tests for offline connector schema validation."""

from __future__ import annotations

from types import SimpleNamespace
from typing import TYPE_CHECKING
from unittest.mock import Mock

import pytest
from referencing.exceptions import Unresolvable

from airbyte._util import registry_spec
from airbyte.cloud.connectors import CustomCloudSourceDefinition
from airbyte.cloud.models import CloudCustomSourceDefinitionInfo
from airbyte.cloud.workspaces import CloudWorkspace
from airbyte.exceptions import AirbyteConnectorValidationFailedError
from airbyte.sources.base import Source


if TYPE_CHECKING:
    from collections.abc import Iterator


@pytest.fixture(
    params=[
        "http://schema.example.invalid/config.json",
        "https://schema.example.invalid/config.json",
        "file:///schema.json",
    ]
)
def external_schema(
    request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch
) -> Iterator[dict[str, str]]:
    urlopen = Mock(side_effect=AssertionError("Schema validation must not open a URL."))
    monkeypatch.setattr("urllib.request.urlopen", urlopen)
    yield {"$ref": request.param}
    urlopen.assert_not_called()


def _cloud_definition(schema: dict) -> CustomCloudSourceDefinition:
    definition = CustomCloudSourceDefinition(
        workspace=CloudWorkspace(workspace_id="workspace-id", bearer_token="token"),
        definition_id="definition-id",
        definition_type="yaml",
    )
    definition._definition_info = CloudCustomSourceDefinitionInfo(
        definition_id="definition-id",
        name="Custom source",
        version="0.1.0",
        manifest={"spec": {"connection_specification": schema}},
    )
    return definition


def test_cloud_connector_does_not_retrieve_external_schema(
    external_schema: dict,
) -> None:
    with pytest.raises(Unresolvable):
        _cloud_definition(external_schema).validate_config({})


def test_cloud_connector_validates_local_schema_reference() -> None:
    definition = _cloud_definition({
        "$schema": "http://json-schema.org/draft-07/schema#",
        "definitions": {"greeting": {"type": "string"}},
        "properties": {"greeting": {"$ref": "#/definitions/greeting"}},
    })

    definition.validate_config({"greeting": "hello"})

    with pytest.raises(AirbyteConnectorValidationFailedError, match=r"\$\.greeting"):
        definition.validate_config({"greeting": 1})


def test_local_connector_does_not_retrieve_external_schema(
    external_schema: dict,
) -> None:
    source = Source(executor=Mock(), name="test-source")
    source._spec = SimpleNamespace(connectionSpecification=external_schema)
    source.set_config({}, validate=False)

    with pytest.raises(Unresolvable):
        source.validate_config()


def test_registry_validation_does_not_retrieve_external_schema(
    external_schema: dict, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        registry_spec,
        "get_connector_spec_from_registry",
        Mock(return_value=external_schema),
    )

    is_valid, error = registry_spec.validate_connector_config_from_registry(
        "test-source", {}
    )

    assert not is_valid
    assert error is not None
    assert "Unresolvable:" in error
