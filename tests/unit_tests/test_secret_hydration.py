# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
"""Unit tests for schema-aware secret hydration and type casting."""

from __future__ import annotations

from typing import Any
from unittest.mock import MagicMock

import pytest
from airbyte import exceptions as exc
from airbyte._connector_base import ConnectorBase
from airbyte.secrets.base import SecretString
from airbyte.secrets.hydration import hydrate_secrets
from airbyte_protocol.models import ConnectorSpecification

POSTGRES_LIKE_SPEC: dict[str, Any] = {
    "$schema": "http://json-schema.org/draft-07/schema#",
    "type": "object",
    "required": ["host", "port"],
    "definitions": {
        "PortNumber": {"type": "integer"},
    },
    "properties": {
        "host": {"type": "string"},
        "port": {"type": "integer"},
        "timeout": {"type": "number"},
        "ssl": {"type": "boolean"},
        "nullable_port": {"type": ["integer", "null"]},
        "anyof_port": {"anyOf": [{"type": "integer"}, {"type": "null"}]},
        "string_or_int": {"type": ["string", "integer"]},
        "ref_port": {"$ref": "#/definitions/PortNumber"},
        "extra_ports": {
            "type": "array",
            "items": {"type": "integer"},
        },
        "replicas": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "host": {"type": "string"},
                    "port": {"type": "integer"},
                },
            },
        },
        "tunnel_method": {
            "type": "object",
            "oneOf": [
                {
                    "properties": {
                        "tunnel_method": {"const": "NO_TUNNEL"},
                    },
                },
                {
                    "properties": {
                        "tunnel_method": {"const": "SSH_KEY_AUTH"},
                        "tunnel_host": {"type": "string"},
                        "tunnel_port": {"type": "integer"},
                    },
                },
            ],
        },
    },
}


class _DummyConnector(ConnectorBase):
    """Minimal ConnectorBase subclass for testing config hydration & validation."""

    connector_type = "source"

    def __init__(self, spec_schema: dict[str, Any]) -> None:
        executor = MagicMock()
        super().__init__(executor=executor, name="source-dummy")
        self._dummy_spec = ConnectorSpecification(connectionSpecification=spec_schema)

    def _get_spec(self, *, force_refresh: bool = False) -> ConnectorSpecification:
        self._spec = self._dummy_spec
        return self._dummy_spec


def test_hydrate_secrets_casts_numeric_and_boolean_fields(monkeypatch: pytest.MonkeyPatch) -> None:
    """Secret references targeting integer, number, and boolean fields are cast per schema."""
    monkeypatch.setenv("TEST_PORT", "5432")
    monkeypatch.setenv("TEST_TIMEOUT", "30.5")
    monkeypatch.setenv("TEST_SSL", "true")
    monkeypatch.setenv("TEST_HOST", "db.example.com")

    raw_config = {
        "host": "secret_reference::TEST_HOST",
        "port": "secret_reference::TEST_PORT",
        "timeout": "secret_reference::TEST_TIMEOUT",
        "ssl": "secret_reference::TEST_SSL",
    }

    hydrated = hydrate_secrets(raw_config, spec_json_schema=POSTGRES_LIKE_SPEC)

    assert hydrated["host"] == "db.example.com"
    assert isinstance(hydrated["host"], SecretString)
    assert hydrated["port"] == 5432
    assert type(hydrated["port"]) is int
    assert hydrated["timeout"] == pytest.approx(30.5)
    assert type(hydrated["timeout"]) is float
    assert hydrated["ssl"] is True
    # Original dict is not mutated.
    assert raw_config["port"] == "secret_reference::TEST_PORT"


def test_hydrate_secrets_without_schema_preserves_string_behavior(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Without a schema, hydrate_secrets keeps resolved secrets as SecretString."""
    monkeypatch.setenv("TEST_PORT", "5432")

    hydrated = hydrate_secrets({"port": "secret_reference::TEST_PORT"})

    assert hydrated["port"] == "5432"
    assert isinstance(hydrated["port"], SecretString)


def test_hydrate_secrets_handles_nullable_refs_oneof_and_arrays(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Schema resolution works across nullable types, $ref, oneOf discriminators, and arrays."""
    monkeypatch.setenv("TEST_PORT", "5432")
    monkeypatch.setenv("TEST_TUNNEL_PORT", "22")
    monkeypatch.setenv("TEST_REPLICA_PORT", "5433")

    config = {
        "host": "localhost",
        "port": "secret_reference::TEST_PORT",
        "nullable_port": "secret_reference::TEST_PORT",
        "anyof_port": "secret_reference::TEST_PORT",
        "string_or_int": "secret_reference::TEST_PORT",
        "ref_port": "secret_reference::TEST_PORT",
        "extra_ports": ["secret_reference::TEST_PORT", "secret_reference::TEST_REPLICA_PORT"],
        "replicas": [{"host": "replica-1", "port": "secret_reference::TEST_REPLICA_PORT"}],
        "tunnel_method": {
            "tunnel_method": "SSH_KEY_AUTH",
            "tunnel_host": "bastion.internal",
            "tunnel_port": "secret_reference::TEST_TUNNEL_PORT",
        },
    }

    hydrated = hydrate_secrets(config, spec_json_schema=POSTGRES_LIKE_SPEC)

    assert hydrated["nullable_port"] == 5432
    assert type(hydrated["nullable_port"]) is int
    assert hydrated["anyof_port"] == 5432
    assert type(hydrated["anyof_port"]) is int
    # Union that allows string keeps SecretString unchanged.
    assert hydrated["string_or_int"] == "5432"
    assert isinstance(hydrated["string_or_int"], SecretString)
    assert hydrated["ref_port"] == 5432
    assert hydrated["extra_ports"] == [5432, 5433]
    assert hydrated["replicas"][0]["port"] == 5433
    assert hydrated["tunnel_method"]["tunnel_port"] == 22


def test_hydrate_secrets_handles_secret_string_and_ignores_plain_strings(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Direct SecretString values are cast, while plain string literals are left untouched."""
    hydrated_secret = hydrate_secrets(
        {"host": "localhost", "port": SecretString("5432")},
        spec_json_schema=POSTGRES_LIKE_SPEC,
    )
    assert hydrated_secret["port"] == 5432
    assert type(hydrated_secret["port"]) is int

    hydrated_literal = hydrate_secrets(
        {"host": "localhost", "port": "5432"},
        spec_json_schema=POSTGRES_LIKE_SPEC,
    )
    assert hydrated_literal["port"] == "5432"
    assert type(hydrated_literal["port"]) is str


def test_hydrate_secrets_invalid_numeric_falls_back_for_validation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Non-numeric or non-finite secret values stay as strings so validation catches them."""
    monkeypatch.setenv("BAD_PORT", "not_a_number")
    monkeypatch.setenv("INF_TIMEOUT", "inf")

    hydrated = hydrate_secrets(
        {
            "host": "localhost",
            "port": "secret_reference::BAD_PORT",
            "timeout": "secret_reference::INF_TIMEOUT",
        },
        spec_json_schema=POSTGRES_LIKE_SPEC,
    )
    assert hydrated["port"] == "not_a_number"
    assert hydrated["timeout"] == "inf"


def test_connector_set_config_and_hydrated_config_with_numeric_secret(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """ConnectorBase validates and hydrates numeric secret references end-to-end."""
    monkeypatch.setenv("MY_PORT_SECRET", "5432")

    connector = _DummyConnector(POSTGRES_LIKE_SPEC)
    connector.set_config(
        {
            "host": "localhost",
            "port": "secret_reference::MY_PORT_SECRET",
        },
        validate=True,
    )

    assert connector._hydrated_config["port"] == 5432
    assert type(connector._hydrated_config["port"]) is int


def test_connector_validation_fails_on_invalid_numeric_secret(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Invalid secret values still raise AirbyteConnectorValidationFailedError."""
    monkeypatch.setenv("MY_BAD_PORT", "abc")

    connector = _DummyConnector(POSTGRES_LIKE_SPEC)
    with pytest.raises(exc.AirbyteConnectorValidationFailedError):
        connector.set_config(
            {
                "host": "localhost",
                "port": "secret_reference::MY_BAD_PORT",
            },
            validate=True,
        )
