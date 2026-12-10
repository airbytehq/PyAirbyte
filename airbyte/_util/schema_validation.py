# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
"""Validate connector configuration without retrieving external schemas."""

from __future__ import annotations

from typing import Any

import jsonschema
from referencing import Registry


_OFFLINE_REGISTRY = Registry()


def validate_config_against_schema(config: dict[str, Any], schema: dict[str, Any]) -> None:
    """Validate connector config with in-memory schema references only."""
    jsonschema.validate(instance=config, schema=schema, registry=_OFFLINE_REGISTRY)
