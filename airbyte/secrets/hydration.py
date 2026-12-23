# Copyright (c) 2025 Airbyte, Inc., all rights reserved.
"""Secret hydration for Airbyte connectors."""

import math
from collections.abc import Iterator
from copy import deepcopy
from functools import lru_cache
from typing import Any, cast

import requests
import yaml

from airbyte.constants import AIRBYTE_OFFLINE_MODE, SECRETS_HYDRATION_PREFIX
from airbyte.exceptions import PyAirbyteInternalError
from airbyte.secrets.base import SecretString
from airbyte.secrets.util import get_secret


GLOBAL_MASK_KEYS_URL = "https://connectors.airbyte.com/files/registries/v0/specs_secrets_mask.yaml"


def _resolve_schema_ref(
    schema: dict[str, Any],
    root_schema: dict[str, Any],
    *,
    _seen: frozenset[str] = frozenset(),
) -> dict[str, Any]:
    """Resolve local JSON Pointer `$ref` entries against `root_schema`."""
    ref = schema.get("$ref")
    if not isinstance(ref, str) or not ref.startswith("#/") or ref in _seen:
        return schema

    target: object = root_schema
    for part in ref[2:].split("/"):
        unescaped = part.replace("~1", "/").replace("~0", "~")
        if isinstance(target, dict) and unescaped in target:
            target = target[unescaped]
        else:
            return schema

    if isinstance(target, dict):
        return _resolve_schema_ref(target, root_schema, _seen=_seen | {ref})

    return schema


def _branch_matches_config(
    branch: dict[str, Any],
    config: dict[str, Any],
    root_schema: dict[str, Any],
) -> bool:
    """Return True if `const` / single-value `enum` discriminators in `branch` match `config`."""
    resolved = _resolve_schema_ref(branch, root_schema)
    props = resolved.get("properties")
    if not isinstance(props, dict):
        return True

    for prop_name, prop_schema in props.items():
        if prop_name not in config or not isinstance(prop_schema, dict):
            continue
        prop_resolved = _resolve_schema_ref(prop_schema, root_schema)
        if "const" in prop_resolved and config[prop_name] != prop_resolved["const"]:
            return False
        enum_vals = prop_resolved.get("enum")
        if (
            isinstance(enum_vals, list)
            and len(enum_vals) == 1
            and config[prop_name] != enum_vals[0]
        ):
            return False

    return True


def _get_property_schemas(
    key: str,
    config: dict[str, Any],
    schema: dict[str, Any] | None,
    root_schema: dict[str, Any] | None,
) -> list[dict[str, Any]]:
    """Find all applicable JSON subschemas for `key` within `schema`."""
    if not isinstance(schema, dict) or root_schema is None:
        return []

    resolved = _resolve_schema_ref(schema, root_schema)
    found: list[dict[str, Any]] = []

    properties = resolved.get("properties")
    if isinstance(properties, dict) and isinstance(properties.get(key), dict):
        found.append(_resolve_schema_ref(properties[key], root_schema))

    for combiner in ("allOf", "oneOf", "anyOf"):
        branches = resolved.get(combiner)
        if not isinstance(branches, list):
            continue
        matching_branches = [
            b
            for b in branches
            if isinstance(b, dict) and _branch_matches_config(b, config, root_schema)
        ]
        candidates = matching_branches or branches
        for branch in candidates:
            if isinstance(branch, dict):
                found.extend(_get_property_schemas(key, config, branch, root_schema))

    if not found:
        additional = resolved.get("additionalProperties")
        if isinstance(additional, dict):
            found.append(_resolve_schema_ref(additional, root_schema))

    return found


def _extract_schema_types(
    resolved: dict[str, Any],
    root_schema: dict[str, Any] | None,
) -> list[str]:
    """Extract declared JSON Schema scalar types from a resolved field schema."""
    schema_types: list[str] = []
    raw_type = resolved.get("type")
    if isinstance(raw_type, str):
        schema_types.append(raw_type)
    elif isinstance(raw_type, list):
        schema_types.extend(t for t in raw_type if isinstance(t, str))

    for combiner in ("allOf", "anyOf", "oneOf"):
        branches = resolved.get(combiner)
        if not isinstance(branches, list):
            continue
        for branch in branches:
            if not isinstance(branch, dict):
                continue
            b_resolved = (
                _resolve_schema_ref(branch, root_schema) if root_schema is not None else branch
            )
            schema_types.extend(_extract_schema_types(b_resolved, root_schema))

    return schema_types


def _try_parse_int(stripped: str) -> int | None:
    """Parse an integer string or return None."""
    try:
        return int(stripped)
    except ValueError:
        return None


def _try_parse_number(stripped: str) -> int | float | None:
    """Parse a JSON number preserving integer precision before falling back to float."""
    int_val = _try_parse_int(stripped)
    if int_val is not None:
        return int_val
    try:
        parsed = float(stripped)
    except ValueError:
        return None
    return parsed if math.isfinite(parsed) else None


def _try_parse_scalar(
    stripped: str,
    schema_types: list[str],
) -> int | float | bool | None:
    """Try each allowed scalar type in `schema_types` before falling back to None."""
    if "integer" in schema_types:
        int_val = _try_parse_int(stripped)
        if int_val is not None:
            return int_val

    if "number" in schema_types:
        num_val = _try_parse_number(stripped)
        if num_val is not None:
            return num_val

    if "boolean" in schema_types:
        lowered = stripped.lower()
        if lowered == "true":
            return True
        if lowered == "false":
            return False

    return None


def _cast_secret_value(
    value: SecretString,
    field_schemas: list[dict[str, Any]],
    root_schema: dict[str, Any] | None,
) -> SecretString | int | float | bool:
    """Cast a resolved secret string to the scalar type declared in `field_schemas`.

    If no schema is present, any applicable schema allows `string`, or casting fails,
    the original `SecretString` is returned unchanged so downstream validation reports
    any mismatch.
    """
    if not field_schemas:
        return value

    schema_types: list[str] = []
    for field_schema in field_schemas:
        resolved = (
            _resolve_schema_ref(field_schema, root_schema)
            if root_schema is not None
            else field_schema
        )
        schema_types.extend(_extract_schema_types(resolved, root_schema))

    if not schema_types or "string" in schema_types:
        return value

    parsed = _try_parse_scalar(str(value).strip(), schema_types)
    return value if parsed is None else parsed


def _contains_secret_values(value: object) -> bool:
    """Return True if `value` contains any `secret_reference::` string or `SecretString`."""
    if isinstance(value, SecretString):
        return True
    if isinstance(value, str):
        return value.startswith(SECRETS_HYDRATION_PREFIX)
    if isinstance(value, dict):
        return any(_contains_secret_values(v) for v in value.values())
    if isinstance(value, list):
        return any(_contains_secret_values(v) for v in value)
    return False


def _collect_secret_paths(
    value: object,
    prefix: tuple[str | int, ...] = (),
) -> set[tuple[str | int, ...]]:
    """Collect paths to all `secret_reference::` and `SecretString` leaves."""
    if isinstance(value, SecretString) or (
        isinstance(value, str) and value.startswith(SECRETS_HYDRATION_PREFIX)
    ):
        return {prefix}
    paths: set[tuple[str | int, ...]] = set()
    if isinstance(value, dict):
        for key, item in value.items():
            paths.update(_collect_secret_paths(item, (*prefix, key)))
    elif isinstance(value, list):
        for idx, item in enumerate(value):
            paths.update(_collect_secret_paths(item, (*prefix, idx)))
    return paths


def _redact_secret_paths(
    value: object,
    secret_paths: set[tuple[str | int, ...]],
    prefix: tuple[str | int, ...] = (),
) -> object:
    """Return a copy of `value` with all secret paths replaced by `'****'`."""
    if prefix in secret_paths:
        return "****"
    if isinstance(value, dict):
        return {
            key: _redact_secret_paths(item, secret_paths, (*prefix, key))
            for key, item in value.items()
        }
    if isinstance(value, list):
        return [
            _redact_secret_paths(item, secret_paths, (*prefix, idx))
            for idx, item in enumerate(value)
        ]
    return value


def _get_items_schemas(
    field_schemas: list[dict[str, Any]],
    root_schema: dict[str, Any] | None,
) -> list[dict[str, Any]]:
    """Extract `items` subschemas from `field_schemas`."""
    items_schemas: list[dict[str, Any]] = []
    for field_schema in field_schemas:
        items = field_schema.get("items")
        if isinstance(items, dict):
            items_schemas.append(
                _resolve_schema_ref(items, root_schema) if root_schema is not None else items
            )
    return items_schemas


def _hydrate_list(
    items: list[Any],
    items_schemas: list[dict[str, Any]],
    root_schema: dict[str, Any] | None,
) -> None:
    """Hydrate and cast secret entries inside a list."""
    item_schema = {"anyOf": items_schemas} if len(items_schemas) > 1 else (
        items_schemas[0] if items_schemas else None
    )
    for idx, item in enumerate(items):
        if isinstance(item, dict):
            _hydrate_recursive(item, schema=item_schema, root_schema=root_schema)
        elif isinstance(item, str) and item.startswith(SECRETS_HYDRATION_PREFIX):
            items[idx] = _cast_secret_value(get_secret(item), items_schemas, root_schema)
        elif isinstance(item, SecretString):
            items[idx] = _cast_secret_value(item, items_schemas, root_schema)


def _hydrate_recursive(
    config: dict,
    schema: dict[str, Any] | None = None,
    root_schema: dict[str, Any] | None = None,
) -> None:
    """Recursively hydrate secrets in the given configuration dictionary.

    Resolves direct `secret_reference::` values before matching schema branches so
    discriminator fields work regardless of dictionary key order.
    """
    # Pass 1: resolve direct secret references so discriminator values are available.
    secret_keys: set[str] = set()
    for key, value in config.items():
        if isinstance(value, str) and value.startswith(SECRETS_HYDRATION_PREFIX):
            config[key] = get_secret(value)
            secret_keys.add(key)
        elif isinstance(value, SecretString):
            secret_keys.add(key)

    # Pass 2: match schema branches using resolved discriminators, then cast & recurse.
    for key, value in config.items():
        field_schemas = _get_property_schemas(key, config, schema, root_schema)
        if isinstance(value, dict):
            nested_schema = (
                {"anyOf": field_schemas}
                if len(field_schemas) > 1
                else (field_schemas[0] if field_schemas else None)
            )
            _hydrate_recursive(value, schema=nested_schema, root_schema=root_schema)
        elif isinstance(value, list):
            _hydrate_list(value, _get_items_schemas(field_schemas, root_schema), root_schema)
        elif key in secret_keys and isinstance(value, SecretString):
            config[key] = _cast_secret_value(value, field_schemas, root_schema)


def hydrate_secrets(
    config: dict,
    spec_json_schema: dict[str, Any] | None = None,
) -> dict:
    """Hydrate secrets in the given configuration dictionary.

    A new dictionary is created with secrets resolved, leaving the original unchanged.
    When `spec_json_schema` is provided, resolved secrets targeting non-string scalar
    fields (such as `integer`, `number`, or `boolean`) are cast to the schema's type.

    Args:
        config (dict): The configuration dictionary to hydrate.
        spec_json_schema (dict | None): Optional connector `connectionSpecification`
            JSON schema used to cast resolved secrets to their expected types.

    Returns:
        dict: The hydrated configuration dictionary with secrets resolved.
    """
    result: dict = deepcopy(config)
    _hydrate_recursive(result, schema=spec_json_schema, root_schema=spec_json_schema)
    return result


def deep_update(
    target: dict,
    source: dict,
) -> None:
    """Recursively update the target dictionary with values from the source dictionary.

    This is most often used to merge a non-secret configuration with a secret one, allowing
    users to keep non-secret config in source control while secrets are stored securely in
    a second configuration file or in environment variables.
    """
    for key, value in source.items():
        if isinstance(value, dict) and key in target and isinstance(target[key], dict):
            deep_update(target[key], value)
        else:
            target[key] = value


def _walk_dict(
    d: dict[str, Any],
    breadcrumb: list[str] | None = None,
) -> Iterator[tuple[list[str], Any]]:
    """Walk through a dictionary and yield paths to each leaf node.

    Yields tuples of (path, value) where path is a list of keys leading to the value.
    """
    breadcrumb = breadcrumb or []
    for key, val in d.items():
        new_path: list[str] = [*breadcrumb, key]
        if isinstance(val, dict):
            yield from _walk_dict(val, new_path)
        else:
            yield new_path, val


@lru_cache
def _get_global_secrets_mask() -> list[str]:
    """Get the list of properties to mask from the spec mask file."""
    if AIRBYTE_OFFLINE_MODE:
        # In offline mode, we cannot fetch the global mask keys.
        # We return an empty list to avoid masking any keys.
        return []

    response = requests.get(
        GLOBAL_MASK_KEYS_URL,
        allow_redirects=True,
    )
    if not response.ok:
        raise PyAirbyteInternalError(
            "Failed to parse spec mask.",
            log_text=response.content.decode("utf-8"),
        ) from None

    try:
        return cast("list[str]", yaml.safe_load(response.content)["properties"])

    except Exception as ex:
        raise PyAirbyteInternalError(
            "Failed to parse spec mask.",
            original_exception=ex,
        ) from None


def _get_connector_secrets_mask(
    spec_json_schema: dict[str, Any],
) -> list[str]:
    """Get the list of properties to mask from the connector spec."""
    result: list[str] = []
    for field_keys, field_value in _walk_dict(spec_json_schema):
        if isinstance(field_value, dict):
            is_secret: bool = any(
                (
                    field_value.get("writeOnly") is True,
                    field_value.get("format") == "password",
                    field_value.get("airbyte_secret") is True,
                )
            )
            if is_secret:
                result.append(field_keys[-1])

    return result


def detect_hardcoded_secrets(
    config: dict[str, Any],
    spec_json_schema: dict[str, Any] | None = None,
) -> list[list[str]]:
    """Detect hardcoded secrets in config.

    Apply this check before transmitting config over unsecured channels, to understand
    if the configuration contains hardcoded secrets.

    The recommended practice is to use environment variables or a secrets manager
    to store sensitive information, rather than hardcoding them in the configuration.

    To pass by reference, instead use the pattern `secret_reference::SECRET_NAME`,
    where `SECRET_NAME` is the name of the environment variable or a secret known
    by a registered secrets manager.
    """
    hardcoded_secrets: list[list[str]] = []
    secrets_mask: list[str] = (
        _get_global_secrets_mask()
        if spec_json_schema is None
        else _get_connector_secrets_mask(spec_json_schema)
    )

    for field_keys, field_value in _walk_dict(config):
        if (
            any(field_key in secrets_mask for field_key in field_keys)
            and isinstance(field_value, str)
            and not field_value.startswith(SECRETS_HYDRATION_PREFIX)
        ):
            hardcoded_secrets.append(field_keys)

    return hardcoded_secrets
