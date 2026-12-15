# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
"""Internal helpers for Connector Builder projects: manifest text, specs, and readiness."""

from __future__ import annotations

import difflib
import re
from pathlib import Path
from typing import Any

import yaml

from airbyte import exceptions as exc
from airbyte.cloud.connector_builder._models import (
    ConnectorBuilderReadinessCheck,
    ConnectorBuilderStreamReadiness,
    ManifestTextEditMode,
    ReadinessCheckResult,
)


_MANIFEST_KEYS = frozenset({"streams", "definitions", "check"})
_YAML_LINE_WIDTH = 2**31 - 1
_MAX_INLINE_MANIFEST_BYTES = 2 * 1024 * 1024
_MAX_MANIFEST_DIFF_BYTES = 64 * 1024
_MAX_MANIFEST_DIFF_LINES = 512
_MANIFEST_DIFF_CONTEXT_LINES = 3
_DIFF_HUNK_STARTS = re.compile(r"^@@ -(\d+)(,\d+)? \+(\d+)(,\d+)? @@")
_SECRETS_MASK = "**********"
"""Placeholder Cloud returns instead of a stored secret value."""
CONNECTOR_BUILDER_TEST_DESTINATION_NAME = "Connector Builder Test (No-op)"
"""Name of the no-op destination that full syncs find or create by default."""
TEST_READ_MAX_RECORDS = 5_000
"""Most records read per stream by `_run_readiness_checks()`."""
TEST_READ_MAX_PAGES = 20
TEST_READ_MAX_SLICES = 20


def unwrap_builder_manifest(value: object) -> dict[str, Any] | None:
    """Return the connector manifest from a builder manifest payload.

    Some builder projects store their draft as a `DeclarativeSourceManifest`
    envelope (`{"manifest": {...}, "spec": ..., "version": ...}`) rather than
    the bare manifest; unwrap that envelope so the result matches the shape of
    `manifest`.
    """
    if not isinstance(value, dict):
        return None
    nested = value.get("manifest")
    if isinstance(nested, dict) and not any(key in value for key in _MANIFEST_KEYS):
        return nested
    return value


def render_manifest_text(manifest: dict[str, Any]) -> str:
    """Render a manifest as deterministic YAML text, without line wrapping.

    Airbyte Cloud stores the parsed manifest, not its original text, so comments and
    formatting are not preserved. Text edits match against this rendering.
    """
    return yaml.safe_dump(
        manifest,
        sort_keys=False,
        allow_unicode=True,
        width=_YAML_LINE_WIDTH,
    )


def build_manifest_diff(previous_text: str, saved_text: str) -> str:
    """Return the unified diff or an omission message if it is too large."""
    if previous_text == saved_text:
        return ""
    omitted = (
        "Diff omitted because it is too large. "
        "Use `get_connector_builder_draft_manifest` to read the saved draft."
    )
    if (
        len(previous_text.encode()) > _MAX_INLINE_MANIFEST_BYTES
        or len(saved_text.encode()) > _MAX_INLINE_MANIFEST_BYTES
    ):
        return omitted
    previous_lines = previous_text.splitlines(keepends=True)
    saved_lines = saved_text.splitlines(keepends=True)
    start, previous_end, saved_end = _manifest_diff_window(previous_lines, saved_lines)
    if previous_end - start + saved_end - start > _MAX_MANIFEST_DIFF_LINES:
        return omitted
    context = _MANIFEST_DIFF_CONTEXT_LINES
    offset = max(0, start - context)
    diff_lines = difflib.unified_diff(
        previous_lines[offset : previous_end + context],
        saved_lines[offset : saved_end + context],
        fromfile="previous",
        tofile="saved",
        n=context,
    )
    diff: str
    if offset:
        diff = "".join(
            _DIFF_HUNK_STARTS.sub(
                lambda match: (
                    f"@@ -{int(match[1]) + offset}{match[2] or ''} "
                    f"+{int(match[3]) + offset}{match[4] or ''} @@"
                ),
                line,
            )
            for line in diff_lines
        )
    else:
        diff = "".join(diff_lines)
    return omitted if len(diff.encode()) > _MAX_MANIFEST_DIFF_BYTES else diff


def _manifest_diff_window(
    previous_lines: list[str], saved_lines: list[str]
) -> tuple[int, int, int]:
    """Find the start and exclusive ends of the differing line ranges."""
    previous_end, saved_end = len(previous_lines), len(saved_lines)
    start = 0
    while start < min(previous_end, saved_end) and previous_lines[start] == saved_lines[start]:
        start += 1
    while (
        start < min(previous_end, saved_end)
        and previous_lines[previous_end - 1] == saved_lines[saved_end - 1]
    ):
        previous_end -= 1
        saved_end -= 1
    return start, previous_end, saved_end


def apply_manifest_text_edit(
    current_text: str,
    *,
    edit_mode: ManifestTextEditMode,
    new_text: str,
    old_text: str | None = None,
) -> str:
    """Return `current_text` after applying one text edit.

    Args:
        current_text: The text to edit.
        edit_mode: See `ManifestTextEditMode`.
        new_text: The whole new text for `replace_full`, else the replacement for `old_text`.
        old_text: The exact text to replace. Required unless `edit_mode` is `replace_full`.
    """
    if edit_mode == "replace_full":
        if old_text is not None:
            raise exc.AirbyteLibInputError(
                message="`old_text` is not allowed when `edit_mode` is `replace_full`.",
            )
        return new_text

    if not old_text:
        raise exc.AirbyteLibInputError(
            message=f"`old_text` is required when `edit_mode` is `{edit_mode}`.",
        )
    match_count = current_text.count(old_text)
    if match_count == 0:
        raise exc.AirbyteLibInputError(
            message="`old_text` was not found in the draft manifest text.",
            guidance="Copy `old_text` verbatim from the latest draft manifest text.",
        )
    if match_count > 1:
        raise exc.AirbyteLibInputError(
            message=f"`old_text` matches {match_count} places in the draft manifest text.",
            guidance="Include more surrounding text in `old_text` so it matches once.",
            context={"match_count": match_count},
        )
    return current_text.replace(old_text, new_text)


class _InlineManifestLoader(yaml.SafeLoader):
    """Reject YAML aliases before composing inline manifests."""

    def get_event(self) -> yaml.Event | None:
        """Reject alias events before the composer resolves them."""
        event = super().get_event()
        if isinstance(event, yaml.AliasEvent):
            raise exc.AirbyteLibInputError(
                message="Inline connector manifests cannot contain YAML aliases.",
                guidance="Replace YAML aliases with explicit values and retry.",
            )
        return event


def parse_manifest_yaml(manifest_yaml: dict[str, Any] | Path | str) -> dict[str, Any]:
    """Return a manifest dict from a dict, a YAML file path, or alias-free inline YAML text."""
    if isinstance(manifest_yaml, Path):
        manifest_yaml = yaml.safe_load(manifest_yaml.read_text())
    elif isinstance(manifest_yaml, str):
        if len(manifest_yaml.encode()) > _MAX_INLINE_MANIFEST_BYTES:
            raise exc.AirbyteLibInputError(
                message="Inline connector manifests cannot exceed 2 MiB (2,097,152 UTF-8 bytes).",
                guidance="Reduce the size of the manifest and retry.",
            )
        loader = _InlineManifestLoader(manifest_yaml)
        try:
            manifest_yaml = loader.get_single_data()
        finally:
            loader.dispose()
    if not isinstance(manifest_yaml, dict):
        raise exc.AirbyteLibInputError(message="The manifest must be a YAML mapping.")
    return manifest_yaml


def builder_testing_values_spec(manifest: dict[str, Any]) -> dict[str, Any]:
    """Return the connection JSON schema expected by the testing-values API."""
    return (manifest.get("spec") or {}).get("connection_specification") or {}


def publish_spec(manifest: dict[str, Any]) -> dict[str, Any]:
    """Build the connector spec for publishing, with the API's camelCase field names."""
    manifest_spec = manifest.get("spec") or {}
    return {
        **manifest_spec,
        "documentationUrl": manifest_spec.get("documentation_url"),
        "connectionSpecification": builder_testing_values_spec(manifest),
        "advancedAuth": manifest_spec.get("advanced_auth"),
    }


def draft_from_project_data(project_data: dict[str, Any]) -> dict[str, Any] | None:
    if not project_data["builderProject"].get("hasDraft"):
        return None
    declarative_manifest = project_data.get("declarativeManifest") or {}
    return unwrap_builder_manifest(declarative_manifest.get("manifest"))


def _result(passed: bool) -> ReadinessCheckResult:  # noqa: FBT001
    return "passed" if passed else "failed"


def readiness_next_steps(
    checks: list[ConnectorBuilderReadinessCheck],
    streams: list[ConnectorBuilderStreamReadiness],
    pending_streams: list[str],
    not_attempted_streams: list[str],
) -> list[str]:
    steps = [
        f"{check.description}: {check.detail}" if check.detail else check.description
        for check in checks[:4]
        if check.result != "passed"
    ]
    failed = [stream.stream_name for stream in streams if stream.failed]
    capped = [
        stream.stream_name
        for stream in streams
        if stream.error is None and not stream.http_errors and not stream.read_to_end
    ]
    if failed:
        steps.append(f"Fix the failed streams and test them again: {', '.join(failed)}")
    if pending_streams:
        steps.append(
            "These streams were still reading at the timeout, so their results were dropped. "
            "Retry them with a longer `timeout_seconds`, or check them with the full sync: "
            f"{', '.join(pending_streams)}"
        )
    if not_attempted_streams and not failed:
        steps.append(
            "Run the report again with the not-attempted streams, skipping any already "
            f"validated or unchanged since: {', '.join(not_attempted_streams)}"
        )
    if capped:
        steps.append(
            "These streams hit a test-read cap, so later pages weren't read; "
            f"check them with a full sync: {', '.join(capped)}"
        )
    warning_streams = [stream.stream_name for stream in streams if stream.warnings]
    if warning_streams:
        steps.append(f"Report these streams' `warnings` to the user: {', '.join(warning_streams)}")
    return steps


def readiness_checks(
    project_data: dict[str, Any],
    draft: dict[str, Any],
    streams: list[ConnectorBuilderStreamReadiness],
    pending_streams: list[str],
    url: str,
) -> list[ConnectorBuilderReadinessCheck]:
    spec = (draft.get("spec") or {}).get("connection_specification")
    takes_no_inputs = isinstance(spec, dict) and not spec.get("properties")
    testing_values = project_data.get("testingValues") or {}
    source_definition_id = project_data["builderProject"].get("sourceDefinitionId")
    failed = [stream.stream_name for stream in streams if stream.failed]
    capped = [
        stream.stream_name
        for stream in streams
        if stream.error is None and not stream.http_errors and not stream.read_to_end
    ]
    not_read = [
        stream.stream_name for stream in streams if stream.error is not None or stream.http_errors
    ]
    return [
        ConnectorBuilderReadinessCheck(
            description="Save a draft manifest",
            result=_result(bool(project_data["builderProject"].get("hasDraft"))),
        ),
        ConnectorBuilderReadinessCheck(
            description="Define the connection spec (user inputs)",
            result=_result(isinstance(spec, dict)),
        ),
        ConnectorBuilderReadinessCheck(
            description="Define at least one stream",
            result=_result(bool(draft.get("streams")) or bool(draft.get("dynamic_streams"))),
        ),
        ConnectorBuilderReadinessCheck(
            description=(
                "Ask the user to enter testing values, including secrets, in the Connector "
                "Builder UI"
            ),
            result=_result(
                takes_no_inputs
                or (bool(testing_values) and not spec_missing_required(spec, testing_values))
            ),
            detail=url,
        ),
        ConnectorBuilderReadinessCheck(
            description="Test-read the named streams without errors",
            result=_result(not failed and not pending_streams),
            detail="; ".join(
                part
                for part in (
                    f"failed: {', '.join(failed)}" if failed else "",
                    f"pending: {', '.join(pending_streams)}" if pending_streams else "",
                )
                if part
            )
            or None,
        ),
        ConnectorBuilderReadinessCheck(
            description="Read the named streams to the end within the test-read caps",
            result=_result(not pending_streams and all(stream.read_to_end for stream in streams)),
            detail="; ".join(
                part
                for part in (
                    (
                        f"hit a cap: {', '.join(capped)}. Check these with a full sync "
                        "after publishing."
                    )
                    if capped
                    else "",
                    f"not read: {', '.join(not_read)} (test read failed)" if not_read else "",
                )
                if part
            )
            or None,
        ),
        ConnectorBuilderReadinessCheck(
            description="Publish the custom source definition",
            result=_result(source_definition_id is not None),
            detail=source_definition_id,
        ),
        ConnectorBuilderReadinessCheck(
            description="Run a full sync of every stream to a no-op destination",
            result="unknown",
            detail="Not tracked by this report. Run it after publishing.",
        ),
    ]


def drop_masked_secrets(value: Any) -> Any:  # noqa: ANN401
    """Return a copy of `value` without the masked secret fields Cloud returns."""
    if isinstance(value, dict):
        return {
            key: drop_masked_secrets(nested)
            for key, nested in value.items()
            if nested != _SECRETS_MASK
        }
    if isinstance(value, list):
        return [drop_masked_secrets(nested) for nested in value]
    return value


def spec_missing_required(
    schema: Any,  # noqa: ANN401
    config: dict[str, Any],
) -> bool:
    """Return whether `config` lacks a required field that has no default.

    Checks nested objects and `oneOf` options too.
    """
    if not isinstance(schema, dict) or not isinstance(config, dict):
        return False
    properties = schema.get("properties")
    if not isinstance(properties, dict):
        properties = {}
    for name in schema.get("required") or []:
        property_schema = properties.get(name)
        if name not in config and (
            not isinstance(property_schema, dict) or "default" not in property_schema
        ):
            return True
    for name, value in config.items():
        property_schema = properties.get(name)
        if (
            isinstance(value, dict)
            and isinstance(property_schema, dict)
            and spec_missing_required(property_schema, value)
        ):
            return True
    one_of = schema.get("oneOf")
    if isinstance(one_of, list):
        option_satisfied = False
        for option in one_of:
            if not isinstance(option, dict):
                option_satisfied = True
                break
            option_properties = option.get("properties")
            if isinstance(option_properties, dict) and any(
                isinstance(property_schema, dict)
                and "const" in property_schema
                and name in config
                and config[name] != property_schema["const"]
                for name, property_schema in option_properties.items()
            ):
                continue
            if not spec_missing_required(option, config):
                option_satisfied = True
                break
        if not option_satisfied:
            return True
    return False


def spec_has_secrets(schema: Any) -> bool:  # noqa: ANN401
    """Return whether a connection spec marks any field `airbyte_secret`."""
    if isinstance(schema, dict):
        return schema.get("airbyte_secret") is True or any(
            spec_has_secrets(nested) for nested in schema.values()
        )
    if isinstance(schema, list):
        return any(spec_has_secrets(nested) for nested in schema)
    return False
