# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
"""Unit tests for Connector Builder projects in Airbyte Cloud."""

from __future__ import annotations

import difflib

import re

from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import threading
import pytest
import requests

from airbyte._util import api_util
from airbyte.cloud import connector_builder
from airbyte.cloud.connector_builder import _models, _util
from airbyte.cloud.connector_builder import (
    CloudConnectorBuilderProject,
    ConnectorBuilderPageSummary,
    ConnectorBuilderResolvedManifest,
    ConnectorBuilderStreamReadResult,
)
from airbyte.cloud.connector_builder._models import (
    ConnectorBuilderStreamReadiness,
    _record_count_warnings,
)
from airbyte.cloud.connector_builder._util import (
    apply_manifest_text_edit,
    build_manifest_diff,
    drop_masked_secrets,
    parse_manifest_yaml,
    publish_spec,
    render_manifest_text,
    spec_has_secrets,
    spec_missing_required,
)
from airbyte.cloud.connectors import CustomCloudSourceDefinition
from airbyte.cloud.workspaces import CloudWorkspace
from airbyte.exceptions import (
    AirbyteCloudError,
    AirbyteDuplicateResourcesError,
    AirbyteLibInputError,
)
from airbyte.secrets.base import SecretString

MANIFEST: dict[str, Any] = {
    "version": "6.0.0",
    "streams": [{"name": "users"}, {"name": "orders"}],
    "spec": {
        "connection_specification": {"type": "object", "properties": {}},
        "documentation_url": "https://example.com/docs",
    },
}

CREDENTIALS_ONE_OF_SPEC: dict[str, Any] = {
    "type": "object",
    "required": ["credentials"],
    "properties": {
        "credentials": {
            "type": "object",
            "oneOf": [
                {
                    "type": "object",
                    "properties": {
                        "auth_type": {"type": "string", "const": "api_key"},
                        "api_key": {"type": "string", "airbyte_secret": True},
                    },
                    "required": ["auth_type", "api_key"],
                },
                {
                    "type": "object",
                    "properties": {
                        "auth_type": {"type": "string", "const": "access_token"},
                        "access_token": {
                            "type": "string",
                            "airbyte_secret": True,
                        },
                    },
                    "required": ["auth_type", "access_token"],
                },
            ],
        }
    },
}


@pytest.mark.parametrize(
    ("edit_mode", "new_text", "old_text", "expected"),
    [
        pytest.param("replace_full", "b: 2\n", None, "b: 2\n", id="replace-full"),
        pytest.param(
            "replace_text", "y", "x", "a: y\nb: z\n", id="replace-text-single"
        ),
    ],
)
def test_apply_manifest_text_edit(
    edit_mode: _models.ManifestTextEditMode,
    new_text: str,
    old_text: str | None,
    expected: str,
) -> None:
    result = apply_manifest_text_edit(
        "a: x\nb: z\n",
        edit_mode=edit_mode,
        new_text=new_text,
        old_text=old_text,
    )
    assert result == expected


@pytest.mark.parametrize(
    ("edit_mode", "old_text", "match"),
    [
        pytest.param("replace_text", "x", "matches 2 places", id="multiple-matches"),
        pytest.param("replace_text", "nope", "was not found", id="no-match"),
        pytest.param("replace_text", None, "is required", id="missing-old-text"),
        pytest.param("replace_text", "", "is required", id="empty-old-text"),
        pytest.param("replace_full", "x", "not allowed", id="old-text-with-full"),
    ],
)
def test_apply_manifest_text_edit_errors(
    edit_mode: _models.ManifestTextEditMode,
    old_text: str | None,
    match: str,
) -> None:
    with pytest.raises(AirbyteLibInputError, match=match):
        apply_manifest_text_edit(
            "a: x\nb: x\n", edit_mode=edit_mode, new_text="y", old_text=old_text
        )


def test_render_manifest_text_keeps_order_and_does_not_wrap() -> None:
    long_value = "word " * 40
    text = render_manifest_text({"z": 1, "a": long_value.strip()})
    assert text.splitlines()[0] == "z: 1"
    assert len(text.splitlines()) == 2


def test_stream_read_result__from_api_response() -> None:
    response = {
        "logs": [{"level": "ERROR", "message": "boom", "stacktrace": "..."}],
        "slices": [
            {
                "pages": [
                    {
                        "records": [{"id": 1}, {"id": 2}],
                        "request": {"url": "https://api/x", "http_method": "GET"},
                        "response": {"status": 200, "body": "ok"},
                    },
                    {
                        "records": [],
                        "request": {
                            "url": "https://api/x?page=2",
                            "http_method": "GET",
                        },
                        "response": {"status": 401, "body": "unauthorized"},
                    },
                ]
            }
        ],
        "test_read_limit_reached": True,
        "inferred_schema": {"type": "object"},
    }

    result = ConnectorBuilderStreamReadResult._from_api_response("users", response)

    assert result.record_count == 2
    assert result.slice_count == 1
    assert result.page_count == 2
    assert result.test_read_limit_reached is True
    assert [page.status for page in result.pages] == [200, 401]
    assert result.pages[0].response_body is None
    assert result.pages[1].response_body == "unauthorized"
    assert result.logs == [{"level": "ERROR", "message": "boom"}]
    assert result.inferred_schema == {"type": "object"}


@pytest.mark.parametrize(
    ("record_count", "page_counts", "limit_reached", "expected"),
    [
        pytest.param(
            100,
            [100],
            False,
            [
                "Read 100 records, a multiple of 10. A page size or API limit may have cut "
                "the read short; check the paginator.",
                "The last page returned a full page of 100 records, the same as the first "
                "page, so more pages may exist; check the paginator.",
            ],
            id="round-single-page",
        ),
        pytest.param(7, [5, 2], False, [], id="non-round-partial-last-page"),
        pytest.param(5, [5, 0], False, [], id="empty-final-page"),
        pytest.param(
            10,
            [5, 5],
            False,
            [
                "Read 10 records, a multiple of 10. A page size or API limit may have cut "
                "the read short; check the paginator.",
                "The last page returned a full page of 5 records, the same as the first "
                "page, so more pages may exist; check the paginator.",
            ],
            id="full-final-page",
        ),
        pytest.param(
            0,
            [0],
            False,
            ["Read 0 records. Check the request, record selector, and testing values."],
            id="zero-records",
        ),
        pytest.param(1, [1], False, [], id="one-record"),
        pytest.param(
            150,
            [50, 50, 50],
            False,
            [
                "Read 150 records, a multiple of 10. A page size or API limit may have cut "
                "the read short; check the paginator.",
                "The last page returned a full page of 50 records, the same as the first "
                "page, so more pages may exist; check the paginator.",
            ],
            id="multiple-full-pages",
        ),
        pytest.param(100, [100], True, [], id="reached-test-read-limit"),
    ],
)
def test_record_count_warnings(
    record_count: int,
    page_counts: list[int],
    limit_reached: bool,
    expected: list[str],
) -> None:
    pages = [ConnectorBuilderPageSummary(record_count=count) for count in page_counts]

    assert (
        _record_count_warnings(
            record_count,
            pages,
            test_read_limit_reached=limit_reached,
        )
        == expected
    )


@pytest.mark.parametrize("limit_reached", [False, True])
def test_stream_read_warnings_propagate_to_readiness_without_failing(
    limit_reached: bool,
) -> None:
    response = {
        "slices": [
            {
                "pages": [
                    {"records": [{"id": index} for index in range(100)]},
                ]
            }
        ],
        "test_read_limit_reached": limit_reached,
    }

    result = ConnectorBuilderStreamReadResult._from_api_response("users", response)
    readiness = ConnectorBuilderStreamReadiness._from_stream_read(result)

    if limit_reached:
        assert result.warnings == []
    else:
        assert len(result.warnings) == 2
    assert readiness.warnings == result.warnings
    assert readiness.failed is False
    assert readiness.read_to_end is not limit_reached


def test_resolved_manifest_lists_stream_names() -> None:
    resolved = ConnectorBuilderResolvedManifest._from_manifest(MANIFEST)
    assert resolved.stream_names == ["users", "orders"]


@pytest.mark.parametrize(
    ("helper", "kwargs", "expected_path", "expected_json", "response", "expected"),
    [
        pytest.param(
            api_util.create_connector_builder_project,
            {"workspace_id": "ws", "name": "My API", "draft_manifest": MANIFEST},
            "/connector_builder_projects/create",
            {
                "workspaceId": "ws",
                "builderProject": {"name": "My API", "draftManifest": MANIFEST},
            },
            {"builderProjectId": "bp", "workspaceId": "ws"},
            "bp",
            id="create",
        ),
        pytest.param(
            api_util.read_connector_builder_project_stream,
            {
                "workspace_id": "ws",
                "builder_project_id": "bp",
                "manifest": MANIFEST,
                "stream_name": "users",
                "record_limit": 10,
                "page_limit": 2,
                "slice_limit": 3,
            },
            "/connector_builder_projects/read_stream",
            {
                "workspaceId": "ws",
                "builderProjectId": "bp",
                "manifest": MANIFEST,
                "streamName": "users",
                "recordLimit": 10,
                "pageLimit": 2,
                "sliceLimit": 3,
            },
            {"logs": [], "slices": []},
            {"logs": [], "slices": []},
            id="read-stream",
        ),
        pytest.param(
            api_util.full_resolve_connector_builder_project_manifest,
            {
                "workspace_id": "ws",
                "builder_project_id": "bp",
                "manifest": MANIFEST,
                "stream_limit": 7,
            },
            "/connector_builder_projects/full_resolve",
            {
                "workspaceId": "ws",
                "builderProjectId": "bp",
                "manifest": MANIFEST,
                "streamLimit": 7,
            },
            {"manifest": {"streams": []}},
            {"streams": []},
            id="full-resolve",
        ),
        pytest.param(
            api_util.publish_connector_builder_project,
            {
                "workspace_id": "ws",
                "builder_project_id": "bp",
                "name": "My API",
                "manifest": MANIFEST,
                "spec": {"connectionSpecification": {}},
                "description": "First release",
            },
            "/connector_builder_projects/publish",
            {
                "workspaceId": "ws",
                "builderProjectId": "bp",
                "name": "My API",
                "initialDeclarativeManifest": {
                    "manifest": MANIFEST,
                    "spec": {"connectionSpecification": {}},
                    "version": 1,
                    "description": "First release",
                },
            },
            {"sourceDefinitionId": "def"},
            "def",
            id="publish",
        ),
        pytest.param(
            api_util.create_declarative_manifest_version,
            {
                "workspace_id": "ws",
                "source_definition_id": "def",
                "manifest": MANIFEST,
                "spec": {"connectionSpecification": {}},
                "version": 3,
                "description": "Fix paging",
            },
            "/declarative_source_definitions/create_manifest",
            {
                "workspaceId": "ws",
                "sourceDefinitionId": "def",
                "setAsActiveManifest": True,
                "declarativeManifest": {
                    "manifest": MANIFEST,
                    "spec": {"connectionSpecification": {}},
                    "version": 3,
                    "description": "Fix paging",
                },
            },
            {},
            None,
            id="create-manifest-version",
        ),
    ],
)
def test_connector_builder_api_helpers_forward_requests(
    monkeypatch: pytest.MonkeyPatch,
    helper: Any,
    kwargs: dict[str, Any],
    expected_path: str,
    expected_json: dict[str, Any],
    response: dict[str, Any],
    expected: object,
) -> None:
    captured: dict[str, Any] = {}

    def fake_config_request(**request_kwargs: Any) -> dict[str, Any]:
        captured.update(request_kwargs)
        return response

    monkeypatch.setattr(api_util, "_make_config_api_request", fake_config_request)

    result = helper(
        **kwargs,
        api_root="https://api.example",
        config_api_root="https://config.example",
        client_id=None,
        client_secret=None,
        bearer_token=SecretString("token"),
    )

    assert result == expected
    assert captured["path"] == expected_path
    assert captured["json"] == expected_json


def _fake_workspace() -> Any:
    return SimpleNamespace(
        workspace_id="ws",
        api_root="https://api.airbyte.com/v1",
        config_api_root=None,
        client_id=None,
        client_secret=None,
        bearer_token=SecretString("token"),
        get_custom_source_definition=MagicMock(),
        list_sources=MagicMock(return_value=[]),
    )


def _patch_project_store(
    monkeypatch: pytest.MonkeyPatch,
    *,
    draft: dict[str, Any] | None,
    source_definition_id: str | None = None,
    testing_values: dict[str, Any] | None = None,
) -> dict[str, Any]:
    store: dict[str, Any] = {"draft": draft, "saved": []}

    def fake_get(**_: Any) -> dict[str, Any]:
        return {
            "builderProject": {
                "name": "My API",
                "builderProjectId": "bp",
                "hasDraft": store["draft"] is not None,
                "sourceDefinitionId": source_definition_id,
            },
            "declarativeManifest": {"manifest": store["draft"], "isDraft": True},
            "testingValues": testing_values,
        }

    def fake_update(**kwargs: Any) -> None:
        store["draft"] = kwargs["draft_manifest"]
        store["saved"].append(kwargs)

    monkeypatch.setattr(api_util, "get_connector_builder_project", fake_get)
    monkeypatch.setattr(api_util, "update_connector_builder_project", fake_update)
    monkeypatch.setattr(api_util, "validate_yaml_manifest", lambda *_, **__: None)
    return store


def test_project_url() -> None:
    project = CloudConnectorBuilderProject(
        workspace=_fake_workspace(), builder_project_id="bp"
    )
    assert (
        project.connector_builder_project_url
        == "https://cloud.airbyte.com/workspaces/ws/connector-builder/edit/bp"
    )


def test_update_draft_manifest_yaml_saves_and_returns_diff(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store = _patch_project_store(monkeypatch, draft={"version": "6.0.0", "streams": []})
    project = CloudConnectorBuilderProject(
        workspace=_fake_workspace(), builder_project_id="bp"
    )

    diff = project._update_draft_manifest_yaml(
        edit_mode="replace_text",
        old_text="version: 6.0.0",
        new_text="version: 6.1.0",
    )

    assert store["draft"] == {"version": "6.1.0", "streams": []}
    assert store["saved"][0]["name"] == "My API"
    assert "-version: 6.0.0" in diff
    assert "+version: 6.1.0" in diff


@pytest.mark.parametrize(
    ("draft", "new_text"),
    [
        pytest.param({"name": "a longer name"}, "name: new\n", id="previous"),
        # The flow list fits the input limit, but renders as a longer block list.
        pytest.param({"name": "old"}, "a: [1,2,3]\n", id="saved"),
    ],
)
def test_update_draft_manifest_yaml_skips_diff_for_large_rendering(
    monkeypatch: pytest.MonkeyPatch, draft: dict[str, Any], new_text: str
) -> None:
    store = _patch_project_store(monkeypatch, draft=draft)
    project = CloudConnectorBuilderProject(
        workspace=_fake_workspace(), builder_project_id="bp"
    )
    monkeypatch.setattr(_util, "_MAX_INLINE_MANIFEST_BYTES", 12)
    unified_diff = MagicMock(side_effect=AssertionError("Unexpected diff generation"))
    monkeypatch.setattr(_util.difflib, "unified_diff", unified_diff)

    result = project._update_draft_manifest_yaml(
        edit_mode="replace_full", new_text=new_text
    )

    assert len(store["saved"]) == 1
    assert "Diff omitted because a draft rendering exceeds" in result
    unified_diff.assert_not_called()


@pytest.mark.parametrize(
    ("new_text", "diff_limit", "expected"),
    [
        pytest.param("name: new\n", 100, "+name: new", id="combined-renderings"),
        pytest.param(
            "name: new\n",
            40,
            "Diff omitted because the diff exceeds",
            id="diff-limit",
        ),
        pytest.param("name: old\n", 100, "", id="no-change"),
    ],
)
def test_update_draft_manifest_yaml_bounds_diff(
    monkeypatch: pytest.MonkeyPatch, new_text: str, diff_limit: int, expected: str
) -> None:
    store = _patch_project_store(monkeypatch, draft={"name": "old"})
    project = CloudConnectorBuilderProject(
        workspace=_fake_workspace(), builder_project_id="bp"
    )
    monkeypatch.setattr(_util, "_MAX_INLINE_MANIFEST_BYTES", 12)
    monkeypatch.setattr(_util, "_MAX_MANIFEST_DIFF_BYTES", diff_limit)

    result = project._update_draft_manifest_yaml(
        edit_mode="replace_full", new_text=new_text
    )

    assert len(store["saved"]) == 1
    if expected:
        assert expected in result
    else:
        assert result == ""


def test_build_manifest_diff_displays_configured_byte_limit() -> None:
    limit = _util._MAX_MANIFEST_DIFF_BYTES

    result = build_manifest_diff("name: old\n", "name: " + "x" * limit + "\n")

    assert (
        f"Diff omitted because the diff exceeds {limit // 1024} KiB ({limit:,} UTF-8 bytes)."
        in result
    )


@pytest.mark.parametrize(
    ("previous", "saved"),
    [
        pytest.param(
            "name: sample\n" + "  - first\n" * 300,
            "name: sample\n" + "  - second\n" * 300,
            id="replacement",
        ),
        pytest.param(
            "streams:\n" + "".join(f"  - stream_{i:03d}\n" for i in range(600)),
            "streams:\n"
            + "".join(f"  - stream_{i:03d}\n" for i in (*range(300, 600), *range(300))),
            id="reorder",
        ),
    ],
)
def test_build_manifest_diff_skips_large_changed_line_count(
    previous: str, saved: str
) -> None:
    result = build_manifest_diff(previous, saved)

    assert "Diff omitted because more than 512 lines were added or removed." in result
    assert "`get_connector_builder_draft_manifest`" in result


def test_build_manifest_diff_excludes_file_headers_from_changed_line_count() -> None:
    previous = "streams:\n" + "  - first\n" * 256
    saved = "streams:\n" + "  - second\n" * 256

    diff = build_manifest_diff(previous, saved)

    assert diff.startswith("--- previous\n+++ saved\n")
    assert diff.count("-  - first\n") == 256
    assert diff.count("+  - second\n") == 256


def test_build_manifest_diff_skips_too_many_possible_line_matches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(_util, "_MAX_MANIFEST_DIFF_MATCH_PAIRS", 4)
    unified_diff = MagicMock(side_effect=AssertionError("Unexpected diff generation"))
    monkeypatch.setattr(_util.difflib, "unified_diff", unified_diff)

    result = build_manifest_diff("a: 1\nb: 2\na: 1\n", "a: 1\na: 1\nb: 2\n")

    assert (
        "Diff omitted because the drafts have too many possible line matches" in result
    )
    unified_diff.assert_not_called()


@pytest.mark.parametrize("middle_lines", [300, 50_000])
def test_build_manifest_diff_returns_distant_sparse_changes(middle_lines: int) -> None:
    middle = "".join(
        f"stream_{index:05d}: sample stream description\n"
        for index in range(middle_lines)
    )
    previous = "first: old\n" + middle + "last: old\n"
    saved = "first: new\n" + middle + "last: new\n"

    diff = build_manifest_diff(previous, saved)

    assert "@@ -1,4 +1,4 @@" in diff
    assert f"@@ -{middle_lines - 1},4 +{middle_lines - 1},4 @@" in diff
    assert "-first: old\n+first: new\n" in diff
    assert "-last: old\n+last: new\n" in diff


@pytest.mark.parametrize(
    ("old_line", "new_line"), [("old\n", "new\n"), ("", "new\n"), ("old\n", "")]
)
def test_build_manifest_diff_preserves_context_and_line_numbers(
    old_line: str, new_line: str
) -> None:
    prefix = "".join(f"before_{i}: value\n" for i in range(1_000))
    suffix = "".join(f"after_{i}: value\n" for i in range(1_000))
    previous, saved = prefix + old_line + suffix, prefix + new_line + suffix

    assert build_manifest_diff(previous, saved) == "".join(
        difflib.unified_diff(
            previous.splitlines(keepends=True),
            saved.splitlines(keepends=True),
            fromfile="previous",
            tofile="saved",
        )
    )


def test_update_draft_manifest_yaml_without_draft_requires_replace_full(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store = _patch_project_store(monkeypatch, draft=None)
    project = CloudConnectorBuilderProject(
        workspace=_fake_workspace(), builder_project_id="bp"
    )

    with pytest.raises(AirbyteLibInputError, match="no draft manifest"):
        project._update_draft_manifest_yaml(
            edit_mode="replace_text", old_text="a", new_text="b"
        )

    project._update_draft_manifest_yaml(
        edit_mode="replace_full", new_text="version: 6.0.0\n"
    )
    assert store["draft"] == {"version": "6.0.0"}


@pytest.mark.parametrize(
    "operation", ["create", "replace", "edit", "publish", "publish_draft", "update"]
)
@pytest.mark.parametrize(
    ("manifest_body", "max_bytes", "error"),
    [
        pytest.param(
            "definitions: &example {name: users}\nstreams: [*example]\n",
            None,
            "cannot contain YAML aliases",
            id="alias",
        ),
        pytest.param(
            "streams: []\nname: replacement\n",
            64,
            "Inline connector manifests cannot exceed",
            id="oversized",
        ),
    ],
)
def test_inline_manifest_writes_reject_invalid_text(
    monkeypatch: pytest.MonkeyPatch,
    operation: str,
    manifest_body: str,
    max_bytes: int | None,
    error: str,
) -> None:
    workspace = CloudWorkspace(
        workspace_id="ws",
        client_id=SecretString("id"),
        client_secret=SecretString("secret"),
    )
    project = workspace.get_connector_builder_project("bp")
    definition = CustomCloudSourceDefinition(workspace, "definition", "yaml")
    store = _patch_project_store(
        monkeypatch,
        draft={"version": "6.0.0", "type": "DeclarativeSource", "streams": []},
    )
    if max_bytes is not None:
        monkeypatch.setattr(_util, "_MAX_INLINE_MANIFEST_BYTES", max_bytes)
    write = MagicMock(
        side_effect=AssertionError("Invalid manifest reached a Cloud write")
    )
    for endpoint in (
        "create_connector_builder_project",
        "create_custom_yaml_source_definition",
        "publish_connector_builder_project",
        "update_custom_yaml_source_definition",
    ):
        monkeypatch.setattr(api_util, endpoint, write)

    manifest = f"version: 6.0.0\ntype: DeclarativeSource\n{manifest_body}"
    with pytest.raises(AirbyteLibInputError, match=error):
        if operation == "create":
            workspace.create_connector_builder_project(
                "My API", manifest_yaml=manifest, pre_validate=False
            )
        elif operation == "replace":
            project._update_draft_manifest_yaml(
                edit_mode="replace_full", new_text=manifest, pre_validate=False
            )
        elif operation == "edit":
            project._update_draft_manifest_yaml(
                edit_mode="replace_text",
                old_text="streams: []",
                new_text=manifest_body,
                pre_validate=False,
            )
        elif operation == "update":
            definition.update_definition(manifest_yaml=manifest, pre_validate=False)
        else:
            workspace.publish_custom_source_definition(
                "My API",
                manifest_yaml=manifest,
                builder_project_id="bp" if operation == "publish_draft" else None,
                unique=False,
                pre_validate=False,
            )
    assert store["saved"] == []
    write.assert_not_called()


def test_inline_manifest_loader_allows_literal_asterisks_and_unused_anchors() -> None:
    assert parse_manifest_yaml('name: &example "*literal"\n') == {"name": "*literal"}


def test_inline_manifest_size_limit_uses_utf8_bytes(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    manifest = "name: café\n"
    oversized = "name: cafés\n"
    monkeypatch.setattr(_util, "_MAX_INLINE_MANIFEST_BYTES", len(manifest.encode()))
    assert parse_manifest_yaml(manifest) == {"name": "café"}
    loader = MagicMock(
        side_effect=AssertionError("Unexpected inline loader construction")
    )
    monkeypatch.setattr(_util, "_InlineManifestLoader", loader)

    with pytest.raises(
        AirbyteLibInputError, match="Inline connector manifests cannot exceed"
    ):
        parse_manifest_yaml(oversized)

    path = tmp_path / "manifest.yaml"
    path.write_text("name: example\n", encoding="ascii")
    assert parse_manifest_yaml(path) == {"name": "example"}
    assert parse_manifest_yaml({"name": "cafés"}) == {"name": "cafés"}
    loader.assert_not_called()


def test_inline_manifest_size_error_displays_the_configured_limit() -> None:
    limit = _util._MAX_INLINE_MANIFEST_BYTES

    with pytest.raises(AirbyteLibInputError) as caught:
        parse_manifest_yaml("name: " + "x" * limit)

    assert caught.value.message == (
        f"Inline connector manifests cannot exceed {limit // 1024**2} MiB ({limit:,} UTF-8 bytes)."
    )


def test_replace_testing_values_uses_draft_spec(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_project_store(monkeypatch, draft=MANIFEST)
    update_testing_values = MagicMock()
    monkeypatch.setattr(
        api_util,
        "update_connector_builder_project_testing_values",
        update_testing_values,
    )

    CloudConnectorBuilderProject(
        workspace=_fake_workspace(), builder_project_id="bp"
    ).replace_testing_values({"api_key": "k"})

    kwargs = update_testing_values.call_args.kwargs
    assert kwargs["testing_values"] == {"api_key": "k"}
    assert kwargs["spec"] == {"type": "object", "properties": {}}


def test_replace_testing_values_without_draft_uses_published_spec(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_project_store(monkeypatch, draft=None, source_definition_id="def")
    update_testing_values = MagicMock()
    monkeypatch.setattr(
        api_util,
        "update_connector_builder_project_testing_values",
        update_testing_values,
    )
    project = CloudConnectorBuilderProject(
        workspace=_fake_workspace(), builder_project_id="bp"
    )
    monkeypatch.setattr(project, "_published_manifest", lambda _id: _secret_manifest())

    project.replace_testing_values({"api_key": "k"})

    spec = update_testing_values.call_args.kwargs["spec"]
    assert spec == _secret_manifest()["spec"]["connection_specification"]


def test_publish_unpublished_project(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_project_store(monkeypatch, draft=MANIFEST)
    publish = MagicMock(return_value="def")
    monkeypatch.setattr(api_util, "publish_connector_builder_project", publish)
    workspace = _fake_workspace()

    CloudConnectorBuilderProject(workspace=workspace, builder_project_id="bp").publish(
        "My API"
    )

    spec = publish.call_args.kwargs["spec"]
    assert (
        spec["connectionSpecification"] == MANIFEST["spec"]["connection_specification"]
    )
    workspace.get_custom_source_definition.assert_called_once_with(
        "def", definition_type="yaml"
    )


def test_publish_already_published_project_adds_version(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_project_store(monkeypatch, draft=MANIFEST, source_definition_id="def")
    publish = MagicMock()
    create_version = MagicMock()
    monkeypatch.setattr(api_util, "publish_connector_builder_project", publish)
    monkeypatch.setattr(api_util, "create_declarative_manifest_version", create_version)
    monkeypatch.setattr(
        api_util,
        "list_declarative_manifest_versions",
        lambda **_: [
            {"version": 1, "isActive": False},
            {"version": 2, "isActive": True},
        ],
    )
    workspace = _fake_workspace()

    CloudConnectorBuilderProject(workspace=workspace, builder_project_id="bp").publish(
        "My API",
        description="Fix paging",
    )

    publish.assert_not_called()
    kwargs = create_version.call_args.kwargs
    assert kwargs["manifest"] == MANIFEST
    assert kwargs["version"] == 3
    assert kwargs["description"] == "Fix paging"


def test_publish_defaults_description_to_utc_timestamp(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_project_store(monkeypatch, draft=MANIFEST)
    publish = MagicMock(return_value="def")
    monkeypatch.setattr(api_util, "publish_connector_builder_project", publish)

    CloudConnectorBuilderProject(
        workspace=_fake_workspace(), builder_project_id="bp"
    ).publish("My API")

    assert re.fullmatch(
        r"Published by PyAirbyte at \d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z",
        publish.call_args.kwargs["description"],
    )


@pytest.mark.parametrize(
    "kwargs",
    [
        pytest.param({}, id="neither"),
        pytest.param({"builder_project_id": "bp", "definition_id": "d"}, id="both"),
    ],
)
def test_get_connector_builder_project_requires_exactly_one_id(
    kwargs: dict[str, str],
) -> None:
    workspace = CloudWorkspace(
        workspace_id="ws",
        client_id=SecretString("id"),
        client_secret=SecretString("secret"),
    )
    with pytest.raises(AirbyteLibInputError, match="exactly one"):
        workspace.get_connector_builder_project(**kwargs)


def test_project_uses_owner_workspace() -> None:
    project = CloudConnectorBuilderProject(
        workspace=_fake_workspace(), builder_project_id="bp", owner_workspace_id="owner"
    )
    assert project.connector_builder_project_url.endswith(
        "/workspaces/owner/connector-builder/edit/bp"
    )


def test_get_info_reads_project_once(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_project_store(monkeypatch, draft={"version": "6.0.0"})
    calls: list[dict[str, Any]] = []
    original = api_util.get_connector_builder_project

    def counting_get(**kwargs: Any) -> dict[str, Any]:
        calls.append(kwargs)
        return original(**kwargs)

    monkeypatch.setattr(api_util, "get_connector_builder_project", counting_get)

    info = CloudConnectorBuilderProject(
        workspace=_fake_workspace(), builder_project_id="bp"
    )._get_info()

    assert len(calls) == 1
    assert info.has_draft is True
    assert info.draft_manifest_yaml == "version: 6.0.0\n"
    assert info.definition_id is None
    assert info.published_manifest_dict is None
    dumped = info.model_dump(by_alias=True)
    assert "draft_manifest" in dumped
    assert dumped["published_manifest"] is None


def test_publish_validates_unpublished_draft_unless_disabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_project_store(monkeypatch, draft=MANIFEST)
    validate = MagicMock()
    monkeypatch.setattr(api_util, "validate_yaml_manifest", validate)
    monkeypatch.setattr(
        api_util, "publish_connector_builder_project", MagicMock(return_value="d")
    )
    project = CloudConnectorBuilderProject(
        workspace=_fake_workspace(), builder_project_id="bp"
    )

    project.publish("My API", pre_validate=False)
    validate.assert_not_called()

    project.publish("My API")
    validate.assert_called_once()


def _stream_read(
    stream_name: str,
    *,
    record_count: int,
    status: int = 200,
    logs: list[dict[str, Any]] | None = None,
    limit_reached: bool = False,
) -> ConnectorBuilderStreamReadResult:
    return ConnectorBuilderStreamReadResult(
        stream_name=stream_name,
        record_count=record_count,
        slice_count=1,
        page_count=1,
        test_read_limit_reached=limit_reached,
        records=[],
        pages=[ConnectorBuilderPageSummary(status=status, record_count=record_count)],
        logs=logs or [],
    )


def _patch_reads(
    monkeypatch: pytest.MonkeyPatch,
    project: CloudConnectorBuilderProject,
    reads: dict[str, ConnectorBuilderStreamReadResult],
) -> None:
    def fake_read(
        _manifest: Any, stream_name: str, **_: Any
    ) -> ConnectorBuilderStreamReadResult:
        if stream_name == "dropped":
            raise requests.ConnectionError("connection reset")
        if stream_name not in reads:
            raise AirbyteLibInputError(
                message="read failed", guidance="Fix the stream."
            )
        return reads[stream_name]

    monkeypatch.setattr(project, "_run_stream_test_read", fake_read)


def test_run_readiness_checks_summarizes_each_stream(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    names = ["ok", "empty", "http_error", "error_log", "warn_log", "broken", "dropped"]
    _patch_project_store(
        monkeypatch, draft={**MANIFEST, "streams": [{"name": name} for name in names]}
    )
    project = CloudConnectorBuilderProject(
        workspace=_fake_workspace(), builder_project_id="bp"
    )
    _patch_reads(
        monkeypatch,
        project,
        {
            "ok": _stream_read("ok", record_count=3),
            "empty": ConnectorBuilderStreamReadResult._from_api_response(
                "empty",
                {"slices": [{"pages": [{"records": []}]}]},
            ),
            "http_error": _stream_read("http_error", record_count=1, status=422),
            "error_log": _stream_read(
                "error_log",
                record_count=1,
                logs=[{"level": "ERROR", "message": "boom"}],
            ),
            "warn_log": _stream_read(
                "warn_log", record_count=1, logs=[{"level": "WARN", "message": "hmm"}]
            ),
        },
    )

    report = project._run_readiness_checks(names)

    assert [stream.stream_name for stream in report.streams] == names
    assert {stream.stream_name: stream.failed for stream in report.streams} == {
        "ok": False,
        "empty": False,
        "http_error": True,
        "error_log": True,
        "warn_log": False,
        "broken": True,
        "dropped": True,
    }
    assert report.failed_streams == [
        "http_error",
        "error_log",
        "broken",
        "dropped",
    ]
    by_name = {stream.stream_name: stream for stream in report.streams}
    assert by_name["empty"].warnings == [
        "Read 0 records. Check the request, record selector, and testing values."
    ]
    assert "empty" not in report.failed_streams
    assert by_name["http_error"].http_errors[0].status == 422
    assert by_name["http_error"].read_to_end is False
    assert by_name["warn_log"].problem_logs == [{"level": "WARN", "message": "hmm"}]
    assert by_name["broken"].error == "read failed Fix the stream."
    assert (
        by_name["dropped"].error == "Request to Airbyte Cloud failed: ConnectionError"
    )
    assert report.checks[4].detail == "failed: http_error, error_log, broken, dropped"
    assert report.checks[5].result == "failed"
    assert "not read: http_error, broken, dropped (test read failed)" in (
        report.checks[5].detail or ""
    )
    assert (
        report.next_steps[-1] == "Report these streams' `warnings` to the user: empty"
    )
    assert not any("All named streams passed" in step for step in report.next_steps)
    assert not any("ready" in step.lower() for step in report.next_steps)


def test_run_readiness_checks_requires_stream_names() -> None:
    project = CloudConnectorBuilderProject(
        workspace=_fake_workspace(), builder_project_id="bp"
    )
    with pytest.raises(AirbyteLibInputError):
        project._run_readiness_checks([])


@pytest.mark.parametrize("method", ["run_stream_test_read", "_run_readiness_checks"])
@pytest.mark.parametrize(
    ("limit_name", "limit_value"),
    [
        ("record_limit", 5_001),
        ("page_limit", 21),
        ("slice_limit", 21),
    ],
)
def test_test_read_limits_reject_out_of_range_without_api_calls(
    monkeypatch: pytest.MonkeyPatch,
    method: str,
    limit_name: str,
    limit_value: int,
) -> None:
    def unexpected_api_call(*_: Any, **__: Any) -> Any:
        pytest.fail("A test-read limit was rejected only after an API call.")

    monkeypatch.setattr(api_util, "get_connector_builder_project", unexpected_api_call)
    monkeypatch.setattr(
        api_util, "read_connector_builder_project_stream", unexpected_api_call
    )
    project = CloudConnectorBuilderProject(
        workspace=_fake_workspace(), builder_project_id="bp"
    )
    expected: dict[str, int] = (
        {"record_limit": 100, "page_limit": 5, "slice_limit": 5}
        if method == "run_stream_test_read"
        else {
            "record_limit": connector_builder._util.TEST_READ_MAX_RECORDS,
            "page_limit": connector_builder._util.TEST_READ_MAX_PAGES,
            "slice_limit": connector_builder._util.TEST_READ_MAX_SLICES,
        }
    )

    with pytest.raises(AirbyteLibInputError) as error:
        if method == "run_stream_test_read":
            project.run_stream_test_read("users", **{limit_name: limit_value})
        else:
            project._run_readiness_checks(["users"], **{limit_name: limit_value})

    expected[limit_name] = limit_value
    assert error.value.get_message() == "Test-read limits are out of range."
    assert error.value.context == expected


def test_readiness_report_defaults_forward_cloud_test_read_limits(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_project_store(monkeypatch, draft={"streams": [{"name": "users"}]})
    received: list[dict[str, Any]] = []

    def fake_read(**kwargs: Any) -> dict[str, Any]:
        received.append(kwargs)
        return {"slices": [{"pages": [{"records": [{"id": 1}]}]}]}

    monkeypatch.setattr(api_util, "read_connector_builder_project_stream", fake_read)
    project = CloudConnectorBuilderProject(
        workspace=_fake_workspace(), builder_project_id="bp"
    )

    project._run_readiness_checks(["users"])

    assert len(received) == 1
    assert received[0]["record_limit"] == connector_builder._util.TEST_READ_MAX_RECORDS
    assert received[0]["page_limit"] == connector_builder._util.TEST_READ_MAX_PAGES
    assert received[0]["slice_limit"] == connector_builder._util.TEST_READ_MAX_SLICES


def test_readiness_checklist_does_not_call_failed_reads_capped(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_project_store(monkeypatch, draft={"streams": [{"name": "users"}]})
    project = CloudConnectorBuilderProject(
        workspace=_fake_workspace(), builder_project_id="bp"
    )

    def fail_read(*_: Any, **__: Any) -> ConnectorBuilderStreamReadResult:
        raise AirbyteCloudError(message="Cloud read failed.")

    monkeypatch.setattr(project, "_run_stream_test_read", fail_read)

    report = project._run_readiness_checks(["users"])

    assert report.streams[0].read_to_end is False
    assert report.checks[5].result == "failed"
    assert report.checks[5].detail == "not read: users (test read failed)"
    assert "hit a cap" not in (report.checks[5].detail or "")


def test_readiness_checklist_marks_failed_capped_stream_incomplete(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_project_store(monkeypatch, draft={"streams": [{"name": "users"}]})
    project = CloudConnectorBuilderProject(
        workspace=_fake_workspace(), builder_project_id="bp"
    )
    _patch_reads(
        monkeypatch,
        project,
        {
            "users": _stream_read(
                "users",
                record_count=1,
                logs=[{"level": "ERROR", "message": "read failed"}],
                limit_reached=True,
            )
        },
    )

    report = project._run_readiness_checks(["users"])

    assert report.streams[0].failed is True
    assert report.streams[0].error is None
    assert report.streams[0].http_errors == []
    assert report.failed_streams == ["users"]
    assert report.checks[5].result == "failed"
    assert report.checks[5].detail == (
        "hit a cap: users. Check these with a full sync after publishing."
    )
    assert any(
        "Fix the failed streams and test them again: users" in step
        for step in report.next_steps
    )
    assert any(
        "hit a test-read cap" in step and "users" in step for step in report.next_steps
    )


def test_run_readiness_checks_without_draft_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_project_store(monkeypatch, draft=None)
    with pytest.raises(AirbyteLibInputError):
        CloudConnectorBuilderProject(
            workspace=_fake_workspace(), builder_project_id="bp"
        )._run_readiness_checks(["users"])


def test_readiness_report_lists_caps_without_a_success_verdict(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_project_store(monkeypatch, draft=MANIFEST)
    project = CloudConnectorBuilderProject(
        workspace=_fake_workspace(), builder_project_id="bp"
    )
    reads = {
        "users": _stream_read("users", record_count=1),
        "orders": _stream_read("orders", record_count=1, limit_reached=True),
    }
    _patch_reads(monkeypatch, project, reads)

    partial = project._run_readiness_checks(["users"])
    capped = project._run_readiness_checks(["users", "orders"])
    reads["orders"] = _stream_read("orders", record_count=1)
    full = project._run_readiness_checks(["users", "orders", "users"])

    assert partial.failed_streams == []
    assert capped.failed_streams == []
    assert "passed" not in partial.model_dump()
    assert any(
        "These streams hit a test-read cap, so later pages weren't read; "
        "check them with a full sync: orders" == step
        for step in capped.next_steps
    )
    assert not any("Not ready yet" in step for step in capped.next_steps)
    assert not any("All named streams passed" in step for step in capped.next_steps)
    assert not any("ready" in step.lower() for step in capped.next_steps)
    assert [s.read_to_end for s in capped.streams] == [True, False]
    assert capped.checks[5].result == "failed"
    assert full.failed_streams == []
    assert not any("All named streams passed" in step for step in full.next_steps)
    assert not any("ready" in step.lower() for step in full.next_steps)


@pytest.mark.parametrize(
    ("connection_specification", "testing_values", "expected_result"),
    [
        pytest.param(
            {
                "type": "object",
                "required": ["api_key"],
                "properties": {
                    "api_key": {"type": "string", "airbyte_secret": True},
                    "region": {"type": "string"},
                },
            },
            {"region": "us-east-1"},
            "failed",
            id="required-value-missing",
        ),
        pytest.param(
            {
                "type": "object",
                "required": ["api_key"],
                "properties": {
                    "api_key": {"type": "string", "airbyte_secret": True},
                    "region": {"type": "string"},
                },
            },
            {"api_key": "**********", "region": "us-east-1"},
            "passed",
            id="masked-secret-is-present",
        ),
        pytest.param(
            {"type": "object", "properties": {}},
            None,
            "passed",
            id="no-inputs",
        ),
        pytest.param(
            {
                "type": "object",
                "required": ["region"],
                "properties": {
                    "region": {"type": "string", "default": "us-east-1"},
                    "account": {"type": "string"},
                },
            },
            {"account": "demo"},
            "passed",
            id="required-field-has-default",
        ),
        pytest.param(
            CREDENTIALS_ONE_OF_SPEC,
            {"credentials": {"auth_type": "api_key"}},
            "failed",
            id="one-of-required-secret-missing",
        ),
        pytest.param(
            CREDENTIALS_ONE_OF_SPEC,
            {"credentials": {"auth_type": "api_key", "api_key": "**********"}},
            "passed",
            id="one-of-masked-secret-is-present",
        ),
        pytest.param(
            CREDENTIALS_ONE_OF_SPEC,
            {"credentials": {"auth_type": "access_token", "api_key": "**********"}},
            "failed",
            id="one-of-matching-option-required-secret-missing",
        ),
        pytest.param(
            {
                "type": "object",
                "required": ["credentials"],
                "properties": {
                    "credentials": {
                        "type": "object",
                        "required": ["region"],
                        "properties": {
                            "region": {"type": "string", "default": "us-east-1"}
                        },
                    }
                },
            },
            {"credentials": {}},
            "passed",
            id="nested-required-field-has-default",
        ),
    ],
)
def test_readiness_checks_require_testing_values_when_spec_has_inputs(
    monkeypatch: pytest.MonkeyPatch,
    connection_specification: dict[str, Any],
    testing_values: dict[str, Any] | None,
    expected_result: str,
) -> None:
    draft = {
        "version": "6.0.0",
        "spec": {"connection_specification": connection_specification},
        "streams": [{"name": "users"}],
    }
    _patch_project_store(
        monkeypatch,
        draft=draft,
        source_definition_id="def",
        testing_values=testing_values,
    )
    project = CloudConnectorBuilderProject(
        workspace=_fake_workspace(), builder_project_id="bp"
    )
    _patch_reads(monkeypatch, project, {"users": _stream_read("users", record_count=1)})

    report = project._run_readiness_checks(["users"])

    testing_values_check = report.checks[3]
    assert testing_values_check.description == (
        "Ask the user to enter testing values, including secrets, in the Connector Builder UI"
    )
    assert testing_values_check.result == expected_result
    assert testing_values_check.detail == project.connector_builder_project_url
    if expected_result == "failed":
        assert (
            f"{testing_values_check.description}: {project.connector_builder_project_url}"
            in report.next_steps
        )


def test_spec_missing_required_checks_nested_fields() -> None:
    schema = {
        "type": "object",
        "properties": {
            "credentials": {
                "type": "object",
                "properties": {"api_key": {"type": "string"}},
                "required": ["api_key"],
            }
        },
    }

    assert spec_missing_required(schema, {"credentials": {}})


def test_publish_spec_uses_api_field_names() -> None:
    manifest = {
        "spec": {
            "connection_specification": {"type": "object"},
            "documentation_url": "https://example.com/docs",
            "advanced_auth": {"auth_flow_type": "oauth2.0"},
        }
    }

    spec = publish_spec(manifest)

    assert spec["connectionSpecification"] == {"type": "object"}
    assert spec["documentationUrl"] == "https://example.com/docs"
    assert spec["advancedAuth"] == {"auth_flow_type": "oauth2.0"}


def test_publish_duplicate_name_leaves_draft_unchanged(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store = _patch_project_store(monkeypatch, draft={"version": "6.0.0"})
    workspace = CloudWorkspace(
        workspace_id="ws",
        client_id=SecretString("id"),
        client_secret=SecretString("secret"),
    )
    monkeypatch.setattr(
        CloudWorkspace,
        "list_custom_source_definitions",
        lambda *_, **__: [SimpleNamespace(name="My API")],
    )

    with pytest.raises(AirbyteDuplicateResourcesError):
        workspace.publish_custom_source_definition(
            "My API",
            builder_project_id="bp",
            manifest_yaml=MANIFEST,
            unique=True,
        )

    assert store["saved"] == []


def test_readiness_timeout_splits_pending_and_not_attempted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_project_store(monkeypatch, draft=MANIFEST)
    project = CloudConnectorBuilderProject(
        workspace=_fake_workspace(), builder_project_id="bp"
    )
    release = threading.Event()
    slow = {f"slow{i}" for i in range(5)}

    def fake_read(
        _manifest: Any, stream_name: str, **_: Any
    ) -> ConnectorBuilderStreamReadResult:
        if stream_name in slow:
            release.wait(5)
        return _stream_read(stream_name, record_count=1)

    monkeypatch.setattr(project, "_run_stream_test_read", fake_read)
    names = ["fast", *sorted(slow), "queued"]
    try:
        report = project._run_readiness_checks(names, timeout_seconds=0.5)
    finally:
        release.set()
    assert report.failed_streams == []
    assert report.pending_streams == sorted(slow)
    assert report.not_attempted_streams == ["queued"]
    assert any(
        "not-attempted streams" in step and "queued" in step
        for step in report.next_steps
    )
    assert any("still reading at the timeout" in step for step in report.next_steps)


def test_readiness_checklist_is_incomplete_when_a_stream_is_pending(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_project_store(monkeypatch, draft=MANIFEST)
    project = CloudConnectorBuilderProject(
        workspace=_fake_workspace(), builder_project_id="bp"
    )
    release = threading.Event()

    def fake_read(
        _manifest: Any, stream_name: str, **_: Any
    ) -> ConnectorBuilderStreamReadResult:
        if stream_name == "pending":
            release.wait(5)
        return _stream_read(stream_name, record_count=1)

    monkeypatch.setattr(project, "_run_stream_test_read", fake_read)
    try:
        report = project._run_readiness_checks(
            ["ready", "pending"],
            timeout_seconds=0.5,
        )
    finally:
        release.set()

    assert report.pending_streams == ["pending"]
    assert [stream.stream_name for stream in report.streams] == ["ready"]
    assert all(stream.read_to_end for stream in report.streams)
    assert report.checks[5].result == "failed"


def test_readiness_bounds_read_requests_by_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_project_store(monkeypatch, draft=MANIFEST)
    project = CloudConnectorBuilderProject(
        workspace=_fake_workspace(), builder_project_id="bp"
    )
    timeouts: list[float | None] = []

    def fake_read(
        _manifest: Any, stream_name: str, **kwargs: Any
    ) -> ConnectorBuilderStreamReadResult:
        timeouts.append(kwargs["timeout_seconds"])
        return _stream_read(stream_name, record_count=1)

    monkeypatch.setattr(project, "_run_stream_test_read", fake_read)
    project._run_readiness_checks(["users"], timeout_seconds=30)
    project._run_readiness_checks(["users"])

    # Windows clock granularity can make the remaining time a hair over the timeout.
    assert timeouts[0] is not None and 0 < timeouts[0] <= 30 + 1e-3
    assert timeouts[1] is None


def test_drop_masked_secrets() -> None:
    values = {
        "api_key": "**********",
        "region": "us",
        "auth": {"token": "**********", "kind": "bearer"},
        "items": [{"secret": "**********", "id": 1}],
    }

    assert drop_masked_secrets(values) == {
        "region": "us",
        "auth": {"kind": "bearer"},
        "items": [{"id": 1}],
    }


@pytest.mark.parametrize(
    ("spec", "expected"),
    [
        pytest.param({"type": "object", "properties": {}}, False, id="no-inputs"),
        pytest.param(
            {"properties": {"region": {"type": "string"}}}, False, id="no-secrets"
        ),
        pytest.param(
            {
                "properties": {
                    "auth": {
                        "oneOf": [{"properties": {"key": {"airbyte_secret": True}}}]
                    }
                }
            },
            True,
            id="nested-secret",
        ),
    ],
)
def test_spec_has_secrets(spec: dict[str, Any], expected: bool) -> None:
    assert spec_has_secrets(spec) is expected


def _secret_manifest() -> dict[str, Any]:
    return {
        **MANIFEST,
        "spec": {
            "connection_specification": {
                "type": "object",
                "properties": {
                    "api_key": {"type": "string", "airbyte_secret": True},
                    "region": {"type": "string"},
                },
            },
        },
    }


@pytest.mark.parametrize(
    ("manifest", "deferred"),
    [
        pytest.param(_secret_manifest(), True, id="secret-spec-deferred"),
        pytest.param(MANIFEST, False, id="no-secret-spec-ready"),
        pytest.param(
            {
                **MANIFEST,
                "spec": {
                    "type": "Spec",
                    "connection_specification": {
                        "type": "object",
                        "required": ["base_url"],
                        "properties": {"base_url": {"type": "string"}},
                    },
                },
            },
            True,
            id="missing-required-deferred",
        ),
    ],
)
def test_create_test_source_uses_non_secret_testing_values(
    monkeypatch: pytest.MonkeyPatch,
    manifest: dict[str, Any],
    deferred: bool,
) -> None:
    _patch_project_store(
        monkeypatch,
        draft=MANIFEST,
        source_definition_id="def",
        testing_values={"api_key": "**********", "region": "us"},
    )
    workspace = _fake_workspace()
    workspace.deploy_source = MagicMock()
    project = CloudConnectorBuilderProject(workspace=workspace, builder_project_id="bp")
    # The source runs the published version, so its spec wins over the draft's.
    monkeypatch.setattr(project, "_published_manifest", lambda _id: manifest)

    project._get_or_create_default_test_source()

    workspace.deploy_source.assert_called_once_with(
        name="My API (Connector Builder test)",
        source={"region": "us"},
        definition_id="def",
        defer_credentials=deferred,
    )


def test_create_test_source_requires_publish(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_project_store(monkeypatch, draft=MANIFEST)
    project = CloudConnectorBuilderProject(
        workspace=_fake_workspace(), builder_project_id="bp"
    )

    with pytest.raises(AirbyteLibInputError, match="Publish"):
        project._get_or_create_default_test_source()


def _full_sync_project(
    monkeypatch: pytest.MonkeyPatch,
    *,
    destinations: list[Any],
    connections: list[Any],
    sources: list[Any] | None = None,
    draft: dict[str, Any] | None = MANIFEST,
    discovered_streams: list[str] | None = None,
) -> tuple[CloudConnectorBuilderProject, Any]:
    _patch_project_store(monkeypatch, draft=draft, source_definition_id="def")
    workspace = _fake_workspace()
    workspace.get_source = MagicMock(return_value=SimpleNamespace(definition_id="def"))
    workspace.list_sources = MagicMock(return_value=sources or [])
    workspace.list_destinations = MagicMock(return_value=destinations)
    workspace.list_connections = MagicMock(return_value=connections)
    workspace.deploy_destination = MagicMock(
        return_value=SimpleNamespace(connector_id="new-dest")
    )
    new_connection = MagicMock(connection_id="conn")
    new_connection.run_sync.return_value = SimpleNamespace(
        job_id=7, job_url="https://job"
    )
    workspace.deploy_connection = MagicMock(return_value=new_connection)
    project = CloudConnectorBuilderProject(workspace=workspace, builder_project_id="bp")
    monkeypatch.setattr(project, "publish", MagicMock())
    monkeypatch.setattr(
        api_util,
        "get_source_stream_names",
        MagicMock(
            return_value=["users", "orders"]
            if discovered_streams is None
            else discovered_streams
        ),
    )
    monkeypatch.setattr(project, "_published_manifest", lambda _id: MANIFEST)
    return project, workspace


def test_run_full_sync_creates_noop_destination_and_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    project, workspace = _full_sync_project(
        monkeypatch,
        destinations=[],
        connections=[],
        sources=[
            SimpleNamespace(connector_id="other", definition_id="other-def"),
            SimpleNamespace(connector_id="src", definition_id="def"),
        ],
    )

    result = project._run_full_sync()

    project.publish.assert_called_once_with("My API", pre_validate=True)
    workspace.list_sources.assert_called_once_with(
        name="My API (Connector Builder test)"
    )
    assert workspace.deploy_destination.call_args.kwargs["name"] == (
        connector_builder._util.CONNECTOR_BUILDER_TEST_DESTINATION_NAME
    )
    workspace.deploy_connection.assert_called_once_with(
        "My API (Connector Builder full sync)",
        source="src",
        destination="new-dest",
        selected_streams=["users", "orders"],
    )
    assert result.model_dump() == {
        "source_id": "src",
        "destination_id": "new-dest",
        "connection_id": "conn",
        "destination_created": True,
        "connection_created": True,
        "job_id": 7,
        "job_url": "https://job",
    }


def test_run_full_sync_reports_created_resources_before_sync_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    project, workspace = _full_sync_project(
        monkeypatch, destinations=[], connections=[]
    )
    workspace.deploy_connection.return_value.run_sync.side_effect = RuntimeError("boom")
    created: list[str] = []

    with pytest.raises(RuntimeError, match="boom"):
        project._run_full_sync(test_source_id="src", on_resource_created=created.append)

    assert created == ["new-dest", "conn"]


def test_run_full_sync_reuses_destination_and_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    existing = MagicMock(connection_id="old", source_id="src", destination_id="dest")
    existing.run_sync.return_value = SimpleNamespace(job_id=8, job_url="https://job8")
    project, workspace = _full_sync_project(
        monkeypatch,
        destinations=[
            SimpleNamespace(
                connector_id="dest",
                definition_id=api_util.DEV_NULL_DESTINATION_DEFINITION_ID,
            )
        ],
        connections=[existing],
    )

    result = project._run_full_sync(test_source_id="src")

    workspace.deploy_destination.assert_not_called()
    workspace.deploy_connection.assert_not_called()
    existing.set_selected_streams.assert_called_once_with(["users", "orders"])
    existing.run_sync.assert_called_once_with(wait=False)
    workspace.get_source.assert_called_once_with("src")
    assert (result.connection_id, result.connection_created, result.job_id) == (
        "old",
        False,
        8,
    )


def test_run_full_sync_without_test_source_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    project, workspace = _full_sync_project(
        monkeypatch, destinations=[], connections=[]
    )

    with pytest.raises(AirbyteLibInputError, match="No test source"):
        project._run_full_sync()

    project.publish.assert_not_called()
    workspace.deploy_destination.assert_not_called()


@pytest.mark.parametrize(
    ("stream_names", "record_count", "status", "expect_sync"),
    [
        pytest.param([], 0, 200, True, id="no-streams"),
        pytest.param(["users"], 1, 200, True, id="no-failed-streams"),
        pytest.param(["users"], 0, 200, True, id="zero-records-no-error"),
        pytest.param(["users"], 1, 422, False, id="http-error-skips-sync"),
    ],
)
def test_readiness_full_sync_gating(
    monkeypatch: pytest.MonkeyPatch,
    stream_names: list[str],
    record_count: int,
    status: int,
    expect_sync: bool,
) -> None:
    _patch_project_store(monkeypatch, draft=MANIFEST)
    project = CloudConnectorBuilderProject(
        workspace=_fake_workspace(), builder_project_id="bp"
    )
    full_sync = _models.ConnectorBuilderFullSync(
        source_id="src",
        destination_id="dest",
        connection_id="conn",
        destination_created=False,
        connection_created=True,
        job_id=1,
        job_url="u",
    )
    run_full_sync = MagicMock(return_value=full_sync)
    monkeypatch.setattr(project, "_run_full_sync", run_full_sync)
    publish = MagicMock()
    monkeypatch.setattr(project, "publish", publish)
    monkeypatch.setattr(
        project,
        "_run_stream_test_read",
        lambda _m, name, **_: _stream_read(
            name, record_count=record_count, status=status
        ),
    )

    report = project._run_readiness_checks(
        stream_names, run_full_sync=True, test_source_id="src"
    )

    assert (report.full_sync is not None) is expect_sync
    if expect_sync:
        run_full_sync.assert_called_once_with(
            test_source_id="src", on_resource_created=None
        )
    else:
        assert report.full_sync is None
        assert report.failed_streams == ["users"]
        run_full_sync.assert_not_called()
        publish.assert_not_called()


def test_readiness_requires_streams_without_full_sync(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_project_store(monkeypatch, draft=MANIFEST)
    project = CloudConnectorBuilderProject(
        workspace=_fake_workspace(), builder_project_id="bp"
    )

    with pytest.raises(AirbyteLibInputError, match="run_full_sync"):
        project._run_readiness_checks([])


def test_run_full_sync_selects_streams_discovered_after_publish(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    project, workspace = _full_sync_project(
        monkeypatch,
        destinations=[
            SimpleNamespace(
                connector_id="dest",
                definition_id=api_util.DEV_NULL_DESTINATION_DEFINITION_ID,
            )
        ],
        connections=[],
        discovered_streams=["users", "tables_a", "tables_b"],
    )
    calls: list[str] = []
    project.publish.side_effect = lambda *_, **__: calls.append("publish")
    api_util.get_source_stream_names.side_effect = lambda *_, **__: (
        calls.append("discover"),
        ["users", "tables_a", "tables_b"],
    )[1]

    project._run_full_sync(test_source_id="src")

    assert calls == ["publish", "discover"]
    assert api_util.get_source_stream_names.call_args.args == ("src",)
    assert workspace.deploy_connection.call_args.kwargs["selected_streams"] == [
        "users",
        "tables_a",
        "tables_b",
    ]


def test_run_full_sync_rejects_source_without_streams(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    project, workspace = _full_sync_project(
        monkeypatch, destinations=[], connections=[], discovered_streams=[]
    )

    with pytest.raises(AirbyteLibInputError, match="no streams"):
        project._run_full_sync(test_source_id="src")

    workspace.deploy_connection.assert_not_called()


def test_run_full_sync_without_draft_syncs_published_version(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    project, workspace = _full_sync_project(
        monkeypatch,
        destinations=[
            SimpleNamespace(
                connector_id="dest",
                definition_id=api_util.DEV_NULL_DESTINATION_DEFINITION_ID,
            )
        ],
        connections=[],
        draft=None,
    )

    project._run_full_sync(test_source_id="src")

    project.publish.assert_not_called()
    workspace.deploy_connection.assert_called_once()


def test_run_full_sync_rejects_source_of_other_definition(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    project, workspace = _full_sync_project(
        monkeypatch, destinations=[], connections=[]
    )
    workspace.get_source.return_value = SimpleNamespace(definition_id="other-def")

    with pytest.raises(AirbyteLibInputError, match="published definition"):
        project._run_full_sync(test_source_id="src")

    workspace.deploy_connection.assert_not_called()


def test_create_test_source_after_publish_cleared_draft(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_project_store(
        monkeypatch,
        draft=None,
        source_definition_id="def",
        testing_values={"api_key": "**********", "region": "us"},
    )
    workspace = _fake_workspace()
    workspace.deploy_source = MagicMock()
    project = CloudConnectorBuilderProject(workspace=workspace, builder_project_id="bp")
    monkeypatch.setattr(project, "_published_manifest", lambda _id: _secret_manifest())

    project._get_or_create_default_test_source()

    assert workspace.deploy_source.call_args.kwargs["defer_credentials"] is True


def test_run_readiness_checks_full_sync_only_without_draft(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    project, workspace = _full_sync_project(
        monkeypatch,
        destinations=[
            SimpleNamespace(
                connector_id="dest",
                definition_id=api_util.DEV_NULL_DESTINATION_DEFINITION_ID,
            )
        ],
        connections=[],
        draft=None,
    )

    report = project._run_readiness_checks([], run_full_sync=True, test_source_id="src")

    assert report.full_sync is not None
    report_data = report.model_dump()
    assert "passed" not in report_data
    assert report_data["full_sync"] is not None
    assert report.full_sync.destination_created is False
    project.publish.assert_not_called()
    workspace.deploy_connection.assert_called_once()
    draft_check = next(
        check for check in report.checks if check.description == "Save a draft manifest"
    )
    assert draft_check.result == "failed"


def test_run_full_sync_rejects_non_noop_destination_with_default_name(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    project, workspace = _full_sync_project(
        monkeypatch,
        destinations=[SimpleNamespace(connector_id="s3", definition_id="s3-def")],
        connections=[],
    )

    with pytest.raises(AirbyteLibInputError, match="isn't a no-op"):
        project._run_full_sync(test_source_id="src")

    workspace.deploy_destination.assert_not_called()
    workspace.deploy_connection.assert_not_called()


def _patch_published_versions(
    monkeypatch: pytest.MonkeyPatch,
    *,
    draft: dict[str, Any] | None,
) -> dict[str, Any]:
    store = _patch_project_store(monkeypatch, draft=draft, source_definition_id="def")
    versions = {
        1: {"version": "6.0.0", "streams": []},
        2: {"version": "6.1.0", "streams": []},
    }
    unversioned_get = api_util.get_connector_builder_project

    def fake_get(**kwargs: Any) -> dict[str, Any]:
        if kwargs.get("version") is None:
            return unversioned_get(**kwargs)
        return {
            "builderProject": {"name": "My API", "sourceDefinitionId": "def"},
            "declarativeManifest": {
                "manifest": versions[kwargs["version"]],
                "isDraft": False,
                "version": kwargs["version"],
            },
        }

    monkeypatch.setattr(api_util, "get_connector_builder_project", fake_get)
    monkeypatch.setattr(
        api_util,
        "list_declarative_manifest_versions",
        lambda **_: [
            {"version": 2, "isActive": True, "description": ""},
            {"version": 1, "isActive": False, "description": "first"},
        ],
    )
    store["versions"] = versions
    return store


def test_list_published_versions_sorts_oldest_first(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_published_versions(monkeypatch, draft=None)
    project = CloudConnectorBuilderProject(
        workspace=_fake_workspace(), builder_project_id="bp"
    )

    versions = project.list_published_versions()

    assert [(v.version, v.is_active, v.description) for v in versions] == [
        (1, False, "first"),
        (2, True, ""),
    ]


def test_list_published_versions_unpublished_is_empty(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_project_store(monkeypatch, draft={"version": "6.0.0"})
    project = CloudConnectorBuilderProject(
        workspace=_fake_workspace(), builder_project_id="bp"
    )

    assert project.list_published_versions() == []
    with pytest.raises(AirbyteLibInputError, match="never been published"):
        project.get_published_manifest_dict(1)


def test_get_published_manifest_by_version(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_published_versions(monkeypatch, draft=None)
    project = CloudConnectorBuilderProject(
        workspace=_fake_workspace(), builder_project_id="bp"
    )

    assert project.get_published_manifest_dict(1) == {"version": "6.0.0", "streams": []}
    assert "version: 6.0.0" in (project.get_published_manifest_yaml(1) or "")


def test_revert_as_draft_replaces_draft(monkeypatch: pytest.MonkeyPatch) -> None:
    store = _patch_published_versions(monkeypatch, draft={"version": "7.0.0"})
    workspace = _fake_workspace()
    project = CloudConnectorBuilderProject(workspace=workspace, builder_project_id="bp")
    create_version = MagicMock()
    monkeypatch.setattr(api_util, "create_declarative_manifest_version", create_version)

    project.revert_to_published_version(1)

    assert store["draft"] == store["versions"][1]
    create_version.assert_not_called()


def test_revert_publish_refuses_unpublished_draft_edits(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_published_versions(monkeypatch, draft={"version": "7.0.0"})
    workspace = _fake_workspace()
    workspace.get_custom_source_definition.return_value.manifest = {"version": "6.1.0"}
    project = CloudConnectorBuilderProject(workspace=workspace, builder_project_id="bp")
    create_version = MagicMock()
    monkeypatch.setattr(api_util, "create_declarative_manifest_version", create_version)

    with pytest.raises(AirbyteLibInputError, match="unpublished draft edits"):
        project.revert_to_published_version(1, as_draft=False)

    create_version.assert_not_called()


def test_revert_publish_publishes_version(monkeypatch: pytest.MonkeyPatch) -> None:
    store = _patch_published_versions(monkeypatch, draft=None)
    workspace = _fake_workspace()
    project = CloudConnectorBuilderProject(workspace=workspace, builder_project_id="bp")

    create_version = MagicMock()
    monkeypatch.setattr(api_util, "create_declarative_manifest_version", create_version)

    project.revert_to_published_version(1, as_draft=False)

    kwargs = create_version.call_args.kwargs
    assert kwargs["manifest"] == store["versions"][1]
    assert kwargs["version"] == 3
    assert kwargs["description"].startswith("Reverted to version 1 by PyAirbyte at ")


@pytest.mark.parametrize("has_draft", [True, False])
def test_merge_testing_values_keeps_saved_secrets(
    monkeypatch: pytest.MonkeyPatch,
    *,
    has_draft: bool,
) -> None:
    manifest = _secret_manifest()
    _patch_project_store(
        monkeypatch,
        draft=manifest if has_draft else None,
        source_definition_id="def",
        testing_values={"api_key": "**********", "region": "us"},
    )
    project = CloudConnectorBuilderProject(
        workspace=_fake_workspace(), builder_project_id="bp"
    )
    monkeypatch.setattr(project, "_published_manifest", lambda _id: manifest)
    update = MagicMock()
    monkeypatch.setattr(
        api_util, "update_connector_builder_project_testing_values", update
    )

    project._merge_testing_values({"region": "eu"})

    update.assert_called_once()
    kwargs = update.call_args.kwargs
    assert kwargs["testing_values"] == {"api_key": "**********", "region": "eu"}
    assert kwargs["spec"] == manifest["spec"]["connection_specification"]
