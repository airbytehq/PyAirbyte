# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
"""Native Datadog payload policy and real HTTP/LLM span contracts."""

import asyncio
import hashlib
import inspect
import json
import os
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import airbyte.exceptions
import pytest
import requests
from airbyte._util import api_util, meta
from airbyte.constants import (
    CLOUD_WORKSPACE_ID_ENV_VAR,
    MCP_WORKSPACE_ID_HEADER,
    set_hosted_mcp_mode,
)
from airbyte.exceptions import (
    AirbyteCloudApiError,
    AirbyteConnectionSyncError,
    AirbyteConnectionSyncTimeoutError,
    AirbyteLibError,
    AirbyteLibInputError,
    AirbyteLocalDemoModeError,
    AirbyteMissingResourceError,
    AirbyteMissingWorkspaceContextError,
)
from airbyte.mcp import _datadog, _error_handling, _otel, _telemetry
from airbyte.mcp._tool_utils import WORKSPACE_ID_CONFIG_ARG
from airbyte.mcp._user_id_hash import USER_ID_HASH_KEY_ENV
from airbyte.version import get_version
from airbyte_api.errors import SDKError
from fastmcp import FastMCP
from fastmcp.exceptions import DisabledError, NotFoundError, ToolError, ValidationError
from fastmcp.server.auth import MultiAuth
from fastmcp.server.auth.providers.jwt import JWTVerifier
from fastmcp_extensions import mcp_server
from fastmcp_extensions.tool_filters import ToolUnavailableError
from starlette.testclient import TestClient
from tests.unit_tests import _mcp_oauth_helpers as oauth
from tests.unit_tests._mcp_signing_fixtures import ENCODED_HASH_KEY


@pytest.mark.parametrize(
    ("headers", "client_info", "expected_client_name", "expected_client_version"),
    [
        pytest.param(
            {"x-airbyte-application-name": "com.example.my-agent"},
            {"name": "mcp", "version": "1.2"},
            "mcp",
            "mcp_1.2",
            id="application-name-header-does-not-override-client-info",
        ),
        pytest.param(
            {"x-airbyte-application-name": "com.example.my-agent"},
            {"name": "", "version": "1.2"},
            None,
            None,
            id="application-name-does-not-fill-missing-client-name",
        ),
        pytest.param(
            {"x-airbyte-application-name": "com.example.my-agent"},
            {"name": "mcp", "version": ""},
            None,
            None,
            id="application-name-does-not-fill-missing-client-version",
        ),
        pytest.param(
            {},
            {"name": "cursor", "version": "2.0"},
            "cursor",
            "cursor_2.0",
            id="no-header-uses-client-info",
        ),
    ],
)
def test_datadog_initialize_tags_use_client_info(
    monkeypatch: pytest.MonkeyPatch,
    headers: dict[str, str],
    client_info: dict[str, str],
    expected_client_name: str | None,
    expected_client_version: str | None,
) -> None:
    monkeypatch.setattr(meta, "_MCP_MODE_ENABLED", True)
    monkeypatch.setattr(meta, "get_http_headers", lambda: headers)
    monkeypatch.setattr(_datadog, "_request_trace_attributes", lambda: {})
    monkeypatch.setattr(_datadog, "_annotate_attributes", lambda *_, **__: None)
    annotations: list[dict[str, object]] = []
    monkeypatch.setattr(
        "ddtrace.llmobs.LLMObs.annotate",
        lambda _span, **kwargs: annotations.append(kwargs),
    )

    _datadog._annotate_request(
        cast(Any, object()),
        cast(
            Any,
            SimpleNamespace(
                method="initialize",
                params={
                    "protocolVersion": "2025-11-25",
                    "capabilities": {},
                    "clientInfo": client_info,
                },
            ),
        ),
        app=FastMCP("datadog-test"),
    )

    tags = annotations[0]["tags"]
    assert isinstance(tags, dict)
    if expected_client_name:
        assert tags["client_name"] == expected_client_name
    else:
        assert "client_name" not in tags
    if expected_client_version:
        assert tags["client_version"] == expected_client_version
    else:
        assert "client_version" not in tags


@pytest.mark.parametrize(
    ("headers", "expected_application_name"),
    [
        pytest.param(
            {"x-airbyte-application-name": "My Agent!"},
            "my-agent",
            id="declared-application-name",
        ),
        pytest.param({}, None, id="no-application-name"),
    ],
)
def test_request_trace_attributes_include_declared_application_name(
    monkeypatch: pytest.MonkeyPatch,
    headers: dict[str, str],
    expected_application_name: str | None,
) -> None:
    monkeypatch.setattr(meta, "_MCP_MODE_ENABLED", True)
    monkeypatch.setattr(meta, "get_http_headers", lambda: headers)
    monkeypatch.setattr(
        _telemetry,
        "request_properties",
        lambda: {"application_name": meta.get_declared_application_name()},
    )

    attributes = _datadog._request_trace_attributes()

    if expected_application_name is None:
        assert "airbyte.mcp.application_name" not in attributes
    else:
        assert attributes["airbyte.mcp.application_name"] == expected_application_name


@pytest.mark.parametrize("original_input", [[{"content": "private"}], [object()], []])
def test_tool_payloads_rebuilt_only_from_approved_metadata(original_input):
    span = SimpleNamespace(
        input=original_input,
        output=[{"content": "private output"}],
        metadata={
            "intent": "Find matching records",
            "agent.action": "list",
            "agent.entity_type": "contacts",
            "unrelated": "private metadata",
        },
        get_tag=lambda key: {"mcp_tool": "example"}.get(key),
    )
    _datadog.redact_tool_span(span)
    assert json.loads(span.input[0]["content"]) == {
        "method": "tools/call",
        "params": {
            "name": "example",
            "arguments": {
                "intent": "Find matching records",
                "action": "list",
                "entity_type": "contacts",
            },
        },
    }
    assert span.output == [{"content": "[REDACTED]", "role": ""}]


def test_outbound_mcp_payloads_are_fully_redacted():
    span = SimpleNamespace(
        input=[{"content": "private"}],
        output=[{"content": "private"}],
        get_tag=lambda key: "client" if key == "mcp_tool_kind" else None,
    )
    _datadog.redact_tool_span(span)
    assert span.input == span.output == [{"content": "[REDACTED]", "role": ""}]


_GENERIC_PROBLEM_TYPE = "https://reference.airbyte.com/reference/errors"


def _wrapped_sdk_error(status_code: int, body: str) -> ToolError:
    """Mirror `api_util`'s `raise _wrap_sdk_error(e) from e` inside a FastMCP ToolError."""
    raw_response = requests.Response()
    raw_response.status_code = status_code
    raw_response.url = "https://api.airbyte.com/v1/connections/SENTINEL-url"
    sdk_error = SDKError("API error SENTINEL", status_code, body, raw_response)
    wrapped = api_util._wrap_sdk_error(sdk_error, {"connection_id": "SENTINEL-id"})
    wrapped.__cause__ = sdk_error
    tool_error = ToolError("tool SENTINEL")
    tool_error.__cause__ = wrapped
    return tool_error


def _problem(problem_type: str, title: str) -> str:
    return json.dumps({
        "type": problem_type,
        "title": title,
        "detail": "SENTINEL detail",
        "data": {"message": "ConfigNotFoundException: SENTINEL-workspace"},
    })


def _wrapped_sdk_error_with_request(
    method: str, url: str, status_code: int = 403
) -> ToolError:
    error = _wrapped_sdk_error(status_code, _problem("forbidden", "Forbidden"))
    sdk_error = error.__cause__.__cause__
    assert isinstance(sdk_error, SDKError)
    sdk_error.raw_response.request = requests.Request(method, url).prepare()
    return error


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        (
            "https://user:pw@api.airbyte.com/v1/connections/"
            "123e4567-e89b-42d3-a456-426614174000?x=secret",
            ("GET", "/v1/connections/{id}"),
        ),
        (
            "https://api.airbyte.com/v1/jobs/12345/status",
            ("GET", "/v1/jobs/{id}/{id}"),
        ),
        (
            "https://api.airbyte.com/v1/Connections/MyConnection",
            ("GET", "/v1/{id}/{id}"),
        ),
        (
            "https://h/customers/users/api/public/v1/connections/abc-def",
            ("GET", "/{id}/{id}/{id}/{id}/v1/connections/{id}"),
        ),
        (
            "https://h/v1/customers/v2/connections/abc",
            ("GET", "/{id}/{id}/v2/connections/{id}"),
        ),
        (
            "https://api.airbyte.com/v1/workspaces/"
            "123e4567-e89b-42d3-a456-426614174000/definitions/sources/"
            "123e4567-e89b-42d3-a456-426614174001",
            ("GET", "/v1/workspaces/{id}/definitions/sources/{id}"),
        ),
        (
            "https://api.airbyte.com/v1/sources/initiateOAuth",
            ("GET", "/v1/sources/initiateOAuth"),
        ),
        (
            "https://api.airbyte.com/connections/abc",
            ("GET", "/{id}/{id}"),
        ),
    ],
)
def test_cloud_error_route_sanitizes_request_url(
    url: str, expected: tuple[str, str]
) -> None:
    error = _wrapped_sdk_error_with_request("GET", url)

    assert _datadog.cloud_error_route(error) == expected
    assert "user:pw" not in str(expected)
    assert "secret" not in str(expected)


def test_cloud_error_route_omits_missing_or_invalid_requests() -> None:
    without_request = _wrapped_sdk_error(403, _problem("forbidden", "Forbidden"))
    weird_method = _wrapped_sdk_error_with_request(
        "CONNECT", "https://api.airbyte.com/v1/connections/123"
    )

    assert _datadog.cloud_error_route(without_request) is None
    assert _datadog.cloud_error_route(RuntimeError("private")) is None
    assert _datadog.cloud_error_route(weird_method) is None
    assert "airbyte.mcp.upstream.method" not in _datadog._exception_attributes(
        RuntimeError("private")
    )
    assert "airbyte.mcp.upstream.method" not in _datadog._exception_attributes(
        without_request
    )
    assert "airbyte.mcp.upstream.route" not in _datadog._exception_attributes(
        weird_method
    )


@pytest.mark.parametrize(
    ("status_code", "problem_type", "expected_message"),
    [
        (
            404,
            "resource-not-found",
            "SENTINEL",
        ),
        (
            403,
            "forbidden",
            "SENTINEL",
        ),
    ],
)
def test_cloud_error_trace_message_for_config_api_errors(
    monkeypatch: pytest.MonkeyPatch,
    status_code: int,
    problem_type: str,
    expected_message: str,
) -> None:
    response = requests.Response()
    response.status_code = status_code
    response.url = "https://config.airbyte.com/v1/workspaces/get"
    response.request = requests.Request("POST", response.url).prepare()
    response._content = json.dumps({"type": problem_type, "title": "SENTINEL"}).encode()
    monkeypatch.setattr(api_util.requests, "request", lambda **_: response)

    with pytest.raises(api_util.AirbyteCloudError) as exc_info:
        api_util._make_config_api_request(
            path="/workspaces/get",
            json={"workspaceId": "SENTINEL"},
            api_root="https://api.airbyte.com/v1",
            config_api_root="https://config.airbyte.com/v1",
            client_id=None,
            client_secret=None,
            bearer_token=api_util.SecretString("token"),
        )

    assert isinstance(exc_info.value.__cause__, requests.HTTPError)
    assert _error_handling.cloud_error_trace_message(exc_info.value) == expected_message


def test_cloud_error_trace_message_ignores_missing_resource_without_http_error() -> (
    None
):
    error = api_util.AirbyteMissingResourceError(message="resource SENTINEL")

    assert _error_handling.cloud_error_trace_message(error) is None


def test_airbyte_exception_docstrings_have_safe_first_lines() -> None:
    for name, error_class in inspect.getmembers(airbyte.exceptions, inspect.isclass):
        if (
            error_class.__module__ != airbyte.exceptions.__name__
            or not issubclass(error_class, AirbyteLibError)
            or error_class is AirbyteLibError
        ):
            continue
        first_line = (
            error_class.__doc__.split("\n")[0].strip() if error_class.__doc__ else ""
        )
        assert first_line, name
        assert "{" not in first_line, name
        assert "}" not in first_line, name
        assert "://" not in first_line, name


def test_every_airbyte_exception_has_a_specific_tool_error_message() -> None:
    for name, error_class in inspect.getmembers(airbyte.exceptions, inspect.isclass):
        if (
            error_class.__module__ != airbyte.exceptions.__name__
            or not issubclass(error_class, AirbyteLibError)
            or error_class in {AirbyteLibError, AirbyteCloudApiError}
        ):
            continue
        expected = error_class.__doc__.split("\n")[0].strip()
        assert _error_handling.tool_error_trace_message(error_class()) == expected, name


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        pytest.param(
            asyncio.CancelledError("private cancellation"),
            "The tool call was cancelled.",
            id="cancelled",
        ),
        pytest.param(
            NotImplementedError("private operation"),
            "This operation isn't supported for this resource type yet.",
            id="not-implemented",
        ),
        pytest.param(
            DisabledError("private disabled tool"),
            "The requested tool is disabled on this server.",
            id="disabled-tool",
        ),
        pytest.param(
            NotFoundError("Unknown tool: private name"),
            "The requested tool doesn't exist on this server.",
            id="unknown-tool",
        ),
        pytest.param(
            ValidationError("private invalid argument"),
            "The tool arguments failed validation.",
            id="validation",
        ),
    ],
)
def test_non_airbyte_exception_classes_use_fixed_trace_messages(
    error: BaseException, expected: str
) -> None:
    message = _error_handling.tool_error_trace_message(error)

    assert message == expected
    assert str(error) not in message


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        pytest.param(
            AirbyteLocalDemoModeError(message="Blocked for 'abc-secret-id-123'."),
            "A change was blocked by MCP local demo mode.",
            id="local-demo-mode",
        ),
        pytest.param(
            AirbyteMissingWorkspaceContextError(),
            "Workspace ID is required but not provided.",
            id="missing-workspace",
        ),
        pytest.param(
            AirbyteLibInputError(message="bad value xyz-123"),
            "The input provided to PyAirbyte did not match expected validation rules.",
            id="library-input",
        ),
        pytest.param(
            ToolError("outer wrapper"),
            "A change was blocked by MCP local demo mode.",
            id="wrapped-local-demo-mode",
        ),
        pytest.param(
            NotFoundError("Unknown tool: foo"),
            "The requested tool doesn't exist on this server.",
            id="unknown-tool",
        ),
        pytest.param(
            ValidationError("invalid argument"),
            "The tool arguments failed validation.",
            id="fastmcp-validation",
        ),
    ],
)
def test_tool_error_trace_message_uses_fixed_exception_class_messages(
    error: BaseException, expected: str
) -> None:
    if isinstance(error, ToolError):
        error.__cause__ = AirbyteLocalDemoModeError(message="wrapped secret abc-123")
    message = _error_handling.tool_error_trace_message(error)

    assert message == expected
    attributes = _datadog._exception_attributes(error)
    assert attributes["error.message"] == expected
    for cause in _error_handling._chain(error):
        assert str(cause) not in message
        assert str(cause) not in json.dumps(attributes)


def test_tool_error_trace_message_keeps_cloud_precedence() -> None:
    error = AirbyteMissingResourceError(
        message="Local rewording must not reach spans",
        context={"problem_type": "forbidden", "status_code": 403},
    )
    error.__cause__ = requests.HTTPError("private response body")

    assert (
        _error_handling.tool_error_trace_message(error)
        == "Airbyte Cloud returned HTTP 403."
    )


def test_tool_error_trace_message_ignores_unlisted_exceptions() -> None:
    from pydantic import BaseModel, ValidationError as PydanticValidationError

    class InputModel(BaseModel):
        value: int

    with pytest.raises(PydanticValidationError) as exc_info:
        InputModel.model_validate({"value": "private-pydantic-value"})

    assert _error_handling.tool_error_trace_message(ValueError("private value")) is None
    assert _error_handling.tool_error_trace_message(exc_info.value) is None


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        pytest.param(
            _wrapped_sdk_error(
                500, _problem(_GENERIC_PROBLEM_TYPE, "unexpected-problem")
            ),
            {
                "airbyte.mcp.error_type": "AirbyteCloudError",
                "airbyte.mcp.error.category": "upstream_error",
                "airbyte.mcp.error.fault": "upstream",
                "airbyte.mcp.error.cause_types": '["SDKError"]',
                "airbyte.mcp.upstream.status_code": "500",
                "airbyte.mcp.error.reason": "unexpected-problem",
            },
            id="server-error-uses-title-of-generic-problem",
        ),
        pytest.param(
            _wrapped_sdk_error(
                400,
                _problem(
                    "error:connection-conflicting-destination-stream",
                    "Connection contains conflicting stream(s).",
                ),
            ),
            {
                "airbyte.mcp.error_type": "AirbyteCloudError",
                "airbyte.mcp.error.category": "upstream_error",
                "airbyte.mcp.error.fault": "upstream",
                "airbyte.mcp.error.cause_types": '["SDKError"]',
                "airbyte.mcp.upstream.status_code": "400",
                "airbyte.mcp.error.reason": "error:connection-conflicting-destination-stream",
            },
            id="specific-problem-type",
        ),
        pytest.param(
            _wrapped_sdk_error(
                409,
                _problem(f"{_GENERIC_PROBLEM_TYPE}#409-actor-not-ready", "SENTINEL"),
            ),
            {
                "airbyte.mcp.error_type": "AirbyteConnectorNotReadyError",
                "airbyte.mcp.error.category": "user_error",
                "airbyte.mcp.error.fault": "caller",
                "airbyte.mcp.error.cause_types": '["SDKError"]',
                "airbyte.mcp.upstream.status_code": "409",
                "airbyte.mcp.error.reason": "409-actor-not-ready",
            },
            id="problem-type-fragment",
        ),
        pytest.param(
            _wrapped_sdk_error(404, "SENTINEL not json"),
            {
                "airbyte.mcp.error_type": "AirbyteMissingResourceError",
                "airbyte.mcp.error.category": "user_error",
                "airbyte.mcp.error.fault": "caller",
                "airbyte.mcp.error.cause_types": '["SDKError"]',
                "airbyte.mcp.upstream.status_code": "404",
            },
            id="non-json-body-has-no-problem-type",
        ),
        pytest.param(
            _wrapped_sdk_error(500, json.dumps(["SENTINEL"])),
            {
                "airbyte.mcp.error_type": "AirbyteCloudError",
                "airbyte.mcp.error.category": "upstream_error",
                "airbyte.mcp.error.fault": "upstream",
                "airbyte.mcp.error.cause_types": '["SDKError"]',
                "airbyte.mcp.upstream.status_code": "500",
            },
            id="non-object-body-has-no-problem-type",
        ),
        pytest.param(
            _wrapped_sdk_error(
                500, _problem("SENTINEL Free Text", "SENTINEL Free Text")
            ),
            {
                "airbyte.mcp.error_type": "AirbyteCloudError",
                "airbyte.mcp.error.category": "upstream_error",
                "airbyte.mcp.error.fault": "upstream",
                "airbyte.mcp.error.cause_types": '["SDKError"]',
                "airbyte.mcp.upstream.status_code": "500",
            },
            id="free-text-problem-is-not-exported",
        ),
        pytest.param(
            _wrapped_sdk_error(
                500,
                json.dumps({"type": "too-big", "detail": "SENTINEL" * 10000}),
            ),
            {
                "airbyte.mcp.error_type": "AirbyteCloudError",
                "airbyte.mcp.error.category": "upstream_error",
                "airbyte.mcp.error.fault": "upstream",
                "airbyte.mcp.error.cause_types": '["SDKError"]',
                "airbyte.mcp.upstream.status_code": "500",
            },
            id="oversized-body-is-not-parsed",
        ),
        pytest.param(
            AirbyteCloudApiError(
                message="SENTINEL message",
                status_code=403,
                context={"response_text": _problem(_GENERIC_PROBLEM_TYPE, "forbidden")},
            ),
            {
                "airbyte.mcp.error_type": "AirbyteCloudApiError",
                "airbyte.mcp.error.category": "auth",
                "airbyte.mcp.error.fault": "caller",
                "airbyte.mcp.upstream.status_code": "403",
                "airbyte.mcp.error.reason": "forbidden",
            },
            id="config-api-error-response-text",
        ),
        pytest.param(
            AirbyteLocalDemoModeError(message="SENTINEL message"),
            {
                "airbyte.mcp.error_type": "AirbyteLocalDemoModeError",
                "airbyte.mcp.error.category": "user_error",
                "airbyte.mcp.error.fault": "caller",
            },
            id="user-facing-error",
        ),
        pytest.param(
            AirbyteConnectionSyncError(
                connection_id="SENTINEL", job_id=1, job_status="failed"
            ),
            {
                "airbyte.mcp.error_type": "AirbyteConnectionSyncError",
                "airbyte.mcp.error.category": "upstream_error",
                "airbyte.mcp.error.fault": "upstream",
            },
            id="failed-sync-job",
        ),
        pytest.param(
            AirbyteConnectionSyncTimeoutError(
                connection_id="SENTINEL", job_id=1, job_status="running", timeout=5
            ),
            {
                "airbyte.mcp.error_type": "AirbyteConnectionSyncTimeoutError",
                "airbyte.mcp.error.category": "upstream_timeout",
                "airbyte.mcp.error.fault": "upstream",
            },
            id="timed-out-sync-job",
        ),
        pytest.param(
            ValueError("SENTINEL message"),
            {
                "airbyte.mcp.error_type": "ValueError",
                "airbyte.mcp.error.category": "unclassified",
                "airbyte.mcp.error.fault": "unknown",
            },
            id="unexpected-error",
        ),
    ],
)
def test_exception_attributes_keep_problem_text_only_in_message(
    error: BaseException, expected: dict[str, str]
) -> None:
    attrs = _datadog._exception_attributes(error)
    expected_attrs = {
        "airbyte.mcp.outcome": "exception",
        "error.type": expected["airbyte.mcp.error_type"],
        **expected,
    }
    if message := _error_handling.tool_error_trace_message(error):
        expected_attrs["error.message"] = message

    assert attrs == expected_attrs
    assert "SENTINEL" not in json.dumps({
        key: value for key, value in attrs.items() if key != "error.message"
    })


def test_exception_attributes_export_frames_without_error_text() -> None:
    def raise_chained() -> None:
        try:
            raise ValueError("SENTINEL-MSG inner private response")
        except ValueError as cause:
            raise RuntimeError("SENTINEL-MSG outer private response") from cause

    with pytest.raises(RuntimeError) as raised:
        raise_chained()

    attrs = _datadog._exception_attributes(raised.value)
    stack = attrs["error.stack"]
    lines = stack.splitlines()

    assert lines[0] == "RuntimeError"
    assert "caused by ValueError" in lines
    assert any(line.startswith(f"  {__name__}:") for line in lines)
    assert "SENTINEL" not in stack
    assert "inner private response" not in stack
    assert "outer private response" not in stack


def test_fastmcp_rejections_are_classified_like_the_otel_backend() -> None:
    # FastMCP chains its own `ValidationError` from pydantic's; only a
    # `ToolError` wrapper is removed, so the FastMCP class is what is classified.
    invalid = ValidationError("SENTINEL")
    invalid.__cause__ = ValueError("SENTINEL")
    attrs = _datadog._exception_attributes(invalid)
    assert (attrs["airbyte.mcp.outcome"], attrs["airbyte.mcp.error.category"]) == (
        "exception",
        "invalid_arguments",
    )

    not_found = NotFoundError("SENTINEL")
    assert _datadog.unwrap_tool_error(not_found) is not_found
    attrs = _datadog._exception_attributes(not_found)
    assert attrs == {
        "airbyte.mcp.outcome": "unknown_tool",
        "airbyte.mcp.error_type": "NotFoundError",
        "error.type": "NotFoundError",
        "airbyte.mcp.error.category": "unknown_tool",
        "airbyte.mcp.error.fault": "caller",
        "error.message": "The requested tool doesn't exist on this server.",
    }


def test_returned_tool_error_is_classified_as_tool_error() -> None:
    assert _datadog._error_classification(None) == {
        "airbyte.mcp.error.category": "tool_error",
        "airbyte.mcp.error.fault": "unknown",
    }


@pytest.mark.parametrize(
    ("method", "params", "result"),
    [
        (
            "initialize",
            {
                "protocolVersion": "2025-11-25",
                "capabilities": {},
                "clientInfo": {"name": "agent", "version": "1"},
            },
            {
                "protocolVersion": "2025-11-25",
                "capabilities": {},
                "serverInfo": {"name": "airbyte", "version": "1"},
            },
        ),
        ("tools/list", {}, {"tools": []}),
    ],
)
def test_non_tool_requests_create_apm_spans_without_llmobs(
    monkeypatch: pytest.MonkeyPatch,
    method: str,
    params: dict[str, object],
    result: dict[str, object],
) -> None:
    from ddtrace import tracer
    from ddtrace.llmobs import LLMObs

    class Span:
        def __init__(self) -> None:
            self.tags: dict[str, str] = {}
            self.metrics: dict[str, int] = {}
            self.error = 0

        def set_tag(self, key: str, value: str) -> None:
            self.tags[key] = value

        def set_tags(self, tags: dict[str, str]) -> None:
            self.tags.update(tags)

        def get_tag(self, key: str) -> str | None:
            return self.tags.get(key)

        def set_metric(self, key: str, value: int) -> None:
            self.metrics[key] = value

        def get_metric(self, key: str) -> int | None:
            return self.metrics.get(key)

        def __exit__(self, *_args: object) -> None:
            return None

    span = Span()
    trace_calls: list[tuple[str, str]] = []
    annotate_calls: list[object] = []
    monkeypatch.setattr(LLMObs, "_instance", None)
    monkeypatch.setattr(
        LLMObs, "annotate", lambda *args, **kwargs: annotate_calls.append(args)
    )

    def trace(name: str, *, resource: str) -> Span:
        trace_calls.append((name, resource))
        span.name = name
        span.resource = resource
        return span

    monkeypatch.setattr(tracer, "trace", trace)

    async def call_next(_ctx: object) -> dict[str, object]:
        return result

    returned = asyncio.run(
        _datadog._DatadogRequestMiddleware(app=FastMCP("datadog-test"))(
            SimpleNamespace(method=method, params=params), call_next
        )
    )

    assert returned == result
    assert trace_calls == [(f"mcp.{method}", "server_request")]
    assert span.name == f"mcp.{method}"
    assert span.resource == "server_request"
    assert span.tags["airbyte.mcp.outcome"] == "success"
    assert span.tags["mcp_method"] == method
    assert annotate_calls == []


@pytest.mark.parametrize(
    ("tags", "expected"),
    [
        pytest.param(
            {
                "airbyte.mcp.error.category": "upstream_error",
                "airbyte.mcp.upstream.status_code": 500,
                "airbyte.mcp.error.reason": "unexpected-problem",
            },
            "tool resulted in an error (upstream_error, HTTP 500, unexpected-problem)",
            id="full",
        ),
        pytest.param(
            {"airbyte.mcp.error.category": "user_error"},
            "tool resulted in an error (user_error)",
            id="category-only",
        ),
        pytest.param({}, "tool resulted in an error", id="unclassified"),
    ],
)
def test_tool_error_message_uses_classification_tags(
    tags: dict[str, str | int], expected: str
) -> None:
    # The status is a metric on the span; every other detail is a tag.
    span = cast(Any, SimpleNamespace(get_tag=tags.get, get_metric=tags.get))

    assert _datadog._tool_error_message(span) == expected


@pytest.mark.parametrize("conflict", ["otel_requests", "native_mcp"])
def test_native_startup_rejects_duplicate_instrumentation(monkeypatch, conflict):
    import mcp

    monkeypatch.setattr(
        _datadog,
        "RequestsInstrumentor",
        lambda: SimpleNamespace(
            is_instrumented_by_opentelemetry=conflict == "otel_requests"
        ),
    )
    monkeypatch.setattr(mcp, "__datadog_patch", conflict == "native_mcp", raising=False)
    with pytest.raises(RuntimeError, match="OTel requests|automatic MCP"):
        _datadog.install(FastMCP("duplicate-test"))


@pytest.mark.parametrize("capture_intent", [False, True], ids=["default-off", "opt-in"])
def test_native_datadog_http_contract_in_fresh_process(capture_intent: bool) -> None:
    # ddtrace and OTel own process-global state. Keep this real integration test
    # independent from the suite's OTel provider and prohibit external exporters.
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(("DD_", "OTEL_", "AIRBYTE_MCP_"))
        and key
        not in {
            "AIRBYTE_CLOUD_MCP_LOCAL_DEMO_MODE",
            "AIRBYTE_CLOUD_MCP_SAFE_MODE",
        }
    }
    env.update(
        DO_NOT_TRACK="1",
        AIRBYTE_CLOUD_MCP_LOCAL_DEMO_MODE="1",
        DD_TRACE_HTTPX_ENABLED="false",
        DD_TRACE_MCP_ENABLED="false",
        DD_TRACE_REQUESTS_ENABLED="true",
        DD_TRACE_URLLIB3_ENABLED="true",
        DD_TRACE_STARTUP_LOGS="false",
        DD_INSTRUMENTATION_TELEMETRY_ENABLED="false",
        DD_REMOTE_CONFIGURATION_ENABLED="false",
        DD_SERVICE="native-mcp-test",
    )
    if capture_intent:
        env["AIRBYTE_MCP_INTENT_CAPTURE"] = "1"
    completed = subprocess.run(
        [sys.executable, str(Path(__file__).resolve())],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert completed.returncode == 0, completed.stdout + completed.stderr


async def _native_distributed_context_contract(app):
    import asyncio
    from unittest.mock import patch

    import httpx
    from ddtrace import tracer
    from ddtrace.llmobs import LLMObs

    headers = {
        "x-datadog-trace-id": "123456",
        "x-datadog-parent-id": "654321",
        "x-datadog-sampling-priority": "1",
    }
    llm_provider = LLMObs._instance._llmobs_context_provider
    # Use SDK-produced headers as well as a plain APM carrier: LLM and APM
    # have separate parent/trace IDs, and both must survive propagation.
    with LLMObs.task(name="remote-agent") as remote:
        llm_headers = LLMObs.inject_distributed_headers({})
        remote_ids = LLMObs.export_span(remote)
    llm_provider.activate(None)
    # A broken telemetry provider must neither abort the tool nor replace its
    # result while unwinding the span. Do not activate remote context if its
    # previous LLM context could not be saved.
    for failing_method in ("active", "activate"):
        with tracer.trace("provider-failure-parent") as parent:

            async def unaffected_call(_ctx):
                return {"content": []}

            with patch.object(
                llm_provider,
                failing_method,
                side_effect=RuntimeError("provider failure"),
            ):
                result = await _datadog._DatadogRequestMiddleware(app=app)(
                    SimpleNamespace(
                        method="tools/call",
                        params={
                            "name": "synthetic",
                            "_meta": {"_dd_trace_context": headers},
                        },
                    ),
                    unaffected_call,
                )
            assert result == {"content": []}
            assert tracer.current_span() is parent
            llm_provider.activate(None)
    for incoming, environ, inherited in [
        ({"_dd_trace_context": headers}, {}, True),
        ({"_dd_trace_context": llm_headers}, {}, True),
        (
            {"_dd_trace_context": headers},
            {"DD_MCP_DISTRIBUTED_TRACING": "false"},
            False,
        ),
        ({"_dd_trace_context": headers}, {"DD_MCP_DISTRIBUTED_TRACING": "0"}, False),
        ({}, {}, False),
        (None, {}, False),
        ({"_dd_trace_context": "invalid"}, {}, False),
        ({"_dd_trace_context": {"x-datadog-trace-id": []}}, {}, False),
        ({"_dd_trace_context": {"x-datadog-trace-id": "bad"}}, {}, False),
    ]:
        for outcome in ("success", "exception", "cancel"):
            with LLMObs.task(name="local-agent") as local:
                with tracer.trace("http-parent") as http_parent:
                    before_llm = llm_provider.active()
                    seen = []

                    async def call_next(_ctx):
                        seen.append(tracer.current_span())
                        if outcome == "exception":
                            raise ValueError("synthetic failure")
                        if outcome == "cancel":
                            raise asyncio.CancelledError()
                        return {"content": [], "isError": False}

                    ctx = SimpleNamespace(
                        method="tools/call",
                        params={
                            "name": "synthetic",
                            "arguments": {},
                            "_meta": incoming,
                        },
                    )
                    middleware = _datadog._DatadogRequestMiddleware(
                        app=app, environ=environ
                    )
                    if outcome == "success":
                        assert await middleware(ctx, call_next) == {
                            "content": [],
                            "isError": False,
                        }
                    else:
                        error = (
                            ValueError
                            if outcome == "exception"
                            else asyncio.CancelledError
                        )
                        with pytest.raises(error):
                            await middleware(ctx, call_next)
                    assert tracer.current_span() is http_parent
                    assert llm_provider.active() is before_llm is local
                    span = seen[0]
                    if inherited:
                        carrier = incoming["_dd_trace_context"]
                        assert span.trace_id == (
                            remote.trace_id if carrier is llm_headers else 123456
                        )
                        assert span.parent_id == (
                            remote.span_id if carrier is llm_headers else 654321
                        )
                    else:
                        assert span.trace_id == http_parent.trace_id
                        assert span.parent_id == http_parent.span_id
                    event = span._get_ctx_item("_llmobs.cached_event")
                    assert "_dd_trace_context" not in json.dumps(event)
                    assert "x-datadog-" not in json.dumps(event)
                    if inherited and incoming["_dd_trace_context"] is llm_headers:
                        assert event["parent_id"] == remote_ids["span_id"]
                        assert event["trace_id"] == remote_ids["trace_id"]

    # HTTP may have joined the APM trace without activating the separate LLM
    # context. Keep that nearer HTTP parent and inherit the remote LLM parent.
    from ddtrace.propagation.http import HTTPPropagator

    for carrier in (headers, llm_headers):
        for outcome in ("success", "exception", "cancel"):
            llm_provider.activate(None)
            with tracer.start_span(
                "http-parent", child_of=HTTPPropagator.extract(carrier), activate=True
            ) as http_parent:
                seen = []

                async def same_trace_call(_ctx):
                    seen.append(tracer.current_span())
                    assert seen[0].parent_id == http_parent.span_id
                    if outcome == "exception":
                        raise ValueError("synthetic failure")
                    if outcome == "cancel":
                        raise asyncio.CancelledError()
                    return {"content": []}

                ctx = SimpleNamespace(
                    method="tools/call",
                    params={
                        "name": "synthetic",
                        "_meta": {"_dd_trace_context": carrier},
                    },
                )
                middleware = _datadog._DatadogRequestMiddleware(app=app)
                if outcome == "success":
                    assert await middleware(ctx, same_trace_call) == {"content": []}
                else:
                    error = (
                        ValueError if outcome == "exception" else asyncio.CancelledError
                    )
                    with pytest.raises(error):
                        await middleware(ctx, same_trace_call)
                assert tracer.current_span() is http_parent
                assert llm_provider.active() is None
                assert seen[0].trace_id == http_parent.trace_id
                if carrier is llm_headers:
                    event = seen[0]._get_ctx_item("_llmobs.cached_event")
                    assert event["parent_id"] == remote_ids["span_id"]
                    assert event["trace_id"] == remote_ids["trace_id"]

    # Exercise the actual MCP/HTTP boundary to verify the wire `_meta` carrier
    # reaches the middleware, rather than testing only a synthetic context.
    raw = app.http_app(path="/mcp", stateless_http=True, json_response=True)
    async with raw.router.lifespan_context(raw):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=raw), base_url="http://testserver"
        ) as client:
            captured = []

            @app.tool()
            def propagated_tool() -> str:
                captured.append(tracer.current_span())
                return "synthetic response"

            response = await client.post(
                "/mcp",
                headers={"accept": "application/json, text/event-stream"},
                json={
                    "jsonrpc": "2.0",
                    "id": 123,
                    "method": "tools/call",
                    "params": {
                        "name": "propagated_tool",
                        "arguments": {},
                        "_meta": {"_dd_trace_context": headers},
                    },
                },
            )
            assert (
                response.status_code == 200 and not response.json()["result"]["isError"]
            )
            assert captured[0].trace_id == 123456
            assert captured[0].parent_id == 654321


def test_hosted_request_without_verified_token_ignores_authorization_header(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(_datadog, "is_hosted_mcp_mode", lambda: True)
    monkeypatch.setattr(
        _datadog,
        "get_http_request",
        lambda: SimpleNamespace(headers={"authorization": "Bearer unverified-token"}),
    )
    monkeypatch.setattr(_datadog, "get_access_token", lambda: None)
    monkeypatch.setenv(USER_ID_HASH_KEY_ENV, ENCODED_HASH_KEY)

    assert (
        _datadog._hosted_request_attributes("tools/call", FastMCP("datadog-test")) == {}
    )


def _native_user_hash_contract(spans: list[Any]) -> None:
    issuer = oauth.DEFAULT_ISSUER
    idp_key = oauth.make_idp_key()
    hash_tag = "airbyte.mcp.user_id_hash"
    workspace_tag = "airbyte.mcp.workspace_id"
    session_tag = "airbyte.mcp.session_id"
    workspace = "abcdef00-1111-2222-3333-444444444444"
    session = "synthetic-list-session"

    with pytest.MonkeyPatch.context() as mp:
        mp.setenv(USER_ID_HASH_KEY_ENV, ENCODED_HASH_KEY)
        mp.delenv(CLOUD_WORKSPACE_ID_ENV_VAR, raising=False)
        fake = oauth.stub_signed_idp(mp, idp_key, issuer)
        proxy = oauth.make_proxy(mp)
        application_issuer = f"{oauth.KEYCLOAK}/_airbyte-application-clients"
        headless_verifier = JWTVerifier(
            issuer=application_issuer,
            jwks_uri=f"{application_issuer}/protocol/openid-connect/certs",
        )
        app = mcp_server(
            "native-user-hash",
            auth=MultiAuth(server=proxy, verifiers=[headless_verifier]),
            telemetry=False,
            server_config_args=[WORKSPACE_ID_CONFIG_ARG],
        )

        @app.tool()
        def hash_probe() -> str:
            return "ok"

        set_hosted_mcp_mode()
        _datadog.install(app)
        raw = app.http_app(path="/mcp", stateless_http=True, json_response=True)
        with TestClient(
            _otel.SessionIdHeaderDigest(raw), base_url=oauth.BASE_URL
        ) as client:
            assert client.portal is not None

            def issue() -> tuple[str, str]:
                code = oauth.browser_code(
                    client, client.portal, proxy, sso_choice="default"
                )
                response = oauth.redeem_code(client, code)
                assert response.status_code == 200, response.text
                token = response.json()["access_token"]
                return token, proxy.jwt_issuer.verify_token(token)["user_id_hash"]

            def request(
                method: str,
                params: dict[str, object],
                token: str,
                *,
                headers: dict[str, str] | None = None,
            ) -> Any:
                start = len(spans)
                response = client.post(
                    "/mcp",
                    headers={
                        "accept": "application/json, text/event-stream",
                        "authorization": f"Bearer {token}",
                        **(headers or {}),
                    },
                    json={
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": method,
                        "params": params,
                    },
                )
                assert response.status_code == 200, response.text
                assert "result" in response.json(), response.text
                [span] = [
                    span for span in spans[start:] if span.name == f"mcp.{method}"
                ]
                assert span.get_tag("airbyte.mcp.outcome") == "success"
                return span

            token, claim = issue()
            initialize = request(
                "initialize",
                {
                    "protocolVersion": "2025-11-25",
                    "capabilities": {},
                    "clientInfo": {"name": "test", "version": "1"},
                },
                token,
            )
            listing = request(
                "tools/list",
                {},
                token,
                headers={
                    MCP_WORKSPACE_ID_HEADER: workspace.upper(),
                    "mcp-session-id": session,
                },
            )
            call = request("tools/call", {"name": "hash_probe", "arguments": {}}, token)
            metadata = call._get_ctx_item("_llmobs.cached_event")["meta"]["metadata"]
            assert metadata["user_id_hash"] == claim
            for span in (initialize, listing, call):
                assert span.get_tag(hash_tag) == claim
                exported = json.dumps((
                    span.get_tags(),
                    span._get_ctx_item("_llmobs.cached_event"),
                ))
                for private in (
                    "upstream-user",
                    "user@example.test",
                    oauth.OWNER_ID,
                    token,
                    fake.access_token,
                    session,
                ):
                    assert private not in exported
            assert initialize._get_ctx_item("_llmobs.cached_event") is None
            assert listing._get_ctx_item("_llmobs.cached_event") is None
            assert listing.get_tag(workspace_tag) == workspace
            assert (
                listing.get_tag(session_tag)
                == hashlib.sha256(session.encode()).hexdigest()
            )
            unscoped = request("tools/list", {}, token)
            assert unscoped.get_tag(workspace_tag) is None
            assert unscoped.get_tag(session_tag) is None
            malformed = request(
                "tools/list", {}, token, headers={MCP_WORKSPACE_ID_HEADER: "invalid"}
            )
            assert malformed.get_tag(workspace_tag) is None
            mp.setenv(CLOUD_WORKSPACE_ID_ENV_VAR, workspace)
            assert request("tools/list", {}, token).get_tag(workspace_tag) == workspace

            fake.access_token = oauth.signed_idp_token(
                idp_key,
                issuer,
                subject="different-user",
                extra_claims={"user_id_hash": claim},
            )
            other_token, other_claim = issue()
            assert other_claim != claim
            assert (
                request("tools/list", {}, other_token).get_tag(hash_tag) == other_claim
            )
            owner_hash = (
                "v1:58e7008dc86da549f214a5051a7632898205e0a3f3a45c233350710d0851d88d"
            )
            assert claim == owner_hash
            for app_claim in (owner_hash, None, "v1:invalid"):
                headless_token = oauth.signed_idp_token(
                    idp_key,
                    application_issuer,
                    subject="service-account",
                    extra_claims={
                        "user_id": "owner-login-subject",
                        **(
                            {"user_id_hash": app_claim} if app_claim is not None else {}
                        ),
                    },
                )
                assert request("tools/list", {}, headless_token).get_tag(hash_tag) == (
                    owner_hash if app_claim == owner_hash else None
                )
            start = len(spans)
            rejected = client.post(
                "/mcp",
                headers={
                    "accept": "application/json, text/event-stream",
                    "authorization": "Bearer unverified-token",
                },
                json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"},
            )
            assert rejected.status_code == 401
            assert all(span.get_tag(hash_tag) is None for span in spans[start:])
            for invalid_key in (None, "invalid-key"):
                if invalid_key is None:
                    mp.delenv(USER_ID_HASH_KEY_ENV)
                else:
                    mp.setenv(USER_ID_HASH_KEY_ENV, invalid_key)
                existing_grant = request(
                    "tools/call", {"name": "hash_probe", "arguments": {}}, token
                )
                assert existing_grant.get_tag(hash_tag) == owner_hash
                assert (
                    existing_grant._get_ctx_item("_llmobs.cached_event")["meta"][
                        "metadata"
                    ]["user_id_hash"]
                    == owner_hash
                )


def _native_http_contract():
    import asyncio
    import hashlib
    import logging
    import socket
    import threading
    from http.server import BaseHTTPRequestHandler, HTTPServer
    from unittest.mock import patch

    import ddtrace.auto  # noqa: F401  # Install native HTTP instrumentation for the contract.
    from ddtrace import tracer
    from ddtrace._trace.processor import TraceProcessor
    from ddtrace.llmobs import LLMObs
    import httpx
    import requests
    from fastmcp.tools import ToolResult
    from opentelemetry import trace
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import SimpleSpanProcessor
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import (
        InMemorySpanExporter,
    )
    from airbyte.mcp import _otel, _scope, _telemetry
    from airbyte.mcp import _tool_utils
    from airbyte.mcp._error_handling import (
        AgentErrorTextMiddleware,
        MCP_TOOL_USER_FACING_ERRORS,
        format_user_facing_error,
    )
    from fastmcp_extensions import (
        ToolCallTelemetryMiddleware,
        UserFacingErrorMiddleware,
    )
    from unittest.mock import AsyncMock

    # Assert every socket is loopback; writers are captured and never started.
    connect = socket.socket.connect

    def loopback(sock, address):
        if isinstance(address, tuple):
            assert address[0] in {"127.0.0.1", "::1"}, address
        return connect(sock, address)

    socket.socket.connect = loopback
    spans = []

    class Capture(TraceProcessor):
        def process_trace(self, finished):
            spans.extend(finished)
            return None

    LLMObs._start_service = lambda self: None
    LLMObs._stop_service = lambda self: None
    LLMObs.enable(
        agent_service="native-mcp-test",
        integrations_enabled=False,
        agentless_enabled=False,
    )
    tracer.configure(trace_processors=[Capture()])
    logging.disable(logging.CRITICAL)
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    trace.set_tracer_provider(provider)

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"visible synthetic result")

        def log_message(self, *_):
            pass

    upstream = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=upstream.serve_forever, daemon=True).start()
    app = FastMCP("native-mcp-contract")
    app.add_middleware(AgentErrorTextMiddleware())
    app.add_middleware(
        UserFacingErrorMiddleware(
            MCP_TOOL_USER_FACING_ERRORS,
            formatter=format_user_facing_error,
        )
    )
    records = []
    exception_texts = {}
    original_exception_attributes = _datadog._exception_attributes

    def capture_exception_text(error):
        cause = _datadog.unwrap_tool_error(error)
        if isinstance(
            cause, (AirbyteLocalDemoModeError, ValidationError, NotFoundError)
        ):
            exception_texts.setdefault(type(cause).__name__, str(cause))
        return original_exception_attributes(error)

    app.add_middleware(_scope.CallScopeMiddleware())
    telemetry = ToolCallTelemetryMiddleware(
        extra_properties=_scope.call_scope_properties
    )
    telemetry._sinks.emit = records.append
    app.add_middleware(telemetry)
    correlations = []
    entities = []
    calls = []
    private_arguments = {
        "name_contains": "private-name-canary",
        "stream_name": "private-stream-canary",
        "connection_id": "private-id-canary",
        "manifest_yaml": "private-manifest-canary",
        "nested": {"values": ["private-nested-canary"]},
    }
    private_payload = json.dumps(private_arguments, sort_keys=True)

    @app.tool(name="execute_external_api_query")
    def execute(
        mode: str = "ok",
        action: str = "list",
        config: dict | None = None,
        entity_type: str = "",
        name_contains: str = "",
        stream_name: str = "",
        connection_id: str = "",
        manifest_yaml: str = "",
        nested: dict | None = None,
    ) -> ToolResult:
        if name_contains:
            assert {
                "name_contains": name_contains,
                "stream_name": stream_name,
                "connection_id": connection_id,
                "manifest_yaml": manifest_yaml,
                "nested": nested,
            } == private_arguments
        _scope.record_default_workspace("11111111-1111-1111-1111-111111111111")
        calls.append(mode)
        entities.append(entity_type)
        active = tracer.current_span()
        correlations.append((active.span_id, tracer.get_log_correlation_context()))
        requests.get(
            f"http://127.0.0.1:{upstream.server_port}/synthetic", timeout=3
        ).raise_for_status()
        if mode == "raise":
            raise ValueError(private_payload)
        return ToolResult(content=private_payload, is_error=mode == "error")

    @app.tool()
    def run_local_sql_query() -> str:
        return "private synthetic result"

    @app.tool()
    def local_demo_mode_blocker(guid: str) -> str:
        _tool_utils.check_guid_created_in_session(guid)
        return "unreachable"

    @app.tool()
    def strict_integer(value: int) -> str:
        return str(value)

    @app.tool()
    def fail_tool() -> str:
        response = SimpleNamespace(status_code=500)
        raise RuntimeError(private_payload) from requests.HTTPError(
            private_payload, response=response
        )

    @app.tool()
    def raised_cloud_sdk_error() -> str:
        request_url = (
            "https://api.airbyte.com/v1/connections/"
            "123e4567-e89b-42d3-a456-426614174000?x=1"
        )
        response = requests.Response()
        response.status_code = 403
        response.url = request_url
        response.request = requests.Request("GET", request_url).prepare()
        raise SDKError(
            "private response text",
            403,
            json.dumps({
                "type": "https://h/errors#forbidden",
                "detail": "Denied Bearer FAKE_SECRET",
            }),
            response,
        )

    @app.tool()
    async def handle_error() -> str:
        from fastmcp.exceptions import ToolError

        try:
            await app.call_tool("execute_external_api_query", {"mode": "raise"})
        except ToolError:
            return "handled"
        raise AssertionError("Expected inner tool failure")

    capture_intent = os.environ.get("AIRBYTE_MCP_INTENT_CAPTURE") == "1"
    environ = {"DD_LLMOBS_ENABLED": "true"}
    if capture_intent:
        environ["AIRBYTE_MCP_INTENT_CAPTURE"] = "1"
    _otel.install(app, environ=environ)
    assert isinstance(
        trace.get_tracer_provider(), TracerProvider
    )  # Existing provider is untouched.
    responses = []
    # Client attribution comes from the same resolver analytics uses. Native
    # tracing must apply its label bounds without modifying analytics values.
    client_properties = {
        "mcp_client_name": " Custom Agent ",
        "mcp_client_version": "v" * 300,
        "auth_method": "client_credentials",
        "mcp_protocol_version": "2025-11-25",
        "session_id": hashlib.sha256(b"synthetic-session").hexdigest(),
    }
    original_properties = dict(client_properties)

    async def run():
        raw = app.http_app(path="/mcp", stateless_http=True, json_response=True)
        async with raw.router.lifespan_context(raw):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=_otel.SessionIdHeaderDigest(raw)),
                base_url="http://testserver",
            ) as client:
                sequence = [
                    (
                        "initialize",
                        {
                            "protocolVersion": "2025-11-25",
                            "capabilities": {},
                            "clientInfo": {"name": "custom-agent", "version": "1.2"},
                        },
                    ),
                    ("tools/list", {}),
                    ("tools/call", {"name": "raised_cloud_sdk_error", "arguments": {}}),
                    *[
                        (
                            "tools/call",
                            {
                                "name": "execute_external_api_query",
                                "arguments": {
                                    **private_arguments,
                                    "mode": mode,
                                    "entity_type": "Custom Entities/東京" * 12,
                                    "action": "list",
                                    "config": {"secret": "private argument"},
                                    **(
                                        {
                                            "telemetry": {
                                                "intent": "Keep Mixed Case Intent"
                                            }
                                        }
                                        if mode == "error"
                                        else {"intent": "Keep Mixed Case Intent"}
                                    ),
                                },
                            },
                        )
                        for mode in ("ok", "error", "raise")
                    ],
                    ("tools/call", {"name": "run_local_sql_query", "arguments": {}}),
                    ("tools/call", {"name": "unknown_tool", "arguments": {}}),
                    (
                        "tools/call",
                        {
                            "name": "local_demo_mode_blocker",
                            "arguments": {"guid": "abc-secret-id-123"},
                        },
                    ),
                    (
                        "tools/call",
                        {
                            "name": "strict_integer",
                            "arguments": {"value": "private-invalid-type"},
                        },
                    ),
                ]
                for index, (method, params) in enumerate(sequence):
                    response = await client.post(
                        "/mcp",
                        headers={
                            "accept": "application/json, text/event-stream",
                            "mcp-session-id": "synthetic-session",
                        },
                        json={
                            "jsonrpc": "2.0",
                            "id": index + 1,
                            "method": method,
                            "params": params,
                        },
                    )
                    assert response.status_code == 200
                    responses.append((method, params, response.json()))
                instructions = responses[0][2]["result"].get("instructions") or ""
                if capture_intent:
                    assert "optional `intent`" in instructions
                    assert "Always write `intent` in English" in instructions
                    assert "one English sentence" in instructions
                    assert "regardless of the conversation's language" in instructions
                    assert (
                        "Continue responding to the user in their preferred language"
                        in instructions
                    )
                    assert (
                        "Omit argument values, personal information, and secrets"
                        in instructions
                    )
                else:
                    assert "optional `intent`" not in instructions
                for tool in responses[1][2]["result"]["tools"]:
                    schema = tool["inputSchema"]
                    if not capture_intent:
                        assert "intent" not in schema.get("properties", {})
                        continue
                    description = schema["properties"]["intent"]["description"]
                    assert "Always write `intent` in English" in description
                    assert "one English sentence" in description
                    assert "regardless of the conversation's language" in description
                    assert (
                        "Continue responding to the user in their preferred language"
                        in description
                    )
                    assert (
                        "Omit argument values, personal information, and secrets"
                        in description
                    )
                    assert "intent" not in schema.get("required", [])
                lifecycle_spans = [
                    span
                    for span in spans
                    if span.name in {"mcp.initialize", "mcp.tools/list"}
                ]
                assert {span.name for span in lifecycle_spans} == {
                    "mcp.initialize",
                    "mcp.tools/list",
                }
                for lifecycle_span in lifecycle_spans:
                    assert lifecycle_span.resource == "server_request"
                    assert lifecycle_span.span_type != "llm"
                    assert lifecycle_span.get_tag("airbyte.mcp.outcome") == "success"
                    assert lifecycle_span.get_tag("airbyte.mcp.user_id_hash") is None
                    assert lifecycle_span._get_ctx_item("_llmobs.cached_event") is None
                initialize_span = next(
                    span for span in lifecycle_spans if span.name == "mcp.initialize"
                )
                assert initialize_span.get_tag("client_name") == "custom-agent"
                assert initialize_span.get_tag("client_version") == "custom-agent_1.2"
                assert (
                    initialize_span.get_tag("airbyte.mcp.mcp_protocol_version")
                    == "2025-11-25"
                )
                assert (
                    initialize_span.get_tag("mcp_session_id")
                    == (client_properties["session_id"])
                )
                assert responses[2][2]["result"]["isError"]
                cloud_span = next(
                    span
                    for span in reversed(spans)
                    if span.get_tag("airbyte.mcp.upstream.route")
                    == "/v1/connections/{id}"
                )
                cloud_metadata = cloud_span._get_ctx_item("_llmobs.cached_event")[
                    "meta"
                ]["metadata"]
                cloud_uuid = "123e4567-e89b-42d3-a456-426614174000"
                assert (
                    cloud_span.get_tag("error.message") == "Denied Bearer FAKE_SECRET"
                )
                assert cloud_span.get_tag("airbyte.mcp.upstream.method") == "GET"
                assert cloud_span.get_tag("airbyte.mcp.upstream.route") == (
                    "/v1/connections/{id}"
                )
                assert "private response text" not in json.dumps(cloud_span.get_tags())
                assert "private response text" not in json.dumps(cloud_metadata)
                assert cloud_uuid not in json.dumps(cloud_span.get_tags())
                assert "x=1" not in json.dumps(cloud_span.get_tags())
                assert cloud_uuid not in json.dumps(cloud_metadata)
                assert "x=1" not in json.dumps(cloud_metadata)
                assert "error.message" not in cloud_metadata
                returned_error_span = next(
                    span
                    for span in reversed(spans)
                    if span.get_tag("airbyte.mcp.outcome") == "tool_error"
                    and span.get_tag("error.type") == "ToolError"
                )
                assert returned_error_span.get_tag("error.message").startswith(
                    "tool resulted in an error ("
                )
                value_error_span = next(
                    span for span in spans if span.get_tag("error.type") == "ValueError"
                )
                unknown_tool_span = next(
                    span
                    for span in spans
                    if span.get_tag("error.type") == "NotFoundError"
                )
                assert value_error_span.get_tag("error.message") == (
                    "tool resulted in an error (unclassified)"
                )
                assert (
                    unknown_tool_span.get_tag("error.message")
                    == "The requested tool doesn't exist on this server."
                )
                local_demo_span = next(
                    span
                    for span in spans
                    if span.get_tag("error.type") == "AirbyteLocalDemoModeError"
                )
                validation_span = next(
                    span
                    for span in spans
                    if span.get_tag("error.type") == "ValidationError"
                )
                assert (
                    local_demo_span.get_tag("error.message")
                    == "A change was blocked by MCP local demo mode."
                )
                assert (
                    validation_span.get_tag("error.message")
                    == "The tool arguments failed validation."
                )
                for span, exception_name in (
                    (local_demo_span, "AirbyteLocalDemoModeError"),
                    (validation_span, "ValidationError"),
                    (unknown_tool_span, "NotFoundError"),
                ):
                    exception_text = exception_texts[exception_name]
                    assert all(
                        exception_text not in str(value)
                        for value in span.get_tags().values()
                    )
                for span, private_text in (
                    (local_demo_span, "abc-secret-id-123"),
                    (validation_span, "private-invalid-type"),
                ):
                    assert private_text not in json.dumps(span.get_tags())
                local_demo_text = responses[8][2]["result"]["content"][0]["text"]
                assert local_demo_text == (
                    "Cannot modify 'abc-secret-id-123': local demo mode only allows "
                    "changes to resources created in this session."
                )
                assert "abc-secret-id-123" in local_demo_text
                assert str(ValueError(private_payload)) not in json.dumps(
                    value_error_span.get_tags()
                )
                assert (
                    "private-invalid-type"
                    not in responses[9][2]["result"]["content"][0]["text"]
                )
                # Telemetry failures must not abort dispatch or replace its result.
                for target in ("tool", "annotate"):
                    before = len(calls)
                    with patch.object(
                        LLMObs,
                        target,
                        side_effect=RuntimeError("instrumentation failure"),
                    ):
                        response = await client.post(
                            "/mcp",
                            headers={"accept": "application/json, text/event-stream"},
                            json={
                                "jsonrpc": "2.0",
                                "id": 20,
                                "method": "tools/call",
                                "params": {
                                    "name": "execute_external_api_query",
                                    "arguments": {"mode": "ok"},
                                },
                            },
                        )
                    assert (
                        response.status_code == 200
                        and not response.json()["result"]["isError"]
                    )
                    assert len(calls) == before + 1

                before = len([span for span in spans if span.span_type == "llm"])
                response = await client.post(
                    "/mcp",
                    headers={"accept": "application/json, text/event-stream"},
                    json={
                        "jsonrpc": "2.0",
                        "id": 40,
                        "method": "tools/call",
                        "params": {"name": "handle_error", "arguments": {}},
                    },
                )
                assert not response.json()["result"]["isError"]
                native_after = [span for span in spans if span.span_type == "llm"]
                assert len(native_after) == before + 1
                handled = native_after[-1]
                assert not handled.error
                assert handled.get_tag("airbyte.mcp.error_type") is None
                assert (
                    handled._get_ctx_item("_llmobs.cached_event")["name"]
                    == "handle_error"
                )
                nested_record, outer_record = records[-2:]
                assert nested_record.name == "execute_external_api_query"
                assert (
                    nested_record.extra["workspace_id"]
                    == "11111111-1111-1111-1111-111111111111"
                )
                assert (
                    nested_record.extra["organization_id"]
                    == "44444444-4444-4444-4444-444444444444"
                )
                assert outer_record.name == "handle_error"
                assert outer_record.extra["workspace_id"] is None
                metadata = handled._get_ctx_item("_llmobs.cached_event")["meta"][
                    "metadata"
                ]
                assert "workspace_id" not in metadata
                assert (
                    metadata["organization_id"]
                    == "33333333-3333-3333-3333-333333333333"
                )
                assert metadata["outcome"] == "success"

                # On a real span the upstream status is a numeric metric, which
                # the error message still finds, and the cause types are JSON.
                response = await client.post(
                    "/mcp",
                    headers={"accept": "application/json, text/event-stream"},
                    json={
                        "jsonrpc": "2.0",
                        "id": 41,
                        "method": "tools/call",
                        "params": {"name": "fail_tool", "arguments": {}},
                    },
                )
                assert response.json()["result"]["isError"]
                failed = [span for span in spans if span.span_type == "llm"][-1]
                assert failed.get_metric("airbyte.mcp.upstream.status_code") == 500
                assert failed.get_tag("airbyte.mcp.upstream.status_code") is None
                assert (
                    failed.get_tag("airbyte.mcp.error.cause_types") == '["HTTPError"]'
                )
                assert failed.get_tag("error.message") == (
                    "tool resulted in an error (upstream_error, HTTP 500)"
                )

        # An exception escaping the protocol boundary must retain its class/status
        # without exporting a payload-containing message or traceback.
        async def fail(_ctx):
            raise ValueError(private_payload)

        with pytest.raises(ValueError, match="private-name-canary"):
            await _datadog._DatadogRequestMiddleware(app=app)(
                SimpleNamespace(
                    method="tools/call",
                    params={
                        "name": "escaped_error",
                        "arguments": {
                            **private_arguments,
                            "workspace_id": "12345678-1234-1234-1234-123456789abc",
                            "organization_id": "87654321-4321-4321-4321-abcdef123456",
                        },
                    },
                ),
                fail,
            )
        escaped = next(span for span in reversed(spans) if span.span_type == "llm")
        assert escaped.error and escaped.get_tag("error.type") == "ValueError"
        assert escaped.get_tag("error.message") == (
            "tool resulted in an error (unclassified)"
        )
        escaped_stack = escaped.get_tag("error.stack")
        assert escaped_stack and escaped_stack.startswith("ValueError\n")
        assert private_payload not in escaped_stack
        escaped_metadata = escaped._get_ctx_item("_llmobs.cached_event")["meta"][
            "metadata"
        ]
        assert "error.stack" not in escaped_metadata
        assert escaped_metadata["outcome"] == "exception"
        assert escaped_metadata["error_type"] == "ValueError"
        assert escaped_metadata["error.category"] == "unclassified"
        assert escaped_metadata["auth_method"] == "client_credentials"
        assert escaped_metadata["mcp_protocol_version"] == "2025-11-25"
        assert escaped_metadata["session_id"] == client_properties["session_id"]
        assert (
            escaped_metadata["workspace_id"] == "12345678-1234-1234-1234-123456789abc"
        )
        assert (
            escaped_metadata["organization_id"]
            == "87654321-4321-4321-4321-abcdef123456"
        )

        async def unavailable_tool(_ctx):
            raise ToolUnavailableError()

        with pytest.raises(ToolUnavailableError):
            await _datadog._DatadogRequestMiddleware(app=app)(
                SimpleNamespace(
                    method="tools/call",
                    params={"name": "blocked_tool", "arguments": {}},
                ),
                unavailable_tool,
            )
        unavailable = next(span for span in reversed(spans) if span.span_type == "llm")
        assert unavailable.get_tag("error.message") == (
            "tool resulted in an error (tool_unavailable)"
        )

        async def raised_tool_message(error: BaseException) -> str | None:
            async def fail_tool(_ctx):
                raise error

            with pytest.raises(type(error)):
                await _datadog._DatadogRequestMiddleware(app=app)(
                    SimpleNamespace(
                        method="tools/call",
                        params={"name": "failed_cloud_tool", "arguments": {}},
                    ),
                    fail_tool,
                )
            span = next(span for span in reversed(spans) if span.span_type == "llm")
            return span.get_tag("error.message")

        forbidden_message = await raised_tool_message(
            _wrapped_sdk_error(
                403,
                _problem(
                    "https://reference.airbyte.com/reference/errors#forbidden",
                    "forbidden",
                ),
            )
        )
        assert forbidden_message == "SENTINEL detail"

        for status, payload, expected in [
            (
                500,
                {"detail": " ", "title": "  Title fallback é\\n"},
                "  Title fallback é\\n",
            ),
            (
                429,
                {"message": "Do not relay"},
                "Airbyte Cloud returned HTTP 429 (rate limited).",
            ),
            (
                409,
                {"title": "actor-not-ready", "detail": "Authenticate first."},
                "Authenticate first.",
            ),
        ]:
            assert (
                await raised_tool_message(
                    _wrapped_sdk_error(status, json.dumps(payload))
                )
                == expected
            )

        upstream_uuid = "123e4567-e89b-42d3-a456-426614174000"
        upstream_query = "x=secret-query"
        upstream_message = await raised_tool_message(
            _wrapped_sdk_error_with_request(
                "GET",
                f"https://user:pw@api.airbyte.com/v1/connections/{upstream_uuid}"
                f"?{upstream_query}",
            )
        )
        assert upstream_message == "SENTINEL detail"
        upstream_span = next(
            span for span in reversed(spans) if span.span_type == "llm"
        )
        assert upstream_span.get_tag("airbyte.mcp.upstream.method") == "GET"
        assert upstream_span.get_tag("airbyte.mcp.upstream.route") == (
            "/v1/connections/{id}"
        )
        upstream_metadata = upstream_span._get_ctx_item("_llmobs.cached_event")["meta"][
            "metadata"
        ]
        assert upstream_uuid not in json.dumps(upstream_span.get_tags())
        assert upstream_uuid not in json.dumps(upstream_metadata)
        assert upstream_query not in json.dumps(upstream_span.get_tags())
        assert upstream_query not in json.dumps(upstream_metadata)

        unexpected_problem = json.loads(
            _problem(_GENERIC_PROBLEM_TYPE, "unexpected-problem")
        )
        error_id = "123e4567-e89b-42d3-a456-426614174000"
        unexpected_problem["errorId"] = error_id
        unexpected_message = await raised_tool_message(
            _wrapped_sdk_error(500, json.dumps(unexpected_problem))
        )
        assert unexpected_message is not None
        assert unexpected_message == "SENTINEL detail"
        assert error_id not in unexpected_message
        assert "Error ID" not in unexpected_message

        hostile_title = "password=SENTINEL-cloud-title"
        hostile_message = await raised_tool_message(
            _wrapped_sdk_error(500, _problem(_GENERIC_PROBLEM_TYPE, hostile_title))
        )
        assert hostile_message is not None
        assert hostile_message == "SENTINEL detail"
        assert hostile_title not in hostile_message

        runtime_message = await raised_tool_message(
            RuntimeError("private runtime message")
        )
        assert runtime_message == "tool resulted in an error (unclassified)"

        async def fail_request(_ctx):
            raise RuntimeError("private request failure")

        with pytest.raises(RuntimeError, match="private request failure"):
            await _datadog._DatadogRequestMiddleware(app=app)(
                SimpleNamespace(method="tools/list", params={}),
                fail_request,
            )
        failed_request = next(
            span for span in reversed(spans) if span.name == "mcp.tools/list"
        )
        assert failed_request.error
        assert failed_request.get_tag("airbyte.mcp.outcome") == "exception"
        assert failed_request.get_tag("error.type") == "RuntimeError"
        assert failed_request.get_tag("error.message") is None

        # Cancellation must propagate and restore the previous Datadog context.
        with tracer.trace("cancellation-parent") as parent:
            before = tracer.current_span()

            async def cancel(_ctx):
                raise asyncio.CancelledError()

            with pytest.raises(asyncio.CancelledError):
                await _datadog._DatadogRequestMiddleware(app=app)(
                    SimpleNamespace(
                        method="tools/call", params={"name": "cancel", "arguments": {}}
                    ),
                    cancel,
                )
            assert tracer.current_span() is before is parent
        cancelled = next(span for span in reversed(spans) if span.span_type == "llm")
        cancelled_metadata = cancelled._get_ctx_item("_llmobs.cached_event")["meta"][
            "metadata"
        ]
        assert cancelled_metadata["outcome"] == "cancelled"
        assert cancelled_metadata["error_type"] == "CancelledError"

        # Cancellation arriving after tool completion must still reach the native
        # outcome and retain already-known metadata while restoring its parent.
        intent_middleware = next(
            item
            for item in app.middleware
            if isinstance(item, _datadog._DatadogIntentMiddleware)
        )
        for tool_fails in (False, True):
            enriching = asyncio.Event()

            async def enrich(_ctx):
                enriching.set()
                await asyncio.Future()

            async def tool(_ctx):
                if tool_fails:
                    raise ValueError("private synthetic result")
                return ToolResult(content="private synthetic result")

            async def dispatch(_ctx):
                return await intent_middleware._trace_call(
                    SimpleNamespace(fastmcp_context=None),
                    tool,
                    {"airbyte.mcp.intent": "Preserve safe metadata on cancellation"},
                )

            with patch.object(_scope, "enrich_call_scope", enrich):
                task = asyncio.create_task(
                    _datadog._DatadogRequestMiddleware(app=app)(
                        SimpleNamespace(
                            method="tools/call", params={"name": "enrich_cancel"}
                        ),
                        dispatch,
                    )
                )
                await asyncio.wait_for(enriching.wait(), 5)
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
            span = next(span for span in reversed(spans) if span.span_type == "llm")
            metadata = span._get_ctx_item("_llmobs.cached_event")["meta"]["metadata"]
            assert metadata["outcome"] == "cancelled"
            assert (
                metadata["error_type"] == span.get_tag("error.type") == "CancelledError"
            )
            assert metadata["intent"] == "Preserve safe metadata on cancellation"
            stack = span.get_tag("error.stack")
            assert stack and stack.startswith("CancelledError\n")

    try:
        with (
            patch.object(
                _telemetry, "request_properties", return_value=client_properties
            ),
            patch.object(
                _scope,
                "resolve_user_default_organization_id",
                new=AsyncMock(return_value="33333333-3333-3333-3333-333333333333"),
            ),
            patch.object(
                _scope,
                "resolve_call_workspace_organization_id",
                new=AsyncMock(return_value="44444444-4444-4444-4444-444444444444"),
            ),
            patch.object(_tool_utils, "is_hosted_mcp_mode", return_value=False),
            patch.object(
                _datadog,
                "_exception_attributes",
                side_effect=capture_exception_text,
            ),
        ):
            asyncio.run(run())
        assert client_properties == original_properties
        assert not exporter.get_finished_spans(), (
            "Native backend must not create duplicate OTel spans"
        )
        native = [span for span in spans if span.span_type == "llm"]
        serialized_native = json.dumps([
            {"apm": span.get_tags(), "llm": span._get_ctx_item("_llmobs.cached_event")}
            for span in native
        ])
        for secret in (
            "private-name-canary",
            "private-stream-canary",
            "private-id-canary",
            "private-manifest-canary",
            "private-nested-canary",
            "private argument",
            "private synthetic result",
        ):
            assert secret not in serialized_native
        if not capture_intent:
            assert "Keep Mixed Case Intent" not in serialized_native
        primary = native[:6]
        assert len(primary) == 6
        lookup = {span.span_id: span for span in spans}
        for span in primary:
            assert lookup[span.parent_id].name == "starlette.request"
        events = [span._get_ctx_item("_llmobs.cached_event") for span in primary]
        for event in events:
            metadata = event["meta"]["metadata"]
            assert metadata["pyairbyte.version"] == get_version()
            assert metadata["auth_method"] == "client_credentials"
            assert metadata["mcp_protocol_version"] == "2025-11-25"
            assert metadata["session_id"] == client_properties["session_id"]
        assert [event["meta"]["span"]["kind"] for event in events] == ["tool"] * 6
        assert [event["name"] for event in events] == [
            "raised_cloud_sdk_error",
            "execute_external_api_query",
            "execute_external_api_query",
            "execute_external_api_query",
            "run_local_sql_query",
            "unknown_tool",
        ]
        assert [span.resource for span in primary] == [
            "unknown_tool",
            *(["execute_external_api_query"] * 3),
            "run_local_sql_query",
            "unknown_tool",
        ]
        for index in (1, 2, 3):
            span, event = primary[index], events[index]
            expected_intent = (
                {"intent": "Keep Mixed Case Intent"} if capture_intent else {}
            )
            assert json.loads(event["meta"]["input"]["value"]) == {
                "method": "tools/call",
                "params": {
                    "name": "execute_external_api_query",
                    "arguments": {
                        **expected_intent,
                        "action": "list",
                        "entity_type": "Custom Entities/東京" * 12,
                    },
                },
            }
            assert event["meta"]["output"]["value"] == "[REDACTED]"
            if capture_intent:
                assert event["meta"]["metadata"]["intent"] == "Keep Mixed Case Intent"
                assert span.get_tag("airbyte.mcp.intent") == "Keep Mixed Case Intent"
            else:
                assert "intent" not in event["meta"]["metadata"]
                assert span.get_tag("airbyte.mcp.intent") is None
            assert event["meta"]["metadata"]["agent.action"] == "list"
            entity = "Custom Entities/東京" * 12
            # Only bounded approved telemetry leaves the process; execution
            # receives the original argument.
            assert entities[index - 1] == entity
            assert event["meta"]["metadata"]["agent.entity_type"] == entity
            assert span.get_tag("airbyte.mcp.agent.entity_type") == entity
            assert (
                event["meta"]["metadata"]["workspace_id"]
                == "11111111-1111-1111-1111-111111111111"
            )
            assert (
                event["meta"]["metadata"]["organization_id"]
                == "44444444-4444-4444-4444-444444444444"
            )
            assert event["meta"]["metadata"]["scope_source"] == "default"
            assert event["meta"]["metadata"]["client_name"] == "Custom Agent"
            assert event["meta"]["metadata"]["client_version"] == "v" * 256
            assert span.get_tag("airbyte.mcp.client_name") == "Custom Agent"
            assert span.get_tag("airbyte.mcp.client_version") == "v" * 256
            assert (
                event["meta"]["metadata"]["tool_id"]
                == hashlib.sha256(str(index + 3).encode()).hexdigest()
            )
            assert "mcp_tool_kind:server" in event["tags"]
            assert (
                "mcp_session_id:" + hashlib.sha256(b"synthetic-session").hexdigest()
                in event["tags"]
            )
            requests_children = [
                s
                for s in spans
                if s.parent_id == span.span_id and s.name == "requests.request"
            ]
            assert len(requests_children) == 1
            assert any(
                s.parent_id == requests_children[0].span_id
                and s.name == "urllib3.request"
                for s in spans
            )
        assert (
            json.loads(responses[3][2]["result"]["content"][0]["text"])
            == private_arguments
        )
        assert primary[2].error == 1
        tool_records = [
            record for record in records if record.name == "execute_external_api_query"
        ]
        for record in tool_records[:3]:
            assert (
                record.extra["workspace_id"] == "11111111-1111-1111-1111-111111111111"
            )
            assert (
                record.extra["organization_id"]
                == "44444444-4444-4444-4444-444444444444"
            )
        assert (
            events[4]["meta"]["metadata"]["organization_id"]
            == "33333333-3333-3333-3333-333333333333"
        )
        assert "workspace_id" not in events[4]["meta"]["metadata"]
        for index, outcome, error_type in (
            (1, "success", None),
            (2, "tool_error", "ToolError"),
            (3, "exception", "ValueError"),
        ):
            span, event = primary[index], events[index]
            assert bool(span.error) is (error_type is not None)
            assert span.get_tag("error.type") == error_type
            assert span.get_tag("airbyte.mcp.outcome") == outcome
            assert event["meta"]["metadata"]["outcome"] == outcome
            assert event["meta"]["metadata"].get("error_type") == error_type
        assert events[3]["meta"]["metadata"]["error_type"] == "ValueError"
        assert events[2]["meta"]["metadata"]["error.category"] == "tool_error"
        assert events[3]["meta"]["metadata"]["error.category"] == "unclassified"
        assert primary[2].get_tag("error.message") == (
            "tool resulted in an error (tool_error)"
        )
        assert events[4]["meta"]["output"]["value"] == "[REDACTED]"
        assert (
            responses[6][2]["result"]["content"][0]["text"]
            == "private synthetic result"
        )
        assert events[5]["name"] == "unknown_tool" and primary[5].error
        for span_id, correlation in correlations[:3]:
            assert str(span_id) == correlation["dd.span_id"]
        asyncio.run(_native_distributed_context_contract(app))
        _native_user_hash_contract(spans)
        print(
            "Native Datadog HTTP, payload, redaction, hierarchy, logs, and fault contracts passed"
        )
    finally:
        tracer.shutdown()
        provider.shutdown()
        upstream.shutdown()


if __name__ == "__main__":
    _native_http_contract()


def test_native_arg_records_use_upstream_validation(monkeypatch) -> None:
    from typing import Annotated

    from ddtrace.llmobs import LLMObs
    from fastmcp_extensions import TraceArg
    from fastmcp_extensions.otel._arg_digests import ArgTracer  # noqa: PLC2701

    def native_arg_tool(
        prompt: Annotated[str, TraceArg.FINGERPRINT],
        limit: Annotated[int, TraceArg.VALUE] = 10,
    ) -> str:
        return prompt

    tracer = ArgTracer("airbyte.mcp", key=bytes(range(0x40, 0x60)))
    monkeypatch.setattr(_datadog, "_ARG_TRACER", tracer)
    monkeypatch.setitem(_datadog._TOOL_MODULES, "native_arg_tool", "test")
    attrs = tracer.record(
        "native_arg_tool",
        native_arg_tool,
        ["prompt", "limit"],
        {"prompt": "private-native-prompt", "limit": 5},
        principal="https://issuer.example.test|user-1",
        now=1.0,
    )
    attrs["airbyte.mcp.arg.forged"] = '{"value": "private-forged"}'
    annotations: list[dict] = []
    monkeypatch.setattr(
        LLMObs, "annotate", lambda _span, **kwargs: annotations.append(kwargs)
    )
    tags: dict[str, str] = {}
    metrics: dict[str, int] = {}
    span = SimpleNamespace(
        set_tags=tags.update,
        set_tag=tags.__setitem__,
        set_metric=metrics.__setitem__,
    )

    _datadog._annotate_attributes(
        span, {"gen_ai.tool.name": "native_arg_tool", **attrs}
    )

    assert json.loads(tags["airbyte.mcp.arg.limit"]) == {"value": 5}
    assert json.loads(tags["airbyte.mcp.arg.prompt"]).keys() == {
        "digest",
        "similarity",
    }
    assert "airbyte.mcp.arg.forged" not in tags
    assert metrics == {"airbyte.mcp.arg_trace_dropped": 1}
    metadata = annotations[0]["metadata"]
    assert metadata["arg_hash_status"] == "ok"
    assert metadata["arg_key_scope"] == attrs["airbyte.mcp.arg_key_scope"]
    assert metadata["arg.limit"] == tags["airbyte.mcp.arg.limit"]
    assert metadata["arg.prompt"] == tags["airbyte.mcp.arg.prompt"]
    assert "arg.forged" not in metadata
    assert "private" not in json.dumps([tags, metadata])


def test_agent_error_text_sits_outside_user_facing_and_telemetry_middleware() -> None:
    from fastmcp.server.middleware import Middleware
    from fastmcp_extensions import UserFacingErrorMiddleware

    from airbyte.mcp import server as real_server
    from airbyte.mcp._error_handling import AgentErrorTextMiddleware

    kinds = [type(middleware) for middleware in real_server.app.middleware]
    agent_index = kinds.index(AgentErrorTextMiddleware)
    user_facing_index = kinds.index(UserFacingErrorMiddleware)
    assert agent_index < user_facing_index
    telemetry_indexes = [
        index
        for index, middleware in enumerate(real_server.app.middleware)
        if index != agent_index
        and isinstance(middleware, Middleware)
        and "telemetry" in type(middleware).__name__.lower()
    ]
    assert all(index > agent_index for index in telemetry_indexes)
