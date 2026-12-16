# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
"""Unit tests for direct entity/action execution on `CloudConnector`."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any
from unittest.mock import Mock, patch

import pytest
import requests
from pydantic import ValidationError

from airbyte._direct_connectors import api_util as agents_api_util
from airbyte._util import api_util
from airbyte._direct_connectors.models import (
    ConnectorEnablement,
    ExternalApiExecuteResult,
    ExternalSearchBackfillRequestResult,
    ExternalSearchHit,
    ExternalSearchResult,
    ExternalSearchStatusResult,
    ExternalSearchStreamFilter,
    ExternalSearchType,
)
from airbyte.cloud import workspaces as cloud_workspaces
from airbyte.cloud.connections import CloudConnection
from airbyte.cloud.connectors import (
    CloudConnector,
    CloudDestination,
    CloudSource,
    ConnectorFeature,
    ConnectorType,
    ExternalApiReadOnlyAction,
)
from airbyte._direct_connectors.models import (
    _SQL_PASSTHROUGH_DESTINATION_DIALECTS,
)
from airbyte.cloud.models import (
    CloudDestinationInfo,
    CloudSourceInfo,
)
from airbyte.cloud.workspaces import CloudWorkspace
from airbyte.cloud._credentials import _AirbyteCredentials
from airbyte.exceptions import (
    AirbyteAgentsUnavailableError,
    AirbyteCloudApiError,
    AirbyteCloudError,
    AirbyteExternalAccessNotEnabledError,
    AirbyteMissingResourceError,
    AirbyteLibInputError,
)


WORKSPACE_ID = "11111111-1111-4111-8111-111111111111"
CONNECTION_ID = "22222222-2222-4222-8222-222222222222"
SOURCE_ID = "33333333-3333-4333-8333-333333333333"
DESTINATION_ID = "44444444-4444-4444-8444-444444444444"
CONNECTOR_ID = "66666666-6666-4666-8666-666666666666"
SNOWFLAKE_DEFINITION_ID = next(iter(_SQL_PASSTHROUGH_DESTINATION_DIALECTS))
SNOWFLAKE_DIALECT = _SQL_PASSTHROUGH_DESTINATION_DIALECTS[SNOWFLAKE_DEFINITION_ID]

_MISSING: Any = object()
"""Sentinel for parameters that should be omitted from a call rather than passed."""


def _make_workspace(monkeypatch: pytest.MonkeyPatch) -> CloudWorkspace:
    """Return a `CloudWorkspace` whose organization lookup is stubbed."""
    workspace = CloudWorkspace(
        workspace_id=WORKSPACE_ID,
        bearer_token="token",
    )
    monkeypatch.setattr(
        CloudWorkspace,
        "_organization_info",
        property(lambda _self: {"organizationId": "organization-id"}),
    )
    return workspace


def _patch_context_layer(
    monkeypatch: pytest.MonkeyPatch, *, available: bool = True
) -> None:
    """Answer whether the workspace's API roots have a Context layer API."""
    monkeypatch.setattr(
        cloud_workspaces.deployment,
        "is_agents_api_available",
        lambda **_: available,
    )


def _patch_execute(
    monkeypatch: pytest.MonkeyPatch,
    response: dict[str, Any],
    *,
    error: Exception | None = None,
) -> list[dict[str, Any]]:
    """Stub HTTP responses while exercising the Cloud execution result boundary."""
    calls: list[dict[str, Any]] = []
    execute = agents_api_util.execute_cloud_connector_action

    def fake_request(**kwargs: Any) -> requests.Response:
        assert kwargs["method"] == "POST"
        call = calls[-1]
        route = (
            "sources"
            if call["connector_type"] == ConnectorType.SOURCE
            else "destinations"
        )
        assert kwargs["url"].endswith(f"/{route}/{call['connector_id']}/execute")
        assert kwargs["json"] == call["request_body"]
        raw_response = requests.Response()
        raw_response.status_code = 200
        raw_response.headers["Content-Type"] = "application/json"
        raw_response._content = json.dumps(response).encode()  # noqa: SLF001
        return raw_response

    monkeypatch.setattr(requests, "request", fake_request)

    def fake_execute(**kwargs: Any) -> dict[str, Any]:
        calls.append(kwargs)
        if error is not None:
            raise error
        return execute(**kwargs)

    monkeypatch.setattr(agents_api_util, "execute_cloud_connector_action", fake_execute)
    return calls


def _seed_source(workspace: CloudWorkspace, source_id: str, name: str) -> CloudSource:
    source = CloudSource(workspace=workspace, connector_id=source_id)
    source._connector_info = CloudSourceInfo(  # noqa: SLF001
        source_id=source_id, name=name, definition_id="source-definition"
    )
    return source


def _seed_destination(
    workspace: CloudWorkspace, destination_id: str, definition_id: str
) -> CloudDestination:
    destination = CloudDestination(workspace=workspace, connector_id=destination_id)
    destination._connector_info = CloudDestinationInfo(  # noqa: SLF001
        destination_id=destination_id, name=destination_id, definition_id=definition_id
    )
    return destination


def _patch_direct_access(*, enabled: bool) -> Any:
    """Mock `CloudConnector.is_feature_enabled` without hitting the API."""
    return patch.object(
        CloudConnector,
        "is_feature_enabled",
        return_value=enabled,
    )


@pytest.mark.parametrize(
    ("action_input", "expected_action"),
    [
        pytest.param(_MISSING, "list", id="default_is_list"),
        pytest.param("get", "get", id="string_get"),
        pytest.param("search", "search", id="string_search"),
        pytest.param(
            ExternalApiReadOnlyAction.SEARCH,
            "search",
            id="enum_search",
        ),
    ],
)
def test_execute_api_query_forwards_action(
    monkeypatch: pytest.MonkeyPatch,
    action_input: Any,  # noqa: ANN401
    expected_action: str,
) -> None:
    workspace = _make_workspace(monkeypatch)
    _patch_context_layer(monkeypatch)
    calls = _patch_execute(monkeypatch, {"data": [{"id": 1}]})
    source = _seed_source(workspace, SOURCE_ID, "GitHub Issues")

    kwargs: dict[str, Any] = {}
    if action_input is not _MISSING:
        kwargs["action"] = action_input
    result = source.execute_api_query(
        "issues",
        api_args={"repository": "airbytehq/PyAirbyte"},
        select_fields=["title"],
        exclude_fields=["body"],
        page_size=10,
        cursor="cursor-1",
        skip_truncation=False,
        intent="find open issues",
        **kwargs,
    )

    assert isinstance(result, ExternalApiExecuteResult)
    assert result.status == "success"
    assert len(calls) == 1
    call = calls[0]
    assert call["connector_id"] == SOURCE_ID
    assert call["connector_type"] is ConnectorType.SOURCE
    assert call["credentials"] is workspace._credentials  # noqa: SLF001
    assert call["request_body"] == {
        "entity": "issues",
        "action": expected_action,
        "params": {
            "repository": "airbytehq/PyAirbyte",
            "limit": 10,
            "cursor": "cursor-1",
        },
        "skip_truncation": False,
        "select_fields": ["title"],
        "exclude_fields": ["body"],
        "intent": "find open issues",
    }


def test_execute_api_action_forwards_to_cloud_api(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workspace = _make_workspace(monkeypatch)
    _patch_context_layer(monkeypatch)
    calls = _patch_execute(monkeypatch, {"data": {"id": 1}})
    source = _seed_source(workspace, SOURCE_ID, "GitHub Issues")

    result = source.execute_api_action(
        "issues",
        "create",  # type: ignore[arg-type]
        {"title": "New issue"},
        intent="file a bug",
    )

    assert isinstance(result, ExternalApiExecuteResult)
    body = calls[0]["request_body"]
    assert body["entity"] == "issues"
    assert body["action"] == "create"
    assert body["params"] == {"title": "New issue"}
    assert body["intent"] == "file a bug"


@pytest.mark.parametrize(
    ("method_name", "bad_action"),
    [
        pytest.param("execute_api_query", "create", id="query_rejects_write"),
        pytest.param("execute_api_action", "get", id="action_rejects_read"),
    ],
)
def test_execute_rejects_mismatched_action(
    monkeypatch: pytest.MonkeyPatch,
    method_name: str,
    bad_action: str,
) -> None:
    workspace = _make_workspace(monkeypatch)
    _patch_context_layer(monkeypatch)
    calls = _patch_execute(monkeypatch, {"data": None})
    source = _seed_source(workspace, "source-1", "GitHub Issues")

    with pytest.raises(AirbyteLibInputError):
        getattr(source, method_name)("issues", bad_action)  # type: ignore[arg-type]

    assert calls == []


def test_execute_direct_action_rejects_write_action_as_read_only(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workspace = _make_workspace(monkeypatch)
    _patch_context_layer(monkeypatch)
    calls = _patch_execute(monkeypatch, {"data": None})
    source = _seed_source(workspace, "source-1", "GitHub Issues")

    with pytest.raises(AirbyteLibInputError, match="read-only"):
        source._execute_direct_action(  # noqa: SLF001
            entity_type="issues",
            action="delete",
            read_only=True,
        )

    assert calls == []


_FLAG_LOOKUP_ERROR: Any = object()
"""Marker: the feature lookup itself fails."""


@pytest.mark.parametrize(
    ("execute_status", "access_flag", "expected_exc", "expected_status"),
    [
        pytest.param(
            403,
            False,
            AirbyteExternalAccessNotEnabledError,
            None,
            id="forbidden_disabled_raises_not_enabled",
        ),
        pytest.param(
            404,
            True,
            AirbyteCloudError,
            404,
            id="not_found_enabled_reraises",
        ),
        pytest.param(
            403,
            _FLAG_LOOKUP_ERROR,
            AirbyteCloudError,
            403,
            id="flag_lookup_failure_reraises",
        ),
        pytest.param(
            500,
            True,
            AirbyteCloudError,
            500,
            id="other_error_propagates",
        ),
    ],
)
def test_execute_error_handling(
    monkeypatch: pytest.MonkeyPatch,
    execute_status: int,
    access_flag: Any,  # noqa: ANN401
    expected_exc: type[Exception],
    expected_status: int | None,
) -> None:
    workspace = _make_workspace(monkeypatch)
    _patch_context_layer(monkeypatch)
    _patch_execute(
        monkeypatch,
        {},
        error=AirbyteCloudApiError(
            status_code=execute_status,
            context={"status_code": execute_status},
        ),
    )
    source = _seed_source(workspace, "source-1", "GitHub Issues")

    flag_patch = (
        _patch_direct_access(enabled=access_flag)
        if isinstance(access_flag, bool)
        else patch.object(
            CloudConnector,
            "is_feature_enabled",
            side_effect=AirbyteCloudError(context={"status_code": 500}),
        )
    )
    with flag_patch, pytest.raises(expected_exc) as exc_info:
        source.execute_api_query("issues")

    if expected_exc is AirbyteExternalAccessNotEnabledError:
        assert isinstance(exc_info.value, AirbyteExternalAccessNotEnabledError)
        assert exc_info.value.connector_id == "source-1"
        assert exc_info.value.connector_name == "GitHub Issues"
        assert (
            exc_info.value.enablement_url
            == f"{source.connector_url}/enable-direct-access?skip-consent-screen=false"
        )
        assert exc_info.value.guidance == AirbyteExternalAccessNotEnabledError.guidance
    else:
        assert isinstance(exc_info.value, AirbyteCloudError)
        assert not isinstance(exc_info.value, AirbyteExternalAccessNotEnabledError)
        assert isinstance(exc_info.value, AirbyteCloudApiError)
        assert exc_info.value.status_code == expected_status


def test_execute_error_sets_enablement_url_without_connector_info(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workspace = _make_workspace(monkeypatch)
    _patch_context_layer(monkeypatch)
    _patch_execute(
        monkeypatch,
        {},
        error=AirbyteCloudApiError(
            status_code=403,
            context={"status_code": 403},
        ),
    )
    source = CloudSource(workspace=workspace, connector_id="source-1")

    with (
        _patch_direct_access(enabled=False),
        pytest.raises(AirbyteExternalAccessNotEnabledError) as exc_info,
    ):
        source.execute_api_query("issues")

    assert (
        exc_info.value.enablement_url
        == f"{source.connector_url}/enable-direct-access?skip-consent-screen=false"
    )
    assert exc_info.value.guidance == AirbyteExternalAccessNotEnabledError.guidance


@pytest.mark.parametrize("method_name", ["execute_api_query", "execute_api_action"])
def test_direct_methods_raise_without_context_layer(
    monkeypatch: pytest.MonkeyPatch,
    method_name: str,
) -> None:
    workspace = _make_workspace(monkeypatch)
    _patch_context_layer(monkeypatch, available=False)
    calls = _patch_execute(monkeypatch, {"data": None})
    monkeypatch.setattr(
        agents_api_util,
        "read_cloud_skill_docs",
        lambda **_: pytest.fail("unexpected skill docs call"),
    )
    # `_connector_info` stays unset so any `definition_id`/`name` lookup would hit the
    # public API; the Context layer gate must fire first.
    connectors = (
        CloudSource(workspace=workspace, connector_id="source-1"),
        CloudDestination(workspace=workspace, connector_id="destination-1"),
    )
    method_args = (
        ("issues", "create") if method_name == "execute_api_action" else ("issues",)
    )

    for connector in connectors:
        for method in (method_name, "execute_sql_query"):
            args = method_args if method == method_name else ("SELECT 1",)
            with pytest.raises(AirbyteExternalAccessNotEnabledError):
                getattr(connector, method)(*args)

    assert calls == []


@pytest.mark.parametrize(
    ("kind", "sql_dialect", "expected_dialect"),
    [
        pytest.param(
            "seeded_destination",
            None,
            SNOWFLAKE_DIALECT,
            id="inferred_on_seeded_destination",
        ),
        pytest.param(
            "seeded_source",
            "postgres",
            "postgres",
            id="explicit_on_source",
        ),
        pytest.param(
            "untyped_destination",
            None,
            SNOWFLAKE_DIALECT,
            id="inferred_via_untyped_probe",
        ),
    ],
)
def test_execute_sql_query_dialect(
    monkeypatch: pytest.MonkeyPatch,
    kind: str,
    sql_dialect: str | None,
    expected_dialect: str,
) -> None:
    workspace = _make_workspace(monkeypatch)
    _patch_context_layer(monkeypatch)
    calls = _patch_execute(monkeypatch, {"data": [{"n": 1}]})

    if kind == "untyped_destination":
        probes = _patch_connector_probes(
            monkeypatch,
            destination=_destination_payload(
                CONNECTOR_ID,
                definition_id=SNOWFLAKE_DEFINITION_ID,
            ),
        )
        connector: CloudConnector = workspace.get_connector(CONNECTOR_ID)
    elif kind == "seeded_destination":
        probes = None
        connector = _seed_destination(workspace, CONNECTOR_ID, SNOWFLAKE_DEFINITION_ID)
    else:
        probes = None
        connector = _seed_source(workspace, CONNECTOR_ID, "GitHub Issues")

    result = connector.execute_sql_query(
        "SELECT 1",
        sql_dialect=sql_dialect,
        page_size=5,
    )

    assert isinstance(result, ExternalApiExecuteResult)
    body = calls[0]["request_body"]
    assert body["entity"] == "sql"
    assert body["action"] == "sql_select"
    assert body["params"]["sql"] == "SELECT 1"
    assert body["params"]["sql_dialect"] == expected_dialect
    assert body["params"]["dry_run"] is False
    assert body["params"]["limit"] == 5
    assert body["params"]["workspace_id"] == WORKSPACE_ID
    assert calls[0]["connector_id"] == CONNECTOR_ID
    if probes is not None:
        assert probes == ["source", "destination"]


def test_execute_sql_query_dry_run(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`dry_run=True` is forwarded in the request params."""
    workspace = _make_workspace(monkeypatch)
    _patch_context_layer(monkeypatch)
    calls = _patch_execute(monkeypatch, {"data": []})
    connector = _seed_destination(workspace, CONNECTOR_ID, SNOWFLAKE_DEFINITION_ID)

    connector.execute_sql_query("SELECT 1", dry_run=True)

    assert calls[0]["request_body"]["params"]["dry_run"] is True


def test_execute_api_query_works_on_destinations(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workspace = _make_workspace(monkeypatch)
    _patch_context_layer(monkeypatch)
    calls = _patch_execute(monkeypatch, {"data": []})
    destination = _seed_destination(
        workspace, DESTINATION_ID, "not-a-passthrough-definition"
    )

    result = destination.execute_api_query("tables", "list")  # type: ignore[arg-type]

    assert result.status == "success"
    assert calls[0]["connector_id"] == DESTINATION_ID
    assert calls[0]["request_body"]["action"] == "list"


def test_execute_sql_query_requires_dialect_when_not_inferrable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workspace = _make_workspace(monkeypatch)
    _patch_context_layer(monkeypatch)
    calls = _patch_execute(monkeypatch, {"data": None})
    destination = _seed_destination(
        workspace, "destination-1", "not-a-passthrough-definition"
    )

    with pytest.raises(AirbyteLibInputError):
        destination.execute_sql_query("SELECT 1")

    assert calls == []


def _patch_connector_probes(
    monkeypatch: pytest.MonkeyPatch,
    *,
    source: Any = _MISSING,  # noqa: ANN401
    destination: Any = _MISSING,  # noqa: ANN401
) -> list[str]:
    """Stub the `get_source`/`get_destination` probes used for lazy kind resolution.

    A `_MISSING` payload raises `AirbyteMissingResourceError`, mirroring the API's
    not-found response. Returns the ordered list of probes attempted.
    """
    calls: list[str] = []

    def fake_get_source(*, source_id: str, **kwargs: Any) -> Any:  # noqa: ANN401, ARG001
        calls.append("source")
        if source is _MISSING:
            raise AirbyteMissingResourceError(
                resource_name_or_id=source_id,
                resource_type="source",
            )
        return source

    def fake_get_destination(*, destination_id: str, **kwargs: Any) -> Any:  # noqa: ANN401, ARG001
        calls.append("destination")
        if destination is _MISSING:
            raise AirbyteMissingResourceError(
                resource_name_or_id=destination_id,
                resource_type="destination",
            )
        return destination

    monkeypatch.setattr(api_util, "get_source", fake_get_source)
    monkeypatch.setattr(api_util, "get_destination", fake_get_destination)
    return calls


def _source_payload(connector_id: str, name: str = "Gong") -> SimpleNamespace:
    """Return a duck-typed `SourceResponse` for the kind probe."""
    return SimpleNamespace(
        source_id=connector_id,
        name=name,
        definition_id="source-gong",
        configuration=None,
    )


def _destination_payload(
    connector_id: str,
    definition_id: str = "destination-snowflake",
) -> SimpleNamespace:
    """Return a duck-typed `DestinationResponse` for the kind probe."""
    return SimpleNamespace(
        destination_id=connector_id,
        name="Snowflake",
        definition_id=definition_id,
        configuration=None,
    )


@pytest.mark.parametrize(
    ("kind", "expected_type", "expected_probes", "expected_name"),
    [
        pytest.param(
            "source",
            ConnectorType.SOURCE,
            ["source"],
            "Gong",
            id="resolves_as_source",
        ),
        pytest.param(
            "destination",
            ConnectorType.DESTINATION,
            ["source", "destination"],
            None,
            id="resolves_as_destination",
        ),
    ],
)
def test_untyped_connector_resolves_kind(
    monkeypatch: pytest.MonkeyPatch,
    kind: str,
    expected_type: ConnectorType,
    expected_probes: list[str],
    expected_name: str | None,
) -> None:
    workspace = _make_workspace(monkeypatch)
    probes = _patch_connector_probes(
        monkeypatch,
        **{
            kind: (_source_payload if kind == "source" else _destination_payload)(
                CONNECTOR_ID
            )
        },
    )
    connector = workspace.get_connector(connector_id=CONNECTOR_ID)

    assert isinstance(connector, CloudConnector)
    assert connector.connector_type == expected_type
    # Kind and connector info are cached: repeat reads don't re-probe.
    assert connector.connector_type == expected_type
    if expected_name is not None:
        assert connector.name == expected_name

    assert probes == expected_probes


def test_untyped_connector_resolves_kind_from_cached_info(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A `CloudDestinationInfo` cached on an untyped connector resolves kind without API."""
    workspace = _make_workspace(monkeypatch)
    monkeypatch.setattr(
        api_util,
        "get_source",
        lambda **_: pytest.fail("get_source must not be called"),
    )
    monkeypatch.setattr(
        api_util,
        "get_destination",
        lambda **_: pytest.fail("get_destination must not be called"),
    )
    connector = workspace.get_connector(connector_id=CONNECTOR_ID)
    connector._connector_info = CloudDestinationInfo(  # noqa: SLF001
        destination_id=CONNECTOR_ID,
        name="Warehouse",
        definition_id="destination-snowflake",
    )

    assert connector.connector_type == ConnectorType.DESTINATION


def test_untyped_connector_raises_when_neither_probe_matches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workspace = _make_workspace(monkeypatch)
    probes = _patch_connector_probes(monkeypatch)
    connector = workspace.get_connector(connector_id=CONNECTOR_ID)

    with pytest.raises(AirbyteMissingResourceError):
        connector.connector_type

    assert probes == ["source", "destination"]


@pytest.mark.parametrize(
    ("kind", "cast_name", "expected_cls", "mismatch_name", "mismatch_match"),
    [
        pytest.param(
            "source",
            "as_cloud_source",
            CloudSource,
            "as_cloud_destination",
            "not a destination",
            id="casts_to_source",
        ),
        pytest.param(
            "destination",
            "as_cloud_destination",
            CloudDestination,
            "as_cloud_source",
            "not a source",
            id="casts_to_destination",
        ),
    ],
)
def test_as_cloud_subclass_casts(
    monkeypatch: pytest.MonkeyPatch,
    kind: str,
    cast_name: str,
    expected_cls: type,
    mismatch_name: str,
    mismatch_match: str,
) -> None:
    workspace = _make_workspace(monkeypatch)
    _patch_connector_probes(
        monkeypatch,
        **{
            kind: (_source_payload if kind == "source" else _destination_payload)(
                CONNECTOR_ID
            )
        },
    )
    connector = workspace.get_connector(connector_id=CONNECTOR_ID)

    casted = getattr(connector, cast_name)()

    assert isinstance(casted, expected_cls)
    assert casted.connector_id == CONNECTOR_ID
    assert casted._connector_info is connector._connector_info  # noqa: SLF001
    assert getattr(casted, cast_name)() is casted
    with pytest.raises(AirbyteLibInputError, match=mismatch_match):
        getattr(connector, mismatch_name)()


def test_untyped_connector_execute_resolves_kind_for_routing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Execute resolves `connector_type` once, because the Cloud route depends on it."""
    workspace = _make_workspace(monkeypatch)
    _patch_context_layer(monkeypatch)
    calls = _patch_execute(monkeypatch, {"data": []})
    probes = _patch_connector_probes(monkeypatch, source=_source_payload(CONNECTOR_ID))
    connector = workspace.get_connector(connector_id=CONNECTOR_ID)

    result = connector.execute_api_query("issues", "list")  # type: ignore[arg-type]

    assert result.status == "success"
    assert len(calls) == 1
    assert calls[0]["connector_type"] is ConnectorType.SOURCE
    assert probes == ["source"]


@pytest.mark.parametrize("status_code", [401, 403, 404, 409, 502, 503, 504])
@pytest.mark.parametrize(
    "body", ["", '{"detail":"Cloud detail"}', '{"title":"actor-not-ready"}']
)
def test_agent_request_problem_message_and_guidance(
    monkeypatch: pytest.MonkeyPatch,
    status_code: int,
    body: str,
) -> None:
    """Direct access uses the same message and two-case guidance contract."""
    _patch_context_layer(monkeypatch)
    response = requests.Response()
    response.status_code = status_code
    response._content = body.encode()
    monkeypatch.setattr(agents_api_util.requests, "request", lambda **_: response)
    credentials = _AirbyteCredentials.from_auth(bearer_token="token")
    with pytest.raises(AirbyteCloudApiError) as caught:
        agents_api_util.make_cloud_agent_request(
            method="GET", path="/test", credentials=credentials
        )
    error = caught.value
    expected = (
        "Cloud detail"
        if "detail" in body
        else "actor-not-ready"
        if body
        else f"Airbyte Cloud returned HTTP {status_code}."
    )
    assert error.message == expected
    assert error.status_code == status_code
    assert error.context["response_text"] == body
    if status_code == 403:
        assert error.guidance == api_util.FORBIDDEN_RESOURCE_GUIDANCE
    elif status_code == 409 and "actor-not-ready" in body:
        assert error.guidance == api_util.ACTOR_NOT_READY_PYTHON_GUIDANCE
    else:
        assert error.guidance is None


def test_agent_request_non_2xx_raises_cloud_api_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A non-2xx Config API response raises `AirbyteCloudApiError` with `status_code`."""
    _patch_context_layer(monkeypatch)
    raw_response = requests.Response()
    raw_response.status_code = 503
    raw_response.url = "https://cloud.airbyte.com/api/v1/sources/source-1/execute"
    monkeypatch.setattr(agents_api_util.requests, "request", lambda **_: raw_response)

    credentials = _AirbyteCredentials.from_auth(
        bearer_token="token",
        public_api_root="https://api.airbyte.com/v1",
        env_vars=False,
    )
    with pytest.raises(AirbyteCloudApiError) as exc_info:
        agents_api_util.make_cloud_agent_request(
            method="POST",
            path="/sources/source-1/execute",
            credentials=credentials,
            json={},
        )

    assert exc_info.value.status_code == 503
    assert "(Service Unavailable)" not in exc_info.value.get_message()
    assert exc_info.value.guidance is None


@pytest.mark.parametrize("kind", ["source", "destination"])
@pytest.mark.parametrize(
    "data",
    [
        None,
        False,
        0,
        "payload",
        [],
        [{"id": 1}],
        {"data": [{"n": 1}], "meta": {"end_cursor": "nested-cursor"}},
    ],
)
def test_cloud_execute_preserves_payload(
    monkeypatch: pytest.MonkeyPatch,
    kind: str,
    data: Any,  # noqa: ANN401
) -> None:
    workspace = _make_workspace(monkeypatch)
    _patch_context_layer(monkeypatch)
    _patch_execute(monkeypatch, {"data": data})
    connector = (
        _seed_source(workspace, SOURCE_ID, "Source")
        if kind == "source"
        else _seed_destination(workspace, DESTINATION_ID, SNOWFLAKE_DEFINITION_ID)
    )

    result = connector.execute_api_query("records")

    assert isinstance(result, ExternalApiExecuteResult)
    assert result.status == "success"
    assert result.result == data
    assert result.has_next_page is False
    assert result.end_cursor is None
    assert result.execution_metadata.model_dump(exclude_none=True) == {}
    if isinstance(data, list):
        assert result.entities == data
    else:
        with pytest.raises(AirbyteLibInputError, match="did not return a list"):
            _ = result.entities


def test_cloud_execute_maps_top_level_metadata(monkeypatch: pytest.MonkeyPatch) -> None:
    workspace = _make_workspace(monkeypatch)
    _patch_context_layer(monkeypatch)
    data = {"data": [{"n": 1}], "meta": {"end_cursor": "nested-cursor"}}
    meta = {"has_next_page": True, "end_cursor": "outer-cursor", "custom": {"total": 2}}
    _patch_execute(monkeypatch, {"data": data, "meta": meta})
    destination = _seed_destination(workspace, DESTINATION_ID, SNOWFLAKE_DEFINITION_ID)

    result = destination.execute_sql_query("SELECT 1")

    assert result.result == data
    assert result.connector_metadata.model_dump() == meta
    assert result.has_next_page is True
    assert result.end_cursor == "outer-cursor"


@pytest.mark.parametrize(
    ("payload", "message"),
    [
        ({}, "missing required `data`"),
        ({"meta": {}}, "missing required `data`"),
        ({"status": "success", "result": []}, "missing required `data`"),
        *[
            ({"data": [], "meta": meta}, "`meta` must be an object")
            for meta in (None, [], "metadata", 1, True)
        ],
    ],
)
def test_cloud_execute_rejects_malformed_envelope(
    monkeypatch: pytest.MonkeyPatch, payload: dict[str, Any], message: str
) -> None:
    workspace = _make_workspace(monkeypatch)
    _patch_context_layer(monkeypatch)
    _patch_execute(monkeypatch, payload)
    source = _seed_source(workspace, SOURCE_ID, "Source")

    with pytest.raises(AirbyteCloudError, match=message) as exc_info:
        source.execute_api_query("records")

    assert (exc_info.value.context or {})["path"] == f"/sources/{SOURCE_ID}/execute"


_SEARCH_RESPONSE: dict[str, Any] = {
    "hits": [
        {
            "source_id": "source-1",
            "stream_name": "issues",
            "entity_id": "42",
            "entity_data": {"title": "Refund request"},
            "score": 0.91,
            "context": "Refund request from ACME",
        }
    ],
    "metadata": [
        {
            "source_id": "source-1",
            "destination_id": "destination-1",
            "stream_name": "issues",
            "index_name": "issues_semantic",
            "search_time_ms": 12,
        },
        {
            "source_id": "source-1",
            "destination_id": "destination-1",
            "stream_name": "users",
            "index_name": "users_keyword",
            "error": "index unavailable",
            "search_time_ms": 3,
        },
    ],
    "response_time_ms": 20,
}

_SEARCH_STATUS_RESPONSE: dict[str, Any] = {
    "sources": [
        {
            "source_id": "source-1",
            "destination_id": "destination-1",
            "connection_id": "connection-1",
            "streams": [
                {
                    "namespace": None,
                    "name": "issues",
                    "backfill": {
                        "expected_total_records": 100,
                        "collected_records": 100,
                        "indexed_records": 100,
                        "started_at": "2026-09-01T00:00:00Z",
                        "completed_at": "2026-09-01T01:00:00Z",
                        "status": "complete",
                    },
                    "indexes": [
                        {
                            "type": "semantic",
                            "name": "issues_semantic",
                            "indexed_records": 100,
                            "physical_rows": 100,
                            "optimized_physical_rows": 100,
                            "updated_at": "2026-09-01T01:00:00Z",
                            "status": "idle",
                            "storage_size_mb": 1.5,
                        }
                    ],
                }
            ],
        }
    ]
}


def _patch_search(
    monkeypatch: pytest.MonkeyPatch,
    response: dict[str, Any],
    *,
    error: Exception | None = None,
) -> list[dict[str, Any]]:
    """Stub HTTP responses for the Cloud search and search-status routes.

    Returns the recorded `requests.request` kwargs, one per HTTP call.
    """
    calls: list[dict[str, Any]] = []

    def fake_request(**kwargs: Any) -> requests.Response:
        calls.append(kwargs)
        if error is not None:
            raise error
        raw_response = requests.Response()
        raw_response.status_code = 200
        raw_response.headers["Content-Type"] = "application/json"
        raw_response._content = json.dumps(response).encode()  # noqa: SLF001
        return raw_response

    monkeypatch.setattr(requests, "request", fake_request)
    return calls


@pytest.mark.parametrize("kind", ["source", "destination"])
def test_search_routes_by_connector_type(
    monkeypatch: pytest.MonkeyPatch,
    kind: str,
) -> None:
    workspace = _make_workspace(monkeypatch)
    _patch_context_layer(monkeypatch)
    connector = (
        _seed_source(workspace, CONNECTOR_ID, "GitHub Issues")
        if kind == "source"
        else _seed_destination(workspace, CONNECTOR_ID, SNOWFLAKE_DEFINITION_ID)
    )
    route = "sources" if kind == "source" else "destinations"

    calls = _patch_search(monkeypatch, _SEARCH_RESPONSE)
    connector.execute_search_query("refunds")
    assert calls[0]["method"] == "POST"
    assert calls[0]["url"].endswith(f"/{route}/{CONNECTOR_ID}/search")

    calls = _patch_search(monkeypatch, _SEARCH_STATUS_RESPONSE)
    connector.get_search_status()
    assert calls[0]["method"] == "GET"
    assert calls[0]["url"].endswith(f"/{route}/{CONNECTOR_ID}/search-status")
    assert calls[0]["json"] is None


def test_search_request_body_omits_none_and_maps_names(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workspace = _make_workspace(monkeypatch)
    _patch_context_layer(monkeypatch)
    calls = _patch_search(monkeypatch, _SEARCH_RESPONSE)
    source = _seed_source(workspace, SOURCE_ID, "GitHub Issues")

    source.execute_search_query("refunds")
    source.execute_search_query(
        "refunds",
        search_type=ExternalSearchType.SEMANTIC,
        limit=5,
        streams=[
            {"stream_name": "issues", "fields": ["title"]},
            ExternalSearchStreamFilter(stream_name="users", namespace="public"),
        ],
        lookback_seconds=3600,
        max_context_chars=200,
        min_similarity=0.3,
        max_similarity_diff=0.1,
        destination_id=DESTINATION_ID,
    )

    assert calls[0]["json"] == {"type": "hybrid", "prompt": "refunds"}
    assert calls[1]["json"] == {
        "type": "semantic",
        "prompt": "refunds",
        "limit": 5,
        "streams": [
            {"stream_name": "issues", "fields": ["title"]},
            {"stream_name": "users", "namespace": "public"},
        ],
        "lookback_s": 3600,
        "max_context_chars": 200,
        "min_similarity": 0.3,
        "max_similarity_diff": 0.1,
        "destination_id": DESTINATION_ID,
    }


def test_snippet_search_projects_given_streams_server_side(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workspace = _make_workspace(monkeypatch)
    _patch_context_layer(monkeypatch)
    calls = _patch_search(monkeypatch, _SEARCH_RESPONSE)
    source = _seed_source(workspace, SOURCE_ID, "GitHub Issues")

    result = source.execute_search_query(
        "refunds",
        streams=[
            {"stream_name": "issues"},
            {"stream_name": "users", "fields": ["name"]},
        ],
        include_entity_data=False,
    )

    assert len(calls) == 1
    assert calls[0]["json"]["streams"] == [
        {"stream_name": "issues", "fields": []},
        {"stream_name": "users", "fields": ["name"]},
    ]
    assert calls[0]["json"]["max_context_chars"] == 512
    # Hits are returned as the backend projected them.
    assert result.hits[0].entity_data == {"title": "Refund request"}


def test_snippet_search_without_streams_strips_entity_data(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workspace = _make_workspace(monkeypatch)
    _patch_context_layer(monkeypatch)
    calls = _patch_search(monkeypatch, _SEARCH_RESPONSE)
    source = _seed_source(workspace, SOURCE_ID, "GitHub Issues")

    result = source.execute_search_query("refunds", include_entity_data=False)

    assert len(calls) == 1
    assert calls[0]["url"].endswith(f"/sources/{SOURCE_ID}/search")
    assert calls[0]["json"] == {
        "type": "hybrid",
        "prompt": "refunds",
        "max_context_chars": 512,
    }
    assert result.hits[0].entity_data == {}
    assert result.hits[0].context == "Refund request from ACME"
    assert result.hits[0].entity_id == "42"


def test_snippet_search_with_empty_streams_strips_entity_data(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workspace = _make_workspace(monkeypatch)
    _patch_context_layer(monkeypatch)
    _patch_search(monkeypatch, _SEARCH_RESPONSE)
    source = _seed_source(workspace, SOURCE_ID, "GitHub Issues")

    result = source.execute_search_query(
        "refunds", streams=[], include_entity_data=False
    )

    assert result.hits[0].entity_data == {}
    assert result.hits[0].context == "Refund request from ACME"


def test_full_record_search_forwards_unchanged_and_keeps_entity_data(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workspace = _make_workspace(monkeypatch)
    _patch_context_layer(monkeypatch)
    calls = _patch_search(monkeypatch, _SEARCH_RESPONSE)
    source = _seed_source(workspace, SOURCE_ID, "GitHub Issues")

    result = source.execute_search_query(
        "refunds", streams=[{"stream_name": "issues"}], include_entity_data=True
    )

    assert calls[0]["json"] == {
        "type": "hybrid",
        "prompt": "refunds",
        "streams": [{"stream_name": "issues"}],
    }
    assert result.hits[0].entity_data == {"title": "Refund request"}


def test_snippet_search_keeps_caller_max_context_chars(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workspace = _make_workspace(monkeypatch)
    _patch_context_layer(monkeypatch)
    calls = _patch_search(monkeypatch, _SEARCH_RESPONSE)
    source = _seed_source(workspace, SOURCE_ID, "GitHub Issues")

    source.execute_search_query(
        "refunds", max_context_chars=2000, include_entity_data=False
    )

    assert calls[0]["json"]["max_context_chars"] == 2000


def test_snippet_destination_search_still_requires_source_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workspace = _make_workspace(monkeypatch)
    _patch_context_layer(monkeypatch)
    calls = _patch_search(monkeypatch, _SEARCH_RESPONSE)
    destination = _seed_destination(workspace, DESTINATION_ID, SNOWFLAKE_DEFINITION_ID)

    with pytest.raises(AirbyteLibInputError, match="`source_id`"):
        destination.execute_search_query(
            "refunds", streams=[{"stream_name": "issues"}], include_entity_data=False
        )
    destination.execute_search_query(
        "refunds",
        streams=[{"stream_name": "issues", "source_id": SOURCE_ID}],
        include_entity_data=False,
    )

    assert len(calls) == 1
    assert calls[0]["json"]["streams"] == [
        {"stream_name": "issues", "source_id": SOURCE_ID, "fields": []}
    ]


@pytest.mark.parametrize(
    ("metadata_namespaces", "expected"),
    [
        pytest.param(["crm"], "crm", id="single_namespace"),
        pytest.param([None], None, id="no_namespace"),
        pytest.param(["crm", "sales"], None, id="ambiguous"),
    ],
)
def test_search_hits_get_namespace_from_metadata(
    metadata_namespaces: list[str | None],
    expected: str | None,
) -> None:
    result = ExternalSearchResult.model_validate({
        "hits": [
            {
                "source_id": "source-1",
                "stream_name": "deals",
                "entity_id": '[["int",42]]',
                "score": 0.9,
            }
        ],
        "metadata": [
            {"source_id": "source-1", "stream_name": "deals", "namespace": namespace}
            for namespace in metadata_namespaces
        ]
        + [{"source_id": "source-1", "stream_name": "users", "namespace": "other"}],
    })

    assert result.hits[0].namespace == expected


def test_search_warns_when_hits_are_omitted_for_size() -> None:
    result = ExternalSearchResult.model_validate({
        "hits": [],
        "metadata": [
            {"source_id": "source-1", "stream_name": "issues", "hits_omitted": 3},
            {"source_id": "source-1", "stream_name": "users", "hits_omitted": 2},
        ],
    })

    assert result.warnings == [
        "5 ranked hits were left out to keep the response within its size budget. "
        "Pass `streams` to narrow the search, or lower `limit`."
    ]


def test_search_parses_response_and_collects_index_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workspace = _make_workspace(monkeypatch)
    _patch_context_layer(monkeypatch)
    _patch_search(monkeypatch, _SEARCH_RESPONSE)
    source = _seed_source(workspace, SOURCE_ID, "GitHub Issues")

    result = source.execute_search_query("refunds", search_type="keyword")  # type: ignore[arg-type]

    assert isinstance(result, ExternalSearchResult)
    assert [hit.entity_id for hit in result.hits] == ["42"]
    assert result.hits[0].entity_data == {"title": "Refund request"}
    assert result.hits[0].score == pytest.approx(0.91)
    assert result.response_time_ms == 20
    assert [entry.index_name for entry in result.metadata] == [
        "issues_semantic",
        "users_keyword",
    ]
    assert len(result.warnings) == 1
    assert "users" in result.warnings[0]
    assert "index unavailable" in result.warnings[0]


def test_search_status_parses_response(monkeypatch: pytest.MonkeyPatch) -> None:
    workspace = _make_workspace(monkeypatch)
    _patch_context_layer(monkeypatch)
    _patch_search(monkeypatch, _SEARCH_STATUS_RESPONSE)
    destination = _seed_destination(workspace, DESTINATION_ID, SNOWFLAKE_DEFINITION_ID)

    result = destination.get_search_status()

    assert isinstance(result, ExternalSearchStatusResult)
    stream = result.sources[0].streams[0]
    assert result.sources[0].connection_id == "connection-1"
    assert stream.backfill is not None
    assert stream.backfill.status == "complete"
    assert stream.backfill.backfill_start_time is None
    assert stream.indexes[0].status == "idle"
    assert stream.indexes[0].storage_size_mb == pytest.approx(1.5)


@pytest.mark.parametrize(
    ("method_name", "payload"),
    [
        pytest.param(
            "execute_search_query", {"hits": [{"entity_id": "1"}]}, id="search"
        ),
        pytest.param("get_search_status", {"sources": [{"streams": []}]}, id="status"),
        # A truncated payload is malformed, not an empty result.
        pytest.param("execute_search_query", {}, id="search_empty_payload"),
        pytest.param(
            "execute_search_query", {"hits": []}, id="search_missing_metadata"
        ),
        pytest.param("get_search_status", {}, id="status_empty_payload"),
    ],
)
def test_search_rejects_malformed_response(
    monkeypatch: pytest.MonkeyPatch,
    method_name: str,
    payload: dict[str, Any],
) -> None:
    workspace = _make_workspace(monkeypatch)
    _patch_context_layer(monkeypatch)
    _patch_search(monkeypatch, payload)
    source = _seed_source(workspace, SOURCE_ID, "GitHub Issues")
    args = ("refunds",) if method_name == "execute_search_query" else ()

    with pytest.raises(
        AirbyteCloudError, match="Malformed Airbyte Cloud search"
    ) as exc_info:
        getattr(source, method_name)(*args)

    assert (exc_info.value.context or {})["path"].startswith(
        f"/sources/{SOURCE_ID}/search"
    )


@pytest.mark.parametrize(
    ("kind", "kwargs", "match"),
    [
        pytest.param(
            "source", {"search_type": "fuzzy"}, "not valid", id="bad_search_type"
        ),
        pytest.param("source", {"limit": 0}, "`limit`", id="zero_limit"),
        pytest.param("source", {"limit": -1}, "`limit`", id="negative_limit"),
        pytest.param("source", {"limit": 101}, "`limit`", id="limit_over_max"),
        pytest.param(
            "source",
            {"search_type": "keyword", "min_similarity": 0.5},
            "keyword",
            id="min_similarity_with_keyword",
        ),
        pytest.param(
            "source",
            {"search_type": ExternalSearchType.KEYWORD, "max_similarity_diff": 0.1},
            "keyword",
            id="max_similarity_diff_with_keyword",
        ),
        pytest.param(
            "destination",
            {"destination_id": "destination-2"},
            "source-level",
            id="destination_id_on_destination",
        ),
        pytest.param(
            "source", {"streams": [{"fields": ["id"]}]}, "`streams`", id="bad_stream"
        ),
        pytest.param(
            "destination",
            {"streams": [{"stream_name": "issues"}]},
            "`source_id`",
            id="destination_stream_without_source_id",
        ),
    ],
)
def test_search_input_validation(
    monkeypatch: pytest.MonkeyPatch,
    kind: str,
    kwargs: dict[str, Any],
    match: str,
) -> None:
    workspace = _make_workspace(monkeypatch)
    _patch_context_layer(monkeypatch)
    calls = _patch_search(monkeypatch, _SEARCH_RESPONSE)
    connector = (
        _seed_source(workspace, "connector-1", "GitHub Issues")
        if kind == "source"
        else _seed_destination(workspace, "connector-1", SNOWFLAKE_DEFINITION_ID)
    )

    with pytest.raises(AirbyteLibInputError, match=match):
        connector.execute_search_query("refunds", **kwargs)

    assert calls == []


@pytest.mark.parametrize("method_name", ["execute_search_query", "get_search_status"])
@pytest.mark.parametrize(
    ("organization_id", "expected_url"),
    [
        pytest.param(
            "org-1",
            "https://cloud.airbyte.com/organization/org-1/context-layer",
            id="organization_known",
        ),
        pytest.param(None, None, id="organization_unknown"),
    ],
)
def test_search_not_enabled_sets_organization_enablement_url(
    monkeypatch: pytest.MonkeyPatch,
    method_name: str,
    organization_id: str | None,
    expected_url: str | None,
) -> None:
    """A search not-enabled error links to the org Context layer page when the org is known."""
    workspace = _make_workspace(monkeypatch)
    _patch_context_layer(monkeypatch)
    _patch_search(monkeypatch, {}, error=AirbyteCloudApiError(status_code=403))
    source = _seed_source(workspace, SOURCE_ID, "GitHub Issues")
    source._enablement = ConnectorEnablement(  # noqa: SLF001
        enable_agent_access=False,
        enable_indexing=False,
        organizationId=organization_id,
    )
    args = ("refunds",) if method_name == "execute_search_query" else ()

    with pytest.raises(AirbyteExternalAccessNotEnabledError) as exc_info:
        getattr(source, method_name)(*args)

    assert exc_info.value.enablement_url == source.connector_url
    assert exc_info.value.organization_enablement_url == expected_url


@pytest.mark.parametrize("method_name", ["execute_search_query", "get_search_status"])
@pytest.mark.parametrize(
    ("status_code", "search_flag", "expected_exc", "expected_status"),
    [
        pytest.param(
            403,
            False,
            AirbyteExternalAccessNotEnabledError,
            None,
            id="forbidden_disabled_raises_not_enabled",
        ),
        pytest.param(
            409,
            False,
            AirbyteExternalAccessNotEnabledError,
            None,
            id="conflict_disabled_raises_not_enabled",
        ),
        pytest.param(409, True, AirbyteCloudError, 409, id="conflict_enabled_reraises"),
        pytest.param(
            404, True, AirbyteCloudError, 404, id="not_found_enabled_reraises"
        ),
        pytest.param(
            403,
            _FLAG_LOOKUP_ERROR,
            AirbyteCloudError,
            403,
            id="flag_lookup_failure_reraises",
        ),
        pytest.param(500, True, AirbyteCloudError, 500, id="other_error_propagates"),
    ],
)
def test_search_error_handling(
    monkeypatch: pytest.MonkeyPatch,
    method_name: str,
    status_code: int,
    search_flag: Any,  # noqa: ANN401
    expected_exc: type[Exception],
    expected_status: int | None,
) -> None:
    workspace = _make_workspace(monkeypatch)
    _patch_context_layer(monkeypatch)
    _patch_search(
        monkeypatch,
        {},
        error=AirbyteCloudApiError(status_code=status_code),
    )
    source = _seed_source(workspace, SOURCE_ID, "GitHub Issues")
    args = ("refunds",) if method_name == "execute_search_query" else ()

    flag_patch = (
        patch.object(CloudConnector, "is_feature_enabled", return_value=search_flag)
        if isinstance(search_flag, bool)
        else patch.object(
            CloudConnector,
            "is_feature_enabled",
            side_effect=AirbyteCloudError(context={"status_code": 500}),
        )
    )
    with flag_patch as flag_mock, pytest.raises(expected_exc) as exc_info:
        getattr(source, method_name)(*args)

    if status_code in {403, 404, 409}:
        flag_mock.assert_called_once_with(ConnectorFeature.SEARCH_INDEXING)
    else:
        flag_mock.assert_not_called()
    if expected_exc is AirbyteExternalAccessNotEnabledError:
        assert isinstance(exc_info.value, AirbyteExternalAccessNotEnabledError)
        assert exc_info.value.connector_id == SOURCE_ID
        assert exc_info.value.connector_name == "GitHub Issues"
        assert "search_indexing" in (exc_info.value.guidance or "")
        assert exc_info.value.enablement_url == source.connector_url
    else:
        assert not isinstance(exc_info.value, AirbyteExternalAccessNotEnabledError)
        assert isinstance(exc_info.value, AirbyteCloudApiError)
        assert exc_info.value.status_code == expected_status


@pytest.mark.parametrize("method_name", ["execute_search_query", "get_search_status"])
@pytest.mark.parametrize(
    ("message", "expected_exc"),
    [
        pytest.param(
            "The request conflicts with the current resource state.",
            AirbyteExternalAccessNotEnabledError,
            id="platform_default_detail_raises_not_enabled",
        ),
        pytest.param(
            "Airbyte Cloud returned HTTP 409.",
            AirbyteExternalAccessNotEnabledError,
            id="status_fallback_raises_not_enabled",
        ),
        pytest.param(
            "Search is turned off for GitHub Issues.",
            AirbyteCloudApiError,
            id="cloud_detail_relayed",
        ),
    ],
)
def test_search_conflict_relays_cloud_detail(
    monkeypatch: pytest.MonkeyPatch,
    method_name: str,
    message: str,
    expected_exc: type[Exception],
) -> None:
    """A search 409 with its own Cloud detail keeps that detail instead of local guidance."""
    workspace = _make_workspace(monkeypatch)
    _patch_context_layer(monkeypatch)
    cloud_error = AirbyteCloudApiError(status_code=409, message=message)
    _patch_search(monkeypatch, {}, error=cloud_error)
    source = _seed_source(workspace, SOURCE_ID, "GitHub Issues")
    args = ("refunds",) if method_name == "execute_search_query" else ()

    with (
        patch.object(CloudConnector, "is_feature_enabled", return_value=False),
        pytest.raises(expected_exc) as exc_info,
    ):
        getattr(source, method_name)(*args)

    if expected_exc is AirbyteCloudApiError:
        assert exc_info.value is cloud_error
        assert exc_info.value.message == message
    else:
        assert exc_info.value.__cause__ is cloud_error


def test_search_methods_raise_without_context_layer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workspace = _make_workspace(monkeypatch)
    _patch_context_layer(monkeypatch, available=False)
    calls = _patch_search(monkeypatch, _SEARCH_RESPONSE)
    # `_connector_info` stays unset so any `connector_type`/`name` lookup would hit the
    # public API; the Context layer gate must fire first.
    connectors = (
        CloudSource(workspace=workspace, connector_id="source-1"),
        CloudDestination(workspace=workspace, connector_id="destination-1"),
        workspace.get_connector("connector-1"),
    )

    for connector in connectors:
        with pytest.raises(AirbyteExternalAccessNotEnabledError):
            connector.execute_search_query("refunds", search_type="fuzzy")  # type: ignore[arg-type]
        with pytest.raises(AirbyteExternalAccessNotEnabledError):
            connector.get_search_status()

    assert calls == []


@pytest.mark.parametrize(
    ("method_name", "enablement", "expect_not_enabled"),
    [
        pytest.param(
            "execute_search_query",
            {"enable_agent_access": True, "enable_indexing": False},
            True,
            id="search_indexing_disabled",
        ),
        pytest.param(
            "execute_search_query",
            {"enable_agent_access": True, "enable_indexing": True},
            False,
            id="search_indexing_enabled",
        ),
        pytest.param(
            "execute_api_query",
            {"enable_agent_access": False, "enable_indexing": False},
            True,
            id="agent_access_disabled",
        ),
        pytest.param(
            "execute_api_query",
            {"enable_agent_access": True, "enable_indexing": False},
            False,
            id="agent_access_enabled",
        ),
    ],
)
def test_forbidden_recheck_uses_enablement(
    monkeypatch: pytest.MonkeyPatch,
    method_name: str,
    enablement: dict[str, bool],
    expect_not_enabled: bool,
) -> None:
    """A 403 re-checks the feature with one enablement call, not a docs or status probe."""
    workspace = _make_workspace(monkeypatch)
    _patch_context_layer(monkeypatch)
    seen_paths: list[str] = []

    def fake_request(**kwargs: Any) -> dict[str, Any]:
        seen_paths.append(kwargs["path"])
        if kwargs["path"].endswith("/enablement"):
            return enablement
        raise AirbyteCloudApiError(status_code=403)

    monkeypatch.setattr(agents_api_util, "make_cloud_agent_request", fake_request)
    source = _seed_source(workspace, SOURCE_ID, "GitHub Issues")
    args = ("refunds",) if method_name == "execute_search_query" else ("issues",)

    expected_exc = (
        AirbyteExternalAccessNotEnabledError
        if expect_not_enabled
        else AirbyteCloudApiError
    )
    with pytest.raises(expected_exc):
        getattr(source, method_name)(*args)

    assert seen_paths[1:] == [f"/sources/{SOURCE_ID}/enablement"]


_HIT = {"source_id": "source-1", "stream_name": "issues", "score": 0.5}
_INDEX_METADATA = {"stream_name": "issues", "index_name": "issues_keyword"}


@pytest.mark.parametrize(
    ("entity_id", "expected"),
    [
        pytest.param("cus_123", "cus_123", id="string"),
        pytest.param(42, "42", id="int"),
        pytest.param(4.5, "4.5", id="float"),
    ],
)
def test_search_hit_coerces_numeric_entity_id(entity_id: object, expected: str) -> None:
    hit = ExternalSearchHit.model_validate({**_HIT, "entity_id": entity_id})

    assert hit.entity_id == expected


@pytest.mark.parametrize("field", ["source_id", "score"])
def test_search_hit_keeps_strict_fields(field: str) -> None:
    payload = {**_HIT, "entity_id": "1", field: None}

    with pytest.raises(ValidationError):
        ExternalSearchHit.model_validate(payload)


@pytest.mark.parametrize(
    ("payload", "expected_warnings"),
    [
        pytest.param(
            {"hits": [], "metadata": [_INDEX_METADATA], "warnings": None},
            [],
            id="null_warnings",
        ),
        pytest.param(
            {
                "hits": [],
                "metadata": [
                    _INDEX_METADATA,
                    {**_INDEX_METADATA, "error": "index offline"},
                ],
                "warnings": ["server note"],
            },
            [
                "server note",
                "Search of stream 'issues' (index 'issues_keyword') failed: index offline",
            ],
            id="merges_server_and_index_warnings",
        ),
    ],
)
def test_search_result_warnings(
    payload: dict[str, Any],
    expected_warnings: list[str],
) -> None:
    result = ExternalSearchResult.model_validate(payload)

    assert result.warnings == expected_warnings
    # Re-validating a dumped result does not duplicate collected warnings.
    assert (
        ExternalSearchResult.model_validate(result.model_dump()).warnings
        == expected_warnings
    )


def test_search_result_warns_when_no_index_was_searched() -> None:
    result = ExternalSearchResult.model_validate({"hits": [], "metadata": []})

    assert len(result.warnings) == 1
    assert "No index matched" in result.warnings[0]
    assert "get_search_index_status" in result.warnings[0]


def test_search_status_result_accepts_null_warnings() -> None:
    assert (
        ExternalSearchStatusResult.model_validate({
            "sources": [],
            "warnings": None,
        }).warnings
        == []
    )


@pytest.mark.parametrize("method_name", ["execute_search_query", "execute_api_query"])
@pytest.mark.parametrize(
    ("enablement_response", "expected_outcome", "expected_enablement_calls"),
    [
        # A 404 is cached, so the second failing call reuses it.
        pytest.param(404, "wrong_id", 1, id="enablement_404_is_wrong_id_or_type"),
        # A 403 is an access failure, never cached, so each re-check asks again.
        pytest.param(403, "access", 2, id="enablement_403_is_access_failure"),
        pytest.param(500, "unchanged", 2, id="enablement_500_reraises_original"),
        pytest.param(
            {"enable_agent_access": False, "enable_indexing": False},
            "not_enabled",
            1,
            id="flags_off_is_not_enabled",
        ),
    ],
)
def test_forbidden_recheck_uses_enablement_outcome(
    monkeypatch: pytest.MonkeyPatch,
    method_name: str,
    enablement_response: int | dict[str, bool],
    expected_outcome: str,
    expected_enablement_calls: int,
) -> None:
    """Only a 200 with the flag off means "not enabled"; lookup failures keep the error."""
    workspace = _make_workspace(monkeypatch)
    _patch_context_layer(monkeypatch)
    seen_paths: list[str] = []

    def fake_request(**kwargs: Any) -> dict[str, Any]:
        seen_paths.append(kwargs["path"])
        if not kwargs["path"].endswith("/enablement"):
            raise AirbyteCloudApiError(status_code=404)
        if isinstance(enablement_response, int):
            raise AirbyteCloudApiError(status_code=enablement_response)
        return enablement_response

    monkeypatch.setattr(agents_api_util, "make_cloud_agent_request", fake_request)
    destination = _seed_destination(workspace, DESTINATION_ID, SNOWFLAKE_DEFINITION_ID)
    args = ("refunds",) if method_name == "execute_search_query" else ("issues",)

    for _ in range(2):
        with pytest.raises((
            AirbyteCloudError,
            AirbyteExternalAccessNotEnabledError,
        )) as exc_info:
            getattr(destination, method_name)(*args)

        error = exc_info.value
        if expected_outcome == "not_enabled":
            assert isinstance(error, AirbyteExternalAccessNotEnabledError)
            continue
        # Otherwise the original execute/search 404 is re-raised.
        assert not isinstance(error, AirbyteExternalAccessNotEnabledError)
        assert isinstance(error, AirbyteCloudApiError)
        assert error.status_code == 404
        guidance = error.guidance or ""
        if expected_outcome == "wrong_id":
            assert "connector_type" in guidance
            assert "destination" in guidance
        elif expected_outcome == "access":
            assert "have access to the workspace and connector" in guidance
        else:
            assert "connector_type" not in guidance
            assert "have access" not in guidance

    assert seen_paths.count(f"/destinations/{DESTINATION_ID}/enablement") == (
        expected_enablement_calls
    )


def test_fetch_enablement_caches_not_found(monkeypatch: pytest.MonkeyPatch) -> None:
    workspace = _make_workspace(monkeypatch)
    calls: list[dict[str, Any]] = []

    def fail(**kwargs: Any) -> Any:  # noqa: ANN401
        calls.append(kwargs)
        raise AirbyteCloudApiError(status_code=404)

    monkeypatch.setattr(agents_api_util, "get_cloud_connector_enablement", fail)
    source = _seed_source(workspace, "source-1", "GitHub Issues")

    assert source._fetch_enablement() is None  # noqa: SLF001
    assert source._fetch_enablement() is None  # noqa: SLF001
    assert len(calls) == 1
    assert isinstance(source._enablement_error, AirbyteCloudApiError)  # noqa: SLF001
    assert source._enablement_error.status_code == 404  # noqa: SLF001


@pytest.mark.parametrize("status_code", [403, 503])
def test_fetch_enablement_does_not_cache_other_failures(
    monkeypatch: pytest.MonkeyPatch,
    status_code: int,
) -> None:
    workspace = _make_workspace(monkeypatch)
    calls: list[dict[str, Any]] = []

    def fail(**kwargs: Any) -> Any:  # noqa: ANN401
        calls.append(kwargs)
        raise AirbyteCloudApiError(status_code=status_code)

    monkeypatch.setattr(agents_api_util, "get_cloud_connector_enablement", fail)
    source = _seed_source(workspace, "source-1", "GitHub Issues")

    for _ in range(2):
        with pytest.raises(AirbyteCloudApiError):
            source._fetch_enablement()  # noqa: SLF001
    assert len(calls) == 2
    assert source._enablement_error is None  # noqa: SLF001


@pytest.mark.parametrize("status_code", [403, 404])
def test_docs_probe_not_enabled_handling_unchanged(
    monkeypatch: pytest.MonkeyPatch,
    status_code: int,
) -> None:
    """The skills-docs probe still reads a 403 or 404 as "not enabled", with a warning."""
    workspace = _make_workspace(monkeypatch)

    def fail(**_: Any) -> Any:  # noqa: ANN401
        raise AirbyteCloudApiError(status_code=status_code)

    monkeypatch.setattr(agents_api_util, "read_cloud_skill_docs", fail)
    source = _seed_source(workspace, "source-1", "GitHub Issues")
    warnings: list[str] = []

    assert source._context_layer_inspect(warnings=warnings) is None  # noqa: SLF001
    assert len(warnings) == 1
    assert "docs lookup failed" in warnings[0]


def test_read_agent_skill_docs_translates_disabled_access(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workspace = _make_workspace(monkeypatch)
    _patch_context_layer(monkeypatch)
    source = _seed_source(workspace, "source-1", "GitHub Issues")
    cloud_error = AirbyteCloudApiError(status_code=403)

    def fail_read_docs(**_: Any) -> Any:  # noqa: ANN401
        raise cloud_error

    monkeypatch.setattr(agents_api_util, "read_cloud_skill_docs", fail_read_docs)
    with _patch_direct_access(enabled=False):
        with pytest.raises(AirbyteExternalAccessNotEnabledError) as exc_info:
            source.read_agent_skill_docs()

    assert exc_info.value.connector_id == "source-1"
    assert (
        exc_info.value.enablement_url
        == f"{source.connector_url}/enable-direct-access?skip-consent-screen=false"
    )


def test_read_agent_skill_docs_propagates_cloud_error_when_enabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workspace = _make_workspace(monkeypatch)
    _patch_context_layer(monkeypatch)
    source = _seed_source(workspace, "source-1", "GitHub Issues")
    cloud_error = AirbyteCloudApiError(status_code=403)

    def fail_read_docs(**_: Any) -> Any:  # noqa: ANN401
        raise cloud_error

    monkeypatch.setattr(agents_api_util, "read_cloud_skill_docs", fail_read_docs)
    with _patch_direct_access(enabled=True):
        with pytest.raises(AirbyteCloudApiError) as exc_info:
            source.read_agent_skill_docs()

    assert exc_info.value is cloud_error
    assert not isinstance(exc_info.value, AirbyteExternalAccessNotEnabledError)


def test_read_agent_skill_docs_without_context_layer_skips_docs_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workspace = _make_workspace(monkeypatch)
    _patch_context_layer(monkeypatch, available=False)
    source = _seed_source(workspace, "source-1", "GitHub Issues")
    calls: list[dict[str, Any]] = []

    def read_docs(**kwargs: Any) -> dict[str, Any]:
        calls.append(kwargs)
        return {}

    monkeypatch.setattr(agents_api_util, "read_cloud_skill_docs", read_docs)

    with pytest.raises(AirbyteExternalAccessNotEnabledError) as exc_info:
        source.read_agent_skill_docs()

    assert exc_info.value.connector_id == "source-1"
    assert exc_info.value.enablement_url is None
    assert calls == []


def test_read_agent_skill_docs_uses_source_skill_id_and_section(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workspace = _make_workspace(monkeypatch)
    _patch_context_layer(monkeypatch)
    source = _seed_source(workspace, "source-1", "GitHub Issues")
    calls: list[dict[str, Any]] = []

    def read_docs(**kwargs: Any) -> dict[str, Any]:
        calls.append(kwargs)
        return {
            "metadata": {
                "id": "connector-source:source-1",
                "kind": "connector_source",
                "title": "GitHub Issues",
            },
            "content": [],
        }

    monkeypatch.setattr(agents_api_util, "read_cloud_skill_docs", read_docs)

    docs = source.read_agent_skill_docs(section="actions.issues.list")

    assert docs.metadata.id == "connector-source:source-1"
    assert calls[0]["skill_id"] == "connector-source:source-1"
    assert calls[0]["section"] == "actions.issues.list"


_BACKFILL_RESPONSE = {
    "streams": [
        {
            "stream_name": "issues",
            "outcome": "requested",
            "run_id": "run-1",
            "backfill": {
                "id": "backfill-1",
                "stream_name": "issues",
                "connection_id": "connection-1",
                "source_id": "source-1",
                "destination_id": "destination-1",
                "workspace_id": "workspace-id",
                "requested_at": "2026-10-16T12:00:00Z",
                "started_at": None,
                "completed_at": None,
                "failed_at": None,
                "cancel_requested_at": None,
                "cancelled_at": None,
                "expected_total_rows": None,
                "error": None,
            },
        },
        {
            "stream_name": "users",
            "outcome": "running",
            "run_id": "run-0",
            "backfill": {
                "id": "backfill-0",
                "stream_name": "users",
                "source_id": "source-1",
                "workspace_id": "workspace-id",
                "started_at": "2026-10-16T11:00:00Z",
                "expected_total_rows": 1200,
            },
        },
    ]
}


@pytest.mark.parametrize(
    ("kwargs", "expected_body"),
    [
        pytest.param({}, {}, id="all_streams_whole_history"),
        pytest.param(
            {
                "streams": ["issues", "users"],
                "backfill_start_time": datetime(2026, 1, 1, tzinfo=timezone.utc),
            },
            {"streams": ["issues", "users"], "start_time": "2026-01-01T00:00:00+00:00"},
            id="streams_and_start_time",
        ),
        pytest.param(
            {
                "backfill_start_time": datetime(
                    2026, 1, 1, 9, tzinfo=timezone(timedelta(hours=2))
                )
            },
            {"start_time": "2026-01-01T09:00:00+02:00"},
            id="start_time_keeps_offset",
        ),
    ],
)
def test_request_search_index_backfill_request_shape(
    monkeypatch: pytest.MonkeyPatch,
    kwargs: dict[str, Any],
    expected_body: dict[str, Any],
) -> None:
    """The request posts to the Config API backfill route with Cloud's field names."""
    workspace = _make_workspace(monkeypatch)
    _patch_context_layer(monkeypatch)
    calls = _patch_search(monkeypatch, _BACKFILL_RESPONSE)
    connection = CloudConnection(workspace=workspace, connection_id=CONNECTION_ID)

    connection.request_search_index_backfill(**kwargs)

    assert len(calls) == 1
    assert calls[0]["method"] == "POST"
    assert calls[0]["url"].endswith(f"/api/v1/connections/{CONNECTION_ID}/backfill")
    assert calls[0]["json"] == expected_body


def test_request_search_index_backfill_parses_response(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workspace = _make_workspace(monkeypatch)
    _patch_context_layer(monkeypatch)
    _patch_search(monkeypatch, _BACKFILL_RESPONSE)
    connection = CloudConnection(workspace=workspace, connection_id=CONNECTION_ID)

    result = connection.request_search_index_backfill(streams=["issues", "users"])

    assert isinstance(result, ExternalSearchBackfillRequestResult)
    assert [(s.stream_name, s.outcome) for s in result.streams] == [
        ("issues", "requested"),
        ("users", "running"),
    ]
    requested = result.streams[0].backfill
    assert requested.connection_id == "connection-1"
    assert requested.requested_at == datetime(2026, 10, 16, 12, tzinfo=timezone.utc)
    assert requested.error is None
    running = result.streams[1].backfill
    assert running.connection_id is None
    assert running.expected_total_rows == 1200


def test_request_search_index_backfill_rejects_naive_start_time(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cloud requires an RFC 3339 offset, so a naive time fails before any request."""
    workspace = _make_workspace(monkeypatch)
    _patch_context_layer(monkeypatch)
    calls = _patch_search(monkeypatch, _BACKFILL_RESPONSE)
    connection = CloudConnection(workspace=workspace, connection_id="connection-1")

    with pytest.raises(AirbyteLibInputError, match="timezone"):
        connection.request_search_index_backfill(
            backfill_start_time=datetime(2026, 1, 1)
        )

    assert calls == []


@pytest.mark.parametrize(
    "payload",
    [
        pytest.param({}, id="missing_streams"),
        pytest.param({"streams": [{"stream_name": "issues"}]}, id="missing_backfill"),
    ],
)
def test_request_search_index_backfill_rejects_malformed_response(
    monkeypatch: pytest.MonkeyPatch,
    payload: dict[str, Any],
) -> None:
    workspace = _make_workspace(monkeypatch)
    _patch_context_layer(monkeypatch)
    _patch_search(monkeypatch, payload)
    connection = CloudConnection(workspace=workspace, connection_id=CONNECTION_ID)

    with pytest.raises(AirbyteCloudError, match="Malformed Airbyte Cloud backfill"):
        connection.request_search_index_backfill()


def test_request_search_index_backfill_requires_context_layer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workspace = _make_workspace(monkeypatch)
    _patch_context_layer(monkeypatch, available=False)
    calls = _patch_search(monkeypatch, _BACKFILL_RESPONSE)
    connection = CloudConnection(workspace=workspace, connection_id=CONNECTION_ID)

    with pytest.raises(AirbyteAgentsUnavailableError):
        connection.request_search_index_backfill()

    assert calls == []


def test_search_status_parses_failed_backfill() -> None:
    """Cloud reports a failed run's status and `failed_at`."""
    result = ExternalSearchStatusResult.model_validate({
        "sources": [
            {
                "source_id": "source-1",
                "destination_id": "destination-1",
                "connection_id": "connection-1",
                "streams": [
                    {
                        "name": "issues",
                        "namespace": None,
                        "backfill": {
                            "backfill_start_time": "2026-01-01T00:00:00Z",
                            "expected_total_records": 0,
                            "collected_records": 0,
                            "indexed_records": 0,
                            "started_at": "2026-10-16T11:00:00Z",
                            "completed_at": None,
                            "failed_at": "2026-10-16T11:05:00Z",
                            "cancelled_at": None,
                            "status": "failed",
                        },
                        "indexes": [],
                    }
                ],
            }
        ]
    })

    backfill = result.sources[0].streams[0].backfill
    assert backfill is not None
    assert backfill.status == "failed"
    assert backfill.failed_at == datetime(2026, 10, 16, 11, 5, tzinfo=timezone.utc)
    assert backfill.cancelled_at is None
    assert backfill.completed_at is None


@pytest.mark.parametrize(
    ("function", "parameter", "kwargs"),
    [
        pytest.param(
            agents_api_util.execute_cloud_connector_action,
            "connector_id",
            {"connector_type": ConnectorType.SOURCE, "request_body": {}},
            id="execute_cloud_connector_action",
        ),
        pytest.param(
            agents_api_util.execute_cloud_connector_search,
            "connector_id",
            {"connector_type": ConnectorType.SOURCE, "request_body": {}},
            id="execute_cloud_connector_search",
        ),
        pytest.param(
            agents_api_util.get_cloud_connector_search_status,
            "connector_id",
            {"connector_type": ConnectorType.SOURCE},
            id="get_cloud_connector_search_status",
        ),
        pytest.param(
            agents_api_util.get_cloud_connector_enablement,
            "connector_id",
            {"connector_type": ConnectorType.SOURCE},
            id="get_cloud_connector_enablement",
        ),
        pytest.param(
            agents_api_util.request_cloud_connection_search_index_backfill,
            "connection_id",
            {"request_body": {}},
            id="request_cloud_connection_search_index_backfill",
        ),
        pytest.param(
            agents_api_util.read_cloud_skill_docs,
            "workspace_id",
            {"skill_id": "skill"},
            id="read_cloud_skill_docs",
        ),
    ],
)
def test_cloud_agent_requests_validate_resource_ids(
    monkeypatch: pytest.MonkeyPatch,
    function: Any,
    parameter: str,
    kwargs: dict[str, Any],
) -> None:
    """Each Cloud agent request rejects a non-UUID resource ID before any HTTP call."""
    monkeypatch.setattr(
        requests, "request", Mock(side_effect=AssertionError("Unexpected HTTP call"))
    )

    with pytest.raises(AirbyteLibInputError, match=f"`{parameter}` must be a UUID."):
        function(
            **kwargs,
            **{parameter: "not-a-uuid"},
            credentials=_AirbyteCredentials.from_auth(bearer_token="token"),
        )
