# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
"""Tests for the Watch Config API adapter."""

import json
from uuid import UUID

import pytest
import requests
import responses
from airbyte.cloud import _watch
from airbyte.cloud.client import CloudClient
from airbyte.exceptions import AirbyteLibInputError
from airbyte.mcp._error_handling import format_user_facing_error
from responses import matchers

_PUBLIC_ROOT = "http://127.0.0.1:8000/api/public/v1"
_CONFIG_ROOT = "http://127.0.0.1:8000/api/v1"
_WORKSPACE_ID = UUID("cee98abd-db05-4abf-97ac-d3c3c18b848d")
_WATCH_ID = UUID("a9e99a2b-29be-41cb-8b8d-3ec69674385e")
_TIMESTAMP = "2026-12-01T10:00:00Z"
_SUMMARY = {
    "watchId": str(_WATCH_ID),
    "workspaceId": str(_WORKSPACE_ID),
    "name": "Late orders",
    "thresholdDays": 3,
    "status": "DRAFT",
    "silentTrial": True,
    "triggers": {
        "scheduleEnabled": False,
        "scheduleIntervalSeconds": 30,
        "inboundWebhookEnabled": False,
    },
    "createdAt": _TIMESTAMP,
}


def _client(
    *,
    transport: str | None = "stdio",
    api_root: str = _PUBLIC_ROOT,
    config_api_root: str | None = _CONFIG_ROOT,
) -> _watch.WatchClient:
    return _watch.WatchClient(
        transport=transport,
        workspace_id=_WORKSPACE_ID,
        cloud_client=CloudClient(
            public_api_root=api_root,
            config_api_root=config_api_root,
            bearer_token="test-token",
        ),
    )


@pytest.fixture
def watch_client(monkeypatch: pytest.MonkeyPatch) -> _watch.WatchClient:
    monkeypatch.setenv("AIRBYTE_WATCH_MCP_ENABLED", "1")
    return _client()


@pytest.mark.parametrize(
    ("transport", "flag", "api_root", "config_api_root"),
    [
        ("stdio", None, _PUBLIC_ROOT, _CONFIG_ROOT),
        ("stdio", "true", _PUBLIC_ROOT, _CONFIG_ROOT),
        (None, "1", _PUBLIC_ROOT, _CONFIG_ROOT),
        ("http", "1", _PUBLIC_ROOT, _CONFIG_ROOT),
        ("sse", "1", _PUBLIC_ROOT, _CONFIG_ROOT),
        ("stdio", "1", "https://example.com/api/public/v1", _CONFIG_ROOT),
        ("stdio", "1", _PUBLIC_ROOT, "https://example.com/api/v1"),
        ("stdio", "1", _PUBLIC_ROOT, "http://localhost.example.com/api/v1"),
        ("stdio", "1", _PUBLIC_ROOT, "http://example.com@localhost/api/v1"),
        ("stdio", "1", _PUBLIC_ROOT, "http://localhost:99999/api/v1"),
        ("stdio", "1", _PUBLIC_ROOT, "http://[::2]/api/v1"),
    ],
)
def test_watch_rejects_nonlocal_config(
    monkeypatch: pytest.MonkeyPatch,
    transport: str | None,
    flag: str | None,
    api_root: str,
    config_api_root: str,
) -> None:
    if flag is None:
        monkeypatch.delenv("AIRBYTE_WATCH_MCP_ENABLED", raising=False)
    else:
        monkeypatch.setenv("AIRBYTE_WATCH_MCP_ENABLED", flag)
    with pytest.raises(AirbyteLibInputError, match="Watch tools require"):
        _client(transport=transport, api_root=api_root, config_api_root=config_api_root)


@pytest.mark.parametrize("host", ["127.0.0.1", "localhost", "[::1]"])
@responses.activate
def test_watch_accepts_loopback_and_infers_config_root(
    monkeypatch: pytest.MonkeyPatch, host: str
) -> None:
    monkeypatch.setenv("AIRBYTE_WATCH_MCP_ENABLED", "1")
    monkeypatch.delenv("AIRBYTE_CLOUD_CONFIG_API_URL", raising=False)
    responses.post(
        f"http://{host}:8000/api/v1/watches/get", json={**_SUMMARY, "events": []}
    )
    client = _client(api_root=f"http://{host}:8000/api/public/v1", config_api_root=None)
    assert client.get(watch_id=_WATCH_ID).watch_id == _WATCH_ID


@responses.activate
def test_watch_posts_all_four_contracts(watch_client: _watch.WatchClient) -> None:
    snapshot = {
        "evaluatedAt": _TIMESTAMP,
        "matches": [{"orderId": "101", "delayDays": 4}],
    }
    detail = {
        **_SUMMARY,
        "status": "ACTIVE",
        "snapshot": snapshot,
        "events": [
            {
                "eventId": "953a8a15-f02d-4faa-b38c-3c8e670c1067",
                "occurredAt": _TIMESTAMP,
                "trigger": "ACTIVATE",
                "kind": "BASELINE",
                "delivery": "NOT_APPLICABLE",
            }
        ],
        "shareToken": "unexpected-private-field",
    }
    for route, body, payload, status in (
        (
            "create",
            {
                "name": "Late orders",
                "thresholdDays": 3,
                "triggers": {
                    "scheduleEnabled": True,
                    "postSyncConnectionId": str(_WATCH_ID),
                },
            },
            _SUMMARY,
            201,
        ),
        ("preview", {"thresholdDays": 3}, {**snapshot, "matches": []}, 200),
        ("preview", {"watchId": str(_WATCH_ID), "thresholdDays": 3}, snapshot, 200),
        ("preview", {"watchId": str(_WATCH_ID)}, snapshot, 200),
        ("activate", {"watchId": str(_WATCH_ID)}, detail, 200),
        ("get", {"watchId": str(_WATCH_ID)}, {**_SUMMARY, "events": []}, 200),
    ):
        responses.post(
            f"{_CONFIG_ROOT}/watches/{route}",
            json=payload,
            status=status,
            match=[
                matchers.json_params_matcher({
                    "workspaceId": str(_WORKSPACE_ID),
                    **body,
                }),
                matchers.header_matcher({"Authorization": "Bearer test-token"}),
            ],
        )

    draft = watch_client.create(
        name="Late orders",
        threshold_days=3,
        triggers=_watch.WatchTriggerSettings(
            schedule_enabled=True, post_sync_connection_id=_WATCH_ID
        ),
    )
    assert draft.status == "DRAFT" and draft.silent_trial
    assert draft.action is None
    assert not watch_client.preview(watch_id=None, threshold_days=3).matches
    assert (
        watch_client.preview(watch_id=_WATCH_ID, threshold_days=3).matches[0].delay_days
        == 4
    )
    assert (
        watch_client.preview(watch_id=_WATCH_ID, threshold_days=None)
        .matches[0]
        .order_id
        == "101"
    )
    active = watch_client.activate(watch_id=_WATCH_ID)
    assert active.status == "ACTIVE" and active.snapshot is not None
    assert active.events[0].kind == "BASELINE"
    assert "unexpected-private-field" not in active.model_dump_json()
    inspected = watch_client.get(watch_id=_WATCH_ID)
    assert inspected.snapshot is None and not inspected.events
    assert inspected.action is None


@pytest.mark.parametrize(
    (
        "action_type",
        "agent_endpoint_url",
        "agent_prompt_template",
        "slack_webhook_url",
        "agent_id",
        "agent_environment_id",
        "expected_action",
    ),
    [
        ("WEBHOOK", None, None, None, None, None, {"actionType": "WEBHOOK"}),
        (
            "A2A_AGENT",
            "https://agent.example.invalid/a2a",
            "Summarize the change.",
            None,
            None,
            None,
            {
                "actionType": "A2A_AGENT",
                "agentEndpointUrl": "https://agent.example.invalid/a2a",
                "agentPromptTemplate": "Summarize the change.",
            },
        ),
        (
            None,
            None,
            "Summarize the change.",
            None,
            None,
            None,
            {"actionType": "WEBHOOK", "agentPromptTemplate": "Summarize the change."},
        ),
        (
            "SLACK",
            None,
            None,
            "https://slack.example.invalid/incoming",
            None,
            None,
            {
                "actionType": "SLACK",
                "slackWebhookUrl": "https://slack.example.invalid/incoming",
            },
        ),
        ("SLACK", None, None, None, None, None, {"actionType": "SLACK"}),
        (
            "OPENAI_AGENT",
            None,
            None,
            None,
            "openai-test-agent",
            "openai-test-environment",
            {
                "actionType": "OPENAI_AGENT",
                "agentId": "openai-test-agent",
                "agentEnvironmentId": "openai-test-environment",
            },
        ),
        (
            "ANTHROPIC_AGENT",
            None,
            None,
            None,
            "anthropic-test-agent",
            "anthropic-test-environment",
            {
                "actionType": "ANTHROPIC_AGENT",
                "agentId": "anthropic-test-agent",
                "agentEnvironmentId": "anthropic-test-environment",
            },
        ),
    ],
)
@responses.activate
def test_watch_create_action_round_trips(
    watch_client: _watch.WatchClient,
    action_type: _watch.WatchActionType | None,
    agent_endpoint_url: str | None,
    agent_prompt_template: str | None,
    slack_webhook_url: str | None,
    agent_id: str | None,
    agent_environment_id: str | None,
    expected_action: dict[str, str],
) -> None:
    response = {**_SUMMARY, "action": expected_action}
    responses.post(
        f"{_CONFIG_ROOT}/watches/create",
        json=response,
        status=201,
        match=[
            matchers.json_params_matcher({
                "workspaceId": str(_WORKSPACE_ID),
                "name": "Late orders",
                "thresholdDays": 3,
                "action": expected_action,
            })
        ],
    )
    responses.post(f"{_CONFIG_ROOT}/watches/get", json={**response, "events": []})
    draft = watch_client.create(
        name="Late orders",
        threshold_days=3,
        triggers=None,
        action_type=action_type,
        agent_endpoint_url=agent_endpoint_url,
        agent_prompt_template=agent_prompt_template,
        slack_webhook_url=slack_webhook_url,
        agent_id=agent_id,
        agent_environment_id=agent_environment_id,
    )
    assert draft.action is not None
    assert draft.action.model_dump(by_alias=True, exclude_none=True) == expected_action
    assert watch_client.get(watch_id=_WATCH_ID).action == draft.action


@responses.activate
def test_watch_rejects_an_invalid_action_in_the_response(
    watch_client: _watch.WatchClient,
) -> None:
    responses.post(
        f"{_CONFIG_ROOT}/watches/get",
        json={**_SUMMARY, "action": {"actionType": "unexpected-action"}, "events": []},
    )
    with pytest.raises(_watch.WatchError) as error:
        watch_client.get(watch_id=_WATCH_ID)
    assert error.value.category == _watch.WatchErrorCategory.INVALID_RESPONSE
    assert "unexpected-action" not in format_user_facing_error(error.value)


def test_preview_requires_a_saved_watch_or_threshold(
    watch_client: _watch.WatchClient,
) -> None:
    with pytest.raises(AirbyteLibInputError, match="watch_id or threshold_days"):
        watch_client.preview(watch_id=None, threshold_days=None)


@responses.activate
def test_watch_disables_proxies_and_never_follows_redirects(
    watch_client: _watch.WatchClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HTTP_PROXY", "http://proxy.example.com:80")
    monkeypatch.setenv("ALL_PROXY", "http://proxy.example.com:80")
    monkeypatch.delenv("NO_PROXY", raising=False)
    post = requests.Session.post

    def check_session(
        session: requests.Session, *args: object, **kwargs: object
    ) -> requests.Response:
        assert session.trust_env is False
        assert kwargs["allow_redirects"] is False
        assert kwargs["timeout"] == (3.0, 15.0)
        return post(session, *args, **kwargs)

    monkeypatch.setattr(requests.Session, "post", check_session)
    redirect = responses.post(
        f"{_CONFIG_ROOT}/watches/get",
        status=307,
        headers={"Location": "https://private-header.invalid"},
        match=[matchers.request_kwargs_matcher({"proxies": {}})],
    )
    with pytest.raises(_watch.WatchError) as error:
        watch_client.get(watch_id=_WATCH_ID)
    assert error.value.category == _watch.WatchErrorCategory.REDIRECT
    assert "private-header" not in format_user_facing_error(error.value)
    assert redirect.call_count == len(responses.calls) == 1


@pytest.mark.parametrize(
    ("status", "category"),
    [
        (400, _watch.WatchErrorCategory.INVALID_INPUT),
        (401, _watch.WatchErrorCategory.UNAUTHENTICATED),
        (403, _watch.WatchErrorCategory.FORBIDDEN),
        (404, _watch.WatchErrorCategory.NOT_FOUND),
        (409, _watch.WatchErrorCategory.CONFLICT),
        (503, _watch.WatchErrorCategory.EVALUATION_UNAVAILABLE),
        (500, _watch.WatchErrorCategory.UNEXPECTED_STATUS),
    ],
)
@responses.activate
def test_watch_maps_status_without_upstream_details(
    watch_client: _watch.WatchClient, status: int, category: _watch.WatchErrorCategory
) -> None:
    responses.post(
        f"{_CONFIG_ROOT}/watches/activate",
        status=status,
        json={"message": "private-body"},
        headers={"X-Private": "private-header"},
    )
    with pytest.raises(_watch.WatchError) as error:
        watch_client.activate(watch_id=_WATCH_ID)
    assert error.value.category == category
    assert error.value.__context__ is None and error.value.__cause__ is None
    assert "private-" not in format_user_facing_error(error.value)


@responses.activate
def test_watch_never_retries_create_after_timeout(
    watch_client: _watch.WatchClient,
) -> None:
    request = responses.post(
        f"{_CONFIG_ROOT}/watches/create", body=requests.Timeout("private-timeout")
    )
    with pytest.raises(_watch.WatchError) as error:
        watch_client.create(name="Late orders", threshold_days=3, triggers=None)
    assert error.value.category == _watch.WatchErrorCategory.TIMEOUT
    assert error.value.__context__ is None and error.value.__cause__ is None
    assert "private-timeout" not in format_user_facing_error(error.value)
    assert request.call_count == 1


@pytest.mark.parametrize(
    ("route", "status", "invalid_response"),
    [
        ("create", 201, {**_SUMMARY, "thresholdDays": "3"}),
        ("preview", 200, {"evaluatedAt": _TIMESTAMP, "matches": [{"orderId": 1}]}),
        ("activate", 200, {**_SUMMARY, "events": None}),
        ("get", 200, {**_SUMMARY, "events": [{"private-body": "abc"}]}),
    ],
)
@pytest.mark.parametrize(
    "response_kind", ["malformed", "empty", "empty_object", "wrong_type"]
)
@responses.activate
def test_watch_validates_every_success_response(
    watch_client: _watch.WatchClient,
    route: str,
    status: int,
    invalid_response: dict[str, object],
    response_kind: str,
) -> None:
    responses.post(
        f"{_CONFIG_ROOT}/watches/{route}",
        status=status,
        body={
            "malformed": "private-body not JSON",
            "empty": "",
            "empty_object": "{}",
            "wrong_type": json.dumps(invalid_response),
        }[response_kind],
    )
    calls = {
        "create": lambda: watch_client.create(
            name="Late orders", threshold_days=3, triggers=None
        ),
        "preview": lambda: watch_client.preview(
            watch_id=_WATCH_ID, threshold_days=None
        ),
        "activate": lambda: watch_client.activate(watch_id=_WATCH_ID),
        "get": lambda: watch_client.get(watch_id=_WATCH_ID),
    }
    with pytest.raises(_watch.WatchError) as error:
        calls[route]()
    assert error.value.category == (
        _watch.WatchErrorCategory.INVALID_JSON
        if response_kind in {"malformed", "empty"}
        else _watch.WatchErrorCategory.INVALID_RESPONSE
    )
    assert error.value.__context__ is None and error.value.__cause__ is None
    assert "private-body" not in format_user_facing_error(error.value)


@responses.activate
def test_watch_authenticates_application_credentials_on_the_same_local_path(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("AIRBYTE_WATCH_MCP_ENABLED", "1")
    responses.post(
        f"{_PUBLIC_ROOT}/applications/token",
        json={"access_token": "test-token"},
        match=[
            matchers.json_params_matcher({
                "grant-type": "client_credentials",
                "client_id": "test-client-id",
                "client_secret": "test-client-secret",
            }),
            matchers.request_kwargs_matcher({"proxies": {}}),
        ],
    )
    responses.post(
        f"{_CONFIG_ROOT}/watches/get",
        json={**_SUMMARY, "events": []},
        match=[matchers.header_matcher({"Authorization": "Bearer test-token"})],
    )
    client = _watch.WatchClient(
        transport="stdio",
        workspace_id=_WORKSPACE_ID,
        cloud_client=CloudClient(
            public_api_root=_PUBLIC_ROOT,
            config_api_root=_CONFIG_ROOT,
            client_id="test-client-id",
            client_secret="test-client-secret",
        ),
    )
    assert client.get(watch_id=_WATCH_ID).watch_id == _WATCH_ID
