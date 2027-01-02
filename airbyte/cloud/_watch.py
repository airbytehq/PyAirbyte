# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
"""Typed client for the local Airbyte Watch Config API."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from datetime import datetime  # noqa: TC003
from enum import StrEnum
from http import HTTPStatus
from typing import Annotated, Literal, TypeVar
from urllib.parse import urlsplit
from uuid import UUID  # noqa: TC003

import requests
from pydantic import BaseModel, ConfigDict, Field, StringConstraints, ValidationError
from pydantic.alias_generators import to_camel

from airbyte._util import api_util
from airbyte.cloud.client import CloudClient
from airbyte.exceptions import AirbyteLibInputError, AirbyteMCPError
from airbyte.secrets.base import SecretString


_WATCH_TIMEOUT = (3.0, 15.0)
_LOOPBACK_AUTHORITY = re.compile(r"(?:localhost|127\.0\.0\.1|\[::1\])(?::[0-9]+)?", re.IGNORECASE)

WatchActionType = Literal["WEBHOOK", "A2A_AGENT", "SLACK", "OPENAI_AGENT", "ANTHROPIC_AGENT"]
WatchName = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=100)]
WatchThreshold = Annotated[int, Field(strict=True, ge=1, le=365)]
_ScheduleInterval = Annotated[int, Field(strict=True, ge=30, le=86400)]


class _WatchModel(BaseModel):
    model_config = ConfigDict(alias_generator=to_camel, strict=True)


class WatchTriggerSettings(_WatchModel):
    """Schedule and post-sync settings for a new Watch."""

    model_config = ConfigDict(populate_by_name=True, strict=False, extra="forbid")

    schedule_enabled: Annotated[bool, Field(strict=True)] | None = None
    schedule_interval_seconds: _ScheduleInterval | None = None
    post_sync_connection_id: UUID | None = None


class WatchTriggerConfig(_WatchModel):
    """Configured triggers and the server-derived inbound webhook status."""

    schedule_enabled: bool
    schedule_interval_seconds: _ScheduleInterval
    post_sync_connection_id: UUID | None = None
    inbound_webhook_enabled: bool


class WatchActionConfig(_WatchModel):
    """Delivery action for a Watch."""

    model_config = ConfigDict(populate_by_name=True)

    action_type: WatchActionType
    agent_endpoint_url: str | None = None
    agent_prompt_template: str | None = None
    slack_webhook_url: str | None = None
    agent_id: str | None = None
    agent_environment_id: str | None = None


class WatchSummary(_WatchModel):
    """Configuration and lifecycle state of a Watch."""

    watch_id: UUID
    workspace_id: UUID
    name: WatchName
    threshold_days: WatchThreshold
    status: Literal["DRAFT", "ACTIVE"]
    silent_trial: bool
    triggers: WatchTriggerConfig
    created_at: datetime
    last_evaluated_at: datetime | None = None
    action: WatchActionConfig | None = None


class WatchMatch(_WatchModel):
    """An order that meets the Watch threshold."""

    order_id: str
    delay_days: int


class WatchSnapshot(_WatchModel):
    """The matches observed by a Watch evaluation."""

    evaluated_at: datetime
    matches: Annotated[list[WatchMatch], Field(max_length=100)]


class WatchEvidence(_WatchModel):
    """The threshold and observed delays for a transition."""

    previous_delay_days: int | None = None
    current_delay_days: int | None = None
    threshold_days: WatchThreshold


class WatchEvent(_WatchModel):
    """A Watch lifecycle or evaluation event."""

    event_id: UUID
    occurred_at: datetime
    trigger: Literal["ACTIVATE", "MANUAL", "SCHEDULED", "POST_SYNC", "WEBHOOK"]
    kind: Literal["BASELINE", "ENTERED", "EXITED", "EVALUATION_FAILED"]
    order_id: str | None = None
    evidence: WatchEvidence | None = None
    delivery: Literal["NOT_APPLICABLE", "SUPPRESSED", "PENDING", "SENT", "FAILED"]
    error_category: Annotated[str, Field(pattern=r"^[A-Za-z][A-Za-z0-9_-]{0,63}$")] | None = None


class WatchDetail(WatchSummary):
    """A Watch with its latest snapshot and recent events."""

    snapshot: WatchSnapshot | None = None
    events: Annotated[list[WatchEvent], Field(max_length=50)]


class WatchErrorCategory(StrEnum):
    """Safe categories for Watch API failures."""

    INVALID_INPUT = "invalid_input"
    UNAUTHENTICATED = "unauthenticated"
    FORBIDDEN = "forbidden"
    NOT_FOUND = "not_found"
    CONFLICT = "conflict"
    EVALUATION_UNAVAILABLE = "evaluation_unavailable"
    REDIRECT = "redirect"
    TIMEOUT = "timeout"
    INVALID_JSON = "invalid_json"
    INVALID_RESPONSE = "invalid_response"
    CONNECTION_FAILED = "connection_failed"
    UNEXPECTED_STATUS = "unexpected_status"


_STATUS_CATEGORIES: dict[int, WatchErrorCategory] = {
    HTTPStatus.BAD_REQUEST: WatchErrorCategory.INVALID_INPUT,
    HTTPStatus.UNAUTHORIZED: WatchErrorCategory.UNAUTHENTICATED,
    HTTPStatus.FORBIDDEN: WatchErrorCategory.FORBIDDEN,
    HTTPStatus.NOT_FOUND: WatchErrorCategory.NOT_FOUND,
    HTTPStatus.CONFLICT: WatchErrorCategory.CONFLICT,
    HTTPStatus.SERVICE_UNAVAILABLE: WatchErrorCategory.EVALUATION_UNAVAILABLE,
}
_ERROR_MESSAGES = {
    WatchErrorCategory.INVALID_INPUT: "The Watch API rejected the request. Check the Watch fields.",
    WatchErrorCategory.UNAUTHENTICATED: (
        "The Watch API requires valid authentication. Check the local Airbyte credentials."
    ),
    WatchErrorCategory.FORBIDDEN: (
        "The Watch API denied access. Check your role in the selected workspace."
    ),
    WatchErrorCategory.NOT_FOUND: (
        "The Watch API, workspace, or Watch was not found. Check that Watch is enabled locally "
        "and that the workspace and Watch IDs are correct."
    ),
    WatchErrorCategory.CONFLICT: (
        "The Watch API rejected the request because of the Watch state or workspace limit."
    ),
    WatchErrorCategory.EVALUATION_UNAVAILABLE: "The Watch evaluation is unavailable.",
    WatchErrorCategory.REDIRECT: "The local Watch API returned a redirect, which is not allowed.",
    WatchErrorCategory.TIMEOUT: "The local Watch API request timed out.",
    WatchErrorCategory.INVALID_JSON: "The local Watch API did not return valid JSON.",
    WatchErrorCategory.INVALID_RESPONSE: "The local Watch API returned an invalid response.",
    WatchErrorCategory.CONNECTION_FAILED: "The local Watch API could not be reached.",
    WatchErrorCategory.UNEXPECTED_STATUS: "The local Watch API returned an unexpected status.",
}


@dataclass
class WatchError(AirbyteMCPError):
    """A Watch request failed without exposing upstream error content."""

    category: WatchErrorCategory = WatchErrorCategory.UNEXPECTED_STATUS

    def get_message(self) -> str:
        """Return a fixed message for the Watch error category."""
        return super().get_message() if self.message else _ERROR_MESSAGES[self.category]


def _is_loopback_root(root: str) -> bool:
    if any(char.isspace() for char in root) or any(char in root for char in "\\?#"):
        return False
    try:
        url = urlsplit(root)
        port = url.port
    except ValueError:
        return False
    return (
        url.scheme in {"http", "https"}
        and _LOOPBACK_AUTHORITY.fullmatch(url.netloc) is not None
        and (port is None or port > 0)
    )


def _local_config_root(
    *,
    transport: str | None,
    api_root: str,
    config_api_root: str | None,
) -> str:
    if os.getenv("AIRBYTE_WATCH_MCP_ENABLED") != "1" or transport != "stdio":
        raise AirbyteLibInputError(
            message="Watch tools require stdio and AIRBYTE_WATCH_MCP_ENABLED=1.",
        )
    root = None
    if _is_loopback_root(api_root):
        try:
            root = api_util.get_config_api_root(api_root, config_api_root=config_api_root)
        except NotImplementedError:
            raise AirbyteLibInputError(
                message="The local Watch Config API URL could not be resolved.",
                guidance="Set AIRBYTE_CLOUD_CONFIG_API_URL to the loopback Config API URL.",
            ) from None
    if root is None or not _is_loopback_root(root):
        raise AirbyteLibInputError(
            message="Watch tools require loopback Public and Config API URLs.",
            guidance="Configure both URLs with localhost, 127.0.0.1, or [::1].",
        )
    return root


_ResponseT = TypeVar("_ResponseT", bound=BaseModel)


def _post(
    session: requests.Session,
    *,
    url: str,
    body: dict[str, object],
    headers: dict[str, str],
    response_model: type[_ResponseT],
    expected_status: HTTPStatus = HTTPStatus.OK,
) -> _ResponseT:
    try:
        response = session.post(
            url, json=body, headers=headers, timeout=_WATCH_TIMEOUT, allow_redirects=False
        )
    except requests.Timeout:
        category = WatchErrorCategory.TIMEOUT
    except (requests.RequestException, UnicodeError):
        category = WatchErrorCategory.CONNECTION_FAILED
    else:
        if response.status_code == expected_status:
            try:
                return response_model.model_validate_json(response.content)
            except ValidationError as error:
                category = (
                    WatchErrorCategory.INVALID_JSON
                    if error.errors(include_input=False)[0]["type"] == "json_invalid"
                    else WatchErrorCategory.INVALID_RESPONSE
                )
        elif HTTPStatus.MULTIPLE_CHOICES <= response.status_code < HTTPStatus.BAD_REQUEST:
            category = WatchErrorCategory.REDIRECT
        else:
            category = _STATUS_CATEGORIES.get(
                response.status_code, WatchErrorCategory.UNEXPECTED_STATUS
            )
    raise WatchError(category=category) from None


class _AccessToken(BaseModel):
    access_token: Annotated[str, Field(strict=True, min_length=1)]


class WatchClient:
    """Send workspace-scoped Watch requests to an opted-in local server."""

    def __init__(
        self,
        *,
        transport: str | None,
        api_root: str,
        config_api_root: str | None,
        workspace_id: UUID,
        bearer_token: str | None,
        client_id: str | None,
        client_secret: str | None,
    ) -> None:
        self._config_root = _local_config_root(
            transport=transport, api_root=api_root, config_api_root=config_api_root
        )
        self._cloud = CloudClient(
            public_api_root=api_root,
            config_api_root=self._config_root,
            workspace_id=str(workspace_id),
            bearer_token=bearer_token,
            client_id=client_id,
            client_secret=client_secret,
        )
        self._workspace_id = workspace_id

    def _bearer_token(self, session: requests.Session) -> SecretString:
        if self._cloud.bearer_token is not None:
            return self._cloud.bearer_token
        response = _post(
            session,
            url=self._cloud.public_api_root.rstrip("/") + "/applications/token",
            body={
                "grant-type": "client_credentials",
                "client_id": self._cloud.client_id,
                "client_secret": self._cloud.client_secret,
            },
            headers={"Content-Type": "application/json"},
            response_model=_AccessToken,
        )
        return SecretString(response.access_token)

    def _request(
        self,
        verb: Literal["create", "preview", "activate", "get"],
        body: dict[str, object],
        response_model: type[_ResponseT],
    ) -> _ResponseT:
        with requests.Session() as session:
            session.trust_env = False
            headers = api_util._config_api_headers(  # noqa: SLF001
                api_root=self._cloud.public_api_root,
                bearer_token=self._bearer_token(session),
                client_id=None,
                client_secret=None,
            )
            return _post(
                session,
                url=f"{self._config_root}/watches/{verb}",
                body={"workspaceId": str(self._workspace_id), **body},
                headers=headers,
                response_model=response_model,
                expected_status=HTTPStatus.CREATED if verb == "create" else HTTPStatus.OK,
            )

    def create(  # noqa: PLR0913  # Explicit arguments mirror the MCP tool schema.
        self,
        *,
        name: WatchName,
        threshold_days: WatchThreshold,
        triggers: WatchTriggerSettings | None,
        action_type: WatchActionType | None = None,
        agent_endpoint_url: str | None = None,
        agent_prompt_template: str | None = None,
        slack_webhook_url: str | None = None,
        agent_id: str | None = None,
        agent_environment_id: str | None = None,
    ) -> WatchSummary:
        """Create a silent draft Watch without evaluating it."""
        body: dict[str, object] = {"name": name, "thresholdDays": threshold_days}
        if triggers is not None:
            body["triggers"] = triggers.model_dump(mode="json", by_alias=True, exclude_none=True)
        if any(
            value is not None
            for value in (
                action_type,
                agent_endpoint_url,
                agent_prompt_template,
                slack_webhook_url,
                agent_id,
                agent_environment_id,
            )
        ):
            action = WatchActionConfig(
                action_type=action_type if action_type is not None else "WEBHOOK",
                agent_endpoint_url=agent_endpoint_url,
                agent_prompt_template=agent_prompt_template,
                slack_webhook_url=slack_webhook_url,
                agent_id=agent_id,
                agent_environment_id=agent_environment_id,
            )
            body["action"] = action.model_dump(mode="json", by_alias=True, exclude_none=True)
        return self._request("create", body, WatchSummary)

    def preview(
        self, *, watch_id: UUID | None, threshold_days: WatchThreshold | None
    ) -> WatchSnapshot:
        """Evaluate a saved Watch or inline threshold without recording any changes."""
        if watch_id is None and threshold_days is None:
            raise AirbyteLibInputError(
                message="A Watch preview needs a watch_id or threshold_days.",
                guidance="Select a saved Watch or provide an inline threshold (1 to 365 days).",
            )
        body: dict[str, object] = {}
        if watch_id is not None:
            body["watchId"] = str(watch_id)
        if threshold_days is not None:
            body["thresholdDays"] = threshold_days
        return self._request("preview", body, WatchSnapshot)

    def activate(self, *, watch_id: UUID) -> WatchDetail:
        """Activate a Watch and capture its baseline without sending webhooks."""
        return self._request("activate", {"watchId": str(watch_id)}, WatchDetail)

    def get(self, *, watch_id: UUID) -> WatchDetail:
        """Read a Watch, its latest snapshot, and recent events without evaluating it."""
        return self._request("get", {"watchId": str(watch_id)}, WatchDetail)
