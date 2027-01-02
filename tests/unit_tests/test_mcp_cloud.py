# Copyright (c) 2026 Airbyte, Inc., all rights reserved.
"""Unit tests for Airbyte Cloud MCP tools."""

from __future__ import annotations

import asyncio
import functools
import inspect
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Callable, cast
from unittest.mock import MagicMock

import pytest
import requests
import responses
from airbyte import Destination, Source
from airbyte import logs as ab_logs
from airbyte._direct_connectors import connector_docs
from airbyte._direct_connectors.models import (
    CloudConnectorConnectionInfo,
    DirectAccessGuidance,
    DirectAccessGuidanceIndexEntry,
    DirectAccessGuidanceSection,
    ExternalApiExecuteResult,
    ExternalApiWriteAction,
    ExternalSearchBackfillRequestResult,
    ExternalSearchResult,
    ExternalSearchStatusResult,
    ExternalSearchType,
    _SQL_PASSTHROUGH_DESTINATION_DIALECTS,
)
from airbyte.cloud.connectors import CheckResult, ConnectorFeature, ConnectorType
from airbyte.cloud.models import (
    CloudDefaultContextInfo,
    CloudOrganizationInfo,
    CloudWorkspaceInfo,
    ConnectionSchedule,
    ConnectionStatus,
    JobStatusEnum,
)
from airbyte.constants import (
    MCP_ALLOW_DESTRUCTIVE_TOOLS_ENV_VAR,
    MCP_ALLOW_EXTERNAL_ACCESS_ENV_VAR,
    MCP_ALLOW_PIPELINE_CHANGES_ENV_VAR,
    MCP_DISABLE_DELETE_GUARD_ENV_VAR,
    MCP_INSIDERS_ENV_VAR,
    MCP_LOCAL_DEMO_MODE_ENV_VAR,
    MCP_READONLY_MODE_ENV_VAR,
)
from airbyte.cloud.connector_builder import _models as _builder_models
from airbyte.mcp import _tool_utils
from airbyte.mcp import cloud as cloud_mcp
from airbyte.mcp import connector_builder as connector_builder_mcp
from airbyte.mcp import guidance as guidance_mcp
from airbyte.mcp._arg_resolvers import resolve_list_of_dicts
from airbyte.mcp._error_handling import (
    MCP_TOOL_USER_FACING_ERRORS,
    format_user_facing_error,
)
from airbyte.mcp._policy_middleware import PolicyGuardMiddleware
from airbyte.mcp._tool_utils import _TOOL_POLICIES  # noqa: PLC2701
from airbyte.mcp.cloud import (
    CloudConnectionResult,
    CloudConnectorDetailsResult,
    CloudConnectorResult,
    SyncJobResult,
)
from airbyte.exceptions import (
    AirbyteCloudApiError,
    AirbyteCloudError,
    AirbyteConnectorInUseError,
    AirbyteConnectorNotRegisteredError,
    AirbyteExternalAccessNotEnabledError,
    AirbyteLibInputError,
    AirbyteLocalDemoModeError,
    AirbyteMissingResourceError,
)
from fastmcp import Client, Context, FastMCP
from fastmcp.exceptions import ToolError
from fastmcp_extensions import mcp_server
from fastmcp_extensions.decorators import _REGISTERED_TOOLS  # noqa: PLC2701
from responses import matchers


@dataclass
class _SyncResultLike:
    """Subset of `SyncResult` used by connection status tests."""

    job_id: int
    status: JobStatusEnum
    start_time: datetime
    bytes_synced: int = 0
    records_synced: int = 0
    duration: str | None = None
    last_updated_at: str | None = None
    job_url: str = "https://cloud.airbyte.com/jobs"

    def get_job_status(self) -> JobStatusEnum:
        """Return the configured job status."""
        return self.status

    def is_job_complete(self) -> bool:
        """Return whether the test sync job is complete."""
        return True


@dataclass
class _CloudConnectorLike:
    """Subset of `CloudConnector` used by tested MCP list tools."""

    connector_id: str
    connector_type: ConnectorType
    name: str
    connector_url: str
    enabled_features: frozenset[ConnectorFeature] = frozenset()


@dataclass
class _CheckableConnectorLike:
    """Subset of `CloudConnector` used by connector check tests."""

    connector_id: str
    connector_type: str
    result: CheckResult
    received_raise_on_error: bool | None = None
    received_wait: bool | None = None
    received_wait_timeout: int | None = None
    received_command_id: str | None = None

    def check(
        self,
        *,
        raise_on_error: bool = True,
        wait: bool = True,
        wait_timeout: int = 300,
        command_id: str | None = None,
    ) -> CheckResult:
        """Capture the error handling option and return the configured result."""
        self.received_raise_on_error = raise_on_error
        self.received_wait = wait
        self.received_wait_timeout = wait_timeout
        self.received_command_id = command_id
        return self.result


class _ConnectorCheckWorkspace:
    """Return checkable source and destination test doubles."""

    def __init__(self, result: CheckResult) -> None:
        """Create source and destination test doubles."""
        self.source = _CheckableConnectorLike(
            connector_id="source-id",
            connector_type="source",
            result=result,
        )
        self.destination = _CheckableConnectorLike(
            connector_id="destination-id",
            connector_type="destination",
            result=result,
        )

    def get_source(self, *, source_id: str) -> _CheckableConnectorLike:
        """Return the source test double."""
        assert source_id == self.source.connector_id
        return self.source

    def get_destination(self, *, destination_id: str) -> _CheckableConnectorLike:
        """Return the destination test double."""
        assert destination_id == self.destination.connector_id
        return self.destination

    def get_connector(self, *, connector_id: str) -> _CheckableConnectorLike:
        """Return the untyped connector test double matching the ID."""
        if connector_id == self.source.connector_id:
            return self.source
        assert connector_id == self.destination.connector_id
        return self.destination


@dataclass
class _CloudConnectionLike:
    """Subset of `CloudConnection` used by tested MCP list tools."""

    connection_id: str
    name: str
    connection_url: str
    source_id: str
    destination_id: str
    failed: bool = False

    def get_previous_sync_logs(self, *, limit: int = 20) -> list[_SyncResultLike]:
        """Return one completed sync result for connection status tests."""
        _ = limit
        status = JobStatusEnum.FAILED if self.failed else JobStatusEnum.SUCCEEDED
        return [
            _SyncResultLike(
                job_id=1,
                status=status,
                start_time=datetime(2026, 1, 1, tzinfo=timezone.utc),
            )
        ]


@dataclass
class _CancelableConnectionLike:
    """Subset of `CloudConnection` used by sync cancellation tests."""

    sync_result: _SyncResultLike
    received_job_id: int | None = None

    def cancel_sync(self, *, job_id: int | None = None) -> _SyncResultLike:
        """Capture the job ID and return the cancelled sync result."""
        self.received_job_id = job_id
        return self.sync_result


class _CancellationWorkspace:
    """Return a connection test double for sync cancellation tests."""

    def __init__(self, connection: _CancelableConnectionLike) -> None:
        """Create a workspace test double."""
        self.connection = connection

    def get_connection(self, *, connection_id: str) -> _CancelableConnectionLike:
        """Return the configured connection."""
        assert connection_id == "connection-id"
        return self.connection


class _CloudWorkspace:
    """Capture `limit` values passed from MCP list tools."""

    def __init__(self) -> None:
        """Create a workspace test double."""
        self.limits: dict[str, int | None] = {}

    def list_connectors(
        self,
        *,
        connector_type: ConnectorType | None = None,
        feature_filter: ConnectorFeature | None = None,
        name_contains: str | None = None,
        limit: int | None = None,
    ) -> list[_CloudConnectorLike]:
        """Capture the list limit and mimic core filtering on connector test data."""
        assert connector_type is not None
        assert feature_filter is None
        self.limits[f"{connector_type.value}s"] = limit
        items = [
            _CloudConnectorLike(
                connector_id=f"{connector_type.value}-{index}",
                connector_type=connector_type,
                name="target" if index == 2 else "miss",
                connector_url=f"https://cloud.airbyte.com/{connector_type.value}-{index}",
            )
            for index in range(1, 3)
        ]
        if name_contains:
            items = [item for item in items if name_contains in item.name]
        return items if limit is None else items[:limit]

    def list_connections(
        self, *, limit: int | None = None
    ) -> list[_CloudConnectionLike]:
        """Capture connection list limit and return connection test data."""
        self.limits["connections"] = limit
        items = [
            _CloudConnectionLike(
                connection_id=f"connection-{index}",
                name="target" if index == 2 else "miss",
                connection_url=f"https://cloud.airbyte.com/connection-{index}",
                source_id=f"source-connection-{index}",
                destination_id=f"destination-connection-{index}",
                failed=index == 2,
            )
            for index in range(1, 3)
        ]
        return items if limit is None else items[:limit]


@pytest.mark.parametrize(
    "tool,limit_key,extra_kwargs",
    [
        pytest.param(
            cloud_mcp.list_connectors,
            "sources",
            {"connector_type": ConnectorType.SOURCE},
            id="sources",
        ),
        pytest.param(
            cloud_mcp.list_connectors,
            "destinations",
            {"connector_type": ConnectorType.DESTINATION},
            id="destinations",
        ),
        pytest.param(
            cloud_mcp.list_connections,
            "connections",
            {"with_connection_status": False, "failing_connections_only": False},
            id="connections",
        ),
    ],
)
def test_mcp_cloud_list_tools_pass_limit_to_workspace(
    monkeypatch: pytest.MonkeyPatch,
    tool: Callable[..., list[object]],
    limit_key: str,
    extra_kwargs: dict[str, object],
) -> None:
    """Verify Cloud MCP list tools forward `limit` to workspace list operations."""
    workspace = _CloudWorkspace()
    monkeypatch.setattr(
        cloud_mcp,
        "_get_cloud_workspace",
        lambda ctx, workspace_id=None: workspace,
    )

    results = tool(
        ctx=object(),
        workspace_id="workspace-id",
        name_contains=None,
        limit=1,
        **extra_kwargs,
    )

    assert workspace.limits[limit_key] == 1
    assert len(results) == 1


@pytest.mark.parametrize(
    "tool,limit_key,forwarded_limit,extra_kwargs",
    [
        pytest.param(
            cloud_mcp.list_connectors,
            "sources",
            1,
            {"connector_type": ConnectorType.SOURCE},
            id="sources",
        ),
        pytest.param(
            cloud_mcp.list_connectors,
            "destinations",
            1,
            {"connector_type": ConnectorType.DESTINATION},
            id="destinations",
        ),
        pytest.param(
            cloud_mcp.list_connections,
            "connections",
            None,
            {"with_connection_status": False, "failing_connections_only": False},
            id="connections",
        ),
    ],
)
def test_mcp_cloud_list_tools_apply_limit_after_name_filter(
    monkeypatch: pytest.MonkeyPatch,
    tool: Callable[
        ...,
        list[CloudConnectorResult] | list[CloudConnectionResult],
    ],
    limit_key: str,
    forwarded_limit: int | None,
    extra_kwargs: dict[str, object],
) -> None:
    """Verify Cloud MCP list tools cap results after name filtering.

    Connector tools delegate both filters to `CloudWorkspace.list_connectors()`, so the
    limit is forwarded as-is; the connections tool still filters locally.
    """
    workspace = _CloudWorkspace()
    monkeypatch.setattr(
        cloud_mcp,
        "_get_cloud_workspace",
        lambda ctx, workspace_id=None: workspace,
    )

    results = tool(
        ctx=object(),
        workspace_id="workspace-id",
        name_contains="target",
        limit=1,
        **extra_kwargs,
    )

    assert workspace.limits[limit_key] == forwarded_limit
    assert len(results) == 1
    assert results[0].name == "target"


def test_mcp_cloud_connections_apply_limit_after_status_filter(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify connection list caps results after local status filtering."""
    workspace = _CloudWorkspace()
    monkeypatch.setattr(
        cloud_mcp,
        "_get_cloud_workspace",
        lambda ctx, workspace_id=None: workspace,
    )

    results = cloud_mcp.list_connections(
        ctx=cast(Context, object()),
        workspace_id="workspace-id",
        name_contains=None,
        limit=1,
        with_connection_status=False,
        failing_connections_only=True,
    )

    assert workspace.limits["connections"] is None
    assert len(results) == 1
    assert results[0].id == "connection-2"


@pytest.mark.parametrize(
    ("connector_id", "connector_type", "explicit_type"),
    [
        pytest.param("source-id", "source", ConnectorType.SOURCE, id="source-typed"),
        pytest.param("source-id", "source", None, id="source-untyped"),
        pytest.param(
            "destination-id",
            "destination",
            ConnectorType.DESTINATION,
            id="destination-typed",
        ),
        pytest.param("destination-id", "destination", None, id="destination-untyped"),
    ],
)
@pytest.mark.parametrize(
    (
        "check_result",
        "expected_status",
        "expected_success",
        "expected_message",
        "expected_command_id",
        "expected_failure_type",
        "wait",
    ),
    [
        pytest.param(
            CheckResult(success=True),
            "completed",
            True,
            None,
            None,
            None,
            True,
            id="success",
        ),
        pytest.param(
            CheckResult(success=False, error_message="Invalid credentials"),
            "completed",
            False,
            "Invalid credentials",
            None,
            None,
            True,
            id="error-message",
        ),
        pytest.param(
            CheckResult(success=False, internal_error="Check service unavailable"),
            "completed",
            False,
            "Check service unavailable",
            None,
            None,
            True,
            id="internal-error",
        ),
        pytest.param(
            CheckResult(success=False),
            "completed",
            False,
            "Connector check failed without a failure message.",
            None,
            None,
            True,
            id="missing-message",
        ),
        pytest.param(
            CheckResult(
                success=False,
                error_message="x",
                failure_type="config_error",
                command_id="cmd-1",
            ),
            "completed",
            False,
            "x",
            "cmd-1",
            "config_error",
            True,
            id="async-failure",
        ),
        pytest.param(
            CheckResult(success=False, command_id="cmd-1", _status="pending"),
            "pending",
            False,
            None,
            "cmd-1",
            None,
            False,
            id="async-pending",
        ),
    ],
)
def test_mcp_cloud_connector_checks_map_results(
    monkeypatch: pytest.MonkeyPatch,
    connector_id: str,
    connector_type: str,
    explicit_type: ConnectorType | None,
    check_result: CheckResult,
    expected_status: str,
    expected_success: bool,
    expected_message: str | None,
    expected_command_id: str | None,
    expected_failure_type: str | None,
    wait: bool,
) -> None:
    """Verify Cloud MCP connector checks map result fields and disable raising."""
    workspace = _ConnectorCheckWorkspace(check_result)
    monkeypatch.setattr(
        cloud_mcp,
        "_get_cloud_workspace",
        lambda ctx, workspace_id=None: workspace,
    )

    result = cloud_mcp.check_connector(
        ctx=cast(Context, object()),
        connector_id=connector_id,
        connector_type=explicit_type,
        workspace_id="workspace-id",
        wait=wait,
        wait_timeout=300,
        command_id=check_result.command_id,
    )

    connector = (
        workspace.source if connector_type == "source" else workspace.destination
    )
    assert result.connector_id == connector_id
    assert result.connector_type == connector_type
    assert result.status == expected_status
    assert result.succeeded is expected_success
    assert result.message == expected_message
    assert result.command_id == expected_command_id
    assert result.failure_type == expected_failure_type
    assert connector.received_raise_on_error is False
    assert connector.received_wait is wait
    assert connector.received_wait_timeout == 300
    assert connector.received_command_id == expected_command_id


def test_cancel_cloud_sync_returns_cancelled_job(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify the Cloud MCP cancellation tool maps the cancelled sync result."""
    sync_result = _SyncResultLike(
        job_id=42,
        status=JobStatusEnum.CANCELLED,
        bytes_synced=123,
        records_synced=456,
        start_time=datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc),
        job_url="https://cloud.airbyte.com/jobs/42",
    )
    connection = _CancelableConnectionLike(sync_result=sync_result)
    workspace = _CancellationWorkspace(connection)
    monkeypatch.setattr(
        cloud_mcp,
        "_get_cloud_workspace",
        lambda ctx, workspace_id=None: workspace,
    )

    result = cast(
        SyncJobResult,
        cloud_mcp.cancel_connection_sync(
            ctx=cast(Context, object()),
            connection_id="connection-id",
            job_id=42,
            workspace_id="workspace-id",
        ),
    )

    assert connection.received_job_id == 42
    assert result.job_id == 42
    assert result.status == "cancelled"
    assert result.bytes_synced == 123
    assert result.records_synced == 456
    assert result.start_time == "2026-01-02T03:04:05+00:00"
    assert result.job_url == "https://cloud.airbyte.com/jobs/42"


def test_cancel_cloud_sync_forwards_missing_job_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify the Cloud MCP cancellation tool forwards a missing job ID."""
    connection = _CancelableConnectionLike(
        sync_result=_SyncResultLike(
            job_id=42,
            status=JobStatusEnum.CANCELLED,
            start_time=datetime(2026, 1, 2, tzinfo=timezone.utc),
        )
    )
    workspace = _CancellationWorkspace(connection)
    monkeypatch.setattr(
        cloud_mcp,
        "_get_cloud_workspace",
        lambda ctx, workspace_id=None: workspace,
    )

    cloud_mcp.cancel_connection_sync(
        ctx=cast(Context, object()),
        connection_id="connection-id",
        job_id=None,
        workspace_id="workspace-id",
    )

    assert connection.received_job_id is None


def test_get_default_cloud_context_returns_context_model(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    context = CloudDefaultContextInfo(
        user_id="user-id",
        user_name="User",
        user_email="user@example.com",
        default_workspace_id="workspace-id",
        default_workspace_name="Workspace",
        default_workspace_verified=True,
        unvalidated_workspace_count=0,
        default_organization_id="organization-id",
        default_organization_name="Organization",
        configured_workspace_id=None,
        configured_organization_id=None,
        member_organizations=[
            CloudOrganizationInfo(
                organization_id="organization-id",
                organization_name="Organization",
            )
        ],
        member_workspaces=[
            CloudWorkspaceInfo(
                workspace_id="workspace-id",
                name="Workspace",
                organization_id="organization-id",
                organization_name="Organization",
                notifications={"webhook": {"enabled": True}},
            )
        ],
        member_organizations_truncated=True,
        member_workspaces_truncated=True,
        discovery_hints=[],
    )

    class ContextClient:
        def get_default_context_for_user(self) -> CloudDefaultContextInfo:
            return context

    monkeypatch.setattr(cloud_mcp, "_get_cloud_client", lambda _: ContextClient())

    result = cloud_mcp.get_default_workspace_context(cast(Context, object()))

    assert result.user_id == "user-id"
    assert result.member_organizations[0].organization_id == "organization-id"
    assert result.member_workspaces[0].workspace_id == "workspace-id"
    assert result.member_workspaces[0].workspace_name == "Workspace"
    assert result.member_workspaces[0].organization_id == "organization-id"
    assert result.member_workspaces[0].organization_name == "Organization"
    assert "notifications" not in result.model_dump(mode="json")["member_workspaces"][0]
    assert result.message.startswith(
        "Resolved default workspace Workspace (workspace-id) "
        "in organization Organization (organization-id). "
    )
    assert "membership-based, not access-based" in result.message
    assert (
        "Only the first 1 organization memberships and 1 workspace memberships are shown"
        in result.message
    )


def test_get_default_cloud_context_flags_unverified_default_workspace(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    context = CloudDefaultContextInfo(
        user_id="user-id",
        user_name="User",
        user_email="user@example.com",
        default_workspace_id="deleted-workspace",
        default_workspace_name=None,
        default_workspace_verified=False,
        unvalidated_workspace_count=0,
        default_organization_id=None,
        default_organization_name=None,
        configured_workspace_id="deleted-workspace",
        configured_organization_id=None,
        member_organizations=[],
        member_workspaces=[],
        member_organizations_truncated=False,
        member_workspaces_truncated=False,
        discovery_hints=[],
    )

    class ContextClient:
        def get_default_context_for_user(self) -> CloudDefaultContextInfo:
            return context

    monkeypatch.setattr(cloud_mcp, "_get_cloud_client", lambda _: ContextClient())

    result = cloud_mcp.get_default_workspace_context(cast(Context, object()))

    assert result.message.startswith(
        "Default workspace ID deleted-workspace could not be verified "
        "(it may have been deleted or is not accessible with these credentials). These"
    )


def test_describe_cloud_workspace_includes_parent_organization(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    organization = SimpleNamespace(
        organization_id="org-id", organization_name="Organization"
    )
    workspace = SimpleNamespace(
        workspace_id="workspace-id",
        api_root="https://api.airbyte.com/v1",
        client_id=None,
        client_secret=None,
        bearer_token=None,
        workspace_url="https://cloud.airbyte.com/workspaces/workspace-id",
        get_organization=lambda **_: organization,
    )
    monkeypatch.setattr(cloud_mcp, "_get_cloud_workspace", lambda *_: workspace)
    monkeypatch.setattr(
        cloud_mcp.api_util,
        "get_workspace",
        lambda **_: SimpleNamespace(workspace_id="workspace-id", name="Workspace"),
    )
    result = cloud_mcp.describe_workspace(cast(Context, object()), workspace_id=None)
    assert result.organization_id == "org-id"
    assert result.organization_name == "Organization"


def test_describe_cloud_workspace_allows_missing_parent_organization(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workspace = SimpleNamespace(
        workspace_id="workspace-id",
        api_root="https://api.airbyte.com/v1",
        client_id=None,
        client_secret=None,
        bearer_token=None,
        workspace_url=None,
        get_organization=lambda **_: None,
    )
    monkeypatch.setattr(cloud_mcp, "_get_cloud_workspace", lambda *_: workspace)
    monkeypatch.setattr(
        cloud_mcp.api_util,
        "get_workspace",
        lambda **_: SimpleNamespace(workspace_id="workspace-id", name="Workspace"),
    )
    result = cloud_mcp.describe_workspace(cast(Context, object()), workspace_id=None)
    assert result.organization_id is None
    assert result.organization_name is None


def test_get_cloud_organization_billing_status_returns_billing_info(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    organization = SimpleNamespace(
        organization_id="org-id",
        organization_name="Organization",
        get_billing_status=lambda: SimpleNamespace(
            payment_status="okay",
            subscription_status="subscribed",
            is_account_locked=False,
        ),
    )
    monkeypatch.setattr(
        cloud_mcp,
        "_get_cloud_client",
        lambda _: SimpleNamespace(get_organization=lambda **_: organization),
    )
    result = cloud_mcp.get_organization_billing_status(
        cast(Context, object()), organization_id=None, organization_name=None
    )
    assert result.billing_info_available is True
    assert result.payment_status == "okay"
    assert result.subscription_status == "subscribed"
    assert result.is_account_locked is False


def test_get_cloud_organization_billing_status_handles_permission_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def get_billing_status() -> None:
        raise cloud_mcp.AirbyteCloudError(message="not allowed")

    organization = SimpleNamespace(
        organization_id="org-id",
        organization_name="Organization",
        get_billing_status=get_billing_status,
    )
    monkeypatch.setattr(
        cloud_mcp,
        "_get_cloud_client",
        lambda _: SimpleNamespace(get_organization=lambda **_: organization),
    )
    result = cloud_mcp.get_organization_billing_status(
        cast(Context, object()), organization_id=None, organization_name=None
    )
    assert result.billing_info_available is False
    assert result.payment_status is None
    assert result.is_account_locked is False
    assert result.message == "Billing information could not be retrieved: not allowed"


def test_describe_cloud_organization_excludes_billing_fields(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    organization = SimpleNamespace(
        organization_id="org-id",
        organization_name="Organization",
        email="org@example.com",
        email_domain="example.com",
        enabled_features=[],
    )
    monkeypatch.setattr(
        cloud_mcp,
        "_get_cloud_client",
        lambda _: SimpleNamespace(get_organization=lambda **_: organization),
    )
    result = cloud_mcp.describe_organization(
        cast(Context, object()), organization_id=None, organization_name=None
    )
    assert result.id == "org-id"
    assert not hasattr(result, "payment_status")
    assert not hasattr(result, "subscription_status")
    assert not hasattr(result, "is_account_locked")


def test_set_default_cloud_workspace_returns_update_result(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify the tool maps the client result and states the durable impact."""
    forget_cached_airbyte_user = MagicMock()
    monkeypatch.setattr(
        cloud_mcp, "forget_cached_airbyte_user", forget_cached_airbyte_user
    )
    update = cloud_mcp.CloudDefaultWorkspaceUpdateInfo(
        user_id="user-id",
        user_email="user@example.com",
        previous_default_workspace_id="old-workspace",
        default_workspace_id="workspace-id",
        default_workspace_name="Workspace",
        organization_id="organization-id",
        organization_name="Organization",
        membership_basis="workspace",
    )

    class ContextClient:
        def set_default_workspace_for_user(
            self,
            *,
            user_email: str,
            workspace_id: str,
        ) -> cloud_mcp.CloudDefaultWorkspaceUpdateInfo:
            assert user_email == "user@example.com"
            assert workspace_id == "workspace-id"
            return update

    monkeypatch.setattr(cloud_mcp, "_get_cloud_client", lambda _: ContextClient())

    result = cloud_mcp.set_default_workspace(
        cast(Context, object()),
        user_email="user@example.com",
        workspace_id="workspace-id",
    )

    assert result.user_id == "user-id"
    assert result.default_workspace_id == "workspace-id"
    assert result.previous_default_workspace_id == "old-workspace"
    assert result.membership_basis == "workspace"
    assert result.message == (
        "Default workspace durably set to Workspace (workspace-id) for "
        "user@example.com. This applies to future MCP sessions and the Airbyte "
        "Cloud web app."
    )
    forget_cached_airbyte_user.assert_called_once_with()


def test_set_default_cloud_workspace_does_not_forget_cache_when_client_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    forget_cached_airbyte_user = MagicMock()
    monkeypatch.setattr(
        cloud_mcp, "forget_cached_airbyte_user", forget_cached_airbyte_user
    )

    class ContextClient:
        def set_default_workspace_for_user(
            self,
            *,
            user_email: str,
            workspace_id: str,
        ) -> cloud_mcp.CloudDefaultWorkspaceUpdateInfo:
            raise RuntimeError("client failed")

    monkeypatch.setattr(cloud_mcp, "_get_cloud_client", lambda _: ContextClient())

    with pytest.raises(RuntimeError, match="client failed"):
        cloud_mcp.set_default_workspace(
            cast(Context, object()),
            user_email="user@example.com",
            workspace_id="workspace-id",
        )

    forget_cached_airbyte_user.assert_not_called()


@pytest.mark.parametrize(
    "tool,id_kwarg,getter,deleter",
    [
        pytest.param(
            functools.partial(
                cloud_mcp.permanently_delete_connector,
                connector_type=ConnectorType.SOURCE,
            ),
            "connector_id",
            "get_source",
            "permanently_delete_source",
            id="source",
        ),
        pytest.param(
            functools.partial(
                cloud_mcp.permanently_delete_connector,
                connector_type=ConnectorType.DESTINATION,
            ),
            "connector_id",
            "get_destination",
            "permanently_delete_destination",
            id="destination",
        ),
        pytest.param(
            cloud_mcp.permanently_delete_connection,
            "connection_id",
            "get_connection",
            "permanently_delete_connection",
            id="connection",
        ),
    ],
)
def test_permanently_delete_cloud_tools_pass_workspace_id(
    monkeypatch: pytest.MonkeyPatch,
    tool: Callable[..., str],
    id_kwarg: str,
    getter: str,
    deleter: str,
) -> None:
    """Verify Cloud MCP delete tools forward an explicit `workspace_id`."""
    seen_workspace_ids: list[str | None] = []
    resource = SimpleNamespace(
        name="delete-me-resource",
        connector_type=ConnectorType(getter.removeprefix("get_"))
        if getter != "get_connection"
        else None,
    )
    workspace = SimpleNamespace(**{
        getter: lambda **_: resource,
        deleter: lambda **_: None,
        "list_connections": lambda: [],
    })

    def fake_get_cloud_workspace(
        ctx: object,
        workspace_id: str | None = None,
    ) -> SimpleNamespace:
        seen_workspace_ids.append(workspace_id)
        return workspace

    monkeypatch.setattr(cloud_mcp, "_get_cloud_workspace", fake_get_cloud_workspace)
    monkeypatch.setattr(cloud_mcp, "check_guid_created_in_session", lambda _: None)
    monkeypatch.setattr(cloud_mcp, "delete_guard_disabled", lambda: False)

    result = tool(
        cast(Context, object()),
        **{id_kwarg: "resource-id"},
        name="delete-me-resource",
        workspace_id="explicit-workspace-id",
    )

    assert seen_workspace_ids == ["explicit-workspace-id"]
    assert "resource-id" in result


@pytest.fixture
def local_demo_server(monkeypatch: pytest.MonkeyPatch) -> FastMCP:
    monkeypatch.setenv(MCP_LOCAL_DEMO_MODE_ENV_VAR, "1")
    monkeypatch.setattr(_tool_utils, "is_hosted_mcp_mode", lambda: False)
    monkeypatch.setattr(_tool_utils, "_GUIDS_CREATED_IN_SESSION", set())
    server = FastMCP("local-demo-tests")
    cloud_mcp.register_cloud_tools(server)
    return server


async def _call_cloud_tool(
    server: FastMCP,
    tool_name: str,
    arguments: dict[str, Any],
) -> None:
    async with Client(server) as client:
        await client.call_tool(tool_name, arguments)


@pytest.mark.parametrize(
    ("tool_name", "arguments"),
    [
        ("rename_connector", {"connector_id": "connector-id", "name": "new name"}),
        ("rename_connection", {"connection_id": "connection-id", "name": "new name"}),
        ("run_connection_sync", {"connection_id": "connection-id"}),
        ("request_search_index_backfill", {"connection_id": "connection-id"}),
    ],
)
def test_mutating_cloud_tool_blocks_unregistered_guid_in_local_demo_mode(
    local_demo_server: FastMCP,
    monkeypatch: pytest.MonkeyPatch,
    tool_name: str,
    arguments: dict[str, Any],
) -> None:
    lookup = MagicMock(side_effect=AssertionError("Unexpected resource lookup"))
    monkeypatch.setattr(cloud_mcp, "_get_cloud_workspace_for_resource", lookup)

    with pytest.raises(ToolError, match="local demo mode only allows changes"):
        asyncio.run(_call_cloud_tool(local_demo_server, tool_name, arguments))

    lookup.assert_not_called()


@pytest.mark.parametrize(
    ("unregistered_id", "cascade_flags", "should_delete"),
    [
        pytest.param("source-id", (True, True), False, id="unregistered-source"),
        pytest.param(
            "destination-id", (True, True), False, id="unregistered-destination"
        ),
        pytest.param(None, (True, True), True, id="all-registered"),
        pytest.param("source-id", (False, True), True, id="skip-unregistered-source"),
        pytest.param(
            "destination-id", (True, False), True, id="skip-unregistered-destination"
        ),
    ],
)
def test_cloud_cascade_delete_checks_requested_connectors_in_local_demo_mode(
    local_demo_server: FastMCP,
    monkeypatch: pytest.MonkeyPatch,
    unregistered_id: str | None,
    cascade_flags: tuple[bool, bool],
    should_delete: bool,
) -> None:
    connection = SimpleNamespace(
        name="delete-me-connection",
        source_id="source-id",
        destination_id="destination-id",
    )
    workspace = MagicMock()
    workspace.get_connection.return_value = connection
    monkeypatch.setattr(
        cloud_mcp,
        "_get_cloud_workspace_for_resource",
        MagicMock(return_value=workspace),
    )
    monkeypatch.delenv(MCP_DISABLE_DELETE_GUARD_ENV_VAR, raising=False)
    for guid in ("connection-id", connection.source_id, connection.destination_id):
        if guid != unregistered_id:
            _tool_utils.register_guid_created_in_session(guid)

    cascade_delete_source, cascade_delete_destination = cascade_flags
    call = _call_cloud_tool(
        local_demo_server,
        "permanently_delete_connection",
        {
            "connection_id": "connection-id",
            "name": connection.name,
            "cascade_delete_source": cascade_delete_source,
            "cascade_delete_destination": cascade_delete_destination,
        },
    )
    if not should_delete:
        with pytest.raises(ToolError, match="local demo mode only allows changes"):
            asyncio.run(call)
        workspace.permanently_delete_connection.assert_not_called()
    else:
        asyncio.run(call)
        workspace.permanently_delete_connection.assert_called_once_with(
            connection="connection-id",
            cascade_delete_source=cascade_delete_source,
            cascade_delete_destination=cascade_delete_destination,
            delete_guard=True,
        )


@pytest.mark.parametrize(
    ("connector_type", "deleter"),
    [
        pytest.param(ConnectorType.SOURCE, "permanently_delete_source", id="source"),
        pytest.param(
            ConnectorType.DESTINATION,
            "permanently_delete_destination",
            id="destination",
        ),
    ],
)
@pytest.mark.parametrize(
    "in_use",
    [pytest.param(True, id="in-use"), pytest.param(False, id="unused")],
)
def test_permanently_delete_cloud_connector_surfaces_library_behavior(
    monkeypatch: pytest.MonkeyPatch,
    connector_type: ConnectorType,
    deleter: str,
    in_use: bool,
) -> None:
    """Connector deletion surfaces API errors and returns success otherwise."""
    connector = SimpleNamespace(
        name="delete-me connector",
        connector_type=connector_type,
    )
    original_error = AirbyteConnectorInUseError(
        message="Connector is used by a connection.",
        connector_id="connector-id",
        connector_type=connector_type.value,
        connection_ids=["connection-id"],
        context={
            "connections": [
                {"connection_id": "connection-id", "name": "orders pipeline"}
            ]
        },
    )
    delete = MagicMock(side_effect=original_error if in_use else None)
    workspace = SimpleNamespace(
        get_source=lambda **_: connector,
        get_destination=lambda **_: connector,
        **{deleter: delete},
    )
    monkeypatch.setattr(cloud_mcp, "_get_cloud_workspace", lambda *_args: workspace)
    monkeypatch.setattr(
        cloud_mcp, "_resolve_resource_workspace_id", lambda *_args, **_kwargs: None
    )
    monkeypatch.setattr(cloud_mcp, "check_guid_created_in_session", lambda _: None)
    monkeypatch.setattr(cloud_mcp, "delete_guard_disabled", lambda: False)

    if in_use:
        with pytest.raises(AirbyteConnectorInUseError) as exc_info:
            cloud_mcp.permanently_delete_connector(
                cast(Context, object()),
                connector_id="connector-id",
                name="delete-me connector",
                connector_type=connector_type,
                workspace_id=None,
            )

        assert exc_info.value is original_error
    else:
        result = cloud_mcp.permanently_delete_connector(
            cast(Context, object()),
            connector_id="connector-id",
            name="delete-me connector",
            connector_type=connector_type,
            workspace_id=None,
        )

        assert "Successfully deleted" in result

    delete.assert_called_once()


@pytest.mark.parametrize(
    ("environment_value", "expected_delete_guard"),
    [
        pytest.param(None, True, id="default-guard-on"),
        pytest.param("1", False, id="opt-out"),
    ],
)
def test_permanently_delete_cloud_connector_respects_delete_guard_setting(
    monkeypatch: pytest.MonkeyPatch,
    environment_value: str | None,
    expected_delete_guard: bool,
) -> None:
    if environment_value is None:
        monkeypatch.delenv(MCP_DISABLE_DELETE_GUARD_ENV_VAR, raising=False)
    else:
        monkeypatch.setenv(MCP_DISABLE_DELETE_GUARD_ENV_VAR, environment_value)

    connector = SimpleNamespace(
        name="delete-me connector",
        connector_type=ConnectorType.SOURCE,
    )
    delete = MagicMock()
    workspace = SimpleNamespace(
        get_source=lambda **_: connector,
        permanently_delete_source=delete,
    )
    monkeypatch.setattr(cloud_mcp, "_get_cloud_workspace", lambda *_args: workspace)
    monkeypatch.setattr(
        cloud_mcp, "_resolve_resource_workspace_id", lambda *_args, **_kwargs: None
    )
    monkeypatch.setattr(cloud_mcp, "check_guid_created_in_session", lambda _: None)

    result = cloud_mcp.permanently_delete_connector(
        cast(Context, object()),
        connector_id="connector-id",
        name="delete-me connector",
        connector_type=ConnectorType.SOURCE,
        workspace_id=None,
    )

    assert "Successfully deleted" in result
    delete.assert_called_once_with(
        source="connector-id",
        delete_guard=expected_delete_guard,
    )


@pytest.mark.parametrize(
    "tool",
    [
        pytest.param(
            cloud_mcp.permanently_delete_custom_source_definition,
            id="custom-source-definition",
        ),
        pytest.param(cloud_mcp.permanently_delete_connector, id="cloud-connector"),
        pytest.param(cloud_mcp.permanently_delete_connection, id="cloud-connection"),
    ],
)
def test_delete_tools_include_shared_name_guard_tip(
    tool: Callable[..., Any],
) -> None:
    """Deletion tool descriptions append the name-guard guidance once."""
    from airbyte.mcp import server

    registered_tool = asyncio.run(server.app.get_tool(tool.__name__))
    tool_description = registered_tool.description or ""

    assert tool_description.count(cloud_mcp.DELETE_NAME_GUARD_TIP_TEXT) == 1


def _patch_sync_status_workspace(
    monkeypatch: pytest.MonkeyPatch,
    connection: SimpleNamespace,
) -> SimpleNamespace:
    workspace = SimpleNamespace(
        api_root="https://api.airbyte.com/v1",
        client_id=None,
        client_secret=None,
        bearer_token=None,
        get_connection=lambda **_: connection,
    )
    monkeypatch.setattr(cloud_mcp, "_get_cloud_workspace", lambda *_args: workspace)
    monkeypatch.setattr(
        cloud_mcp, "_resolve_resource_workspace_id", lambda *_args, **_kwargs: None
    )
    return workspace


def test_list_cloud_sync_jobs_includes_duration_and_last_updated_at(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Finished jobs include Cloud timing metadata; running jobs may omit it."""
    finished_job = _SyncResultLike(
        job_id=42,
        status=JobStatusEnum.SUCCEEDED,
        start_time=datetime(2026, 10, 19, 1, 17, 19, tzinfo=timezone.utc),
        duration="PT1M9S",
        last_updated_at="2026-10-19T01:18:28Z",
    )
    running_job = _SyncResultLike(
        job_id=43,
        status=JobStatusEnum.RUNNING,
        start_time=datetime(2026, 10, 19, 1, 17, 19, tzinfo=timezone.utc),
    )
    connection = SimpleNamespace(
        get_previous_sync_logs=MagicMock(return_value=[finished_job, running_job])
    )
    _patch_sync_status_workspace(monkeypatch, connection)

    result = cloud_mcp.list_connection_sync_jobs(
        ctx=cast(Context, object()),
        connection_id="connection-1",
        workspace_id=None,
        max_jobs=20,
        from_tail=None,
        job_type=None,
    )

    assert result.jobs[0].duration == "PT1M9S"
    assert result.jobs[0].last_updated_at == "2026-10-19T01:18:28Z"
    assert result.jobs[1].duration is None
    assert result.jobs[1].last_updated_at is None


def test_run_connection_sync_schema_excludes_wait_args() -> None:
    """The tool advertises submitting a sync without waiting for completion."""
    from airbyte.mcp import server

    registered_tool = asyncio.run(server.app.get_tool("run_connection_sync"))

    assert registered_tool is not None
    properties = registered_tool.parameters["properties"]
    assert "connection_id" in properties
    assert "wait" not in properties
    assert "wait_timeout" not in properties
    description = registered_tool.description or ""
    assert "get_connection_sync_status" in description
    assert "wait=True" not in description


def test_run_connection_sync_starts_without_waiting(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The tool submits a sync and returns its job information without polling."""
    sync_result = SimpleNamespace(
        job_id=42,
        job_url="https://cloud.airbyte.com/jobs/42",
        get_job_status=MagicMock(),
    )
    connection = SimpleNamespace(run_sync=MagicMock(return_value=sync_result))
    _patch_sync_status_workspace(monkeypatch, connection)

    result = cloud_mcp.run_connection_sync(
        ctx=cast(Context, object()),
        connection_id="connection-1",
        workspace_id=None,
    )

    connection.run_sync.assert_called_once_with(wait=False)
    sync_result.get_job_status.assert_not_called()
    assert (
        result
        == "Sync started. Job ID is '42' and job URL is: https://cloud.airbyte.com/jobs/42"
    )


def test_get_cloud_sync_status_includes_duration_and_last_updated_at(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The status response includes the Cloud job duration and update timestamp."""
    sync_result = SimpleNamespace(
        job_id=42,
        get_job_status=MagicMock(return_value=JobStatusEnum.SUCCEEDED),
        bytes_synced=123,
        records_synced=456,
        start_time=datetime(2026, 10, 19, 1, 17, 19, tzinfo=timezone.utc),
        duration="PT1M9S",
        last_updated_at="2026-10-19T01:18:28Z",
        job_url="https://cloud.airbyte.com/jobs/42",
    )
    connection = SimpleNamespace(get_sync_result=MagicMock(return_value=sync_result))
    _patch_sync_status_workspace(monkeypatch, connection)

    result = cloud_mcp.get_connection_sync_status(
        ctx=cast(Context, object()),
        connection_id="connection-1",
        job_id=42,
        workspace_id=None,
        include_attempts=False,
    )

    assert result["duration"] == "PT1M9S"
    assert result["last_updated_at"] == "2026-10-19T01:18:28Z"


@pytest.mark.parametrize(
    "failure_stage",
    [
        pytest.param("connection-result", id="connection-result"),
        pytest.param("attempts", id="attempts"),
    ],
)
def test_get_cloud_sync_status_surfaces_library_errors(
    monkeypatch: pytest.MonkeyPatch,
    failure_stage: str,
) -> None:
    """Connection lookup and attempt errors propagate through the MCP tool."""
    include_attempts = failure_stage == "attempts"
    if include_attempts:
        original_error: AirbyteCloudError = AirbyteCloudError(
            message="Could not load attempts",
            context={"status_code": requests.codes.forbidden},
        )
        get_attempts = MagicMock(side_effect=original_error)
        sync_result = SimpleNamespace(
            job_id=42,
            get_job_status=MagicMock(return_value=JobStatusEnum.SUCCEEDED),
            bytes_synced=0,
            records_synced=0,
            start_time=datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc),
            duration=None,
            last_updated_at=None,
            job_url="https://cloud.airbyte.com/jobs",
            get_attempts=get_attempts,
        )
        connection = SimpleNamespace(
            connection_id="connection-1",
            get_sync_result=MagicMock(return_value=sync_result),
        )
    else:
        original_error = AirbyteMissingResourceError(
            resource_type="sync job",
            resource_name_or_id="42",
            message="Job is unavailable for this connection.",
            guidance="Use a job ID belonging to this connection.",
        )
        get_attempts = None
        connection = SimpleNamespace(
            get_sync_result=MagicMock(side_effect=original_error)
        )
    _patch_sync_status_workspace(monkeypatch, connection)

    with pytest.raises(AirbyteCloudError) as exc_info:
        cloud_mcp.get_connection_sync_status(
            cast(Context, object()),
            connection_id="connection-1",
            job_id=42,
            workspace_id=None,
            include_attempts=include_attempts,
        )

    assert exc_info.value is original_error
    connection.get_sync_result.assert_called_once_with(job_id=42)
    if include_attempts:
        assert get_attempts is not None
        get_attempts.assert_called_once_with()


def test_get_cloud_sync_logs_without_jobs_explains_no_syncs_yet(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A connection with no sync history gets an actionable message, not 'not found'."""
    connection = SimpleNamespace(
        get_sync_result=MagicMock(return_value=None),
    )
    _patch_sync_status_workspace(monkeypatch, connection)

    with pytest.raises(AirbyteMissingResourceError) as exc_info:
        cloud_mcp.get_connection_sync_logs(
            cast(Context, object()),
            connection_id="connection-1",
            job_id=None,
            workspace_id=None,
            max_lines=100,
            from_tail=None,
            line_offset=None,
        )

    assert "Connection 'connection-1' has no sync jobs yet." in str(exc_info.value)
    assert "run_connection_sync" in (exc_info.value.guidance or "")

    with pytest.raises(AirbyteMissingResourceError) as explicit_exc_info:
        cloud_mcp.get_connection_sync_logs(
            cast(Context, object()),
            connection_id="connection-1",
            job_id=42,
            workspace_id=None,
            max_lines=100,
            from_tail=None,
            line_offset=None,
        )

    assert "does not exist" in str(explicit_exc_info.value)


def test_set_cloud_connection_selected_streams_surfaces_library_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Errors from CloudConnection stream validation pass through unchanged."""
    original_error = AirbyteLibInputError(
        message="Invalid stream selection.",
        guidance="Use stream names from `available_streams`.",
        context={"available_streams": ["orders"]},
    )
    connection = SimpleNamespace(
        set_selected_streams=MagicMock(side_effect=original_error),
        dump_raw_catalog=MagicMock(),
    )
    workspace = SimpleNamespace(get_connection=lambda **_: connection)
    monkeypatch.setattr(cloud_mcp, "_get_cloud_workspace", lambda *_args: workspace)
    monkeypatch.setattr(
        cloud_mcp, "_resolve_resource_workspace_id", lambda *_args, **_kwargs: None
    )
    monkeypatch.setattr(cloud_mcp, "check_guid_created_in_session", lambda _: None)

    with pytest.raises(AirbyteLibInputError) as exc_info:
        cloud_mcp.set_connection_selected_streams(
            cast(Context, object()),
            connection_id="connection-1",
            stream_names=["missing", "orders"],
            workspace_id=None,
        )

    assert exc_info.value is original_error
    connection.set_selected_streams.assert_called_once_with(
        stream_names=["missing", "orders"]
    )
    connection.dump_raw_catalog.assert_not_called()


@pytest.mark.parametrize(
    "explicit_type",
    [
        pytest.param(True, id="explicit-type"),
        pytest.param(False, id="inferred-type"),
    ],
)
@pytest.mark.parametrize(
    "connector_type,connector_name,registry_getter",
    [
        pytest.param(ConnectorType.SOURCE, "source-faker", "get_source", id="source"),
        pytest.param(
            ConnectorType.DESTINATION,
            "destination-duckdb",
            "get_destination",
            id="destination",
        ),
    ],
)
def test_deploy_connector_to_cloud_routes_by_type(
    monkeypatch: pytest.MonkeyPatch,
    connector_type: ConnectorType,
    connector_name: str,
    registry_getter: str,
    explicit_type: bool,
) -> None:
    """Verify `deploy_connector` dispatches to the matching getter and deploy path."""
    connector_cls = Source if connector_type == ConnectorType.SOURCE else Destination
    connector = MagicMock(spec=connector_cls)
    connector.config_spec = {"type": "object"}
    getter_calls: list[str] = []
    deploy_calls: list[dict[str, object]] = []

    def fake_getter(name: str, *, no_executor: bool) -> MagicMock:
        assert no_executor is True
        getter_calls.append(name)
        return connector

    def fake_deploy(**kwargs: object) -> SimpleNamespace:
        deploy_calls.append(kwargs)
        return SimpleNamespace(
            connector_id="deployed-id",
            connector_url="https://cloud.airbyte.com/deployed-id",
        )

    workspace = SimpleNamespace(
        deploy_source=fake_deploy,
        deploy_destination=fake_deploy,
    )
    metadata = SimpleNamespace(
        name=connector_name,
        connector_type=connector_type,
        definition_id="def-id",
    )
    monkeypatch.setattr(cloud_mcp, "get_connector_metadata", lambda _name: metadata)
    monkeypatch.setattr(cloud_mcp, registry_getter, fake_getter)
    monkeypatch.setattr(cloud_mcp, "_get_cloud_workspace", lambda *_: workspace)
    monkeypatch.setattr(
        cloud_mcp, "resolve_connector_config", lambda **_: {"resolved": True}
    )
    registered: list[str] = []
    monkeypatch.setattr(
        cloud_mcp, "register_guid_created_in_session", registered.append
    )
    result = cloud_mcp.deploy_connector(
        cast(Context, object()),
        name="My Connector",
        connector_name=connector_name,
        connector_type=connector_type if explicit_type else None,
        workspace_id=None,
        config={"key": "value"},
        config_secret_name=None,
        unique=True,
    )

    assert getter_calls == [connector_name]
    connector.set_config.assert_called_once_with({"resolved": True}, validate=True)
    assert len(deploy_calls) == 1
    assert deploy_calls[0]["name"] == "My Connector"
    assert deploy_calls[0]["unique"] is True
    assert deploy_calls[0][connector_type.value] is connector
    assert registered == ["deployed-id"]
    assert f"deployed {connector_type.value} 'My Connector'" in result
    assert "deployed-id" in result


def test_deploy_connector_to_cloud_rejects_unknown_prefix() -> None:
    """Verify a non-canonical name without an explicit type raises `AirbyteLibInputError`."""
    with pytest.raises(AirbyteLibInputError, match="Cannot infer connector type"):
        cloud_mcp.deploy_connector(
            cast(Context, object()),
            name="My Connector",
            connector_name="faker",
            connector_type=None,
            workspace_id=None,
            config=None,
            config_secret_name=None,
            unique=True,
        )


@pytest.mark.parametrize(
    ("bad_name", "connector_type"),
    [
        pytest.param("/tmp/escape-test", ConnectorType.SOURCE, id="absolute-path"),
        pytest.param(
            "source-../../../../../../../tmp/escape-test",
            None,
            id="relative-traversal",
        ),
        pytest.param("source-foo/bar", ConnectorType.SOURCE, id="embedded-slash"),
        pytest.param(
            "faker", ConnectorType.SOURCE, id="missing-prefix-with-explicit-type"
        ),
        pytest.param("source-UPPER", ConnectorType.SOURCE, id="uppercase"),
        pytest.param("source-faker", ConnectorType.DESTINATION, id="mismatched-type"),
    ],
)
def test_deploy_connector_rejects_invalid_connector_names_before_construction(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    bad_name: str,
    connector_type: ConnectorType | None,
) -> None:
    """Invalid or traversal connector names fail before constructing a connector or writing logs."""
    log_root = tmp_path / "logs"
    log_root.mkdir()
    monkeypatch.setattr(ab_logs, "AIRBYTE_LOGGING_ROOT", log_root)
    monkeypatch.setattr(
        cloud_mcp,
        "get_source",
        lambda *args, **kwargs: pytest.fail(
            "get_source must not be called for invalid names"
        ),
    )
    monkeypatch.setattr(
        cloud_mcp,
        "get_destination",
        lambda *args, **kwargs: pytest.fail(
            "get_destination must not be called for invalid names"
        ),
    )

    with pytest.raises(AirbyteLibInputError):
        cloud_mcp.deploy_connector(
            cast(Context, object()),
            name="My Connector",
            connector_name=bad_name,
            connector_type=connector_type,
            workspace_id=None,
            config={},
            config_secret_name=None,
            unique=True,
        )

    assert list(log_root.iterdir()) == []


def test_deploy_connector_rejects_unregistered_connector_before_construction(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Canonical but unregistered connector names raise before creating connector logs."""
    log_root = tmp_path / "logs"
    log_root.mkdir()
    monkeypatch.setattr(ab_logs, "AIRBYTE_LOGGING_ROOT", log_root)
    monkeypatch.setattr(cloud_mcp, "get_connector_metadata", lambda _name: None)
    monkeypatch.setattr(
        cloud_mcp,
        "get_source",
        lambda *args, **kwargs: pytest.fail(
            "get_source must not be called for unregistered connectors"
        ),
    )

    with pytest.raises(AirbyteConnectorNotRegisteredError):
        cloud_mcp.deploy_connector(
            cast(Context, object()),
            name="My Connector",
            connector_name="source-does-not-exist",
            connector_type=None,
            workspace_id=None,
            config={},
            config_secret_name=None,
            unique=True,
        )

    assert list(log_root.iterdir()) == []


def test_deploy_connector_to_cloud_supports_custom_definition(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Custom source definitions are validated and deployed with the supplied ID."""
    definition = MagicMock()
    definition.config_spec_jsonschema = {"type": "object"}
    definition.validate_config = MagicMock()
    deploy_calls: list[dict[str, object]] = []

    def fake_deploy(**kwargs: object) -> SimpleNamespace:
        deploy_calls.append(kwargs)
        return SimpleNamespace(
            connector_id="deployed-id",
            connector_url="https://cloud.airbyte.com/deployed-id",
        )

    workspace = SimpleNamespace(
        get_custom_source_definition=MagicMock(return_value=definition),
        deploy_source=fake_deploy,
    )
    monkeypatch.setattr(cloud_mcp, "_get_cloud_workspace", lambda *_: workspace)
    config = {"greeting": "hi"}
    resolved_config_args: dict[str, object] = {}

    def fake_resolve_config(**kwargs: object) -> dict[str, Any]:
        resolved_config_args.update(kwargs)
        return config

    monkeypatch.setattr(cloud_mcp, "resolve_connector_config", fake_resolve_config)
    registered: list[str] = []
    monkeypatch.setattr(
        cloud_mcp, "register_guid_created_in_session", registered.append
    )

    result = cloud_mcp.deploy_connector(
        cast(Context, object()),
        name="My custom source",
        connector_name=None,
        custom_definition_id="custom-definition-id",
        connector_type=None,
        workspace_id=None,
        config=config,
        config_secret_name=None,
        unique=True,
    )

    workspace.get_custom_source_definition.assert_called_once_with(
        "custom-definition-id",
        definition_type="yaml",
    )
    assert resolved_config_args == {
        "config": config,
        "config_secret_name": None,
        "config_spec_jsonschema": definition.config_spec_jsonschema,
    }
    definition.validate_config.assert_called_once_with(config)
    assert deploy_calls == [
        {
            "name": "My custom source",
            "source": config,
            "unique": True,
            "definition_id": "custom-definition-id",
        }
    ]
    assert registered == ["deployed-id"]
    assert "deployed source 'My custom source'" in result
    assert "deployed-id" in result


@pytest.mark.parametrize(
    ("connector_name", "custom_definition_id"),
    [
        pytest.param(None, None, id="neither"),
        pytest.param("source-faker", "custom-definition-id", id="both"),
    ],
)
def test_deploy_connector_to_cloud_requires_one_definition_selector(
    connector_name: str | None,
    custom_definition_id: str | None,
) -> None:
    """Exactly one of a registry connector name or custom definition ID is required."""
    with pytest.raises(AirbyteLibInputError, match="exactly one"):
        cloud_mcp.deploy_connector(
            cast(Context, object()),
            name="My connector",
            connector_name=connector_name,
            custom_definition_id=custom_definition_id,
            connector_type=None,
            workspace_id=None,
            config=None,
            config_secret_name=None,
            unique=True,
        )


def test_deploy_connector_to_cloud_rejects_custom_destination() -> None:
    """Custom source definitions cannot be deployed as destinations."""
    with pytest.raises(AirbyteLibInputError, match="only be deployed as sources"):
        cloud_mcp.deploy_connector(
            cast(Context, object()),
            name="My connector",
            connector_name=None,
            custom_definition_id="custom-definition-id",
            connector_type=ConnectorType.DESTINATION,
            workspace_id=None,
            config=None,
            config_secret_name=None,
            unique=True,
        )


def test_deploy_connector_to_cloud_deferred_custom_definition_skips_registry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Deferred custom source deployment uses its definition ID without registry lookup."""
    deploy_calls: list[dict[str, object]] = []

    def fake_deploy(**kwargs: object) -> SimpleNamespace:
        deploy_calls.append(kwargs)
        return SimpleNamespace(
            connector_id="deployed-id",
            connector_url="https://cloud.airbyte.com/deployed-id",
        )

    workspace = SimpleNamespace(workspace_id="workspace-id", deploy_source=fake_deploy)
    monkeypatch.setattr(cloud_mcp, "_get_cloud_workspace", lambda *_: workspace)
    monkeypatch.setattr(
        cloud_mcp,
        "get_connector_metadata",
        lambda *_: pytest.fail("custom definitions must not look up registry metadata"),
    )
    registered: list[str] = []
    monkeypatch.setattr(
        cloud_mcp, "register_guid_created_in_session", registered.append
    )

    result = cloud_mcp.deploy_connector(
        cast(Context, object()),
        name="My custom source",
        connector_name=None,
        custom_definition_id="custom-definition-id",
        connector_type=None,
        workspace_id=None,
        config={"greeting": "hi"},
        config_secret_name=None,
        unique=True,
        defer_credentials=True,
    )

    assert deploy_calls == [
        {
            "name": "My custom source",
            "source": {"greeting": "hi"},
            "unique": True,
            "definition_id": "custom-definition-id",
            "defer_credentials": True,
        }
    ]
    assert registered == ["deployed-id"]
    assert '"connector_id": "deployed-id"' in result


class _LazyConnector:
    """Connector double whose `name` raises `AirbyteMissingResourceError` when missing."""

    def __init__(self, connector_id: str, *, missing: bool = False) -> None:
        self.connector_id = connector_id
        self.definition_id = "definition-id"
        self._missing = missing

    @property
    def name(self) -> str:
        """Return the connector name, or raise when the connector is marked missing."""
        if self._missing:
            raise AirbyteMissingResourceError(
                resource_type="connector",
                resource_name_or_id=self.connector_id,
            )
        return "connector-name"


class _DeployConnectionWorkspace:
    """Fake `CloudWorkspace` capturing `deploy_connection` and connector lookups."""

    def __init__(self, missing_ids: set[str] | None = None) -> None:
        self.deploy_calls: list[dict[str, object]] = []
        self.get_source_calls: list[str] = []
        self.get_destination_calls: list[str] = []
        self.workspace_id = "workspace-id"
        self._missing_ids = missing_ids or set()

    def get_source(self, source_id: str) -> _LazyConnector:
        """Return a source double exposing the connector definition ID."""
        self.get_source_calls.append(source_id)
        return _LazyConnector(source_id, missing=source_id in self._missing_ids)

    def get_destination(self, destination_id: str) -> _LazyConnector:
        """Return a destination double."""
        self.get_destination_calls.append(destination_id)
        return _LazyConnector(
            destination_id, missing=destination_id in self._missing_ids
        )

    def deploy_connection(self, **kwargs: object) -> SimpleNamespace:
        """Capture the deploy request and return a connection double."""
        self.deploy_calls.append(kwargs)
        return SimpleNamespace(
            connection_id="connection-id",
            connection_url="https://cloud.airbyte.com/connection-id",
        )


def _patch_deploy_connection_workspace(
    monkeypatch: pytest.MonkeyPatch,
    missing_ids: set[str] | None = None,
) -> _DeployConnectionWorkspace:
    workspace = _DeployConnectionWorkspace(missing_ids=missing_ids)
    monkeypatch.setattr(cloud_mcp, "_get_cloud_workspace", lambda *_: workspace)
    monkeypatch.setattr(
        cloud_mcp, "_resolve_resource_workspace_id", lambda *_args, **_kwargs: None
    )
    monkeypatch.setattr(
        cloud_mcp, "register_guid_created_in_session", lambda *args: None
    )
    return workspace


def test_create_connection_on_cloud_uses_explicit_streams(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Explicit `selected_streams` are forwarded without a registry lookup."""
    workspace = _patch_deploy_connection_workspace(monkeypatch)

    def fail_lookup(_definition_id: str) -> None:
        raise AssertionError("registry lookup should not happen")

    monkeypatch.setattr(
        cloud_mcp, "get_connector_metadata_by_definition_id", fail_lookup
    )

    result = cloud_mcp.create_connection(
        cast(Context, object()),
        connection_name="My Connection",
        source_id="source-id",
        destination_id="destination-id",
        workspace_id=None,
        selected_streams=["users", "orders"],
        table_prefix=None,
    )

    assert workspace.get_source_calls == ["source-id"]
    assert workspace.get_destination_calls == ["destination-id"]
    assert workspace.deploy_calls == [
        {
            "connection_name": "My Connection",
            "source": "source-id",
            "destination": "destination-id",
            "selected_streams": ["users", "orders"],
            "table_prefix": None,
            "namespace_provider": None,
            "custom_namespace_pattern": None,
        }
    ]
    assert "suggested streams" not in result


def test_create_connection_on_cloud_defaults_to_suggested_streams(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Omitted `selected_streams` fall back to the connector's suggested streams."""
    workspace = _patch_deploy_connection_workspace(monkeypatch)
    metadata = SimpleNamespace(suggested_streams=["users"])
    monkeypatch.setattr(
        cloud_mcp,
        "get_connector_metadata_by_definition_id",
        lambda definition_id: metadata if definition_id == "definition-id" else None,
    )

    result = cloud_mcp.create_connection(
        cast(Context, object()),
        connection_name="My Connection",
        source_id="source-id",
        destination_id="destination-id",
        workspace_id=None,
        selected_streams=None,
        table_prefix=None,
    )

    assert workspace.get_source_calls == ["source-id"]
    assert workspace.get_destination_calls == ["destination-id"]
    assert workspace.deploy_calls[0]["selected_streams"] == ["users"]
    assert "suggested streams" in result


@pytest.mark.parametrize(
    "metadata",
    [
        pytest.param(None, id="unregistered-connector"),
        pytest.param(
            SimpleNamespace(suggested_streams=None), id="no-suggested-streams"
        ),
    ],
)
def test_create_connection_on_cloud_without_suggested_streams_raises(
    monkeypatch: pytest.MonkeyPatch,
    metadata: object,
) -> None:
    """Missing `selected_streams` and missing suggestions raise `AirbyteLibInputError`."""
    workspace = _patch_deploy_connection_workspace(monkeypatch)
    monkeypatch.setattr(
        cloud_mcp, "get_connector_metadata_by_definition_id", lambda _id: metadata
    )

    with pytest.raises(AirbyteLibInputError, match="suggested streams"):
        cloud_mcp.create_connection(
            cast(Context, object()),
            connection_name="My Connection",
            source_id="source-id",
            destination_id="destination-id",
            workspace_id=None,
            selected_streams=None,
            table_prefix=None,
        )

    assert workspace.deploy_calls == []


def test_create_connection_on_cloud_unknown_destination_names_arg(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An unknown destination raises `AirbyteMissingResourceError` naming `destination_id`."""
    workspace = _patch_deploy_connection_workspace(
        monkeypatch, missing_ids={"destination-id"}
    )

    with pytest.raises(AirbyteMissingResourceError, match="`destination_id`"):
        cloud_mcp.create_connection(
            cast(Context, object()),
            connection_name="My Connection",
            source_id="source-id",
            destination_id="destination-id",
            workspace_id=None,
            selected_streams=["users"],
            table_prefix=None,
        )

    assert workspace.deploy_calls == []


def test_create_connection_on_cloud_unknown_source_names_arg(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An unknown source raises `AirbyteMissingResourceError` naming `source_id`."""
    workspace = _patch_deploy_connection_workspace(
        monkeypatch, missing_ids={"source-id"}
    )

    with pytest.raises(AirbyteMissingResourceError, match="`source_id`"):
        cloud_mcp.create_connection(
            cast(Context, object()),
            connection_name="My Connection",
            source_id="source-id",
            destination_id="destination-id",
            workspace_id=None,
            selected_streams=["users"],
            table_prefix=None,
        )

    assert workspace.deploy_calls == []


class _CombinedListingWorkspace:
    """Fake `CloudWorkspace` returning one source and one destination."""

    def __init__(self) -> None:
        self.calls: list[dict[str, object]] = []

    def list_connectors(
        self,
        *,
        connector_type: ConnectorType | None = None,
        feature_filter: ConnectorFeature | None = None,
        name_contains: str | None = None,
        limit: int | None = None,
    ) -> list[_CloudConnectorLike]:
        """Capture filters and mimic the core `list_connectors` filtering."""
        self.calls.append({
            "connector_type": connector_type,
            "feature_filter": feature_filter,
            "name_contains": name_contains,
            "limit": limit,
        })
        items = [
            _CloudConnectorLike(
                connector_id="source-1",
                connector_type=ConnectorType.SOURCE,
                name="GitHub",
                connector_url="https://cloud.airbyte.com/source-1",
                enabled_features=frozenset({
                    ConnectorFeature.DIRECT_ACCESS,
                    ConnectorFeature.DIRECT_API_QUERY,
                }),
            ),
            _CloudConnectorLike(
                connector_id="destination-1",
                connector_type=ConnectorType.DESTINATION,
                name="Snowflake",
                connector_url="https://cloud.airbyte.com/destination-1",
                enabled_features=frozenset({
                    ConnectorFeature.DIRECT_ACCESS,
                    ConnectorFeature.DIRECT_SQL_QUERY,
                }),
            ),
        ]
        if connector_type is not None:
            items = [item for item in items if item.connector_type == connector_type]
        if feature_filter is not None:
            items = [item for item in items if feature_filter in item.enabled_features]
        if name_contains:
            items = [item for item in items if name_contains in item.name]
        return items if limit is None else items[:limit]


def _patch_combined_listing(
    monkeypatch: pytest.MonkeyPatch,
) -> _CombinedListingWorkspace:
    workspace = _CombinedListingWorkspace()
    monkeypatch.setattr(cloud_mcp, "_get_cloud_workspace", lambda _ctx, _id: workspace)
    return workspace


def test_list_cloud_connectors_returns_both_kinds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The combined tool maps each connector's type and enabled features."""
    _patch_combined_listing(monkeypatch)

    results = cloud_mcp.list_connectors(
        None,
        workspace_id=None,
        name_contains=None,
        limit=None,
        feature_filter=None,
    )
    assert [(r.id, r.connector_type) for r in results] == [
        ("source-1", "source"),
        ("destination-1", "destination"),
    ]
    assert results[0].enabled_features == cloud_mcp.FEATURES_NOT_CHECKED
    assert results[1].enabled_features == cloud_mcp.FEATURES_NOT_CHECKED

    resolved = cloud_mcp.list_connectors(
        None,
        workspace_id=None,
        name_contains=None,
        limit=None,
        feature_filter=ConnectorFeature.DIRECT_ACCESS,
    )
    assert resolved[0].enabled_features == [
        ConnectorFeature.DIRECT_ACCESS,
        ConnectorFeature.DIRECT_API_QUERY,
    ]
    assert resolved[1].enabled_features == [
        ConnectorFeature.DIRECT_ACCESS,
        ConnectorFeature.DIRECT_SQL_QUERY,
    ]


def test_list_cloud_connectors_filters(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`connector_type` and `feature_filter` narrow the combined listing."""
    workspace = _patch_combined_listing(monkeypatch)

    results = cloud_mcp.list_connectors(
        None,
        workspace_id=None,
        connector_type=ConnectorType.DESTINATION,
        name_contains=None,
        limit=None,
        feature_filter=ConnectorFeature.DIRECT_SQL_QUERY,
    )

    assert workspace.calls[0]["connector_type"] == ConnectorType.DESTINATION
    assert workspace.calls[0]["feature_filter"] is None
    assert [(r.id, r.connector_type) for r in results] == [
        ("destination-1", "destination")
    ]


def test_list_custom_source_definitions_does_not_forward_organization_shared_option(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workspace = SimpleNamespace(
        list_custom_source_definitions=MagicMock(return_value=[])
    )
    monkeypatch.setattr(cloud_mcp, "_get_cloud_workspace", lambda _ctx, _id: workspace)

    results = cloud_mcp.list_custom_source_definitions(
        None,
        workspace_id="workspace-id",
    )

    assert results == []
    workspace.list_custom_source_definitions.assert_called_once_with(
        definition_type="yaml",
    )


def test_get_external_access_skill_docs_tool(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The tool forwards `docs_skill_id`/`section` and renders the docs result."""
    guidance = DirectAccessGuidance(
        metadata=DirectAccessGuidanceIndexEntry(
            id="connector-source:source-1", title="GitHub", warnings=["partial"]
        ),
        outline=[
            DirectAccessGuidanceSection(id="setup", title="Setup"),
        ],
        content=[{"type": "paragraph", "text": "Hello"}],
        section_id="setup",
    )
    calls: list[dict[str, object]] = []
    workspace = SimpleNamespace(
        get_agent_skill_docs=lambda skill_id, *, connector_id=None, section=None: (
            calls.append({
                "skill_id": skill_id,
                "connector_id": connector_id,
                "section": section,
            }),
            guidance,
        )[1]
    )
    monkeypatch.setattr(
        guidance_mcp, "_get_cloud_workspace", lambda _ctx, _id: workspace
    )

    result = guidance_mcp.get_external_access_skill_docs(
        None,
        docs_skill_id="connector-source:source-1",
        section="setup",
        workspace_id=None,
    )

    assert isinstance(result, guidance_mcp.ExternalAccessSkillDocsResult)
    assert calls == [
        {
            "skill_id": "connector-source:source-1",
            "connector_id": None,
            "section": "setup",
        }
    ]
    assert result.skill_id == "connector-source:source-1"
    assert result.title == "GitHub"
    assert result.section_id == "setup"
    assert result.warnings == ["partial"]
    assert "Hello" in result.content


def test_get_external_access_skill_docs_tool_returns_direct_access_enablement_link(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    enablement_url = (
        "https://cloud.airbyte.com/x/enable-direct-access?skip-consent-screen=false"
    )
    error = AirbyteExternalAccessNotEnabledError(
        connector_name="GitHub",
        connector_id="source-1",
        enablement_url=enablement_url,
    )
    workspace = SimpleNamespace(get_agent_skill_docs=MagicMock(side_effect=error))
    monkeypatch.setattr(
        guidance_mcp, "_get_cloud_workspace", lambda _ctx, _id: workspace
    )

    result = guidance_mcp.get_external_access_skill_docs(
        None,
        docs_skill_id="connector-source:source-1",
        workspace_id=None,
    )

    assert result.errors == [
        "Show the user this message as-is: Direct access is currently disabled for "
        "GitHub. [Click here](https://cloud.airbyte.com/x/enable-direct-access?"
        "skip-consent-screen=false) to enable it."
    ]
    assert result.content == ""


def test_get_external_access_skill_docs_tool_redacts_connector_name_and_preserves_enablement_url(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    enablement_url = (
        "https://cloud.airbyte.com/x/enable-direct-access?skip-consent-screen=false"
    )
    error = AirbyteExternalAccessNotEnabledError(
        connector_name="My source https://user:secret@host/x?token=abc",
        connector_id="source-1",
        enablement_url=enablement_url,
    )
    workspace = SimpleNamespace(get_agent_skill_docs=MagicMock(side_effect=error))
    monkeypatch.setattr(
        guidance_mcp, "_get_cloud_workspace", lambda _ctx, _id: workspace
    )

    result = guidance_mcp.get_external_access_skill_docs(
        None,
        docs_skill_id="connector-source:source-1",
        workspace_id=None,
    )

    assert "secret" not in result.errors[0]
    assert "token=abc" not in result.errors[0]
    assert enablement_url in result.errors[0]


def test_get_external_access_skill_docs_tool_reraises_without_enablement_url(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    error = AirbyteExternalAccessNotEnabledError(
        connector_name="GitHub",
        connector_id="source-1",
    )
    workspace = SimpleNamespace(get_agent_skill_docs=MagicMock(side_effect=error))
    monkeypatch.setattr(
        guidance_mcp, "_get_cloud_workspace", lambda _ctx, _id: workspace
    )

    with pytest.raises(AirbyteExternalAccessNotEnabledError):
        guidance_mcp.get_external_access_skill_docs(
            None,
            docs_skill_id="connector-source:source-1",
            workspace_id=None,
        )


def test_get_external_access_skill_docs_tool_connector_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The tool forwards `connector_id` to the workspace method."""
    guidance = DirectAccessGuidance(
        metadata=DirectAccessGuidanceIndexEntry(id="connector-source:source-1"),
        content=[],
    )
    calls: list[dict[str, object]] = []
    workspace = SimpleNamespace(
        get_agent_skill_docs=lambda skill_id, *, connector_id=None, section=None: (
            calls.append({
                "skill_id": skill_id,
                "connector_id": connector_id,
                "section": section,
            }),
            guidance,
        )[1]
    )
    monkeypatch.setattr(
        cloud_mcp, "_resolve_resource_workspace_id", lambda *_args, **_kwargs: None
    )
    monkeypatch.setattr(
        cloud_mcp, "_get_cloud_workspace", lambda _ctx, _id=None: workspace
    )

    result = guidance_mcp.get_external_access_skill_docs(
        None,
        connector_id="source-1",
        workspace_id=None,
    )

    assert isinstance(result, guidance_mcp.ExternalAccessSkillDocsResult)
    assert calls == [{"skill_id": None, "connector_id": "source-1", "section": None}]
    assert result.skill_id == "connector-source:source-1"


class _RecordingExecuteConnector:
    """Fake connector recording `execute_api_*`/`execute_sql_query` calls."""

    def __init__(
        self,
        *,
        error: AirbyteExternalAccessNotEnabledError | None = None,
        connector_id: str = "source-1",
        connector_type: ConnectorType = ConnectorType.SOURCE,
    ) -> None:
        self.calls: list[tuple[str, dict[str, object]]] = []
        self.result = ExternalApiExecuteResult(status="success", result={"ok": True})
        self.error = error
        self.connector_id = connector_id
        self.connector_type = connector_type

    def execute_api_query(
        self, entity_type: str, action: object, api_args: object, **kwargs: object
    ) -> object:
        self.calls.append((
            "query",
            {
                "entity_type": entity_type,
                "action": action,
                "api_args": api_args,
                **kwargs,
            },
        ))
        if self.error is not None:
            raise self.error
        return self.result

    def execute_api_action(
        self, entity_type: str, action: object, api_args: object, **kwargs: object
    ) -> object:
        self.calls.append((
            "action",
            {
                "entity_type": entity_type,
                "action": action,
                "api_args": api_args,
                **kwargs,
            },
        ))
        if self.error is not None:
            raise self.error
        return self.result

    def execute_sql_query(self, sql: str, **kwargs: object) -> object:
        self.calls.append(("sql", {"sql": sql, **kwargs}))
        if self.error is not None:
            raise self.error
        return self.result

    def execute_search_query(self, prompt: str, **kwargs: object) -> object:
        self.calls.append(("search", {"prompt": prompt, **kwargs}))
        if self.error is not None:
            raise self.error
        return ExternalSearchResult(hits=[], metadata=[])

    def get_search_status(self) -> object:
        self.calls.append(("search_status", {}))
        if self.error is not None:
            raise self.error
        return ExternalSearchStatusResult.model_validate({
            "sources": [
                {
                    "source_id": "source-1",
                    "streams": [{"name": "issues"}, {"name": "users"}],
                },
                {
                    "source_id": "source-2",
                    "streams": [{"name": "deals", "namespace": "crm"}],
                },
            ]
        })


def _execute_workspace(
    monkeypatch: pytest.MonkeyPatch, connector: _RecordingExecuteConnector
) -> SimpleNamespace:
    """Patch `_get_cloud_workspace` to return a workspace serving `connector`."""
    get_connector = MagicMock(return_value=connector)
    workspace = SimpleNamespace(get_connector=get_connector)
    monkeypatch.setattr(
        cloud_mcp, "_get_cloud_workspace", lambda _ctx, _id=None: workspace
    )
    monkeypatch.setattr(
        cloud_mcp, "_resolve_resource_workspace_id", lambda *_args, **_kwargs: None
    )
    return workspace


def test_execute_external_api_query_forwards_kwargs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The tool forwards every kwarg, parsing JSON `api_args` and CSV field lists."""
    connector = _RecordingExecuteConnector()
    workspace = _execute_workspace(monkeypatch, connector)

    result = cloud_mcp.execute_external_api_query(
        None,
        connector_id="source-1",
        entity_type="issues",
        action="list",
        api_args='{"repository": "airbytehq/PyAirbyte"}',
        select_fields="id,title",
        exclude_fields=["body"],
        page_size=5,
        cursor="cursor-1",
        skip_truncation=False,
        intent="test",
        workspace_id=None,
    )

    workspace.get_connector.assert_called_once_with("source-1")
    (kind, kwargs) = connector.calls[0]
    assert kind == "query"
    assert kwargs == {
        "entity_type": "issues",
        "action": "list",
        "api_args": {"repository": "airbytehq/PyAirbyte"},
        "select_fields": ["id", "title"],
        "exclude_fields": ["body"],
        "page_size": 5,
        "cursor": "cursor-1",
        "skip_truncation": False,
        "intent": "test",
    }
    assert result.status == "success"


def test_execute_external_api_query_returns_direct_access_error_result(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The tool returns the cached connector name and enablement link in errors."""
    error = AirbyteExternalAccessNotEnabledError(
        connector_id="source-1",
        connector_name="GitHub Issues",
        enablement_url="https://cloud.airbyte.com/workspaces/workspace-1/source/source-1",
    )
    connector = _RecordingExecuteConnector(error=error)
    _execute_workspace(monkeypatch, connector)

    result = cloud_mcp.execute_external_api_query(
        None,
        connector_id="source-1",
        entity_type="issues",
        workspace_id=None,
    )

    assert result.status == "error"
    assert result.errors == [
        "Show the user this message as-is: Direct access is currently disabled for "
        "GitHub Issues. [Click here](https://cloud.airbyte.com/workspaces/workspace-1/"
        "source/source-1) to enable it."
    ]


def test_execute_external_sql_query_uses_fallback_direct_access_label(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The SQL tool falls back to connector type and ID when its name is unavailable."""
    error = AirbyteExternalAccessNotEnabledError(
        connector_id="destination-1",
        enablement_url=(
            "https://cloud.airbyte.com/workspaces/workspace-1/destination/destination-1"
        ),
    )
    connector = _RecordingExecuteConnector(
        error=error,
        connector_id="destination-1",
        connector_type=ConnectorType.DESTINATION,
    )
    _execute_workspace(monkeypatch, connector)

    result = cloud_mcp.execute_external_sql_query(
        None,
        connector_id="destination-1",
        sql="SHOW TABLES",
        workspace_id=None,
    )

    assert result.status == "error"
    assert result.errors == [
        "Show the user this message as-is: Direct access is currently disabled for "
        "destination destination-1. [Click here](https://cloud.airbyte.com/workspaces/"
        "workspace-1/destination/destination-1) to enable it."
    ]


def test_execute_external_api_action_reraises_without_enablement_url(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The action tool re-raises errors that lack an enablement URL."""
    error = AirbyteExternalAccessNotEnabledError(connector_id="source-1")
    connector = _RecordingExecuteConnector(error=error)
    _execute_workspace(monkeypatch, connector)

    with pytest.raises(AirbyteExternalAccessNotEnabledError) as exc_info:
        cloud_mcp._execute_external_api_action(
            None,
            connector_id="source-1",
            entity_type="issues",
            action=ExternalApiWriteAction.CREATE,
            api_args={"title": "Bug"},
            workspace_id=None,
        )

    assert exc_info.value is error


def test_execute_external_api_query_rejects_non_object_api_args(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A non-object `api_args` string raises `AirbyteLibInputError`."""
    connector = _RecordingExecuteConnector()
    _execute_workspace(monkeypatch, connector)

    with pytest.raises(AirbyteLibInputError, match="JSON object"):
        cloud_mcp.execute_external_api_query(
            None,
            connector_id="source-1",
            entity_type="issues",
            api_args='["not", "an", "object"]',
            workspace_id=None,
        )
    assert connector.calls == []


def test_execute_external_api_action_uses_write_path(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The write tool calls `execute_api_action`, not `execute_api_query`."""
    connector = _RecordingExecuteConnector()
    _execute_workspace(monkeypatch, connector)

    cloud_mcp._execute_external_api_action(
        None,
        connector_id="source-1",
        entity_type="issues",
        action=ExternalApiWriteAction.CREATE,
        api_args={"title": "Bug"},
        workspace_id=None,
    )

    (kind, kwargs) = connector.calls[0]
    assert kind == "action"
    assert kwargs["entity_type"] == "issues"
    assert kwargs["action"] is ExternalApiWriteAction.CREATE
    assert kwargs["api_args"] == {"title": "Bug"}


@pytest.mark.parametrize(
    "tool_fn",
    [cloud_mcp.execute_external_api_query, cloud_mcp._execute_external_api_action],
)
def test_external_api_intent_guidance(tool_fn: Callable[..., Any]) -> None:
    """Explicit intents request English metadata, not English user-facing replies."""
    app = FastMCP("intent-guidance-test")
    app.tool(tool_fn)
    (tool,) = asyncio.run(app.list_tools())
    schema = tool.parameters
    intent = schema["properties"]["intent"]

    assert "Always write `intent` in English" in intent["description"]
    assert "one English sentence" in intent["description"]
    assert "regardless of the conversation's language" in intent["description"]
    assert (
        "Continue responding to the user in their preferred language"
        in intent["description"]
    )
    assert (
        "Omit argument values, personal information, and secrets"
        in intent["description"]
    )
    assert "intent" not in schema.get("required", [])
    assert intent["default"] is None


def test_execute_external_api_action_is_not_advertised() -> None:
    """The write tool stays hidden until the backend supports write actions."""
    from airbyte.mcp import server

    names = {tool.name for tool in asyncio.run(server.app.list_tools())}
    assert "execute_external_api_query" in names
    assert "execute_external_api_action" not in names


def test_execute_external_sql_query_forwards_args(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The SQL tool forwards `sql`/`sql_dialect`/`page_size`/`cursor`."""
    connector = _RecordingExecuteConnector()
    _execute_workspace(monkeypatch, connector)

    cloud_mcp.execute_external_sql_query(
        None,
        connector_id="destination-1",
        sql="SHOW TABLES",
        sql_dialect="snowflake",
        page_size=10,
        cursor="cursor-2",
        workspace_id=None,
    )
    cloud_mcp.execute_external_sql_query(
        None,
        connector_id="destination-1",
        sql="SELECT * FROM users LIMIT 1",
        dry_run=True,
        workspace_id=None,
    )

    (kind, kwargs) = connector.calls[0]
    assert kind == "sql"
    assert kwargs == {
        "sql": "SHOW TABLES",
        "sql_dialect": "snowflake",
        "page_size": 10,
        "cursor": "cursor-2",
        "dry_run": False,
    }
    (kind, kwargs) = connector.calls[1]
    assert kind == "sql"
    assert kwargs["dry_run"] is True


def test_execute_external_search_query_forwards_args(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The search tool forwards every arg, parsing a JSON `streams` string."""
    connector = _RecordingExecuteConnector()
    workspace = _execute_workspace(monkeypatch, connector)

    result = cloud_mcp.execute_external_search_query(
        None,
        connector_id="source-1",
        prompt="refund requests",
        search_type=ExternalSearchType.SEMANTIC,
        limit=5,
        streams='[{"stream_name": "issues", "fields": ["title"]}]',
        lookback_seconds=3600,
        max_context_chars=200,
        min_similarity=0.3,
        max_similarity_diff=0.1,
        destination_id="destination-1",
        workspace_id=None,
    )
    cloud_mcp.execute_external_search_query(
        None,
        connector_id="source-1",
        prompt="refund requests",
        streams=[{"stream_name": "users"}],
        workspace_id=None,
    )

    workspace.get_connector.assert_called_with(connector_id="source-1")
    (kind, kwargs) = connector.calls[0]
    assert kind == "search"
    assert kwargs == {
        "prompt": "refund requests",
        "search_type": ExternalSearchType.SEMANTIC,
        "limit": 5,
        "streams": [{"stream_name": "issues", "fields": ["title"]}],
        "lookback_seconds": 3600,
        "max_context_chars": 200,
        "min_similarity": 0.3,
        "max_similarity_diff": 0.1,
        "destination_id": "destination-1",
        "include_entity_data": False,
    }
    (kind, kwargs) = connector.calls[1]
    assert kind == "search"
    assert kwargs["search_type"] is ExternalSearchType.HYBRID
    assert kwargs["include_entity_data"] is False
    assert kwargs["streams"] == [{"stream_name": "users"}]
    assert kwargs["limit"] is None
    assert isinstance(result, ExternalSearchResult)


@pytest.mark.parametrize(
    "streams",
    [
        pytest.param("not json", id="invalid_json"),
        pytest.param('{"stream_name": "issues"}', id="object_not_array"),
        pytest.param('["issues"]', id="array_of_strings"),
    ],
)
def test_execute_external_search_query_rejects_bad_streams(
    monkeypatch: pytest.MonkeyPatch,
    streams: str,
) -> None:
    """A `streams` string that is not a JSON array of objects raises `AirbyteLibInputError`."""
    connector = _RecordingExecuteConnector()
    _execute_workspace(monkeypatch, connector)

    with pytest.raises(AirbyteLibInputError, match="`streams`"):
        cloud_mcp.execute_external_search_query(
            None,
            connector_id="source-1",
            prompt="refund requests",
            streams=streams,
            workspace_id=None,
        )
    assert connector.calls == []


@pytest.mark.parametrize(
    ("stream_name", "expected"),
    [
        pytest.param(
            None,
            [("source-1", ["issues", "users"]), ("source-2", ["deals"])],
            id="no_filter",
        ),
        pytest.param("users", [("source-1", ["users"])], id="filters_streams"),
        pytest.param("missing", [], id="no_match"),
    ],
)
def test_get_cloud_search_status_filters_by_stream_name(
    monkeypatch: pytest.MonkeyPatch,
    stream_name: str | None,
    expected: list[tuple[str, list[str]]],
) -> None:
    """`stream_name` filters streams client-side and drops sources left without any."""
    connector = _RecordingExecuteConnector()
    workspace = _execute_workspace(monkeypatch, connector)

    result = cloud_mcp.get_search_index_status(
        None,
        connector_id="destination-1",
        stream_name=stream_name,
        workspace_id=None,
    )

    workspace.get_connector.assert_called_once_with(connector_id="destination-1")
    assert connector.calls == [("search_status", {})]
    assert [
        (source.source_id, [stream.name for stream in source.streams])
        for source in result.sources
    ] == expected


@pytest.mark.parametrize(
    ("stream_name", "namespace", "expected", "expected_warning"),
    [
        pytest.param(None, "crm", [("source-2", ["deals"])], None, id="namespace"),
        pytest.param(
            "deals", "crm", [("source-2", ["deals"])], None, id="name_and_namespace"
        ),
        pytest.param(
            "issues",
            "crm",
            [],
            "No indexed stream matches stream_name='issues', namespace='crm'. "
            "Indexed streams: crm.deals, issues, users.",
            id="namespace_miss",
        ),
        pytest.param(
            "missing",
            None,
            [],
            "No indexed stream matches stream_name='missing'. "
            "Indexed streams: crm.deals, issues, users.",
            id="stream_miss",
        ),
    ],
)
def test_get_cloud_search_status_namespace_filter_and_miss_warning(
    monkeypatch: pytest.MonkeyPatch,
    stream_name: str | None,
    namespace: str | None,
    expected: list[tuple[str, list[str]]],
    expected_warning: str | None,
) -> None:
    """A filter that matches nothing returns a warning listing the indexed streams."""
    connector = _RecordingExecuteConnector()
    _execute_workspace(monkeypatch, connector)

    result = cloud_mcp.get_search_index_status(
        None,
        connector_id="destination-1",
        stream_name=stream_name,
        namespace=namespace,
        workspace_id=None,
    )

    assert [
        (source.source_id, [stream.name for stream in source.streams])
        for source in result.sources
    ] == expected
    assert result.warnings == ([expected_warning] if expected_warning else [])


def test_get_cloud_search_status_miss_warning_caps_stream_list(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connector = _RecordingExecuteConnector()
    status = ExternalSearchStatusResult.model_validate({
        "sources": [
            {
                "source_id": "source-1",
                "streams": [{"name": f"stream_{index:02d}"} for index in range(25)],
            }
        ]
    })
    monkeypatch.setattr(connector, "get_search_status", lambda: status)
    _execute_workspace(monkeypatch, connector)

    result = cloud_mcp.get_search_index_status(
        None,
        connector_id="source-1",
        stream_name="missing",
        workspace_id=None,
    )

    (warning,) = result.warnings
    assert "stream_19" in warning
    assert "stream_20" not in warning
    assert warning.endswith("(and 5 more).")


@pytest.mark.parametrize(
    ("connector_type", "getter", "getter_kwarg"),
    [
        pytest.param(ConnectorType.SOURCE, "get_source", "source_id", id="source"),
        pytest.param(
            ConnectorType.DESTINATION,
            "get_destination",
            "destination_id",
            id="destination",
        ),
    ],
)
def test_search_tools_use_connector_type_without_probe(
    monkeypatch: pytest.MonkeyPatch,
    connector_type: ConnectorType,
    getter: str,
    getter_kwarg: str,
) -> None:
    """An explicit `connector_type` builds a typed connector, skipping the kind probe."""
    connector = _RecordingExecuteConnector()
    typed_getter = MagicMock(return_value=connector)
    workspace = SimpleNamespace(
        get_connector=MagicMock(side_effect=AssertionError("unexpected kind probe")),
        **{getter: typed_getter},
    )
    monkeypatch.setattr(
        cloud_mcp, "_get_cloud_workspace", lambda _ctx, _id=None: workspace
    )
    monkeypatch.setattr(
        cloud_mcp, "_resolve_resource_workspace_id", lambda *_args, **_kwargs: None
    )

    cloud_mcp.execute_external_search_query(
        None,
        connector_id="connector-1",
        connector_type=connector_type,
        prompt="refund requests",
        workspace_id=None,
    )
    cloud_mcp.get_search_index_status(
        None,
        connector_id="connector-1",
        connector_type=connector_type,
        workspace_id=None,
    )

    assert typed_getter.call_args_list == [
        ((), {getter_kwarg: "connector-1"}),
        ((), {getter_kwarg: "connector-1"}),
    ]
    workspace.get_connector.assert_not_called()
    assert [kind for kind, _ in connector.calls] == ["search", "search_status"]


_SEARCH_ENABLEMENT_URL = (
    "https://cloud.airbyte.com/workspaces/workspace-1/source/source-1"
)


_ORG_ENABLEMENT_URL = "https://cloud.airbyte.com/organization/org-1/context-layer"


@pytest.mark.parametrize(
    ("connector_name", "organization_url", "expected_message"),
    [
        pytest.param(
            "GitHub Issues",
            None,
            "Show the user this message as-is: Search is currently disabled for "
            f"GitHub Issues. [Click here]({_SEARCH_ENABLEMENT_URL}) to enable it.",
            id="connector_link_only",
        ),
        pytest.param(
            None,
            None,
            "Show the user this message as-is: Search is currently disabled for "
            f"source source-1. [Click here]({_SEARCH_ENABLEMENT_URL}) to enable it.",
            id="fallback_label",
        ),
        pytest.param(
            "GitHub Issues",
            _ORG_ENABLEMENT_URL,
            "Show the user this message as-is: Search is currently disabled for "
            "GitHub Issues. If the Context layer isn't enabled for your organization yet, "
            f"an organization admin can [click here]({_ORG_ENABLEMENT_URL}) to enable it "
            f"first. Then [click here]({_SEARCH_ENABLEMENT_URL}) to turn on agent access "
            "and search for GitHub Issues specifically.",
            id="organization_and_connector_links",
        ),
    ],
)
def test_search_tools_return_search_disabled_errors(
    monkeypatch: pytest.MonkeyPatch,
    connector_name: str | None,
    organization_url: str | None,
    expected_message: str,
) -> None:
    """Both search tools return the enablement links and agent guidance when disabled."""
    error = AirbyteExternalAccessNotEnabledError(
        connector_id="source-1",
        connector_name=connector_name,
        enablement_url=_SEARCH_ENABLEMENT_URL,
        organization_enablement_url=organization_url,
    )
    connector = _RecordingExecuteConnector(error=error)
    _execute_workspace(monkeypatch, connector)

    search = cloud_mcp.execute_external_search_query(
        None,
        connector_id="source-1",
        prompt="refund requests",
        workspace_id=None,
    )
    status = cloud_mcp.get_search_index_status(
        None,
        connector_id="source-1",
        stream_name="issues",
        workspace_id=None,
    )

    expected_errors = [
        expected_message,
        "Once search is enabled, the connector's synced data must be indexed before "
        "searches return results. New syncs are indexed as they run; data already in the "
        "destination is indexed only after `request_search_index_backfill`. Call "
        "`get_search_index_status` to check which streams are indexed and whether their "
        "backfill is complete.",
    ]
    assert search.errors == expected_errors
    assert search.hits == []
    assert search.warnings == []
    assert status.errors == expected_errors
    assert status.sources == []
    assert status.warnings == []


def test_search_disabled_errors_are_redacted(monkeypatch: pytest.MonkeyPatch) -> None:
    """Credentials in the connector name or enablement URLs never reach the agent."""
    error = AirbyteExternalAccessNotEnabledError(
        connector_id="source-1",
        connector_name="GitHub Bearer abc.def-123",
        enablement_url="https://user:pw@cloud.airbyte.com/source/source-1?token=s3cr3t",
        organization_enablement_url=f"{_ORG_ENABLEMENT_URL}?token=s3cr3t",
    )
    connector = _RecordingExecuteConnector(error=error)
    _execute_workspace(monkeypatch, connector)

    search = cloud_mcp.execute_external_search_query(
        None,
        connector_id="source-1",
        prompt="refund requests",
        workspace_id=None,
    )

    message = search.errors[0]
    for secret in ("abc.def-123", "user:pw", "s3cr3t"):
        assert secret not in message
    assert "Bearer <redacted>" in message
    assert f"[click here]({_ORG_ENABLEMENT_URL})" in message


@pytest.mark.parametrize(
    "tool_name", ["execute_external_search_query", "get_search_index_status"]
)
def test_search_tools_reraise_without_enablement_url(
    monkeypatch: pytest.MonkeyPatch,
    tool_name: str,
) -> None:
    """Search tools re-raise not-enabled errors that lack an enablement URL."""
    error = AirbyteExternalAccessNotEnabledError(connector_id="source-1")
    connector = _RecordingExecuteConnector(error=error)
    _execute_workspace(monkeypatch, connector)
    kwargs: dict[str, object] = (
        {"prompt": "refund requests"}
        if tool_name == "execute_external_search_query"
        else {}
    )

    with pytest.raises(AirbyteExternalAccessNotEnabledError) as exc_info:
        getattr(cloud_mcp, tool_name)(
            None, connector_id="source-1", workspace_id=None, **kwargs
        )

    assert exc_info.value is error


@pytest.mark.parametrize(
    "insiders_env",
    [
        pytest.param(None, id="insiders_unset"),
        pytest.param("1", id="insiders_on"),
        pytest.param("0", id="insiders_off"),
    ],
)
def test_search_tools_are_always_advertised(
    monkeypatch: pytest.MonkeyPatch,
    insiders_env: str | None,
) -> None:
    """The search tools are advertised to every caller, whatever the insiders mode."""
    from airbyte.mcp import server

    if insiders_env is None:
        monkeypatch.delenv(MCP_INSIDERS_ENV_VAR, raising=False)
    else:
        monkeypatch.setenv(MCP_INSIDERS_ENV_VAR, insiders_env)
    names = {tool.name for tool in asyncio.run(server.app.list_tools())}
    assert {"execute_external_search_query", "get_search_index_status"} <= names


@pytest.mark.parametrize(
    ("insiders_env", "unsafe_visible"),
    [
        pytest.param("0", False, id="insiders_off"),
        pytest.param("1", True, id="insiders_on"),
    ],
)
def test_unsafe_connection_update_visibility(
    monkeypatch: pytest.MonkeyPatch,
    insiders_env: str,
    unsafe_visible: bool,
) -> None:
    """The safe update stays visible while the unsafe update follows insiders mode."""
    from airbyte.mcp import server

    monkeypatch.setenv(MCP_INSIDERS_ENV_VAR, insiders_env)
    for env_var in (
        MCP_ALLOW_DESTRUCTIVE_TOOLS_ENV_VAR,
        MCP_ALLOW_PIPELINE_CHANGES_ENV_VAR,
        MCP_READONLY_MODE_ENV_VAR,
    ):
        monkeypatch.delenv(env_var, raising=False)

    names = {tool.name for tool in asyncio.run(server.app.list_tools())}
    assert "update_connection" in names
    assert ("update_connection_unsafe" in names) is unsafe_visible


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        pytest.param(None, None, id="none"),
        pytest.param([], [], id="empty_list"),
        pytest.param([{"a": 1}], [{"a": 1}], id="list"),
        pytest.param('[{"a": 1}, {"b": 2}]', [{"a": 1}, {"b": 2}], id="json_string"),
    ],
)
def test_resolve_list_of_dicts(
    value: list[dict[str, object]] | str | None,
    expected: list[dict[str, object]] | None,
) -> None:
    assert resolve_list_of_dicts(value) == expected


@pytest.mark.parametrize(
    ("value", "match"),
    [
        pytest.param("[{", "not valid JSON", id="invalid_json"),
        pytest.param('{"a": 1}', "not a JSON array of objects", id="object"),
        pytest.param("[1, 2]", "not a JSON array of objects", id="array_of_ints"),
    ],
)
def test_resolve_list_of_dicts_rejects_invalid(value: str, match: str) -> None:
    with pytest.raises(AirbyteLibInputError, match=match) as exc_info:
        resolve_list_of_dicts(value, arg_name="streams")
    assert "`streams`" in exc_info.value.get_message()


def _describe_details() -> CloudConnectorDetailsResult:
    """Return a minimal `CloudConnectorDetailsResult` for describe-tool forwarding tests."""
    return CloudConnectorDetailsResult(
        connector_id="connector-1",
        connector_type="source",
        connector_name="GitHub",
        connector_url="",
        connector_definition_id="definition-id",
    )


def test_describe_cloud_connector_forwards_id_and_toggles(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`describe_connector` forwards the ID and all `with_*` toggles."""
    details = _describe_details()
    describe = MagicMock(return_value=details)
    monkeypatch.setattr(cloud_mcp, "_describe_cloud_connector", describe)
    monkeypatch.setattr(cloud_mcp, "external_access_allowed", lambda _ctx: True)
    connector = object()
    get_connector = MagicMock(return_value=connector)
    workspace = SimpleNamespace(get_connector=get_connector)
    monkeypatch.setattr(
        cloud_mcp, "_get_cloud_workspace", lambda *args, **kwargs: workspace
    )

    result = cloud_mcp.describe_connector(
        ctx=cast(Context, object()),
        connector_id="connector-1",
        workspace_id="workspace-1",
        with_config=True,
        with_replication_details=True,
        with_direct_access_guidance=True,
        with_data_replication_docs=True,
    )

    get_connector.assert_called_once_with(connector_id="connector-1")
    describe.assert_called_once_with(
        connector,
        with_config=True,
        with_replication_details=True,
        with_direct_access_guidance=True,
        with_data_replication_docs=True,
        allow_external_access=True,
    )
    assert result is details


@pytest.mark.parametrize(
    ("connector_type", "getter", "id_kwarg"),
    [
        pytest.param(ConnectorType.SOURCE, "get_source", "source_id", id="source"),
        pytest.param(
            ConnectorType.DESTINATION,
            "get_destination",
            "destination_id",
            id="destination",
        ),
    ],
)
def test_describe_cloud_connector_explicit_type_skips_lookup(
    monkeypatch: pytest.MonkeyPatch,
    connector_type: ConnectorType,
    getter: str,
    id_kwarg: str,
) -> None:
    """An explicit `connector_type` routes straight to the typed workspace getter."""
    details = _describe_details()
    describe = MagicMock(return_value=details)
    monkeypatch.setattr(cloud_mcp, "_describe_cloud_connector", describe)
    monkeypatch.setattr(cloud_mcp, "external_access_allowed", lambda _ctx: True)
    connector = object()
    typed_getter = MagicMock(return_value=connector)
    get_connector = MagicMock()
    workspace = SimpleNamespace(**{
        getter: typed_getter,
        "get_connector": get_connector,
    })
    monkeypatch.setattr(
        cloud_mcp, "_get_cloud_workspace", lambda *args, **kwargs: workspace
    )

    result = cloud_mcp.describe_connector(
        ctx=cast(Context, object()),
        connector_id="connector-1",
        connector_type=connector_type,
        workspace_id="workspace-1",
        with_config=True,
        with_replication_details=True,
        with_direct_access_guidance=True,
        with_data_replication_docs=True,
    )

    typed_getter.assert_called_once_with(**{id_kwarg: "connector-1"})
    get_connector.assert_not_called()
    describe.assert_called_once_with(
        connector,
        with_config=True,
        with_replication_details=True,
        with_direct_access_guidance=True,
        with_data_replication_docs=True,
        allow_external_access=True,
    )
    assert result is details


@dataclass
class _DescribedConnector:
    """Subset of `CloudConnector` exercised by `_describe_cloud_connector` tests."""

    connector_id: str = "connector-1"
    connector_type: ConnectorType = ConnectorType.SOURCE
    name: str | None = "GitHub"
    connector_url: str = ""
    definition_id: str = "definition-id"
    enabled_features: frozenset[ConnectorFeature] = frozenset()

    def __post_init__(self) -> None:
        self._integration_name: str | AirbyteCloudError = "GitHub"
        self.workspace = SimpleNamespace(_has_context_layer_api=lambda: False)
        self.inspect_result: object | None = None
        self.inspect_error: AirbyteCloudError | None = None
        self.config: dict[str, object] | AirbyteCloudError = {"key": "value"}
        self.guidance: DirectAccessGuidance | Exception | None = None
        self.replication_docs: list[object] | Exception = []

    @property
    def integration_name(self) -> str:
        """The integration title, raising the stored error when set."""
        if isinstance(self._integration_name, AirbyteCloudError):
            raise self._integration_name
        return self._integration_name

    def is_feature_enabled(self, feature: ConnectorFeature) -> bool:
        return feature in self.enabled_features

    def _context_layer_inspect(
        self,
        *,
        warnings: list[str],
        format_error: Callable[[AirbyteCloudError], str] = str,
        **_kwargs: object,
    ) -> object:
        if self.inspect_error is not None:
            warnings.append(
                f"Connector inspect failed: {format_error(self.inspect_error)}"
            )
            return None
        return self.inspect_result

    def as_cloud_source(self) -> "_DescribedConnector":
        return self

    def as_cloud_destination(self) -> "_DescribedConnector":
        return self

    @property
    def configuration(self) -> dict[str, object]:
        if isinstance(self.config, AirbyteCloudError):
            raise self.config
        return self.config

    def get_direct_access_guidance(self, **_kwargs: object) -> DirectAccessGuidance:
        if isinstance(self.guidance, Exception):
            raise self.guidance
        assert self.guidance is not None
        return self.guidance

    def get_data_replication_docs(self, **_kwargs: object) -> list[object]:
        if isinstance(self.replication_docs, AirbyteCloudError):
            raise self.replication_docs
        return self.replication_docs


def _describe(
    connector: _DescribedConnector, **overrides: object
) -> CloudConnectorDetailsResult:
    kwargs = {
        "with_config": False,
        "with_replication_details": False,
        "with_direct_access_guidance": False,
        "with_data_replication_docs": False,
    }
    kwargs.update(overrides)
    return cloud_mcp._describe_cloud_connector(connector, **kwargs)  # noqa: SLF001


def test_describe_helper_reports_identity_and_enabled_features() -> None:
    """Identity fields populate always; `enabled_features` is sorted by value."""
    connector = _DescribedConnector(
        enabled_features=frozenset({
            ConnectorFeature.DIRECT_API_QUERY,
            ConnectorFeature.DIRECT_ACCESS,
        })
    )

    result = _describe(connector)

    assert result.connector_id == "connector-1"
    assert result.connector_type == "source"
    assert result.connector_name == "GitHub"
    assert result.integration_name == "GitHub"
    assert result.enabled_features == [
        ConnectorFeature.DIRECT_ACCESS,
        ConnectorFeature.DIRECT_API_QUERY,
    ]
    assert result.warnings == []


def test_describe_helper_destination_with_no_features() -> None:
    """A connector with no enabled features reports an empty list."""
    connector = _DescribedConnector(connector_type=ConnectorType.DESTINATION)

    result = _describe(connector)

    assert result.connector_type == "destination"
    assert result.enabled_features == []


def test_describe_helper_integration_name_failure_warns() -> None:
    """A definition lookup failure warns and leaves `integration_name` unset."""
    connector = _DescribedConnector()
    connector._integration_name = AirbyteCloudError(message="lookup boom")  # noqa: SLF001

    result = _describe(connector)

    assert result.integration_name is None
    assert any("Integration name lookup failed" in w for w in result.warnings)


def test_describe_helper_collects_inspect_warnings() -> None:
    """Context Layer `inspect` failures and warnings land in `warnings`."""
    connector = _DescribedConnector(
        enabled_features=frozenset({ConnectorFeature.DIRECT_ACCESS})
    )
    connector.workspace = SimpleNamespace(_has_context_layer_api=lambda: True)
    connector.inspect_error = AirbyteCloudError(message="inspect boom")

    result = _describe(connector)

    assert any("Connector inspect failed" in w for w in result.warnings)


def test_describe_helper_extends_context_layer_warnings() -> None:
    """Warnings reported by a successful `inspect` are surfaced too."""
    connector = _DescribedConnector(
        enabled_features=frozenset({ConnectorFeature.DIRECT_ACCESS})
    )
    connector.workspace = SimpleNamespace(_has_context_layer_api=lambda: True)
    connector.inspect_result = SimpleNamespace(warnings=["Partial runtime metadata."])

    result = _describe(connector)

    assert "Partial runtime metadata." in result.warnings


@pytest.mark.parametrize(
    ("connector_type", "configuration"),
    [
        pytest.param(
            ConnectorType.SOURCE,
            {"host": "airbyte.example", "password": "**********"},
            id="source",
        ),
        pytest.param(
            ConnectorType.DESTINATION,
            {"database": "analytics"},
            id="destination",
        ),
    ],
)
def test_describe_helper_with_config_reads_connector_config(
    connector_type: ConnectorType,
    configuration: dict[str, Any],
) -> None:
    """`with_config` returns the redacted source or destination configuration."""
    connector = _DescribedConnector(connector_type=connector_type)
    connector.config = configuration

    result = _describe(connector, with_config=True)

    assert result.config == configuration
    assert not any(
        "configuration lookup failed" in warning for warning in result.warnings
    )


@pytest.mark.parametrize(
    "connector_type",
    [
        pytest.param(ConnectorType.SOURCE, id="source"),
        pytest.param(ConnectorType.DESTINATION, id="destination"),
    ],
)
def test_describe_helper_config_failure_warns(
    connector_type: ConnectorType,
) -> None:
    """A source or destination config fetch failure warns instead of raising."""
    connector = _DescribedConnector(connector_type=connector_type)
    connector.config = AirbyteCloudError(message="config boom")

    result = _describe(connector, with_config=True)

    assert result.config is None
    assert any("Connector configuration lookup failed" in w for w in result.warnings)


def test_describe_connection_includes_status_and_schedule(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The connection detail response exposes connection status and schedule."""
    schedule = ConnectionSchedule(
        schedule_type="cron",
        schedule_expression="0 0 * * * ? UTC",
    )
    connection = SimpleNamespace(
        connection_id="connection-1",
        name="Postgres to Snowflake",
        connection_url="https://cloud.airbyte.com/connections/connection-1",
        source_id="source-1",
        source=SimpleNamespace(name="Postgres"),
        destination_id="destination-1",
        destination=SimpleNamespace(name="Snowflake"),
        stream_names=["orders"],
        table_prefix="raw_",
        status="active",
        schedule=schedule,
    )
    workspace = SimpleNamespace(get_connection=lambda **_: connection)
    monkeypatch.setattr(cloud_mcp, "_get_cloud_workspace", lambda *_args: workspace)
    monkeypatch.setattr(
        cloud_mcp, "_resolve_resource_workspace_id", lambda *_args, **_kwargs: None
    )

    result = cloud_mcp.describe_connection(
        cast(Context, object()),
        connection_id="connection-1",
        workspace_id=None,
    )

    assert result.status is ConnectionStatus.ACTIVE
    assert result.schedule == schedule
    assert result.schedule is not None
    assert result.schedule.schedule_type == "cron"
    assert result.schedule.schedule_expression == "0 0 * * * ? UTC"


def test_describe_helper_with_replication_details(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`with_replication_details` returns the connections touching the connector."""
    info = CloudConnectorConnectionInfo(
        connection_id="conn-1",
        name="sync",
        source_id="source-1",
        source_name="GitHub",
        destination_id="dest-1",
        destination_name="Warehouse",
        schedule="manual",
        stream_names=["issues"],
        table_prefix="raw_",
        destination_database="analytics",
        destination_schema="raw",
    )
    monkeypatch.setattr(
        cloud_mcp.connector_docs,
        "build_connection_details",
        lambda _connector: [info],
    )
    connector = _DescribedConnector(connector_type=ConnectorType.DESTINATION)

    result = _describe(connector, with_replication_details=True)

    assert result.replication_details == [info]


def test_describe_helper_replication_details_failure_warns(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A connection listing failure warns instead of raising."""

    def fail(_connector: object) -> list[object]:
        raise AirbyteCloudError(message="listing boom")

    monkeypatch.setattr(cloud_mcp.connector_docs, "build_connection_details", fail)
    connector = _DescribedConnector(connector_type=ConnectorType.DESTINATION)

    result = _describe(connector, with_replication_details=True)

    assert result.replication_details is None
    assert any("Connection listing failed" in w for w in result.warnings)


def test_describe_helper_with_direct_access_guidance() -> None:
    """`with_direct_access_guidance` renders the connector's docs as Markdown."""
    connector = _DescribedConnector()
    connector.guidance = DirectAccessGuidance(
        metadata=DirectAccessGuidanceIndexEntry(id="connector:github", title="GitHub"),
        content=[{"type": "paragraph", "text": "Use it."}],
    )

    result = _describe(connector, with_direct_access_guidance=True)

    assert result.direct_access_guidance is not None
    assert result.direct_access_guidance.skill_id == "connector:github"
    assert result.direct_access_guidance.title == "GitHub"
    assert "Use it." in result.direct_access_guidance.content


@pytest.mark.parametrize("request_docs", [False, True])
def test_describe_connector_skips_docs_when_external_access_is_denied(
    monkeypatch: pytest.MonkeyPatch, request_docs: bool
) -> None:
    monkeypatch.setenv(MCP_ALLOW_EXTERNAL_ACCESS_ENV_VAR, "0")
    connector = _DescribedConnector(
        enabled_features=frozenset({ConnectorFeature.DIRECT_ACCESS})
    )
    connector.workspace._has_context_layer_api = lambda: True
    inspect_docs = MagicMock()
    get_guidance = MagicMock()
    get_replication_docs = MagicMock()
    monkeypatch.setattr(connector, "_context_layer_inspect", inspect_docs)
    monkeypatch.setattr(connector, "get_direct_access_guidance", get_guidance)
    monkeypatch.setattr(connector, "get_data_replication_docs", get_replication_docs)
    workspace = SimpleNamespace(get_connector=MagicMock(return_value=connector))
    monkeypatch.setattr(cloud_mcp, "_get_cloud_workspace", lambda *_args: workspace)

    result = cloud_mcp.describe_connector(
        cast(Context, object()),
        connector_id=connector.connector_id,
        workspace_id="workspace-1",
        with_config=True,
        with_replication_details=False,
        with_direct_access_guidance=request_docs,
        with_data_replication_docs=request_docs,
    )

    assert result.connector_name == connector.name
    assert result.enabled_features == [ConnectorFeature.DIRECT_ACCESS]
    assert result.config == connector.config
    assert result.direct_access_guidance is None
    assert result.data_replication_docs is None
    assert (
        any("external access is disabled" in warning for warning in result.warnings)
        is request_docs
    )
    inspect_docs.assert_not_called()
    get_guidance.assert_not_called()
    get_replication_docs.assert_not_called()


def test_describe_helper_fallback_guidance_names_no_tools() -> None:
    """The structure-only fallback docs never mention Airbyte SQL tool calls."""
    snowflake_definition_id = next(
        definition_id
        for definition_id, dialect in _SQL_PASSTHROUGH_DESTINATION_DIALECTS.items()
        if dialect == "snowflake"
    )
    destination = SimpleNamespace(
        connector_id="dest-1",
        name="Warehouse",
        definition_id=snowflake_definition_id,
        configuration={"database": "DATABASE", "schema": "SCHEMA"},
        workspace=SimpleNamespace(list_connections=lambda: []),
    )
    connector = _DescribedConnector(connector_type=ConnectorType.DESTINATION)
    connector.guidance = connector_docs.build_direct_access_sql_guidance(
        destination,
        sql_passthrough_warning=connector_docs.SQL_PASSTHROUGH_NOT_ENABLED_NOTICE,
    )

    result = _describe(connector, with_direct_access_guidance=True)

    assert result.direct_access_guidance is not None
    assert "execute_external_sql_query" not in result.direct_access_guidance.content
    assert "SHOW TABLES" not in result.direct_access_guidance.content
    assert "sql_select" not in result.direct_access_guidance.content


@pytest.mark.parametrize(
    "error",
    [
        pytest.param(AirbyteLibInputError(message="bad docs"), id="input_error"),
        pytest.param(requests.Timeout("docs timed out"), id="transport_error"),
    ],
)
def test_describe_helper_direct_access_guidance_failure_warns(error: Exception) -> None:
    """Docs failures under `with_direct_access_guidance` append a warning."""
    connector = _DescribedConnector()
    connector.guidance = error

    result = _describe(connector, with_direct_access_guidance=True)

    assert result.direct_access_guidance is None
    assert any("Direct access docs are unavailable" in w for w in result.warnings)


def test_describe_helper_data_replication_docs_failure_warns() -> None:
    """A registry miss under `with_data_replication_docs` appends a warning."""
    connector = _DescribedConnector()
    connector.replication_docs = AirbyteCloudError(message="unregistered")

    result = _describe(connector, with_data_replication_docs=True)

    assert result.data_replication_docs is None
    assert any("Data replication docs are unavailable" in w for w in result.warnings)


class _ProbingConnector:
    """Connector double whose `enabled_features` lookup can fail, with call counting."""

    def __init__(
        self,
        connector_id: str,
        probe_calls: list[str],
        *,
        features: frozenset[ConnectorFeature] = frozenset(),
        error: Exception | None = None,
    ) -> None:
        self.connector_id = connector_id
        self.connector_type = ConnectorType.SOURCE
        self.name = connector_id
        self.connector_url = f"https://cloud.airbyte.com/{connector_id}"
        self._features = features
        self._error = error
        self._probe_calls = probe_calls

    @property
    def enabled_features(self) -> frozenset[ConnectorFeature]:
        self._probe_calls.append(self.connector_id)
        if self._error is not None:
            raise self._error
        return self._features


class _ProbeListingWorkspace:
    """Fake `CloudWorkspace` returning a fixed connector list for feature-filter tests."""

    def __init__(self, connectors: list[_ProbingConnector]) -> None:
        self._connectors = connectors

    def list_connectors(
        self,
        *,
        connector_type: ConnectorType | None = None,
        feature_filter: ConnectorFeature | None = None,
        name_contains: str | None = None,
        limit: int | None = None,
    ) -> list[_ProbingConnector]:
        assert feature_filter is None
        items = self._connectors
        if connector_type is not None:
            items = [item for item in items if item.connector_type == connector_type]
        return items if limit is None else items[:limit]


def _patch_probe_listing(
    monkeypatch: pytest.MonkeyPatch, connectors: list[_ProbingConnector]
) -> None:
    workspace = _ProbeListingWorkspace(connectors)
    monkeypatch.setattr(cloud_mcp, "_get_cloud_workspace", lambda _ctx, _id: workspace)


def test_list_cloud_connectors_feature_filter_probe_failure_marks_unknown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A non-'not enabled' probe failure marks remaining connectors `"unknown"`."""
    probe_calls: list[str] = []
    _patch_probe_listing(
        monkeypatch,
        [
            _ProbingConnector(
                "source-1",
                probe_calls,
                features=frozenset({
                    ConnectorFeature.DIRECT_ACCESS,
                    ConnectorFeature.DIRECT_API_QUERY,
                }),
            ),
            _ProbingConnector(
                "source-2",
                probe_calls,
                error=AirbyteCloudApiError(status_code=502),
            ),
            _ProbingConnector(
                "source-3",
                probe_calls,
                features=frozenset({
                    ConnectorFeature.DIRECT_ACCESS,
                    ConnectorFeature.DIRECT_API_QUERY,
                }),
            ),
        ],
    )

    results = cloud_mcp.list_connectors(
        None,
        workspace_id=None,
        name_contains=None,
        limit=None,
        feature_filter=ConnectorFeature.DIRECT_ACCESS,
    )

    assert len(results) == 3
    assert results[0].enabled_features == [
        ConnectorFeature.DIRECT_ACCESS,
        ConnectorFeature.DIRECT_API_QUERY,
    ]
    for result in results[1:]:
        assert result.enabled_features == cloud_mcp.FEATURES_UNKNOWN
        assert any("enabled features are unknown" in w for w in result.warnings)
    assert probe_calls == ["source-1", "source-2"]


def test_list_cloud_connectors_feature_filter_connector_failure_keeps_probing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A connector-specific probe failure marks only that connector `"unknown"`."""
    probe_calls: list[str] = []
    _patch_probe_listing(
        monkeypatch,
        [
            _ProbingConnector(
                "source-1",
                probe_calls,
                error=AirbyteCloudApiError(status_code=422),
            ),
            _ProbingConnector(
                "source-2",
                probe_calls,
                features=frozenset(),
            ),
            _ProbingConnector(
                "source-3",
                probe_calls,
                features=frozenset({ConnectorFeature.DIRECT_ACCESS}),
            ),
        ],
    )

    results = cloud_mcp.list_connectors(
        None,
        workspace_id=None,
        name_contains=None,
        limit=None,
        feature_filter=ConnectorFeature.DIRECT_ACCESS,
    )

    assert [result.id for result in results] == ["source-1", "source-3"]
    assert results[0].enabled_features == cloud_mcp.FEATURES_UNKNOWN
    assert any("enabled features are unknown" in w for w in results[0].warnings)
    assert results[1].enabled_features == [ConnectorFeature.DIRECT_ACCESS]
    assert probe_calls == ["source-1", "source-2", "source-3"]


def test_list_cloud_connectors_limit_must_be_positive(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`limit=0` raises `AirbyteLibInputError` before listing connectors."""
    with pytest.raises(AirbyteLibInputError, match="`limit` must be greater than 0"):
        cloud_mcp.list_connectors(
            None,
            workspace_id=None,
            name_contains=None,
            limit=0,
            feature_filter=ConnectorFeature.DIRECT_ACCESS,
        )


def test_list_cloud_connectors_feature_filter_not_enabled_still_excluded(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A 403/404 probe failure still means 'not enabled': excluded, not `"unknown"`."""
    probe_calls: list[str] = []
    _patch_probe_listing(
        monkeypatch,
        [
            _ProbingConnector(
                "source-1",
                probe_calls,
                features=frozenset(),
            ),
            _ProbingConnector(
                "source-2",
                probe_calls,
                features=frozenset({ConnectorFeature.DIRECT_ACCESS}),
            ),
        ],
    )

    results = cloud_mcp.list_connectors(
        None,
        workspace_id=None,
        name_contains=None,
        limit=None,
        feature_filter=ConnectorFeature.DIRECT_ACCESS,
    )

    assert [result.id for result in results] == ["source-2"]
    assert probe_calls == ["source-1", "source-2"]


def test_list_cloud_connectors_feature_filter_limit_counts_unknown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`"unknown"` results count toward `limit`."""
    probe_calls: list[str] = []
    _patch_probe_listing(
        monkeypatch,
        [
            _ProbingConnector(
                "source-1",
                probe_calls,
                error=AirbyteCloudApiError(status_code=502),
            ),
            _ProbingConnector("source-2", probe_calls),
        ],
    )

    results = cloud_mcp.list_connectors(
        None,
        workspace_id=None,
        name_contains=None,
        limit=1,
        feature_filter=ConnectorFeature.DIRECT_ACCESS,
    )

    assert len(results) == 1
    assert results[0].enabled_features == cloud_mcp.FEATURES_UNKNOWN
    assert probe_calls == ["source-1"]


def test_describe_cloud_connector_probe_failure_marks_unknown() -> None:
    """A feature-probe failure marks `enabled_features` `"unknown"` with a warning."""

    class _FailingFeaturesConnector(_DescribedConnector):
        @property
        def enabled_features(self) -> frozenset[ConnectorFeature]:
            raise AirbyteCloudApiError(status_code=504)

        @enabled_features.setter
        def enabled_features(self, value: frozenset[ConnectorFeature]) -> None:
            pass

    result = _describe(_FailingFeaturesConnector())

    assert result.enabled_features == cloud_mcp.FEATURES_UNKNOWN
    assert any("enabled features are unknown" in w for w in result.warnings)


@pytest.mark.parametrize(
    ("status", "body_kind"),
    [
        (403, "detail"),
        (409, "ready"),
        (500, "title"),
        (500, "non-problem"),
        (500, "malformed"),
        (500, "oversized"),
    ],
)
@pytest.mark.parametrize("carrier", ["sdk", "direct", "config"])
@pytest.mark.parametrize("result_path", ["billing", "feature-warning", "description"])
def test_successful_results_redact_caught_cloud_error_credentials(
    monkeypatch: pytest.MonkeyPatch,
    status: int,
    body_kind: str,
    carrier: str,
    result_path: str,
) -> None:
    """Caught errors remain successful results with credentials masked in both encodings."""
    import json

    from airbyte_api.errors import SDKError
    from fastmcp import Client
    from fastmcp_extensions import mcp_server
    from mcp.types import TextContent

    from airbyte._util import api_util
    from airbyte.mcp._error_handling import (
        AgentErrorTextMiddleware,
        cloud_error_trace_message,
    )

    message = (
        "Denied authorization: bearer FAKE_SECRET and bEaReR MIXED_SECRET at "
        "https://fake-user:fake-password@example.com/path?token=fake-query"
    )
    response = requests.Response()
    payload = {
        "message": "PRIVATE_TOP_LEVEL",
        "data": {"message": "PRIVATE_DATA_MESSAGE"},
        "errorId": "PRIVATE_ERROR_ID",
    }
    if body_kind in {"detail", "title", "ready", "oversized"}:
        payload["title" if body_kind == "title" else "detail"] = message
    if body_kind == "ready":
        payload["title"] = "actor-not-ready"
    body = json.dumps(payload)
    if body_kind == "malformed":
        body = "<html>PRIVATE_RAW_BODY</html>"
    elif body_kind == "oversized":
        body += " " * 65536
    selected = (
        message
        if body_kind in {"detail", "title", "ready"}
        else (f"Airbyte Cloud returned HTTP {status}.")
    )
    response.status_code = status
    response._content = body.encode()
    response.request = requests.Request(
        "POST", "https://api.airbyte.com/test"
    ).prepare()
    if carrier == "sdk":
        sdk = SDKError("ignored", status, response.text, response)
        error = api_util._wrap_sdk_error(sdk)
        error.__cause__ = sdk
    elif carrier == "direct":
        error = AirbyteCloudApiError(
            status_code=status, message=selected, context={"response_text": body}
        )
    else:
        monkeypatch.setattr(api_util.requests, "request", lambda **_: response)
        with pytest.raises(AirbyteCloudError) as caught:
            api_util._make_config_api_request(
                api_root="https://api.airbyte.com/api/public/v1",
                path="/test",
                json={},
                client_id=None,
                client_secret=None,
                bearer_token=api_util.SecretString("fake"),
            )
        error = caught.value

    def fail(*_args: object, **_kwargs: object) -> None:
        raise error

    organization = SimpleNamespace(
        organization_id="org-id",
        organization_name="Organization",
        get_billing_status=fail,
    )
    monkeypatch.setattr(
        cloud_mcp,
        "_get_cloud_client",
        lambda _: SimpleNamespace(get_organization=lambda **_: organization),
    )
    monkeypatch.setattr(connector_docs, "build_connection_details", fail)
    connector = _DescribedConnector(
        enabled_features=frozenset({ConnectorFeature.DIRECT_ACCESS})
    )
    connector.workspace = SimpleNamespace(_has_context_layer_api=lambda: True)
    connector._integration_name = error
    connector.inspect_error = error
    connector.config = error
    connector.guidance = error
    connector.replication_docs = error
    server = mcp_server("test", telemetry=False)
    server.add_middleware(AgentErrorTextMiddleware())

    @server.tool
    def caught_error_result() -> dict[str, Any]:
        if result_path == "billing":
            return cloud_mcp.get_organization_billing_status(
                cast(Context, object()), organization_id=None, organization_name=None
            ).model_dump()
        if result_path == "feature-warning":
            return {"warnings": [cloud_mcp._feature_lookup_warning(error)]}
        result = _describe(
            connector,
            with_config=True,
            with_replication_details=True,
            with_direct_access_guidance=True,
            with_data_replication_docs=True,
        )
        assert len(result.warnings) == 6
        return result.model_dump()

    async def call_tool() -> None:
        async with Client(server) as client:
            result = await client.call_tool("caught_error_result")
        assert result.is_error is False
        assert result.structured_content is not None
        for rendered in (
            "\n".join(
                block.text for block in result.content if isinstance(block, TextContent)
            ),
            json.dumps(result.structured_content),
        ):
            assert cloud_mcp.redact_agent_text(selected) in rendered
            for secret in (
                "FAKE_SECRET",
                "MIXED_SECRET",
                "fake-user",
                "fake-password",
                "fake-query",
                "PRIVATE_TOP_LEVEL",
                "PRIVATE_DATA_MESSAGE",
                "PRIVATE_ERROR_ID",
                "PRIVATE_RAW_BODY",
            ):
                assert secret not in rendered
            if status == 403:
                assert api_util.FORBIDDEN_RESOURCE_GUIDANCE in rendered
            elif body_kind == "ready":
                assert api_util.ACTOR_NOT_READY_MCP_GUIDANCE in rendered

    asyncio.run(call_tool())
    assert error.message == selected
    assert cloud_error_trace_message(error) == selected


def _backfill_workspace(monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    """Patch `_get_cloud_workspace` to return a workspace serving a mock connection."""
    connection = MagicMock()
    connection.request_search_index_backfill.return_value = (
        ExternalSearchBackfillRequestResult(streams=[])
    )
    workspace = SimpleNamespace(get_connection=MagicMock(return_value=connection))
    monkeypatch.setattr(
        cloud_mcp, "_get_cloud_workspace", lambda _ctx, _id=None: workspace
    )
    monkeypatch.setattr(
        cloud_mcp, "_resolve_resource_workspace_id", lambda *_args, **_kwargs: None
    )
    return workspace


@pytest.mark.parametrize(
    ("streams", "backfill_start_time", "expected_streams", "expected_start_time"),
    [
        pytest.param(None, None, None, None, id="all_streams_whole_history"),
        pytest.param(
            '["issues", "users"]',
            "2026-01-01T00:00:00Z",
            ["issues", "users"],
            datetime(2026, 1, 1, tzinfo=timezone.utc),
            id="json_streams_and_utc_time",
        ),
        pytest.param(
            ["issues"],
            "2026-01-01T09:00:00+02:00",
            ["issues"],
            datetime(2026, 1, 1, 7, tzinfo=timezone.utc),
            id="offset_time",
        ),
    ],
)
def test_request_cloud_search_index_backfill_forwards_args(
    monkeypatch: pytest.MonkeyPatch,
    streams: list[str] | str | None,
    backfill_start_time: str | None,
    expected_streams: list[str] | None,
    expected_start_time: datetime | None,
) -> None:
    workspace = _backfill_workspace(monkeypatch)

    cloud_mcp.request_search_index_backfill(
        None,
        connection_id="connection-1",
        streams=streams,
        backfill_start_time=backfill_start_time,
        workspace_id=None,
    )

    workspace.get_connection.assert_called_once_with("connection-1")
    connection = workspace.get_connection.return_value
    connection.request_search_index_backfill.assert_called_once()
    kwargs = connection.request_search_index_backfill.call_args.kwargs
    assert kwargs["streams"] == expected_streams
    assert kwargs["backfill_start_time"] == expected_start_time


def test_request_cloud_search_index_backfill_rejects_invalid_start_time(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    workspace = _backfill_workspace(monkeypatch)

    with pytest.raises(AirbyteLibInputError, match="ISO 8601"):
        cloud_mcp.request_search_index_backfill(
            None,
            connection_id="connection-1",
            backfill_start_time="last tuesday",
            workspace_id=None,
        )

    workspace.get_connection.assert_not_called()


def test_request_cloud_search_index_backfill_is_a_write_tool() -> None:
    """Requesting a backfill queues index work, so the tool is a closed-world write."""
    (annotations,) = [
        a for f, a in _REGISTERED_TOOLS if f is cloud_mcp.request_search_index_backfill
    ]
    assert annotations["readOnlyHint"] is False
    assert annotations["destructiveHint"] is True
    assert annotations["idempotentHint"] is False
    assert annotations["openWorldHint"] is False
    policy = _TOOL_POLICIES["request_search_index_backfill"]
    assert policy.external_access is True
    assert policy.pipeline_change is False


def test_create_connector_builder_project_returns_credential_next_steps(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    manifest = {
        "version": "6.0.0",
        "spec": {"connection_specification": {"type": "object", "properties": {}}},
    }
    project_url = "https://cloud.airbyte.com/workspaces/ws/connector-builder/edit/bp"
    test_source_url = "https://cloud.airbyte.com/workspaces/ws/sources/src"
    test_project = SimpleNamespace(
        builder_project_id="bp",
        connector_builder_project_url=project_url,
        publish=MagicMock(return_value=SimpleNamespace(definition_id="definition")),
        _get_or_create_default_test_source=MagicMock(
            return_value=SimpleNamespace(
                connector_id="src",
                connector_url=test_source_url,
            )
        ),
    )
    draft_project = SimpleNamespace(
        builder_project_id="bp-draft",
        connector_builder_project_url="https://cloud.airbyte.com/workspaces/ws/connector-builder/edit/bp-draft",
    )
    workspace = SimpleNamespace(
        create_connector_builder_project=MagicMock(
            side_effect=[test_project, draft_project]
        )
    )
    monkeypatch.setattr(
        connector_builder_mcp, "_get_cloud_workspace", lambda *_args: workspace
    )
    monkeypatch.setattr(
        connector_builder_mcp, "resolve_manifest_yaml", lambda **_kwargs: manifest
    )
    monkeypatch.setattr(
        connector_builder_mcp, "register_guid_created_in_session", MagicMock()
    )
    ctx = cast(Context, object())

    with_test_source = connector_builder_mcp.create_connector_builder_project(
        ctx,
        "My API",
        workspace_id="ws",
        manifest_yaml_text="manifest",
        create_test_source=True,
    )
    without_test_source = connector_builder_mcp.create_connector_builder_project(
        ctx,
        "My API draft",
        workspace_id="ws",
        manifest_yaml_text="manifest",
    )

    assert with_test_source.next_steps == [
        "Ask the user to enter their credentials in the Connector Builder testing "
        f"values: {project_url}",
        "Ask the user to enter the same credentials in the test source, then test and "
        f"save it: {test_source_url}",
    ]
    assert without_test_source.next_steps == []


@pytest.mark.parametrize(
    ("builder_project_id", "definition_id", "test_source_id", "demo_mode"),
    [
        pytest.param("bp", None, None, "0", id="project-id"),
        pytest.param(None, "definition", "src", "0", id="definition-id"),
        pytest.param("bp", None, None, "1", id="local-demo-denied"),
    ],
)
def test_builder_full_sync(
    monkeypatch: pytest.MonkeyPatch,
    builder_project_id: str | None,
    definition_id: str | None,
    test_source_id: str | None,
    demo_mode: str,
) -> None:
    monkeypatch.setenv(MCP_LOCAL_DEMO_MODE_ENV_VAR, demo_mode)
    sync_result = _builder_models.ConnectorBuilderFullSync(
        source_id="src",
        destination_id="dest",
        destination_created=True,
        connection_id="conn",
        connection_created=False,
        job_id=1,
        job_url="https://example.com/job",
    )
    full_sync = MagicMock(return_value=sync_result)
    project = SimpleNamespace(
        builder_project_id="not-created-in-session",
        source_definition_id=None,
        _run_full_sync=full_sync,
    )
    workspace = SimpleNamespace(
        get_connector_builder_project=MagicMock(return_value=project)
    )
    get_workspace = MagicMock(return_value=workspace)
    monkeypatch.setattr(connector_builder_mcp, "_get_cloud_workspace", get_workspace)

    def run() -> _builder_models.ConnectorBuilderFullSync:
        return connector_builder_mcp.run_connector_builder_full_sync(
            cast(Context, object()),
            builder_project_id=builder_project_id,
            definition_id=definition_id,
            test_source_id=test_source_id,
            workspace_id="ws",
        )

    if demo_mode == "1":
        with pytest.raises(AirbyteLocalDemoModeError, match="created in this session"):
            run()
        full_sync.assert_not_called()
    else:
        assert run() == sync_result
        full_sync.assert_called_once_with(
            test_source_id=test_source_id,
            on_resource_created=connector_builder_mcp.register_guid_created_in_session,
        )
    workspace.get_connector_builder_project.assert_called_once_with(
        builder_project_id, definition_id=definition_id
    )


def test_connector_builder_tools_return_read_warnings(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    warnings = ["Read 100 records, a multiple of 10. Check the paginator."]
    read_result = _builder_models.ConnectorBuilderStreamReadResult(
        stream_name="users",
        record_count=0,
        slice_count=0,
        page_count=0,
        test_read_limit_reached=False,
        records=[],
        pages=[],
        logs=[],
        warnings=warnings,
    )
    readiness_report = _builder_models.ConnectorBuilderReadinessReport(
        checks=[],
        next_steps=[],
        streams=[
            _builder_models.ConnectorBuilderStreamReadiness(
                stream_name="users",
                failed=False,
                warnings=warnings,
            )
        ],
    )
    project_info = _builder_models.ConnectorBuilderProjectInfo(
        builder_project_id="builder-project",
        definition_id=None,
        connector_builder_project_url="https://cloud.airbyte.com/workspaces/ws/connector-builder/edit/bp",
        name="Users",
        has_draft=True,
        draft_manifest_dict={"version": "6.0.0"},
        draft_manifest_yaml="version: 6.0.0\n",
        published_manifest_dict=None,
    )
    project = SimpleNamespace(
        builder_project_id="builder-project",
        connector_builder_project_url="https://cloud.airbyte.com/workspaces/ws/connector-builder/edit/bp",
        run_stream_test_read=lambda *_args, **_kwargs: read_result,
        _run_readiness_checks=lambda *_args, **_kwargs: readiness_report,
        _get_info=lambda: project_info,
    )
    workspace = SimpleNamespace(
        get_connector_builder_project=lambda *_args, **_kwargs: project
    )
    monkeypatch.setattr(
        connector_builder_mcp, "_get_cloud_workspace", lambda *_args: workspace
    )
    ctx = cast(Context, object())

    stream_result = connector_builder_mcp.run_connector_builder_stream_test_read(
        ctx,
        "users",
        builder_project_id="builder-project",
        workspace_id="ws",
    )
    readiness_result = connector_builder_mcp.run_connector_builder_readiness_checks(
        ctx,
        ["users"],
        builder_project_id="builder-project",
        workspace_id="ws",
    )

    draft_result = connector_builder_mcp.get_connector_builder_draft_manifest(
        ctx,
        builder_project_id="builder-project",
        workspace_id="ws",
    )

    assert stream_result.warnings == warnings
    assert stream_result.builder_project_id == "builder-project"
    assert readiness_result.streams[0].warnings == warnings
    assert "passed" not in readiness_result.model_dump()
    assert draft_result.draft_manifest == {"version": "6.0.0"}
    assert draft_result.published_manifest is None


def test_redact_stream_diagnostics() -> None:
    leaky = "GET https://api.example.com/data?api_key=s3cret failed: Bearer s3cret"
    data = connector_builder_mcp._redact_stream_diagnostics({
        "pages": [{"url": leaky, "response_body": leaky}],
        "http_errors": [{"url": leaky, "response_body": None}],
        "logs": [{"level": "WARN", "message": leaky}],
        "problem_logs": [{"level": "ERROR", "message": leaky}],
        "error": leaky,
    })
    assert "s3cret" not in str(data)


def test_deploy_noop_destination_to_cloud_uses_destination_name(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify the No-op deploy tool accepts `destination_name` and documents its params."""
    deployed: dict[str, object] = {}

    def fake_deploy_destination(**kwargs: object) -> SimpleNamespace:
        deployed.update(kwargs)
        return SimpleNamespace(
            connector_id="noop-id",
            connector_url="https://cloud.airbyte.com/noop-id",
        )

    workspace = SimpleNamespace(deploy_destination=fake_deploy_destination)
    monkeypatch.setattr(
        cloud_mcp, "_get_cloud_workspace", lambda ctx, workspace_id=None: workspace
    )
    monkeypatch.setattr(cloud_mcp, "get_noop_destination", object)
    monkeypatch.setattr(cloud_mcp, "register_guid_created_in_session", lambda _: None)

    result = cloud_mcp.deploy_noop_destination(
        cast(Context, object()),
        destination_name="my-noop",
        workspace_id=None,
        unique=False,
    )

    assert deployed["name"] == "my-noop"
    assert deployed["unique"] is False
    assert "noop-id" in result

    default_result = cloud_mcp.deploy_noop_destination(
        cast(Context, object()), workspace_id=None
    )
    assert deployed["name"] == "No-op Destination"
    assert deployed["unique"] is True
    assert "noop-id" in default_result


def test_deploy_noop_destination_to_cloud_params_have_descriptions() -> None:
    """Verify every No-op deploy tool parameter exposes a schema description."""
    signature = inspect.signature(cloud_mcp.deploy_noop_destination)
    for param_name in ("destination_name", "workspace_id", "unique"):
        annotation = signature.parameters[param_name].annotation
        field_infos = [
            meta
            for meta in getattr(annotation, "__metadata__", ())
            if hasattr(meta, "description")
        ]
        assert field_infos, param_name
        assert field_infos[0].description, param_name
    assert "name" not in signature.parameters


_WATCH_WORKSPACE_ID = "cee98abd-db05-4abf-97ac-d3c3c18b848d"
_MCP_WATCH_ID = "a9e99a2b-29be-41cb-8b8d-3ec69674385e"
_WATCH_TOOL_CALLS = [
    ("draft_watch", {"name": "Late orders", "threshold_days": 4}),
    ("preview_watch", {"watch_id": _MCP_WATCH_ID, "threshold_days": 4}),
    ("activate_watch", {"watch_id": _MCP_WATCH_ID}),
    ("inspect_watch", {"watch_id": _MCP_WATCH_ID}),
]


@pytest.fixture
def watch_mcp_server(monkeypatch: pytest.MonkeyPatch) -> FastMCP:
    monkeypatch.setenv("AIRBYTE_WATCH_MCP_ENABLED", "1")
    monkeypatch.setenv("AIRBYTE_CLOUD_API_URL", "http://localhost:8000/api/public/v1")
    monkeypatch.setenv("AIRBYTE_CLOUD_CONFIG_API_URL", "http://localhost:8000/api/v1")
    monkeypatch.setenv("AIRBYTE_CLOUD_BEARER_TOKEN", "local-dev-token")
    for name in (
        "AIRBYTE_CLOUD_CLIENT_ID",
        "AIRBYTE_CLOUD_CLIENT_SECRET",
        "AIRBYTE_CLOUD_WORKSPACE_ID",
        "AIRBYTE_CLOUD_ORGANIZATION_ID",
        "AIRBYTE_CLOUD_MCP_SAFE_MODE",
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv(MCP_READONLY_MODE_ENV_VAR, "0")
    monkeypatch.setenv(MCP_ALLOW_PIPELINE_CHANGES_ENV_VAR, "1")
    monkeypatch.setenv(MCP_ALLOW_EXTERNAL_ACCESS_ENV_VAR, "1")
    monkeypatch.setattr(cloud_mcp, "is_hosted_mcp_mode", lambda: False)
    monkeypatch.setattr(Context, "transport", property(lambda _: "stdio"))
    server = mcp_server(
        "watch-tests",
        telemetry=False,
        user_facing_errors=MCP_TOOL_USER_FACING_ERRORS,
        user_facing_error_formatter=format_user_facing_error,
        server_config_args=[
            _tool_utils.WORKSPACE_ID_CONFIG_ARG,
            _tool_utils.ORGANIZATION_ID_CONFIG_ARG,
            _tool_utils.API_URL_CONFIG_ARG,
            _tool_utils.CONFIG_API_URL_CONFIG_ARG,
            _tool_utils.BEARER_TOKEN_CONFIG_ARG,
            _tool_utils.CLIENT_ID_CONFIG_ARG,
            _tool_utils.CLIENT_SECRET_CONFIG_ARG,
            _tool_utils.ALLOW_PIPELINE_CHANGES_CONFIG_ARG,
            _tool_utils.ALLOW_EXTERNAL_ACCESS_CONFIG_ARG,
        ],
    )
    server.add_middleware(PolicyGuardMiddleware())
    monkeypatch.setattr(cloud_mcp, "AIRBYTE_CLOUD_WORKSPACE_ID_IS_SET", False)
    cloud_mcp.register_cloud_tools(server)
    return server


@pytest.mark.parametrize(("tool_name", "arguments"), _WATCH_TOOL_CALLS)
@pytest.mark.parametrize(
    ("workspace_id", "configured_id"),
    [(None, None), (None, "bad"), ("bad", _WATCH_WORKSPACE_ID)],
)
def test_watch_tools_require_workspace_uuid_before_cloud_client(
    watch_mcp_server: FastMCP,
    monkeypatch: pytest.MonkeyPatch,
    tool_name: str,
    arguments: dict[str, Any],
    workspace_id: str | None,
    configured_id: str | None,
) -> None:
    if configured_id is not None:
        monkeypatch.setenv("AIRBYTE_CLOUD_WORKSPACE_ID", configured_id)
    cloud_client = MagicMock()
    monkeypatch.setattr(cloud_mcp, "CloudClient", cloud_client)
    with pytest.raises(ToolError, match="valid workspace_id UUID"):
        asyncio.run(
            _call_cloud_tool(
                watch_mcp_server, tool_name, {**arguments, "workspace_id": workspace_id}
            )
        )
    cloud_client.assert_not_called()


@pytest.mark.parametrize(("tool_name", "arguments"), _WATCH_TOOL_CALLS)
@pytest.mark.parametrize(
    ("flag", "transport", "config_api_url"),
    [
        ("0", "stdio", "http://localhost:8000/api/v1"),
        ("1", "http", "http://localhost:8000/api/v1"),
        ("1", "stdio", "https://example.com/api/v1"),
    ],
)
def test_watch_tools_require_local_opt_in_in_tool_body(  # noqa: PLR0913, PLR0917
    watch_mcp_server: FastMCP,
    monkeypatch: pytest.MonkeyPatch,
    tool_name: str,
    arguments: dict[str, Any],
    flag: str,
    transport: str,
    config_api_url: str,
) -> None:
    monkeypatch.setenv("AIRBYTE_WATCH_MCP_ENABLED", flag)
    monkeypatch.setenv("AIRBYTE_CLOUD_CONFIG_API_URL", config_api_url)
    monkeypatch.setattr(Context, "transport", property(lambda _: transport))
    session = MagicMock()
    monkeypatch.setattr(requests, "Session", session)
    with pytest.raises(ToolError, match="Watch tools require"):
        asyncio.run(
            _call_cloud_tool(
                watch_mcp_server,
                tool_name,
                {**arguments, "workspace_id": _WATCH_WORKSPACE_ID},
            )
        )
    session.assert_not_called()


@pytest.mark.parametrize(
    ("tool_name", "arguments", "verb"),
    [
        (*call, verb)
        for call, verb in zip(
            _WATCH_TOOL_CALLS, ["create", "preview", "activate", "get"], strict=True
        )
    ],
)
@responses.activate
def test_watch_mcp_tools_use_scoped_adapter(
    watch_mcp_server: FastMCP,
    monkeypatch: pytest.MonkeyPatch,
    tool_name: str,
    arguments: dict[str, Any],
    verb: str,
) -> None:
    get_cloud_client = MagicMock(wraps=cloud_mcp._get_cloud_client)
    monkeypatch.setattr(cloud_mcp, "_get_cloud_client", get_cloud_client)
    timestamp = "2026-12-01T10:00:00Z"
    summary = {
        "watchId": _MCP_WATCH_ID,
        "workspaceId": _WATCH_WORKSPACE_ID,
        "name": "Late orders",
        "thresholdDays": 4,
        "status": "DRAFT",
        "silentTrial": True,
        "createdAt": timestamp,
        "triggers": {
            "scheduleEnabled": False,
            "scheduleIntervalSeconds": 30,
            "inboundWebhookEnabled": False,
        },
    }
    body: dict[str, object] = {"workspaceId": _WATCH_WORKSPACE_ID}
    if verb == "create":
        monkeypatch.setenv("AIRBYTE_CLOUD_WORKSPACE_ID", "ignored")
        arguments = {
            **arguments,
            "workspace_id": _WATCH_WORKSPACE_ID,
            "triggers": {"post_sync_connection_id": _MCP_WATCH_ID},
        }
        body.update(
            name="Late orders",
            thresholdDays=4,
            triggers={"postSyncConnectionId": _MCP_WATCH_ID},
        )
        payload = summary
    else:
        monkeypatch.setenv("AIRBYTE_CLOUD_WORKSPACE_ID", _WATCH_WORKSPACE_ID)
        body["watchId"] = _MCP_WATCH_ID
        if verb == "preview":
            body["thresholdDays"] = 4
            payload = {"evaluatedAt": timestamp, "matches": []}
        else:
            payload = {**summary, "events": []}
            if verb == "activate":
                payload["status"] = "ACTIVE"
    request = responses.post(
        f"http://localhost:8000/api/v1/watches/{verb}",
        status=201 if verb == "create" else 200,
        json=payload,
        match=[
            matchers.json_params_matcher(body),
            matchers.header_matcher({"Authorization": "Bearer local-dev-token"}),
        ],
    )

    async def call_tool() -> None:
        async with Client(watch_mcp_server) as client:
            result = await client.call_tool(tool_name, arguments)
        assert result.structured_content is not None
        if verb == "preview":
            assert result.structured_content["matches"] == []
        else:
            assert result.structured_content["watch_id"] == _MCP_WATCH_ID

    asyncio.run(call_tool())
    assert request.call_count == 1
    assert get_cloud_client.call_count == 1
    assert get_cloud_client.call_args.kwargs["workspace_id"] == _WATCH_WORKSPACE_ID


@responses.activate
@pytest.mark.parametrize(
    ("action_arguments", "expected_action"),
    [
        ({"action_type": "WEBHOOK"}, {"actionType": "WEBHOOK"}),
        (
            {
                "action_type": "A2A_AGENT",
                "agent_endpoint_url": "https://agent.example.invalid/a2a",
                "agent_prompt_template": "Summarize the change.",
            },
            {
                "actionType": "A2A_AGENT",
                "agentEndpointUrl": "https://agent.example.invalid/a2a",
                "agentPromptTemplate": "Summarize the change.",
            },
        ),
        (
            {
                "action_type": "SLACK",
                "slack_webhook_url": "https://slack.example.invalid/incoming",
            },
            {
                "actionType": "SLACK",
                "slackWebhookUrl": "https://slack.example.invalid/incoming",
            },
        ),
        (
            {
                "action_type": "OPENAI_AGENT",
                "agent_id": "openai-test-agent",
                "agent_environment_id": "openai-test-environment",
            },
            {
                "actionType": "OPENAI_AGENT",
                "agentId": "openai-test-agent",
                "agentEnvironmentId": "openai-test-environment",
            },
        ),
        (
            {"action_type": "OPENAI_AGENT", "agent_id": "openai-test-agent"},
            {"actionType": "OPENAI_AGENT", "agentId": "openai-test-agent"},
        ),
        (
            {
                "action_type": "ANTHROPIC_AGENT",
                "agent_id": "anthropic-test-agent",
                "agent_environment_id": "anthropic-test-environment",
            },
            {
                "actionType": "ANTHROPIC_AGENT",
                "agentId": "anthropic-test-agent",
                "agentEnvironmentId": "anthropic-test-environment",
            },
        ),
    ],
)
def test_draft_watch_mcp_sends_action_config(
    watch_mcp_server: FastMCP,
    action_arguments: dict[str, str],
    expected_action: dict[str, str],
) -> None:
    body = {
        "workspaceId": _WATCH_WORKSPACE_ID,
        "name": "Late orders",
        "thresholdDays": 4,
        "action": expected_action,
    }
    request = responses.post(
        "http://localhost:8000/api/v1/watches/create",
        status=201,
        json={
            **body,
            "watchId": _MCP_WATCH_ID,
            "status": "DRAFT",
            "silentTrial": True,
            "createdAt": "2026-12-01T10:00:00Z",
            "triggers": {
                "scheduleEnabled": False,
                "scheduleIntervalSeconds": 30,
                "inboundWebhookEnabled": False,
            },
        },
        match=[matchers.json_params_matcher(body)],
    )
    asyncio.run(
        _call_cloud_tool(
            watch_mcp_server,
            "draft_watch",
            {
                **_WATCH_TOOL_CALLS[0][1],
                "workspace_id": _WATCH_WORKSPACE_ID,
                **action_arguments,
            },
        )
    )
    assert request.call_count == 1


@pytest.mark.parametrize(
    ("action_arguments", "required_field"),
    [
        ({"action_type": "OPENAI_AGENT"}, "agent_id"),
        ({"action_type": "OPENAI_AGENT", "agent_id": ""}, "agent_id"),
        ({"action_type": "ANTHROPIC_AGENT", "agent_environment_id": "env"}, "agent_id"),
        (
            {"action_type": "ANTHROPIC_AGENT", "agent_id": "agent"},
            "agent_environment_id",
        ),
        (
            {
                "action_type": "ANTHROPIC_AGENT",
                "agent_id": "agent",
                "agent_environment_id": " ",
            },
            "agent_environment_id",
        ),
    ],
)
def test_draft_watch_mcp_rejects_incomplete_hosted_actions(
    watch_mcp_server: FastMCP,
    monkeypatch: pytest.MonkeyPatch,
    action_arguments: dict[str, str],
    required_field: str,
) -> None:
    get_cloud_client = MagicMock()
    monkeypatch.setattr(cloud_mcp, "_get_cloud_client", get_cloud_client)
    with pytest.raises(ToolError, match=rf"requires a non-blank {required_field}\b"):
        asyncio.run(
            _call_cloud_tool(
                watch_mcp_server,
                "draft_watch",
                {
                    **_WATCH_TOOL_CALLS[0][1],
                    "workspace_id": _WATCH_WORKSPACE_ID,
                    **action_arguments,
                },
            )
        )
    get_cloud_client.assert_not_called()


def test_draft_watch_mcp_rejects_unknown_action_type(
    watch_mcp_server: FastMCP, monkeypatch: pytest.MonkeyPatch
) -> None:
    adapter = MagicMock()
    monkeypatch.setattr(cloud_mcp, "WatchClient", adapter)
    with pytest.raises(ToolError, match="action_type"):
        asyncio.run(
            _call_cloud_tool(
                watch_mcp_server,
                "draft_watch",
                {
                    **_WATCH_TOOL_CALLS[0][1],
                    "workspace_id": _WATCH_WORKSPACE_ID,
                    "action_type": "unknown",
                },
            )
        )
    adapter.assert_not_called()


@responses.activate
def test_watch_upstream_error_is_sanitized_for_the_mcp_client(
    watch_mcp_server: FastMCP,
) -> None:
    responses.post(
        "http://localhost:8000/api/v1/watches/preview",
        status=503,
        json={"message": "private-body"},
        headers={"X-Private": "private-header"},
    )
    with pytest.raises(ToolError, match="The Watch evaluation is unavailable") as error:
        asyncio.run(
            _call_cloud_tool(
                watch_mcp_server,
                "preview_watch",
                {"workspace_id": _WATCH_WORKSPACE_ID, "threshold_days": 4},
            )
        )
    assert "private-" not in str(error.value)


@pytest.mark.parametrize(
    ("tool_name", "arguments", "policy_env_var", "policy_value", "error_message"),
    [
        (
            *_WATCH_TOOL_CALLS[0],
            MCP_READONLY_MODE_ENV_VAR,
            "1",
            "Read-only mode is enabled",
        ),
        (
            *_WATCH_TOOL_CALLS[2],
            MCP_READONLY_MODE_ENV_VAR,
            "1",
            "Read-only mode is enabled",
        ),
        (
            *_WATCH_TOOL_CALLS[0],
            MCP_ALLOW_PIPELINE_CHANGES_ENV_VAR,
            "0",
            "Pipeline-changing tools",
        ),
        (
            *_WATCH_TOOL_CALLS[2],
            MCP_ALLOW_PIPELINE_CHANGES_ENV_VAR,
            "0",
            "Pipeline-changing tools",
        ),
        (
            *_WATCH_TOOL_CALLS[1],
            MCP_ALLOW_EXTERNAL_ACCESS_ENV_VAR,
            "0",
            "External-access tools",
        ),
    ],
)
def test_watch_tool_calls_are_subject_to_mcp_policy(  # noqa: PLR0913, PLR0917
    watch_mcp_server: FastMCP,
    monkeypatch: pytest.MonkeyPatch,
    tool_name: str,
    arguments: dict[str, Any],
    policy_env_var: str,
    policy_value: str,
    error_message: str,
) -> None:
    monkeypatch.setenv(policy_env_var, policy_value)
    adapter = MagicMock()
    monkeypatch.setattr(cloud_mcp, "WatchClient", adapter)
    with pytest.raises(ToolError, match=error_message):
        asyncio.run(
            _call_cloud_tool(
                watch_mcp_server,
                tool_name,
                {**arguments, "workspace_id": _WATCH_WORKSPACE_ID},
            )
        )
    adapter.assert_not_called()
