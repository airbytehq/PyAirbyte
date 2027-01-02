# Copyright (c) 2024 Airbyte, Inc., all rights reserved.
"""Airbyte Cloud MCP operations.

.. include:: ../../docs/mcp-generated/cloud.md
"""

# No public Python API — MCP primitives are registered via decorators and
# documented via the generated Markdown include above. Setting `__all__` to an
# empty list tells pdoc (and other doc tools) not to surface the individual
# tool / helper definitions as a redundant "API Documentation" list.
__all__: list[str] = []

import re
from collections.abc import Callable
from datetime import datetime
from http import HTTPStatus
from typing import TYPE_CHECKING, Annotated, Any, Final, Literal, TypeVar, cast
from uuid import UUID

import requests
from fastmcp import Context, FastMCP
from fastmcp_extensions import TraceArg, get_mcp_config, register_mcp_tools
from pydantic import BaseModel, ConfigDict, Field

from airbyte import Destination, Source, get_destination, get_source
from airbyte._direct_connectors import connector_docs
from airbyte._direct_connectors.models import (
    CloudConnectorConnectionInfo,
    ExternalApiExecuteResult,
    ExternalApiReadOnlyAction,
    ExternalApiWriteAction,
    ExternalSearchBackfillRequestResult,
    ExternalSearchResult,
    ExternalSearchStatusResult,
    ExternalSearchStreamStatus,
    ExternalSearchType,
)
from airbyte._util import api_util
from airbyte.cloud._connection_settings import (
    _set_connection_schedule,
    _validate_update_connection_args,
)
from airbyte.cloud._watch import (
    WatchActionType,
    WatchClient,
    WatchDetail,
    WatchName,
    WatchSnapshot,
    WatchSummary,
    WatchThreshold,
    WatchTriggerSettings,
)
from airbyte.cloud.client import (
    _DEFAULT_WORKSPACE_SETTING_HINT,
    _MAX_WORKSPACES_TO_VALIDATE,
    CloudClient,
)
from airbyte.cloud.connections import CloudConnection
from airbyte.cloud.connector_builder import CloudConnectorBuilderProject
from airbyte.cloud.connectors import (
    CheckResult,
    CloudConnector,
    CloudDestination,
    CloudSource,
    CustomCloudSourceDefinition,
)
from airbyte.cloud.constants import FAILED_STATUSES
from airbyte.cloud.models import (
    CloudDefaultContextInfo,
    CloudDefaultWorkspaceUpdateInfo,
    CloudOrganizationInfo,
    CloudSourceCatalogDiscoverResult,
    ConnectionSchedule,
    ConnectionStatus,
    ConnectorFeature,
    ConnectorType,
    JobTypeEnum,
    OrganizationFeature,
    StreamConfigOverride,
    StreamConfigUpdateResult,
    WorkspacePrivilegeScope,
)
from airbyte.cloud.workspaces import CloudWorkspace
from airbyte.constants import (
    MCP_CONFIG_API_URL,
    MCP_CONFIG_BEARER_TOKEN,
    MCP_CONFIG_CLIENT_ID,
    MCP_CONFIG_CLIENT_SECRET,
    MCP_CONFIG_CONFIG_API_URL,
    MCP_CONFIG_ORGANIZATION_ID,
    MCP_CONFIG_WORKSPACE_ID,
    is_hosted_mcp_mode,
)
from airbyte.destinations.util import get_noop_destination
from airbyte.exceptions import (
    AirbyteCloudApiError,
    AirbyteCloudError,
    AirbyteConnectorNotRegisteredError,
    AirbyteDeferredSetupError,
    AirbyteExternalAccessNotEnabledError,
    AirbyteLibError,
    AirbyteLibInputError,
    AirbyteLocalDemoModeError,
    AirbyteMissingResourceError,
    AirbyteMissingWorkspaceContextError,
    AirbyteUnsafeStreamConfigChangeError,
)
from airbyte.mcp._arg_resolvers import (
    resolve_api_args,
    resolve_connector_config,
    resolve_list_of_dicts,
    resolve_list_of_strings,
    resolve_manifest_yaml,
)
from airbyte.mcp._docs_results import (
    CloudConnectorDocsResult,
    render_connector_docs_result,
)
from airbyte.mcp._error_handling import format_user_facing_error, redact_agent_text
from airbyte.mcp._guards import is_trusted_execution_enabled
from airbyte.mcp._scope import (
    record_default_workspace,
    record_resolved_organization,
    record_resource_workspace,
)
from airbyte.mcp._tool_utils import (
    AIRBYTE_CLOUD_WORKSPACE_ID_IS_SET,
    _insiders_mode,
    _resolve_transport_bearer_token,
    airbyte_readonly_mode_enabled,
    check_guid_created_in_session,
    delete_guard_disabled,
    destructive_tools_allowed,
    external_access_allowed,
    mcp_tool,
    pipeline_changes_allowed,
    register_guid_created_in_session,
)
from airbyte.mcp._trace_attributes import agent_action_attributes
from airbyte.mcp._user_identity import forget_cached_airbyte_user
from airbyte.registry import (
    ApiDocsUrl,  # Needed at runtime for Pydantic field types.
    ConnectorMetadata,
    get_connector_metadata,
    get_connector_metadata_by_definition_id,
)


if TYPE_CHECKING:
    from airbyte.cloud.sync_results import SyncResult


NamespaceProviderArg = Annotated[
    Literal["source", "destination", "custom"] | None,
    Field(
        description=(
            "Destination namespace strategy: source, destination, or custom. "
            "Generally the schema name; dataset in BigQuery, database in MySQL/ClickHouse, "
            "or path prefix in S3. "
            "Independent of table_prefix and the source-side stream_namespace selector. "
            "Omit to use defaults on create or preserve settings on update."
        ),
        default=None,
    ),
]
CustomNamespacePatternArg = Annotated[
    str | None,
    Field(
        description=(
            "Custom destination namespace pattern. Available interpolation variables "
            "include: `${SOURCE_NAMESPACE}` (the namespace the source reports for each "
            "stream, if any). Combine with literal text, e.g. `${SOURCE_NAMESPACE}_raw`, "
            "or use a fixed schema name. Requires explicitly passing "
            "namespace_provider='custom', including on update. "
            "Not a table prefix or source-side stream_namespace selector."
        ),
        default=None,
    ),
    TraceArg.FINGERPRINT,
]
_NAMESPACE_TOOL_HELP = (
    "To set the destination namespace (usually the schema name), use `namespace_provider` "
    "(`source`, `destination`, or `custom`). With `custom`, use `custom_namespace_pattern` "
    "for a pattern supporting interpolation variables including `${SOURCE_NAMESPACE}`. "
    "Omit both to keep defaults on create or existing settings on update."
)

DELETE_NAME_GUARD_TIP_TEXT = (
    'IMPORTANT: This operation requires the resource name to contain "delete-me" or '
    '"deleteme" (case insensitive). Otherwise, the deletion is rejected. Do not rename the '
    "resource yourself to satisfy this requirement unless and until the user explicitly "
    "consents to the rename operation. When asking for consent, show the user the resource's "
    "name and Airbyte URL (as returned by the describe or list tools) so they can confirm the "
    "correct resource is targeted."
)
WORKSPACE_ID_TIP_TEXT = "Optional; defaults to the session's workspace."
RESOURCE_WORKSPACE_ID_TIP_TEXT = (
    "Optional; defaults to the session's configured workspace, else the workspace that owns "
    "the given resource."
)
MANIFEST_YAML_SOURCE_HINT = (
    "Provide the manifest as either `manifest_yaml_text` or `manifest_yaml_file`, not both."
)


TESTING_VALUES_SECRET_HINT = (
    "`testing_values` supports inline secret refs via `secret_reference::ENV_VAR_NAME`."
)


def _manifest_yaml_source_hint() -> str | None:
    """Return a trusted-execution hint for custom connector manifests."""
    return MANIFEST_YAML_SOURCE_HINT if is_trusted_execution_enabled() else None


def _testing_values_secret_hint() -> str | None:
    return TESTING_VALUES_SECRET_HINT if is_trusted_execution_enabled() else None


def _manifest_and_testing_values_hint() -> str | None:
    if not is_trusted_execution_enabled():
        return None
    return f"{MANIFEST_YAML_SOURCE_HINT} {TESTING_VALUES_SECRET_HINT}"


SKILL_DOCS_SECTION_HINT = """\
Skill doc sections for direct API queries and actions are named with the pattern
`actions.<entity_type>.<action>`, matching the `entity_type` and `action` arguments of the
`execute_external_api_query` tool. Call `get_external_access_skill_docs` with the deployed
`connector_id` (or a `docs_skill_id`) and no `section` to get the overview and list of
available sections, then retrieve the relevant section(s) before calling an action. E.g. for
GitHub `entity_type='issues'`, `action='list'`, the `'actions.issues.list'` section will teach
that its expected `api_args` keys are `owner`, `repo`, `states`, etc.\
"""
CONNECTOR_CHECK_FAILURE_FALLBACK = "Connector check failed without a failure message."
DEFER_CREDENTIALS_TIP_TEXT = (
    "Create a draft connector so a person can complete OAuth or enter "
    "secrets in Airbyte Cloud. Pass only non-secret configuration in `config` (no credentials, "
    "secret references or `config_secret_name`). When the connector offers several "
    "authentication methods, include the method's selector field in `config`. The result "
    "includes a settings link for the person to complete any missing fields and test the draft. "
    "After they report a successful test and save, call "
    "`check_connector` with the `connector_id` (optionally `connector_type` and "
    "`workspace_id`)."
)
DEFERRED_SETUP_GUIDANCE = (
    "Share `settings_url` with the user. They must open it, complete authentication and any "
    "missing settings, then test and save. Until then the connector is a draft: you can "
    "describe or delete it, but creating a connection, discovering streams, or running a "
    "sync fails with `409 actor-not-ready`. Don't attempt or retry those until the user "
    "confirms. Then call `check_connector` with `connector_id` (optionally "
    "`connector_type` and `workspace_id`); a successful check makes the connector ready "
    "to use."
)

_DiscoveryResult = TypeVar("_DiscoveryResult")


def _handle_discovery_permission_error(
    error: AirbyteCloudError,
    *,
    make_result: Callable[[str], _DiscoveryResult],
) -> _DiscoveryResult:
    """Return a graceful result for discovery permission errors."""
    status_code = (error.context or {}).get("status_code")
    if status_code not in {HTTPStatus.UNAUTHORIZED, HTTPStatus.FORBIDDEN}:
        raise error
    return make_result(
        "Organization or workspace discovery is unavailable because these credentials "
        "do not have the required permission or access. Provide an organization or "
        "workspace ID, or use credentials with the needed access."
    )


def _get_connector_check_message(
    check_result: CheckResult,
    *,
    status: str,
) -> str | None:
    """Return the check failure message, if applicable."""
    if status in {"pending", "running"} or check_result.success:
        return None
    return (
        check_result.error_message
        or check_result.internal_error
        or CONNECTOR_CHECK_FAILURE_FALLBACK
    )


FEATURE_FILTER_TIP_TEXT = (
    "Optional feature filter; returns matching connectors with `enabled_features` "
    "resolved, plus any whose lookup failed (`enabled_features: unknown`, not a "
    "confirmed match). `direct_access` matches connectors AI agents can use through the Airbyte "
    "Context layer (any external-access feature) and shows each one's full feature list; "
    "`direct_api_query` narrows to sources agents can query; `direct_sql_query` narrows "
    "to destinations agents can query with SQL; `search_indexing` narrows to sources and "
    "destinations with search-indexed data. Omit to list every connector without a "
    "feature check."
)


def _caught_error_text(error: Exception) -> str:
    """Format Cloud failures without diagnostic context; retain other exception wording."""
    return format_user_facing_error(error) if isinstance(error, AirbyteCloudError) else str(error)


def _feature_lookup_warning(error: Exception) -> str:
    """Describe a failed connector feature lookup with Cloud workflow guidance."""
    return redact_agent_text(
        "Connector feature lookup failed; enabled features are unknown: "
        f"{_caught_error_text(error)}"
    )


FEATURES_NOT_CHECKED: Final = "not_checked"
FeaturesNotChecked = Literal["not_checked"]
FEATURES_UNKNOWN: Final = "unknown"
FeaturesUnknown = Literal["unknown"]


CONNECTOR_TYPE_TIP_TEXT = (
    "Optional: `source` or `destination`. When omitted, the connector type is "
    "resolved automatically from the connector ID (one extra API call)."
)
SEARCH_CONNECTOR_TYPE_TIP_TEXT = (
    CONNECTOR_TYPE_TIP_TEXT + " When given, it must match the connector's actual type."
)
_MAX_LISTED_STREAMS = 20
"""The most stream names listed in a stream-filter warning."""


def _get_cloud_connector(
    workspace: CloudWorkspace,
    connector_id: str,
    connector_type: ConnectorType | None,
) -> CloudConnector:
    """Return a typed `CloudConnector`, resolving the type lazily when not provided."""
    if connector_type == ConnectorType.SOURCE:
        return workspace.get_source(source_id=connector_id)
    if connector_type == ConnectorType.DESTINATION:
        return workspace.get_destination(destination_id=connector_id)
    return workspace.get_connector(connector_id=connector_id)


def _get_typed_cloud_connector(
    workspace: CloudWorkspace,
    connector_id: str,
    connector_type: ConnectorType | None,
) -> CloudSource | CloudDestination:
    """Return a `CloudSource` or `CloudDestination`, resolving the type if not provided."""
    connector = _get_cloud_connector(workspace, connector_id, connector_type)
    if connector.connector_type == ConnectorType.SOURCE:
        return connector.as_cloud_source()
    return connector.as_cloud_destination()


_CANONICAL_CONNECTOR_NAME_RE: Final[re.Pattern[str]] = re.compile(
    r"^(source|destination)-[a-z0-9-]+$"
)


def _infer_connector_type_from_name(connector_name: str) -> ConnectorType:
    """Infer the connector type from a canonical connector name like `source-faker`."""
    if connector_name.startswith("source-"):
        return ConnectorType.SOURCE
    if connector_name.startswith("destination-"):
        return ConnectorType.DESTINATION
    raise AirbyteLibInputError(
        message=(
            f"Cannot infer connector type from connector name '{connector_name}'. "
            "Pass `connector_type` explicitly or use a canonical name with a "
            "`source-` or `destination-` prefix."
        ),
        context={"connector_name": connector_name},
    )


def _validate_registry_connector_name(
    connector_name: str,
    expected_type: ConnectorType,
) -> ConnectorMetadata:
    """Validate a registry connector name against the canonical pattern and registry."""
    if not _CANONICAL_CONNECTOR_NAME_RE.fullmatch(connector_name):
        raise AirbyteLibInputError(
            message=(
                f"Invalid connector name '{connector_name}'. "
                "Expected a canonical name matching `^(source|destination)-[a-z0-9-]+$`."
            ),
            guidance=(
                "Pass a registered connector name such as `source-postgres` or "
                "`destination-snowflake`."
            ),
            context={"connector_name": connector_name},
        )
    expected_prefix = f"{expected_type.value}-"
    if not connector_name.startswith(expected_prefix):
        raise AirbyteLibInputError(
            message=f"`{connector_name}` is not a {expected_type} connector.",
            guidance=f"Pass a `{expected_type}-*` connector name.",
            context={"connector_name": connector_name},
        )
    metadata = get_connector_metadata(connector_name)
    if metadata is None:
        raise AirbyteConnectorNotRegisteredError(connector_name=connector_name)
    if metadata.connector_type is not None and metadata.connector_type != expected_type:
        raise AirbyteLibInputError(
            message=f"`{connector_name}` is not a {expected_type} connector.",
            guidance=f"Pass a `{expected_type}-*` connector name.",
            context={"connector_name": connector_name},
        )
    return metadata


class CloudConnectionResult(BaseModel):
    """Information about a deployed connection in Airbyte Cloud."""

    id: str
    """The connection ID."""
    name: str
    """Display name of the connection."""
    url: str
    """Web URL for managing this connection in Airbyte Cloud."""
    source_id: str
    """ID of the source used by this connection."""
    destination_id: str
    """ID of the destination used by this connection."""
    sync_status_fetched: bool = False
    """Whether sync job status was looked up for this connection.
    True when the tool was called with `with_connection_status=True` or
    `failing_connections_only=True`. When False, all job fields below are null regardless
    of the connection's actual sync history."""
    last_job_status: str | None = None
    """Status of the most recent completed sync job (e.g., 'succeeded', 'failed', 'cancelled').
    Null if `sync_status_fetched` is False, or if the connection has no completed jobs."""
    last_job_id: int | None = None
    """Job ID of the most recent completed sync.
    Null if `sync_status_fetched` is False, or if the connection has no completed jobs."""
    last_job_time: str | None = None
    """ISO 8601 start timestamp of the most recent completed sync.
    Null if `sync_status_fetched` is False, or if the connection has no completed jobs."""
    currently_running_job_id: int | None = None
    """Job ID of a currently running sync, if any.
    Null if `sync_status_fetched` is False, or if no sync is currently running."""
    currently_running_job_start_time: str | None = None
    """ISO 8601 timestamp of when the currently running sync started.
    Null if `sync_status_fetched` is False, or if no sync is currently running."""


class CloudConnectionDetails(BaseModel):
    """Detailed information about a deployed connection in Airbyte Cloud."""

    connection_id: str
    """The connection ID."""
    connection_name: str
    """Display name of the connection."""
    connection_url: str
    """Web URL for managing this connection in Airbyte Cloud."""
    source_id: str
    """ID of the source used by this connection."""
    source_name: str
    """Display name of the source."""
    destination_id: str
    """ID of the destination used by this connection."""
    destination_name: str
    """Display name of the destination."""
    selected_streams: list[str]
    """List of stream names selected for syncing."""
    table_prefix: str | None
    """Table prefix applied when syncing to the destination."""
    status: ConnectionStatus | None = None
    """The connection status, such as `active` or `inactive`."""
    schedule: ConnectionSchedule | None = None
    """The connection's sync schedule."""


class CloudOrganizationResult(BaseModel):
    """Information about an organization in Airbyte Cloud."""

    id: str
    """The organization ID."""
    name: str | None = None
    """Display name of the organization, when available."""
    email: str | None = None
    """Email associated with the organization, when available.

    Only returned by `describe_organization`; `list_organizations`
    reports `email_domain` instead.
    """
    email_domain: str | None = None
    """Domain of the organization's contact email (lowercased), when an email is known."""
    enabled_features: list[OrganizationFeature]
    """Features enabled for this organization; see `OrganizationFeature`."""


class CloudOrganizationListResult(BaseModel):
    """Result of discovering organizations in Airbyte Cloud."""

    organizations: list[CloudOrganizationResult]
    """Organizations visible to the authenticated credentials."""

    message: str | None = None
    """Additional guidance when discovery returns no results or is unavailable."""


class CloudWorkspaceResult(BaseModel):
    """Information about a workspace in Airbyte Cloud."""

    workspace_id: str
    """The workspace ID."""
    workspace_name: str
    """Display name of the workspace."""
    workspace_url: str | None = None
    """URL to access the workspace in Airbyte Cloud."""
    organization_id: str | None
    """ID of the organization, if known and available."""
    organization_name: str | None = None
    """Name of the organization (requires ORGANIZATION_READER permission)."""


class CloudOrganizationBillingStatusResult(BaseModel):
    """Billing and account status for an Airbyte organization."""

    organization_id: str
    organization_name: str | None = None
    billing_info_available: bool
    """False when billing info could not be retrieved."""
    payment_status: str | None = None
    subscription_status: str | None = None
    is_account_locked: bool = False
    message: str | None = None


class CloudWorkspaceListResult(BaseModel):
    """Result of discovering workspaces in Airbyte Cloud."""

    workspaces: list[CloudWorkspaceResult]
    """Workspaces visible to the authenticated credentials."""
    default_workspace_id: str | None = None
    """The profile's saved default workspace ID, if included in this list."""
    discovery_hints: list[str] = Field(default_factory=lambda: [_DEFAULT_WORKSPACE_SETTING_HINT])
    """Guidance for setting or changing the profile's default workspace."""

    message: str | None = None
    """Additional guidance when discovery returns no results."""

    available_organizations: list[CloudOrganizationResult] | None = None
    """Organizations to choose from when the credentials match multiple organizations."""


class CloudDefaultContextResult(BaseModel):
    """Explicit authenticated Cloud affinities and discovery guidance."""

    user_id: str | None
    """The Airbyte user ID, if available."""

    user_name: str | None
    """The authenticated user's name, if available."""

    user_email: str | None
    """The authenticated user's email, if available."""

    default_workspace_id: str | None
    """The resolved default workspace ID, if available."""

    default_workspace_name: str | None
    """The resolved default workspace name, if available."""

    default_workspace_verified: bool | None
    """Whether the resolved default workspace was verified as accessible.

    `None` when no default workspace ID was resolved, since there is nothing
    to verify.
    """

    unvalidated_workspace_count: int = 0
    """Number of direct workspace grants not validated due to the validation cap."""

    default_organization_id: str | None
    """The organization containing the resolved default workspace, if available."""

    default_organization_name: str | None
    """The name of the organization containing the resolved default workspace, if available."""

    configured_workspace_id: str | None
    """The explicitly configured workspace ID, if available."""

    configured_organization_id: str | None
    """The configured organization ID, if available."""

    member_organizations: list[CloudOrganizationInfo]
    """Organizations identified by explicit organization membership grants."""

    member_workspaces: list[CloudWorkspaceResult]
    """Summary of workspace memberships without notification settings."""

    member_organizations_truncated: bool
    """True if organization memberships beyond the returned list were omitted."""

    member_workspaces_truncated: bool
    """True if workspace memberships beyond the returned list were omitted."""

    discovery_hints: list[str]
    """Hints for discovering additional organizations or workspaces."""

    message: str
    """Guidance for selecting a workspace or organization context."""


class CloudDefaultWorkspaceUpdateResult(BaseModel):
    """Result of durably updating the authenticated user's default workspace."""

    user_id: str
    """The Airbyte user ID the update applied to."""

    user_email: str | None
    """The authenticated user's email, if available."""

    previous_default_workspace_id: str | None
    """The user's previous default workspace ID, if one was set."""

    default_workspace_id: str
    """The new default workspace ID."""

    default_workspace_name: str | None
    """The new default workspace name, if available."""

    organization_id: str | None
    """The ID of the organization containing the new default workspace, if available."""

    organization_name: str | None
    """The name of the organization containing the new default workspace, if available."""

    membership_basis: Literal["workspace", "organization"]
    """Whether access was established via a direct workspace grant or an organization grant."""

    message: str
    """Summary of the persistent change and where it applies."""


class LogReadResult(BaseModel):
    """Result of reading sync logs with pagination support."""

    job_id: int
    """The job ID the logs belong to."""
    attempt_number: int
    """The attempt number the logs belong to."""
    log_text: str
    """The string containing the log text we are returning."""
    log_text_start_line: int
    """1-based line index of the first line returned."""
    log_text_line_count: int
    """Count of lines we are returning."""
    total_log_lines_available: int
    """Total number of log lines available, shows if any lines were missed due to the limit."""


class SyncJobResult(BaseModel):
    """Information about a sync job."""

    job_id: int
    """The job ID."""
    status: str
    """The job status (e.g., 'succeeded', 'failed', 'running', 'queued', 'pending')."""
    bytes_synced: int
    """Number of bytes synced in this job."""
    records_synced: int
    """Number of records synced in this job."""
    start_time: str
    """ISO 8601 timestamp of when the job started."""
    duration: str | None = None
    """ISO 8601 duration of the job (e.g. `PT1M9S` is 1 minute 9 seconds), or null if Cloud has
    not reported one (e.g. the job is still running)."""
    last_updated_at: str | None = None
    """ISO 8601 timestamp of the job's last update. For a finished job, this is when it ended."""
    job_url: str
    """URL to view the job in Airbyte Cloud."""


class ConnectorCheckResult(BaseModel):
    """Result of a connection check against a deployed Cloud connector."""

    connector_id: str
    """The deployed connector ID."""
    connector_type: Literal["source", "destination"]
    """The connector type: 'source' or 'destination'."""
    status: Literal["pending", "running", "completed", "cancelled"]
    """The current status of the connector check."""
    succeeded: bool
    """Whether the connector check succeeded, meaningful once `status` is `completed`."""
    message: str | None
    """The failure message, meaningful once `status` is `completed`; otherwise None."""
    command_id: str | None = None
    """The asynchronous check command ID."""
    failure_type: str | None = None
    """The failure type returned by the check command."""


class DeferredDeployResult(BaseModel):
    """Result of deploying a connector with `defer_credentials=True`."""

    connector_id: str
    """The deployed connector ID."""
    connector_type: ConnectorType
    """The connector type: 'source' or 'destination'."""
    name: str
    """The connector name in Airbyte Cloud."""
    workspace_id: str
    """The workspace the connector was created in; pass it to `check_connector`."""
    settings_url: str
    """Cloud settings page where a person completes the credentials."""
    guidance: str = DEFERRED_SETUP_GUIDANCE
    """What the agent should do next."""


class SyncJobListResult(BaseModel):
    """Result of listing sync jobs with limit support."""

    jobs: list[SyncJobResult]
    """List of sync jobs."""
    jobs_count: int
    """Number of jobs returned in this response."""
    from_tail: bool
    """Whether jobs are ordered newest-first (True) or oldest-first (False)."""


def _get_cloud_workspace(
    ctx: Context,
    workspace_id: str | None = None,
    organization_id: str | None = None,
) -> CloudWorkspace:
    """Get an authenticated CloudWorkspace.

    Uses the caller's verified token in hosted mode and MCP config credentials
    outside hosted mode.
    """
    client = _get_cloud_client(ctx, organization_id=organization_id)
    resolved_workspace_id = workspace_id or client.resolve_default_workspace_id()
    if not workspace_id:
        record_default_workspace(resolved_workspace_id)
    if not resolved_workspace_id:
        raise AirbyteMissingWorkspaceContextError

    return client.get_workspace(resolved_workspace_id)


def _resolve_resource_workspace_id(
    ctx: Context,
    *,
    connection_id: str | None = None,
    connector_id: str | None = None,
    connector_type: ConnectorType | None = None,
) -> str | None:
    """Return the workspace that owns the resource, or None when the session pins a workspace."""
    if (connection_id is None) == (connector_id is None):
        raise ValueError("Provide exactly one of `connection_id` or `connector_id`.")

    client = _get_cloud_client(ctx)
    if client.default_workspace_id:
        return None

    if connection_id is not None:
        return client.get_connection_workspace_id(connection_id)

    assert connector_id is not None
    connector_type_value = (
        cast(Literal["source", "destination"], connector_type.value)
        if connector_type is not None
        else None
    )
    return client.get_connector_workspace_id(connector_id, connector_type_value)


def _get_cloud_workspace_for_resource(
    ctx: Context,
    workspace_id: str | None,
    *,
    connection_id: str | None = None,
    connector_id: str | None = None,
    connector_type: ConnectorType | None = None,
) -> CloudWorkspace:
    if workspace_id:
        return _get_cloud_workspace(ctx, workspace_id)

    resource_workspace_id = _resolve_resource_workspace_id(
        ctx,
        connection_id=connection_id,
        connector_id=connector_id,
        connector_type=connector_type,
    )
    if resource_workspace_id is not None:
        record_resource_workspace(resource_workspace_id)
        return _get_cloud_workspace(ctx, resource_workspace_id)
    return _get_cloud_workspace(ctx)


def _resolve_cloud_credentials(ctx: Context) -> tuple[str, str | None, str | None]:
    """Return the Cloud bearer token, client ID, and client secret for this call."""
    if is_hosted_mcp_mode():
        bearer_token = _resolve_transport_bearer_token()
        if not bearer_token:
            raise AirbyteLibInputError(
                message="Hosted MCP Cloud calls require a verified access token.",
                guidance="Authenticate with the MCP server and retry.",
            )
        return bearer_token, None, None

    return (
        get_mcp_config(ctx, MCP_CONFIG_BEARER_TOKEN),
        get_mcp_config(ctx, MCP_CONFIG_CLIENT_ID),
        get_mcp_config(ctx, MCP_CONFIG_CLIENT_SECRET),
    )


def _get_cloud_client(
    ctx: Context,
    *,
    organization_id: str | None = None,
    workspace_id: str | None = None,
) -> CloudClient:
    """Get a `CloudClient` using transport-appropriate credentials and MCP config."""
    bearer_token, client_id, client_secret = _resolve_cloud_credentials(ctx)
    api_url = get_mcp_config(ctx, MCP_CONFIG_API_URL)
    config_api_url = get_mcp_config(ctx, MCP_CONFIG_CONFIG_API_URL)
    if workspace_id is None:
        workspace_id = get_mcp_config(ctx, MCP_CONFIG_WORKSPACE_ID)

    return CloudClient(
        client_id=client_id,
        client_secret=client_secret,
        bearer_token=bearer_token,
        public_api_root=api_url,
        config_api_root=config_api_url,
        workspace_id=workspace_id,
        organization_id=organization_id or get_mcp_config(ctx, MCP_CONFIG_ORGANIZATION_ID),
    )


_WatchWorkspaceArg = Annotated[
    str | None,
    Field(description="Workspace UUID; defaults to AIRBYTE_CLOUD_WORKSPACE_ID.", default=None),
    TraceArg.OMIT,
]
_WatchIdArg = Annotated[UUID, Field(description="The Watch UUID.")]


def _get_watch_client(ctx: Context, workspace_id: str | None) -> WatchClient:
    if workspace_id is None:
        workspace_id = get_mcp_config(ctx, MCP_CONFIG_WORKSPACE_ID)
    try:
        resolved_workspace_id = UUID(workspace_id or "")
    except ValueError:
        raise AirbyteLibInputError(
            message="Watch tools require a valid workspace_id UUID.",
            guidance="Supply workspace_id or set AIRBYTE_CLOUD_WORKSPACE_ID to a workspace UUID.",
        ) from None

    return WatchClient(
        transport=ctx.transport,
        workspace_id=resolved_workspace_id,
        cloud_client=_get_cloud_client(ctx, workspace_id=str(resolved_workspace_id)),
    )


@mcp_tool(read_only=False, idempotent=False, pipeline_change=True)
def draft_watch(  # noqa: PLR0913  # Explicit arguments mirror the MCP tool schema.
    ctx: Context,
    name: Annotated[WatchName, Field(description="Name of the Watch.")],
    threshold_days: Annotated[WatchThreshold, Field(description="Delay threshold in days.")],
    *,
    triggers: Annotated[
        WatchTriggerSettings | None,
        Field(description="Optional schedule and post-sync settings.", default=None),
    ],
    workspace_id: _WatchWorkspaceArg,
    action_type: Annotated[
        WatchActionType | None,
        Field(
            description="Delivery action type (defaults to WEBHOOK).",
            default=None,
        ),
    ],
    agent_endpoint_url: Annotated[
        str | None,
        Field(description="Endpoint URL for the A2A agent action.", default=None),
        TraceArg.OMIT,
    ],
    agent_prompt_template: Annotated[
        str | None,
        Field(description="Prompt template for the A2A agent action.", default=None),
        TraceArg.OMIT,
    ],
    slack_webhook_url: Annotated[
        str | None,
        Field(description="Incoming Slack webhook URL for the SLACK action.", default=None),
        TraceArg.OMIT,
    ],
    agent_id: Annotated[
        str | None,
        Field(description="Agent ID for an OPENAI_AGENT or ANTHROPIC_AGENT action.", default=None),
        TraceArg.OMIT,
    ],
    agent_environment_id: Annotated[
        str | None,
        Field(
            description="Agent environment ID; required for ANTHROPIC_AGENT.",
            default=None,
        ),
        TraceArg.OMIT,
    ],
) -> WatchSummary:
    """Create a local draft Watch in silent trial without evaluating it or sending webhooks."""
    if action_type in {"OPENAI_AGENT", "ANTHROPIC_AGENT"} and not (agent_id or "").strip():
        raise AirbyteLibInputError(message=f"{action_type} requires a non-blank agent_id.")
    if action_type == "ANTHROPIC_AGENT" and not (agent_environment_id or "").strip():
        raise AirbyteLibInputError(
            message="ANTHROPIC_AGENT requires a non-blank agent_environment_id.",
        )

    return _get_watch_client(ctx, workspace_id).create(
        name=name,
        threshold_days=threshold_days,
        triggers=triggers,
        action_type=action_type,
        agent_endpoint_url=agent_endpoint_url,
        agent_prompt_template=agent_prompt_template,
        slack_webhook_url=slack_webhook_url,
        agent_id=agent_id,
        agent_environment_id=agent_environment_id,
    )


@mcp_tool(read_only=True, idempotent=False, open_world=False, external_access=True)
def preview_watch(
    ctx: Context,
    *,
    watch_id: Annotated[
        UUID | None,
        Field(description="Preview an existing Watch by UUID.", default=None),
    ],
    threshold_days: Annotated[
        WatchThreshold | None,
        Field(description="Inline threshold or an override for a saved Watch.", default=None),
    ],
    workspace_id: _WatchWorkspaceArg,
) -> WatchSnapshot:
    """Evaluate current matches without saving state, recording events, or sending webhooks."""
    return _get_watch_client(ctx, workspace_id).preview(
        watch_id=watch_id, threshold_days=threshold_days
    )


@mcp_tool(read_only=False, idempotent=True, pipeline_change=True)
def activate_watch(
    ctx: Context,
    watch_id: _WatchIdArg,
    *,
    workspace_id: _WatchWorkspaceArg,
) -> WatchDetail:
    """Activate a local Watch and capture its baseline without sending webhooks."""
    return _get_watch_client(ctx, workspace_id).activate(watch_id=watch_id)


@mcp_tool(read_only=True, idempotent=True)
def inspect_watch(
    ctx: Context,
    watch_id: _WatchIdArg,
    *,
    workspace_id: _WatchWorkspaceArg,
) -> WatchDetail:
    """Read a local Watch's configuration, latest snapshot, and recent events without evaluation."""
    return _get_watch_client(ctx, workspace_id).get(watch_id=watch_id)


@mcp_tool()
def deploy_connector(  # noqa: PLR0913  # Mirrors the API surface.
    ctx: Context,
    name: Annotated[
        str,
        Field(description="The name to use when deploying the connector."),
        TraceArg.FINGERPRINT,
    ],
    connector_name: Annotated[
        str | None,
        Field(
            description=(
                "The canonical name of the connector (e.g., 'source-faker' or "
                "'destination-postgres')."
            ),
            default=None,
        ),
        TraceArg.FINGERPRINT,
    ] = None,
    *,
    connector_type: Annotated[
        ConnectorType | None,
        Field(
            description=(
                "Optional: `source` or `destination`. When omitted, inferred from the "
                "`source-`/`destination-` prefix of `connector_name`. Custom definitions "
                "are sources."
            ),
            default=None,
        ),
    ] = None,
    custom_definition_id: Annotated[
        str | None,
        Field(
            description=(
                "ID of a custom (YAML / Connector Builder) source definition in this "
                "workspace, e.g. from `publish_custom_source_definition` or "
                "`list_custom_source_definitions`. Pass this instead of `connector_name` "
                "to deploy a source from a custom definition."
            ),
            default=None,
        ),
        TraceArg.HASH,
    ] = None,
    workspace_id: Annotated[
        str | None,
        Field(
            description=WORKSPACE_ID_TIP_TEXT,
            default=None,
        ),
        TraceArg.OMIT,
    ],
    config: Annotated[
        dict | str | None,
        Field(
            description="The configuration for the connector.",
            default=None,
        ),
    ],
    config_secret_name: Annotated[
        str | None,
        Field(
            description="The name of the secret containing the configuration.",
            default=None,
        ),
        TraceArg.FINGERPRINT,
    ],
    unique: Annotated[
        bool,
        Field(
            description="Whether to require a unique name.",
            default=True,
        ),
    ],
    defer_credentials: Annotated[
        bool,
        Field(
            description=DEFER_CREDENTIALS_TIP_TEXT,
            default=False,
        ),
        TraceArg.VALUE,
    ] = False,
) -> str:
    """Deploy a source or destination connector to Airbyte Cloud.

    Use `custom_definition_id` to deploy a custom YAML source definition.

    With `defer_credentials=True`, returns a JSON `DeferredDeployResult` whose `settings_url`
    is where a person completes the credentials.
    """
    if (connector_name is None) == (custom_definition_id is None):
        raise AirbyteLibInputError(
            message="Provide exactly one of `connector_name` or `custom_definition_id`.",
            guidance=(
                "Use `connector_name` for a registry connector or "
                "`custom_definition_id` for a custom source."
            ),
        )
    if custom_definition_id is not None and connector_type == ConnectorType.DESTINATION:
        raise AirbyteLibInputError(
            message="Custom source definitions can only be deployed as sources.",
            guidance="Pass `connector_type='source'` or omit `connector_type`.",
        )

    if custom_definition_id is not None:
        resolved_type = ConnectorType.SOURCE
        connector_metadata: ConnectorMetadata | None = None
    else:
        assert connector_name is not None
        resolved_type = connector_type or _infer_connector_type_from_name(connector_name)
        connector_metadata = _validate_registry_connector_name(connector_name, resolved_type)
    if defer_credentials:
        return _deploy_deferred_to_cloud(
            ctx,
            connector_type=resolved_type,
            name=name,
            connector_name=connector_name,
            connector_metadata=connector_metadata,
            custom_definition_id=custom_definition_id,
            workspace_id=workspace_id,
            config=config,
            config_secret_name=config_secret_name,
            unique=unique,
        ).model_dump_json(indent=2)

    if custom_definition_id is not None:
        workspace = _get_cloud_workspace(ctx, workspace_id)
        definition = workspace.get_custom_source_definition(
            custom_definition_id,
            definition_type="yaml",
        )
        config_dict = resolve_connector_config(
            config=config,
            config_secret_name=config_secret_name,
            config_spec_jsonschema=definition.config_spec_jsonschema,
        )
        definition.validate_config(config_dict)
        deployed: CloudConnector = workspace.deploy_source(
            name=name,
            source=config_dict,
            unique=unique,
            definition_id=custom_definition_id,
        )
    else:
        assert connector_name is not None
        connector: Source | Destination = (
            get_source(connector_name, no_executor=True)
            if resolved_type == ConnectorType.SOURCE
            else get_destination(connector_name, no_executor=True)
        )
        config_dict = resolve_connector_config(
            config=config,
            config_secret_name=config_secret_name,
            config_spec_jsonschema=connector.config_spec,
        )
        connector.set_config(config_dict, validate=True)

        workspace: CloudWorkspace = _get_cloud_workspace(ctx, workspace_id)
        deployed = (
            workspace.deploy_source(name=name, source=connector, unique=unique)
            if isinstance(connector, Source)
            else workspace.deploy_destination(name=name, destination=connector, unique=unique)
        )

    register_guid_created_in_session(deployed.connector_id)
    return (
        f"Successfully deployed {resolved_type.value} '{name}' with ID "
        f"'{deployed.connector_id}' and URL: {deployed.connector_url}"
    )


def _deploy_deferred_to_cloud(  # noqa: PLR0913
    ctx: Context,
    *,
    connector_type: ConnectorType,
    name: str,
    connector_name: str | None,
    connector_metadata: ConnectorMetadata | None = None,
    custom_definition_id: str | None,
    workspace_id: str | None,
    config: dict | str | None,
    config_secret_name: str | None,
    unique: bool,
) -> DeferredDeployResult:
    """Create a connector from non-secret configuration; a person completes it in Cloud."""
    if config_secret_name is not None:
        raise AirbyteLibInputError(
            message="`config_secret_name` cannot be used with `defer_credentials=True`.",
            guidance="Pass non-secret configuration in `config`; credentials are entered in Cloud.",
        )
    if custom_definition_id is not None:
        definition_id = custom_definition_id
    else:
        assert connector_name is not None
        metadata = connector_metadata or _validate_registry_connector_name(
            connector_name,
            connector_type,
        )
        if metadata.definition_id is None:
            raise AirbyteConnectorNotRegisteredError(connector_name=connector_name)
        definition_id = metadata.definition_id
    config_dict = resolve_connector_config(config=config)

    workspace: CloudWorkspace = _get_cloud_workspace(ctx, workspace_id)
    deployed: CloudSource | CloudDestination
    try:
        if connector_type == ConnectorType.SOURCE:
            deployed = workspace.deploy_source(
                name=name,
                source=config_dict,
                unique=unique,
                definition_id=definition_id,
                defer_credentials=True,
            )
        else:
            deployed = workspace.deploy_destination(
                name=name,
                destination=config_dict,
                unique=unique,
                definition_id=definition_id,
                defer_credentials=True,
            )
    except AirbyteDeferredSetupError as ex:
        if ex.actor_id is not None:
            register_guid_created_in_session(ex.actor_id)
        raise
    register_guid_created_in_session(deployed.connector_id)
    return DeferredDeployResult(
        connector_id=deployed.connector_id,
        connector_type=connector_type,
        name=name,
        workspace_id=workspace.workspace_id,
        settings_url=deployed.connector_url,
    )


def _get_suggested_streams_for_source(
    source: CloudSource,
) -> list[str]:
    """Resolve the source connector's suggested streams from the connector registry."""
    metadata = get_connector_metadata_by_definition_id(source.definition_id)
    suggested_streams = metadata.suggested_streams if metadata else None
    if not suggested_streams:
        raise AirbyteLibInputError(
            message=(
                f"No `selected_streams` provided and source '{source.connector_id}' has no "
                "suggested streams in the connector registry."
            ),
            guidance=(
                "Pass `selected_streams` explicitly with the stream names to sync. "
                "Custom or deferred-credential connectors may not have suggested "
                "streams."
            ),
        )
    return suggested_streams


@mcp_tool(extra_help_text=_NAMESPACE_TOOL_HELP)
def create_connection(  # noqa: PLR0913
    ctx: Context,
    connection_name: Annotated[
        str,
        Field(description="The name of the connection."),
        TraceArg.FINGERPRINT,
    ],
    source_id: Annotated[
        str,
        Field(description="The ID of the deployed source."),
    ],
    destination_id: Annotated[
        str,
        Field(description="The ID of the deployed destination."),
    ],
    *,
    workspace_id: Annotated[
        str | None,
        Field(
            description=RESOURCE_WORKSPACE_ID_TIP_TEXT,
            default=None,
        ),
        TraceArg.OMIT,
    ],
    selected_streams: Annotated[
        str | list[str] | None,
        Field(
            description=(
                "The selected stream names to sync within the connection. "
                "Must be an explicit stream name or list of streams. "
                "Cannot be empty or '*'. "
                "If not provided, the source connector's suggested streams are used."
            ),
            default=None,
        ),
        TraceArg.FINGERPRINT,
    ],
    table_prefix: Annotated[
        str | None,
        Field(
            description="Optional prefix for destination table names. Two connections to "
            "the same destination cannot write to the same table (namespace + name); set "
            "a prefix such as `<source>_` to keep them separate.",
            default=None,
        ),
        TraceArg.FINGERPRINT,
    ],
    namespace_provider: NamespaceProviderArg = None,
    custom_namespace_pattern: CustomNamespacePatternArg = None,
) -> str:
    """Create a connection between a deployed source and destination on Airbyte Cloud.

    New streams get the best supported mode: `incremental_deduped_history`,
    `incremental_append`, `full_refresh_overwrite_deduped`, `full_refresh_overwrite`,
    then `full_refresh_append`, subject to cursor and primary-key availability.
    If stream properties cannot be loaded, new streams use API defaults instead.

    New connections use a manual schedule by default. Automatic syncs require a later
    schedule update with `update_connection`.

    When `selected_streams` is not provided, the connection selects the source
    connector's suggested streams from the connector registry. If the connector has
    no suggested streams, the call fails with guidance to pass streams explicitly.

    Two connections to the same destination cannot write to the same table (namespace +
    name). Use `table_prefix` (for example `<source>_`) to keep them separate.
    """
    api_util.validate_namespace_settings(namespace_provider, custom_namespace_pattern)
    resolved_streams_list: list[str] = resolve_list_of_strings(selected_streams) or []
    workspace: CloudWorkspace = _get_cloud_workspace_for_resource(
        ctx, workspace_id, connector_id=source_id, connector_type=ConnectorType.SOURCE
    )

    source = workspace.get_source(source_id)
    destination = workspace.get_destination(destination_id)
    for arg_name, connector in (("source_id", source), ("destination_id", destination)):
        try:
            _ = connector.name  # Forces the connector info fetch; objects are lazy.
        except AirbyteMissingResourceError as ex:
            raise AirbyteMissingResourceError(
                message=(
                    f"`{arg_name}` '{connector.connector_id}' was not found in the "
                    "configured workspace, or these credentials can't access it."
                ),
                guidance=api_util.FORBIDDEN_RESOURCE_GUIDANCE,
                resource_type=arg_name.removesuffix("_id"),
                resource_name_or_id=connector.connector_id,
            ) from ex

    used_suggested_streams = False
    if not resolved_streams_list:
        resolved_streams_list = _get_suggested_streams_for_source(source)
        used_suggested_streams = True

    deployed_connection = workspace.deploy_connection(
        connection_name=connection_name,
        source=source_id,
        destination=destination_id,
        selected_streams=resolved_streams_list,
        table_prefix=table_prefix,
        namespace_provider=namespace_provider,
        custom_namespace_pattern=custom_namespace_pattern,
    )

    register_guid_created_in_session(deployed_connection.connection_id)
    result = (
        f"Successfully created connection '{connection_name}' "
        f"with ID '{deployed_connection.connection_id}' and "
        f"URL: {deployed_connection.connection_url}"
    )
    if used_suggested_streams:
        result += (
            f" No streams were specified, so the source's suggested streams "
            f"were selected: {resolved_streams_list}."
        )
    return result


@mcp_tool(
    destructive=True,  # May overwrite destination data (e.g. full refresh | overwrite)
    pipeline_change=False,
)
def run_connection_sync(
    ctx: Context,
    connection_id: Annotated[
        str,
        Field(description="The ID of the Airbyte Cloud connection."),
    ],
    *,
    workspace_id: Annotated[
        str | None,
        Field(
            description=RESOURCE_WORKSPACE_ID_TIP_TEXT,
            default=None,
        ),
        TraceArg.OMIT,
    ] = None,
) -> str:
    """Start a sync job on Airbyte Cloud and return its job ID and connection history URL.

    Returns immediately once the sync job is submitted; poll `get_connection_sync_status`
    with the returned job ID to track progress. A disabled connection returns 409; re-enable
    it with `update_connection` (`enabled=True`) first. If a sync is already running, the
    error includes its job ID: monitor it with `get_connection_sync_status` instead of
    retrying, or call `cancel_connection_sync` first if a restart is really wanted.
    """
    check_guid_created_in_session(connection_id)
    workspace: CloudWorkspace = _get_cloud_workspace_for_resource(
        ctx, workspace_id, connection_id=connection_id
    )
    connection = workspace.get_connection(connection_id=connection_id)
    sync_result = connection.run_sync(wait=False)

    return f"Sync started. Job ID is '{sync_result.job_id}' and job URL is: {sync_result.job_url}"


@mcp_tool(
    title="Deploy no-op destination",  # Spell out 'no-op' in tool title
)
def deploy_noop_destination(
    ctx: Context,
    destination_name: Annotated[
        str,
        Field(description="The name to use when deploying the No-op destination."),
        TraceArg.FINGERPRINT,
    ] = "No-op Destination",
    *,
    workspace_id: Annotated[
        str | None,
        Field(
            description=WORKSPACE_ID_TIP_TEXT,
            default=None,
        ),
        TraceArg.OMIT,
    ],
    unique: Annotated[bool, Field(description="Whether to require a unique name.")] = True,
) -> str:
    """Deploy the No-op destination to Airbyte Cloud for testing purposes."""
    destination = get_noop_destination()
    workspace: CloudWorkspace = _get_cloud_workspace(ctx, workspace_id)
    deployed_destination = workspace.deploy_destination(
        name=destination_name,
        destination=destination,
        unique=unique,
    )
    register_guid_created_in_session(deployed_destination.connector_id)
    return (
        f"Successfully deployed No-op Destination "
        f"with ID '{deployed_destination.connector_id}' and "
        f"URL: {deployed_destination.connector_url}"
    )


@mcp_tool(
    read_only=True,
    idempotent=True,
)
def get_connection_sync_status(
    ctx: Context,
    connection_id: Annotated[
        str,
        Field(
            description="Required ID of the Airbyte Cloud connection that owns the job.",
        ),
    ],
    job_id: Annotated[
        int | None,
        Field(
            description=(
                "Optional job ID; it must belong to `connection_id`. Use "
                "`list_connection_sync_jobs` to find job IDs for this connection."
            ),
            default=None,
        ),
    ],
    *,
    workspace_id: Annotated[
        str | None,
        Field(
            description=RESOURCE_WORKSPACE_ID_TIP_TEXT,
            default=None,
        ),
        TraceArg.OMIT,
    ],
    include_attempts: Annotated[
        bool,
        Field(
            description="Whether to include detailed attempts information.",
            default=False,
        ),
    ],
) -> dict[str, Any]:
    """Get the status of a sync job from Airbyte Cloud.

    `connection_id` is required, and any supplied `job_id` must belong to that connection. Use
    `list_connection_sync_jobs` to find job IDs for the connection.
    """
    workspace: CloudWorkspace = _get_cloud_workspace_for_resource(
        ctx, workspace_id, connection_id=connection_id
    )
    connection = workspace.get_connection(connection_id=connection_id)

    sync_result: SyncResult | None = connection.get_sync_result(job_id=job_id)
    if not sync_result:
        return {"status": None, "job_id": None, "attempts": []}

    result = {
        "status": sync_result.get_job_status(),
        "job_id": sync_result.job_id,
        "bytes_synced": sync_result.bytes_synced,
        "records_synced": sync_result.records_synced,
        "start_time": sync_result.start_time.isoformat(),
        "duration": sync_result.duration,
        "last_updated_at": sync_result.last_updated_at,
        "job_url": sync_result.job_url,
        "attempts": [],
    }

    if include_attempts:
        attempts = sync_result.get_attempts()
        result["attempts"] = [
            {
                "attempt_number": attempt.attempt_number,
                "attempt_id": attempt.attempt_id,
                "status": attempt.status,
                "bytes_synced": attempt.bytes_synced,
                "records_synced": attempt.records_synced,
                "created_at": attempt.created_at.isoformat(),
            }
            for attempt in attempts
        ]

    return result


@mcp_tool(
    read_only=True,
    idempotent=True,
)
def list_connection_sync_jobs(
    ctx: Context,
    connection_id: Annotated[
        str,
        Field(description="The ID of the Airbyte Cloud connection."),
    ],
    *,
    workspace_id: Annotated[
        str | None,
        Field(
            description=RESOURCE_WORKSPACE_ID_TIP_TEXT,
            default=None,
        ),
        TraceArg.OMIT,
    ],
    max_jobs: Annotated[
        int,
        Field(
            description=(
                "Maximum number of jobs to return. "
                "Defaults to 20 if not specified. "
                "Maximum allowed value is 500."
            ),
            default=20,
        ),
    ],
    from_tail: Annotated[
        bool | None,
        Field(
            description=(
                "When True, jobs are ordered newest-first (createdAt DESC). "
                "When False, jobs are ordered oldest-first (createdAt ASC). "
                "Defaults to True."
            ),
            default=None,
        ),
    ],
    job_type: Annotated[
        JobTypeEnum | None,
        Field(
            description=(
                "Filter by job type. Options: 'sync', 'reset', 'refresh', 'clear'. "
                "If not specified, defaults to sync and reset jobs only (API default). "
                "Use 'refresh' to find refresh jobs or 'clear' to find clear jobs."
            ),
            default=None,
        ),
    ],
) -> SyncJobListResult:
    """List sync jobs for a connection with limit support.

    This tool allows you to retrieve a list of sync jobs for a connection,
    with control over ordering and result limit. By default, jobs are returned
    newest-first (`from_tail=True`).
    """
    if from_tail is None:
        from_tail = True

    workspace: CloudWorkspace = _get_cloud_workspace_for_resource(
        ctx, workspace_id, connection_id=connection_id
    )
    connection = workspace.get_connection(connection_id=connection_id)

    # Cap at 500 to avoid overloading agent context
    effective_limit = min(max_jobs, 500) if max_jobs > 0 else 20

    sync_results = connection.get_previous_sync_logs(
        limit=effective_limit,
        from_tail=from_tail,
        job_type=job_type,
    )

    jobs = [
        SyncJobResult(
            job_id=sync_result.job_id,
            status=sync_result.get_job_status().value,
            bytes_synced=sync_result.bytes_synced,
            records_synced=sync_result.records_synced,
            start_time=sync_result.start_time.isoformat(),
            duration=sync_result.duration,
            last_updated_at=sync_result.last_updated_at,
            job_url=sync_result.job_url,
        )
        for sync_result in sync_results
    ]

    return SyncJobListResult(
        jobs=jobs,
        jobs_count=len(jobs),
        from_tail=from_tail,
    )


@mcp_tool(
    destructive=True,
    pipeline_change=False,
)
def cancel_connection_sync(
    ctx: Context,
    connection_id: Annotated[
        str,
        Field(description="The ID of the Airbyte Cloud connection."),
    ],
    job_id: Annotated[
        int | None,
        Field(
            description=(
                "Optional job ID to cancel. If not provided, the connection's most recent "
                "sync job will be cancelled. Other job types require an explicit job ID."
            ),
            default=None,
        ),
    ],
    *,
    workspace_id: Annotated[
        str | None,
        Field(
            description=RESOURCE_WORKSPACE_ID_TIP_TEXT,
            default=None,
        ),
        TraceArg.OMIT,
    ],
) -> SyncJobResult:
    """Cancel a running sync job on an Airbyte Cloud connection."""
    workspace: CloudWorkspace = _get_cloud_workspace_for_resource(
        ctx, workspace_id, connection_id=connection_id
    )
    connection = workspace.get_connection(connection_id=connection_id)
    # Deliberately omit check_guid_created_in_session: cancelling a sync is reversible.
    sync_result = connection.cancel_sync(job_id=job_id)
    return SyncJobResult(
        job_id=sync_result.job_id,
        status=sync_result.get_job_status().value,
        bytes_synced=sync_result.bytes_synced,
        records_synced=sync_result.records_synced,
        start_time=sync_result.start_time.isoformat(),
        job_url=sync_result.job_url,
    )


class CloudConnectorResult(BaseModel):
    """Information about a deployed connector in Airbyte Cloud."""

    id: str
    """The connector ID."""
    connector_type: Literal["source", "destination"]
    """Whether the connector is a source or a destination."""
    name: str
    """The connector's display name."""
    url: str
    """The connector's page in the Airbyte Cloud UI."""
    enabled_features: list[ConnectorFeature] | FeaturesNotChecked | FeaturesUnknown = Field(
        default=FEATURES_NOT_CHECKED,
        description=(
            "Features enabled for this connector. `not_checked`: no feature check was "
            "performed (no `feature_filter`). `unknown`: the feature lookup failed (see "
            "`warnings`); the connector can still be inspected or tried. `[]`: checked "
            "with nothing enabled."
        ),
    )

    warnings: list[str] = Field(default_factory=list)
    """Non-fatal issues encountered while resolving this connector's features."""


@mcp_tool(
    read_only=True,
    idempotent=True,
)
def list_connectors(
    ctx: Context,
    *,
    workspace_id: Annotated[
        str | None,
        Field(
            description=WORKSPACE_ID_TIP_TEXT,
            default=None,
        ),
        TraceArg.OMIT,
    ],
    connector_type: Annotated[
        ConnectorType | None,
        Field(
            description=("Optional: return only sources or only destinations. Omit for both."),
            default=None,
        ),
    ] = None,
    name_contains: Annotated[
        str | None,
        Field(
            description="Optional case-insensitive substring to filter connectors by name",
            default=None,
        ),
        TraceArg.FINGERPRINT,
    ],
    limit: Annotated[
        int | None,
        Field(
            description="Optional maximum number of items to return (default: no limit)",
            default=None,
        ),
        TraceArg.VALUE,
    ],
    feature_filter: Annotated[
        ConnectorFeature | None,
        Field(
            description=FEATURE_FILTER_TIP_TEXT,
            default=None,
        ),
    ] = None,
) -> list[CloudConnectorResult]:
    """List deployed source and destination connectors in the Airbyte Cloud workspace.

    Use `list_connector_definitions` for available connector types in the Airbyte registry.
    Use `list_connections` to find the pipelines between these connectors, and
    `feature_filter` to find connectors with external-access features.
    """
    if limit is not None and limit <= 0:
        raise AirbyteLibInputError(message="`limit` must be greater than 0.")
    workspace: CloudWorkspace = _get_cloud_workspace(ctx, workspace_id)
    connectors = workspace.list_connectors(
        connector_type=connector_type,
        name_contains=name_contains,
        limit=None if feature_filter is not None else limit,
    )
    if feature_filter is None:
        # Note: name and url are guaranteed non-null from list API responses
        return [
            CloudConnectorResult(
                id=connector.connector_id,
                connector_type=connector.connector_type.value,
                name=cast(str, connector.name),
                url=connector.connector_url,
            )
            for connector in connectors
        ]

    results: list[CloudConnectorResult] = []
    probe_failure: str | None = None
    for connector in connectors:
        features: frozenset[ConnectorFeature] | None = None
        if probe_failure is None:
            try:
                features = connector.enabled_features
            except (AirbyteCloudError, requests.RequestException) as error:
                warning = _feature_lookup_warning(error)
                if isinstance(error, requests.RequestException) or (
                    isinstance(error, AirbyteCloudApiError)
                    and error.status_code
                    in {
                        HTTPStatus.BAD_GATEWAY,
                        HTTPStatus.SERVICE_UNAVAILABLE,
                        HTTPStatus.GATEWAY_TIMEOUT,
                    }
                ):
                    probe_failure = warning
                else:
                    results.append(
                        CloudConnectorResult(
                            id=connector.connector_id,
                            connector_type=connector.connector_type.value,
                            name=cast(str, connector.name),
                            url=connector.connector_url,
                            enabled_features=FEATURES_UNKNOWN,
                            warnings=[warning],
                        )
                    )
                    if limit is not None and len(results) >= limit:
                        break
                    continue
        if probe_failure is not None:
            enabled_features: list[ConnectorFeature] | FeaturesUnknown = FEATURES_UNKNOWN
            connector_warnings = [probe_failure]
        elif features is not None and feature_filter in features:
            enabled_features = sorted(features)
            connector_warnings = []
        else:
            continue
        results.append(
            CloudConnectorResult(
                id=connector.connector_id,
                connector_type=connector.connector_type.value,
                name=cast(str, connector.name),
                url=connector.connector_url,
                enabled_features=enabled_features,
                warnings=connector_warnings,
            )
        )
        if limit is not None and len(results) >= limit:
            break
    return results


class CloudConnectorDetailsResult(BaseModel):
    """A description of a deployed Cloud connector.

    As returned by the `describe_connector` MCP tool.
    """

    model_config = ConfigDict(extra="allow")

    connector_id: str
    """The connector ID."""

    connector_type: Literal["source", "destination"]
    """Whether the connector is a source or a destination."""

    connector_name: str
    """The connector's display name."""

    connector_url: str
    """The connector's web URL."""

    connector_definition_id: str
    """The connector definition ID (for example, the ID for `source-postgres`)."""

    integration_name: str | None = None
    """Name of the underlying integration, for example `GitHub` or `Snowflake`."""

    enabled_features: list[ConnectorFeature] | FeaturesUnknown = Field(default_factory=list)
    """Features enabled for this connector; see `ConnectorFeature`. `"unknown"` means
    the feature lookup failed (see `warnings`)."""

    config: dict[str, Any] | None = None
    """The connector configuration, populated only by `with_config`.

    Secret values are redacted by the Cloud API."""

    replication_details: list[CloudConnectorConnectionInfo] | None = None
    """Connections touching this connector, populated only by `with_replication_details`."""

    direct_access_guidance: CloudConnectorDocsResult | None = None
    """Direct-access docs rendered as Markdown, populated only by `with_direct_access_guidance`."""

    data_replication_docs: list[ApiDocsUrl] | None = None
    """Upstream API documentation links, populated only by `with_data_replication_docs`."""

    warnings: list[str] = Field(default_factory=list)
    """Non-fatal issues encountered while describing the connector."""

    errors: list[str] = Field(default_factory=list)
    """Fatal issues encountered while describing optional connector details."""


def _describe_cloud_connector(  # noqa: PLR0912  # Too many branches
    connector: CloudConnector,
    *,
    with_config: bool,
    with_replication_details: bool,
    with_direct_access_guidance: bool,
    with_data_replication_docs: bool,
    allow_external_access: bool = True,
) -> CloudConnectorDetailsResult:
    """Assemble the `describe_connector` MCP tool's result for a deployed connector."""
    connector_type = connector.connector_type
    warnings: list[str] = []
    try:
        integration_name = connector.integration_name
    except AirbyteCloudError as error:
        warnings.append(f"Integration name lookup failed: {_caught_error_text(error)}")
        integration_name = None

    result = CloudConnectorDetailsResult(
        connector_id=connector.connector_id,
        connector_type=connector_type.value,
        connector_name=connector.name or "",
        connector_url=connector.connector_url,
        connector_definition_id=connector.definition_id,
        integration_name=integration_name,
    )

    try:
        result.enabled_features = sorted(connector.enabled_features)
    except (AirbyteCloudError, requests.RequestException) as error:
        result.enabled_features = FEATURES_UNKNOWN
        warnings.append(_feature_lookup_warning(error))

    if (
        allow_external_access
        and result.enabled_features != FEATURES_UNKNOWN
        and ConnectorFeature.DIRECT_ACCESS in result.enabled_features
        and connector.workspace._has_context_layer_api()  # noqa: SLF001
    ):
        try:
            context_layer = connector._context_layer_inspect(  # noqa: SLF001
                warnings=warnings,
                format_error=format_user_facing_error,
            )
        except (AirbyteCloudError, requests.RequestException) as error:
            warnings.append(
                f"Connector direct-access docs lookup failed: {_caught_error_text(error)}"
            )
        else:
            if context_layer is not None:
                warnings.extend(str(warning) for warning in context_layer.warnings)

    if with_config:
        try:
            if connector_type == ConnectorType.SOURCE:
                result.config = connector.as_cloud_source().configuration
            elif connector_type == ConnectorType.DESTINATION:
                result.config = connector.as_cloud_destination().configuration
        except AirbyteCloudError as error:
            warnings.append(f"Connector configuration lookup failed: {_caught_error_text(error)}")

    if with_replication_details:
        try:
            result.replication_details = connector_docs.build_connection_details(connector)
        except AirbyteCloudError as error:
            warnings.append(f"Connection listing failed: {_caught_error_text(error)}")

    if not allow_external_access and (with_direct_access_guidance or with_data_replication_docs):
        warnings.append(
            "Connector docs were not fetched: external access is disabled by the MCP server policy."
        )

    if allow_external_access and with_direct_access_guidance:
        try:
            docs = connector.get_direct_access_guidance()
        except (AirbyteLibError, requests.RequestException) as error:
            warnings.append(f"Direct access docs are unavailable: {_caught_error_text(error)}")
        else:
            result.direct_access_guidance = render_connector_docs_result(docs)

    if allow_external_access and with_data_replication_docs:
        try:
            result.data_replication_docs = connector.get_data_replication_docs()
        except (AirbyteLibError, requests.RequestException) as error:
            warnings.append(f"Data replication docs are unavailable: {_caught_error_text(error)}")

    result.warnings = [redact_agent_text(warning) for warning in warnings]
    return result


@mcp_tool(
    read_only=True,
    idempotent=True,
)
def describe_connector(
    ctx: Context,
    connector_id: Annotated[
        str,
        Field(
            description=(
                "The ID of the deployed connector to describe. Works for both sources "
                "and destinations; the kind is resolved automatically."
            ),
        ),
    ],
    *,
    connector_type: Annotated[
        ConnectorType | None,
        Field(
            description=CONNECTOR_TYPE_TIP_TEXT,
            default=None,
        ),
    ] = None,
    workspace_id: Annotated[
        str | None,
        Field(
            description=RESOURCE_WORKSPACE_ID_TIP_TEXT,
            default=None,
        ),
        TraceArg.OMIT,
    ],
    with_config: Annotated[
        bool,
        Field(
            description=(
                "Include the connector configuration (secrets are redacted by the " "Cloud API)."
            ),
            default=False,
        ),
    ],
    with_replication_details: Annotated[
        bool,
        Field(
            description=(
                "Include connections that read from or write to this connector, "
                "including expected destination database, loading schema or namespace "
                "format, and table prefix. These are advisory loading hints, not inventory."
            ),
            default=False,
        ),
    ],
    with_direct_access_guidance: Annotated[
        bool,
        Field(
            description="Include the connector's direct-access usage docs rendered " "as Markdown.",
            default=False,
        ),
    ],
    with_data_replication_docs: Annotated[
        bool,
        Field(
            description="Include links to the connector's upstream API documentation.",
            default=False,
        ),
    ],
) -> CloudConnectorDetailsResult:
    """Get detailed information about a deployed source or destination connector.

    Always returns identity fields and enabled features. The `with_*` toggles add the
    connector's configuration, its connections, its direct-access docs, and links to
    its upstream API documentation.
    """
    workspace: CloudWorkspace = _get_cloud_workspace_for_resource(
        ctx, workspace_id, connector_id=connector_id, connector_type=connector_type
    )
    return _describe_cloud_connector(
        _get_cloud_connector(workspace, connector_id, connector_type),
        with_config=with_config,
        with_replication_details=with_replication_details,
        with_direct_access_guidance=with_direct_access_guidance,
        with_data_replication_docs=with_data_replication_docs,
        allow_external_access=external_access_allowed(ctx) is not False,
    )


def _direct_access_disabled_result(
    error: AirbyteExternalAccessNotEnabledError,
    connector: CloudConnector,
) -> ExternalApiExecuteResult:
    """Return user-facing direct-access guidance as an MCP result error."""
    label = error.connector_name or f"{connector.connector_type} {connector.connector_id}"
    return ExternalApiExecuteResult(
        status="error",
        errors=[_direct_access_disabled_message(error, label=label)],
    )


def _direct_access_disabled_message(
    error: AirbyteExternalAccessNotEnabledError,
    *,
    label: str,
) -> str:
    """Return the user-facing message for disabled direct access."""
    return (
        f"Show the user this message as-is: Direct access is currently disabled for "
        f"{redact_agent_text(label)}. [Click here]({error.enablement_url}) to enable it."
    )


@mcp_tool(
    title="Execute external API query",  # Use capital 'API' in tool title
    read_only=True,
    idempotent=True,
    open_world=True,
    extra_help_text=SKILL_DOCS_SECTION_HINT,
    external_access=True,
    tracing=lambda args: agent_action_attributes("execute_external_api_query", args),
)
def execute_external_api_query(  # noqa: PLR0913  # Explicit args mirror the connector API.
    ctx: Context,
    *,
    connector_id: Annotated[
        str,
        Field(description="The ID of the deployed connector to query."),
    ],
    entity_type: Annotated[
        str,
        Field(
            description=(
                "The type of entity to query, for example 'issues'. Call "
                "`get_external_access_skill_docs` for supported entity types."
            ),
        ),
        TraceArg.VALUE,
    ],
    action: Annotated[
        ExternalApiReadOnlyAction,
        Field(
            description="The read action to run: `list`, `get`, or `search`.",
            default=ExternalApiReadOnlyAction.LIST,
        ),
    ] = ExternalApiReadOnlyAction.LIST,
    api_args: Annotated[
        dict[str, Any] | str | None,
        Field(
            description=(
                "Connector-specific arguments, as an object or a JSON object string; "
                "see the `actions.<entity_type>.<action>` skill-doc section."
            ),
            default=None,
        ),
        TraceArg.HASH,
    ] = None,
    select_fields: Annotated[
        list[str] | str | None,
        Field(
            description="Fields to keep in the response, as a list or a CSV string.",
            default=None,
        ),
        TraceArg.FINGERPRINT,
    ] = None,
    exclude_fields: Annotated[
        list[str] | str | None,
        Field(
            description="Fields to drop from the response, as a list or a CSV string.",
            default=None,
        ),
        TraceArg.FINGERPRINT,
    ] = None,
    page_size: Annotated[
        int | None,
        Field(
            description="Maximum number of entities to return in this page.",
            default=None,
        ),
        TraceArg.VALUE,
    ] = None,
    cursor: Annotated[
        str | None,
        Field(
            description="Pagination cursor from a previous response.",
            default=None,
        ),
    ] = None,
    skip_truncation: Annotated[
        bool,
        Field(
            description="Skip truncating long field values in the response.",
            default=True,
        ),
    ] = True,
    intent: Annotated[
        str | None,
        Field(
            description=(
                "Optional intent recorded with the request. "
                "Internal metadata, not a user-facing reply. Always write `intent` in English. "
                "Describe the wider task and why you chose this tool in one English sentence, "
                "regardless of the conversation's language. "
                "Continue responding to the user in their preferred language. "
                "Omit argument values, personal information, and secrets."
            ),
            default=None,
        ),
        TraceArg.OMIT,
    ] = None,
    workspace_id: Annotated[
        str | None,
        Field(
            description=RESOURCE_WORKSPACE_ID_TIP_TEXT,
            default=None,
        ),
        TraceArg.OMIT,
    ] = None,
) -> ExternalApiExecuteResult:
    """Read data from an external system through a deployed Cloud connector's direct API.

    Useful, for example, for quick investigations with live data: checking the most
    recent records in the source when synced data looks missing or stale, confirming a
    field is available before relying on it in a pipeline, or answering a one-off
    question without waiting for a sync.

    `describe_connector` with `with_direct_access_guidance=True` also returns the
    connector's action docs.
    """
    connector = _get_cloud_workspace_for_resource(
        ctx, workspace_id, connector_id=connector_id
    ).get_connector(connector_id)
    try:
        return connector.execute_api_query(
            entity_type,
            action,
            resolve_api_args(api_args),
            select_fields=resolve_list_of_strings(select_fields),
            exclude_fields=resolve_list_of_strings(exclude_fields),
            page_size=page_size,
            cursor=cursor,
            skip_truncation=skip_truncation,
            intent=intent,
        )
    except AirbyteExternalAccessNotEnabledError as error:
        if error.enablement_url is None:
            raise
        return _direct_access_disabled_result(error, connector)


# Not yet registered as an MCP tool: write actions are not supported by the backend.
# Restore the `@mcp_tool(open_world=True, external_access=True,
# extra_help_text=...)` decorator and revert the `_` prefix when these are live.
# Tracked in https://linear.app/airbyteio/issue/AGENTIC-2280
def _execute_external_api_action(  # noqa: PLR0913  # Explicit args mirror the connector API.
    ctx: Context,
    *,
    connector_id: Annotated[
        str,
        Field(description="The ID of the deployed connector to act on."),
    ],
    entity_type: Annotated[
        str,
        Field(
            description=(
                "The type of entity to act on, for example 'issues'. Call "
                "`get_external_access_skill_docs` for supported entity types."
            ),
        ),
    ],
    action: Annotated[
        ExternalApiWriteAction,
        Field(description="The write action to run: `create`, `update`, or `delete`."),
    ],
    api_args: Annotated[
        dict[str, Any] | str | None,
        Field(
            description=(
                "Connector-specific arguments, as an object or a JSON object string; "
                "see the `actions.<entity_type>.<action>` skill-doc section."
            ),
            default=None,
        ),
    ] = None,
    select_fields: Annotated[
        list[str] | str | None,
        Field(
            description="Fields to keep in the response, as a list or a CSV string.",
            default=None,
        ),
    ] = None,
    exclude_fields: Annotated[
        list[str] | str | None,
        Field(
            description="Fields to drop from the response, as a list or a CSV string.",
            default=None,
        ),
    ] = None,
    skip_truncation: Annotated[
        bool,
        Field(
            description="Skip truncating long field values in the response.",
            default=True,
        ),
    ] = True,
    intent: Annotated[
        str | None,
        Field(
            description=(
                "Optional intent recorded with the request. "
                "Internal metadata, not a user-facing reply. Always write `intent` in English. "
                "Describe the wider task and why you chose this tool in one English sentence, "
                "regardless of the conversation's language. "
                "Continue responding to the user in their preferred language. "
                "Omit argument values, personal information, and secrets."
            ),
            default=None,
        ),
    ] = None,
    workspace_id: Annotated[
        str | None,
        Field(
            description=RESOURCE_WORKSPACE_ID_TIP_TEXT,
            default=None,
        ),
    ] = None,
) -> ExternalApiExecuteResult:
    """Run a write action through a deployed Cloud connector's direct API.

    Creates, updates, or deletes data in the external system.

    Before calling, read the connector's action docs with `get_external_access_skill_docs`
    (or `describe_connector` with `with_direct_access_guidance=True`) to
    learn the entity types, actions, and required `api_args`; argument names
    differ per connector and are not guessable.
    """
    connector = _get_cloud_workspace_for_resource(
        ctx, workspace_id, connector_id=connector_id
    ).get_connector(connector_id)
    try:
        return connector.execute_api_action(
            entity_type,
            action,
            resolve_api_args(api_args),
            select_fields=resolve_list_of_strings(select_fields),
            exclude_fields=resolve_list_of_strings(exclude_fields),
            skip_truncation=skip_truncation,
            intent=intent,
        )
    except AirbyteExternalAccessNotEnabledError as error:
        if error.enablement_url is None:
            raise
        return _direct_access_disabled_result(error, connector)


@mcp_tool(
    title="Execute external SQL query",  # Use capital 'SQL' in tool title
    read_only=True,
    idempotent=True,
    open_world=True,
    external_access=True,
    tracing=lambda args: agent_action_attributes("execute_external_sql_query", args),
)
def execute_external_sql_query(
    ctx: Context,
    *,
    connector_id: Annotated[
        str,
        Field(description="The ID of the deployed SQL-passthrough destination to query."),
    ],
    sql: Annotated[
        str,
        Field(
            description=(
                "The read-only SQL statement to run: a `SELECT`/`WITH` query or the "
                "`SHOW TABLES`, `SHOW DATABASES`, or `DESCRIBE TABLE <table>` macro."
            )
        ),
    ],
    sql_dialect: Annotated[
        str | None,
        Field(
            description=(
                "The SQL dialect (`snowflake` or `bigquery`). Defaults to the "
                "destination's registered dialect."
            ),
            default=None,
        ),
        TraceArg.VALUE,
    ] = None,
    page_size: Annotated[
        int | None,
        Field(
            description="Maximum number of rows to return in this page.",
            default=None,
        ),
        TraceArg.VALUE,
    ] = None,
    cursor: Annotated[
        str | None,
        Field(
            description="Pagination cursor from a previous response.",
            default=None,
        ),
    ] = None,
    dry_run: Annotated[
        bool,
        Field(
            description=(
                "Validate the SQL and return only the result columns without "
                "executing a scan. Cannot be combined with `cursor`."
            ),
            default=False,
        ),
    ] = False,
    workspace_id: Annotated[
        str | None,
        Field(
            description=RESOURCE_WORKSPACE_ID_TIP_TEXT,
            default=None,
        ),
        TraceArg.OMIT,
    ] = None,
) -> ExternalApiExecuteResult:
    """Run a read-only SQL query against a deployed SQL-passthrough destination.

    Only SQL-passthrough destinations (Snowflake/BigQuery) support this tool.

    Use three-part table names: BigQuery `project.dataset.table` maps to
    database.schema.table, as does Snowflake `database.schema.table`. `SHOW DATABASES`
    identifies the configured project/database, not its datasets/schemas; `SHOW TABLES`
    discovers tables across that context's schemas without changing the default query
    dataset/schema. BigQuery metadata is scoped to the configured query location and
    warehouse metadata permissions still apply.

    For expected loading schemas, call `describe_connector` with
    `with_replication_details=True` or `with_direct_access_guidance=True`. Connection
    namespace overrides and prefixes describe where each sync writes, not where
    unqualified queries resolve. Source-derived namespaces and schema templates may
    vary per stream. These hints are advisory, not exhaustive warehouse inventory or
    an authorization boundary. Confirm table names with discovery and qualify queries
    rather than assuming every connection loads into the destination default schema.

    Useful, for example, for debugging pipelines and inspecting what a sync landed:
    discovering which tables a sync created, sampling rows to see how records are
    shaped and keyed, checking freshness or row counts, or exploring raw tables
    before designing downstream models.

    Run `SHOW TABLES` first to discover tables and `SHOW DATABASES` to see the
    databases the destination is scoped to; `sql_dialect` defaults to the
    destination's registered dialect. Use `DESCRIBE TABLE <table>` to return a
    table's columns without reading rows.

    Accepted statements are a single `SELECT`/`WITH` query plus the `SHOW TABLES`,
    `SHOW DATABASES`, and `DESCRIBE TABLE <table>` macros. The `SHOW` macros take
    no `LIMIT`; add a `LIMIT` to every `SELECT`. On Snowflake prefer unquoted
    identifiers: double-quoting makes them case-sensitive.
    """
    connector = _get_cloud_workspace_for_resource(
        ctx, workspace_id, connector_id=connector_id
    ).get_connector(connector_id)
    try:
        return connector.execute_sql_query(
            sql,
            sql_dialect=sql_dialect,
            page_size=page_size,
            cursor=cursor,
            dry_run=dry_run,
        )
    except AirbyteExternalAccessNotEnabledError as error:
        if error.enablement_url is None:
            raise
        return _direct_access_disabled_result(error, connector)


def _search_disabled_errors(
    error: AirbyteExternalAccessNotEnabledError,
    connector: CloudConnector,
) -> list[str]:
    """Return user-facing search enablement guidance as MCP result errors.

    TODO: Move this translation to the platform, which drops Sonar's specific search error
    details today: https://linear.app/airbyteio/issue/PLAT-1557
    """
    label = error.connector_name or f"{connector.connector_type} {connector.connector_id}"
    if error.organization_enablement_url:
        steps = (
            f"If the Context layer isn't enabled for your organization yet, an organization "
            f"admin can [click here]({error.organization_enablement_url}) to enable it first. "
            f"Then [click here]({error.enablement_url}) to turn on agent access and search "
            f"for {label} specifically."
        )
    else:
        steps = f"[Click here]({error.enablement_url}) to enable it."
    return [
        redact_agent_text(
            f"Show the user this message as-is: Search is currently disabled for {label}. {steps}"
        ),
        "Once search is enabled, the connector's synced data must be indexed before "
        "searches return results. New syncs are indexed as they run; data already in the "
        "destination is indexed only after `request_search_index_backfill`. Call "
        "`get_search_index_status` to check which streams are indexed and whether their "
        "backfill is complete.",
    ]


@mcp_tool(
    read_only=True,
    idempotent=True,
    open_world=True,
    external_access=True,
    tracing=lambda args: agent_action_attributes("execute_external_search_query", args),
)
def execute_external_search_query(  # noqa: PLR0913  # Explicit args mirror the connector API.
    ctx: Context,
    *,
    connector_id: Annotated[
        str,
        Field(description="The ID of the deployed source or destination to search."),
    ],
    connector_type: Annotated[
        ConnectorType | None,
        Field(
            description=SEARCH_CONNECTOR_TYPE_TIP_TEXT,
            default=None,
        ),
    ] = None,
    prompt: Annotated[
        str,
        Field(description="The search text, for example `refund requests from ACME`."),
        TraceArg.FINGERPRINT,
    ],
    search_type: Annotated[
        ExternalSearchType,
        Field(
            description="The search type: `keyword`, `semantic`, or `hybrid`.",
            default=ExternalSearchType.HYBRID,
        ),
    ] = ExternalSearchType.HYBRID,
    limit: Annotated[
        int | None,
        Field(
            description="Maximum number of hits to return, 1 to 100. Defaults to the backend's.",
            default=None,
        ),
        TraceArg.VALUE,
    ] = None,
    streams: Annotated[
        list[dict[str, Any]] | str | None,
        Field(
            description=(
                "Streams to search, as a list of objects or a JSON array string. Each "
                "object takes `stream_name`, `source_id`, and optional `namespace` and "
                "`fields` (the `entity_data` fields to return; an output projection, not "
                "a match filter). `source_id` is required on a destination search; on a "
                "source search it may be omitted, and must match the searched source if "
                "given. Omit `streams` to search every indexed stream."
            ),
            default=None,
        ),
        TraceArg.HASH,
    ] = None,
    lookback_seconds: Annotated[
        int | None,
        Field(
            description="Only match records from the last `lookback_seconds` seconds.",
            default=None,
        ),
    ] = None,
    max_context_chars: Annotated[
        int | None,
        Field(
            description=(
                "Truncate each hit's `context` to this many characters. A truncated keyword "
                "context stays centered on the match. Defaults to 512."
            ),
            default=None,
        ),
    ] = None,
    min_similarity: Annotated[
        float | None,
        Field(
            description="Minimum similarity score for a hit. Semantic and hybrid only.",
            default=None,
        ),
    ] = None,
    max_similarity_diff: Annotated[
        float | None,
        Field(
            description=("Maximum similarity gap from the best hit. Semantic and hybrid only."),
            default=None,
        ),
    ] = None,
    destination_id: Annotated[
        str | None,
        Field(
            description=(
                "Source search only: the destination to search through, required when "
                "the source syncs to more than one enabled destination."
            ),
            default=None,
        ),
    ] = None,
    workspace_id: Annotated[
        str | None,
        Field(
            description=RESOURCE_WORKSPACE_ID_TIP_TEXT,
            default=None,
        ),
        TraceArg.OMIT,
    ] = None,
) -> ExternalSearchResult:
    """Search indexed data for a deployed Cloud source or destination.

    Useful, for example, for finding records by meaning or keyword when the exact
    entity, table, or ID isn't known, such as conversations about a customer or
    tickets that mention an error.

    A source searches its own indexed data; a destination searches every indexed source
    synced to it. On a destination search, every `streams` entry needs the `source_id`
    of the source that stream belongs to. When results are empty, call
    `get_search_index_status` to check which streams are indexed and whether their
    backfill is complete.

    Hits are always snippets: each hit has its `context` (up to 512 characters unless
    `max_context_chars` says otherwise), `stream_name`, `namespace` and `entity_id`,
    with an empty `entity_data`. Pick the hits you need from the snippets, then read
    their full records from the source with `execute_external_api_query` or
    `execute_external_sql_query`. `entity_id` is a search record key (a JSON array of
    the record's typed primary key values), not a source API ID. Use `streams[].fields`
    to return only some `entity_data` fields (an output projection, not a match
    filter). `min_similarity` and `max_similarity_diff` apply only to
    `semantic` and `hybrid` searches. Pass `destination_id` for a source synced to
    several enabled destinations; the IDs are listed by `get_search_index_status`.
    Per-index failures, and hits left out to keep the response within its size
    budget, are reported in `warnings`.

    A keyword-only hit leaves out of `entity_data` any field longer than 4096 characters
    or split across keyword chunks; its `context` holds the matched text, centered on the
    first query term. Read a dropped field's full value with `execute_external_api_query`
    or `execute_external_sql_query`.
    """
    connector = _get_cloud_connector(
        _get_cloud_workspace_for_resource(
            ctx, workspace_id, connector_id=connector_id, connector_type=connector_type
        ),
        connector_id,
        connector_type,
    )
    try:
        return connector.execute_search_query(
            prompt,
            search_type=search_type,
            limit=limit,
            streams=resolve_list_of_dicts(streams, arg_name="streams"),
            lookback_seconds=lookback_seconds,
            max_context_chars=max_context_chars,
            min_similarity=min_similarity,
            max_similarity_diff=max_similarity_diff,
            destination_id=destination_id,
            include_entity_data=False,
        )
    except AirbyteExternalAccessNotEnabledError as error:
        if error.enablement_url is None:
            raise
        return ExternalSearchResult(
            hits=[], metadata=[], errors=_search_disabled_errors(error, connector)
        )


@mcp_tool(
    read_only=True,
    idempotent=True,
    external_access=True,
)
def get_search_index_status(
    ctx: Context,
    *,
    connector_id: Annotated[
        str,
        Field(description="The ID of the deployed source or destination to check."),
    ],
    connector_type: Annotated[
        ConnectorType | None,
        Field(
            description=SEARCH_CONNECTOR_TYPE_TIP_TEXT,
            default=None,
        ),
    ] = None,
    stream_name: Annotated[
        str | None,
        Field(
            description="Optional stream name to report. Omit to report every stream.",
            default=None,
        ),
        TraceArg.FINGERPRINT,
    ] = None,
    namespace: Annotated[
        str | None,
        Field(
            description="Optional stream namespace to report. Omit to report every namespace.",
            default=None,
        ),
        TraceArg.FINGERPRINT,
    ] = None,
    workspace_id: Annotated[
        str | None,
        Field(
            description=RESOURCE_WORKSPACE_ID_TIP_TEXT,
            default=None,
        ),
        TraceArg.OMIT,
    ] = None,
) -> ExternalSearchStatusResult:
    """Report search indexing status for a deployed Cloud source or destination.

    A destination reports every indexed source synced to it. Lists each indexed source
    with its destination and connection IDs, and each stream's backfill progress and
    search indexes. A stream is searchable once it has at least one index.

    Turning search on indexes only data from new syncs; data already in the destination
    is indexed only by a backfill requested with `request_search_index_backfill`. A
    stream's `backfill` is null when none was requested. Otherwise `backfill.status` is
    `starting`, `running`, `finalizing`, `complete`, `failed`, or `cancelled`, with
    `failed_at` or `cancelled_at` set when the run ended that way. A stream whose table is
    empty completes with 0 records.

    `stream_name` and `namespace` filter the report client-side; a filter that matches
    no stream returns a `warnings` entry listing the indexed streams.
    """
    connector = _get_cloud_connector(
        _get_cloud_workspace_for_resource(
            ctx, workspace_id, connector_id=connector_id, connector_type=connector_type
        ),
        connector_id,
        connector_type,
    )
    try:
        status = connector.get_search_status()
    except AirbyteExternalAccessNotEnabledError as error:
        if error.enablement_url is None:
            raise
        return ExternalSearchStatusResult(
            sources=[], errors=_search_disabled_errors(error, connector)
        )
    if stream_name is None and namespace is None:
        return status

    def matches(stream: ExternalSearchStreamStatus) -> bool:
        """Check whether a stream matches both optional filters."""
        return (stream_name is None or stream.name == stream_name) and (
            namespace is None or stream.namespace == namespace
        )

    sources = [
        source.model_copy(update={"streams": [s for s in source.streams if matches(s)]})
        for source in status.sources
        if any(matches(stream) for stream in source.streams)
    ]
    warnings = list(status.warnings)
    if not sources:
        available = sorted(
            {
                f"{stream.namespace}.{stream.name}" if stream.namespace else stream.name
                for source in status.sources
                for stream in source.streams
            }
        )
        shown = ", ".join(available[:_MAX_LISTED_STREAMS]) or "none"
        if len(available) > _MAX_LISTED_STREAMS:
            shown += f" (and {len(available) - _MAX_LISTED_STREAMS} more)"
        filters = ", ".join(
            f"{name}={value!r}"
            for name, value in (("stream_name", stream_name), ("namespace", namespace))
            if value is not None
        )
        warnings.append(f"No indexed stream matches {filters}. Indexed streams: {shown}.")
    return status.model_copy(update={"sources": sources, "warnings": warnings})


@mcp_tool(
    destructive=True,  # Re-running a stream may rewrite existing index entries
    pipeline_change=False,
    external_access=True,
)
def request_search_index_backfill(
    ctx: Context,
    *,
    connection_id: Annotated[
        str,
        Field(description="The ID of the connection whose destination data to index."),
    ],
    streams: Annotated[
        list[str] | str | None,
        Field(
            description=(
                "Distinct names of the connection's streams to backfill, as a list or a "
                "JSON array string. Omit to backfill every stream selected in the connection."
            ),
            default=None,
        ),
        TraceArg.HASH,
    ] = None,
    backfill_start_time: Annotated[
        str | None,
        Field(
            description=(
                "An ISO 8601 timestamp with a timezone, for example "
                "`2026-01-01T00:00:00Z`. Only rows whose cursor field (a top-level "
                "timestamp or date) is at or after it are backfilled; streams without such "
                "a cursor are backfilled in full. Omit to backfill the whole history."
            ),
            default=None,
        ),
        TraceArg.VALUE,
    ] = None,
    workspace_id: Annotated[
        str | None,
        Field(
            description=RESOURCE_WORKSPACE_ID_TIP_TEXT,
            default=None,
        ),
        TraceArg.OMIT,
    ] = None,
) -> ExternalSearchBackfillRequestResult:
    """Request a search backfill that indexes data already in a connection's destination.

    Turning search on for a connection does not backfill: it indexes only data written by
    syncs that run afterwards. Data already in the destination is searchable only after a
    backfill, which reads it from the destination's tables. Only Snowflake (username and
    password, or key pair auth) and BigQuery (service account key) destinations support
    backfill. The connection must have search indexing enabled.

    Each stream gets one run. A stream whose current run is still queued or running keeps
    it and comes back as `running`, so retrying is safe; a finished stream starts a new
    run. Without `streams`, the result has one entry with an empty `stream_name` that
    stands for every stream.

    Track progress with `get_search_index_status` on the connection's source or
    destination: each stream's `backfill.status` moves from `starting` through `running`
    and `finalizing` to `complete`, `failed`, or `cancelled`. A stream whose table exists
    but is empty completes with 0 records. A run fails when, for example, the destination
    is unsupported, its table does not exist, or its credentials cannot read it.
    """
    check_guid_created_in_session(connection_id)
    try:
        start_time = (
            None if backfill_start_time is None else datetime.fromisoformat(backfill_start_time)
        )
    except ValueError:
        raise AirbyteLibInputError(
            message="`backfill_start_time` is not an ISO 8601 timestamp.",
            guidance="Use a timestamp with a timezone, for example `2026-01-01T00:00:00Z`.",
            input_value=backfill_start_time,
        ) from None
    connection = _get_cloud_workspace_for_resource(
        ctx, workspace_id, connection_id=connection_id
    ).get_connection(connection_id)
    return connection.request_search_index_backfill(
        streams=resolve_list_of_strings(streams),
        backfill_start_time=start_time,
    )


@mcp_tool(
    read_only=True,
    idempotent=True,
)
def check_connector(
    ctx: Context,
    connector_id: Annotated[
        str,
        Field(description="The ID of the deployed connector to check."),
    ],
    *,
    connector_type: Annotated[
        ConnectorType | None,
        Field(
            description=CONNECTOR_TYPE_TIP_TEXT,
            default=None,
        ),
    ] = None,
    workspace_id: Annotated[
        str | None,
        Field(
            description=RESOURCE_WORKSPACE_ID_TIP_TEXT,
            default=None,
        ),
        TraceArg.OMIT,
    ],
    wait: Annotated[
        bool,
        Field(
            description="If true (default), block until the check completes. If false, return "
            "immediately; poll again by passing the returned `command_id`.",
            default=True,
        ),
    ] = True,
    wait_timeout: Annotated[
        int,
        Field(
            description="Max seconds to wait for the check to complete when `wait` is true.",
            default=300,
        ),
    ] = 300,
    command_id: Annotated[
        str | None,
        Field(
            description="ID of an in-progress check command to poll, instead of starting a new "
            "check.",
            default=None,
        ),
    ] = None,
) -> ConnectorCheckResult:
    """Check the configuration and credentials of a deployed source or destination."""
    workspace: CloudWorkspace = _get_cloud_workspace_for_resource(
        ctx, workspace_id, connector_id=connector_id, connector_type=connector_type
    )
    connector = _get_cloud_connector(workspace, connector_id, connector_type)
    check_result = connector.check(
        raise_on_error=False,
        wait=wait,
        wait_timeout=wait_timeout,
        command_id=command_id,
    )
    status = check_result.get_status()
    return ConnectorCheckResult(
        connector_id=connector_id,
        connector_type=connector.connector_type,
        status=status,
        succeeded=check_result.success,
        message=_get_connector_check_message(check_result, status=status),
        command_id=check_result.command_id,
        failure_type=check_result.failure_type,
    )


@mcp_tool(
    read_only=True,
    idempotent=True,
)
def describe_connection(
    ctx: Context,
    connection_id: Annotated[
        str,
        Field(description="The ID of the connection to describe."),
    ],
    *,
    workspace_id: Annotated[
        str | None,
        Field(
            description=RESOURCE_WORKSPACE_ID_TIP_TEXT,
            default=None,
        ),
        TraceArg.OMIT,
    ],
) -> CloudConnectionDetails:
    """Get detailed information about a specific deployed connection."""
    workspace: CloudWorkspace = _get_cloud_workspace_for_resource(
        ctx, workspace_id, connection_id=connection_id
    )
    connection = workspace.get_connection(connection_id=connection_id)

    return CloudConnectionDetails(
        connection_id=connection.connection_id,
        connection_name=cast(str, connection.name),
        connection_url=cast(str, connection.connection_url),
        source_id=connection.source_id,
        source_name=cast(str, connection.source.name),
        destination_id=connection.destination_id,
        destination_name=cast(str, connection.destination.name),
        selected_streams=connection.stream_names,
        table_prefix=connection.table_prefix,
        status=connection.status,
        schedule=connection.schedule,
    )


@mcp_tool(
    read_only=True,
    idempotent=True,
)
def get_connection_sync_logs(
    ctx: Context,
    connection_id: Annotated[
        str,
        Field(description="The ID of the Airbyte Cloud connection."),
    ],
    job_id: Annotated[
        int | None,
        Field(description="Optional job ID. If not provided, the latest job will be used."),
    ] = None,
    attempt_number: Annotated[
        int | None,
        Field(
            description="Optional attempt number. If not provided, the latest attempt will be used."
        ),
    ] = None,
    *,
    workspace_id: Annotated[
        str | None,
        Field(
            description=RESOURCE_WORKSPACE_ID_TIP_TEXT,
            default=None,
        ),
        TraceArg.OMIT,
    ],
    max_lines: Annotated[
        int,
        Field(
            description=(
                "Maximum number of lines to return. "
                "Defaults to 4000 if not specified. "
                "If '0' is provided, no limit is applied."
            ),
            default=4000,
        ),
    ],
    from_tail: Annotated[
        bool | None,
        Field(
            description=(
                "Pull from the end of the log text if total lines is greater than 'max_lines'. "
                "Defaults to True if `line_offset` is not specified. "
                "Cannot combine `from_tail=True` with `line_offset`."
            ),
            default=None,
        ),
    ],
    line_offset: Annotated[
        int | None,
        Field(
            description=(
                "Number of lines to skip from the beginning of the logs. "
                "Cannot be combined with `from_tail=True`."
            ),
            default=None,
        ),
    ],
) -> LogReadResult:
    """Get the logs from a sync job attempt on Airbyte Cloud."""
    # Validate that line_offset and from_tail are not both set
    if line_offset is not None and from_tail:
        raise AirbyteLibInputError(
            message="Cannot specify both 'line_offset' and 'from_tail' parameters.",
            context={"line_offset": line_offset, "from_tail": from_tail},
        )

    if from_tail is None and line_offset is None:
        from_tail = True
    workspace: CloudWorkspace = _get_cloud_workspace_for_resource(
        ctx, workspace_id, connection_id=connection_id
    )
    connection = workspace.get_connection(connection_id=connection_id)

    sync_result: SyncResult | None = connection.get_sync_result(job_id=job_id)

    if not sync_result:
        if job_id is None:
            raise AirbyteMissingResourceError(
                resource_type="sync job",
                resource_name_or_id=connection_id,
                message=f"Connection '{connection_id}' has no sync jobs yet.",
                guidance="Run a sync first with `run_connection_sync`, then request its logs.",
            )
        raise AirbyteMissingResourceError(
            resource_type="sync job",
            resource_name_or_id=connection_id,
        )

    attempts = sync_result.get_attempts()

    if not attempts:
        raise AirbyteMissingResourceError(
            resource_type="sync attempt",
            resource_name_or_id=str(sync_result.job_id),
        )

    if attempt_number is not None:
        target_attempt = None
        for attempt in attempts:
            if attempt.attempt_number == attempt_number:
                target_attempt = attempt
                break

        if target_attempt is None:
            raise AirbyteMissingResourceError(
                resource_type="sync attempt",
                resource_name_or_id=f"job {sync_result.job_id}, attempt {attempt_number}",
            )
    else:
        target_attempt = max(attempts, key=lambda a: a.attempt_number)

    logs = target_attempt.get_full_log_text()

    if not logs:
        # Return empty result with zero lines
        return LogReadResult(
            log_text=(
                f"[No logs available for job '{sync_result.job_id}', "
                f"attempt {target_attempt.attempt_number}.]"
            ),
            log_text_start_line=1,
            log_text_line_count=0,
            total_log_lines_available=0,
            job_id=sync_result.job_id,
            attempt_number=target_attempt.attempt_number,
        )

    # Apply line limiting
    log_lines = logs.splitlines()
    total_lines = len(log_lines)

    # Determine effective max_lines (0 means no limit)
    effective_max = total_lines if max_lines == 0 else max_lines

    # Calculate start_index and slice based on from_tail or line_offset
    if from_tail:
        start_index = max(0, total_lines - effective_max)
        selected_lines = log_lines[start_index:][:effective_max]
    else:
        start_index = line_offset or 0
        selected_lines = log_lines[start_index : start_index + effective_max]

    return LogReadResult(
        log_text="\n".join(selected_lines),
        log_text_start_line=start_index + 1,  # Convert to 1-based index
        log_text_line_count=len(selected_lines),
        total_log_lines_available=total_lines,
        job_id=sync_result.job_id,
        attempt_number=target_attempt.attempt_number,
    )


@mcp_tool(
    read_only=True,
    idempotent=True,
)
def list_connections(
    ctx: Context,
    *,
    workspace_id: Annotated[
        str | None,
        Field(
            description=WORKSPACE_ID_TIP_TEXT,
            default=None,
        ),
        TraceArg.OMIT,
    ],
    name_contains: Annotated[
        str | None,
        Field(
            description="Optional case-insensitive substring to filter connections by name",
            default=None,
        ),
        TraceArg.FINGERPRINT,
    ],
    limit: Annotated[
        int | None,
        Field(
            description="Optional maximum number of items to return (default: no limit)",
            default=None,
        ),
        TraceArg.VALUE,
    ],
    with_connection_status: Annotated[
        bool | None,
        Field(
            description=(
                "If True, look up each connection's most recent sync job and populate the "
                "`last_job_*` and `currently_running_job_*` fields. Defaults to False, in which "
                "case those fields are always null (`sync_status_fetched=False`) even if the "
                "connection has run jobs. Requires one extra API call per connection."
            ),
            default=False,
        ),
    ],
    failing_connections_only: Annotated[
        bool | None,
        Field(
            description="If True, only return connections with failed/cancelled last sync",
            default=False,
        ),
    ],
) -> list[CloudConnectionResult]:
    """List all deployed connections in the Airbyte Cloud workspace.

    Each connection links a source to a destination; use `list_connectors` to list those
    deployed resources.

    When `with_connection_status` is True, each connection result will include
    information about the most recent sync job status, skipping over any
    currently in-progress syncs to find the last completed job. When it is
    False (the default), the `last_job_*` fields are always null and
    `sync_status_fetched` is False; a null `last_job_status` does NOT mean the
    connection has never run. Use `get_connection_sync_status` or
    `list_connection_sync_jobs` for a single connection's job history.

    When failing_connections_only is True, only connections where the most
    recent completed sync job failed or was cancelled will be returned.
    This implicitly enables with_connection_status.
    """
    workspace: CloudWorkspace = _get_cloud_workspace(ctx, workspace_id)
    connections = workspace.list_connections(
        limit=None if name_contains or failing_connections_only else limit
    )

    # Filter by name if requested
    if name_contains:
        needle = name_contains.lower()
        connections = [c for c in connections if c.name is not None and needle in c.name.lower()]

    # If failing_connections_only is True, implicitly enable with_connection_status
    if failing_connections_only:
        with_connection_status = True

    results: list[CloudConnectionResult] = []

    for connection in connections:
        last_job_status: str | None = None
        last_job_id: int | None = None
        last_job_time: str | None = None
        currently_running_job_id: int | None = None
        currently_running_job_start_time: str | None = None

        if with_connection_status:
            sync_logs = connection.get_previous_sync_logs(limit=5)
            last_completed_job_status = None  # Keep enum for comparison

            for sync_result in sync_logs:
                job_status = sync_result.get_job_status()

                if not sync_result.is_job_complete():
                    currently_running_job_id = sync_result.job_id
                    currently_running_job_start_time = sync_result.start_time.isoformat()
                    continue

                last_completed_job_status = job_status
                last_job_status = job_status.value
                last_job_id = sync_result.job_id
                last_job_time = sync_result.start_time.isoformat()
                break

            if failing_connections_only and (
                last_completed_job_status is None
                or last_completed_job_status not in FAILED_STATUSES
            ):
                continue

        results.append(
            CloudConnectionResult(
                id=connection.connection_id,
                name=cast(str, connection.name),
                url=cast(str, connection.connection_url),
                source_id=connection.source_id,
                destination_id=connection.destination_id,
                sync_status_fetched=bool(with_connection_status),
                last_job_status=last_job_status,
                last_job_id=last_job_id,
                last_job_time=last_job_time,
                currently_running_job_id=currently_running_job_id,
                currently_running_job_start_time=currently_running_job_start_time,
            )
        )

        if limit is not None and len(results) >= limit:
            break

    return results


@mcp_tool(
    read_only=True,
    idempotent=True,
)
def list_workspaces(
    ctx: Context,
    *,
    organization_id: Annotated[
        str | None,
        Field(
            description="Optional organization ID to list workspaces within.",
            default=None,
        ),
    ],
    organization_name: Annotated[
        str | None,
        Field(
            description=("Optional organization name (exact match) to list workspaces within."),
            default=None,
        ),
        TraceArg.FINGERPRINT,
    ],
    name_contains: Annotated[
        str | None,
        Field(
            description="Optional substring to filter workspaces by name (server-side filtering)",
            default=None,
        ),
        TraceArg.FINGERPRINT,
    ],
    limit: Annotated[
        int | None,
        Field(
            description="Optional maximum number of items to return (default: no limit)",
            default=None,
        ),
        TraceArg.VALUE,
    ],
    privilege_scope: Annotated[
        WorkspacePrivilegeScope,
        Field(
            description=(
                "How broadly to search: direct memberships by default, organization "
                "memberships, instance-wide admin access, or any available scope."
            ),
            default=WorkspacePrivilegeScope.MEMBER_OF,
        ),
    ],
) -> CloudWorkspaceListResult:
    """List all workspaces visible to the authenticated credentials.

    The default returns direct workspace memberships. Use `organization_id` or a broader
    `privilege_scope` to discover more workspaces.
    """
    client = _get_cloud_client(ctx)

    try:
        workspaces = client.list_workspaces(
            organization_id=organization_id,
            organization_name=organization_name,
            name_contains=name_contains,
            limit=limit,
            privilege_scope=privilege_scope,
        )
    except AirbyteCloudError as error:
        return _handle_discovery_permission_error(
            error,
            make_result=lambda message: CloudWorkspaceListResult(
                workspaces=[],
                message=message,
            ),
        )

    web_url_root = api_util.get_web_url_root(client.public_api_root)
    results = [
        CloudWorkspaceResult(
            workspace_id=ws.workspace_id,
            workspace_name=ws.name,
            workspace_url=f"{web_url_root}/workspaces/{ws.workspace_id}",
            organization_id=ws.organization_id,
        )
        for ws in workspaces
    ]
    for result in results:
        record_resolved_organization(result.organization_id, workspace_id=result.workspace_id)
    organization_ids = {
        result.organization_id for result in results if result.organization_id is not None
    }
    message = (
        "No workspaces were returned for these credentials. By default only direct "
        "workspace memberships are listed; pass `organization_id` or a broader "
        "`privilege_scope` to discover organization-wide workspaces, or call "
        "`get_default_workspace_context` to inspect your memberships."
        if not results
        else None
    )
    if len(organization_ids) == 1:
        resolved_organization_id = next(iter(organization_ids))
        if organization_name is not None:
            record_resolved_organization(resolved_organization_id)
        try:
            organization = client.get_organization(organization_id=resolved_organization_id)
        except AirbyteCloudError:
            pass
        else:
            for result in results:
                if result.organization_id == resolved_organization_id:
                    result.organization_name = organization.organization_name
            if organization_id is None and organization_name is None:
                resolved_organization = (
                    f"{organization.organization_name} ({resolved_organization_id})"
                    if organization.organization_name is not None
                    else resolved_organization_id
                )
                message = f"Resolved organization {resolved_organization} for these credentials."
    default_workspace_id = client.get_user_default_workspace_id() if results else None
    if not any(result.workspace_id == default_workspace_id for result in results):
        default_workspace_id = None
    return CloudWorkspaceListResult(
        workspaces=results,
        default_workspace_id=default_workspace_id,
        message=message,
    )


@mcp_tool(
    read_only=True,
    idempotent=True,
)
def get_default_workspace_context(ctx: Context) -> CloudDefaultContextResult:
    """Return the authenticated user's default Cloud context.

    This is the one-call orientation entry point: it resolves the default
    workspace and its parent organization in a single call, along with the
    user's explicit workspace and organization memberships.
    """
    context: CloudDefaultContextInfo = _get_cloud_client(ctx).get_default_context_for_user()
    if context.default_workspace_verified and context.default_workspace_id is not None:
        record_resolved_organization(
            context.default_organization_id, workspace_id=context.default_workspace_id
        )
    for workspace in context.member_workspaces:
        record_resolved_organization(workspace.organization_id, workspace_id=workspace.workspace_id)
    truncated_memberships: list[str] = []
    if context.member_organizations_truncated:
        truncated_memberships.append(
            f"{len(context.member_organizations)} organization memberships"
        )
    if context.member_workspaces_truncated:
        truncated_memberships.append(f"{len(context.member_workspaces)} workspace memberships")
    resolved_default_workspace = None
    if context.default_workspace_id is not None:
        if not context.default_workspace_verified:
            resolved_default_workspace = (
                f"Default workspace ID {context.default_workspace_id} could not be verified "
                "(it may have been deleted or is not accessible with these credentials)"
            )
        else:
            workspace_detail = context.default_workspace_id
            if context.default_workspace_name is not None:
                workspace_detail = (
                    f"{context.default_workspace_name} ({context.default_workspace_id})"
                )
            resolved_default_workspace = f"Resolved default workspace {workspace_detail}"
        if context.default_workspace_verified and context.default_organization_id is not None:
            organization_detail = context.default_organization_id
            if context.default_organization_name is not None:
                organization_detail = (
                    f"{context.default_organization_name} " f"({context.default_organization_id})"
                )
            resolved_default_workspace += f" in organization {organization_detail}"
        resolved_default_workspace += ". "
    message = (
        "These lists are membership-based, not access-based: they show explicit "
        "organization and workspace memberships only. Use default_workspace_id, "
        "pass workspace_id from member_workspaces, or pick an organization from "
        "member_organizations."
    )
    if truncated_memberships:
        message += (
            f" Only the first {' and '.join(truncated_memberships)} are shown; use "
            "list_organizations or list_workspaces to see the rest."
        )
    if context.unvalidated_workspace_count > 0:
        message += (
            f" {context.unvalidated_workspace_count} additional direct workspace grant(s) were "
            f"not validated because this call checks at most {_MAX_WORKSPACES_TO_VALIDATE}; use "
            "list_workspaces to see them."
        )
    if resolved_default_workspace is not None:
        message = resolved_default_workspace + message
    return CloudDefaultContextResult(
        user_id=context.user_id,
        user_name=context.user_name,
        user_email=context.user_email,
        default_workspace_id=context.default_workspace_id,
        default_workspace_name=context.default_workspace_name,
        default_workspace_verified=context.default_workspace_verified,
        unvalidated_workspace_count=context.unvalidated_workspace_count,
        default_organization_id=context.default_organization_id,
        default_organization_name=context.default_organization_name,
        configured_workspace_id=context.configured_workspace_id,
        configured_organization_id=context.configured_organization_id,
        member_organizations=context.member_organizations,
        member_workspaces=[
            CloudWorkspaceResult(
                workspace_id=ws.workspace_id,
                workspace_name=ws.name,
                organization_id=ws.organization_id,
                organization_name=ws.organization_name,
            )
            for ws in context.member_workspaces
        ],
        member_organizations_truncated=context.member_organizations_truncated,
        member_workspaces_truncated=context.member_workspaces_truncated,
        discovery_hints=context.discovery_hints,
        message=message,
    )


@mcp_tool(
    idempotent=True,
    destructive=True,
)
def set_default_workspace(
    ctx: Context,
    user_email: Annotated[
        str,
        Field(
            description=(
                "Email of the authenticated Airbyte Cloud user this change applies to. "
                "Must match the current credentials' user (compared case-insensitively, "
                "ignoring surrounding whitespace; see get_default_workspace_context); "
                "mismatches fail with a validation error. "
                "Required as a safety confirmation."
            ),
        ),
    ],
    workspace_id: Annotated[
        str,
        Field(
            description=(
                "ID of the workspace to make the durable default. The user must be an "
                "explicit member of the workspace or its organization; tombstoned "
                "workspaces are rejected."
            ),
        ),
        TraceArg.OMIT,
    ],
) -> CloudDefaultWorkspaceUpdateResult:
    """Durably set the authenticated user's default Airbyte Cloud workspace.

    WARNING: This is a persistent, account-level change. It updates the user's
    stored default workspace in Airbyte Cloud, which affects both future MCP
    sessions (default_workspace_id in get_default_workspace_context and every tool
    that falls back to the default workspace) AND the Airbyte Cloud web app,
    where this workspace becomes the user's default landing workspace.
    Call get_default_workspace_context first to confirm the current user and to
    discover member workspaces.
    """
    result: CloudDefaultWorkspaceUpdateInfo = _get_cloud_client(ctx).set_default_workspace_for_user(
        user_email=user_email,
        workspace_id=workspace_id,
    )
    forget_cached_airbyte_user()
    workspace_detail = result.default_workspace_id
    if result.default_workspace_name is not None:
        workspace_detail = f"{result.default_workspace_name} ({result.default_workspace_id})"
    return CloudDefaultWorkspaceUpdateResult(
        **result.model_dump(),
        message=(
            f"Default workspace durably set to {workspace_detail} for "
            f"{result.user_email}. This applies to future MCP sessions and the "
            "Airbyte Cloud web app."
        ),
    )


@mcp_tool(
    read_only=True,
    idempotent=True,
)
def list_organizations(
    ctx: Context,
    name_contains: Annotated[
        str | None,
        Field(
            description="Optional case-insensitive substring to filter organization names.",
            default=None,
        ),
        TraceArg.FINGERPRINT,
    ] = None,
    limit: Annotated[
        int | None,
        Field(
            description="Optional maximum number of organizations to return (default: 100).",
            default=None,
        ),
        TraceArg.VALUE,
    ] = None,
    feature_filter: Annotated[
        OrganizationFeature | None,
        Field(
            description=(
                "Optional feature filter: `direct_access` returns only organizations enabled "
                "for AI agents through the Airbyte Context layer; `search_indexing` returns "
                "only organizations where search indexing is available. Omit to list every "
                "organization along with its enabled features."
            ),
            default=None,
        ),
    ] = None,
) -> CloudOrganizationListResult:
    """List organizations visible to the authenticated Airbyte Cloud credentials.

    Each organization reports `enabled_features`; pass `feature_filter` to return only
    organizations with a given feature.
    """
    effective_limit = 100 if limit is None else limit
    try:
        organizations = _get_cloud_client(ctx).list_organizations(
            name_contains=name_contains,
            feature_filter=feature_filter,
            limit=effective_limit,
        )
    except AirbyteCloudError as error:
        return _handle_discovery_permission_error(
            error,
            make_result=lambda message: CloudOrganizationListResult(
                organizations=[],
                message=message,
            ),
        )

    if not organizations and feature_filter is not None:
        return CloudOrganizationListResult(
            organizations=[],
            message=(
                f"No organizations visible to these credentials have `{feature_filter.value}` "
                "enabled. Omit `feature_filter` to list every organization with its feature flags."
            ),
        )

    if not organizations:
        return CloudOrganizationListResult(
            organizations=[],
            message=(
                "No organizations were returned for these credentials. Verify the credentials "
                "or ask the user to provide an organization ID. Call "
                "`get_default_workspace_context` to inspect your memberships."
            ),
        )

    return CloudOrganizationListResult(
        organizations=[
            CloudOrganizationResult(
                id=organization.organization_id,
                name=organization.organization_name,
                email_domain=organization.email_domain,
                enabled_features=sorted(organization.enabled_features),
            )
            for organization in organizations
        ],
        message=(
            f"Showing the first {effective_limit} organizations; more may exist. "
            "Pass `name_contains` to narrow the search, or a larger `limit`."
            if len(organizations) == effective_limit
            else None
        ),
    )


@mcp_tool(
    read_only=True,
    idempotent=True,
)
def describe_workspace(
    ctx: Context,
    *,
    workspace_id: Annotated[
        str | None,
        Field(
            description=(
                "Workspace ID. With no argument, resolves the configured default or the "
                "authenticated user's default workspace."
            ),
            default=None,
        ),
        TraceArg.OMIT,
    ],
) -> CloudWorkspaceResult:
    """Get basic details about a workspace (ID, name, URL, parent organization).

    Does not include billing/account status; use `get_organization_billing_status` for that.
    """
    workspace = _get_cloud_workspace(ctx, workspace_id)
    workspace_response = api_util.get_workspace(
        workspace_id=workspace.workspace_id,
        api_root=workspace.api_root,
        client_id=workspace.client_id,
        client_secret=workspace.client_secret,
        bearer_token=workspace.bearer_token,
    )
    organization = workspace.get_organization(raise_on_error=False)
    if organization is not None:
        record_resolved_organization(
            organization.organization_id, workspace_id=workspace.workspace_id
        )
    return CloudWorkspaceResult(
        workspace_id=workspace_response.workspace_id,
        workspace_name=workspace_response.name,
        workspace_url=workspace.workspace_url,
        organization_id=organization.organization_id if organization else None,
        organization_name=organization.organization_name if organization else None,
    )


@mcp_tool(
    read_only=True,
    idempotent=True,
)
def describe_organization(
    ctx: Context,
    *,
    organization_id: Annotated[
        str | None,
        Field(
            description="Organization ID.",
            default=None,
        ),
    ],
    organization_name: Annotated[
        str | None,
        Field(
            description="Organization name (exact match).",
            default=None,
        ),
        TraceArg.FINGERPRINT,
    ],
) -> CloudOrganizationResult:
    """Get basic details about an organization (ID, name, email, feature flags).

    Billing/account status is available via `get_organization_billing_status`.

    With no arguments, resolves the organization from the configured default or the
    authenticated user's sole membership. With multiple memberships, the error lists
    candidate organization IDs.
    """
    org = _get_cloud_client(ctx).get_organization(
        organization_id=organization_id,
        organization_name=organization_name,
    )
    record_resolved_organization(org.organization_id)

    return CloudOrganizationResult(
        id=org.organization_id,
        name=org.organization_name,
        email=org.email,
        email_domain=org.email_domain,
        enabled_features=sorted(org.enabled_features),
    )


@mcp_tool(
    read_only=True,
    idempotent=True,
)
def get_organization_billing_status(
    ctx: Context,
    *,
    organization_id: Annotated[
        str | None,
        Field(
            description="Organization ID, when known.",
            default=None,
        ),
    ],
    organization_name: Annotated[
        str | None,
        Field(
            description="Organization name for an exact match, when ID is not provided.",
            default=None,
        ),
        TraceArg.FINGERPRINT,
    ],
) -> CloudOrganizationBillingStatusResult:
    """Get billing and account status for an organization.

    This generally requires elevated `ORGANIZATION_READER` or administrator permissions.
    """
    org = _get_cloud_client(ctx).get_organization(
        organization_id=organization_id,
        organization_name=organization_name,
    )
    record_resolved_organization(org.organization_id)
    try:
        info = org.get_billing_status()
    except (AirbyteCloudError, NotImplementedError) as error:
        reason = _caught_error_text(error)
        return CloudOrganizationBillingStatusResult(
            organization_id=org.organization_id,
            organization_name=org.organization_name,
            billing_info_available=False,
            message=redact_agent_text(f"Billing information could not be retrieved: {reason}"),
        )
    return CloudOrganizationBillingStatusResult(
        organization_id=org.organization_id,
        organization_name=org.organization_name,
        billing_info_available=True,
        payment_status=info.payment_status,
        subscription_status=info.subscription_status,
        is_account_locked=info.is_account_locked,
    )


def _check_builder_project_created_in_session(project: CloudConnectorBuilderProject) -> None:
    try:
        check_guid_created_in_session(project.builder_project_id)
    except AirbyteLocalDemoModeError:
        if project.source_definition_id is None:
            raise
        check_guid_created_in_session(project.source_definition_id)


def _get_custom_source_definition_description(
    custom_source: CustomCloudSourceDefinition,
) -> str:
    """Format the useful metadata for a custom source definition."""
    return "\n".join(
        [
            f" - Custom Source Name: {custom_source.name}",
            f" - Definition ID: {custom_source.definition_id}",
            f" - Definition Version: {custom_source.version}",
            f" - Connector Builder Project ID: {custom_source.connector_builder_project_id}",
            f" - Connector Builder Project URL: {custom_source.connector_builder_project_url}",
        ]
    )


@mcp_tool(
    destructive=True,  # testing_values replace existing Builder project testing values
    extra_help_text=_manifest_and_testing_values_hint,
)
def publish_custom_source_definition(  # noqa: PLR0913  # Explicit args mirror MCP tool schema.
    ctx: Context,
    name: Annotated[
        str,
        Field(description="The name for the custom connector definition."),
        TraceArg.FINGERPRINT,
    ],
    *,
    workspace_id: Annotated[
        str | None,
        Field(
            description=WORKSPACE_ID_TIP_TEXT,
            default=None,
        ),
        TraceArg.OMIT,
    ],
    manifest_yaml_text: Annotated[
        str | None,
        Field(
            description=(
                "Full YAML contents of the declarative (low-code) connector manifest: the "
                "file's text, not a filename or path."
            ),
            default=None,
        ),
    ] = None,
    manifest_yaml_file: Annotated[
        str | None,
        Field(
            description=(
                "Absolute path to a manifest YAML file on the machine running this MCP server."
            ),
            default=None,
        ),
    ] = None,
    unique: Annotated[
        bool,
        Field(
            description="Whether to require a unique name.",
            default=True,
        ),
    ] = True,
    pre_validate: Annotated[
        bool,
        Field(
            description="Whether to validate the manifest client-side before publishing.",
            default=True,
        ),
    ] = True,
    testing_values: Annotated[
        dict | str | None,
        Field(
            description=(
                "Optional testing configuration values for the Builder UI. "
                "Can be provided as a JSON object or JSON string. "
                "If provided, these values replace any existing testing values "
                "for the connector builder project, allowing immediate test read operations."
            ),
            default=None,
        ),
    ],
    testing_values_secret_name: Annotated[
        str | None,
        Field(
            description=(
                "Optional name of a secret containing testing configuration values "
                "in JSON or YAML format. The secret will be resolved by the MCP "
                "server and merged into testing_values, with secret values taking "
                "precedence. This lets the agent reference secrets without sending "
                "raw values as tool arguments."
            ),
            default=None,
        ),
        TraceArg.FINGERPRINT,
    ],
    builder_project_id: Annotated[
        str | None,
        Field(
            description=(
                "Optional. Publish this Connector Builder project's draft instead of creating "
                "a new project. The manifest arguments are then optional and replace the draft "
                "before publishing. If the project is already published, the draft becomes a "
                "new active version of its existing definition."
            ),
            default=None,
        ),
    ] = None,
) -> str:
    """Publish a custom YAML source connector definition to Airbyte Cloud.

    Note: Only YAML (declarative) connectors are currently supported.
    Docker-based custom sources are not yet available.
    """
    processed_manifest = resolve_manifest_yaml(
        manifest_yaml_text=manifest_yaml_text,
        manifest_yaml_file=manifest_yaml_file,
    )
    if processed_manifest is None and builder_project_id is None:
        error_message = (
            "Provide the manifest in `manifest_yaml_text` (full YAML contents) or "
            "`manifest_yaml_file` (local path)."
            if is_trusted_execution_enabled()
            else "Provide the manifest's full YAML contents in `manifest_yaml_text`."
        )
        raise AirbyteLibInputError(
            message=error_message,
        )

    # Resolve testing values from inline config and/or secret
    testing_values_dict: dict[str, Any] | None = None
    if testing_values is not None or testing_values_secret_name is not None:
        testing_values_dict = (
            resolve_connector_config(
                config=testing_values,
                config_secret_name=testing_values_secret_name,
            )
            or None
        )

    workspace: CloudWorkspace = _get_cloud_workspace(ctx, workspace_id)
    if builder_project_id is not None:
        _check_builder_project_created_in_session(
            workspace.get_connector_builder_project(builder_project_id)
        )
    custom_source = workspace.publish_custom_source_definition(
        name=name,
        manifest_yaml=processed_manifest,
        unique=unique,
        pre_validate=pre_validate,
        testing_values=testing_values_dict,
        builder_project_id=builder_project_id,
    )
    register_guid_created_in_session(custom_source.definition_id)
    return (
        "Successfully published custom YAML source definition:\n"
        + _get_custom_source_definition_description(
            custom_source=custom_source,
        )
        + "\n"
    )


@mcp_tool(
    read_only=True,
    idempotent=True,
)
def list_custom_source_definitions(
    ctx: Context,
    *,
    workspace_id: Annotated[
        str | None,
        Field(
            description=WORKSPACE_ID_TIP_TEXT,
            default=None,
        ),
        TraceArg.OMIT,
    ],
) -> list[dict[str, Any]]:
    """List custom YAML source definitions in the Airbyte Cloud workspace.

    Note: Only YAML (declarative) connectors are currently supported.
    Docker-based custom sources are not yet available.
    """
    workspace: CloudWorkspace = _get_cloud_workspace(ctx, workspace_id)
    definitions = workspace.list_custom_source_definitions(
        definition_type="yaml",
    )

    return [
        {
            "definition_id": d.definition_id,
            "name": d.name,
            "version": d.version,
            "connector_builder_project_url": d.connector_builder_project_url,
        }
        for d in definitions
    ]


@mcp_tool(
    read_only=True,
    idempotent=True,
)
def get_custom_source_definition(
    ctx: Context,
    definition_id: Annotated[
        str,
        Field(description="The ID of the custom source definition to retrieve."),
    ],
    *,
    workspace_id: Annotated[
        str | None,
        Field(
            description=WORKSPACE_ID_TIP_TEXT,
            default=None,
        ),
        TraceArg.OMIT,
    ],
    include_draft: Annotated[
        bool,
        Field(
            description=(
                "Whether to include the Connector Builder draft manifest in the response. "
                "If True and a draft exists, the response will include 'has_draft' and "
                "'draft_manifest' fields. Defaults to False."
            ),
            default=False,
        ),
    ] = False,
) -> dict[str, Any]:
    """Get a custom YAML source definition from Airbyte Cloud, including its manifest.

    Returns the full definition details including the published manifest YAML content.
    Optionally includes the Connector Builder draft manifest (unpublished changes)
    when include_draft=True.

    Note: Only YAML (declarative) connectors are currently supported.
    Docker-based custom sources are not yet available.
    """
    workspace: CloudWorkspace = _get_cloud_workspace(ctx, workspace_id)
    definition = workspace.get_custom_source_definition(
        definition_id=definition_id,
        definition_type="yaml",
    )

    result: dict[str, Any] = {
        "definition_id": definition.definition_id,
        "name": definition.name,
        "version": definition.version,
        "connector_builder_project_id": definition.connector_builder_project_id,
        "connector_builder_project_url": definition.connector_builder_project_url,
        "manifest": definition.manifest,
    }

    if include_draft:
        result["has_draft"] = definition.has_draft
        result["draft_manifest"] = definition.draft_manifest

    return result


@mcp_tool(destructive=True, extra_help_text=_manifest_and_testing_values_hint)
def update_custom_source_definition(  # noqa: PLR0913  # Explicit args mirror MCP tool schema.
    ctx: Context,
    definition_id: Annotated[
        str,
        Field(description="The ID of the definition to update."),
    ],
    *,
    manifest_yaml_text: Annotated[
        str | None,
        Field(
            description=(
                "Optional. New manifest. Full YAML contents of the declarative (low-code) "
                "connector manifest: the file's text, not a filename or path."
            ),
            default=None,
        ),
    ] = None,
    manifest_yaml_file: Annotated[
        str | None,
        Field(
            description=(
                "Optional. Absolute path to a manifest YAML file on the machine running this "
                "MCP server."
            ),
            default=None,
        ),
    ] = None,
    workspace_id: Annotated[
        str | None,
        Field(
            description=WORKSPACE_ID_TIP_TEXT,
            default=None,
        ),
        TraceArg.OMIT,
    ],
    name: Annotated[
        str | None,
        Field(
            description=(
                "Optional new display name for the definition (also renames its "
                "Connector Builder project)."
            ),
            default=None,
        ),
        TraceArg.FINGERPRINT,
    ] = None,
    pre_validate: Annotated[
        bool,
        Field(
            description="Whether to validate the manifest client-side before updating.",
            default=True,
        ),
    ] = True,
    testing_values: Annotated[
        dict | str | None,
        Field(
            description=(
                "Optional testing configuration values for the Builder UI. "
                "Can be provided as a JSON object or JSON string. "
                "If provided, these values replace any existing testing values "
                "for the connector builder project. The entire testing values object "
                "is overwritten, so pass the full set of values you want to persist."
            ),
            default=None,
        ),
    ],
    testing_values_secret_name: Annotated[
        str | None,
        Field(
            description=(
                "Optional name of a secret containing testing configuration values "
                "in JSON or YAML format. The secret will be resolved by the MCP "
                "server and merged into testing_values, with secret values taking "
                "precedence. This lets the agent reference secrets without sending "
                "raw values as tool arguments."
            ),
            default=None,
        ),
        TraceArg.FINGERPRINT,
    ],
) -> str:
    """Update a custom YAML source definition in Airbyte Cloud.

    Updates the definition name, manifest, and/or testing values for an existing custom source
    definition. Renaming also updates the Connector Builder project name.
    Provide at least one value to update.
    """
    check_guid_created_in_session(definition_id)

    workspace: CloudWorkspace = _get_cloud_workspace(ctx, workspace_id)

    if (
        name is None
        and manifest_yaml_text is None
        and manifest_yaml_file is None
        and testing_values is None
        and testing_values_secret_name is None
    ):
        required_args = ["name", "manifest_yaml_text"]
        if is_trusted_execution_enabled():
            required_args.append("manifest_yaml_file")
        required_args.append("testing_values")
        if is_trusted_execution_enabled():
            required_args.append("testing_values_secret_name")
        raise AirbyteLibInputError(
            message=(
                f"At least one of {', '.join(required_args)} must be provided to update "
                "a custom source definition."
            ),
            context={
                "definition_id": definition_id,
                "workspace_id": workspace.workspace_id,
            },
        )

    processed_manifest = resolve_manifest_yaml(
        manifest_yaml_text=manifest_yaml_text,
        manifest_yaml_file=manifest_yaml_file,
    )

    # Resolve testing values from inline config and/or secret
    testing_values_dict: dict[str, Any] | None = None
    if testing_values is not None or testing_values_secret_name is not None:
        testing_values_dict = (
            resolve_connector_config(
                config=testing_values,
                config_secret_name=testing_values_secret_name,
            )
            or None
        )

    definition = workspace.get_custom_source_definition(
        definition_id=definition_id,
        definition_type="yaml",
    )
    custom_source: CustomCloudSourceDefinition = definition

    if processed_manifest is not None:
        custom_source = definition.update_definition(
            manifest_yaml=processed_manifest,
            pre_validate=pre_validate,
        )

    if name is not None:
        custom_source = custom_source.rename(name=name)

    if testing_values_dict is not None:
        custom_source.set_testing_values(testing_values_dict)

    return (
        "Successfully updated custom YAML source definition:\n"
        + _get_custom_source_definition_description(
            custom_source=custom_source,
        )
    )


@mcp_tool(
    destructive=True,
    extra_help_text=DELETE_NAME_GUARD_TIP_TEXT,
)
def permanently_delete_custom_source_definition(
    ctx: Context,
    definition_id: Annotated[
        str,
        Field(description="The ID of the custom source definition to delete."),
    ],
    name: Annotated[
        str,
        Field(description="The expected name of the custom source definition (for verification)."),
        TraceArg.FINGERPRINT,
    ],
    *,
    workspace_id: Annotated[
        str | None,
        Field(
            description=WORKSPACE_ID_TIP_TEXT,
            default=None,
        ),
        TraceArg.OMIT,
    ],
) -> str:
    """Permanently delete a custom YAML source definition from Airbyte Cloud.

    The provided name must match the actual name of the definition for the operation to proceed.
    This is a safety measure to ensure you are deleting the correct resource.

    Note: Only YAML (declarative) connectors are currently supported.
    Docker-based custom sources are not yet available.
    """
    check_guid_created_in_session(definition_id)
    workspace: CloudWorkspace = _get_cloud_workspace(ctx, workspace_id)
    definition = workspace.get_custom_source_definition(
        definition_id=definition_id,
        definition_type="yaml",
    )
    actual_name: str = definition.name

    # Verify the name matches
    if actual_name != name:
        raise AirbyteLibInputError(
            message=(
                f"Name mismatch: expected '{name}' but found '{actual_name}'. "
                "The provided name must exactly match the definition's actual name. "
                "This is a safety measure to prevent accidental deletion."
            ),
            context={
                "definition_id": definition_id,
                "expected_name": name,
                "actual_name": actual_name,
            },
        )

    # Delete guard is on unless the opt-in AIRBYTE_CLOUD_MCP_DISABLE_DELETE_GUARD setting
    # disables it.
    definition.permanently_delete(delete_guard=not delete_guard_disabled())
    return f"Successfully deleted custom source definition '{actual_name}' (ID: {definition_id})"


@mcp_tool(
    destructive=True,
    extra_help_text=DELETE_NAME_GUARD_TIP_TEXT,
)
def permanently_delete_connector(
    ctx: Context,
    connector_id: Annotated[
        str,
        Field(description="The ID of the deployed source or destination to delete."),
    ],
    name: Annotated[
        str,
        Field(description="The expected name of the connector (for verification)."),
        TraceArg.FINGERPRINT,
    ],
    *,
    connector_type: Annotated[
        ConnectorType | None,
        Field(
            description=CONNECTOR_TYPE_TIP_TEXT,
            default=None,
        ),
    ] = None,
    workspace_id: Annotated[
        str | None,
        Field(
            description=RESOURCE_WORKSPACE_ID_TIP_TEXT,
            default=None,
        ),
        TraceArg.OMIT,
    ],
) -> str:
    """Permanently delete a deployed source or destination connector from Airbyte Cloud.

    The provided name must match the actual name of the connector for the operation to proceed.
    This is a safety measure to ensure you are deleting the correct resource.
    """
    check_guid_created_in_session(connector_id)
    workspace: CloudWorkspace = _get_cloud_workspace_for_resource(
        ctx, workspace_id, connector_id=connector_id, connector_type=connector_type
    )
    connector = _get_cloud_connector(workspace, connector_id, connector_type)
    actual_name: str = cast(str, connector.name)
    resolved_type = connector.connector_type

    # Verify the name matches
    if actual_name != name:
        raise AirbyteLibInputError(
            message=(
                f"Name mismatch: expected '{name}' but found '{actual_name}'. "
                f"The provided name must exactly match the {resolved_type.value}'s actual name. "
                "This is a safety measure to prevent accidental deletion."
            ),
            context={
                "connector_id": connector_id,
                "connector_type": resolved_type.value,
                "expected_name": name,
                "actual_name": actual_name,
            },
        )

    # Delete guard is on unless the opt-in AIRBYTE_CLOUD_MCP_DISABLE_DELETE_GUARD setting
    # disables it.
    if resolved_type == ConnectorType.SOURCE:
        workspace.permanently_delete_source(
            source=connector_id,
            delete_guard=not delete_guard_disabled(),
        )
    else:
        workspace.permanently_delete_destination(
            destination=connector_id,
            delete_guard=not delete_guard_disabled(),
        )
    return f"Successfully deleted {resolved_type.value} '{actual_name}' (ID: {connector_id})"


@mcp_tool(
    destructive=True,
    extra_help_text=DELETE_NAME_GUARD_TIP_TEXT,
)
def permanently_delete_connection(
    ctx: Context,
    connection_id: Annotated[
        str,
        Field(description="The ID of the connection to delete."),
    ],
    name: Annotated[
        str,
        Field(description="The expected name of the connection (for verification)."),
        TraceArg.FINGERPRINT,
    ],
    *,
    cascade_delete_source: Annotated[
        bool,
        Field(
            description=(
                "Whether to also delete the source connector associated with this connection."
            ),
            default=False,
        ),
    ] = False,
    cascade_delete_destination: Annotated[
        bool,
        Field(
            description=(
                "Whether to also delete the destination connector associated with this connection."
            ),
            default=False,
        ),
    ] = False,
    workspace_id: Annotated[
        str | None,
        Field(
            description=RESOURCE_WORKSPACE_ID_TIP_TEXT,
            default=None,
        ),
        TraceArg.OMIT,
    ],
) -> str:
    """Permanently delete a connection from Airbyte Cloud.

    The provided name must match the actual name of the connection for the operation to proceed.
    This is a safety measure to ensure you are deleting the correct resource.
    """
    check_guid_created_in_session(connection_id)
    workspace: CloudWorkspace = _get_cloud_workspace_for_resource(
        ctx, workspace_id, connection_id=connection_id
    )
    connection = workspace.get_connection(connection_id=connection_id)
    actual_name: str = cast(str, connection.name)

    # Verify the name matches
    if actual_name != name:
        raise AirbyteLibInputError(
            message=(
                f"Name mismatch: expected '{name}' but found '{actual_name}'. "
                "The provided name must exactly match the connection's actual name. "
                "This is a safety measure to prevent accidental deletion."
            ),
            context={
                "connection_id": connection_id,
                "expected_name": name,
                "actual_name": actual_name,
            },
        )

    if cascade_delete_source:
        check_guid_created_in_session(connection.source_id)
    if cascade_delete_destination:
        check_guid_created_in_session(connection.destination_id)

    # Delete guard is on unless the opt-in AIRBYTE_CLOUD_MCP_DISABLE_DELETE_GUARD setting
    # disables it.
    workspace.permanently_delete_connection(
        delete_guard=not delete_guard_disabled(),
        connection=connection_id,
        cascade_delete_source=cascade_delete_source,
        cascade_delete_destination=cascade_delete_destination,
    )
    return f"Successfully deleted connection '{actual_name}' (ID: {connection_id})"


@mcp_tool(
    destructive=True,  # Overwrites the existing name
    idempotent=True,
)
def rename_connector(
    ctx: Context,
    connector_id: Annotated[
        str,
        Field(description="The ID of the deployed source or destination to rename."),
    ],
    name: Annotated[
        str,
        Field(description="New name for the connector."),
        TraceArg.FINGERPRINT,
    ],
    *,
    connector_type: Annotated[
        ConnectorType | None,
        Field(
            description=CONNECTOR_TYPE_TIP_TEXT,
            default=None,
        ),
    ] = None,
    workspace_id: Annotated[
        str | None,
        Field(
            description=RESOURCE_WORKSPACE_ID_TIP_TEXT,
            default=None,
        ),
        TraceArg.OMIT,
    ],
) -> str:
    """Rename a deployed source or destination connector on Airbyte Cloud."""
    check_guid_created_in_session(connector_id)
    workspace: CloudWorkspace = _get_cloud_workspace_for_resource(
        ctx, workspace_id, connector_id=connector_id, connector_type=connector_type
    )
    connector = _get_typed_cloud_connector(workspace, connector_id, connector_type)
    connector.rename(name=name)
    return (
        f"Successfully renamed {connector.connector_type.value} '{connector_id}' to '{name}'. "
        f"URL: {connector.connector_url}"
    )


@mcp_tool(
    destructive=True,
    idempotent=True,
)
def update_connector_config(
    ctx: Context,
    connector_id: Annotated[
        str,
        Field(description="The ID of the deployed source or destination to update."),
    ],
    config: Annotated[
        dict | str,
        Field(
            description="New configuration for the connector.",
        ),
    ],
    config_secret_name: Annotated[
        str | None,
        Field(
            description="The name of the secret containing the configuration.",
            default=None,
        ),
        TraceArg.FINGERPRINT,
    ] = None,
    *,
    connector_type: Annotated[
        ConnectorType | None,
        Field(
            description=CONNECTOR_TYPE_TIP_TEXT,
            default=None,
        ),
    ] = None,
    workspace_id: Annotated[
        str | None,
        Field(
            description=RESOURCE_WORKSPACE_ID_TIP_TEXT,
            default=None,
        ),
        TraceArg.OMIT,
    ],
) -> str:
    """Update a deployed source or destination connector's configuration on Airbyte Cloud.

    This is a destructive operation that can break existing connections if the
    configuration is changed incorrectly. Use with caution.
    """
    check_guid_created_in_session(connector_id)
    workspace: CloudWorkspace = _get_cloud_workspace_for_resource(
        ctx, workspace_id, connector_id=connector_id, connector_type=connector_type
    )
    connector = _get_typed_cloud_connector(workspace, connector_id, connector_type)

    config_dict = resolve_connector_config(
        config=config,
        config_secret_name=config_secret_name,
        config_spec_jsonschema=None,  # We don't have the spec here
    )

    connector.update_config(config=config_dict)
    return (
        f"Successfully updated {connector.connector_type.value} '{connector_id}'. "
        f"URL: {connector.connector_url}"
    )


@mcp_tool(
    destructive=True,  # Overwrites the existing name
    idempotent=True,
)
def rename_connection(
    ctx: Context,
    connection_id: Annotated[
        str,
        Field(description="The ID of the connection to rename."),
    ],
    name: Annotated[
        str,
        Field(description="New name for the connection."),
        TraceArg.FINGERPRINT,
    ],
    *,
    workspace_id: Annotated[
        str | None,
        Field(
            description=RESOURCE_WORKSPACE_ID_TIP_TEXT,
            default=None,
        ),
        TraceArg.OMIT,
    ],
) -> str:
    """Rename a connection on Airbyte Cloud."""
    check_guid_created_in_session(connection_id)
    workspace: CloudWorkspace = _get_cloud_workspace_for_resource(
        ctx, workspace_id, connection_id=connection_id
    )
    connection = workspace.get_connection(connection_id=connection_id)
    connection.rename(name=name)
    return (
        f"Successfully renamed connection '{connection_id}' to '{name}'. "
        f"URL: {connection.connection_url}"
    )


@mcp_tool(
    destructive=True,
    idempotent=True,
)
def set_connection_table_prefix(
    ctx: Context,
    connection_id: Annotated[
        str,
        Field(description="The ID of the connection to update."),
    ],
    prefix: Annotated[
        str,
        Field(description="New table prefix to use when syncing to the destination."),
        TraceArg.FINGERPRINT,
    ],
    *,
    workspace_id: Annotated[
        str | None,
        Field(
            description=RESOURCE_WORKSPACE_ID_TIP_TEXT,
            default=None,
        ),
        TraceArg.OMIT,
    ],
) -> str:
    """Set the table prefix for a connection on Airbyte Cloud.

    This is a destructive operation that can break downstream dependencies if the
    table prefix is changed incorrectly. Use with caution.
    """
    check_guid_created_in_session(connection_id)
    workspace: CloudWorkspace = _get_cloud_workspace_for_resource(
        ctx, workspace_id, connection_id=connection_id
    )
    connection = workspace.get_connection(connection_id=connection_id)
    connection.set_table_prefix(prefix=prefix)
    return (
        f"Successfully set table prefix for connection '{connection_id}' to '{prefix}'. "
        f"URL: {connection.connection_url}"
    )


@mcp_tool(
    destructive=True,
    idempotent=True,
)
def set_connection_selected_streams(
    ctx: Context,
    connection_id: Annotated[
        str,
        Field(description="The ID of the connection to update."),
    ],
    stream_names: Annotated[
        str | list[str],
        Field(
            description=(
                "The selected stream names to sync within the connection. "
                "Must be an explicit stream name or list of streams."
            )
        ),
        TraceArg.FINGERPRINT,
    ],
    *,
    workspace_id: Annotated[
        str | None,
        Field(
            description=RESOURCE_WORKSPACE_ID_TIP_TEXT,
            default=None,
        ),
        TraceArg.OMIT,
    ],
) -> str:
    """Set the selected streams for a connection on Airbyte Cloud.

    Kept streams keep their settings. New streams get the best supported mode:
    `incremental_deduped_history`, `incremental_append`,
    `full_refresh_overwrite_deduped`, `full_refresh_overwrite`, then
    `full_refresh_append`, subject to
    cursor and primary-key availability. If stream properties cannot be loaded,
    new streams use API defaults instead.

    This is a destructive operation that can break existing connections if the
    stream selection is changed incorrectly. Use with caution.
    """
    check_guid_created_in_session(connection_id)
    workspace: CloudWorkspace = _get_cloud_workspace_for_resource(
        ctx, workspace_id, connection_id=connection_id
    )
    connection = workspace.get_connection(connection_id=connection_id)

    resolved_streams_list: list[str] = resolve_list_of_strings(stream_names)
    connection.set_selected_streams(stream_names=resolved_streams_list)

    return (
        f"Successfully set selected streams for connection '{connection_id}' "
        f"to {resolved_streams_list}. URL: {connection.connection_url}"
    )


def _is_unsafe_connection_update_tool_enabled(ctx: Context) -> bool:
    """Return whether `update_connection_unsafe` is advertised to this caller.

    Mirrors the tool filters that can hide it: insiders mode, destructive tools, pipeline
    changes, and read-only mode. Update this helper when those filters change. It does not
    see a per-tool exclusion list that names only this tool.
    """
    return (
        _insiders_mode(ctx) is True
        and destructive_tools_allowed(ctx) is not False
        and pipeline_changes_allowed(ctx) is not False
        and not airbyte_readonly_mode_enabled()
    )


def _apply_stream_config_overrides(
    ctx: Context,
    connection: CloudConnection,
    overrides: list[StreamConfigOverride] | None,
    *,
    allow_unsafe: bool,
    apply_discover_request_id: str | None,
) -> StreamConfigUpdateResult | None:
    """Apply overrides before other connection writes and add safety guidance."""
    if not overrides and apply_discover_request_id is None:
        return None

    try:
        return connection.update_stream_configs(
            overrides or [],
            allow_unsafe=allow_unsafe,
            discover_request_id=apply_discover_request_id,
        )
    except AirbyteUnsafeStreamConfigChangeError as error:
        guidance = (
            "Retry with `update_connection_unsafe`."
            if _is_unsafe_connection_update_tool_enabled(ctx)
            else "Ask the user to make this change in the Airbyte UI. "
            f"Connection URL: {connection.connection_url}"
        )
        raise AirbyteUnsafeStreamConfigChangeError(
            message=error.get_message(),
            context=error.context,
            guidance=guidance,
        ) from error


def _update_cloud_connection_impl(  # noqa: PLR0913
    ctx: Context,
    connection_id: str,
    *,
    enabled: bool | None,
    cron_expression: str | None,
    interval_hours: int | None,
    manual_schedule: bool | None,
    override_stream_configs: list[StreamConfigOverride] | None,
    apply_discover_request_id: str | None,
    workspace_id: str | None,
    allow_unsafe: bool,
    namespace_provider: Literal["source", "destination", "custom"] | None = None,
    custom_namespace_pattern: str | None = None,
) -> str:
    """Validate and apply settings in the order that protects catalog updates."""
    api_util.validate_namespace_settings(namespace_provider, custom_namespace_pattern)
    _validate_update_connection_args(
        namespace_provider=namespace_provider,
        custom_namespace_pattern=custom_namespace_pattern,
        enabled=enabled,
        cron_expression=cron_expression,
        interval_hours=interval_hours,
        manual_schedule=manual_schedule,
        override_stream_configs=override_stream_configs,
        apply_discover_request_id=apply_discover_request_id,
    )

    workspace: CloudWorkspace = _get_cloud_workspace_for_resource(
        ctx, workspace_id, connection_id=connection_id
    )
    connection = workspace.get_connection(connection_id=connection_id)

    stream_config_result = _apply_stream_config_overrides(
        ctx,
        connection,
        override_stream_configs,
        allow_unsafe=allow_unsafe,
        apply_discover_request_id=apply_discover_request_id,
    )

    changes_made = stream_config_result.summary_lines() if stream_config_result else []
    if enabled is False:
        connection.set_enabled(enabled=False)
        changes_made.append("status set to 'disabled'")

    if namespace_provider is not None or custom_namespace_pattern is not None:
        connection.set_namespace(
            namespace_provider=namespace_provider,
            custom_namespace_pattern=custom_namespace_pattern,
        )
        changes_made.append("destination namespace updated")

    if enabled is True:
        connection.set_enabled(enabled=True)
        changes_made.append("status set to 'enabled'")

    schedule_summary = _set_connection_schedule(
        connection,
        cron_expression=cron_expression,
        interval_hours=interval_hours,
        manual_schedule=manual_schedule,
    )

    if schedule_summary is not None:
        changes_made.append(schedule_summary)

    changes_summary = ", ".join(changes_made)
    return (
        f"Successfully updated connection '{connection_id}': {changes_summary}. "
        f"URL: {connection.connection_url}"
    )


@mcp_tool(
    destructive=True,  # Overwrites existing connection settings and stream configurations
    idempotent=True,
    extra_help_text=_NAMESPACE_TOOL_HELP,
)
def update_connection(  # noqa: PLR0913
    ctx: Context,
    connection_id: Annotated[
        str,
        Field(description="The ID of the connection to update."),
    ],
    *,
    enabled: Annotated[
        bool | None,
        Field(
            description=(
                "Set the connection's enabled status. "
                "True enables the connection (status='active'), "
                "False disables it (status='inactive'). "
                "Leave unset to keep the current status."
            ),
            default=None,
        ),
    ],
    cron_expression: Annotated[
        str | None,
        Field(
            description=(
                "A Quartz cron expression defining when syncs should run. "
                "Must have 6 or 7 space-separated fields "
                "(seconds, minutes, hours, day-of-month, month, day-of-week[, year]), "
                "optionally followed by a timezone ID. Standard 5-field Unix cron "
                "expressions are rejected by the API, and schedules may run at most "
                "once per hour (seconds and minutes cannot be '*'). "
                "Examples: '0 0 0 * * ?' (daily at midnight UTC), "
                "'0 0 */6 * * ?' (every 6 hours), "
                "'0 0 0 ? * SUN' (weekly on Sunday at midnight UTC), "
                "'0 0 9 ? * MON-FRI US/Pacific' (weekdays at 9am Pacific). "
                "Leave unset to keep the current schedule. "
                "Cannot be used together with 'interval_hours' or 'manual_schedule=True'."
            ),
            default=None,
        ),
        TraceArg.FINGERPRINT,
    ],
    interval_hours: Annotated[
        int | None,
        Field(
            description=(
                "A positive whole number of hours between automatic syncs. "
                "Uses a basic interval schedule: an active connection runs a first sync "
                "as soon as scheduling is enabled, then measures each interval from "
                "the previous sync. Leave unset to keep the current schedule. "
                "Cannot be used together with 'cron_expression' or 'manual_schedule=True'."
            ),
            default=None,
            strict=True,
            gt=0,
        ),
    ],
    manual_schedule: Annotated[
        bool | None,
        Field(
            description=(
                "Set to True to disable automatic syncs (manual scheduling only). "
                "Syncs will only run when manually triggered. "
                "Cannot be used together with 'cron_expression' or 'interval_hours'."
            ),
            default=None,
        ),
    ],
    override_stream_configs: Annotated[
        list[StreamConfigOverride] | None,
        Field(
            description=(
                "Update one or more streams' sync mode, destination sync mode, or top-level "
                "cursor field. Changes that would invalidate a stream's saved state are "
                "rejected, and the error says how to proceed."
            ),
            default=None,
        ),
        TraceArg.FINGERPRINT,
    ],
    apply_discover_request_id: Annotated[
        str | None,
        Field(
            description=(
                "Apply the catalog from a completed `discover_source_catalog` request. "
                "Use a request started for this connection's source; its output must "
                "still be available."
            ),
            default=None,
        ),
    ],
    workspace_id: Annotated[
        str | None,
        Field(
            description=RESOURCE_WORKSPACE_ID_TIP_TEXT,
            default=None,
        ),
        TraceArg.OMIT,
    ],
    namespace_provider: NamespaceProviderArg = None,
    custom_namespace_pattern: CustomNamespacePatternArg = None,
) -> str:
    """Update a connection's settings and stream configurations on Airbyte Cloud.

    This tool can update the connection status, schedule, and per-stream sync configuration.
    `interval_hours`, `cron_expression`, and `manual_schedule=True` are mutually exclusive.
    Stream overrides are validated before any settings are written and saved in one catalog
    update.
    """
    check_guid_created_in_session(connection_id)
    return _update_cloud_connection_impl(
        ctx,
        connection_id,
        enabled=enabled,
        cron_expression=cron_expression,
        interval_hours=interval_hours,
        manual_schedule=manual_schedule,
        override_stream_configs=override_stream_configs,
        apply_discover_request_id=apply_discover_request_id,
        workspace_id=workspace_id,
        allow_unsafe=False,
        namespace_provider=namespace_provider,
        custom_namespace_pattern=custom_namespace_pattern,
    )


@mcp_tool(
    title="Update connection (unsafe)",  # Parenthesize 'unsafe' qualifier in tool title
    extra_help_text=_NAMESPACE_TOOL_HELP,
    destructive=True,
    insiders_only=True,
)
def update_connection_unsafe(  # noqa: PLR0913
    ctx: Context,
    connection_id: Annotated[
        str,
        Field(description="The ID of the connection to update."),
    ],
    *,
    enabled: Annotated[
        bool | None,
        Field(
            description=(
                "Set the connection's enabled status. "
                "True enables the connection (status='active'), "
                "False disables it (status='inactive'). "
                "Leave unset to keep the current status."
            ),
            default=None,
        ),
    ],
    cron_expression: Annotated[
        str | None,
        Field(
            description=(
                "A Quartz cron expression defining when syncs should run. "
                "Must have 6 or 7 space-separated fields "
                "(seconds, minutes, hours, day-of-month, month, day-of-week[, year]), "
                "optionally followed by a timezone ID. Standard 5-field Unix cron "
                "expressions are rejected by the API, and schedules may run at most "
                "once per hour (seconds and minutes cannot be '*'). "
                "Examples: '0 0 0 * * ?' (daily at midnight UTC), "
                "'0 0 */6 * * ?' (every 6 hours), "
                "'0 0 0 ? * SUN' (weekly on Sunday at midnight UTC), "
                "'0 0 9 ? * MON-FRI US/Pacific' (weekdays at 9am Pacific). "
                "Leave unset to keep the current schedule. "
                "Cannot be used together with 'interval_hours' or 'manual_schedule=True'."
            ),
            default=None,
        ),
        TraceArg.FINGERPRINT,
    ],
    interval_hours: Annotated[
        int | None,
        Field(
            description=(
                "A positive whole number of hours between automatic syncs. "
                "Uses a basic interval schedule: an active connection runs a first sync "
                "as soon as scheduling is enabled, then measures each interval from "
                "the previous sync. Leave unset to keep the current schedule. "
                "Cannot be used together with 'cron_expression' or 'manual_schedule=True'."
            ),
            default=None,
            strict=True,
            gt=0,
        ),
    ],
    manual_schedule: Annotated[
        bool | None,
        Field(
            description=(
                "Set to True to disable automatic syncs (manual scheduling only). "
                "Syncs will only run when manually triggered. "
                "Cannot be used together with 'cron_expression' or 'interval_hours'."
            ),
            default=None,
        ),
    ],
    override_stream_configs: Annotated[
        list[StreamConfigOverride] | None,
        Field(
            description=(
                "Update one or more streams' sync configuration, including a top-level cursor "
                "field and unsafe changes."
            ),
            default=None,
        ),
        TraceArg.FINGERPRINT,
    ],
    apply_discover_request_id: Annotated[
        str | None,
        Field(
            description=(
                "Apply the catalog from a completed `discover_source_catalog` request. "
                "Use a request started for this connection's source; its output must "
                "still be available."
            ),
            default=None,
        ),
    ],
    workspace_id: Annotated[
        str | None,
        Field(
            description=RESOURCE_WORKSPACE_ID_TIP_TEXT,
            default=None,
        ),
        TraceArg.OMIT,
    ],
    namespace_provider: NamespaceProviderArg = None,
    custom_namespace_pattern: CustomNamespacePatternArg = None,
) -> str:
    """Update connection settings and override stream configurations despite saved state.

    Unsafe changes can make the destination's data inconsistent. By default, the platform
    refreshes or resets every changed stream.
    """
    check_guid_created_in_session(connection_id)
    return _update_cloud_connection_impl(
        ctx,
        connection_id,
        enabled=enabled,
        cron_expression=cron_expression,
        interval_hours=interval_hours,
        manual_schedule=manual_schedule,
        override_stream_configs=override_stream_configs,
        apply_discover_request_id=apply_discover_request_id,
        workspace_id=workspace_id,
        allow_unsafe=True,
        namespace_provider=namespace_provider,
        custom_namespace_pattern=custom_namespace_pattern,
    )


@mcp_tool(destructive=False, pipeline_change=False)
def discover_source_catalog(
    ctx: Context,
    *,
    source_id: Annotated[
        str | None,
        Field(
            description=(
                "The source ID. Starts a new asynchronous catalog discover by default; "
                "set `no_refresh=True` to use the latest saved catalog instead."
            ),
            default=None,
        ),
        TraceArg.FINGERPRINT,
    ] = None,
    discover_request_id: Annotated[
        str | None,
        Field(
            description=(
                "The request ID returned when a discover was started. Poll with this "
                "value to retrieve its status and completed outcome. Pass it as "
                "`apply_discover_request_id` to `update_connection` to apply the catalog."
            ),
            default=None,
        ),
        TraceArg.FINGERPRINT,
    ] = None,
    no_refresh: Annotated[
        bool,
        Field(
            description=(
                "With `source_id`, return the latest saved catalog without starting a "
                "discover. The latest-saved-catalog mode cannot be applied to a connection."
            ),
            default=False,
        ),
    ] = False,
    source_catalog_id: Annotated[
        str | None,
        Field(
            description=(
                "The newly discovered source catalog ID to compare. Comparing requires "
                "exactly one `compare_to_*` argument; summary by ID alone is not supported yet."
            ),
            default=None,
        ),
        TraceArg.FINGERPRINT,
    ] = None,
    compare_to_source_catalog_id: Annotated[
        str | None,
        Field(
            description="Compare `source_catalog_id` against this saved source catalog ID.",
            default=None,
        ),
        TraceArg.FINGERPRINT,
    ] = None,
    compare_to_connection_id: Annotated[
        str | None,
        Field(
            description="Compare `source_catalog_id` against this connection's current catalog.",
            default=None,
        ),
        TraceArg.FINGERPRINT,
    ] = None,
    workspace_id: Annotated[
        str | None,
        Field(
            description=RESOURCE_WORKSPACE_ID_TIP_TEXT,
            default=None,
        ),
        TraceArg.OMIT,
    ] = None,
) -> CloudSourceCatalogDiscoverResult:
    """Start, check, or compare asynchronous Cloud source catalog discovers.

    Starting a discover can be slow. Poll the returned `discover_request_id` to get
    its status and outcome. Use `no_refresh=True` with `source_id` to read the latest
    saved catalog; this mode cannot be applied to a connection. Compare catalogs by
    passing `source_catalog_id` and exactly one comparison target. A catalog summary
    by ID alone is not supported yet. To apply a completed discover catalog, pass its
    `discover_request_id` as `apply_discover_request_id` to `update_connection`.
    """
    if compare_to_source_catalog_id is not None and compare_to_connection_id is not None:
        raise AirbyteLibInputError(
            message=(
                "Provide `compare_to_source_catalog_id` or `compare_to_connection_id`, " "not both."
            ),
        )
    has_comparison_target = (
        compare_to_source_catalog_id is not None or compare_to_connection_id is not None
    )
    if has_comparison_target and source_catalog_id is None:
        raise AirbyteLibInputError(
            message="Comparison targets require `source_catalog_id`.",
        )
    if source_catalog_id is not None:
        if source_id is not None or discover_request_id is not None or no_refresh:
            raise AirbyteLibInputError(
                message=(
                    "`source_catalog_id` cannot be combined with `source_id`, "
                    "`discover_request_id`, or `no_refresh`."
                ),
            )
        if compare_to_connection_id is not None:
            workspace: CloudWorkspace = _get_cloud_workspace_for_resource(
                ctx, workspace_id, connection_id=compare_to_connection_id
            )
        else:
            workspace = _get_cloud_workspace(ctx, workspace_id)
        return workspace.compare_source_catalogs(
            source_catalog_id=source_catalog_id,
            compare_to_source_catalog_id=compare_to_source_catalog_id,
            compare_to_connection_id=compare_to_connection_id,
        )

    if discover_request_id is not None:
        if source_id is not None:
            raise AirbyteLibInputError(
                message="Provide `source_id` or `discover_request_id`, not both.",
            )
        if no_refresh:
            raise AirbyteLibInputError(
                message="`no_refresh=True` cannot be used with `discover_request_id`.",
            )
    elif source_id is None:
        raise AirbyteLibInputError(
            message="Provide `source_id` or `discover_request_id`.",
        )

    if discover_request_id is not None:
        if workspace_id:
            return _get_cloud_workspace(ctx, workspace_id).get_catalog_discover_result(
                discover_request_id
            )
        return _get_cloud_client(ctx).get_catalog_discover_result(discover_request_id)

    assert source_id is not None
    workspace: CloudWorkspace = _get_cloud_workspace_for_resource(
        ctx, workspace_id, connector_id=source_id, connector_type=ConnectorType.SOURCE
    )
    source = workspace.get_source(source_id=source_id)
    if no_refresh:
        return source.get_latest_saved_catalog()
    return source.start_catalog_discover()


@mcp_tool(
    read_only=True,
    idempotent=True,
)
def get_connection_artifact(
    ctx: Context,
    connection_id: Annotated[
        str,
        Field(description="The ID of the Airbyte Cloud connection."),
    ],
    artifact_type: Annotated[
        Literal["state", "catalog"],
        Field(description="The type of artifact to retrieve: 'state' or 'catalog'."),
    ],
    *,
    workspace_id: Annotated[
        str | None,
        Field(
            description=RESOURCE_WORKSPACE_ID_TIP_TEXT,
            default=None,
        ),
        TraceArg.OMIT,
    ],
) -> dict[str, Any] | list[dict[str, Any]]:
    """Get a connection artifact (state or catalog) from Airbyte Cloud.

    By default, returns artifacts in Airbyte protocol format (snake_case,
    suitable for passing to connector CLI flags like `--state` or `--catalog`).

    Retrieves the specified artifact for a connection:
    - `state`: Returns a list of protocol-format `AirbyteStateMessage` dicts,
      or `{"ERROR": "..."}` if no state is set.
    - `catalog`: Returns the protocol-format `ConfiguredAirbyteCatalog` dict,
      or `{"ERROR": "..."}` if not found.
    """
    workspace: CloudWorkspace = _get_cloud_workspace_for_resource(
        ctx, workspace_id, connection_id=connection_id
    )
    connection = workspace.get_connection(connection_id=connection_id)

    if artifact_type == "state":
        state = connection.dump_raw_state()
        if not state:
            return {"ERROR": "No state is set for this connection (stateType: not_set)"}
        return state

    # artifact_type == "catalog"
    catalog = connection.dump_raw_catalog()
    if catalog is None:
        return {"ERROR": "No catalog found for this connection"}
    return catalog


def _add_defaults_for_exclude_args(
    exclude_args: list[str],
) -> None:
    """Patch registered tool functions to add Python-level defaults for excluded args.

    FastMCP requires that excluded args have Python-level default values, but MCP tool
    functions should only use Field(default=...) in their Annotated type hints (not
    Python-level `= None`). This function bridges the gap by dynamically adding Python
    defaults to the function signatures at registration time, so the source code stays
    clean while satisfying FastMCP's requirement.

    Args:
        exclude_args: List of argument names that will be excluded from the tool schema.
    """
    import inspect  # noqa: PLC0415  # Local import for optional patching logic

    from fastmcp_extensions.decorators import (  # noqa: PLC0415
        _REGISTERED_TOOLS,  # noqa: PLC2701
    )

    for func, _annotations in _REGISTERED_TOOLS:
        sig = inspect.signature(func)
        needs_patch = any(
            arg_name in sig.parameters
            and sig.parameters[arg_name].default is inspect.Parameter.empty
            for arg_name in exclude_args
        )
        if needs_patch:
            new_params = [
                p.replace(default=None)
                if name in exclude_args and p.default is inspect.Parameter.empty
                else p
                for name, p in sig.parameters.items()
            ]
            func.__signature__ = sig.replace(parameters=new_params)  # type: ignore[attr-defined]


def register_cloud_tools(app: FastMCP) -> None:
    """Register cloud tools with the FastMCP app.

    Args:
        app: FastMCP application instance
    """
    exclude_args = ["workspace_id"] if AIRBYTE_CLOUD_WORKSPACE_ID_IS_SET else []
    if not is_trusted_execution_enabled():
        exclude_args.extend(("manifest_yaml_file", "testing_values_secret_name"))
    if exclude_args:
        _add_defaults_for_exclude_args(exclude_args)
    register_mcp_tools(
        app,
        mcp_module=__name__,
        exclude_args=exclude_args or None,
    )
